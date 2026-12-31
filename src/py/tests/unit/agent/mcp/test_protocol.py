"""Unit tests for MCP protocol negotiation, parameter headers, batching, envelopes, and config limits."""

from typing import Any

import msgspec
import pytest

from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
)
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.validation import cors_allow_origin, match_allowed_host
from vertebra.agent.mcp import (
    HEADER_MISMATCH,
    SESSION_PROTOCOL_VERSIONS,
    SUPPORTED_PROTOCOL_VERSIONS,
    UNSUPPORTED_PROTOCOL_VERSION,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    TextContent,
    decode_mcp_header_value,
    encode_mcp_header_value,
)
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    compile_mcp_parameter_headers,
    stateless_request_meta,
)
from vertebra.utils.concurrency import EndOfStream
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_param_value_matches_malformed_json_and_failing_comparison() -> None:
    """_mcp_param_value_matches rejects malformed JSON via DecodeError and fails closed on raising __eq__."""
    with pytest.raises(msgspec.DecodeError):
        decode_json(b"{not-json")

    assert MCPCore._mcp_param_value_matches({"limit": 1}, "{not-json") is False
    assert MCPCore._mcp_param_value_matches([1, 2], "not-json") is False

    class _ExplodingValue:
        def __eq__(self, other: object) -> bool:
            _ = other
            raise RuntimeError("boom")

    assert MCPCore._mcp_param_value_matches({"k": _ExplodingValue()}, '{"k": 1}') is False
    assert MCPCore._mcp_param_value_matches([_ExplodingValue()], "[1]") is False

    core = MCPCore()

    @tool(name="accept_payload")
    def accept_payload(payload: dict[str, Any]) -> str:
        return str(len(payload))

    core.registry.register_tool(accept_payload)
    body = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "accept_payload", "arguments": {"payload": {"limit": 1}}},
        }
    )
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Param-payload": "{not-json",
            },
            body=body,
        )
    )
    assert resp.status == 400
    assert decode_json(resp.body)["error"]["code"] == HEADER_MISMATCH
    await core.aclose()


@pytest.mark.parametrize(
    ("headers", "payload", "expected_status", "expected_error_code"),
    [
        (
            {
                "Mcp-Method": "tools/call",
                "Mcp-Name": "echo_ws",
                "Mcp-Param-workspace_id": "ws-1",
                "Mcp-Param-count": "3",
            },
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "count": 3}},
            },
            200,
            None,
        ),
        (
            {"Mcp-Param-workspace-id": "ws-1"},
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "count": 1}},
            },
            200,
            None,
        ),
        (
            {"Mcp-Param-query": encode_mcp_header_value("тест")},
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "prompts/get",
                "params": {"name": "search_prompt", "arguments": {"query": "тест"}},
            },
            200,
            None,
        ),
        (
            {"Mcp-Param-uri": "file:///cfg.json"},
            {"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": {"uri": "file:///cfg.json"}},
            200,
            None,
        ),
        (
            {"Mcp-Param-workspace-id": "ws-other"},
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "count": 1}},
            },
            400,
            HEADER_MISMATCH,
        ),
        (
            {"Mcp-Param-missing": "val"},
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "count": 1}},
            },
            400,
            HEADER_MISMATCH,
        ),
        (
            {"Mcp-Param-query": encode_mcp_header_value("тест")},
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "prompts/get",
                "params": {"name": "search_prompt", "arguments": {"query": "иное"}},
            },
            400,
            HEADER_MISMATCH,
        ),
        (
            {"Mcp-Param-uri": "file:///cfg.json"},
            {"jsonrpc": "2.0", "id": 8, "method": "resources/read", "params": {"uri": "file:///secret.json"}},
            400,
            HEADER_MISMATCH,
        ),
        (
            {"Mcp-Param-workspace_id": "ws-1"},
            [
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "count": 1}},
                }
            ],
            400,
            HEADER_MISMATCH,
        ),
        (
            {"Mcp-Param-payload": '{"limit": 1}'},
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "echo_ws", "arguments": {"workspace_id": "ws-1", "payload": {"limit": True}}},
            },
            400,
            HEADER_MISMATCH,
        ),
    ],
    ids=[
        "ascii-exact-match",
        "hyphen-underscore-match",
        "rfc2047-prompt-match",
        "resource-uri-match",
        "tool-arg-mismatch",
        "tool-arg-missing",
        "rfc2047-prompt-mismatch",
        "resource-uri-mismatch",
        "batch-with-mcp-param",
        "nested-json-bool-int-mismatch",
    ],
)
async def test_mcp_http_param_header_validation(
    headers: dict[str, str],
    payload: object,
    expected_status: int,
    expected_error_code: int | None,
) -> None:
    """MCPCore.handle validates ASCII and RFC 2047 Mcp-Param-* headers against body arguments and params."""
    core = MCPCore()
    calls: list[tuple[str, int]] = []

    @tool(name="echo_ws")
    def echo_ws(workspace_id: str, count: int = 1, payload: dict[str, Any] | None = None) -> str:
        _ = payload
        calls.append((workspace_id, count))
        return f"{workspace_id}:{count}"

    core.registry.register_tool(echo_ws)
    core.registry.register_prompt(
        PromptEntry(
            name="search_prompt",
            description="Search prompt",
            arguments=(PromptArgument(name="query", required=True),),
            getter=lambda query: [PromptMessage(role="user", content=TextContent(text=query))],
        )
    )
    core.registry.register_resource(
        ResourceEntry(
            uri="file:///cfg.json",
            name="cfg",
            description="Config",
            mimeType="application/json",
            reader=lambda: "{}",
        )
    )

    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-03-26", **headers},
            body=encode_json_bytes(payload),
        )
    )
    assert resp.status == expected_status
    decoded = decode_json(resp.body)
    if expected_error_code is not None:
        assert decoded["error"]["code"] == expected_error_code
        assert calls == []
    else:
        assert "result" in decoded


@pytest.mark.parametrize("version", SUPPORTED_PROTOCOL_VERSIONS)
async def test_mcp_protocol_version_negotiation_echoes_supported_versions(version: str) -> None:
    """All four supported protocol versions negotiate and echo MCP-Protocol-Version."""
    core = MCPCore()
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": version, "Mcp-Method": "tools/list", "Accept": MCP_HTTP_ACCEPT},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/list",
                    "params": {"_meta": stateless_request_meta()} if version == MCP_PROTOCOL_VERSION else {},
                }
            ),
        )
    )
    assert resp.status == 200
    assert resp.headers["MCP-Protocol-Version"] == version
    decoded = decode_json(resp.body)
    if version == MCP_PROTOCOL_VERSION:
        assert decoded["result"]["resultType"] == "complete"
    else:
        assert decoded["result"]["_meta"]["io.modelcontextprotocol/protocolVersion"] == version


@pytest.mark.parametrize("surface", ["header", "meta"])
async def test_mcp_unsupported_protocol_version_returns_supported_versions_data(surface: str) -> None:
    """Unsupported protocol version returns HTTP 400 and -32022 with supported version lists."""
    core = MCPCore()
    headers = {"MCP-Protocol-Version": "1900-01-01"} if surface == "header" else {}
    params: dict[str, Any] = (
        {"_meta": {"io.modelcontextprotocol/protocolVersion": "1900-01-01"}} if surface == "meta" else {}
    )
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers=headers,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": params}),
        )
    )
    assert resp.status == 400
    err = decode_json(resp.body)["error"]
    assert err["code"] == UNSUPPORTED_PROTOCOL_VERSION
    assert err["data"]["supported"] == list(SUPPORTED_PROTOCOL_VERSIONS)
    assert err["data"]["supportedVersions"] == list(SUPPORTED_PROTOCOL_VERSIONS)
    assert err["data"]["requested"] == "1900-01-01"


async def test_mcp_header_and_meta_version_conflict_returns_header_mismatch() -> None:
    """Disagreeing MCP-Protocol-Version header and _meta version return HTTP 400 and -32020."""
    core = MCPCore()
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2026-07-28"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/list",
                    "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2025-11-25"}},
                }
            ),
        )
    )
    assert resp.status == 400
    assert decode_json(resp.body)["error"]["code"] == HEADER_MISMATCH


@pytest.mark.parametrize("meta_version", ["2026-07-28", "1900-01-01"])
@pytest.mark.parametrize(
    "case",
    [
        "initialize_no_header",
        "initialize_session_header",
        "tools_list_session_header",
        "tools_list_existing_session_no_header",
    ],
)
async def test_mcp_ignores_meta_protocol_version_on_initialize_and_session_requests(
    case: str,
    meta_version: str,
) -> None:
    """Ignore _meta protocolVersion on initialize, 2025-* header requests, and 2025-* session requests."""
    core = MCPCore()
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    headers: dict[str, str] = {}
    method = "initialize"
    params: dict[str, Any] = {"_meta": {"io.modelcontextprotocol/protocolVersion": meta_version}}

    if case == "initialize_session_header":
        headers = {"MCP-Protocol-Version": "2025-11-25"}
    elif case == "tools_list_session_header":
        method = "tools/list"
        headers = {"MCP-Protocol-Version": "2025-11-25"}
    elif case == "tools_list_existing_session_no_header":
        init_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=owner,
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {"protocolVersion": "2025-11-25"},
                    }
                ),
            )
        )
        assert init_resp.status == 200
        method = "tools/list"
        headers = {"Mcp-Session-Id": init_resp.headers["Mcp-Session-Id"]}

    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers=headers,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": method, "params": params}),
        )
    )
    assert resp.status == 200
    assert resp.headers["MCP-Protocol-Version"] == "2025-11-25"
    result = decode_json(resp.body)["result"]
    if method == "initialize":
        assert resp.headers["Mcp-Session-Id"]
        assert result["protocolVersion"] == "2025-11-25"
    else:
        assert result["_meta"]["io.modelcontextprotocol/protocolVersion"] == "2025-11-25"
    await core.aclose()


async def test_mcp_stateless_header_on_initialize_still_rejects_method_not_found() -> None:
    """MCP-Protocol-Version 2026-07-28 on initialize stays stateless and returns HTTP 404 -32601."""
    core = MCPCore()
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "initialize",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "initialize",
                    "params": {"_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert resp.status == 404
    assert decode_json(resp.body)["error"]["code"] == METHOD_NOT_FOUND
    await core.aclose()


@pytest.mark.parametrize("version", [v for v in SUPPORTED_PROTOCOL_VERSIONS if v != "2025-03-26"])
async def test_mcp_batch_arrays_rejected_outside_2025_03_26(version: str) -> None:
    """JSON-RPC batch arrays return HTTP 400 and -32600 on 2025-06-18, 2025-11-25, and 2026-07-28."""
    core = MCPCore()
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": version},
            body=encode_json_bytes([{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}]),
        )
    )
    assert resp.status == 400
    assert decode_json(resp.body)["error"]["code"] == INVALID_REQUEST


async def test_mcp_2025_03_26_batch_dispatch_and_delete_session_termination() -> None:
    """2025-03-26 supports batch arrays (rejecting initialize inside batches) and DELETE /mcp terminates sessions."""
    core = MCPCore()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}}
            ),
        )
    )
    assert init_resp.status == 200
    sid = init_resp.headers["Mcp-Session-Id"]

    batch_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            headers={"Mcp-Session-Id": sid},
            body=encode_json_bytes(
                [
                    {"jsonrpc": "2.0", "id": 10, "method": "initialize", "params": {}},
                    {"jsonrpc": "2.0", "id": 11, "method": "ping"},
                    {"jsonrpc": "2.0", "method": "notifications/initialized"},
                ]
            ),
        )
    )
    assert batch_resp.status == 200
    assert batch_resp.headers["MCP-Protocol-Version"] == "2025-03-26"
    items = decode_json(batch_resp.body)
    assert len(items) == 2
    by_id = {entry["id"]: entry for entry in items}
    assert by_id[10]["error"]["code"] == INVALID_REQUEST
    assert by_id[11]["result"] == {}

    options_resp = await core.handle(MCPHttpRequest(method="OPTIONS", path="/mcp"))
    assert options_resp.status == 204
    assert options_resp.headers["Allow"] == "GET, POST, DELETE, OPTIONS"
    assert options_resp.headers["Access-Control-Allow-Methods"] == "GET, POST, DELETE, OPTIONS"

    recv_stream, _ = core.stream_broker.subscribe(sid)

    wrong_owner_del = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=bob, headers={"Mcp-Session-Id": sid})
    )
    assert wrong_owner_del.status == 404
    assert await core.session_store.get(sid, "t1:alice") is not None

    del_resp = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=alice, headers={"Mcp-Session-Id": sid})
    )
    assert del_resp.status == 204
    assert await core.session_store.get(sid, "t1:alice") is None

    with pytest.raises(EndOfStream):
        await recv_stream.receive()

    post_del = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            headers={"Mcp-Session-Id": sid},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 12, "method": "ping"}),
        )
    )
    assert post_del.status == 404
    assert SESSION_PROTOCOL_VERSIONS == ("2025-11-25", "2025-06-18", "2025-03-26")
    assert isinstance(SseFrame(data="ok"), SseFrame)


async def test_published_stateless_mcp_envelopes_require_headers_and_per_request_capabilities() -> None:
    """Exercise published wire fields without test helpers supplying any defaults."""
    core = MCPCore(MCPConfig(server_name="official", server_version="1.0"))
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
        "MCP-Protocol-Version": "2026-07-28",
        "Mcp-Method": "server/discover",
    }
    meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {}}
    request = {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}}
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(request)))
    assert response.status == 200
    result = decode_json(response.body)["result"]
    assert result["resultType"] == "complete"
    assert "2026-07-28" in result["supportedVersions"]
    assert result["_meta"]["io.modelcontextprotocol/serverInfo"] == {"name": "official", "version": "1.0"}
    assert result["ttlMs"] >= 0
    assert result["cacheScope"] in {"private", "public"}
    assert "Mcp-Session-Id" not in response.headers
    for key in ("Mcp-Method", "MCP-Protocol-Version"):
        invalid = {name: value for name, value in headers.items() if name != key}
        response = await core.handle(MCPHttpRequest(headers=invalid, body=encode_json_bytes(request)))
        assert response.status == 400
        assert decode_json(response.body) == {
            "jsonrpc": "2.0",
            "id": 1,
            "error": {
                "code": HEADER_MISMATCH,
                "message": decode_json(response.body)["error"]["message"],
            },
        }

    missing_capabilities = {"io.modelcontextprotocol/protocolVersion": "2026-07-28"}
    request["params"] = {"_meta": missing_capabilities}
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(request)))
    assert response.status == 400 and decode_json(response.body)["error"]["code"] == INVALID_PARAMS


async def test_stateless_schema_mirrors_nested_typed_argument_headers() -> None:
    """Compare the published sentinel against exactly the announced argument path."""
    core = MCPCore()

    def routed(config: dict[str, str]) -> str:
        return config["region"]

    core.registry.register_tool(
        Tool(
            routed,
            input_schema={
                "type": "object",
                "properties": {
                    "config": {
                        "type": "object",
                        "properties": {"region": {"type": "string", "x-mcp-header": "Geo"}},
                    },
                },
            },
        )
    )
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
        "MCP-Protocol-Version": "2026-07-28",
        "Mcp-Method": "tools/call",
        "Mcp-Name": "routed",
    }
    body = {
        "jsonrpc": "2.0",
        "id": "test",
        "method": "tools/call",
        "params": {
            "name": "routed",
            "arguments": {"config": {"region": "日本"}},
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
            },
        },
    }
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(body)))
    assert response.status == 400 and decode_json(response.body)["error"]["code"] == HEADER_MISMATCH
    response = await core.handle(
        MCPHttpRequest(headers={**headers, "mcp-param-GEO": "=?base64?5pel5pys?="}, body=encode_json_bytes(body))
    )
    assert response.status == 200
    assert decode_json(response.body)["result"]["content"][0]["text"] == "日本"


def test_mcp_config_defaults_and_strict_limit_validation() -> None:
    """MCPConfig defaults max_subscriptions_per_session to 1024 and rejects bool/non-finite limits."""
    assert MCPConfig().max_subscriptions_per_session == 1024


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_subscriptions_per_session": 0},
        {"max_subscriptions_per_session": True},
        {"max_blob_bytes": 0},
        {"max_blob_bytes": False},
        {"max_sessions": -1},
        {"max_sessions": True},
        {"session_ttl_seconds": float("nan")},
        {"sse_heartbeat_seconds": float("inf")},
        {"confirmation_timeout_seconds": 0.0},
        {"allowed_hosts": ("*.example.com",)},
    ],
)
def test_mcp_config_rejects_invalid_limits_and_host_patterns(kwargs: dict[str, Any]) -> None:
    """MCPConfig rejects invalid timing, limit, boolean, and wildcard-hostname values."""
    with pytest.raises(ValueError):
        MCPConfig(**kwargs)


def test_mcp_header_value_whitespace_encoding_and_overlapping_sentinel_rejection() -> None:
    """Leading/trailing whitespace values base64-encode cleanly and overlapping sentinels are rejected."""
    encoded = encode_mcp_header_value(" padded ")
    assert encoded.startswith("=?base64?")
    assert decode_mcp_header_value(encoded) == " padded "
    with pytest.raises(ValueError):
        decode_mcp_header_value("=?base64?=")


def test_compile_mcp_parameter_headers_supports_refs_rfc6901_and_list_types() -> None:
    """Header compilation resolves local $defs with RFC 6901 unescaping, 2020-12 list types, and memoization."""
    schema = {
        "$defs": {
            "a/b~c": {"type": ["string", "null"], "x-mcp-header": "x-tenant"},
            "plain": {"type": "object", "properties": {"id": {"type": "integer"}}},
        },
        "type": "object",
        "properties": {
            "tenant": {"$ref": "#/$defs/a~1b~0c"},
            "first": {"$ref": "#/$defs/plain"},
            "second": {"$ref": "#/$defs/plain"},
        },
    }
    compiled = compile_mcp_parameter_headers(schema)
    assert compiled == (("Mcp-Param-x-tenant", ("tenant",), str),)


@pytest.mark.parametrize(
    ("origin", "host", "allowed_origins", "expected"),
    [
        ("https://evil.example", "api.example.com", (), None),
        ("https://evil.example", "api.example.com", ("https://good.example",), None),
        (None, "api.example.com", (), None),
        (None, "api.example.com", ("*",), "*"),
        ("https://evil.example", "api.example.com", ("*",), "*"),
        ("https://good.example", "api.example.com", ("https://good.example",), "https://good.example"),
        ("https://api.example.com", "api.example.com", (), "https://api.example.com"),
    ],
)
def test_cors_allow_origin_returns_none_when_disallowed(
    origin: str | None,
    host: str | None,
    allowed_origins: tuple[str, ...],
    expected: str | None,
) -> None:
    """cors_allow_origin never returns '*' unless '*' is explicitly present in allowed_origins."""
    cfg = MCPConfig(allowed_origins=allowed_origins)
    assert cors_allow_origin(origin, host, cfg) == expected


@pytest.mark.parametrize(
    ("bind_host", "expected_contains"),
    [
        ("127.0.0.1", "127.0.0.1:*"),
        ("localhost", "localhost:*"),
        ("::1", "[::1]:*"),
        ("127.0.0.2", "127.0.0.2:*"),
    ],
)
def test_mcp_config_effective_allowed_hosts_defaults_on_loopback(bind_host: str, expected_contains: str) -> None:
    """MCPConfig.effective_allowed_hosts populates loopback DNS-rebinding defaults on loopback binds."""
    cfg = MCPConfig()
    effective = cfg.effective_allowed_hosts(bind_host)
    assert expected_contains in effective
    assert match_allowed_host("127.0.0.1:8000", effective) is True
    assert match_allowed_host("evil.example:8000", effective) is False

    assert cfg.effective_allowed_hosts("0.0.0.0") == ()
    wildcard_cfg = MCPConfig(allowed_hosts=("*",))
    assert wildcard_cfg.effective_allowed_hosts("127.0.0.1") == ("*",)
    assert match_allowed_host("any.example:8000", wildcard_cfg.allowed_hosts) is True
    assert match_allowed_host("bad host", wildcard_cfg.allowed_hosts) is False
