"""Unit tests for MCPCore HTTP handling, ETag page caching, CORS origins, and host validation."""

from typing import Any, cast

import pytest

from tests._support.http import post_mcp, registry_tool, stateless_mcp_request
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    LoweredHeaders,
)
from vertebra.agent.core.guards import (
    PermissionDeniedError,
    RequireRoles,
    authorize,
)
from vertebra.agent.core.schema import SchemaDigestCache, ToolSpec, tool
from vertebra.agent.mcp import (
    HEADER_MISMATCH,
    UNSUPPORTED_PROTOCOL_VERSION,
    MCPConfig,
    MCPCore,
    MCPHttpHandler,
    MCPHttpRequest,
    MCPHttpResponse,
    ToolRegistry,
    decode_mcp_header_value,
    encode_mcp_header_value,
)
from vertebra.agent.mcp.auth import MCPAuthPolicy, OAuthServerMetadata
from vertebra.agent.mcp.context import MCPContext
from vertebra.agent.mcp.middleware import MCPCallNext, MCPMiddleware
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    stateless_request_meta,
)
from vertebra.framework.security import AuthenticatedPrincipal
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_http_handler_conformance_and_negative_cases() -> None:
    """Verify MCPCore.handle and MCPHttpHandler headers validation, ETag 304 caching, and Origin validation."""
    core = MCPCore(config=MCPConfig(allowed_origins=("https://app.example.com",)))
    handler = MCPHttpHandler(core)

    default_core = MCPCore()
    cross_origin_default = await post_mcp(
        default_core,
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
        headers={"Origin": "https://evil.example.com", "Host": "api.example.com"},
    )
    assert cross_origin_default.status == 403

    same_origin_default = await post_mcp(
        default_core,
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
        headers={"Origin": "https://api.example.com", "Host": "api.example.com"},
    )
    assert same_origin_default.status == 200

    async def _hpost(headers: dict[str, str], body: bytes) -> tuple[int, dict[str, str], bytes]:
        status, resp_headers, resp_body = await handler.handle_request("POST", "/mcp", headers, body)
        assert isinstance(resp_body, bytes)
        return status, resp_headers, resp_body

    disallowed_status, _, _ = await _hpost(
        {"Origin": "https://evil.example.com"},
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
    )
    assert disallowed_status == 403

    proto_status, _, proto_body = await _hpost(
        {"Origin": "https://app.example.com", "MCP-Protocol-Version": "2025-01-01"},
        b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}',
    )
    assert proto_status == 400
    assert decode_json(proto_body)["error"]["code"] == UNSUPPORTED_PROTOCOL_VERSION

    meta_proto_resp = await post_mcp(
        core,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2024-11-05"}},
        },
        headers={"Origin": "https://app.example.com"},
    )
    assert meta_proto_resp.status == 400
    assert decode_json(meta_proto_resp.body)["error"]["code"] == HEADER_MISMATCH

    method_status, _, method_body = await _hpost(
        {"Origin": "https://app.example.com", "Mcp-Method": "tools/list"},
        b'{"jsonrpc":"2.0","id":1,"method":"prompts/list"}',
    )
    assert method_status == 400
    assert decode_json(method_body)["error"]["code"] == HEADER_MISMATCH

    name_status, _, name_body = await _hpost(
        {"Origin": "https://app.example.com", "Mcp-Method": "prompts/get", "Mcp-Name": "wrong_name"},
        b'{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"correct_name"}}',
    )
    assert name_status == 400
    assert decode_json(name_body)["error"]["code"] == HEADER_MISMATCH

    encoded_non_ascii = encode_mcp_header_value("тест")
    assert decode_mcp_header_value(encoded_non_ascii) == "тест"

    get_status, get_headers, _ = await handler.handle_request("GET", "/mcp", {}, b"")
    assert get_status == 405
    assert "POST" in get_headers.get("Allow", "")

    notif_resp = await post_mcp(
        core, b'{"jsonrpc":"2.0","method":"notifications/initialized"}', headers={"Origin": "https://app.example.com"}
    )
    assert notif_resp.status == 202
    assert notif_resp.body == b""

    batch_resp = await post_mcp(
        core, b'[{"jsonrpc":"2.0","id":1,"method":"tools/list"}]', headers={"Origin": "https://app.example.com"}
    )
    assert batch_resp.status == 400

    discovery_headers, discovery_body = stateless_mcp_request("server/discover")
    discover_status, discover_headers, _ = await _hpost(
        {**discovery_headers, "Origin": "https://app.example.com"},
        discovery_body,
    )
    assert discover_status == 200
    etag = discover_headers.get("ETag")
    assert etag is not None

    _, new_id_body = stateless_mcp_request("server/discover", request_id=2)
    not_mod_status, _, not_mod_body = await _hpost(
        {**discovery_headers, "Origin": "https://app.example.com", "If-None-Match": etag},
        new_id_body,
    )
    assert not_mod_status == 304
    assert not_mod_body == b""

    @tool(name="admin_only", description="Admin tool", guards=(RequireRoles("admin"),))
    def admin_only() -> str:
        return "secret-ok"

    core.registry.register_tool(admin_only)
    spec = core.registry.get_spec("admin_only")
    assert spec is not None
    viewer_ctx = AgentContext(identity=CallerIdentity(user_id="bob", roles=("viewer",)))
    with pytest.raises(PermissionDeniedError):
        await authorize(viewer_ctx, spec)

    admin_ctx = AgentContext(identity=CallerIdentity(user_id="alice", roles=("admin",)))
    await authorize(admin_ctx, spec)


_CALC_ADD_CALL = {
    "jsonrpc": "2.0",
    "id": 7,
    "method": "tools/call",
    "params": {"name": "calc_add", "arguments": {"a": 1, "b": 2}},
}


@pytest.mark.parametrize(
    "payload",
    [
        {
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {"params": {"name": "calc_add", "arguments": {"a": 1, "b": 2}}},
        },
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"arguments": {"a": 1, "b": 2}}},
        [_CALC_ADD_CALL],
    ],
    ids=["nested-params", "missing-name", "batch-body"],
)
async def test_mcp_http_handler_rejects_mcp_name_without_body_name(payload: object) -> None:
    """An Mcp-Name header with no matching body name, or on a batch body, is rejected before the tool runs."""
    service = MCPCore()
    calls: list[tuple[int, int]] = []

    @tool(name="calc_add", description="Add two integers")
    def add(a: int, b: int) -> int:
        calls.append((a, b))
        return a + b

    service.registry.register_tool(add)
    handler = MCPHttpHandler(service)
    status, _, raw = await handler.handle_request(
        "POST",
        "/mcp",
        {"Mcp-Method": "tools/call", "Mcp-Name": "other"},
        encode_json_bytes(payload),
    )
    assert status == 400
    assert isinstance(raw, bytes)
    decoded = decode_json(raw)
    assert decoded["error"]["code"] == HEADER_MISMATCH
    assert calls == []


class _RecordingDigestCache:
    """Schema digest cache wrapper that counts ``combined_etag`` reads."""

    def __init__(self) -> None:
        self.inner = SchemaDigestCache()
        self.etag_reads = 0

    def put(self, key: str, payload: bytes) -> tuple[int, str]:
        return self.inner.put(key, payload)

    def combined_etag(self) -> str:
        self.etag_reads += 1
        return self.inner.combined_etag()


class _RecordingRegistry(ToolRegistry):
    """Track tool projections so tests can distinguish page reads from rebuilds."""

    __slots__ = ("projected",)

    def __init__(self) -> None:
        super().__init__()
        self.projected: list[str] = []

    def project_mcp_tool(self, spec: ToolSpec, *, apps_enabled: bool, a2ui_enabled: bool = False) -> dict[str, Any]:
        self.projected.append(spec.name)
        return super().project_mcp_tool(spec, apps_enabled=apps_enabled, a2ui_enabled=a2ui_enabled)


def _catalog_core(tool_count: int = 3) -> tuple[MCPCore, list[str]]:
    """Build a core and expose the names projected by its registry."""
    registry = _RecordingRegistry()
    core = MCPCore(registry=registry)
    for index in range(tool_count):
        registry.register_tool(registry_tool(f"tool_{index:02}"))
    return core, registry.projected


async def test_stateless_tools_list_serves_cached_page_bytes_and_answers_304_first() -> None:
    """A warm tools/list returns identical bytes without projecting tools, and a matching ETag gets 304."""
    core, projected = _catalog_core()
    first = await post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    built = len(projected)
    second = await post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert first.status == second.status == 200
    assert first.body == second.body
    assert len(projected) == built == 3
    etag = first.headers["ETag"]
    assert second.headers["ETag"] == etag
    not_modified = await post_mcp(
        core, {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}, headers={"If-None-Match": etag}
    )
    assert (not_modified.status, not_modified.body, not_modified.headers["ETag"]) == (304, b"", etag)
    assert len(projected) == built
    star = await post_mcp(
        core, {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}, headers={"If-None-Match": "*"}
    )
    assert star.status == 304


async def test_stateless_page_cache_rebuilds_after_registration_and_matches_uncached_body() -> None:
    """A registration invalidates the page, and the cached body equals a freshly built one."""
    core, _ = _catalog_core()
    first = await post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    core.registry.register_tool(registry_tool("tool_new"))
    refreshed = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        headers={"If-None-Match": first.headers["ETag"]},
    )
    assert refreshed.status == 200
    names = [item["name"] for item in decode_json(refreshed.body)["result"]["tools"]]
    assert names[-1] == "tool_new"
    assert refreshed.headers["ETag"] != first.headers["ETag"]
    cached = await post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    core._pages.clear()
    rebuilt = await post_mcp(core, {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert decode_json(cached.body) == decode_json(rebuilt.body)


async def test_stateless_pages_share_bytes_across_owners_with_owner_scoped_etags() -> None:
    """Two authenticated owners get the same page body and different entity tags."""
    core, projected = _catalog_core()
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t"))
    frame = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
    for_alice = await post_mcp(core, frame, context=alice)
    built = len(projected)
    for_bob = await post_mcp(core, frame, context=bob)
    assert for_alice.body == for_bob.body
    assert len(projected) == built
    assert for_alice.headers["ETag"] != for_bob.headers["ETag"]


async def test_session_tool_call_skips_registry_etag_and_session_list_answers_304() -> None:
    """Session-mode tools/call reads no registry ETag; tools/list with a matching ETag gets 304."""
    recording = _RecordingDigestCache()
    core = MCPCore(registry=ToolRegistry(schema_cache=cast("Any", recording)))
    core.registry.register_tool(registry_tool("echo"))
    init = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        headers={"MCP-Protocol-Version": "2025-11-25"},
    )
    session_headers = {"Mcp-Session-Id": init.headers["Mcp-Session-Id"], "MCP-Protocol-Version": "2025-11-25"}
    recording.etag_reads = 0
    called = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "echo", "arguments": {"value": "x"}}},
        headers=session_headers,
    )
    assert called.status == 200
    assert recording.etag_reads == 0
    listed = await post_mcp(core, {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}, headers=session_headers)
    assert listed.status == 200
    cached = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 4, "method": "tools/list"},
        headers={**session_headers, "If-None-Match": listed.headers["ETag"]},
    )
    assert cached.status == 304


async def test_mcp_cors_origin_validation_duplicates_and_vary_header() -> None:
    """MCPCore and MCPAuthPolicy reject duplicate/CRLF Origin headers and emit Vary: Origin on reflection."""
    core = MCPCore(config=MCPConfig(allowed_origins=("https://app.example.com",)))
    dup_headers = LoweredHeaders.from_pairs(
        [("origin", "https://app.example.com"), ("origin", "https://evil.example.com")],
        lowered=True,
    )
    dup_resp = await core.handle(MCPHttpRequest(method="OPTIONS", path="/mcp", headers=dup_headers, body=b""))
    assert dup_resp.status == 403

    crlf_resp = await core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://app.example.com\r\nX: 1"}, body=b"")
    )
    assert crlf_resp.status == 403

    ok_resp = await core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://app.example.com"}, body=b"")
    )
    assert ok_resp.status == 204
    assert ok_resp.headers["Access-Control-Allow-Origin"] == "https://app.example.com"
    assert ok_resp.headers["Vary"] == "Origin"

    wildcard_core = MCPCore(config=MCPConfig(allowed_origins=("*",)))
    wc_resp = await wildcard_core.handle(
        MCPHttpRequest(method="OPTIONS", path="/mcp", headers={"origin": "https://any.example.com"}, body=b"")
    )
    assert wc_resp.status == 204
    assert wc_resp.headers["Access-Control-Allow-Origin"] == "*"
    assert "Vary" not in wc_resp.headers

    policy = MCPAuthPolicy(
        resource="https://mcp.example.com/mcp",
        metadata=OAuthServerMetadata(
            issuer="https://auth.example.com",
            token_endpoint="https://auth.example.com/token",
            grant_types=("client_credentials",),
            auth_methods=("client_secret_basic",),
        ),
        verify_access=lambda _tok: AuthenticatedPrincipal(sub="u"),
    )
    unvalidated = await policy.authorize({"origin": "https://untrusted.example.com"})
    assert not isinstance(unvalidated, CallerIdentity)
    assert unvalidated.status == 401
    assert unvalidated.headers["Access-Control-Allow-Origin"] == "*"

    crlf_challenge = await policy.authorize({"origin": "https://evil.example.com\r\nInjected: 1"})
    assert not isinstance(crlf_challenge, CallerIdentity)
    assert "Access-Control-Allow-Origin" not in crlf_challenge.headers

    dup_challenge = await policy.authorize(dup_headers)
    assert not isinstance(dup_challenge, CallerIdentity)
    assert "Access-Control-Allow-Origin" not in dup_challenge.headers

    await core.aclose()
    await wildcard_core.aclose()


async def test_stateless_cache_tags_do_not_replay_another_callers_representation() -> None:
    """Reusing an application context does not carry an earlier request's MCP metadata."""
    core = MCPCore()
    alice = AgentContext(CallerIdentity(tenant_id="team", user_id="alice", auth_scheme="jwt"))
    bob = AgentContext(CallerIdentity(tenant_id="team", user_id="bob", auth_scheme="jwt"))
    headers = {"Accept": MCP_HTTP_ACCEPT, "MCP-Protocol-Version": MCP_PROTOCOL_VERSION, "Mcp-Method": "tools/list"}
    payload = {
        "jsonrpc": "2.0",
        "id": 11,
        "method": "tools/list",
        "params": {"_meta": stateless_request_meta(capabilities={"roots": {}})},
    }
    received = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(payload), context=alice))
    assert decode_json(received.body)["result"]["cacheScope"] == "private"
    assert alice.metadata == {}
    headers["If-None-Match"] = received.headers["ETag"]
    payload["id"] = 12
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(payload), context=alice))
    assert response.status == 304
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(payload), context=bob))
    assert response.status == 200 and response.headers["ETag"] != received.headers["ETag"]


@pytest.mark.parametrize("if_none_match", ["*", '""'])
async def test_stateless_list_error_is_never_answered_not_modified(if_none_match: str) -> None:
    """A stateless list that fails returns its JSON-RPC error even for a wildcard or empty ``If-None-Match``."""
    core = MCPCore()
    headers = {
        "Accept": MCP_HTTP_ACCEPT,
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": "tools/list",
        "If-None-Match": if_none_match,
    }
    payload = {
        "jsonrpc": "2.0",
        "id": 13,
        "method": "tools/list",
        "params": {"cursor": "not-a-cursor", "_meta": stateless_request_meta()},
    }
    response = await core.handle(MCPHttpRequest(headers=headers, body=encode_json_bytes(payload)))
    assert response.status != 304
    assert "error" in decode_json(response.body)
    assert "ETag" not in response.headers
    await core.aclose()


@pytest.mark.parametrize("method", ["POST", "GET", "DELETE"])
@pytest.mark.parametrize(
    ("allowed_hosts", "host", "expect_allowed"),
    [
        (("example.com",), "EXAMPLE.COM", True),
        (("example.com",), "evil.com", False),
        (("localhost:*",), "localhost", True),
        (("localhost:*",), "localhost:8080", True),
        (("localhost:*",), "localhost:99999", False),
        (("[::1]:*",), "[::1]:3000", True),
        (("[::1]:*",), "[::1]", True),
        (("[::1]:*",), "[::2]:3000", False),
        (("api.example.com:8443",), "api.example.com:8443", True),
        (("api.example.com:8443",), "api.example.com:443", False),
    ],
)
async def test_mcp_allowed_hosts_enforced_across_http_methods(
    method: str,
    allowed_hosts: tuple[str, ...],
    host: str,
    expect_allowed: bool,
) -> None:
    """MCPConfig.allowed_hosts matches exact, case-insensitive, and wildcard-port patterns and returns 403."""
    core = MCPCore(config=MCPConfig(allowed_hosts=allowed_hosts))
    body = b'{"jsonrpc":"2.0","id":1,"method":"ping"}' if method == "POST" else b""
    resp = await core.handle(MCPHttpRequest(method=method, path="/mcp", headers={"Host": host}, body=body))
    if expect_allowed:
        assert resp.status != 403
    else:
        assert resp.status == 403
        assert resp.body == b"Host not allowed"
    await core.aclose()


@pytest.mark.parametrize("method", ["POST", "GET", "DELETE", "OPTIONS"])
async def test_mcp_duplicate_host_rejected_even_when_allowed_hosts_empty(method: str) -> None:
    """MCPCore.reject_early and handle reject duplicate Host headers unconditionally when allowed_hosts is empty."""
    core = MCPCore(config=MCPConfig(allowed_hosts=()))
    dup_headers = LoweredHeaders.from_pairs(
        [("host", "a.example.com"), ("host", "b.example.com")],
        lowered=True,
    )
    early = core.reject_early(method, dup_headers)
    assert early is not None
    assert early.status == 403
    assert early.body == b"Host not allowed"

    body = b'{"jsonrpc":"2.0","id":1,"method":"ping"}' if method == "POST" else b""
    resp = await core.handle(MCPHttpRequest(method=method, path="/mcp", headers=dup_headers, body=body))
    assert resp.status == 403
    assert resp.body == b"Host not allowed"
    await core.aclose()


async def test_stateful_post_skips_lazy_sse_when_client_lacks_sampling_and_elicitation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clients without sampling, elicitation, or roots bypass lazy SSE when logging is disabled."""
    core = MCPCore(config=MCPConfig(logging=False))
    lazy_calls = 0
    original_lazy = core._dispatch_stateful_post_with_lazy_sse

    async def _tracked_lazy(**kwargs: Any) -> MCPHttpResponse:
        nonlocal lazy_calls
        lazy_calls += 1
        return await original_lazy(**kwargs)

    monkeypatch.setattr(core, "_dispatch_stateful_post_with_lazy_sse", _tracked_lazy)

    @tool(name="ping_tool")
    def ping_tool() -> str:
        return "pong"

    core.registry.register_tool(ping_tool)
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))

    plain_init = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "capabilities": {}},
                }
            ),
        )
    )
    plain_sid = plain_init.headers["Mcp-Session-Id"]
    plain_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": plain_sid,
                "Accept": "application/json, text/event-stream",
            },
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "ping_tool"}}
            ),
        )
    )
    assert plain_resp.status == 200
    assert lazy_calls == 0

    sampling_init = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "capabilities": {"sampling": {}}},
                }
            ),
        )
    )
    sampling_sid = sampling_init.headers["Mcp-Session-Id"]
    sampling_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": sampling_sid,
                "Accept": "application/json, text/event-stream",
            },
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "ping_tool"}}
            ),
        )
    )
    assert sampling_resp.status == 200
    assert lazy_calls == 1

    roots_init = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-11-25", "capabilities": {"roots": {}}},
                }
            ),
        )
    )
    roots_sid = roots_init.headers["Mcp-Session-Id"]
    roots_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": roots_sid,
                "Accept": "application/json, text/event-stream",
            },
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "ping_tool"}}
            ),
        )
    )
    assert roots_resp.status == 200
    assert lazy_calls == 2
    await core.aclose()

    logging_core = MCPCore(config=MCPConfig(logging=True))
    logging_core.registry.register_tool(ping_tool)
    logging_lazy_calls = 0
    orig_logging_lazy = logging_core._dispatch_stateful_post_with_lazy_sse

    async def _tracked_logging_lazy(**kwargs: Any) -> MCPHttpResponse:
        nonlocal logging_lazy_calls
        logging_lazy_calls += 1
        return await orig_logging_lazy(**kwargs)

    monkeypatch.setattr(logging_core, "_dispatch_stateful_post_with_lazy_sse", _tracked_logging_lazy)
    try:
        log_init = await logging_core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=owner,
                body=encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "initialize",
                        "params": {"protocolVersion": "2025-11-25", "capabilities": {}},
                    }
                ),
            )
        )
        log_sid = log_init.headers["Mcp-Session-Id"]
        log_resp = await logging_core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=owner,
                headers={
                    "MCP-Protocol-Version": "2025-11-25",
                    "Mcp-Session-Id": log_sid,
                    "Accept": "application/json, text/event-stream",
                },
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "ping_tool"}}
                ),
            )
        )
        assert log_resp.status == 200
        assert logging_lazy_calls == 1
    finally:
        await logging_core.aclose()


class _RecordingMetadataMiddleware(MCPMiddleware):
    """Record a snapshot of ``MCPContext.metadata`` per dispatched request."""

    def __init__(self) -> None:
        self.snapshots: list[tuple[str | None, dict[str, Any]]] = []

    async def on_message(
        self,
        context: MCPContext,
        params: dict[str, Any],
        call_next: MCPCallNext,
    ) -> Any:
        self.snapshots.append((context.method, dict(context.metadata)))
        return await call_next(context, params)


@pytest.mark.parametrize("meta_version", ["2025-06-18", "2026-07-28", "1900-01-01"])
async def test_session_and_initialize_metadata_not_poisoned_by_meta_protocol_version(
    meta_version: str,
) -> None:
    """_meta protocolVersion is never recorded as mcp_explicit_protocol_version in session mode."""
    recorder = _RecordingMetadataMiddleware()
    core = MCPCore(middleware=(recorder,))
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))

    init_default = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": meta_version}},
                }
            ),
        )
    )
    assert init_default.status == 200
    assert decode_json(init_default.body)["result"]["protocolVersion"] == "2025-11-25"
    init_method, init_meta = recorder.snapshots[-1]
    assert init_method == "initialize"
    assert "mcp_explicit_protocol_version" not in init_meta

    init_2025_06 = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-06-18"},
                }
            ),
        )
    )
    assert init_2025_06.status == 200
    sid = init_2025_06.headers["Mcp-Session-Id"]

    no_header_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"Mcp-Session-Id": sid},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/list",
                    "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": meta_version}},
                }
            ),
        )
    )
    assert no_header_resp.status == 200
    assert no_header_resp.headers["MCP-Protocol-Version"] == "2025-06-18"
    no_header_method, no_header_meta = recorder.snapshots[-1]
    assert no_header_method == "tools/list"
    assert no_header_meta["mcp_protocol_version"] == "2025-06-18"
    assert "mcp_explicit_protocol_version" not in no_header_meta

    with_header_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-06-18"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/list",
                    "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": meta_version}},
                }
            ),
        )
    )
    assert with_header_resp.status == 200
    assert with_header_resp.headers["MCP-Protocol-Version"] == "2025-06-18"
    header_method, header_meta = recorder.snapshots[-1]
    assert header_method == "tools/list"
    assert header_meta["mcp_explicit_protocol_version"] == "2025-06-18"
    await core.aclose()
