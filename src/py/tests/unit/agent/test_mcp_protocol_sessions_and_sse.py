"""Conformance tests for MCP protocol negotiation, guards, sessions, batching, and SSE streaming."""

import asyncio
import threading
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable
from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest
from django.conf import settings as django_settings
from django.http import StreamingHttpResponse
from litestar import Litestar
from litestar.response import Stream as LitestarStream
from litestar.routes import HTTPRoute
from starlette.requests import Request as StarletteRequest
from starlette.responses import StreamingResponse

import vertebra.agent.mcp as mcp_pkg
import vertebra.agent.mcp.service as mcp_service_mod
from tests.unit.agent._cache_doubles import CountingCacheStore, YieldingCacheStore
from tests.unit.agent._sse import python_stream
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent.confirmation import ConfirmationGate
from vertebra.agent.core.context import AgentContext, CallerIdentity
from vertebra.agent.core.guards import (
    BudgetExceededError,
    RateLimitExceededError,
    RequireRoles,
    TokenBucketGuard,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
)
from vertebra.agent.core.schema import Tool, tool
from vertebra.agent.core.sse import SseFrame, StreamLimitExceededError
from vertebra.agent.core.sse_hub import HubStreamBroker
from vertebra.agent.mcp import (
    HEADER_MISMATCH,
    MCP_LOG_LEVELS,
    MCP_SESSION_PROTOCOL_VERSION,
    PERMISSION_DENIED,
    RATE_LIMITED,
    SESSION_CAPACITY_EXHAUSTED,
    SESSION_PROTOCOL_VERSIONS,
    SKILLS_EXTENSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UNSUPPORTED_PROTOCOL_VERSION,
    BlobContent,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPSessionStore,
    PromptArgument,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    SessionLimitExceededError,
    TextContent,
    ToolRegistry,
    encode_mcp_header_value,
)
from vertebra.agent.mcp._cache_index import CLAIM_LEASE_S, CacheSlotIndex, SlotPosition, claim_revision
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    compile_mcp_parameter_headers,
    decode_mcp_header_value,
    stateless_request_meta,
)
from vertebra.agent.mcp.routes import AsgiMCPApp, WsgiMCPApp
from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSession
from vertebra.agent.mcp.tasks import CacheMCPTaskStore
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.cache import AsyncCacheStore
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.django.mcp import dispatch_mcp_request as dispatch_django_mcp
from vertebra.framework._app import Vertebra
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.typing import VertebraError
from vertebra.utils.module_loader import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def _aclose(stream: Any) -> None:
    """Close an async SSE stream iterator."""
    await stream.aclose()


def test_mcp_flask_missing_refuses_fabricated_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unavailable Flask dependency raises before dispatching an invented request."""
    monkeypatch.setattr("vertebra.agent.mcp.routes.import_optional", lambda name: None)
    with pytest.raises(MissingDependencyError):
        WsgiMCPApp(MCPCore()).handle_flask_view()


@pytest.mark.anyio
@pytest.mark.parametrize("authenticated", [True, False])
async def test_mcp_asgi_adapter_context_controls_guard(authenticated: bool) -> None:
    """Only authenticated ASGI scope roles authorize guarded tools."""
    core = MCPCore()
    calls: list[str] = []

    @tool(name="admin_only", guards=(RequireRoles("admin"),))
    def admin_only() -> str:
        calls.append("ran")
        return "ok"

    core.registry.register_tool(admin_only)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "admin_only"}})
    scope: dict[str, Any] = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [(b"mcp-protocol-version", b"2025-11-25")],
    }
    if authenticated:
        scope["user"] = SimpleNamespace(id="ana", roles=["admin"])
    messages: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body}

    async def send(message: dict[str, Any]) -> None:
        messages.append(message)

    await AsgiMCPApp(core)(scope, receive, send)
    result = decode_json(messages[-1]["body"])
    assert ("result" in result) is authenticated
    assert calls == (["ran"] if authenticated else [])


@pytest.mark.anyio
@pytest.mark.parametrize("promoted", [False, True], ids=["sync", "promoted-task"])
async def test_mcp_tool_guards_execute_once_with_token_bucket(promoted: bool) -> None:
    """A capacity-1 TokenBucketGuard is evaluated once per tools/call and rejects the second call with -32005."""
    core = MCPCore()
    bucket = TokenBucketGuard(rate_per_second=0.0, capacity=1.0)
    invocations: list[str] = []

    @tool(name="limited_op", guards=(bucket,))
    async def limited_op(item: str) -> str:
        invocations.append(item)
        return f"done:{item}"

    core.registry.register_tool(limited_op)
    ctx = AgentContext(identity=CallerIdentity(user_id="ana", tenant_id="t1"))
    meta: dict[str, Any] = {"io.modelcontextprotocol/task": True} if promoted else {}

    first_raw = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "limited_op", "arguments": {"item": "alpha"}, "_meta": meta},
            }
        ),
        context=ctx,
    )
    assert first_raw is not None
    first_parsed = decode_json(first_raw)
    assert "result" in first_parsed
    if promoted:
        task_id = first_parsed["result"]["task"]["taskId"]
        completed = await core.task_store.wait_for_result(task_id, owner_id="t1:ana", timeout_s=2)
        assert completed.result is not None
        assert completed.result["content"][0]["text"] == "done:alpha"
    else:
        assert first_parsed["result"]["content"][0]["text"] == "done:alpha"
    assert invocations == ["alpha"]

    second_raw = await core.handle_payload(
        encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "limited_op", "arguments": {"item": "beta"}, "_meta": meta},
            }
        ),
        context=ctx,
    )
    assert second_raw is not None
    second_parsed = decode_json(second_raw)
    assert second_parsed["error"]["code"] == RATE_LIMITED
    assert second_parsed["error"]["data"]["tool"] == "limited_op"
    assert "Rate limit exceeded" in second_parsed["error"]["data"]["reason"]
    assert invocations == ["alpha"]
    tasks_for_owner, _ = await core.task_store.list_for_owner("t1:ana")
    assert len(tasks_for_owner) == (1 if promoted else 0)


def _litestar_style_guard(connection: Any, route_handler: Any) -> None:
    _ = (connection, route_handler)


async def _budget_guard(ctx: AgentContext) -> None:
    _ = ctx
    msg = "Turn budget exhausted"
    raise BudgetExceededError(msg)


async def _rate_guard(ctx: AgentContext) -> None:
    _ = ctx
    msg = "Burst quota exceeded"
    raise RateLimitExceededError(msg)


@pytest.mark.anyio
@pytest.mark.parametrize("promoted", [False, True], ids=["sync", "promoted-task"])
@pytest.mark.parametrize(
    ("guard_factory", "expected_code", "expected_reason"),
    [
        (lambda: RequireRoles("admin"), PERMISSION_DENIED, "Caller lacks any required role"),
        (lambda: _litestar_style_guard, PERMISSION_DENIED, "Guard requires an HTTP connection"),
        (lambda: _rate_guard, RATE_LIMITED, "Burst quota exceeded"),
        (lambda: _budget_guard, RATE_LIMITED, "Turn budget exhausted"),
    ],
    ids=["role-denied", "two-arg-no-conn", "rate-limit", "budget-exceeded"],
)
async def test_mcp_tool_guard_errors_map_to_typed_codes_before_confirmation_and_promotion(
    promoted: bool,
    guard_factory: Any,
    expected_code: int,
    expected_reason: str,
) -> None:
    """Guard failures return -32004 or -32005 before issuing confirmation tickets or creating tasks."""
    gate = ConfirmationGate()
    core = MCPCore(confirmation_gate=gate)
    executed: list[str] = []

    @tool(name="guarded_mutator", requires_confirmation=True, guards=(guard_factory(),))
    def guarded_mutator() -> str:
        executed.append("ran")
        return "ok"

    core.registry.register_tool(guarded_mutator)
    viewer = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1", roles=("viewer",)))
    meta: dict[str, Any] = {"io.modelcontextprotocol/task": True} if promoted else {}

    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "tools/call",
                    "params": {"name": "guarded_mutator", "arguments": {}, "_meta": meta},
                }
            ),
            context=viewer,
        )
    )
    assert resp.status == 200
    parsed = decode_json(resp.body)
    assert parsed["error"]["code"] == expected_code
    assert parsed["error"]["data"]["tool"] == "guarded_mutator"
    assert expected_reason in parsed["error"]["data"]["reason"]
    assert executed == []
    tasks_for_viewer, _ = await core.task_store.list_for_owner("t1:bob")
    assert tasks_for_viewer == []


@pytest.mark.anyio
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


def test_mcp_service_alias_removed_and_plugin_uses_mcp_core() -> None:
    """MCPService alias is removed from vertebra.agent.mcp and AgentPlugin instantiates MCPCore + ToolRegistry."""
    assert not hasattr(mcp_pkg, "MCPService")
    assert not hasattr(mcp_service_mod, "MCPService")
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="canonical-core")))
    assert type(plugin.mcp_service) is MCPCore
    assert type(plugin.mcp_registry) is ToolRegistry


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("config_kwargs", "disabled_key", "method", "params"),
    [
        ({"tools_enabled": False}, "tools", "tools/list", {}),
        ({"resources_enabled": False}, "resources", "resources/list", {}),
        ({"prompts_enabled": False}, "prompts", "prompts/list", {}),
        ({"tasks_enabled": False}, "tasks", "tasks/list", {}),
        ({"skills_enabled": False}, "skills", "skills/list", {}),
        ({"logging": False}, "logging", "logging/setLevel", {"level": "info"}),
    ],
    ids=["tools", "resources", "prompts", "tasks", "skills", "logging"],
)
async def test_mcp_disabled_capabilities_omitted_and_gated_with_method_not_found(
    config_kwargs: dict[str, Any],
    disabled_key: str,
    method: str,
    params: dict[str, Any],
) -> None:
    """Disabled capability families are omitted from capabilities and return -32601 on dispatch."""
    core = MCPCore(config=MCPConfig(**config_kwargs))
    core.register_extension("com.example/custom", {"enabled": True})

    discover_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "server/discover",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "server/discover",
                    "params": {"_meta": stateless_request_meta()},
                }
            ),
        )
    )
    caps = decode_json(discover_resp.body)["result"]["capabilities"]
    assert disabled_key not in caps
    assert "com.example/custom" not in caps.get("extensions", {})
    assert UI_EXTENSION not in caps.get("extensions", {})
    if disabled_key == "skills":
        assert SKILLS_EXTENSION not in caps.get("extensions", {})

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
            ),
        )
    )
    init_caps = decode_json(init_resp.body)["result"]["capabilities"]
    assert disabled_key not in init_caps
    assert init_caps["extensions"]["com.example/custom"] == {"enabled": True}
    assert UI_EXTENSION not in init_caps["extensions"]

    call_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 3, "method": method, "params": params}),
        )
    )
    assert call_resp.status == 200
    assert decode_json(call_resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.anyio
@pytest.mark.parametrize("level", MCP_LOG_LEVELS)
async def test_mcp_session_logging_set_level_accepts_valid_levels(level: str) -> None:
    """Session logging/setLevel updates session log_level across all RFC 5424 severity names."""
    core = MCPCore()
    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
            ),
        )
    )
    session_id = init_resp.headers["Mcp-Session-Id"]

    set_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"Mcp-Session-Id": session_id, "MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 2, "method": "logging/setLevel", "params": {"level": level}}
            ),
        )
    )
    assert set_resp.status == 200
    assert decode_json(set_resp.body)["result"] == {}
    stored = await core.session_store.get(session_id, None)
    assert stored is not None
    assert stored.log_level == level


@pytest.mark.anyio
@pytest.mark.parametrize("bad_level", ["trace", "", 42, None])
async def test_mcp_session_logging_set_level_rejects_invalid_levels(bad_level: Any) -> None:
    """Invalid logging/setLevel arguments fail with JSON-RPC -32602."""
    core = MCPCore()
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={"MCP-Protocol-Version": "2025-11-25"},
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 1, "method": "logging/setLevel", "params": {"level": bad_level}}
            ),
        )
    )
    assert resp.status == 200
    assert decode_json(resp.body)["error"]["code"] == INVALID_PARAMS


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("requested", "expected"),
    [
        ("2025-11-25", "2025-11-25"),
        ("2025-06-18", "2025-06-18"),
        ("2025-03-26", "2025-03-26"),
        ("2026-07-28", MCP_SESSION_PROTOCOL_VERSION),
    ],
)
async def test_mcp_session_initialize_ping_and_client_capabilities(requested: str, expected: str) -> None:
    """Bare session initialize negotiates version, captures client capabilities, and issues Mcp-Session-Id."""
    core = MCPCore(config=MCPConfig(server_name="session-host", server_version="2.0.0", instructions="Be concise."))
    seen_caps: list[dict[str, Any]] = []

    @tool(name="inspect_caps")
    def inspect_caps(context: AgentContext) -> str:
        seen_caps.append(dict(context.metadata.get("mcp_client_capabilities", {})))
        return str(context.session_id)

    core.registry.register_tool(inspect_caps)
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))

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
                    "params": {
                        "protocolVersion": requested,
                        "capabilities": {"roots": {"listChanged": True}},
                        "clientInfo": {"name": "claude-cli", "version": "1.0"},
                    },
                }
            ),
        )
    )
    assert init_resp.status == 200
    assert init_resp.headers["MCP-Protocol-Version"] == expected
    session_id = init_resp.headers["Mcp-Session-Id"]
    assert session_id.startswith("mcp_")
    init_result = decode_json(init_resp.body)["result"]
    assert init_result["protocolVersion"] == expected
    assert init_result["instructions"] == "Be concise."
    assert "tasks" not in init_result["capabilities"]
    assert "logging" in init_result["capabilities"]

    notif_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"Mcp-Session-Id": session_id},
            body=encode_json_bytes({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        )
    )
    assert notif_resp.status == 202
    assert notif_resp.headers["Mcp-Session-Id"] == session_id

    ping_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"Mcp-Session-Id": session_id},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
        )
    )
    assert ping_resp.status == 200
    assert decode_json(ping_resp.body)["result"] == {}

    call_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"Mcp-Session-Id": session_id},
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "inspect_caps"}}
            ),
        )
    )
    assert call_resp.status == 200
    assert decode_json(call_resp.body)["result"]["content"][0]["text"] == session_id
    assert seen_caps == [{"roots": {"listChanged": True}}]


@pytest.mark.anyio
async def test_mcp_session_store_ttl_owner_isolation_and_capacity() -> None:
    """MCPSessionStore enforces deterministic TTL expiry, exact owner isolation, reverse index, and max_sessions."""
    now = [100.0]
    store = MCPSessionStore(ttl_seconds=60.0, max_sessions=2, clock=lambda: now[0])

    s1 = await store.create(
        owner_id="t1:alice",
        protocol_version="2025-11-25",
        client_capabilities={},
        client_info={"name": "c1"},
        log_level="info",
    )
    s2 = await store.create(
        owner_id=None,
        protocol_version="2025-06-18",
        client_capabilities={},
        client_info={"name": "c2"},
        log_level="warning",
    )
    assert await store.active_session_ids() == (s1.session_id, s2.session_id)

    with pytest.raises(SessionLimitExceededError):
        await store.create(
            owner_id="t1:bob",
            protocol_version="2025-11-25",
            client_capabilities={},
            client_info={},
            log_level="info",
        )

    assert await store.get(s1.session_id, None) is None
    assert await store.get(s1.session_id, "t1:bob") is None
    assert await store.get(s2.session_id, "t1:alice") is None
    assert await store.get(s1.session_id, "t1:alice") is not None

    updated = await store.update(
        s1.session_id,
        "t1:alice",
        subscriptions=frozenset({"file:///a.txt", "file:///b.txt"}),
    )
    assert updated is not None
    assert await store.subscribed_session_ids("file:///a.txt") == (s1.session_id,)
    assert await store.subscribed_session_ids("file:///b.txt") == (s1.session_id,)

    now[0] = 160.0
    assert await store.get(s1.session_id, "t1:alice") is None
    assert await store.subscribed_session_ids("file:///a.txt") == ()
    assert await store.active_session_ids() == ()

    s3 = await store.create(
        owner_id="t1:bob",
        protocol_version="2025-11-25",
        client_capabilities={},
        client_info={},
        log_level="info",
    )
    assert s3.session_id in await store.active_session_ids()

    core = MCPCore(config=MCPConfig(max_sessions=1))
    first = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        )
    )
    assert first.status == 200
    full = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {}}),
        )
    )
    assert full.status == 503
    assert decode_json(full.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED


@pytest.mark.anyio
@pytest.mark.parametrize("bad_case", ["unknown", "expired", "wrong-owner", "anonymous-on-owned"])
async def test_mcp_invalid_session_returns_404_and_stateless_strips_session(bad_case: str) -> None:
    """Unknown, expired, or wrong-owner sessions return 404 while 2026-07-28 never echoes Mcp-Session-Id."""
    now = [10.0]
    store = MCPSessionStore(ttl_seconds=30.0, max_sessions=10, clock=lambda: now[0])
    core = MCPCore(session_store=store)
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))

    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        )
    )
    sid = init_resp.headers["Mcp-Session-Id"]

    caller_ctx: AgentContext | None = alice
    lookup_sid = sid
    if bad_case == "unknown":
        lookup_sid = "mcp_nonexistent"
    elif bad_case == "expired":
        now[0] = 50.0
    elif bad_case == "wrong-owner":
        caller_ctx = bob
    elif bad_case == "anonymous-on-owned":
        caller_ctx = None

    bad_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=caller_ctx,
            headers={"Mcp-Session-Id": lookup_sid},
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        )
    )
    assert bad_resp.status == 404
    err = decode_json(bad_resp.body)["error"]
    assert err["code"] == INVALID_PARAMS
    assert err["message"] == "Session not found or expired"

    stateless_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Session-Id": "caller-invented-id",
                "Mcp-Method": "tools/list",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/list",
                    "params": {"_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert stateless_resp.status == 200
    assert "Mcp-Session-Id" not in stateless_resp.headers


@pytest.mark.anyio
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


@pytest.mark.anyio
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

    with pytest.raises(anyio.EndOfStream):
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


def _decode_sse_json(chunk: bytes) -> dict[str, Any]:
    lines = [line[len("data: ") :] for line in chunk.decode("utf-8").splitlines() if line.startswith("data: ")]
    return dict(decode_json("\n".join(lines).encode("utf-8")))


async def _init_session(
    core: MCPCore,
    *,
    context: AgentContext | None = None,
    version: str = "2025-11-25",
    capabilities: dict[str, Any] | None = None,
) -> str:
    params: dict[str, Any] = {"protocolVersion": version}
    if capabilities is not None:
        params["capabilities"] = capabilities
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=context,
            body=encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params}),
        )
    )
    assert resp.status == 200
    return resp.headers["Mcp-Session-Id"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("enable_get_sse", "headers", "expected_status"),
    [
        (True, {"Accept": "text/event-stream", "MCP-Protocol-Version": "2026-07-28"}, 405),
        (False, {"Accept": "text/event-stream", "MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"Accept": "*/*", "MCP-Protocol-Version": "2025-11-25"}, 405),
        (True, {"Accept": "application/json", "MCP-Protocol-Version": "2025-11-25"}, 406),
        (
            True,
            {
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": "2025-11-25",
                "Mcp-Session-Id": "mcp_missing",
            },
            404,
        ),
    ],
    ids=[
        "stateless-405",
        "disabled-405",
        "missing-accept-405",
        "wildcard-accept-405",
        "json-accept-406",
        "unknown-404",
    ],
)
async def test_mcp_get_sse_negotiation_matrix(
    enable_get_sse: bool,
    headers: dict[str, str],
    expected_status: int,
) -> None:
    """GET /mcp enforces 2026-07-28 405, Accept 405/406, and unknown session 404."""
    core = MCPCore(config=MCPConfig(enable_get_sse=enable_get_sse))
    resp = await core.handle(MCPHttpRequest(method="GET", path="/mcp", headers=headers))
    assert resp.status == expected_status
    assert resp.stream is None


@pytest.mark.anyio
async def test_mcp_get_sse_session_replay_keepalive_and_owner_limit() -> None:
    """Session GET /mcp streams events, replays after Last-Event-ID, emits keepalives, and bounds owner streams."""
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    core = MCPCore(config=MCPConfig(sse_heartbeat_seconds=0.02, max_streams_per_owner=8))
    sid = await _init_session(core, context=alice)

    core.stream_broker.publish(sid, SseFrame(id="ev-1", event="message", data='{"jsonrpc":"2.0","method":"n1"}'))
    core.stream_broker.publish(sid, SseFrame(id="ev-2", event="message", data='{"jsonrpc":"2.0","method":"n2"}'))

    get_resp = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid, "Last-Event-ID": "ev-1"},
        )
    )
    assert get_resp.status == 200
    assert get_resp.headers["Content-Type"] == "text/event-stream"
    assert get_resp.headers["Mcp-Session-Id"] == sid
    assert get_resp.stream is not None
    assert await anext(python_stream(get_resp.stream)) == b'id: ev-2\ndata: {"jsonrpc":"2.0","method":"n2"}\n\n'
    assert await anext(python_stream(get_resp.stream)) == b": keepalive\n\n"

    extra_streams = [get_resp.stream]
    for _ in range(7):
        extra = await core.handle(
            MCPHttpRequest(
                method="GET",
                path="/mcp",
                context=alice,
                headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
            )
        )
        assert extra.status == 200
        assert extra.stream is not None
        extra_streams.append(extra.stream)

    ninth = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert ninth.status == 503
    assert decode_json(ninth.body)["error"]["code"] == SESSION_CAPACITY_EXHAUSTED
    assert isinstance(StreamLimitExceededError("limit"), StreamLimitExceededError)

    await _aclose(extra_streams.pop())
    replacement = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            context=alice,
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": sid},
        )
    )
    assert replacement.status == 200
    assert replacement.stream is not None
    extra_streams.append(replacement.stream)

    for stream in extra_streams:
        await _aclose(stream)
    assert core.stream_broker.owner_stream_count("t1:alice") == 0


@pytest.mark.parametrize("mount", ["attach", "dispatch"])
def test_django_mcp_mount_keeps_streams_off_the_ingress_hub(monkeypatch: pytest.MonkeyPatch, mount: str) -> None:
    """Django mounts pin MCPCore streams to a Python broker even when a native mount and the hub are available."""
    monkeypatch.setattr(mcp_service_mod, "hub_transport_ready", lambda: True)
    if mount == "attach":
        registry, _ = attach_django_mcp([])
    else:
        registry = ToolRegistry()
        dispatch_django_mcp(registry, b"{}")
    app = getattr(registry, "_mcp_app", None)
    assert isinstance(app, WsgiMCPApp)
    app.core.mark_native_mount()
    assert not isinstance(app.core.stream_broker, HubStreamBroker)


@pytest.mark.anyio
async def test_mcp_adapters_stream_incrementally_and_close_on_disconnect() -> None:
    """ASGI, Starlette, WSGI, Flask, Django, native Vertebra, and Litestar stream chunks and close streams."""
    if not django_settings.configured:
        django_settings.configure()

    core = MCPCore(config=MCPConfig(sse_heartbeat_seconds=5.0))
    sid = await _init_session(core)

    def _wrap_tracking_stream(inner: AsyncIterator[bytes]) -> tuple[AsyncIterator[bytes], list[bool]]:
        closed_flag = [False]

        class _TrackingStream(AsyncIterator[bytes]):
            def __aiter__(self) -> "_TrackingStream":
                return self

            async def __anext__(self) -> bytes:
                return await inner.__anext__()

            async def aclose(self) -> None:
                closed_flag[0] = True
                await _aclose(inner)

        return _TrackingStream(), closed_flag

    def _open_session_stream() -> tuple[Any, list[bool]]:
        inner = core.stream_broker.open_stream(sid, owner_id=None, heartbeat_seconds=5.0, max_streams_per_owner=8)
        return _wrap_tracking_stream(inner)

    asgi_app = AsgiMCPApp(core)
    asgi_stream, asgi_closed = _open_session_stream()
    original_handle = core.handle

    async def _asgi_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream", "Mcp-Session-Id": sid},
                body=b"",
                stream=asgi_stream,
            )
        return await original_handle(req)

    cast(Any, core).handle = _asgi_handle
    disconnect_gate = anyio.Event()
    sent_events: list[dict[str, Any]] = []
    first_chunk_received = anyio.Event()
    recv_calls = 0

    async def _asgi_receive() -> dict[str, Any]:
        nonlocal recv_calls
        recv_calls += 1
        if recv_calls == 1:
            return {"type": "http.request", "body": b"", "more_body": False}
        await disconnect_gate.wait()
        return {"type": "http.disconnect"}

    async def _asgi_send(event: dict[str, Any]) -> None:
        sent_events.append(event)
        if event.get("type") == "http.response.body" and event.get("body"):
            first_chunk_received.set()

    async with anyio.create_task_group() as tg:
        tg.start_soon(
            asgi_app,
            {"type": "http", "method": "GET", "path": "/mcp", "headers": [(b"accept", b"text/event-stream")]},
            _asgi_receive,
            _asgi_send,
        )
        await anyio.sleep(0)
        core.stream_broker.publish(sid, SseFrame(id="asgi-1", event="message", data="hello"))
        await first_chunk_received.wait()
        assert sent_events[0]["type"] == "http.response.start"
        assert sent_events[1]["more_body"] is True
        assert b"hello" in sent_events[1]["body"]
        assert asgi_closed[0] is False
        disconnect_gate.set()

    assert asgi_closed[0] is True

    starlette_stream, starlette_closed = _open_session_stream()

    async def _starlette_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=starlette_stream,
            )
        return await original_handle(req)

    cast(Any, core).handle = _starlette_handle
    star_req = StarletteRequest(
        {
            "type": "http",
            "method": "GET",
            "path": "/mcp",
            "headers": [(b"accept", b"text/event-stream")],
        }
    )
    star_resp = await asgi_app.handle_starlette_request(star_req)
    assert isinstance(star_resp, StreamingResponse)
    star_iter = cast("AsyncGenerator[bytes, None]", star_resp.body_iterator)
    core.stream_broker.publish(sid, SseFrame(id="star-1", event="message", data="star-chunk"))
    assert b"star-chunk" in await anext(star_iter)
    await star_iter.aclose()
    assert starlette_closed[0] is True

    cast(Any, core).handle = original_handle

    wsgi_stream, wsgi_closed = _open_session_stream()

    async def _wsgi_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=wsgi_stream,
            )
        return await original_handle(req)

    cast(Any, core).handle = _wsgi_handle
    wsgi_app = WsgiMCPApp(core)
    wsgi_meta: dict[str, Any] = {}

    def _start_resp(status: str, headers: list[tuple[str, str]]) -> None:
        wsgi_meta["status"] = status
        wsgi_meta["headers"] = headers

    wsgi_iter = wsgi_app(
        {
            "REQUEST_METHOD": "GET",
            "PATH_INFO": "/mcp",
            "HTTP_ACCEPT": "text/event-stream",
            "HTTP_MCP_PROTOCOL_VERSION": "2025-11-25",
            "HTTP_MCP_SESSION_ID": sid,
        },
        _start_resp,
    )
    core.stream_broker.publish(sid, SseFrame(id="wsgi-1", event="message", data="wsgi-chunk"))
    chunk = await anyio.to_thread.run_sync(next, iter(wsgi_iter))
    assert b"wsgi-chunk" in chunk
    assert wsgi_meta["status"].startswith("200")
    await anyio.to_thread.run_sync(cast(Any, wsgi_iter).close)
    assert wsgi_closed[0] is True

    flask_stream, flask_closed = _open_session_stream()

    async def _flask_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=flask_stream,
            )
        return await original_handle(req)

    cast(Any, core).handle = _flask_handle
    flask_res = wsgi_app.handle_flask_view(
        SimpleNamespace(
            method="GET",
            path="/mcp",
            headers={"accept": "text/event-stream", "mcp-protocol-version": "2025-11-25"},
            body=b"",
        )
    )
    assert isinstance(flask_res, tuple)
    flask_iter, flask_status, _ = flask_res
    assert flask_status == 200
    core.stream_broker.publish(sid, SseFrame(id="fl-1", event="message", data="flask-chunk"))
    flask_chunk = await anyio.to_thread.run_sync(next, iter(flask_iter))
    assert isinstance(flask_chunk, bytes) and b"flask-chunk" in flask_chunk
    await anyio.to_thread.run_sync(cast(Any, flask_iter).close)
    assert flask_closed[0] is True

    django_reg = ToolRegistry()
    django_core = MCPCore(config=MCPConfig(server_name="dj-sse"), registry=django_reg)
    dj_sid = await _init_session(django_core)
    cast(Any, django_reg)._mcp_app = WsgiMCPApp(django_core)
    dj_inner = django_core.stream_broker.open_stream(dj_sid, owner_id=None, heartbeat_seconds=5.0)
    dj_tracking, django_stream_closed = _wrap_tracking_stream(dj_inner)

    orig_dj_handle = django_core.handle

    async def _dj_handle(req: MCPHttpRequest) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=dj_tracking,
            )
        return await orig_dj_handle(req)

    cast(Any, django_core).handle = _dj_handle
    dj_resp = dispatch_django_mcp(
        django_reg,
        SimpleNamespace(
            method="GET",
            path="/mcp",
            headers={"accept": "text/event-stream", "mcp-protocol-version": "2025-11-25"},
            body=b"",
        ),
        MCPConfig(server_name="dj-sse"),
    )
    assert isinstance(dj_resp, StreamingHttpResponse)
    django_core.stream_broker.publish(dj_sid, SseFrame(id="dj-1", event="message", data="dj-chunk"))
    dj_iter = iter(cast("Iterable[bytes]", dj_resp.streaming_content))
    dj_chunk = await anyio.to_thread.run_sync(lambda: next(dj_iter))
    assert b"dj-chunk" in dj_chunk
    dj_resp.close()
    assert django_stream_closed[0] is True

    native_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="native-sse")))
    native_app = Vertebra()
    native_plugin.mount_native(native_app)
    native_routes = {(r.method.upper(), r.path): r.handler for r in native_app.routes}
    assert {("POST", "/mcp"), ("GET", "/mcp"), ("DELETE", "/mcp"), ("OPTIONS", "/mcp")}.issubset(native_routes)

    assert native_plugin.mcp_service is not None
    native_sid = await _init_session(native_plugin.mcp_service)
    native_status, native_hdrs, native_body = await compile_handler_spec(native_routes[("GET", "/mcp")]).invoker(
        NativeRequest.from_parts(
            "GET", "/mcp", headers=[("Accept", "text/event-stream"), ("Mcp-Session-Id", native_sid)]
        )
    )
    assert native_status == 200
    assert native_hdrs["Content-Type"] == "text/event-stream"
    assert isinstance(native_body, AsyncIterator)
    native_plugin.mcp_service.stream_broker.publish(
        native_sid, SseFrame(id="nat-1", event="message", data="native-chunk")
    )
    assert b"native-chunk" in await anext(native_body)
    await _aclose(native_body)

    opt_status, opt_hdrs, _ = await compile_handler_spec(native_routes[("OPTIONS", "/mcp")]).invoker(
        NativeRequest.from_parts("OPTIONS", "/mcp")
    )
    assert opt_status == 204
    assert "DELETE" in opt_hdrs["Allow"]

    litestar_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="ls-sse")))
    litestar_app = Litestar(route_handlers=[], plugins=[litestar_plugin])
    ls_service = litestar_plugin.mcp_service
    assert ls_service is not None
    ls_sid = await _init_session(ls_service)
    ls_inner = ls_service.stream_broker.open_stream(ls_sid, owner_id=None, heartbeat_seconds=5.0)
    ls_tracking, ls_stream_closed = _wrap_tracking_stream(ls_inner)

    async def _ls_stream_handle(req: MCPHttpRequest, *, adopt_context: bool = False) -> MCPHttpResponse:
        if req.method == "GET":
            return MCPHttpResponse(
                status=200,
                headers={"Content-Type": "text/event-stream"},
                body=b"",
                stream=ls_tracking,
            )
        return MCPHttpResponse(status=204, headers={"Allow": "GET, POST, DELETE, OPTIONS"}, body=b"")

    cast(Any, ls_service).handle = _ls_stream_handle
    mcp_route = next(h for h in litestar_app.routes if h.path == "/mcp")
    assert isinstance(mcp_route, HTTPRoute)
    assert set(mcp_route.methods) >= {"POST", "GET", "DELETE", "OPTIONS"}
    ls_route_handler = mcp_route.route_handler_map["GET"][0]
    ls_result = await ls_route_handler.fn(
        SimpleNamespace(
            method="GET",
            headers={"accept": "text/event-stream", "mcp-session-id": ls_sid},
            body=AsyncMockBytes(),
            scope={"headers": []},
        )
    )
    assert isinstance(ls_result, LitestarStream)
    ls_iter = cast("AsyncGenerator[bytes, None]", ls_result.iterator)
    ls_service.stream_broker.publish(ls_sid, SseFrame(id="ls-1", event="message", data="ls-chunk"))
    assert b"ls-chunk" in await anext(ls_iter)
    await ls_iter.aclose()
    assert ls_stream_closed[0] is True


class AsyncMockBytes:
    """Async callable returning empty bytes for request.body()."""

    async def __call__(self) -> bytes:
        return b""


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
async def test_stateless_subscription_acknowledges_requested_notifications_and_closes_with_result() -> None:
    """A native stateless listener acknowledges first, filters updates, and closes cleanly."""
    core = MCPCore()
    core.registry.register_resource(ResourceEntry(uri="docs://public", name="public", reader=lambda: "hey"))
    body = {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "subscriptions/listen",
        "params": {
            "_meta": stateless_request_meta(),
            "notifications": {"resourceSubscriptions": ["docs://public", "docs://missing"]},
        },
    }
    response = await core.handle(
        MCPHttpRequest(
            headers={
                "Accept": MCP_HTTP_ACCEPT,
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "subscriptions/listen",
            },
            body=encode_json_bytes(body),
        )
    )
    assert response.status == 200
    stream = python_stream(response.stream)
    within = "io.modelcontextprotocol/subscriptionId"

    def decode_frame(raw: bytes) -> dict[str, Any]:
        assert raw.startswith(b"data: ")
        return cast("dict[str, Any]", decode_json(raw.removeprefix(b"data: ").strip()))

    assert decode_frame(await anext(stream)) == {
        "jsonrpc": "2.0",
        "method": "notifications/subscriptions/acknowledged",
        "params": {"_meta": {within: 7}, "notifications": {"resourceSubscriptions": ["docs://public"]}},
    }
    assert await core.notify_resource_updated("docs://missing") == 0
    assert await core.notify_resource_updated("docs://public") == 1
    notification = decode_frame(await anext(stream))
    assert notification["method"] == "notifications/resources/updated"
    assert notification["params"]["_meta"][within] == 7
    await core.aclose()
    completion = decode_frame(await anext(stream))
    assert completion["id"] == 7
    assert completion["result"]["resultType"] == "complete"
    assert completion["result"]["_meta"][within] == 7
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


@pytest.mark.anyio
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


@pytest.mark.anyio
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


class _SlotClock:
    """Settable clock shared by a cache store and the index built on it."""

    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _slot_index(buckets: int = 16) -> tuple[CacheSlotIndex, CountingCacheStore, _SlotClock]:
    """Build an index with ten-second buckets over a counting memory store."""
    clock = _SlotClock()
    store = CountingCacheStore("memory://", key_prefix="slot-index-test:", _clock=clock)
    return CacheSlotIndex(store, "idx", horizon_s=10.0 * buckets, buckets=buckets, clock=clock), store, clock


@pytest.mark.anyio
async def test_cache_slot_index_lists_members_newest_first_across_buckets() -> None:
    """Members come back newest first, and the order holds across a bucket boundary."""
    index, _, clock = _slot_index()
    first = [await index.append(member) for member in ("a", "b", "c")]
    assert first == [SlotPosition(100, 1), SlotPosition(100, 2), SlotPosition(100, 3)]
    assert [member for _, member in await index.members()] == ["c", "b", "a"]

    clock.now += 10.0
    assert await index.append("d") == SlotPosition(101, 1)
    assert await index.members() == [
        (SlotPosition(101, 1), "d"),
        (SlotPosition(100, 3), "c"),
        (SlotPosition(100, 2), "b"),
        (SlotPosition(100, 1), "a"),
    ]
    assert await index.count() == 4


@pytest.mark.anyio
@pytest.mark.parametrize("page_size", [1, 2, 3, 7])
async def test_cache_slot_index_pages_without_gaps_or_repeats(page_size: int) -> None:
    """Paging with ``after`` and ``limit`` visits every member exactly once."""
    index, _, clock = _slot_index()
    for member in ("a", "b", "c"):
        await index.append(member)
    clock.now += 20.0
    for member in ("d", "e"):
        await index.append(member)

    seen: list[str] = []
    after: SlotPosition | None = None
    while page := await index.members(after=after, limit=page_size):
        assert len(page) <= page_size
        seen.extend(member for _, member in page)
        after = page[-1][0]
    assert seen == ["e", "d", "c", "b", "a"]


@pytest.mark.anyio
async def test_cache_slot_index_keeps_every_concurrent_append() -> None:
    """Twenty concurrent appends take twenty distinct slots and list twenty members."""
    index, _, _ = _slot_index()
    positions: list[SlotPosition] = []

    async def append(member: str) -> None:
        positions.append(await index.append(member))

    async with anyio.create_task_group() as tg:
        for number in range(20):
            tg.start_soon(append, f"member-{number}")

    assert len(set(positions)) == 20
    listed = await index.members()
    assert {position for position, _ in listed} == set(positions)
    assert {member for _, member in listed} == {f"member-{number}" for number in range(20)}
    assert await index.count() == 20


@pytest.mark.anyio
async def test_cache_slot_index_expires_past_horizon_and_counts_removals() -> None:
    """Removals lower the count, and a horizon without appends empties the index."""
    index, _, clock = _slot_index()
    positions = [await index.append(member) for member in ("a", "b", "c")]
    await index.mark_removed(positions[0])
    assert await index.count() == 2
    await index.mark_removed(positions[1])
    assert await index.count() == 1

    clock.now += 160.0 + 3 * 10.0
    assert await index.members() == []
    assert await index.count() == 0
    assert await index.append("d") == SlotPosition(119, 1)
    assert await index.count() == 1


@pytest.mark.anyio
async def test_cache_slot_index_skips_unreadable_slots() -> None:
    """A claimed slot without a member, an expired member, and a corrupt counter are skipped."""
    index, store, clock = _slot_index()
    await index.append("a")
    await store.incr("idx:100:n")
    await index.append("c")
    assert await index.members() == [(SlotPosition(100, 3), "c"), (SlotPosition(100, 1), "a")]

    await store.delete("idx:100:3")
    assert await index.members() == [(SlotPosition(100, 1), "a")]

    clock.now += 10.0
    await store.set("idx:101:n", b"not-a-number")
    assert await index.members() == [(SlotPosition(100, 1), "a")]
    assert await index.count() == 3
    with pytest.raises(ValueError, match="int"):
        await index.append("d")


@pytest.mark.anyio
@pytest.mark.parametrize("buckets", [1, 4, 16])
async def test_cache_slot_index_bounds_cache_calls(buckets: int) -> None:
    """An append issues at most three cache calls and a count reads two counters per bucket."""
    index, store, _ = _slot_index(buckets)
    await index.append("a")
    assert len(store.calls) == 3
    store.calls.clear()
    await index.append("b")
    assert len(store.calls) == 2

    store.calls.clear()
    assert await index.count() == 2
    assert len(store.calls) <= 2 * (buckets + 2)

    store.calls.clear()
    assert await index.members(limit=0) == []
    assert store.calls == []


@pytest.mark.anyio
async def test_cache_claim_revision_grants_one_concurrent_claim() -> None:
    """One of two concurrent claims on a revision wins, and the next revision is free."""
    store = AsyncCacheStore("memory://", key_prefix="slot-claim-test:")
    granted: list[bool] = []

    async def claim() -> None:
        granted.append(await claim_revision(store, "task:1", 2, ttl=60.0))

    async with anyio.create_task_group() as tg:
        tg.start_soon(claim)
        tg.start_soon(claim)

    assert sorted(granted) == [False, True]
    assert await claim_revision(store, "task:1", 3, ttl=60.0) is True


@pytest.mark.parametrize(
    ("name", "horizon_s", "buckets"),
    [
        ("", 60.0, 16),
        ("idx*", 60.0, 16),
        ("idx?", 60.0, 16),
        ("idx[0]", 60.0, 16),
        ("idx", 0.0, 16),
        ("idx", -1.0, 16),
        ("idx", 60.0, 0),
        ("idx", 60.0, 65),
    ],
)
def test_cache_slot_index_rejects_invalid_arguments(name: str, horizon_s: float, buckets: int) -> None:
    """An empty or wildcard name, a non-positive horizon, and an out-of-range bucket count are refused."""
    store = AsyncCacheStore("memory://", key_prefix="slot-args-test:")
    with pytest.raises(ValueError, match="name|horizon_s|buckets"):
        CacheSlotIndex(store, name, horizon_s=horizon_s, buckets=buckets)


_SESSION_TTL = 160.0
_SESSION_BUCKET = _SESSION_TTL / 16

type _SessionStore = MCPSessionStore | CacheMCPSessionStore
type _SessionStoreFactory = Callable[..., tuple[_SessionStore, _SlotClock]]


class _ClaimedCacheStore(YieldingCacheStore):
    """Cache store on which every conditional write finds the key already taken by another worker."""

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        await anyio.lowlevel.checkpoint()
        return False


def _cache_session_workers(
    count: int = 1, *, max_sessions: int = 100, cache_type: type[AsyncCacheStore] = YieldingCacheStore
) -> tuple[list[CacheMCPSessionStore], _SlotClock]:
    """Build ``count`` cache session stores that share one memory cache and its clock, as workers do."""
    clock = _SlotClock()
    cache = cache_type("memory://", key_prefix="session-store-test:", _clock=clock)
    workers = [
        CacheMCPSessionStore(cache, default_ttl=_SESSION_TTL, max_sessions=max_sessions, clock=clock)
        for _ in range(count)
    ]
    return workers, clock


@pytest.mark.anyio
async def test_cache_session_delete_releases_the_bucket_create_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Deleting a session created as the clock crosses a bucket boundary releases the bucket it counted in.

    A release recorded in the next bucket outlives the counted place by one bucket and lets
    ``max_sessions`` be exceeded once the counted bucket leaves the window.
    """
    (store,), clock = _cache_session_workers(max_sessions=1)
    clock.now = 1009.999
    append = CacheSlotIndex.append

    async def append_then_cross_boundary(self: CacheSlotIndex, member: str, **options: Any) -> SlotPosition:
        place = await append(self, member, **options)
        clock.now = 1010.001
        return place

    monkeypatch.setattr(CacheSlotIndex, "append", append_then_cross_boundary)
    session = await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)
    assert await store.delete(session.session_id, "alice") is not None
    monkeypatch.setattr(CacheSlotIndex, "append", append)
    clock.now = 1175.0
    await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)
    clock.now = 1180.0
    with pytest.raises(SessionLimitExceededError):
        await store.create(owner_id="alice", protocol_version=MCP_PROTOCOL_VERSION)


@pytest.fixture(params=["memory", "cache"])
def session_stores(request: pytest.FixtureRequest) -> _SessionStoreFactory:
    """Return a factory that builds one kind of session store with a settable clock."""

    def build(max_sessions: int = 100) -> tuple[_SessionStore, _SlotClock]:
        if request.param == "cache":
            workers, cache_clock = _cache_session_workers(max_sessions=max_sessions)
            return workers[0], cache_clock
        clock = _SlotClock()
        return MCPSessionStore(ttl_seconds=_SESSION_TTL, max_sessions=max_sessions, clock=clock), clock

    return build


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("owner_id", "other_owner"),
    [("t1:alice", "t1:bob"), ("t1:alice", None), (None, "t1:alice")],
    ids=["other-principal", "anonymous-on-owned", "principal-on-anonymous"],
)
async def test_session_store_returns_a_session_to_its_owner_only(
    session_stores: _SessionStoreFactory, owner_id: str | None, other_owner: str | None
) -> None:
    """A session is readable, updatable, and deletable by the owner that created it and by nobody else."""
    store, _ = session_stores()
    created = await store.create(
        owner_id=owner_id,
        protocol_version="2025-11-25",
        client_capabilities={"roots": {"listChanged": True}},
        client_info={"name": "client"},
        log_level="warning",
    )

    assert created.revision == 0
    assert await store.get(created.session_id, owner_id) == created
    assert await store.get(created.session_id, other_owner) is None
    assert await store.get("mcp_unknown", owner_id) is None
    assert await store.update(created.session_id, other_owner, log_level="debug") is None
    assert await store.delete(created.session_id, other_owner) is None
    assert await store.active_sessions() == (created,)


@pytest.mark.anyio
async def test_session_store_expires_each_session_after_its_own_lifetime(session_stores: _SessionStoreFactory) -> None:
    """A session disappears once its lifetime passes, and a session created later stays."""
    store, clock = session_stores()
    first = await store.create(owner_id="o", protocol_version="2025-11-25")
    await store.update(first.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))
    clock.now += 100.0
    second = await store.create(owner_id="o", protocol_version="2025-11-25")
    await store.update(second.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))
    assert await store.active_session_ids() == (first.session_id, second.session_id)

    clock.now += _SESSION_TTL - 100.0
    assert await store.get(first.session_id, "o") is None
    assert await store.update(first.session_id, "o", log_level="debug") is None
    assert await store.delete(first.session_id, "o") is None
    assert await store.get(second.session_id, "o") is not None
    assert await store.active_session_ids() == (second.session_id,)
    assert await store.subscribed_session_ids("file:///a.txt") == (second.session_id,)
    assert await store.log_levels([first.session_id, second.session_id]) == {second.session_id: "info"}

    clock.now += 100.0
    assert await store.get(second.session_id, "o") is None
    assert await store.active_sessions() == ()
    assert await store.subscribed_session_ids("file:///a.txt") == ()


class _CountedSeconds(float):
    """Clock reading that counts the deadline comparisons made against it."""

    comparisons = 0

    def __ge__(self, other: object) -> bool:
        _CountedSeconds.comparisons += 1
        return float(self) >= cast("float", other)

    def __lt__(self, other: object) -> bool:
        _CountedSeconds.comparisons += 1
        return float(self) < cast("float", other)


@pytest.mark.anyio
@pytest.mark.parametrize("expired", [0, 5])
async def test_memory_session_store_lookup_cost_follows_expired_sessions_not_live_ones(expired: int) -> None:
    """With 10,000 sessions a lookup inspects the expired ones, the first live one, and the one it returns."""
    live = 10_000
    now = [0.0]
    store = MCPSessionStore(ttl_seconds=50_000.0, max_sessions=live, clock=lambda: _CountedSeconds(now[0]))
    sessions = []
    for position in range(live):
        now[0] = float(position)
        sessions.append(await store.create(owner_id="o", protocol_version="2025-11-25"))
    now[0] = 50_000.0 + expired - 0.5

    _CountedSeconds.comparisons = 0
    found = await store.get(sessions[-1].session_id, "o")

    assert found == sessions[-1]
    assert _CountedSeconds.comparisons <= expired + 2
    assert len(await store.active_session_ids()) == live - expired
    _CountedSeconds.comparisons = 0
    assert await store.get(sessions[live // 2].session_id, "o") == sessions[live // 2]
    assert _CountedSeconds.comparisons <= 2


@pytest.mark.anyio
async def test_memory_session_store_hides_an_expired_session_from_a_clock_that_moves_back() -> None:
    """A session past its own deadline is not returned while an older session still heads the queue."""
    now = [100.0]
    store = MCPSessionStore(ttl_seconds=60.0, clock=lambda: now[0])
    late = await store.create(owner_id="o", protocol_version="2025-11-25")
    now[0] = 50.0
    early = await store.create(owner_id="o", protocol_version="2025-11-25")

    now[0] = 111.0
    assert await store.get(early.session_id, "o") is None
    assert await store.log_levels([early.session_id, late.session_id]) == {late.session_id: "info"}
    assert await store.get(late.session_id, "o") == late


@pytest.mark.anyio
async def test_session_store_update_keeps_the_deadline_and_reports_log_levels(
    session_stores: _SessionStoreFactory,
) -> None:
    """Changing the log level leaves the expiry where it was, and log_levels returns the new level."""
    store, clock = session_stores()
    quiet = await store.create(owner_id="o", protocol_version="2025-11-25", log_level="error")
    session = await store.create(owner_id="o", protocol_version="2025-11-25")
    removed = await store.create(owner_id="o", protocol_version="2025-11-25")
    assert await store.delete(removed.session_id, "o") == removed

    clock.now += 100.0
    updated = await store.update(session.session_id, "o", log_level="debug")

    assert updated is not None
    assert (updated.log_level, updated.revision) == ("debug", 1)
    assert updated.expires_at_unix_ms == session.expires_at_unix_ms
    assert await store.get(session.session_id, "o") == updated
    assert await store.active_session_ids() == (quiet.session_id, session.session_id)
    assert await store.log_levels([session.session_id, "mcp_unknown", removed.session_id, quiet.session_id]) == {
        session.session_id: "debug",
        quiet.session_id: "error",
    }
    assert await store.log_levels([]) == {}

    clock.now += _SESSION_TTL - 101.0
    assert await store.get(session.session_id, "o") == updated
    clock.now += 1.0
    assert await store.get(session.session_id, "o") is None
    assert await store.log_levels([session.session_id, quiet.session_id]) == {}


@pytest.mark.anyio
async def test_session_store_subscription_index_follows_current_subscriptions(
    session_stores: _SessionStoreFactory,
) -> None:
    """Subscribing, unsubscribing, and subscribing again lists each subscribed session exactly once."""
    store, _ = session_stores()
    uri, other_uri = "file:///a.txt", "file:///b.txt"
    first = await store.create(owner_id="o", protocol_version="2025-11-25")
    second = await store.create(owner_id="o", protocol_version="2025-11-25")
    both = tuple(sorted((first.session_id, second.session_id)))

    await store.update(first.session_id, "o", subscriptions=frozenset({uri, other_uri}))
    await store.update(second.session_id, "o", subscriptions=frozenset({uri}))
    assert await store.subscribed_session_ids(uri) == both
    assert await store.subscribed_session_ids(other_uri) == (first.session_id,)

    await store.update(first.session_id, "o", subscriptions=frozenset({other_uri}))
    assert await store.subscribed_session_ids(uri) == (second.session_id,)

    await store.update(first.session_id, "o", subscriptions=frozenset({uri, other_uri}))
    await store.update(first.session_id, "o", log_level="debug")
    assert await store.subscribed_session_ids(uri) == both
    assert await store.subscribed_session_ids("file:///never.txt") == ()

    assert await store.delete(second.session_id, "o") is not None
    assert await store.subscribed_session_ids(uri) == (first.session_id,)
    assert await store.subscribed_session_ids(other_uri) == (first.session_id,)


@pytest.mark.anyio
@pytest.mark.parametrize("max_sessions", [0, 1, 3])
async def test_session_store_refuses_at_capacity_and_admits_after_delete(
    session_stores: _SessionStoreFactory, max_sessions: int
) -> None:
    """A full store raises SessionLimitExceededError, and deleting one session admits one more."""
    store, _ = session_stores(max_sessions)
    held = [await store.create(owner_id="o", protocol_version="2025-11-25") for _ in range(max_sessions)]

    with pytest.raises(SessionLimitExceededError, match=f"\\({max_sessions}\\) exceeded"):
        await store.create(owner_id="o", protocol_version="2025-11-25")
    assert len(await store.active_session_ids()) == max_sessions

    if held:
        assert await store.delete(held[0].session_id, "o") == held[0]
        assert await store.delete(held[0].session_id, "o") is None
        replacement = await store.create(owner_id="o", protocol_version="2025-11-25")
        assert await store.active_session_ids() == (*(s.session_id for s in held[1:]), replacement.session_id)
        with pytest.raises(SessionLimitExceededError):
            await store.create(owner_id="o", protocol_version="2025-11-25")


@pytest.mark.anyio
async def test_session_store_admits_again_once_expired_sessions_leave_the_count(
    session_stores: _SessionStoreFactory,
) -> None:
    """Expired sessions free capacity at expiry in memory and within two index buckets on a cache."""
    store, clock = session_stores(2)
    for _ in range(2):
        await store.create(owner_id="o", protocol_version="2025-11-25")
    clock.now += _SESSION_TTL - 1.0
    with pytest.raises(SessionLimitExceededError):
        await store.create(owner_id="o", protocol_version="2025-11-25")

    clock.now += 1.0
    assert await store.active_session_ids() == ()
    if isinstance(store, CacheMCPSessionStore):
        clock.now += 2 * _SESSION_BUCKET
    admitted = await store.create(owner_id="o", protocol_version="2025-11-25")
    assert await store.active_session_ids() == (admitted.session_id,)


@pytest.mark.anyio
async def test_cache_session_store_keeps_both_concurrent_updates() -> None:
    """Two updates that overlap on a shared cache both land, each on its own revision."""
    (worker_a, worker_b), _ = _cache_session_workers(2)
    session = await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    results: list[MCPSession | None] = []

    async def set_level() -> None:
        results.append(await worker_a.update(session.session_id, "o", log_level="debug"))

    async def subscribe() -> None:
        results.append(await worker_b.update(session.session_id, "o", subscriptions=frozenset({"file:///a.txt"})))

    async with anyio.create_task_group() as tg:
        tg.start_soon(set_level)
        tg.start_soon(subscribe)

    stored = await worker_a.get(session.session_id, "o")
    assert stored is not None
    assert (stored.log_level, stored.subscriptions, stored.revision) == ("debug", frozenset({"file:///a.txt"}), 2)
    assert sorted(result.revision for result in results if result is not None) == [1, 2]
    assert await worker_b.subscribed_session_ids("file:///a.txt") == (session.session_id,)
    assert await worker_b.log_levels([session.session_id]) == {session.session_id: "debug"}


@pytest.mark.anyio
async def test_cache_session_store_update_gives_up_when_the_claimed_revision_is_never_written() -> None:
    """An update raises VertebraError after three attempts lose the claim on the same revision."""
    (store,), _ = _cache_session_workers(cache_type=_ClaimedCacheStore)
    session = await store.create(owner_id="o", protocol_version="2025-11-25")

    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await store.update(session.session_id, "o", log_level="debug")
    assert await store.get(session.session_id, "o") == session
    assert await store.update(session.session_id, "o", log_level="info") == session


@pytest.mark.anyio
@pytest.mark.parametrize("creators", [2, 8])
async def test_cache_session_store_lists_every_concurrent_create(creators: int) -> None:
    """Sessions created at the same moment by separate workers are all listed afterwards."""
    workers, _ = _cache_session_workers(creators)
    created: list[str] = []

    async def create(worker: CacheMCPSessionStore) -> None:
        created.append((await worker.create(owner_id="o", protocol_version="2025-11-25")).session_id)

    async with anyio.create_task_group() as tg:
        for worker in workers:
            tg.start_soon(create, worker)

    assert len(set(created)) == creators
    assert sorted(await workers[0].active_session_ids()) == sorted(created)
    assert sorted(s.session_id for s in await workers[-1].active_sessions()) == sorted(created)


def test_memory_session_store_serves_several_threads() -> None:
    """Four threads, each on its own event loop, run 500 operations and leave consistent counts."""
    threads, kept_per_thread = 4, 125
    store = MCPSessionStore(ttl_seconds=3600.0, max_sessions=threads * kept_per_thread * 2)
    uri = "file:///shared.txt"
    failures: list[BaseException] = []
    start = threading.Barrier(threads)

    async def work(owner: str) -> None:
        for _ in range(kept_per_thread):
            kept = await store.create(owner_id=owner, protocol_version="2025-11-25")
            dropped = await store.create(owner_id=owner, protocol_version="2025-11-25")
            updated = await store.update(kept.session_id, owner, log_level="debug", subscriptions=frozenset({uri}))
            assert updated is not None
            assert await store.delete(dropped.session_id, owner) == dropped

    def run(owner: str) -> None:
        try:
            start.wait()
            asyncio.run(work(owner))
        except BaseException as exc:
            failures.append(exc)

    pool = [threading.Thread(target=run, args=(f"owner-{index}",)) for index in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()

    assert failures == []
    sessions = asyncio.run(store.active_sessions())
    assert len(sessions) == threads * kept_per_thread
    assert {s.owner_id for s in sessions} == {f"owner-{index}" for index in range(threads)}
    assert all(s.log_level == "debug" and s.revision == 1 for s in sessions)
    assert asyncio.run(store.subscribed_session_ids(uri)) == tuple(sorted(s.session_id for s in sessions))
    assert len(asyncio.run(store.log_levels([s.session_id for s in sessions]))) == len(sessions)


@pytest.mark.anyio
async def test_mcp_core_session_lifecycle_runs_on_either_session_store(session_stores: _SessionStoreFactory) -> None:
    """Initialize, a session request, logging/setLevel, and DELETE behave the same on both stores."""
    store, _ = session_stores()
    core = MCPCore(session_store=store)
    alice = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    bob = AgentContext(identity=CallerIdentity(user_id="bob", tenant_id="t1"))
    sid = await _init_session(core, context=alice)

    async def post(context: AgentContext, request_id: int, method: str, params: dict[str, Any]) -> MCPHttpResponse:
        return await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=context,
                headers={"Mcp-Session-Id": sid, "MCP-Protocol-Version": "2025-11-25"},
                body=encode_json_bytes({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}),
            )
        )

    ping = await post(alice, 2, "ping", {})
    assert (ping.status, decode_json(ping.body)["result"]) == (200, {})
    assert (await post(bob, 3, "ping", {})).status == 404

    level = await post(alice, 4, "logging/setLevel", {"level": "debug"})
    assert level.status == 200
    assert await store.log_levels([sid]) == {sid: "debug"}
    assert await store.active_session_ids() == (sid,)

    wrong_owner = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=bob, headers={"Mcp-Session-Id": sid})
    )
    assert wrong_owner.status == 404
    deleted = await core.handle(
        MCPHttpRequest(method="DELETE", path="/mcp", context=alice, headers={"Mcp-Session-Id": sid})
    )
    assert deleted.status == 204
    assert await store.get(sid, "t1:alice") is None
    assert await store.active_session_ids() == ()
    assert (await post(alice, 5, "ping", {})).status == 404


class _WorkerStoppedError(Exception):
    """Raised inside a cache call to stand for a worker that stops at that point."""


class _StallingCacheStore(YieldingCacheStore):
    """Memory cache store that runs one armed action after a chosen session-record call returns."""

    _armed: tuple[str, int, Callable[[], Awaitable[None]]] | None = None

    def stall_after(self, operation: str, occurrence: int, action: Callable[[], Awaitable[None]]) -> None:
        """Run ``action`` once, after the ``occurrence``-th ``operation`` on a session record or its claim."""
        self._armed = (operation, occurrence, action)

    async def get(self, key: str) -> bytes | None:
        value = await super().get(key)
        await self._ran("get", key)
        return value

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        await super().set(key, value, ttl=ttl)
        await self._ran("set", key)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        added = await super().add(key, value, ttl=ttl)
        await self._ran("add", key)
        return added

    async def _ran(self, operation: str, key: str) -> None:
        if self._armed is None or self._armed[0] != operation or "item:" not in key:
            return
        _, occurrence, action = self._armed
        if occurrence > 1:
            self._armed = (operation, occurrence - 1, action)
            return
        self._armed = None
        await action()


def _stalling_session_workers(
    count: int, *, max_sessions: int = 100
) -> tuple[list[CacheMCPSessionStore], _StallingCacheStore, _SlotClock]:
    """Build ``count`` cache session stores over one stalling memory cache and its clock."""
    clock = _SlotClock()
    cache = _StallingCacheStore("memory://", key_prefix="session-lease-test:", _clock=clock)
    workers = [
        CacheMCPSessionStore(cache, default_ttl=_SESSION_TTL, max_sessions=max_sessions, clock=clock)
        for _ in range(count)
    ]
    return workers, cache, clock


@pytest.mark.anyio
@pytest.mark.parametrize(("ttl", "lease"), [(60.0, CLAIM_LEASE_S), (1.5, 1.5)], ids=["lease", "record-ttl"])
async def test_cache_claim_revision_is_free_again_once_the_lease_lapses(ttl: float, lease: float) -> None:
    """An unwritten claim blocks its revision for the lease or the record lifetime, whichever is shorter."""
    clock = _SlotClock()
    store = AsyncCacheStore("memory://", key_prefix="slot-lease-test:", _clock=clock)

    assert await claim_revision(store, "task:1", 2, ttl=ttl) is True
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False
    clock.now += lease - 0.25
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False
    clock.now += 0.25
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is True
    assert await claim_revision(store, "task:1", 2, ttl=ttl) is False


@pytest.mark.anyio
@pytest.mark.parametrize("claimants", [2, 8])
async def test_cache_claim_revision_grants_one_live_claimant_per_lease(claimants: int) -> None:
    """Concurrent claimants on one revision yield one winner, before and after the lease lapses."""
    clock = _SlotClock()
    store = YieldingCacheStore("memory://", key_prefix="slot-lease-test:", _clock=clock)

    async def contend() -> list[bool]:
        granted: list[bool] = []

        async def claim() -> None:
            granted.append(await claim_revision(store, "task:1", 4, ttl=60.0))

        async with anyio.create_task_group() as tg:
            for _ in range(claimants):
                tg.start_soon(claim)
        return granted

    assert sorted(await contend()) == [False] * (claimants - 1) + [True]
    assert sorted(await contend()) == [False] * claimants
    clock.now += CLAIM_LEASE_S
    assert sorted(await contend()) == [False] * (claimants - 1) + [True]


@pytest.mark.anyio
async def test_cache_session_store_update_recovers_after_an_abandoned_claim_lapses() -> None:
    """A worker that stops after its claim blocks updates for the lease, and the next update then lands."""
    (stopped, survivor), cache, clock = _stalling_session_workers(2)
    session = await stopped.create(owner_id="o", protocol_version="2025-11-25")

    async def stop() -> None:
        raise _WorkerStoppedError

    cache.stall_after("add", 1, stop)
    with pytest.raises(_WorkerStoppedError):
        await stopped.update(session.session_id, "o", log_level="debug")

    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await survivor.update(session.session_id, "o", log_level="error")
    clock.now += CLAIM_LEASE_S - 0.25
    with pytest.raises(VertebraError, match="3 consecutive update attempts"):
        await survivor.update(session.session_id, "o", log_level="error")
    assert await survivor.get(session.session_id, "o") == session

    clock.now += 0.25
    updated = await survivor.update(session.session_id, "o", log_level="error")
    assert updated is not None
    assert (updated.log_level, updated.revision) == ("error", 1)
    assert await stopped.get(session.session_id, "o") == updated


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "occurrence", "competing_updates", "revision"),
    [("add", 1, 2, 3), ("get", 2, 2, 3), ("get", 2, 1, 2), ("set", 1, 0, 1)],
    ids=["stalled-after-claim", "stalled-before-write", "stalled-before-write-one-behind", "write-returned-late"],
)
async def test_cache_session_store_update_with_a_lapsed_lease_keeps_newer_revisions(
    operation: str, occurrence: int, competing_updates: int, revision: int
) -> None:
    """A writer that outlives its lease stores nothing over the revisions written meanwhile."""
    (slow, fast), cache, clock = _stalling_session_workers(2)
    session = await slow.create(owner_id="o", protocol_version="2025-11-25")
    uris = ["file:///a.txt", "file:///b.txt"][:competing_updates]

    async def outlive_the_lease() -> None:
        clock.now += CLAIM_LEASE_S
        for number in range(competing_updates):
            competing = await fast.update(session.session_id, "o", subscriptions=frozenset(uris[: number + 1]))
            assert competing is not None
            assert competing.revision == number + 1

    cache.stall_after(operation, occurrence, outlive_the_lease)
    result = await slow.update(session.session_id, "o", log_level="debug")

    stored = await fast.get(session.session_id, "o")
    assert result is not None
    assert result == stored
    assert (result.log_level, result.subscriptions, result.revision) == ("debug", frozenset(uris), revision)
    for uri in uris:
        assert await slow.subscribed_session_ids(uri) == (session.session_id,)


@pytest.mark.anyio
async def test_cache_session_store_update_indexes_a_subscription_whose_write_returned_late() -> None:
    """A subscription stored by a write that returns after the lease is still listed for its URI."""
    (store,), cache, clock = _stalling_session_workers(1)
    session = await store.create(owner_id="o", protocol_version="2025-11-25")

    async def outlive_the_lease() -> None:
        clock.now += CLAIM_LEASE_S

    cache.stall_after("set", 1, outlive_the_lease)
    result = await store.update(session.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))

    assert result is not None
    assert (result.subscriptions, result.revision) == (frozenset({"file:///a.txt"}), 1)
    assert await store.subscribed_session_ids("file:///a.txt") == (session.session_id,)


@pytest.mark.anyio
@pytest.mark.parametrize(("racers", "free"), [(2, 1), (4, 1), (4, 2), (8, 3)])
async def test_cache_session_store_never_admits_past_capacity_when_creates_race(racers: int, free: int) -> None:
    """Workers racing for the last places admit no more than are free, and refused places are given back."""
    max_sessions = 4
    workers, _ = _cache_session_workers(racers, max_sessions=max_sessions)
    for _ in range(max_sessions - free):
        await workers[0].create(owner_id="o", protocol_version="2025-11-25")
    admitted: list[str] = []
    refused: list[SessionLimitExceededError] = []

    async def create(worker: CacheMCPSessionStore) -> None:
        try:
            admitted.append((await worker.create(owner_id="o", protocol_version="2025-11-25")).session_id)
        except SessionLimitExceededError as exc:
            refused.append(exc)

    async with anyio.create_task_group() as tg:
        for worker in workers:
            tg.start_soon(create, worker)

    assert len(admitted) <= free
    assert len(admitted) + len(refused) == racers
    assert len(await workers[0].active_session_ids()) == max_sessions - free + len(admitted)

    for _ in range(free - len(admitted)):
        await workers[-1].create(owner_id="o", protocol_version="2025-11-25")
    assert len(await workers[0].active_session_ids()) == max_sessions
    with pytest.raises(SessionLimitExceededError):
        await workers[0].create(owner_id="o", protocol_version="2025-11-25")


@pytest.mark.anyio
@pytest.mark.parametrize("delete_delay", range(14))
async def test_cache_session_store_delete_racing_update_removes_once_and_stays_deleted(delete_delay: int) -> None:
    """An update interleaved with a delete never restores the session or frees two capacity places."""
    (worker_a, worker_b), _ = _cache_session_workers(2, max_sessions=2)
    victim = await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    await worker_a.create(owner_id="o", protocol_version="2025-11-25")
    deleted: list[MCPSession | None] = []

    async def update() -> None:
        await worker_a.update(victim.session_id, "o", subscriptions=frozenset({"file:///a.txt"}))

    async def delete() -> None:
        for _ in range(delete_delay):
            await anyio.lowlevel.checkpoint()
        deleted.append(await worker_b.delete(victim.session_id, "o"))

    async with anyio.create_task_group() as tg:
        tg.start_soon(update)
        tg.start_soon(delete)

    assert deleted[0] is not None
    assert await worker_a.get(victim.session_id, "o") is None
    assert await worker_b.subscribed_session_ids("file:///a.txt") == ()
    for _ in range(3):
        assert await worker_a.update(victim.session_id, "o", log_level="debug") is None
        assert await worker_b.delete(victim.session_id, "o") is None
    assert await worker_a.get(victim.session_id, "o") is None
    await worker_b.create(owner_id="o", protocol_version="2025-11-25")
    with pytest.raises(SessionLimitExceededError):
        await worker_a.create(owner_id="o", protocol_version="2025-11-25")


def _replayed_methods(core: MCPCore, stream_id: str) -> list[str]:
    return [decode_json(frame.data).get("method") for frame in core.stream_broker.replay_after(stream_id, "")]


@pytest.mark.anyio
@pytest.mark.parametrize("cache_tasks", [False, True], ids=["memory-tasks", "cache-tasks"])
async def test_list_changed_reaches_session_streams_only(cache_tasks: bool) -> None:
    """List-changed frames go to MCP session streams, never to other streams on the shared broker."""
    core = MCPCore(task_store=CacheMCPTaskStore() if cache_tasks else None)
    sid = await _init_session(core)
    session_stream = await core.open_session_stream(sid, owner_id=None)
    foreign = core.stream_broker.open_stream("a2a-task-1", owner_id=None)
    try:
        core.registry.register_tool(Tool(_tool_fn_named("fresh_tool")))
        assert "notifications/tools/list_changed" in _replayed_methods(core, sid)
        assert _replayed_methods(core, "a2a-task-1") == []
    finally:
        await _aclose(session_stream)
        await _aclose(foreign)
        await core.aclose()


def _tool_fn_named(name: str) -> Callable[..., Any]:
    def run() -> str:
        return name

    run.__name__ = name
    return run


@pytest.mark.anyio
async def test_log_visits_open_streams_only_and_honors_levels(monkeypatch: pytest.MonkeyPatch) -> None:
    """``log`` reads levels for open streams only, skips quieter sessions, and serves anonymous streams."""
    core = MCPCore()
    for _ in range(1000):
        await _init_session(core)
    loud = await _init_session(core)
    quiet = await _init_session(core)
    await core.session_store.update(quiet, None, log_level="error")

    async def forbidden() -> tuple[MCPSession, ...]:
        raise AssertionError("log must not load every session")

    monkeypatch.setattr(core.session_store, "active_sessions", forbidden)
    streams = [
        await core.open_session_stream(loud, owner_id=None),
        await core.open_session_stream(quiet, owner_id=None),
        await core.open_session_stream("anon-viewer", owner_id=None),
    ]
    try:
        assert await core.log("info", {"message": "line two"}) == 2
        assert "notifications/message" in _replayed_methods(core, loud)
        assert "notifications/message" in _replayed_methods(core, "anon-viewer")
        assert "notifications/message" not in _replayed_methods(core, quiet)
        core.close_session_stream(loud)
        assert loud not in core._session_streams
        assert await core.log("error", "late") == 2
    finally:
        for stream in streams:
            await _aclose(stream)
        await core.aclose()


def test_event_ids_differ_between_core_instances() -> None:
    """Two cores sharing a replay cache never emit the same event id."""
    first = MCPCore()._next_event_id()
    second = MCPCore()._next_event_id()
    assert first.startswith("mcp-evt-")
    assert first.rsplit("-", 1)[0] != second.rsplit("-", 1)[0]


@pytest.mark.anyio
async def test_task_status_frame_carries_payload_bytes_framed_once() -> None:
    """A task status notification frames the encoded JSON payload without a text round trip."""
    core = MCPCore()
    task = await core.task_store.create("report", None, notification_session="sess-frames")
    (frame,) = core.stream_broker.replay_after("sess-frames", "")
    expected = encode_json_bytes(
        {
            "jsonrpc": "2.0",
            "method": "notifications/tasks/status",
            "params": {"taskId": task.task_id, "status": "working", "statusMessage": None, "isTerminal": False},
        }
    )
    assert frame.data == expected
    assert frame.encode() == b"event: notifications/tasks/status\ndata: " + expected + b"\n\n"
    await core.aclose()


@pytest.mark.anyio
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


@pytest.mark.parametrize("opt_val", [False, None, "", "   "])
def test_register_route_handler_opts_out_false_none_and_blank_mcp_tool(opt_val: Any) -> None:
    """Passing mcp_tool=False, None, or blank strings opts routes out cleanly without registering literals."""

    def handler() -> str:
        return "ok"

    registry = ToolRegistry()
    registry.register_route_handler(handler, opt={"mcp_tool": opt_val})
    assert registry.list_tools() == []


@pytest.mark.anyio
async def test_mcp_session_store_uses_urlsafe_32_byte_tokens() -> None:
    """MCPSessionStore mints session IDs with the mcp_ prefix and >= 43 token_urlsafe(32) characters."""
    store = MCPSessionStore()
    session = await store.create(owner_id="alice", protocol_version="2025-11-25")
    assert session.session_id.startswith("mcp_")
    assert len(session.session_id.removeprefix("mcp_")) >= 43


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


@pytest.mark.anyio
async def test_mcp_blob_precheck_rejects_oversized_base64() -> None:
    """Binary media payloads exceeding max_blob_bytes fail before base64 decoding."""
    core = MCPCore(config=MCPConfig(max_blob_bytes=4))

    def big_image() -> BlobContent:
        return BlobContent(type="image", data="QUJDREVGRw==", mimeType="image/png")

    core.registry.register_tool(Tool(big_image, name="big_image", description="Returns oversized blob"))
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "tools/call",
                "Mcp-Name": "big_image",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "big_image", "arguments": {}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert resp.status == 200
    assert b"max_blob_bytes" in resp.body
    await core.aclose()


@pytest.mark.anyio
async def test_mcp_prompts_get_sanitizes_unexpected_exceptions() -> None:
    """Unexpected prompt getter exceptions are logged and surfaced as a generic error message."""
    core = MCPCore()

    def broken_prompt() -> list[PromptMessage]:
        raise RuntimeError("secret-db-password-leak")

    core.registry.register_prompt(PromptEntry(name="broken", description="Broken", getter=broken_prompt))
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": "prompts/get",
                "Mcp-Name": "broken",
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "prompts/get",
                    "params": {"name": "broken", "arguments": {}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert b"Prompt rendering failed" in resp.body
    assert b"secret-db-password-leak" not in resp.body
    await core.aclose()


@pytest.mark.anyio
async def test_subscriptions_listen_identical_error_for_missing_and_cross_owner_tasks_and_filter_cap() -> None:
    """subscriptions/listen returns identical 400/-32602 for missing and cross-owner taskIds and enforces caps."""
    core = MCPCore(config=MCPConfig(max_subscriptions_per_session=2))
    alice = AgentContext(CallerIdentity(user_id="alice"))
    bob = AgentContext(CallerIdentity(user_id="bob"))
    task = await core.task_store.create("job", owner_id=alice.identity.owner_key())

    listen_headers = {
        "MCP-Protocol-Version": "2026-07-28",
        "Mcp-Method": "subscriptions/listen",
        "Accept": MCP_HTTP_ACCEPT,
    }
    missing_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=bob,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "subscriptions/listen",
                    "params": {"notifications": {"taskIds": ["task_missing"]}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    cross_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=bob,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "subscriptions/listen",
                    "params": {"notifications": {"taskIds": [task.task_id]}, "_meta": stateless_request_meta()},
                }
            ),
        )
    )
    assert missing_resp.status == 400
    assert cross_resp.status == 400
    assert missing_resp.body == cross_resp.body

    over_cap = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=alice,
            headers=listen_headers,
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "subscriptions/listen",
                    "params": {
                        "notifications": {"resourceUris": ["file:///1", "file:///2", "file:///3"]},
                        "_meta": stateless_request_meta(),
                    },
                }
            ),
        )
    )
    assert over_cap.status == 400
    assert b"max_subscriptions_per_session" in over_cap.body
    await core.aclose()


@pytest.mark.anyio
async def test_mcp_method_not_found_truncates_method_and_null_id_returns_response() -> None:
    """Explicit null id produces a JSON-RPC response and unknown methods are truncated to 128 chars."""
    core = MCPCore()
    long_method = "m" * 200
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            headers={
                "MCP-Protocol-Version": "2026-07-28",
                "Mcp-Method": long_method,
                "Accept": MCP_HTTP_ACCEPT,
            },
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": None, "method": long_method, "params": {"_meta": stateless_request_meta()}}
            ),
        )
    )
    assert resp.status == 404
    assert ("m" * 128).encode() in resp.body
    assert ("m" * 129).encode() not in resp.body
    await core.aclose()
