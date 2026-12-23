"""Unit tests for MCPCore lifecycle, discovery, capability gating, session init, and context binding."""

import asyncio
from typing import Any

import pytest

import vertebra.agent.mcp._core.lifecycle as lifecycle_mod
from tests._support.http import post_mcp
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
    bind_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.jsonrpc import (
    INVALID_PARAMS,
    METHOD_NOT_FOUND,
)
from vertebra.agent.core.schema import tool
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.mcp import (
    MCP_LOG_LEVELS,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_ONLY_METHODS,
    SKILLS_EXTENSION,
    UI_EXTENSION,
    MCPConfig,
    MCPCore,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPSessionStore,
)
from vertebra.agent.mcp.client import MCP_NAME_FIELDS
from vertebra.agent.mcp.middleware import MCPCallNext, MCPMiddleware
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION
from vertebra.agent.mcp.protocol import (
    MCP_HTTP_ACCEPT,
    SESSION_NAME_FIELDS,
    stateless_request_meta,
)
from vertebra.agent.mcp.protocol import MCP_NAME_FIELDS as CORE_NAME_FIELDS
from vertebra.agent.mcp.sessions import CacheMCPSessionStore
from vertebra.agent.mcp.tasks import MCPTaskConfig, MCPTaskStore
from vertebra.utils.serializers import decode_json, encode_json_bytes


async def test_mcp_core_discover_and_removed_2024_methods() -> None:
    """Verify server/discover 2026-07-28 metadata and -32601 rejection on removed 2024-11-05 methods."""
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    discover_resp = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28", "Mcp-Method": "server/discover"},
    )
    assert isinstance(discover_resp, MCPHttpResponse)
    assert discover_resp.status == 200
    discover_res = decode_json(discover_resp.body)["result"]
    assert "2026-07-28" in discover_res["supportedVersions"]
    assert discover_res["_meta"]["io.modelcontextprotocol/serverInfo"] == {"name": "test-mcp", "version": "1.2.3"}
    assert discover_res["resultType"] == "complete"
    assert discover_res["ttlMs"] == 60000
    assert discover_res["cacheScope"] == "public"


@pytest.mark.parametrize(
    "removed_method",
    ["initialize", "ping", "logging/setLevel", "resources/subscribe", "resources/unsubscribe"],
)
async def test_mcp_core_rejects_removed_2024_methods(removed_method: str) -> None:
    """Verify server/discover 2026-07-28 mode rejects session-only methods with -32601."""
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    resp = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 99, "method": removed_method, "params": {}},
        headers={"MCP-Protocol-Version": "2026-07-28"},
    )
    assert resp.status == 404
    assert decode_json(resp.body)["error"]["code"] == METHOD_NOT_FOUND


@pytest.mark.parametrize("protocol_version", ["2026-07-28", "2025-11-25", "2025-06-18"])
async def test_mcp_tasks_result_rejected_without_bound_2025_11_25_session(protocol_version: str) -> None:
    """Verify tasks/result is session-only and rejected with -32601 outside a bound 2025-11-25 session."""
    assert "tasks/result" in SESSION_ONLY_METHODS
    assert SESSION_NAME_FIELDS["tasks/result"] == "taskId"
    assert "tasks/result" not in CORE_NAME_FIELDS
    assert "tasks/result" not in MCP_NAME_FIELDS
    assert MCPConfig().session_task_dialect is True
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    resp = await post_mcp(
        core,
        {"jsonrpc": "2.0", "id": 100, "method": "tasks/result", "params": {"taskId": "t1"}},
        headers={"MCP-Protocol-Version": protocol_version},
    )
    assert resp.status == (404 if protocol_version == "2026-07-28" else 200)
    assert decode_json(resp.body)["error"]["code"] == METHOD_NOT_FOUND


async def test_mcp_tasks_result_routes_on_bound_2025_11_25_session() -> None:
    """Verify bound 2025-11-25 sessions route tasks/result to _handle_tasks_result."""
    context = AgentContext(identity=CallerIdentity(user_id="alice"))
    core = MCPCore(config=MCPConfig(server_name="test-mcp", server_version="1.2.3"))
    try:
        init_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=context,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
                ),
            )
        )
        session_id = init_resp.headers["Mcp-Session-Id"]
        headers = {"MCP-Protocol-Version": "2025-11-25", "Mcp-Session-Id": session_id}

        missing_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=context,
                headers=headers,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 2, "method": "tasks/result", "params": {"taskId": "t1"}}
                ),
            )
        )
        assert missing_resp.status == 200
        assert decode_json(missing_resp.body)["error"]["code"] == INVALID_PARAMS

        task = await core.task_store.create("echo", context.identity.owner_key())
        await core.task_store.complete(task.task_id, {"content": [{"type": "text", "text": "done"}]})

        result_resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                context=context,
                headers=headers,
                body=encode_json_bytes(
                    {"jsonrpc": "2.0", "id": 3, "method": "tasks/result", "params": {"taskId": task.task_id}}
                ),
            )
        )
        assert result_resp.status == 200
        result = decode_json(result_resp.body)["result"]
        assert result["content"] == [{"type": "text", "text": "done"}]
        assert result["_meta"]["io.modelcontextprotocol/related-task"] == {"taskId": task.task_id}
    finally:
        await core.aclose()


@pytest.mark.parametrize(
    ("protocol_version", "tasks_enabled", "store_enabled", "session_task_dialect", "tools_enabled", "expected"),
    [
        ("2025-11-25", True, True, True, True, {"list": {}, "cancel": {}, "requests": {"tools": {"call": {}}}}),
        ("2025-11-25", True, True, True, False, {"list": {}, "cancel": {}}),
        ("2025-11-25", False, True, True, True, None),
        ("2025-11-25", True, False, True, True, None),
        ("2025-11-25", True, True, False, True, None),
        ("2025-06-18", True, True, True, True, None),
        ("2025-03-26", True, True, True, True, None),
        ("2026-07-28", True, True, True, True, None),
    ],
)
async def test_mcp_tasks_capability_negotiation(
    protocol_version: str,
    tasks_enabled: bool,
    store_enabled: bool,
    session_task_dialect: bool,
    tools_enabled: bool,
    expected: dict[str, Any] | None,
) -> None:
    """Advertise top-level capabilities.tasks only for enabled 2025-11-25 sessions."""
    store = MCPTaskStore(config=MCPTaskConfig(enabled=store_enabled))
    core = MCPCore(
        config=MCPConfig(
            tasks_enabled=tasks_enabled,
            session_task_dialect=session_task_dialect,
            tools_enabled=tools_enabled,
            task_store=store,
        )
    )
    try:
        if protocol_version == MCP_PROTOCOL_VERSION:
            resp = await core.handle(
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
        else:
            resp = await core.handle(
                MCPHttpRequest(
                    method="POST",
                    path="/mcp",
                    body=encode_json_bytes(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {"protocolVersion": protocol_version},
                        }
                    ),
                )
            )
        assert resp.status == 200
        caps = decode_json(resp.body)["result"]["capabilities"]
        assert caps.get("tasks") == expected
    finally:
        await core.aclose()


@pytest.mark.parametrize("entrypoint", ["handle", "handle_payload"])
@pytest.mark.parametrize("user_id", ["ana", None])
async def test_mcp_core_binds_agent_context(entrypoint: str, user_id: str | None) -> None:
    """HTTP and raw payload dispatch bind identity and restore their caller's context."""
    core = MCPCore()

    @tool(name="whoami")
    def whoami() -> str:
        ctx = AgentContext.current()
        assert ctx is not None
        return str(ctx.identity.user_id)

    core.registry.register_tool(whoami)
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    context = AgentContext(identity=CallerIdentity(user_id=user_id)) if user_id else None
    outer = AgentContext(identity=CallerIdentity(user_id="outer"))
    token = bind_agent_context(outer)
    try:
        payload: bytes | None
        if entrypoint == "handle":
            response = await post_mcp(core, body, context=context)
            payload = response.body
        else:
            payload = await core.handle_payload(body, context=context)
        assert payload is not None
        assert decode_json(payload)["result"]["content"][0]["text"] == str(user_id)
        assert AgentContext.current() is outer
    finally:
        reset_agent_context(token)
    assert AgentContext.current() is None


async def test_mcp_core_aclose_closes_owned_cache_stores_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """MCPCore.aclose closes owned CacheMCPSessionStore and CacheSseStreamBroker once even on repeated close."""
    core = MCPCore(config=MCPConfig(cache_url="memory://"))
    broker = core.stream_broker
    session_store = core.session_store
    assert isinstance(session_store, CacheMCPSessionStore)
    assert isinstance(broker, CacheSseStreamBroker)

    session_closes = 0
    broker_closes = 0
    orig_session_aclose = session_store.aclose
    orig_broker_close = broker.close

    async def _tracked_session_aclose() -> None:
        nonlocal session_closes
        session_closes += 1
        await orig_session_aclose()

    def _tracked_broker_close(timeout: float = 5.0) -> None:
        nonlocal broker_closes
        broker_closes += 1
        orig_broker_close(timeout=timeout)

    monkeypatch.setattr(session_store, "aclose", _tracked_session_aclose)
    monkeypatch.setattr(broker, "close", _tracked_broker_close)

    await core.aclose()
    await core.aclose()

    assert session_closes == 1
    assert broker_closes == 1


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
    if expected == MCP_SESSION_PROTOCOL_VERSION:
        assert init_result["capabilities"]["tasks"] == {"list": {}, "cancel": {}, "requests": {"tools": {"call": {}}}}
    else:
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


async def test_jsonrpc_batch_forks_agent_context_per_item() -> None:
    """Concurrent JSON-RPC batch items mutate per-item AgentContext without cross-talk."""
    core = MCPCore()
    barrier = asyncio.Event()
    entered = 0
    seen_values: dict[str, tuple[str | None, str | int | None]] = {}

    @tool(name="tag_item")
    async def tag_item(label: str, context: AgentContext) -> str:
        nonlocal entered
        context.metadata["batch_label"] = label
        entered += 1
        if entered == 2:
            barrier.set()
        await barrier.wait()
        loop = asyncio.get_running_loop()
        tick: asyncio.Future[None] = loop.create_future()
        loop.call_soon(tick.set_result, None)
        await tick
        seen_values[label] = (context.metadata.get("batch_label"), context.progress_reporter.progress_token)
        return label

    core.registry.register_tool(tag_item)
    owner = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    init_resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}}
            ),
        )
    )
    sid = init_resp.headers["Mcp-Session-Id"]
    batch_body = encode_json_bytes(
        [
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "tag_item", "arguments": {"label": "alpha"}, "_meta": {"progressToken": "p-alpha"}},
            },
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {"name": "tag_item", "arguments": {"label": "beta"}, "_meta": {"progressToken": "p-beta"}},
            },
        ]
    )
    resp = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            context=owner,
            headers={"MCP-Protocol-Version": "2025-03-26", "Mcp-Session-Id": sid},
            body=batch_body,
        )
    )
    assert resp.status == 200
    assert seen_values == {"alpha": ("alpha", "p-alpha"), "beta": ("beta", "p-beta")}
    assert "batch_label" not in owner.metadata
    await core.aclose()


async def test_compiled_middleware_reused_across_requests_without_recompiling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """MCPCore compiles the middleware chain on add_middleware and reuses it across dispatches."""
    core = MCPCore()
    calls: list[str] = []

    class _RecordingMiddleware(MCPMiddleware):
        async def on_message(self, context: Any, params: dict[str, Any], call_next: MCPCallNext) -> Any:
            calls.append(str(context.method))
            return await call_next(context, params)

    core.add_middleware(_RecordingMiddleware())
    compiled_chain = core._compiled_middleware
    assert compiled_chain is not None

    compile_count = 0
    original_compile = lifecycle_mod.compile_middleware_chain

    def _counting_compile(middlewares: Any) -> Any:
        nonlocal compile_count
        compile_count += 1
        return original_compile(middlewares)

    monkeypatch.setattr(lifecycle_mod, "compile_middleware_chain", _counting_compile)
    for req_id in range(1, 4):
        resp = await core.handle(
            MCPHttpRequest(
                method="POST",
                path="/mcp",
                headers={"MCP-Protocol-Version": "2025-11-25"},
                body=encode_json_bytes({"jsonrpc": "2.0", "id": req_id, "method": "ping"}),
            )
        )
        assert resp.status == 200
    assert calls == ["ping", "ping", "ping"]
    assert compile_count == 0
    assert core._compiled_middleware is compiled_chain
    await core.aclose()
