"""Native MCP route and static Server Card contracts."""

import asyncio
import inspect
import logging
from pathlib import Path
from typing import Any, cast

import anyio
import pytest

from tests.unit.agent._sse import FakeSharedStore, HubCapture, reset_shared_relay
from vertebra._vertebra import Request
from vertebra.agent.core.context import AgentContext, CallerIdentity, enter_request_task
from vertebra.agent.core.identity import IdentityRequest
from vertebra.agent.core.schema import tool
from vertebra.agent.mcp import service as mcp_service_module
from vertebra.agent.mcp.controllers import mcp_tool
from vertebra.agent.mcp.models import MCP_PROTOCOL_VERSION, MCPConfig
from vertebra.agent.mcp.protocol import MCP_HTTP_ACCEPT, stateless_request_meta
from vertebra.agent.mcp.routes import MCPBindingsConfig
from vertebra.agent.mcp.server_card import MCPServerCard
from vertebra.agent.mcp.skills import MCPSkillsConfig, Skill
from vertebra.agent.mcp.webmcp import WebMCPConfig
from vertebra.agent.plugin import AgentPlugin, AgentPluginConfig
from vertebra.framework import Vertebra, get
from vertebra.framework.security import requires_scope
from vertebra.server._handler_spec import compile_handler_spec
from vertebra.server._routing import RouterTable
from vertebra.utils.serializers import decode_json, encode_json_bytes


class NativeRoutes:
    """Dispatch the registered native handler with a real native Request."""

    def __init__(self, plugin: AgentPlugin, *, app: Vertebra | None = None) -> None:
        if app is None:
            app = Vertebra()
            plugin.mount_native(app)
        self.app = app
        self.table = RouterTable()
        for entry in app.handler_index.values():
            self.table.add_route(entry.method, entry.path, app._handlers[entry.handler_id], handler_id=entry.handler_id)

    async def request(
        self, method: str, path: str, headers: dict[str, str] | list[tuple[str, str]] | None = None, body: bytes = b""
    ) -> tuple[int, dict[str, str], bytes]:
        entry = self.table.match(method, path)
        if entry is None:
            return 404, {}, b""
        pairs = headers if isinstance(headers, list) else list((headers or {}).items())
        request = Request.from_parts(method, path, body, handler_id=entry.handler_id, headers=pairs)
        result = compile_handler_spec(entry.handler).invoker(request)
        if inspect.isawaitable(result):
            result = await result
        if isinstance(result, dict):
            return 200, {"content-type": "application/json"}, encode_json_bytes(result)
        status, response_headers, content = result
        assert isinstance(content, bytes)
        return status, {key.lower(): value for key, value in response_headers.items()}, content


class HeaderIdentity:
    """Observe the actual connection independently of forwarded headers."""

    def __init__(self) -> None:
        self.peers: list[str | None] = []

    def resolve(self, request: IdentityRequest) -> CallerIdentity | None:
        raise AssertionError("Native MCP must use the asynchronous resolver")

    async def resolve_async(self, request: IdentityRequest) -> CallerIdentity | None:
        self.peers.append(request.peer)
        return CallerIdentity(user_id=request.headers["x-test-identity"], auth_scheme="connection")


def stateless(method: str, params: dict[str, Any] | None = None, /, **headers: str) -> tuple[dict[str, str], bytes]:
    metadata = {"_meta": stateless_request_meta(), **(params or {})}
    return {
        "Accept": MCP_HTTP_ACCEPT,
        "Content-Type": "application/json",
        "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
        "Mcp-Method": method,
        **headers,
    }, encode_json_bytes({"jsonrpc": "2.0", "method": method, "id": 1, "params": metadata})


@pytest.mark.anyio
async def test_native_mcp_dispatch_resolves_identity_and_preserves_protocol_gates() -> None:
    identity_source = HeaderIdentity()
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(path="/rpc/mcp"), identity_source=identity_source))

    async def who() -> dict[str, Any]:
        context = AgentContext.current()
        assert context is not None
        return {"user": context.identity.user_id, "scheme": context.metadata["mcp_http_scheme"]}

    plugin.mcp_registry.register_tool(who)
    routes = NativeRoutes(plugin)
    for path, user in (("/rpc/mcp", "alice"), ("/rpc/mcp/", "bob")):
        headers, body = stateless(
            "tools/call",
            {"name": "who", "arguments": {}},
            **{
                "Mcp-Name": "who",
                "X-Test-Identity": user,
                "X-Forwarded-Proto": "https",
                "X-Forwarded-For": "192.0.2.42",
            },
        )
        status, _, raw = await routes.request("POST", path, headers, body)
        assert status == 200
        assert decode_json(raw)["result"]["structuredContent"] == {"user": user, "scheme": "http"}

    assert len(identity_source.peers) == 2
    assert "192.0.2.42" not in identity_source.peers
    headers, body = stateless("tools/list", **{"X-Test-Identity": "alice", "Origin": "https://forbidden.example"})
    assert (await routes.request("POST", "/rpc/mcp", headers, body))[0] == 403
    headers["Origin"] = "https://allowed.example"
    headers["Host"] = "allowed.example"
    headers["Mcp-Method"] = "server/discover"
    assert (await routes.request("POST", "/rpc/mcp", headers, body))[0] == 400
    headers["Mcp-Method"] = "tools/list"
    duplicate = [*headers.items(), ("Mcp-Method", "tools/list")]
    assert (await routes.request("POST", "/rpc/mcp", duplicate, body))[0] == 400


@pytest.mark.anyio
async def test_native_cards_are_opt_in_static_and_conditionally_cached() -> None:
    unconfigured = NativeRoutes(AgentPlugin(AgentPluginConfig(mcp=MCPConfig(expose_well_known=False))))
    assert (await unconfigured.request("GET", "/mcp/server-card"))[0] == 404
    assert (await unconfigured.request("GET", "/.well-known/ai-catalog.json"))[0] == 404
    assert (await unconfigured.request("GET", "/.well-known/mcp.json"))[0] == 404

    card = MCPServerCard(
        name="com.example/weather",
        version="1.2.3",
        description="Weather information for cities.",
        public_url="https://mcp.example.com/edge/weather",
        catalog_identifier="urn:air:example.com:mcp:weather",
        max_age=120,
    )
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(path="/sandbox/mcp", server_name=card.name, server_version=card.version),
            mcp_bindings=MCPBindingsConfig(server_card=card),
        )
    )
    routes = NativeRoutes(plugin)
    status, headers, body = await routes.request(
        "GET",
        "/sandbox/mcp/server-card",
        {
            "Host": "internal.example",
            "X-Forwarded-Host": "wrong.example",
            "Authorization": "Bearer private-token",
            "Origin": "https://reader.example",
        },
    )
    assert status == 200
    assert headers["content-type"] == "application/mcp-server-card+json"
    assert headers["cache-control"] == "public, max-age=120"
    assert headers["access-control-allow-origin"] == "*"
    assert decode_json(body) == {
        "$schema": "https://static.modelcontextprotocol.io/schemas/v1/server-card.schema.json",
        "name": card.name,
        "version": card.version,
        "description": card.description,
        "remotes": [
            {
                "type": "streamable-http",
                "url": card.public_url,
                "supportedProtocolVersions": [
                    "2026-07-28",
                    "2025-11-25",
                    "2025-06-18",
                    "2025-03-26",
                ],
            }
        ],
    }
    status, cached, empty = await routes.request(
        "GET", "/sandbox/mcp/server-card", {"If-None-Match": f'"other", W/{headers["etag"]}'}
    )
    assert (status, cached["etag"], cached["cache-control"], empty) == (
        304,
        headers["etag"],
        headers["cache-control"],
        b"",
    )
    assert (await routes.request("HEAD", "/sandbox/mcp/server-card"))[2] == b""
    assert (await routes.request("OPTIONS", "/sandbox/mcp/server-card"))[0] == 204

    status, headers, body = await routes.request("GET", "/.well-known/ai-catalog.json")
    assert status == 200 and headers["content-type"] == "application/ai-catalog+json"
    assert decode_json(body) == {
        "specVersion": "1.0",
        "entries": [
            {
                "identifier": card.catalog_identifier,
                "type": "application/mcp-server-card+json",
                "url": card.public_url + "/server-card",
            }
        ],
    }
    status, _, body = await routes.request("GET", "/.well-known/mcp.json")
    assert status == 200 and decode_json(body)["endpoint"] == "/sandbox/mcp"


@pytest.mark.anyio
async def test_public_manifests_do_not_disclose_guarded_tools_or_protected_skills(tmp_path: Path) -> None:
    private = tmp_path / "private-report"
    private.mkdir()
    (private / "SKILL.md").write_text(
        "---\nname: private-report\ndescription: Read internal report\n---\n\n# Internal report\n"
    )
    config = MCPConfig(webmcp=WebMCPConfig())
    plugin = AgentPlugin(
        AgentPluginConfig(mcp=config, skills=MCPSkillsConfig(paths=(tmp_path,), authorize=lambda context, uri: False))
    )

    @tool(exposure=("mcp", "webmcp"))
    def public_tool() -> str:
        return "public"

    @tool(exposure=("mcp", "webmcp"), guards=(requires_scope("private:read"),))
    def private_tool() -> str:
        return "private"

    plugin.mcp_registry.register_tool(public_tool)
    plugin.mcp_registry.register_tool(private_tool)
    routes = NativeRoutes(plugin)
    assert plugin.skill_catalog is not None
    assert [skill.name for skill in plugin.skill_catalog.list_skills()] == ["private-report"]
    for authorization in ("Bearer alice-test", "Bearer bob-test"):
        request_headers = {"Authorization": authorization}
        status, _, body = await routes.request("GET", "/.well-known/mcp.json", request_headers)
        assert status == 200
        manifest = decode_json(body)
        assert (manifest["tools"], manifest["skills"]) == (["public_tool"], [])
        assert config.webmcp is not None
        status, _, body = await routes.request("GET", config.webmcp.manifest_path, request_headers)
        assert status == 200
        assert [entry["name"] for entry in decode_json(body)["tools"]] == ["public_tool"]


def _published(routes: NativeRoutes) -> dict[str, Any]:
    return {document.path: document for document in routes.app.discovery_documents}


@pytest.mark.anyio
async def test_mcp_documents_are_published_on_the_app() -> None:
    card = MCPServerCard(
        name="com.example/weather",
        version="1.2.3",
        description="Weather information for cities.",
        public_url="https://mcp.example.com/weather",
        catalog_identifier="urn:air:example.com:mcp:weather",
    )
    config = MCPConfig(server_name=card.name, server_version=card.version, webmcp=WebMCPConfig())
    routes = NativeRoutes(AgentPlugin(AgentPluginConfig(mcp=config, mcp_bindings=MCPBindingsConfig(server_card=card))))
    assert config.webmcp is not None
    published = _published(routes)
    assert set(published) == {
        "/mcp/server-card",
        "/.well-known/ai-catalog.json",
        "/.well-known/mcp.json",
        "/" + config.webmcp.manifest_path.strip("/"),
    }
    for path, document in published.items():
        status, headers, body = await routes.request("GET", path)
        assert status == 200 and body == document.body
        assert headers["content-type"] == document.content_type
        assert headers["etag"] == document.etag
        assert {name.lower(): value for name, value in document.headers} == {
            name: value for name, value in headers.items() if name not in {"content-type", "etag"}
        }
    assert dict(published["/mcp/server-card"].headers)["Access-Control-Allow-Origin"] == "*"
    assert published["/.well-known/ai-catalog.json"].preflight_headers


@pytest.mark.anyio
async def test_well_known_manifest_is_memoized_and_conditional() -> None:
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig()))
    routes = NativeRoutes(plugin)
    handler = plugin.mcp_http_handler
    assert handler is not None
    assert handler.well_known_document() is handler.well_known_document()
    _, headers, first = await routes.request("GET", "/.well-known/mcp.json")
    _, _, second = await routes.request("GET", "/.well-known/mcp.json")
    assert first is second
    assert headers["cache-control"] == "public, max-age=60"
    status, revalidated, empty = await routes.request(
        "GET", "/.well-known/mcp.json", {"If-None-Match": headers["etag"]}
    )
    assert (status, revalidated["etag"], empty) == (304, headers["etag"], b"")
    assert await routes.request("HEAD", "/.well-known/mcp.json") == (200, headers, b"")


@pytest.mark.anyio
async def test_registry_change_republishes_manifest() -> None:
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig()))
    routes = NativeRoutes(plugin)
    before = _published(routes)["/.well-known/mcp.json"]

    def added_tool() -> str:
        return "added"

    plugin.mcp_registry.register_tool(added_tool)
    after = _published(routes)["/.well-known/mcp.json"]
    assert after.etag != before.etag
    assert "added_tool" in decode_json(after.body)["tools"]
    _, headers, body = await routes.request("GET", "/.well-known/mcp.json")
    assert (headers["etag"], body) == (after.etag, after.body)


def test_skill_change_republishes_manifest(tmp_path: Path) -> None:
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(), skills=MCPSkillsConfig(paths=(tmp_path,))))
    routes = NativeRoutes(plugin)
    assert plugin.skill_catalog is not None
    assert decode_json(_published(routes)["/.well-known/mcp.json"].body)["skills"] == []
    plugin.skill_catalog.register_skill(Skill(name="weather-report", description="Report weather", body="# Weather"))
    assert decode_json(_published(routes)["/.well-known/mcp.json"].body)["skills"] == ["weather-report"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "extra", "expected_status", "expected_allow"),
    [
        ("POST", {"Origin": "https://forbidden.example"}, 403, None),
        ("GET", {}, 405, "POST, OPTIONS"),
        ("DELETE", {}, 405, "POST, OPTIONS"),
    ],
    ids=["disallowed-origin", "stateless-get", "stateless-delete"],
)
async def test_native_mount_rejects_early_without_entering_a_task(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    extra: dict[str, str],
    expected_status: int,
    expected_allow: str | None,
) -> None:
    """Origin and stateless-method rejections answer before the task yield and context build."""
    import vertebra.agent.mcp.routes as routes_mod

    entered: list[None] = []
    built: list[None] = []

    async def counting_enter() -> None:
        entered.append(None)

    original_init = AgentContext.__init__

    def counting_init(self: AgentContext, *args: Any, **kwargs: Any) -> None:
        built.append(None)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(routes_mod, "enter_request_task", counting_enter)
    routes = NativeRoutes(AgentPlugin(AgentPluginConfig(mcp=MCPConfig())))
    monkeypatch.setattr(AgentContext, "__init__", counting_init)
    headers, body = stateless("tools/list", **extra)
    status, response_headers, _ = await routes.request(method, "/mcp", headers, body if method == "POST" else b"")
    assert status == expected_status
    if expected_allow is not None:
        assert response_headers["allow"] == expected_allow
    assert entered == []
    assert built == []


@pytest.mark.anyio
async def test_native_mount_builds_one_context_per_tool_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """A dispatched tools/call constructs exactly one AgentContext and yields once into a task."""
    import vertebra.agent.mcp.routes as routes_mod

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(), identity_source=HeaderIdentity()))

    async def who() -> str:
        context = AgentContext.current()
        assert context is not None
        return str(context.identity.user_id)

    plugin.mcp_registry.register_tool(who)
    routes = NativeRoutes(plugin)
    entered: list[None] = []
    original_enter = enter_request_task

    async def counting_enter() -> None:
        entered.append(None)
        await original_enter()

    built: list[None] = []
    original_init = AgentContext.__init__

    def counting_init(self: AgentContext, *args: Any, **kwargs: Any) -> None:
        built.append(None)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(routes_mod, "enter_request_task", counting_enter)
    monkeypatch.setattr(AgentContext, "__init__", counting_init)
    headers, body = stateless(
        "tools/call", {"name": "who", "arguments": {}}, **{"Mcp-Name": "who", "X-Test-Identity": "carol"}
    )
    status, _, raw = await routes.request("POST", "/mcp", headers, body)
    assert status == 200
    assert "carol" in raw.decode()
    assert len(built) == 1
    assert len(entered) == 1


@pytest.fixture
def hub(monkeypatch: pytest.MonkeyPatch) -> Any:
    with HubCapture(monkeypatch, mcp_service_module) as capture:
        yield capture


async def _hub_session(core: Any) -> str:
    from vertebra.agent.mcp.models import MCPHttpRequest

    response = await core.handle(
        MCPHttpRequest(
            method="POST",
            path="/mcp",
            body=encode_json_bytes(
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}}
            ),
        )
    )
    return str(response.headers["Mcp-Session-Id"])


def _native_core(**config: Any) -> Any:
    from vertebra.agent.mcp.service import MCPCore

    core = MCPCore(config=MCPConfig(**config))
    core.mark_native_mount()
    return core


@pytest.mark.anyio
async def test_native_core_resolves_hub_broker_and_python_hosts_keep_python(hub: Any) -> None:
    """A natively mounted core streams through the hub; an ASGI-hosted core keeps a Python broker."""
    from vertebra.agent.core.sse import SseStreamBroker
    from vertebra.agent.core.sse_hub import HubStreamBroker
    from vertebra.agent.mcp.routes import AsgiMCPApp
    from vertebra.agent.mcp.service import MCPCore

    assert type(_native_core().stream_broker) is HubStreamBroker
    asgi_core = MCPCore()
    AsgiMCPApp(asgi_core)
    asgi_core.mark_native_mount()
    assert type(asgi_core.stream_broker) is SseStreamBroker
    resolved = _native_core()
    assert type(resolved.stream_broker) is HubStreamBroker
    with pytest.raises(RuntimeError, match="ingress hub"):
        resolved.require_python_streams()


@pytest.fixture
def shared_log(hub: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    from vertebra.cache import AsyncCacheStore

    store = FakeSharedStore()
    monkeypatch.setattr(AsyncCacheStore, "from_sync", staticmethod(lambda _sync: store))
    yield store
    reset_shared_relay()


@pytest.mark.anyio
async def test_native_core_with_redis_cache_resumes_session_streams_from_the_shared_log(
    shared_log: FakeSharedStore,
) -> None:
    """A Redis ``cache_url`` puts the hub in shared mode, so another process resumes a session cursor exactly."""
    from vertebra._vertebra import TopicSubscription
    from vertebra.agent.core.sse import SseFrame
    from vertebra.agent.core.sse_hub import HubStreamBroker

    first = _native_core(cache_url="redis://127.0.0.1:1")
    second = _native_core(cache_url="redis://127.0.0.1:1")
    try:
        broker = first.stream_broker
        assert isinstance(broker, HubStreamBroker)
        assert cast("object", broker.shared_store) is shared_log
        for index in (1, 2, 3):
            broker.publish("sess", SseFrame(id=f"e{index}", data=b"x"))
        with anyio.fail_after(2):
            while sum(len(entries) for _, entries in shared_log.logs.values()) < 3:
                await asyncio.sleep(0.005)
        marker = await second.open_session_stream("sess", owner_id=None, last_event_id="e1")
        assert type(marker) is TopicSubscription
        assert b"id: e2\n" in marker.prelude
        assert b"id: e3\n" in marker.prelude
        assert b"id: e1\n" not in marker.prelude
    finally:
        await first.aclose()
        await second.aclose()


def test_embedded_worker_without_shared_mode_warns_once(
    hub: Any, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An embedded worker whose hub streams are process-local logs one warning at first broker use."""
    from vertebra.agent.core import sse_hub

    monkeypatch.setenv("VERTEBRA_EMBEDDED_WORKER", "1")
    monkeypatch.setattr(sse_hub, "_process_local_warned", False)
    with caplog.at_level(logging.WARNING, logger=sse_hub.__name__):
        assert _native_core().stream_broker is not None
        assert _native_core().stream_broker is not None
    assert len([record for record in caplog.records if "process-local" in record.getMessage()]) == 1


@pytest.mark.anyio
async def test_session_get_returns_marker_with_cursor_limit_and_rejection(hub: Any) -> None:
    """A session GET opens the topic at initialize and returns the marker inside the response tuple body."""
    from vertebra._vertebra import TopicSubscription
    from vertebra.agent.mcp.models import MCPHttpRequest

    core = _native_core(max_streams_per_owner=3)
    session_id = await _hub_session(core)
    response = await core.handle(
        MCPHttpRequest(
            method="GET",
            path="/mcp",
            headers={"Accept": "text/event-stream", "Mcp-Session-Id": session_id, "Last-Event-ID": "evt-4"},
        )
    )
    marker = response.stream
    assert type(marker) is TopicSubscription
    assert (marker.topic, marker.replay, marker.cursor) == (f"mcp:{session_id}", "cursor", "evt-4")
    frames = hub.frames()
    assert frames[0]["op"] == "configure" and frames[0]["topic"] == f"mcp:{session_id}"
    assert response.headers["Mcp-Session-Id"] == session_id


@pytest.mark.anyio
async def test_listen_marker_prelude_and_detach_remove_registration(hub: Any) -> None:
    """A listen stream's marker carries the acknowledgement as prelude; its detach drops the registration."""
    from vertebra._vertebra import _sse_push_detached
    from vertebra.agent.mcp.models import MCPHttpRequest, ResourceEntry

    core = _native_core()
    core.registry.register_resource(ResourceEntry(uri="docs://a", name="a", reader=lambda: "x"))
    response = await core.handle(
        MCPHttpRequest(
            headers={
                "Accept": MCP_HTTP_ACCEPT,
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
                "Mcp-Method": "subscriptions/listen",
            },
            body=encode_json_bytes(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "subscriptions/listen",
                    "params": {
                        "_meta": stateless_request_meta(),
                        "notifications": {"resourceSubscriptions": ["docs://a"]},
                    },
                }
            ),
        )
    )
    marker = response.stream
    assert marker is not None
    assert b"notifications/subscriptions/acknowledged" in marker.prelude
    stream_id = marker.topic.partition(":")[2]
    hub.frames()
    assert await core.notify_resource_updated("docs://a") == 1
    assert await core.notify_resource_updated("docs://other") == 0
    published = [f for f in hub.frames() if f["op"] == "event"]
    assert [f["topic"] for f in published] == [marker.topic]
    assert b"notifications/resources/updated" in published[0]["data"]
    _sse_push_detached(marker.topic)
    core.stream_broker.reap()
    assert stream_id not in core._listen_registrations
    assert [f["op"] for f in hub.frames()] == ["close"]


@pytest.mark.anyio
async def test_post_progress_publishes_terminal_final_response(hub: Any) -> None:
    """A POST progress stream publishes progress frames and the final response as a terminal op."""
    from vertebra.agent.mcp.models import MCPHttpRequest

    @tool(name="slow")
    async def slow(ctx: AgentContext) -> str:
        """Report progress, then finish."""
        assert ctx.progress_reporter is not None
        await ctx.progress_reporter.report(1, total=2, message="half")
        return "done"

    from vertebra.agent.mcp.client import mcp_request_headers

    core = _native_core()
    core.registry.register_tool(slow)
    frame = {
        "jsonrpc": "2.0",
        "id": 9,
        "method": "tools/call",
        "params": {"name": "slow", "_meta": {**stateless_request_meta(), "progressToken": "tok"}},
    }
    response = await core.handle(
        MCPHttpRequest(
            headers={**mcp_request_headers(frame), "Accept": "application/json, text/event-stream"},
            body=encode_json_bytes(frame),
        )
    )
    marker = response.stream
    assert marker is not None and marker.replay == "retained"
    frames: list[dict[str, Any]] = []
    for _ in range(100):
        frames += [f for f in hub.frames() if f["op"] in {"event", "terminal"}]
        if frames and frames[-1]["op"] == "terminal":
            break
        await asyncio.sleep(0.01)
    assert [f["op"] for f in frames] == ["event", "terminal"]
    assert b"notifications/progress" in frames[0]["data"]
    assert decode_json(frames[1]["data"])["id"] == 9


@pytest.mark.anyio
async def test_log_reaches_every_live_session_on_the_hub(hub: Any) -> None:
    """On the hub, ``log`` targets sessions from the shared session store, not only streams this worker opened."""
    core = _native_core()
    session_a = await _hub_session(core)
    session_b = await _hub_session(core)
    hub.frames()
    assert await core.log("warning", "cross-worker") == 2
    published = sorted(f["topic"] for f in hub.frames() if f["op"] == "event")
    assert published == sorted([f"mcp:{session_a}", f"mcp:{session_b}"])


@pytest.mark.anyio
async def test_vertebra_plugin_mount_discovers_mcp_tool_before_on_app_ready() -> None:
    """Passing AgentPlugin in Vertebra(plugins=...) discovers @mcp_tool routes before publishing manifests."""

    @get("/health")
    @mcp_tool(name="check_health", description="Check service health")
    def check_health() -> str:
        return "healthy"

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="plugin-native-mcp")))
    app = Vertebra(route_handlers=[check_health], plugins=[plugin])
    routes = NativeRoutes(plugin, app=app)

    assert "check_health" in decode_json(_published(routes)["/.well-known/mcp.json"].body)["tools"]

    headers, body = stateless("tools/call", {"name": "check_health", "arguments": {}}, **{"Mcp-Name": "check_health"})
    status, _, raw = await routes.request("POST", "/mcp", headers, body)
    assert status == 200
    assert decode_json(raw)["result"]["content"][0]["text"] == "healthy"
