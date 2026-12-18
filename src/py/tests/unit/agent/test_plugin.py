"""Unit tests for AgentPlugin dual-host mounting, WebMCP manifest, and skill catalogs."""

import asyncio
import hashlib
import hmac
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest
from litestar.testing import create_test_client

import vertebra.agent.providers as agent_providers
from tests.unit.agent.mcp._doubles import (
    _stateless_request,
)
from vertebra._vertebra import Request as NativeRequest
from vertebra.agent import (
    A2AConfig,
    AgentCard,
    AgentMessage,
    AgentPlugin,
    AgentPluginConfig,
    ModelDelta,
    Tool,
)
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.bots import (
    BotRouter,
    DiscordBotAdapter,
    DiscordBotConfig,
    GoogleChatBotAdapter,
    GoogleChatBotConfig,
    SlackBotAdapter,
    SlackBotConfig,
)
from vertebra.agent.confirmation import CacheConfirmationStore
from vertebra.agent.controller import ConfirmationDecisionRequest
from vertebra.agent.core.context import (
    AgentContext,
    CallerIdentity,
)
from vertebra.agent.core.guards import (
    GuardProtocol,
    PermissionDeniedError,
)
from vertebra.agent.core.identity import CallableIdentitySource
from vertebra.agent.core.jsonrpc import (
    JSONRPCException,
)
from vertebra.agent.core.schema import ToolAnnotations, ToolSpec, tool
from vertebra.agent.hooks import BaseRuntimeHook, HookContext
from vertebra.agent.live import GeminiLiveBridge, GeminiLiveConfig
from vertebra.agent.mcp import (
    CONFIRMATION_TOKEN_META_KEY,
    MCPConfig,
    MCPContext,
    MCPCore,
    MCPServer,
    PromptMessage,
    Skill,
    SkillCatalog,
    SkillController,
    TextContent,
    ToolRegistry,
    WebMCPConfig,
    build_webmcp_manifest,
    mcp_tool,
    prompt,
    render_webmcp_manifest_json,
    resource,
)
from vertebra.agent.mcp.skills import MCPSkillsConfig
from vertebra.agent.providers import __all__ as provider_all
from vertebra.agent.runtime import AgentRuntime
from vertebra.agent.services import AgentServices
from vertebra.agent.sessions import BufferedSessionStore, MemorySessionStore
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.agent.workflow import Edge, RequestInput, Workflow, WorkflowContext, WorkflowEngine, node
from vertebra.agent.workflow_store import CacheWorkflowCheckpointStore
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.extensions.django.mcp import attach_mcp_routes as attach_django_mcp
from vertebra.extensions.flask.mcp import attach_mcp_routes as attach_flask_mcp
from vertebra.extensions.starlette.mcp import mount_mcp_routes as mount_starlette_mcp
from vertebra.framework import Vertebra, get
from vertebra.framework.app import _make_handler_id
from vertebra.framework.di import DIContext, Provider, TypeDependency
from vertebra.framework.plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.server.dispatch.handlers import compile_handler_spec
from vertebra.testing import AsyncTestClient
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json_bytes


@pytest.mark.anyio
async def test_agent_plugin_dual_host_mounting() -> None:
    """Verify AgentPlugin mounting on native Vertebra and Litestar route discovery."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="test_plugin_mcp"),
            a2a=A2AConfig(agent_card=AgentCard(name="PluginAgent")),
            agent_base_path="/agent",
        )
    )

    native_app = Vertebra()
    plugin.mount_native(native_app)

    routes = [r.path for r in native_app.routes]
    assert "/.well-known/mcp.json" in routes
    assert "/mcp" in routes
    assert "/.well-known/agent-card.json" in routes
    assert "/a2a" in routes
    assert "/agent/chat" in routes
    assert "/agent/turns" in routes

    class DummyLitestarAppConfig:
        def __init__(self) -> None:
            self.state: dict[str, Any] = {}
            self.dependencies: dict[str, Any] = {}
            self.route_handlers: list[Any] = []

    class SampleSkill(SkillController):
        """Discovered SkillController registering domain skills."""

        def get_tools(self) -> list[Tool]:
            return [Tool(name="skill_action", description="Action tool", fn=lambda: "done")]

    dummy_config = DummyLitestarAppConfig()
    dummy_config.route_handlers.append(SampleSkill)

    plugin.on_app_init(dummy_config)

    assert dummy_config.state["mcp_service"] is not None
    assert dummy_config.state["a2a_service"] is not None
    assert dummy_config.state["agent_runtime"] is not None
    assert plugin.mcp_registry.get_tool("skill_action") is not None


def test_webmcp_manifest_uses_to_webmcp_dict_and_preserves_consequential_precedence() -> None:
    """build_webmcp_manifest delegates to ToolAnnotations.to_webmcp_dict and preserves consequentialHint precedence."""

    def dangerous_action(target: str) -> str:
        return target

    confirm_tool = Tool(
        dangerous_action,
        name="confirm_action",
        webmcp=True,
        requires_confirmation=True,
        annotations={"readOnlyHint": False, "consequentialHint": False, "customHint": "kept"},
    )
    consequential_spec = ToolSpec(
        name="consequential_action",
        description="High-impact action",
        annotations=ToolAnnotations(destructive=True, consequential=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )
    consequential_tool = Tool(
        dangerous_action,
        spec=consequential_spec,
        annotations={"consequentialHint": False, "customHint": "extra"},
    )
    plain_spec = ToolSpec(
        name="plain_action",
        description="Read-only action",
        annotations=ToolAnnotations(read_only=True, idempotent=True),
        exposure=frozenset({"webmcp"}),
        requires_confirmation=False,
    )

    manifest = build_webmcp_manifest([confirm_tool, consequential_tool, plain_spec])
    by_name = {desc.name: desc for desc in manifest.tools}

    assert by_name["confirm_action"].annotations["consequentialHint"] is True
    assert by_name["confirm_action"].annotations["customHint"] == "kept"
    assert by_name["consequential_action"].annotations["consequentialHint"] is True
    assert by_name["consequential_action"].annotations["customHint"] == "extra"
    assert by_name["plain_action"].annotations == plain_spec.annotations.to_webmcp_dict(
        requires_confirmation=plain_spec.requires_confirmation
    )


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (WebMCPConfig(confirmation_endpoint="/x/confirm/{token}"), "/x/confirm/{token}"),
        (WebMCPConfig(), None),
    ],
)
def test_webmcp_manifest_emits_confirmation_endpoint(config: WebMCPConfig, expected: str | None) -> None:
    """The WebMCP manifest serializes the configured confirmation route as ``confirmationEndpoint``."""
    payload = msgspec.to_builtins(build_webmcp_manifest([], config))

    assert payload["confirmationEndpoint"] == expected


@pytest.mark.parametrize(
    ("agent_base_path", "expected"),
    [
        ("/assist/", "/assist/confirmations/{token}"),
        ("/agent", "/agent/confirmations/{token}"),
    ],
)
def test_agent_plugin_advertises_confirmation_endpoint_from_base_path(agent_base_path: str, expected: str) -> None:
    """AgentPlugin advertises its own confirmation decision route in the WebMCP manifest."""
    plugin = AgentPlugin(AgentPluginConfig(agent_base_path=agent_base_path, mcp=MCPConfig(webmcp=WebMCPConfig())))

    assert plugin.mcp_http_handler is not None
    assert plugin.mcp_http_handler.webmcp()["confirmationEndpoint"] == expected


def test_agent_plugin_keeps_explicit_confirmation_endpoint() -> None:
    """An explicit ``WebMCPConfig.confirmation_endpoint`` reaches the manifest verbatim."""
    endpoint = "https://api.example.com/c/{token}"
    plugin = AgentPlugin(
        AgentPluginConfig(
            agent_base_path="/assist",
            mcp=MCPConfig(webmcp=WebMCPConfig(confirmation_endpoint=endpoint)),
        )
    )

    assert plugin.mcp_http_handler is not None
    assert plugin.mcp_http_handler.webmcp()["confirmationEndpoint"] == endpoint


def test_agent_plugin_without_webmcp_config_serves_no_manifest() -> None:
    """AgentPlugin serves no WebMCP manifest when ``MCPConfig.webmcp`` is unset."""
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig()))

    assert plugin.mcp_http_handler is not None
    assert plugin.mcp_http_handler.webmcp_path is None


def test_skill_catalog_from_config_uses_resolved_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SkillCatalog.from_config resolves skill search paths through MCPSkillsConfig.resolved_paths."""
    skill_dir = tmp_path / "custom-skills" / "demo"
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text("---\nname: demo\ndescription: Demo skill\n---\nBody\n", encoding="utf-8")
    monkeypatch.setenv("VERTEBRA_APP_ROOT", str(tmp_path))

    config = MCPSkillsConfig(paths=("custom-skills",))
    assert config.resolved_paths() == (tmp_path / "custom-skills",)

    calls: list[tuple[Path, ...]] = []
    original = MCPSkillsConfig.resolved_paths

    def tracked(self: MCPSkillsConfig) -> tuple[Path, ...]:
        result = original(self)
        calls.append(result)
        return result

    monkeypatch.setattr(MCPSkillsConfig, "resolved_paths", tracked)
    catalog = SkillCatalog.from_config(config)

    assert calls == [(tmp_path / "custom-skills",)]
    loaded = catalog.get_skill("demo")
    assert loaded is not None
    assert loaded.description == "Demo skill"


@pytest.mark.anyio
async def test_agent_plugin_mcp_confirmation_uses_runtime_gate() -> None:
    """AgentPlugin approvals through the chat controller unlock MCP confirmation tickets."""
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="confirm-mcp")))
    assert plugin.mcp_service is not None

    @tool(name="purge_cache", description="Purge the cache", requires_confirmation=True)
    def purge_cache() -> str:
        return "purged"

    plugin.mcp_service.registry.register_tool(purge_cache)
    with pytest.raises(JSONRPCException) as exc_info:
        await plugin.mcp_service.handle_tool_call({"name": "purge_cache", "arguments": {}})
    token = exc_info.value.error.data["confirmationToken"]

    decision = await plugin.chat_controller.decide_confirmation(token, ConfirmationDecisionRequest(decision="approve"))
    assert decision == {"status": "ok", "decision": "approve", "token": token}

    result = await plugin.mcp_service.handle_tool_call(
        {"name": "purge_cache", "arguments": {}, "_meta": {CONFIRMATION_TOKEN_META_KEY: token}}
    )
    assert result["content"][0]["text"] == "purged"


@pytest.mark.anyio
async def test_guarded_skill_controller_and_agent_plugin_preserve_webmcp_and_guards() -> None:
    """SkillController guards wrap @mcp_tool methods while preserving webmcp, and AgentPlugin route opt['mcp_tool'] preserves schema and webmcp."""

    class RequireAuthGuard(GuardProtocol):
        async def __call__(self, ctx: AgentContext) -> None:
            await self.check(ctx)

        async def check(self, context: Any) -> None:
            if context is None or not getattr(getattr(context, "identity", None), "user_id", None):
                raise PermissionDeniedError("Authentication required")

    class GuardedOps(SkillController):
        guards = (RequireAuthGuard(),)

        @mcp_tool(
            name="guarded_web_ping",
            description="Guarded browser ping",
            webmcp=True,
            requires_confirmation=True,
            annotations={"readOnlyHint": True},
        )
        def guarded_web_ping(self, target: str) -> str:
            return f"pong:{target}"

    class _OptRoute:
        opt = {"mcp_tool": "opt_route_echo", "webmcp": True, "mcp_requires_confirmation": True}

        @staticmethod
        def fn(text: str, count: int = 1) -> str:
            """Repeat text count times."""
            return text * count

    class _FakeAppConfig:
        route_handlers = [_OptRoute()]

    plugin = AgentPlugin(AgentPluginConfig())
    plugin.mcp_registry.register_controller(GuardedOps())
    plugin.on_app_init(_FakeAppConfig())

    manifest = build_webmcp_manifest(plugin.mcp_registry, WebMCPConfig())
    assert [t.name for t in manifest.tools] == ["guarded_web_ping", "opt_route_echo"]

    echo_tool = plugin.mcp_registry.get_tool("opt_route_echo")
    assert echo_tool is not None
    assert echo_tool.webmcp is True
    assert echo_tool.requires_confirmation is True
    assert "text" in echo_tool.input_schema.get("properties", {})

    ping_tool = plugin.mcp_registry.get_tool("guarded_web_ping")
    assert ping_tool is not None
    assert ping_tool.webmcp is True
    assert ping_tool.requires_confirmation is True
    assert ping_tool.annotations == {"readOnlyHint": True}

    with pytest.raises(PermissionDeniedError, match="Authentication required"):
        await ping_tool.invoke({"target": "edge"})

    authed_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="t1"))
    assert await ping_tool.invoke({"target": "edge"}, context=authed_ctx) == "pong:edge"


@pytest.mark.anyio
async def test_native_app_agent_plugin_routes_through_mcp_core_and_unifies_well_known() -> None:
    """Native Vertebra + AgentPlugin enforces MCPCore 2026-07-28 HTTP semantics and shares canonical /.well-known/mcp.json across all mounts."""
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="native-mcp", server_version="2.1.0"),
        )
    )
    assert plugin.mcp_service is not None

    @tool(name="echo_val", description="Echo value")
    def echo_val(val: str) -> str:
        return val

    plugin.mcp_registry.register_tool(echo_val)

    app = Vertebra()
    plugin.mount_native(app)
    route_map = {(r.method.upper(), r.path): r.handler for r in app.routes}

    get_wk = route_map[("GET", "/.well-known/mcp.json")]

    async def request(method: str, *, body: bytes = b"", headers: dict[str, str]) -> Any:
        request = NativeRequest.from_parts(method, "/mcp", body, headers=list(headers.items()))
        return await compile_handler_spec(route_map[(method, "/mcp")]).invoker(request)

    discovery_headers, discovery_body = _stateless_request("server/discover")
    status_disc, headers_disc, body_disc = await request("POST", body=discovery_body, headers=discovery_headers)
    assert status_disc == 200
    assert "ETag" in headers_disc
    assert "2026-07-28" in decode_json(body_disc)["result"]["supportedVersions"]

    status_origin, _, _ = await request(
        "POST",
        body=b'{"jsonrpc":"2.0","id":2,"method":"tools/list"}',
        headers={"Origin": "https://evil.example.com", "Host": "api.example.com"},
    )
    assert status_origin == 403

    status_get, headers_get, _ = await request("GET", headers={})
    assert status_get == 405
    assert "POST" in headers_get.get("Allow", "")

    notification_headers, notification_body = _stateless_request("notifications/cancelled", request_id=None)
    status_notif, _, body_notif = await request("POST", body=notification_body, headers=notification_headers)
    assert status_notif == 202
    assert body_notif == b""

    _, _, native_wk_body = get_wk(NativeRequest.from_parts("GET", "/.well-known/mcp.json"))
    native_wk = decode_json(native_wk_body)
    expected_keys = {"protocolVersion", "mcp_version", "server", "serverInfo", "endpoint", "tools", "skills"}
    assert set(native_wk.keys()) == expected_keys
    assert native_wk["protocolVersion"] == "2026-07-28"
    assert native_wk["tools"] == ["echo_val"]

    st_app = SimpleNamespace(routes=[], state=SimpleNamespace())
    mount_starlette_mcp(
        st_app,
        registry=plugin.mcp_registry,
        config=MCPConfig(server_name="st-mcp", server_version="1.0.0"),
    )
    st_wk_route = next(r for r in st_app.routes if r.path == "/.well-known/mcp.json")
    st_wk_resp = await st_wk_route.endpoint(SimpleNamespace())
    st_wk_doc = decode_json(st_wk_resp.body if hasattr(st_wk_resp, "body") else st_wk_resp)
    assert set(st_wk_doc.keys()) == expected_keys
    assert st_wk_doc["protocolVersion"] == "2026-07-28"

    flask_views: dict[str, Any] = {}

    class _DummyFlask:
        view_functions = flask_views
        extensions: dict[str, Any] = {}

        def add_url_rule(self, _rule: str, endpoint: str, view_func: Any, methods: list[str] | None = None) -> None:
            flask_views[endpoint] = view_func

    attach_flask_mcp(_DummyFlask(), config=MCPConfig(server_name="fl-mcp"))
    fl_wk_bytes, fl_wk_status, _ = flask_views["vertebra_mcp_well_known"]()
    assert fl_wk_status == 200
    fl_wk_doc = decode_json(fl_wk_bytes)
    assert set(fl_wk_doc.keys()) == expected_keys
    assert fl_wk_doc["protocolVersion"] == "2026-07-28"

    _, dj_static = attach_django_mcp([], config=MCPConfig(server_name="dj-mcp"))
    dj_wk_doc = decode_json(bytes(dj_static["/.well-known/mcp.json"].body))
    assert set(dj_wk_doc.keys()) == expected_keys
    assert dj_wk_doc["protocolVersion"] == "2026-07-28"


@pytest.mark.anyio
async def test_webmcp_manifest_projects_strictly_from_toolspec_exposure() -> None:
    """WebMCP manifest projects strictly from ToolSpec exposure ('webmcp'), emitting title, outputSchema, and consequentialHint."""

    class _DbToolProvider:
        def operations(self) -> Mapping[str, Any]:
            return {"run_sql": self.run_sql}

        def confirmation_reason(self, operation_name: str, arguments: Mapping[str, Any]) -> str | None:
            return None

        async def run_sql(self, sql: str) -> list[dict[str, Any]]:
            return [{"sql": sql}]

    reg = ToolRegistry()
    reg.register_provider(_DbToolProvider())

    @tool(name="server_only_tool", description="Server-only tool")
    def server_only_tool(x: int) -> int:
        return x

    @tool(
        name="browser_delete_item",
        title="Delete Item",
        description="Delete an item from the browser context",
        webmcp=True,
        requires_confirmation=True,
        annotations={"readOnlyHint": False},
    )
    def browser_delete_item(item_id: str) -> dict[str, bool]:
        return {"deleted": True}

    reg.register_tool(server_only_tool)
    reg.register_tool(browser_delete_item)

    manifest = build_webmcp_manifest(reg, WebMCPConfig())
    assert [t.name for t in manifest.tools] == ["browser_delete_item"]
    descriptor = manifest.tools[0]
    assert descriptor.title == "Delete Item"
    assert descriptor.output_schema is not None
    assert descriptor.output_schema.get("type") == "object"
    assert descriptor.requires_confirmation is True
    assert descriptor.annotations.get("consequentialHint") is True

    raw_json = decode_json(render_webmcp_manifest_json(reg, WebMCPConfig()))
    tool_json = raw_json["tools"][0]
    assert tool_json["title"] == "Delete Item"
    assert tool_json["outputSchema"]["type"] == "object"
    assert tool_json["annotations"]["consequentialHint"] is True

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="webmcp-host", webmcp=WebMCPConfig(enabled=True)),
        )
    )
    plugin.mcp_registry.register_tool(server_only_tool)
    plugin.mcp_registry.register_tool(browser_delete_item)
    app = Vertebra()
    plugin.mount_native(app)
    route_map = {(r.method.upper(), r.path): r.handler for r in app.routes}
    assert ("GET", "/.well-known/webmcp.json") in route_map
    _, _, webmcp_body = route_map[("GET", "/.well-known/webmcp.json")](
        NativeRequest.from_parts("GET", "/.well-known/webmcp.json")
    )
    webmcp_doc = decode_json(webmcp_body)
    assert [t["name"] for t in webmcp_doc["tools"]] == ["browser_delete_item"]
    assert webmcp_doc["tools"][0]["title"] == "Delete Item"
    assert webmcp_doc["tools"][0]["annotations"]["consequentialHint"] is True


@pytest.mark.anyio
@pytest.mark.parametrize("trusted", [False, True])
async def test_native_plugin_context_and_delete_route(trusted: bool) -> None:
    """Native plugin endpoints honor explicit identity policies and register DELETE."""
    source = CallableIdentitySource(resolver=lambda request: CallerIdentity(email=request.headers.get("x-test-email")))
    config = MCPConfig(trust_proxy_identity=trusted, identity_source=source if trusted else None)
    plugin = AgentPlugin(AgentPluginConfig(mcp=config))

    @tool(name="whoami")
    def whoami(context: AgentContext) -> str:
        return str(context.identity.email)

    plugin.mcp_registry.register_tool(whoami)
    app = Vertebra()
    plugin.mount_native(app)
    routes = {(route.method.upper(), route.path): route.handler for route in app.routes}
    assert ("DELETE", "/mcp") in routes
    headers = {
        "x-test-email": "ana@example.com",
        "x-goog-authenticated-user-email": "ana@example.com",
        "MCP-Protocol-Version": "2025-11-25",
    }
    body = encode_json_bytes({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami"}})
    status, _, raw = await compile_handler_spec(routes[("POST", "/mcp")]).invoker(
        NativeRequest.from_parts("POST", "/mcp", body, headers=list(headers.items()))
    )
    assert status == 200
    assert decode_json(raw)["result"]["content"][0]["text"] == ("ana@example.com" if trusted else "None")
    delete = compile_handler_spec(routes[("DELETE", "/mcp")]).invoker
    delete_status, _, _ = await delete(NativeRequest.from_parts("DELETE", "/mcp"))
    assert delete_status == 405
    delete_missing_status, _, _ = await delete(
        NativeRequest.from_parts("DELETE", "/mcp", headers=[("Mcp-Session-Id", "missing")])
    )
    assert delete_missing_status == 404


@pytest.mark.parametrize("mode", ["plugins_arg", "imperative_register"])
def test_agent_plugin_native_vertebra_init_and_receive_route_discovery(mode: str) -> None:
    """AgentPlugin integrates with Vertebra AppConfig, ReceiveRoutePlugin, and on_app_ready."""

    @get("/ping")
    @mcp_tool(name="ping_tool", description="Ping service")
    def ping_handler() -> str:
        return "pong"

    @get("/doc")
    @resource(uri="docs://intro", name="intro", description="Intro doc")
    def doc_handler() -> str:
        return "hello"

    @get("/prompt")
    @prompt(name="greet_prompt", description="Greet user")
    def prompt_handler() -> list[PromptMessage]:
        return [PromptMessage(role="user", content=TextContent(text="hi"))]

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="native-plugin-mcp")))
    assert isinstance(plugin, InitPlugin)
    assert isinstance(plugin, ReceiveRoutePlugin)

    if mode == "plugins_arg":
        app = Vertebra(route_handlers=[ping_handler, doc_handler, prompt_handler], plugins=[plugin])
    else:
        app = Vertebra(route_handlers=[ping_handler, doc_handler, prompt_handler])
        app.register(plugin)

    assert app.plugins.get(AgentPlugin) is plugin
    assert plugin.mcp_registry.get_tool("ping_tool") is not None
    assert [entry.uri for entry in plugin.mcp_registry.list_resources()] == ["docs://intro"]
    assert [entry.name for entry in plugin.mcp_registry.list_prompts()] == ["greet_prompt"]

    assert app.state["mcp_registry"] is plugin.mcp_registry
    assert app.state["mcp_service"] is plugin.mcp_service
    assert app.state["skill_catalog"] is plugin.skill_catalog
    assert app.state["a2a_service"] is plugin.a2a_service
    assert app.state["agent_runtime"] is plugin.runtime
    assert app.state["agent_observability"] is plugin.observability
    assert app.state["agent_chat_controller"] is plugin.chat_controller

    assert "mcp_registry" in app.dependencies
    assert "agent_runtime" in app.dependencies
    assert "mcp_registry" in app.dependency_registry.providers
    assert "agent_runtime" in app.dependency_registry.providers
    assert isinstance(app.dependency_registry.providers["mcp_registry"], Provider)
    assert app.dependency_registry.providers["mcp_registry"].scope == "app"
    assert isinstance(app.dependency_registry.providers["agent_runtime"], Provider)
    assert app.dependency_registry.providers["agent_runtime"].scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("mcp_registry") is plugin.mcp_registry
    assert app.dependency_context.solve_sync("agent_runtime") is plugin.runtime

    indexed = {(info.method, info.path) for info in app.handler_index.values()}
    assert ("POST", "/mcp") in indexed
    assert ("POST", "/agent/chat") in indexed
    assert ("POST", "/agent/turns") in indexed
    assert ("POST", "/agent/turns/async") in indexed
    assert ("GET", "/agent/turns/{turn_id}/stream") in indexed
    assert ("POST", "/agent/confirmations/{token}") in indexed
    assert ("GET", "/agent/sessions/{session_id}") in indexed
    assert ("DELETE", "/agent/sessions/{session_id}") in indexed

    published = {document.path: document for document in app.discovery_documents}
    assert "/.well-known/mcp.json" in published
    manifest = decode_json(published["/.well-known/mcp.json"].body)
    assert manifest["tools"] == ["ping_tool"]
    assert plugin.mcp_http_handler is not None
    assert plugin.mcp_http_handler._app is app


def test_agent_plugin_preserves_existing_dependencies_and_direct_vertebra_init() -> None:
    """AppConfig dependency registration uses setdefault and on_app_init(Vertebra) mounts directly."""
    custom_registry = ToolRegistry()

    def custom_provider() -> ToolRegistry:
        return custom_registry

    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="override-mcp")))
    app = Vertebra(dependencies={"mcp_registry": custom_provider}, plugins=[plugin])
    assert app.dependencies["mcp_registry"].fn is custom_provider
    assert app.dependency_registry.providers["mcp_registry"].fn is custom_provider
    with DIContext(app.dependency_registry, "handler", parent=app.dependency_context) as ctx:
        assert ctx.solve_sync("mcp_registry") is custom_registry
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("agent_runtime") is plugin.runtime

    direct_app = Vertebra()
    direct_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="direct-mcp")))
    assert direct_plugin.on_app_init(direct_app) is direct_app
    indexed = {(info.method, info.path) for info in direct_app.handler_index.values()}
    assert ("POST", "/mcp") in indexed
    assert ("POST", "/agent/chat") in indexed


def test_agent_plugin_declarative_tools_and_type_dependency_keys() -> None:
    """AgentPlugin(tools=[...]) registers declarative MCP callables and exposes TypeDependency providers."""

    @tool(name="sum_pair", description="Add two numbers")
    def sum_pair(a: int, b: int) -> int:
        return a + b

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="typed-mcp"),
            a2a=A2AConfig(base_url="https://agents.example.test"),
            skills=SkillCatalog((Skill.build("helper", "Helps", body="Skill body"),)),
        ),
        tools=[sum_pair],
    )
    app = Vertebra(plugins=[plugin])

    @app.get("/agent-types")
    def agent_types(
        reg: TypeDependency[ToolRegistry],
        rt: TypeDependency[AgentRuntime],
        cat: TypeDependency[SkillCatalog],
        obs: TypeDependency[AgentTelemetryRecorder],
        mcp_svc: TypeDependency[MCPCore],
        a2a_svc: TypeDependency[A2AService],
    ) -> list[str]:
        assert reg is plugin.mcp_registry
        assert rt is plugin.runtime
        assert cat is plugin.skill_catalog
        assert obs is plugin.observability
        assert mcp_svc is plugin.mcp_service
        assert a2a_svc is plugin.a2a_service
        return [spec.name for spec in reg.list_tools()]

    registered_tool = plugin.mcp_registry.get_tool("sum_pair")
    assert registered_tool is not None
    assert asyncio.run(registered_tool.invoke({"a": 1, "b": 2})) == 3
    assert isinstance(plugin.skill_catalog, SkillCatalog)
    types_spec = compile_handler_spec(app._handlers[_make_handler_id("GET", "/agent-types")])
    assert types_spec.invoker(NativeRequest.from_parts("GET", "/agent-types", b"")) == ["sum_pair"]
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(ToolRegistry) is plugin.mcp_registry
    assert app.dependency_context.solve_sync(AgentRuntime) is plugin.runtime
    assert app.dependency_context.solve_sync(SkillCatalog) is plugin.skill_catalog
    assert app.dependency_context.solve_sync(AgentTelemetryRecorder) is plugin.observability
    assert app.dependency_context.solve_sync(MCPCore) is plugin.mcp_service
    assert app.dependency_context.solve_sync(A2AService) is plugin.a2a_service


def test_mcp_service_alias_removed_and_plugin_uses_mcp_core() -> None:
    """AgentPlugin instantiates MCPCore and ToolRegistry."""
    plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="canonical-core")))
    assert type(plugin.mcp_service) is MCPCore
    assert type(plugin.mcp_registry) is ToolRegistry


@pytest.mark.parametrize("opt_val", [False, None, "", "   "])
def test_register_route_handler_opts_out_false_none_and_blank_mcp_tool(opt_val: Any) -> None:
    """Passing mcp_tool=False, None, or blank strings opts routes out cleanly without registering literals."""

    def handler() -> str:
        return "ok"

    registry = ToolRegistry()
    registry.register_route_handler(handler, opt={"mcp_tool": opt_val})
    assert registry.list_tools() == []


def test_agent_plugin_litestar_a2a_merges_agent_card_route_opt() -> None:
    """AgentPlugin._mount_litestar_a2a merges agent_card_route_opt onto the Agent Card route only."""
    litestar = pytest.importorskip("litestar")

    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(
                agent_card=AgentCard(name="LitestarOptAgent"),
                agent_card_route_opt={"custom_card_opt": "yes", "exclude_from_auth": False},
            ),
        )
    )
    app = litestar.Litestar(route_handlers=[], plugins=[plugin])
    by_path = {route.path: route.route_handlers for route in app.routes}
    card_handlers = by_path["/.well-known/agent-card.json"]
    assert card_handlers
    for handler in card_handlers:
        assert handler.opt == {"exclude_from_auth": False, "custom_card_opt": "yes"}

    rpc_handlers = by_path["/a2a"]
    assert rpc_handlers
    for handler in rpc_handlers:
        assert "custom_card_opt" not in handler.opt

    default_plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            a2a=A2AConfig(agent_card=AgentCard(name="DefaultLitestarOptAgent")),
        )
    )
    default_app = litestar.Litestar(route_handlers=[], plugins=[default_plugin])
    default_by_path = {route.path: route.route_handlers for route in default_app.routes}
    for handler in default_by_path["/.well-known/agent-card.json"]:
        assert handler.opt == {"exclude_from_auth": True}


@pytest.mark.anyio
async def test_agent_plugin_registers_deduplicated_mcp_shutdown_hook_across_hosts() -> None:
    """AgentPlugin registers mcp_service.aclose once across native mount_native, AppConfig, and Litestar."""
    pytest.importorskip("litestar")

    closed_hosts: list[str] = []

    def _track_aclose(service: MCPCore, label: str) -> None:
        original = service.aclose

        async def _wrapped() -> None:
            closed_hosts.append(label)
            await original()

        cast("Any", service).aclose = _wrapped

    native_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="shutdown-native")))
    assert native_plugin.mcp_service is not None
    _track_aclose(native_plugin.mcp_service, "mount_native")
    native_app = Vertebra()
    native_plugin.mount_native(native_app)
    with pytest.raises(ImproperConfigurationError, match="Handler already registered"):
        native_plugin.mount_native(native_app)
    assert native_app._shutdown_hooks.count(native_plugin.mcp_service.aclose) == 1
    await native_app.shutdown()
    assert closed_hosts == ["mount_native"]

    config_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="shutdown-app-config")))
    assert config_plugin.mcp_service is not None
    _track_aclose(config_plugin.mcp_service, "app_config")
    config_app = Vertebra(plugins=[config_plugin])
    assert config_app._shutdown_hooks.count(config_plugin.mcp_service.aclose) == 1
    await config_app.shutdown()
    assert closed_hosts == ["mount_native", "app_config"]

    litestar_plugin = AgentPlugin(AgentPluginConfig(mcp=MCPConfig(server_name="shutdown-litestar")))
    assert litestar_plugin.mcp_service is not None
    _track_aclose(litestar_plugin.mcp_service, "litestar")
    with create_test_client(route_handlers=[], plugins=[litestar_plugin]) as client:
        assert litestar_plugin.mcp_service.aclose in client.app.on_shutdown
    assert closed_hosts == ["mount_native", "app_config", "litestar"]


@pytest.mark.anyio
@pytest.mark.parametrize("host", ["native", "litestar"])
async def test_agent_plugin_mounts_mcp_server_facade_and_runs_lifespan(host: str) -> None:
    """AgentPluginConfig(mcp=MCPServer(...)) shares registry/core and wires startup/shutdown lifespan."""
    events: list[str] = []

    @asynccontextmanager
    async def server_lifespan(srv: MCPServer) -> AsyncIterator[dict[str, str]]:
        events.append(f"enter:{srv.name}")
        try:
            yield {"region": "us-central1"}
        finally:
            events.append(f"exit:{srv.name}")

    mcp_server = MCPServer("billing-mcp", version="2.4.0", lifespan=server_lifespan)

    @mcp_server.tool
    async def active_region(ctx: MCPContext) -> str:
        return str(ctx.lifespan["region"])

    plugin = AgentPlugin(AgentPluginConfig(mcp=mcp_server))
    assert plugin.mcp_server is mcp_server
    assert plugin.mcp_service is mcp_server.core
    assert plugin.mcp_registry is mcp_server.registry

    call_headers, call_body = _stateless_request("tools/call", params={"name": "active_region", "arguments": {}})

    if host == "native":
        app = Vertebra(plugins=[plugin])
        await app.startup()
        assert events == ["enter:billing-mcp"]
        route_map = {(r.method.upper(), r.path): r.handler for r in app.routes}
        status, _, raw = await compile_handler_spec(route_map[("POST", "/mcp")]).invoker(
            NativeRequest.from_parts("POST", "/mcp", call_body, headers=list(call_headers.items()))
        )
        assert status == 200
        assert decode_json(raw)["result"]["content"][0]["text"] == "us-central1"
        await app.shutdown()
        assert events == ["enter:billing-mcp", "exit:billing-mcp"]
    else:
        pytest.importorskip("litestar")

        with create_test_client(route_handlers=[], plugins=[plugin]) as client:
            assert events == ["enter:billing-mcp"]
            resp = client.post("/mcp", content=call_body, headers=call_headers)
            assert resp.status_code == 200
            assert resp.json()["result"]["content"][0]["text"] == "us-central1"
        assert events == ["enter:billing-mcp", "exit:billing-mcp"]


@pytest.mark.anyio
async def test_agent_plugin_mounts_gemini_live_bridge_on_native_vertebra() -> None:
    """AgentPluginConfig(live=GeminiLiveConfig(...)) constructs and mounts GeminiLiveBridge wired to plugin services."""

    @tool(name="check_gate", description="Look up airport departure gate")
    def check_gate(flight: str) -> dict[str, str]:
        return {"flight": flight, "gate": "B12"}

    live_config = GeminiLiveConfig(
        path="/agent/live",
        model="gemini-4-live",
        api_key="server-only-live-key",
    )
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=MCPConfig(server_name="live-plugin-mcp"),
            live=live_config,
        ),
        tools=[check_gate],
    )
    assert isinstance(plugin.live_bridge, GeminiLiveBridge)
    assert plugin.live_bridge.tool_registry is plugin.mcp_registry
    assert plugin.live_bridge.runtime is plugin.runtime
    assert plugin.live_bridge.confirmation_gate is plugin.runtime.confirmation_gate

    setup_frame = plugin.live_bridge.build_setup_frame()
    tool_names = [decl["name"] for decl in setup_frame["setup"]["tools"][0]["functionDeclarations"]]
    assert "check_gate" in tool_names

    app = Vertebra(plugins=[plugin])
    assert app.state["live_bridge"] is plugin.live_bridge
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(GeminiLiveBridge) is plugin.live_bridge

    async with AsyncTestClient(app) as client:
        http_resp = await client.get("/agent/live")
        assert http_resp.status_code == 426
        assert http_resp.headers.get("upgrade") == "websocket"

    prebuilt = GeminiLiveBridge(GeminiLiveConfig(path="/custom/live", api_key="k2"))
    prebuilt_plugin = AgentPlugin(AgentPluginConfig(mcp=None, live=prebuilt))
    assert prebuilt_plugin.live_bridge is prebuilt
    assert prebuilt.tool_registry is prebuilt_plugin.mcp_registry
    assert prebuilt.runtime is prebuilt_plugin.runtime
    prebuilt_app = Vertebra(plugins=[prebuilt_plugin])
    async with AsyncTestClient(prebuilt_app) as client:
        resp = await client.get("/custom/live")
        assert resp.status_code == 426


@pytest.mark.anyio
async def test_agent_plugin_registers_deduplicated_runtime_shutdown_hook() -> None:
    """AgentPlugin registers runtime.aclose once on native Vertebra, AppConfig, and host fallback."""

    class TrackingProvider:
        def __init__(self) -> None:
            self.aclose_calls = 0

        async def aclose(self) -> None:
            self.aclose_calls += 1

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="")

    native_provider = TrackingProvider()
    native_plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            runtime=AgentRuntime(model_provider=native_provider),
        )
    )
    native_app = Vertebra()
    native_plugin.mount_native(native_app)
    with pytest.raises(ImproperConfigurationError, match="Handler already registered"):
        native_plugin.mount_native(native_app)
    assert native_app._shutdown_hooks.count(native_plugin.runtime.aclose) == 1
    await native_app.shutdown()
    assert native_provider.aclose_calls == 1

    config_provider = TrackingProvider()
    config_plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            runtime=AgentRuntime(model_provider=config_provider),
        )
    )
    config_app = Vertebra(plugins=[config_plugin])
    assert config_app._shutdown_hooks.count(config_plugin.runtime.aclose) == 1
    await config_app.shutdown()
    assert config_provider.aclose_calls == 1

    host_provider = TrackingProvider()
    host_plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            runtime=AgentRuntime(model_provider=host_provider),
        )
    )
    host_config = SimpleNamespace(on_shutdown=[], state={}, dependencies={}, route_handlers=[])
    host_plugin.on_app_init(host_config)
    host_plugin.on_app_init(host_config)
    assert host_config.on_shutdown.count(host_plugin.runtime.aclose) == 1
    for hook in host_config.on_shutdown:
        await hook()
    assert host_provider.aclose_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("engine_mode", "host_mode", "prebuilt_runtime"),
    [
        ("auto", "app_config", False),
        ("prebuilt", "app_config", True),
        ("auto", "mount_native", False),
        ("prebuilt", "generic", True),
    ],
)
async def test_agent_plugin_hooks_workflows_stores_and_shutdown_cleanup(
    engine_mode: str,
    host_mode: str,
    prebuilt_runtime: bool,
) -> None:
    """AgentPlugin wires hooks, workflows, stores, /workflows/{run_id}/resume, and shutdown flush/close order."""
    events: list[str] = []

    class RecordingHook(BaseRuntimeHook):
        def __init__(self, label: str) -> None:
            self.label = label

        async def before_run(self, request: Any, ctx: HookContext) -> None:
            events.append(f"hook:{self.label}")

        async def aclose(self) -> None:
            events.append(f"hook:{self.label}:aclose")

    class TrackingProvider:
        async def aclose(self) -> None:
            events.append("provider:aclose")

        async def stream_chat(
            self,
            messages: Sequence[AgentMessage],
            tools: Sequence[Tool],
            system_instruction: str,
            *,
            context: AgentContext | None = None,
        ) -> AsyncIterator[ModelDelta]:
            yield ModelDelta(event_type="delta", text="ok")

    class TrackingConfirmationStore(CacheConfirmationStore):
        def close(self) -> None:
            events.append("confirm_store:close")
            super().close()

    class TrackingWorkflowStore(CacheWorkflowCheckpointStore):
        async def aclose(self) -> None:
            events.append("workflow_store:aclose")

    class TrackingBufferedSessionStore(BufferedSessionStore):
        async def flush(self, session_id: str | None = None, *, owner: str | None = None) -> None:
            events.append("session_store:flush")
            await super().flush(session_id, owner=owner)

    @node
    async def wait_step(ctx: WorkflowContext, seed: Any) -> RequestInput:
        return RequestInput(interrupt_id="ask", message="Proceed?")

    @node
    async def done_step(ctx: WorkflowContext, reply: Any) -> dict[str, Any]:
        return {"reply": reply, "run_id": ctx.run_id}

    wf = Workflow("plugin_wf", (Edge(source=wait_step, target=done_step),))

    wf_cache = AsyncCacheStore("memory://", key_prefix="vtb:test:plug_wf:")
    confirm_cache = SyncCacheStore("memory://")
    wf_store = TrackingWorkflowStore(wf_cache, key_prefix="vtb:test:plug_wf:")
    confirm_store = TrackingConfirmationStore(confirm_cache)
    backing_sessions = MemorySessionStore()
    buffered_sessions = TrackingBufferedSessionStore(backing_sessions)

    hook_a = RecordingHook("a")
    hook_b = RecordingHook("b")
    provider = TrackingProvider()
    runtime_arg = AgentRuntime(model_provider=provider, hooks=(hook_a,)) if prebuilt_runtime else None
    hooks_arg = (hook_a, hook_b) if prebuilt_runtime else (hook_a,)
    prebuilt_engine = WorkflowEngine(store=wf_store) if engine_mode == "prebuilt" else None

    try:
        plugin = AgentPlugin(
            AgentPluginConfig(
                mcp=None,
                runtime=runtime_arg,
                session_store=buffered_sessions,
                identity_source=CallableIdentitySource(
                    resolver=lambda _scope: CallerIdentity(user_id="alice", tenant_id="acme")
                ),
                hooks=hooks_arg,
                workflows=(wf,),
                workflow_store=wf_store,
                workflow_engine=prebuilt_engine,
                confirmation_store=confirm_store,
            )
        )
        assert plugin.workflow_store is wf_store
        assert plugin.confirmation_store is confirm_store
        assert plugin.workflow_engine is not None
        assert plugin.chat_controller.workflow_engine is plugin.workflow_engine
        if prebuilt_runtime:
            assert plugin.runtime.hooks == (hook_a, hook_b)
        else:
            assert plugin.runtime.hooks == (hook_a,)
            assert plugin.runtime.confirmation_gate._store is confirm_store
            plugin.runtime.model_provider = provider

        await buffered_sessions.save("anonymous", "s-shutdown", [AgentMessage(role="user", content="buffered")])

        if host_mode == "app_config":
            app = Vertebra(plugins=[plugin])
            assert app.state["agent_hooks"] == plugin.runtime.hooks
            assert app.state["workflow_store"] is wf_store
            assert app.state["workflow_engine"] is plugin.workflow_engine
            assert app.state["confirmation_store"] is confirm_store
            assert app._shutdown_hooks.index(plugin.chat_controller.aclose) < app._shutdown_hooks.index(
                plugin.runtime.aclose
            )

            anon_ctx = AgentContext(identity=CallerIdentity(user_id="alice", tenant_id="acme"))
            paused = await plugin.workflow_engine.run(wf, input="go", run_id="run 1", context=anon_ctx)
            assert paused.status == "paused"

            async with AsyncTestClient(app) as client:
                resp = await client.post(
                    "/agent/workflows/run%201/resume",
                    json={"interrupt_id": "ask", "response": "yes"},
                )
                assert resp.status_code == 200
                payload = resp.json()
                assert payload["workflow_status"] == "completed"
                assert payload["output"] == {"reply": "yes", "run_id": "run 1"}
        elif host_mode == "mount_native":
            app = Vertebra()
            plugin.mount_native(app)
            assert any(r.method == "POST" and r.path == "/agent/workflows/{run_id}/resume" for r in app.routes)
            assert app._shutdown_hooks.index(plugin.chat_controller.aclose) < app._shutdown_hooks.index(
                plugin.runtime.aclose
            )
            await app.shutdown()
        else:
            host_config = SimpleNamespace(on_shutdown=[], state={}, dependencies={}, route_handlers=[])
            plugin.on_app_init(host_config)
            plugin.on_app_init(host_config)
            assert host_config.state["agent_hooks"] == plugin.runtime.hooks
            assert host_config.state["workflow_store"] is wf_store
            assert host_config.state["workflow_engine"] is plugin.workflow_engine
            assert host_config.state["confirmation_store"] is confirm_store
            assert host_config.on_shutdown.count(plugin.chat_controller.aclose) == 1
            assert host_config.on_shutdown.count(plugin.runtime.aclose) == 1
            assert host_config.on_shutdown.index(plugin.chat_controller.aclose) < host_config.on_shutdown.index(
                plugin.runtime.aclose
            )
            await host_config.on_shutdown[0]()
            await host_config.on_shutdown[1]()

        assert events[0] == "session_store:flush"
        assert "provider:aclose" in events
        assert "hook:a:aclose" in events

        flushed = await backing_sessions.load("anonymous", "s-shutdown")
        assert flushed is not None
        assert [m.content for m in flushed] == ["buffered"]
        assert "confirm_store:close" not in events
        assert "workflow_store:aclose" not in events
    finally:
        await wf_cache.aclose()
        confirm_cache.close()


@pytest.mark.parametrize(
    "export_name",
    [
        "BinaryPart",
        "ContentPart",
        "FallbackModelProvider",
        "FileUriPart",
        "GenerationOptions",
        "ModelCapabilities",
        "ServiceTier",
        "TextPart",
    ],
)
def test_providers_lazy_exports_resolve_and_are_sorted(export_name: str) -> None:
    """vertebra.agent.providers lazily exports new provider/content symbols and keeps __all__ sorted."""
    assert list(provider_all) == sorted(provider_all)
    assert export_name in provider_all
    assert getattr(agent_providers, export_name) is not None


@pytest.mark.anyio
async def test_agent_plugin_mounts_bot_routes_registers_services_and_closes_on_shutdown() -> None:
    """AgentPlugin mounts Slack, Discord, and Google Chat webhook routes and closes adapters on shutdown."""
    closed: list[str] = []

    class TrackingSlackAdapter(SlackBotAdapter):
        async def aclose(self) -> None:
            closed.append("slack")
            await super().aclose()

    class TrackingDiscordAdapter(DiscordBotAdapter):
        async def aclose(self) -> None:
            closed.append("discord")
            await super().aclose()

    class TrackingGoogleChatAdapter(GoogleChatBotAdapter):
        async def aclose(self) -> None:
            closed.append("gchat")
            await super().aclose()

    class TrackingBotRouter(BotRouter):
        async def aclose(self) -> None:
            closed.append("router")
            await super().aclose()

    signing_secret = "test-token-placeholder"
    slack_adapter = TrackingSlackAdapter(
        SlackBotConfig(
            signing_secret=signing_secret,
            bot_token="test-token-placeholder",
            webhook_path="/bots/slack",
        )
    )
    discord_adapter = TrackingDiscordAdapter(
        DiscordBotConfig(
            application_id="app-1",
            public_key="00" * 32,
            bot_token="test-token-placeholder",
            webhook_path="/bots/discord",
        )
    )
    gchat_adapter = TrackingGoogleChatAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path="/bots/gchat",
        )
    )

    runtime = AgentRuntime()
    custom_router = TrackingBotRouter(runtime)
    plugin = AgentPlugin(
        AgentPluginConfig(
            mcp=None,
            runtime=runtime,
            bots=(slack_adapter, discord_adapter, gchat_adapter),
            bot_router=custom_router,
        )
    )
    app = Vertebra(plugins=[plugin])

    services = AgentServices.from_app(app)
    assert services is not None
    assert services.bots == (slack_adapter, discord_adapter, gchat_adapter)
    assert services.bot_router is custom_router
    assert app.state["agent_bots"] == (slack_adapter, discord_adapter, gchat_adapter)
    assert app.state["agent_bot_router"] is custom_router
    post_paths = {route.path for route in app.routes if route.method == "POST"}
    assert {"/bots/slack", "/bots/discord", "/bots/gchat"} <= post_paths

    timestamp = str(int(time.time()))
    slack_body = encode_json_bytes({"type": "url_verification", "challenge": "hello-bot"})
    basestring = b"v0:" + timestamp.encode("ascii") + b":" + slack_body
    digest = hmac.new(signing_secret.encode("utf-8"), basestring, hashlib.sha256).hexdigest()

    async with AsyncTestClient(app) as client:
        slack_resp = await client.post(
            "/bots/slack",
            content=slack_body,
            headers={
                "content-type": "application/json",
                "x-slack-signature": f"v0={digest}",
                "x-slack-request-timestamp": timestamp,
            },
        )
        assert slack_resp.status_code == 200
        assert slack_resp.json() == {"challenge": "hello-bot"}

        discord_resp = await client.post("/bots/discord", json={"type": 1})
        assert discord_resp.status_code == 401

        gchat_resp = await client.post(
            "/bots/gchat",
            json={"type": "MESSAGE", "message": {"text": "hi"}, "space": {"name": "spaces/s1"}},
        )
        assert gchat_resp.status_code == 401

    assert closed == ["slack", "discord", "gchat", "router"]


@pytest.mark.parametrize(
    ("path_a", "path_b"),
    [
        ("/agent/bots/dup", "/agent/bots/dup"),
        ("/agent/bots/dup", "/agent/bots/dup/"),
    ],
    ids=["exact-match", "trailing-slash-normalized"],
)
def test_agent_plugin_rejects_duplicate_bot_webhook_paths(path_a: str, path_b: str) -> None:
    """AgentPlugin raises ValueError when two configured bot adapters share a webhook path."""
    slack = SlackBotAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            webhook_path=path_a,
        )
    )
    gchat = GoogleChatBotAdapter(
        GoogleChatBotConfig(
            audience="https://example.com/bots/gchat",
            webhook_path=path_b,
        )
    )
    with pytest.raises(ValueError, match="Duplicate bot webhook_path"):
        AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack, gchat)))


@pytest.mark.anyio
@pytest.mark.parametrize("host_mode", ["mount_native", "generic"])
async def test_agent_plugin_bot_mounting_host_modes(host_mode: str) -> None:
    """AgentPlugin registers bots on AgentServices and shuts down adapters across native and generic hosts."""
    closed: list[str] = []

    class TrackingSlackAdapter(SlackBotAdapter):
        async def aclose(self) -> None:
            closed.append("slack")
            await super().aclose()

    slack = TrackingSlackAdapter(
        SlackBotConfig(
            signing_secret="test-token-placeholder",
            bot_token="test-token-placeholder",
            webhook_path="/custom/slack",
        )
    )
    plugin = AgentPlugin(AgentPluginConfig(mcp=None, bots=(slack,)))
    assert plugin.bot_router is not None
    assert plugin.bot_router.session_store is plugin.chat_controller.session_store

    if host_mode == "mount_native":
        app = Vertebra()
        plugin.mount_native(app)
        services = AgentServices.from_app(app)
        assert services is not None
        assert services.bots == (slack,)
        assert services.bot_router is plugin.bot_router
        assert any(r.method == "POST" and r.path == "/custom/slack" for r in app.routes)
        await app.shutdown()
    else:
        host_config = SimpleNamespace(on_shutdown=[], state={}, dependencies={}, route_handlers=[])
        plugin.on_app_init(host_config)
        services = AgentServices.from_app(host_config)
        assert services is not None
        assert services.bots == (slack,)
        assert services.bot_router is plugin.bot_router
        assert host_config.state["agent_bots"] == (slack,)
        assert host_config.state["agent_bot_router"] is plugin.bot_router
        assert plugin.aclose in host_config.on_shutdown
        await plugin.aclose()

    assert closed == ["slack"]
