"""Unified AgentPlugin mounting agent harness on native Vertebra and Litestar.

This module provides AgentPlugin and AgentPluginConfig for mounting MCP 2026-07-28,
A2A 1.0, AgentChatController, and .well-known discovery manifests on both native
vertebra.framework.Vertebra and Litestar applications with automatic opt-attribute handler discovery.
"""

import re
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec
from anyio import CancelScope

from vertebra._vertebra import Request
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.routes import A2AHttpHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.controller import AgentChatController
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext, LoweredHeaders
from vertebra.agent.core.schema import Tool
from vertebra.agent.core.validation import match_allowed_host, origin_allowed
from vertebra.agent.mcp.controllers import PromptController, SkillController
from vertebra.agent.mcp.models import MCPConfig, PromptEntry, ResourceEntry, ResourceTemplateEntry
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import MCPBindingsConfig, MCPHttpHandler
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.webmcp import WebMCPConfig
from vertebra.agent.runtime import AgentRuntime
from vertebra.agent.services import AgentServices
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.extensions.litestar.config import VertebraConfig
from vertebra.extensions.litestar.mcp.plugin import (
    bind_skill_sources,
    configure_app_mcp,
    mcp_descriptor_handler,
    normalized_path,
    route_paths,
)
from vertebra.framework.app import Vertebra
from vertebra.framework.config import AppConfig
from vertebra.framework.di import Provider
from vertebra.framework.plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework.routing.router import Route
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from litestar import Request as LitestarRequest
    from litestar import Response as LitestarResponse

    from vertebra.agent.a2a.sdk import A2ABindingsConfig
    from vertebra.agent.acp.models import ACPConfig
    from vertebra.agent.acp.routes import ACPMount
    from vertebra.agent.acp.service import ACPService
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.core.sse_hub import StreamBody
    from vertebra.agent.live.gemini import GeminiLiveBridge, GeminiLiveConfig
    from vertebra.server.discovery import DiscoveryDocument

__all__ = [
    "AgentPlugin",
    "AgentPluginConfig",
]


class AgentPluginConfig(msgspec.Struct, frozen=True, kw_only=True):
    """Configuration options for mounting the agentic harness."""

    mcp: MCPConfig | MCPServer | None = msgspec.field(default_factory=MCPConfig)
    """Model Context Protocol server configuration, pre-built ``MCPServer``, or ``None`` to disable MCP."""
    mcp_bindings: MCPBindingsConfig | None = None
    """Optional public MCP Server Card and transport authorization."""
    a2a: A2AConfig | None = None
    """Agent-to-Agent 1.0 protocol configuration, or `None` to disable A2A endpoints."""
    a2a_bindings: "A2ABindingsConfig | None" = None
    """Configure native A2A 1.0 bindings. Unspecified options enable the default JSON-RPC binding."""
    a2a_v03_only: bool = False
    """Mount only the A2A 0.3 slash-method protocol, without the optional A2A SDK."""
    acp: "ACPConfig | None" = None
    """Agent Client Protocol (ACP) configuration, or `None` to disable ACP endpoints."""
    live: "GeminiLiveConfig | GeminiLiveBridge | None" = None
    """Optional Gemini Live API WebSocket bridge configuration or pre-built bridge instance."""
    runtime: AgentRuntime | None = None
    """Pre-configured `AgentRuntime` instance executing multi-turn agent requests."""
    agent_base_path: str = "/agent"
    """HTTP route prefix for chat, turn streaming, confirmation, and session endpoints."""
    identity_source: "IdentitySource | None" = None
    """Optional trusted caller identity policy for the agent chat routes."""
    observability: AgentTelemetryRecorder | None = None
    """OpenTelemetry `gen_ai.*` span and audit recorder attached to protocol services."""
    queue_service: Any = None
    """Optional queue service reference for integrations that schedule agent work."""
    session_store: Any = None
    """Optional `AgentSessionStore` backend persisting multi-turn conversation history."""
    skills: MCPSkillsConfig | SkillCatalog | None = None
    """Optional MCP skills configuration or pre-built SkillCatalog."""
    allow_client_dynamic_context: bool = False
    """Accept caller-supplied `dynamic_context` on chat and turn requests when true."""


class AgentPlugin(InitPlugin, ReceiveRoutePlugin):
    """Agentic harness plugin mounting protocols on native Vertebra and Litestar."""

    _CHAT_ENDPOINT_SPECS: tuple[tuple[str, str], ...] = (
        ("POST", "/chat"),
        ("POST", "/turns"),
        ("POST", "/turns/async"),
        ("GET", "/turns/{turn_id}/stream"),
        ("POST", "/confirmations/{token}"),
        ("GET", "/sessions/{session_id}"),
        ("DELETE", "/sessions/{session_id}"),
    )

    def __init__(
        self,
        config: AgentPluginConfig | None = None,
        *,
        tools: Sequence[Any] = (),
    ) -> None:
        self.config = config or AgentPluginConfig()
        self.observability = self.config.observability or AgentTelemetryRecorder()
        recorder = getattr(self.observability, "recorder", self.observability)
        self.runtime = self.config.runtime or AgentRuntime(telemetry=recorder)
        raw_mcp = self.config.mcp
        if isinstance(raw_mcp, MCPServer):
            self.mcp_server: MCPServer | None = raw_mcp
            self.mcp_registry = raw_mcp.registry
            for item in tools:
                self._inspect_item(item)
            self.skill_catalog = (
                SkillCatalog.coerce(self.config.skills, telemetry=recorder) or raw_mcp.core.skill_catalog
            )
            self.mcp_service: MCPCore | None = raw_mcp.core
            self.mcp_http_handler: MCPHttpHandler | None = (
                MCPHttpHandler(raw_mcp.core, bindings=self.config.mcp_bindings)
                if self.config.mcp_bindings is not None
                else raw_mcp.http_handler
            )
        else:
            self.mcp_server = None
            mcp_cfg = (
                _advertise_confirmation_endpoint(raw_mcp, self.config.agent_base_path) if raw_mcp is not None else None
            )
            infer_annotations = mcp_cfg.infer_http_method_annotations if mcp_cfg is not None else True
            self.mcp_registry = ToolRegistry(
                confirmation_gate=self.runtime.confirmation_gate,
                infer_http_method_annotations=infer_annotations,
            )
            for item in tools:
                self._inspect_item(item)
            self.skill_catalog = SkillCatalog.coerce(self.config.skills, telemetry=recorder)
            self.mcp_service = (
                MCPCore(
                    registry=self.mcp_registry,
                    config=mcp_cfg,
                    telemetry=recorder,
                    confirmation_gate=self.runtime.confirmation_gate,
                    skill_catalog=self.skill_catalog,
                )
                if mcp_cfg is not None
                else None
            )
            self.mcp_http_handler = (
                MCPHttpHandler(self.mcp_service, bindings=self.config.mcp_bindings)
                if self.mcp_service is not None
                else None
            )
        self._mcp_shutdown_apps: list[Vertebra] = []
        self.a2a_service = (
            A2AService(
                config=self.config.a2a,
                telemetry=recorder,
                tool_registry=self.mcp_registry,
            )
            if self.config.a2a is not None
            else None
        )
        self.a2a_http_handler: A2AHttpHandler | None = None
        self._a2a_shutdown_apps: list[Vertebra] = []
        self.acp_service: ACPService | None = None
        self.acp_mount: ACPMount | None = None
        if self.config.acp is not None:
            acp_service_mod = ensure_module("vertebra.agent.acp.service")
            acp_routes_mod = ensure_module("vertebra.agent.acp.routes")
            self.acp_service = acp_service_mod.ACPService(
                runtime=self.runtime,
                config=self.config.acp,
                session_store=self.config.session_store,
                skill_catalog=self.skill_catalog,
                tool_registry=self.mcp_registry,
                telemetry=recorder,
            )
            self.acp_mount = acp_routes_mod.ACPMount(self.acp_service)
        self._acp_mounted_apps: list[Vertebra] = []
        self.live_bridge: GeminiLiveBridge | None = None
        if self.config.live is not None:
            live_mod = ensure_module("vertebra.agent.live.gemini")
            if isinstance(self.config.live, live_mod.GeminiLiveBridge):
                bridge = cast("GeminiLiveBridge", self.config.live)
                if bridge.tool_registry is None:
                    bridge.tool_registry = self.mcp_registry
                if bridge.runtime is None:
                    bridge.runtime = self.runtime
                self.live_bridge = bridge
            else:
                live_cfg = cast("GeminiLiveConfig", self.config.live)
                if live_cfg.identity_source is None and self.config.identity_source is not None:
                    live_cfg = msgspec.structs.replace(live_cfg, identity_source=self.config.identity_source)
                self.live_bridge = live_mod.GeminiLiveBridge(
                    config=live_cfg,
                    tool_registry=self.mcp_registry,
                    runtime=self.runtime,
                    confirmation_gate=self.runtime.confirmation_gate,
                    telemetry=recorder,
                )
        self._live_mounted_apps: list[Vertebra] = []
        self.chat_controller = AgentChatController(
            runtime=self.runtime,
            session_store=self.config.session_store,
            base_path=self.config.agent_base_path,
            queue_service=self.config.queue_service,
            allow_client_dynamic_context=self.config.allow_client_dynamic_context,
        )

    def _native_chat_routes(self) -> tuple[Route, ...]:
        """Build native Route objects for the agent chat controller endpoints."""
        prefix = self.config.agent_base_path.rstrip("/")
        ctrl = self.chat_controller

        async def _chat_endpoint(
            request: Request,
        ) -> tuple[int, dict[str, str], "bytes | AsyncIterable[bytes] | StreamBody"]:
            headers = request.headers_dict()
            context = AgentContext.current() or AgentContext.from_scope(
                request.asgi_scope().copy(), identity_source=self.config.identity_source
            )
            return await ctrl.handle_request(request.method, request.path, headers, request.body or b"", context)

        return tuple(
            Route(method=method, path=f"{prefix}{path}", handler=_chat_endpoint)
            for method, path in self._CHAT_ENDPOINT_SPECS
        )

    def _mount_native_protocols(self, app: Vertebra) -> None:
        """Mount native MCP and A2A protocol handlers and discovery documents onto ``app``."""
        if self.mcp_service is not None:
            self.mcp_service.bind_di(app.dependency_registry, app.dependency_context)
            if not any(mounted is app for mounted in self._mcp_shutdown_apps):
                self._mcp_shutdown_apps.append(app)
                if self.mcp_server is not None and self.mcp_server.has_lifespan:
                    if self.mcp_server.startup not in app._startup_hooks:
                        app.on_startup(self.mcp_server.startup)
                    if self.mcp_server.shutdown not in app._shutdown_hooks:
                        app.on_shutdown(self.mcp_server.shutdown)
                elif self.mcp_service.aclose not in app._shutdown_hooks:
                    app.on_shutdown(self.mcp_service.aclose)
        if self.mcp_http_handler is not None:
            self.mcp_http_handler.mount(app, identity_source=self.config.identity_source)

        if self.a2a_service is not None:
            if self.a2a_http_handler is None:
                self.a2a_http_handler = self._build_a2a_handler(self.a2a_service)
            self.a2a_http_handler.mount(app, identity_source=self.config.identity_source)
            if not any(mounted is app for mounted in self._a2a_shutdown_apps):
                self._a2a_shutdown_apps.append(app)
                if self.a2a_service.aclose not in app._shutdown_hooks:
                    app.on_shutdown(self.a2a_service.aclose)

        if (
            self.acp_service is not None
            and self.acp_mount is not None
            and not any(mounted is app for mounted in self._acp_mounted_apps)
        ):
            self._acp_mounted_apps.append(app)
            app.mount(self.acp_service.config.path, self.acp_mount, protocol="asgi")
            if self.acp_service.aclose not in app._shutdown_hooks:
                app.on_shutdown(self.acp_service.aclose)

        if self.live_bridge is not None and not any(mounted is app for mounted in self._live_mounted_apps):
            self._live_mounted_apps.append(app)
            app.mount(self.live_bridge.config.path, self.live_bridge, protocol="asgi")

    def mount_native(self, app: Vertebra) -> None:
        """Mount agent routes and discovery endpoints on native Vertebra app."""
        AgentServices.register(
            app,
            mcp=self.mcp_service,
            a2a=self.a2a_service,
            acp=self.acp_service,
            runtime=self.runtime,
        )
        self.mcp_registry.discover_app_routes(app)
        self._mount_native_protocols(app)
        self.chat_controller.mark_native_mount()
        for route in self._native_chat_routes():
            app.add_route(route)

    def receive_route(self, route: Route) -> None:
        """Inspect a native route handler for MCP decorators and register discovered capabilities."""
        handler = route.handler
        if (
            hasattr(handler, "_mcp_tool_meta")
            or hasattr(handler, "_mcp_resource")
            or hasattr(handler, "_mcp_resource_template")
            or hasattr(handler, "_mcp_prompt")
        ):
            self.mcp_registry.register_route_handler(route)

    def on_app_init(self, app_config: Any) -> Any:
        """Configure native Vertebra AppConfig or Litestar AppConfig with agent services and routes."""
        if isinstance(app_config, Vertebra):
            self.mount_native(app_config)
            return app_config

        if isinstance(app_config, AppConfig):
            AgentServices.register(
                app_config,
                mcp=self.mcp_service,
                a2a=self.a2a_service,
                acp=self.acp_service,
                runtime=self.runtime,
            )
            app_config.state["mcp_registry"] = self.mcp_registry
            app_config.state["mcp_service"] = self.mcp_service
            if self.mcp_server is not None:
                app_config.state["mcp_server"] = self.mcp_server
            app_config.state["skill_catalog"] = self.skill_catalog
            app_config.state["a2a_service"] = self.a2a_service
            app_config.state["acp_service"] = self.acp_service
            app_config.state["live_bridge"] = self.live_bridge
            app_config.state["agent_runtime"] = self.runtime
            app_config.state["agent_observability"] = self.observability
            app_config.state["agent_chat_controller"] = self.chat_controller

            app_config.dependencies.setdefault(
                ToolRegistry,
                Provider.value(self.mcp_registry, key=ToolRegistry, scope="app"),
            )
            app_config.dependencies.setdefault(
                "mcp_registry",
                Provider.value(self.mcp_registry, key="mcp_registry", scope="app"),
            )
            app_config.dependencies.setdefault(
                AgentRuntime,
                Provider.value(self.runtime, key=AgentRuntime, scope="app"),
            )
            app_config.dependencies.setdefault(
                "agent_runtime",
                Provider.value(self.runtime, key="agent_runtime", scope="app"),
            )
            app_config.dependencies.setdefault(
                SkillCatalog,
                Provider.value(self.skill_catalog, key=SkillCatalog, scope="app"),
            )
            app_config.dependencies.setdefault(
                AgentTelemetryRecorder,
                Provider.value(self.observability, key=AgentTelemetryRecorder, scope="app"),
            )
            if self.mcp_service is not None:
                app_config.dependencies.setdefault(
                    MCPCore,
                    Provider.value(self.mcp_service, key=MCPCore, scope="app"),
                )
            if self.mcp_server is not None:
                app_config.dependencies.setdefault(
                    MCPServer,
                    Provider.value(self.mcp_server, key=MCPServer, scope="app"),
                )
            if self.a2a_service is not None:
                app_config.dependencies.setdefault(
                    A2AService,
                    Provider.value(self.a2a_service, key=A2AService, scope="app"),
                )
            if self.acp_service is not None:
                app_config.dependencies.setdefault(
                    type(self.acp_service),
                    Provider.value(self.acp_service, key=type(self.acp_service), scope="app"),
                )
            if self.live_bridge is not None:
                app_config.dependencies.setdefault(
                    type(self.live_bridge),
                    Provider.value(self.live_bridge, key=type(self.live_bridge), scope="app"),
                )

            self.chat_controller.mark_native_mount()
            app_config.route_handlers.extend(self._native_chat_routes())
            app_config.on_app_ready.append(self._mount_native_protocols)

            if self.mcp_service is not None:
                if self.mcp_server is not None and self.mcp_server.has_lifespan:
                    if self.mcp_server.startup not in app_config.on_startup:
                        app_config.on_startup.append(self.mcp_server.startup)
                    if self.mcp_server.shutdown not in app_config.on_shutdown:
                        app_config.on_shutdown.append(self.mcp_server.shutdown)
                elif self.mcp_service.aclose not in app_config.on_shutdown:
                    app_config.on_shutdown.append(self.mcp_service.aclose)
            if self.a2a_service is not None:
                if self.a2a_http_handler is None:
                    self.a2a_http_handler = self._build_a2a_handler(self.a2a_service)
                if self.a2a_service.aclose not in app_config.on_shutdown:
                    app_config.on_shutdown.append(self.a2a_service.aclose)
            if self.acp_service is not None and self.acp_service.aclose not in app_config.on_shutdown:
                app_config.on_shutdown.append(self.acp_service.aclose)

            return app_config

        if hasattr(app_config, "state"):
            AgentServices.register(
                app_config,
                mcp=self.mcp_service,
                a2a=self.a2a_service,
                acp=self.acp_service,
                runtime=self.runtime,
            )
            app_config.state["mcp_registry"] = self.mcp_registry
            app_config.state["mcp_service"] = self.mcp_service
            if self.mcp_server is not None:
                app_config.state["mcp_server"] = self.mcp_server
            app_config.state["skill_catalog"] = self.skill_catalog
            app_config.state["a2a_service"] = self.a2a_service
            app_config.state["acp_service"] = self.acp_service
            app_config.state["live_bridge"] = self.live_bridge
            app_config.state["agent_runtime"] = self.runtime
            app_config.state["agent_observability"] = self.observability
            app_config.state["agent_chat_controller"] = self.chat_controller

        if hasattr(app_config, "dependencies") and isinstance(app_config.dependencies, dict):
            di_mod = import_optional("litestar.di")
            provide_cls = getattr(di_mod, "Provide", None) if di_mod is not None else None
            if provide_cls is not None:
                app_config.dependencies["mcp_registry"] = provide_cls(
                    lambda: self.mcp_registry,
                    sync_to_thread=False,
                )
                app_config.dependencies["agent_runtime"] = provide_cls(
                    lambda: self.runtime,
                    sync_to_thread=False,
                )
            else:
                app_config.dependencies["mcp_registry"] = lambda: self.mcp_registry
                app_config.dependencies["agent_runtime"] = lambda: self.runtime

        handlers = getattr(app_config, "route_handlers", None)
        if handlers is not None:
            for plugin in list(getattr(app_config, "plugins", None) or ()):
                settings = getattr(plugin, "config", None)
                if isinstance(settings, VertebraConfig) and settings.mcp_config is not None:
                    configure_app_mcp(app_config, settings.mcp_config)
            if not _litestar_plugins(app_config, "LitestarMCP"):
                self._discover_handlers(handlers)
            if self.mcp_service is not None:
                self.mcp_service.validate()
            self._mount_litestar_routes(handlers, app_config=app_config)

        if self.mcp_service is not None:
            startup = getattr(app_config, "on_startup", None)
            shutdown = getattr(app_config, "on_shutdown", None)
            if self.mcp_server is not None and self.mcp_server.has_lifespan:
                if isinstance(startup, list) and self.mcp_server.startup not in startup:
                    startup.append(self.mcp_server.startup)
                if isinstance(shutdown, list) and self.mcp_server.shutdown not in shutdown:
                    shutdown.append(self.mcp_server.shutdown)
            elif isinstance(shutdown, list) and self.mcp_service.aclose not in shutdown:
                shutdown.append(self.mcp_service.aclose)

        return app_config

    def _discover_handlers(self, handlers: list[Any]) -> None:
        """Walk route handler hierarchy and register annotated tools, resources, and prompts."""
        for item in handlers:
            self._inspect_item(item)

    def _inspect_item(self, item: Any) -> None:
        """Inspect an individual handler, tool descriptor, controller, or router."""
        if isinstance(item, Tool):
            self.mcp_registry.register_tool(item)
            return
        if isinstance(item, ResourceEntry):
            self.mcp_registry.register_resource(item)
            return
        if isinstance(item, ResourceTemplateEntry):
            self.mcp_registry.register_resource_template(item)
            return
        if isinstance(item, PromptEntry):
            self.mcp_registry.register_prompt(item)
            return
        if callable(getattr(item, "operations", None)):
            self.mcp_registry.register_provider(item)
            return

        opt = getattr(item, "opt", None) or {}
        fn = getattr(item, "fn", item)
        if (
            "mcp_tool" in opt
            or "mcp_resource" in opt
            or "mcp_resource_template" in opt
            or "mcp_prompt" in opt
            or hasattr(fn, "_mcp_tool_meta")
            or hasattr(fn, "_mcp_resource")
            or hasattr(fn, "_mcp_resource_template")
            or hasattr(fn, "_mcp_prompt")
        ):
            self.mcp_registry.register_route_handler(item, opt=opt)

        if isinstance(item, type):
            if issubclass(item, (SkillController, PromptController)):
                self.mcp_registry.register_controller(item)
        elif isinstance(item, (SkillController, PromptController)):
            self.mcp_registry.register_controller(item)

        sub_handlers = getattr(item, "route_handlers", None)
        if sub_handlers is not None and isinstance(sub_handlers, list):
            for sub in sub_handlers:
                self._inspect_item(sub)

    def _build_a2a_handler(self, service: A2AService) -> A2AHttpHandler:
        bindings = self.config.a2a_bindings
        if self.config.a2a_v03_only:
            if bindings is not None:
                raise ValueError("A2A 0.3-only mode cannot also configure A2A 1.0 bindings")
        elif bindings is None:
            sdk = ensure_module("vertebra.agent.a2a.sdk", package="a2a-sdk", extra="a2a")
            bindings = sdk.A2ABindingsConfig()
        return A2AHttpHandler(service, registry=self.mcp_registry, bindings=bindings)

    def _mount_litestar_routes(self, route_handlers: list[Any], *, app_config: Any = None) -> None:
        """Mount Litestar route handlers for MCP, A2A, and chat controller."""
        litestar_mod = import_optional("litestar")
        if litestar_mod is None:
            return
        get_fn = getattr(litestar_mod, "get", None)
        if get_fn is None:
            return

        occupied = route_paths(route_handlers)
        litestar_mcp_plugins = _litestar_plugins(app_config, "LitestarMCP")

        srv = self.mcp_service
        handler = self.mcp_http_handler
        if srv is not None and handler is not None:
            endpoint_path = normalized_path(srv.config.path)
            delegated = [
                plugin for plugin in litestar_mcp_plugins if normalized_path(plugin.config.base_path) == endpoint_path
            ]
            if len(delegated) > 1:
                raise ValueError(f"Multiple LitestarMCP plugins claim {endpoint_path}")
            upstream = delegated[0] if delegated else None
            if upstream is None and endpoint_path in occupied:
                raise ValueError(f"AgentPlugin MCP route conflicts with an existing Litestar route at {endpoint_path}")
            if upstream is not None:
                if handler.bindings.authorization is not None or handler.bindings.server_card is not None:
                    raise ValueError(
                        "AgentPlugin MCP authorization and Server Card require ownership of the configured MCP route"
                    )
                bind_skill_sources(upstream)

            def _litestar_document_response(
                document: "DiscoveryDocument", request: "LitestarRequest[Any, Any, Any]"
            ) -> "LitestarResponse[bytes]":
                status, headers, body = document.response(request.method, request.headers.get("if-none-match", ""))
                return cast(
                    "LitestarResponse[bytes]",
                    litestar_mod.Response(content=body, status_code=status, headers=headers),
                )

            def _litestar_mcp_metadata(
                request: "LitestarRequest[Any, Any, Any]",
            ) -> "LitestarResponse[bytes]":
                response = handler.metadata_response(
                    request.method, request.url.path.rstrip("/"), request.headers.get("if-none-match", "")
                )
                return cast(
                    "LitestarResponse[bytes]",
                    litestar_mod.Response(content=response.body, status_code=response.status, headers=response.headers),
                )

            for path in handler.metadata_paths():
                if normalized_path(path) in occupied:
                    raise ValueError("MCP metadata requires a distinct Litestar route")
                route_handlers.append(
                    litestar_mod.route(
                        path,
                        http_method=["GET", "HEAD", "OPTIONS"],
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                        sync_to_thread=False,
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_litestar_mcp_metadata)
                )
            descriptors = set(occupied)
            for plugin in litestar_mcp_plugins:
                descriptors.update(route_paths(getattr(plugin, "_dynamic_handlers", ())))
            well_known_already_mounted = normalized_path(srv.config.well_known_path) in descriptors
            if srv.config.expose_well_known and not well_known_already_mounted:

                def _litestar_mcp_well_known(
                    request: "LitestarRequest[Any, Any, Any]",
                ) -> "LitestarResponse[bytes]":
                    return _litestar_document_response(handler.well_known_document(), request)

                route_handlers.append(
                    mcp_descriptor_handler(upstream, srv.config.well_known_path)
                    if upstream is not None
                    else get_fn(
                        srv.config.well_known_path,
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                        sync_to_thread=False,
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_litestar_mcp_well_known)
                )

            if upstream is None:
                srv.require_python_streams()

                async def _litestar_mcp_endpoint(
                    request: "LitestarRequest[Any, Any, Any]",
                ) -> "LitestarResponse[bytes] | Any":
                    raw_headers = LoweredHeaders.from_pairs(request.headers.items())
                    headers: dict[str, str] = dict(raw_headers)
                    context = None
                    if (
                        request.method != "OPTIONS"
                        and "host" not in raw_headers.duplicates
                        and match_allowed_host(raw_headers.get("host"), srv.config.allowed_hosts)
                        and "origin" not in raw_headers.duplicates
                        and origin_allowed(
                            raw_headers.get("origin"), raw_headers.get("host"), srv.config.allowed_origins
                        )
                    ):
                        context = await handler.request_context(
                            request.scope, headers, srv.config.identity_source or self.config.identity_source
                        )
                        if (
                            handler.bindings.authorization is not None
                            and len(request.headers.getall("authorization", [])) > 1
                        ):
                            raw_headers = LoweredHeaders.from_pairs(
                                (k, v) for k, v in request.headers.items() if k.lower() != "authorization"
                            )
                    mcp_resp = await handler.dispatch(
                        request.method,
                        request.scope.get("path", srv.config.path),
                        raw_headers,
                        await request.body(),
                        context,
                    )
                    if mcp_resp.stream is not None:
                        response_mod = getattr(litestar_mod, "response", None) or import_optional("litestar.response")
                        stream_cls = getattr(response_mod, "Stream", None) if response_mod is not None else None
                        if stream_cls is not None:
                            stream = cast("AsyncIterator[bytes]", mcp_resp.stream)

                            async def _litestar_stream() -> AsyncIterator[bytes]:
                                try:
                                    async for chunk in stream:
                                        yield chunk
                                finally:
                                    await aclose_quietly(stream)

                            return stream_cls(
                                _litestar_stream(),
                                status_code=mcp_resp.status,
                                headers=mcp_resp.headers,
                                media_type=mcp_resp.headers.get("Content-Type")
                                or mcp_resp.headers.get("content-type", "text/event-stream"),
                            )
                    return cast(
                        "LitestarResponse[bytes]",
                        litestar_mod.Response(
                            content=mcp_resp.body,
                            status_code=mcp_resp.status,
                            headers=mcp_resp.headers,
                            media_type=mcp_resp.headers.get("Content-Type")
                            or mcp_resp.headers.get("content-type", "application/json"),
                        ),
                    )

                route_handlers.append(
                    litestar_mod.route(
                        srv.config.path,
                        http_method=["POST", "GET", "DELETE", "OPTIONS"],
                        include_in_schema=False,
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_litestar_mcp_endpoint)
                )

            if (
                srv.config.webmcp is not None
                and srv.config.webmcp.enabled
                and normalized_path(srv.config.webmcp.manifest_path) not in occupied
            ):
                webmcp_cfg = srv.config.webmcp

                def _litestar_webmcp_well_known(
                    request: "LitestarRequest[Any, Any, Any]",
                ) -> "LitestarResponse[bytes]":
                    return _litestar_document_response(handler.webmcp_document(), request)

                route_handlers.append(
                    get_fn(
                        webmcp_cfg.manifest_path,
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                        sync_to_thread=False,
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_litestar_webmcp_well_known)
                )

        if self.a2a_service is not None:
            self._mount_litestar_a2a(litestar_mod, app_config)

        if self.acp_service is not None and self.acp_mount is not None:
            asgi_decorator: Any = getattr(litestar_mod, "asgi", None)
            if asgi_decorator is not None and callable(asgi_decorator):
                acp_path = normalized_path(self.acp_service.config.path)
                if acp_path not in occupied:
                    mount_callable = self.acp_mount

                    async def _litestar_acp_asgi(scope: Any, receive: Any, send: Any) -> None:
                        await mount_callable(scope, receive, send)

                    route_handlers.append(
                        cast("Any", asgi_decorator)(
                            acp_path,
                            is_mount=True,
                            copy_scope=True,
                            opt={"exclude_from_auth": True},
                        )(_litestar_acp_asgi)
                    )
                    shutdown = getattr(app_config, "on_shutdown", None)
                    if isinstance(shutdown, list):
                        shutdown.append(self.acp_service.aclose)

        if self.live_bridge is not None:
            live_asgi_decorator: Any = getattr(litestar_mod, "asgi", None)
            if live_asgi_decorator is not None and callable(live_asgi_decorator):
                live_path = normalized_path(self.live_bridge.config.path)
                if live_path not in occupied:
                    live_callable = self.live_bridge

                    async def _litestar_live_asgi(scope: Any, receive: Any, send: Any) -> None:
                        await live_callable(scope, receive, send)

                    route_handlers.append(
                        cast("Any", live_asgi_decorator)(
                            live_path,
                            is_mount=True,
                            copy_scope=True,
                            opt={"exclude_from_auth": True},
                        )(_litestar_live_asgi)
                    )

    def _mount_litestar_a2a(self, litestar: Any, app_config: Any) -> None:
        service = self.a2a_service
        if service is None:
            return
        bindings = self.config.a2a_bindings
        if bindings is not None and bindings.grpc_ingress:
            raise ValueError(
                "grpc_ingress needs the native route table, which the Litestar mount does not have; "
                "serve A2A gRPC with register_a2a_grpc on your own grpc.aio.Server"
            )
        handler = self._build_a2a_handler(service)
        card_path = normalized_path(handler.config.agent_card_path)
        if "{" in card_path or "}" in card_path:
            raise ValueError("The A2A Agent Card requires a static Litestar route")
        route_methods: dict[str, list[str]] = {}
        for method, path in handler.route_bindings():
            route_methods.setdefault(re.sub(r"\{([^{}]+)\}", r"{\1:str}", path), []).append(method)
        if any(method not in ("GET", "OPTIONS") for method in route_methods[card_path]):
            raise ValueError("The Litestar A2A Agent Card requires a separate route")
        occupied = route_paths(app_config.route_handlers)
        for plugin in _litestar_plugins(app_config, "LitestarA2A"):
            config = plugin.config
            occupied.update((normalized_path(config.path), normalized_path(config.agent_card_path)))
            if (
                config.enable_http_json
                and handler.bindings is not None
                and handler.bindings.http_json_path
                and normalized_path(handler.bindings.http_json_path) == normalized_path(config.path)
            ):
                raise ValueError(f"Multiple A2A HTTP+JSON bindings claim {config.path}")
        collisions = occupied.intersection(route_methods)
        if collisions:
            raise ValueError(f"A2A route collision: {', '.join(sorted(collisions))}")
        self.a2a_http_handler = handler
        service.require_python_streams()
        response_module = ensure_module("litestar.response", package="litestar")
        background = ensure_module("litestar.background_tasks", package="litestar")

        async def endpoint(request: "LitestarRequest[Any, Any, Any]") -> "LitestarResponse[bytes] | Any":
            path = request.scope["path"]
            pairs = list(request.headers.items())
            if request.scope.get("scheme") == "https" and not any(
                name.lower() == "x-forwarded-proto" for name, _ in pairs
            ):
                pairs.append(("x-forwarded-proto", "https"))
            headers = LoweredHeaders.from_pairs(pairs)
            context = None
            if request.method != "OPTIONS" and normalized_path(path) != card_path:
                context = await handler.request_context(request.scope, headers, self.config.identity_source)
            status, response_headers, payload = await handler.dispatch(
                request.method, path, headers, await request.body(), context, query=request.url.query
            )
            if isinstance(payload, bytes):
                return litestar.Response(content=payload, status_code=status, headers=response_headers)
            body = cast("AsyncGenerator[bytes]", payload)

            async def close() -> None:
                with CancelScope(shield=True):
                    await body.aclose()

            async def stream() -> AsyncIterator[bytes]:
                try:
                    async for chunk in body:
                        yield chunk
                finally:
                    await close()

            return response_module.Stream(
                stream(),
                status_code=status,
                headers=response_headers,
                media_type="text/event-stream",
                background=background.BackgroundTask(close),
            )

        for path, methods in route_methods.items():
            app_config.route_handlers.append(
                litestar.route(
                    path,
                    http_method=methods,
                    status_code=200,
                    include_in_schema=False,
                    opt={"exclude_from_auth": True, **handler.config.agent_card_route_opt} if path == card_path else {},
                    signature_namespace={"LitestarRequest": litestar.Request, "LitestarResponse": litestar.Response},
                )(endpoint)
            )
        shutdown = getattr(app_config, "on_shutdown", None)
        if isinstance(shutdown, list):
            shutdown.append(service.aclose)


def _advertise_confirmation_endpoint(config: MCPConfig, agent_base_path: str) -> MCPConfig:
    """Return ``config`` with its WebMCP manifest naming the agent confirmation route.

    Args:
        config: MCP configuration supplied to ``AgentPluginConfig.mcp``.
        agent_base_path: Prefix of the mounted agent chat routes.

    Returns:
        ``config`` unchanged when it has no ``WebMCPConfig`` or already names an endpoint; otherwise a copy
        whose ``webmcp.confirmation_endpoint`` is ``{agent_base_path}/confirmations/{token}``.
    """
    webmcp = config.webmcp
    if not isinstance(webmcp, WebMCPConfig) or webmcp.confirmation_endpoint is not None:
        return config
    endpoint = f"{agent_base_path.rstrip('/')}/confirmations/{{token}}"
    return msgspec.structs.replace(config, webmcp=msgspec.structs.replace(webmcp, confirmation_endpoint=endpoint))


def _litestar_plugins(app_config: Any, name: str) -> list[Any]:
    return [
        plugin
        for plugin in getattr(app_config, "plugins", None) or ()
        if any(cls.__name__ == name and cls.__module__.startswith("litestar_mcp.") for cls in type(plugin).__mro__)
    ]
