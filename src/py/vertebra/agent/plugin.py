"""Unified AgentPlugin mounting agent harness on native Vertebra and host frameworks.

This module provides AgentPlugin and AgentPluginConfig for mounting MCP 2026-07-28,
A2A 1.0, AgentChatController, and .well-known discovery manifests on native
vertebra.framework.Vertebra and registered host-framework adapters with automatic
opt-attribute handler discovery.
"""

import asyncio
import contextlib
import importlib.metadata
import logging
import os
import threading
from collections.abc import AsyncIterable, Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra._vertebra import Request
from vertebra.agent.a2a.config import A2AConfig
from vertebra.agent.a2a.routes import A2AHttpHandler
from vertebra.agent.a2a.service import A2AService
from vertebra.agent.bots.router import BotRouter
from vertebra.agent.bots.types import BotAdapter
from vertebra.agent.confirmation import AsyncConfirmationGate, ConfirmationTicketStore
from vertebra.agent.controller import AgentChatController
from vertebra.agent.core.awaitables import aclose_quietly
from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.schema import Tool
from vertebra.agent.hooks import RuntimeHook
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
from vertebra.agent.workflow import Workflow, WorkflowEngine
from vertebra.framework.app import Vertebra
from vertebra.framework.config import AppConfig
from vertebra.framework.di import Provider
from vertebra.framework.plugins import InitPlugin, ReceiveRoutePlugin
from vertebra.framework.routing.router import Route
from vertebra.typing import MissingDependencyError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.agent.a2a.sdk import A2ABindingsConfig
    from vertebra.agent.acp.models import ACPConfig
    from vertebra.agent.acp.routes import ACPMount
    from vertebra.agent.acp.service import ACPService
    from vertebra.agent.core.identity import IdentitySource
    from vertebra.agent.core.sse_hub import StreamBody
    from vertebra.agent.live.gemini import GeminiLiveBridge, GeminiLiveConfig

__all__ = [
    "AgentPlugin",
    "AgentPluginConfig",
    "register_host_adapter",
]

type HostAdapter = Callable[["AgentPlugin", Any], Any]

_HOST_ADAPTER_GROUP = "vertebra.agent.host_adapters"
_HOST_ADAPTERS_LOCK = threading.Lock()
_HOST_ADAPTERS: dict[str, HostAdapter] = {}
_HOST_ADAPTER_EPS_LOCK = threading.Lock()
_HOST_ADAPTER_LOADED_GROUPS: set[str] = set()

logger = logging.getLogger(__name__)


def register_host_adapter(module_prefix: str, adapter: Callable[["AgentPlugin", Any], Any]) -> None:
    """Register or replace an ``AgentPlugin`` host adapter keyed by ``app_config`` module prefix."""
    with _HOST_ADAPTERS_LOCK:
        _HOST_ADAPTERS[module_prefix] = adapter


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
    hooks: tuple[RuntimeHook, ...] = ()
    """Lifecycle hooks attached to `AgentRuntime`."""
    workflows: Sequence[Workflow] = ()
    """Graph `Workflow` definitions registered on the plugin's `WorkflowEngine`."""
    workflow_store: Any = None
    """Optional `WorkflowCheckpointStore` wired into the auto-created `WorkflowEngine`."""
    workflow_engine: Any = None
    """Optional pre-built `WorkflowEngine` handling `/workflows/{run_id}/resume` requests."""
    confirmation_store: ConfirmationTicketStore | None = None
    """Optional `ConfirmationTicketStore` wired into the default `AsyncConfirmationGate`."""
    bots: Sequence[BotAdapter] = ()
    """Native Slack, Discord, and Google Chat bot adapters mounted as webhook routes."""
    bot_router: BotRouter | None = None
    """Optional pre-built `BotRouter` shared across configured chat bot adapters."""


class AgentPlugin(InitPlugin, ReceiveRoutePlugin):
    """Agentic harness plugin mounting protocols on native Vertebra and Litestar."""

    _CHAT_ENDPOINT_SPECS: tuple[tuple[str, str], ...] = (
        ("POST", "/chat"),
        ("POST", "/turns"),
        ("POST", "/turns/async"),
        ("GET", "/turns/{turn_id}/stream"),
        ("POST", "/confirmations/{token}"),
        ("POST", "/workflows/{run_id}/resume"),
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
        self.confirmation_store: ConfirmationTicketStore | None = self.config.confirmation_store
        if self.config.runtime is None:
            confirmation_gate = (
                AsyncConfirmationGate(store=self.confirmation_store) if self.confirmation_store is not None else None
            )
            self.runtime = AgentRuntime(
                telemetry=recorder,
                confirmation_gate=confirmation_gate,
                hooks=self.config.hooks,
            )
        else:
            self.runtime = self.config.runtime
            if self.config.hooks:
                merged_hooks = list(self.runtime.hooks)
                for hook in self.config.hooks:
                    if hook not in merged_hooks:
                        merged_hooks.append(hook)
                self.runtime.hooks = tuple(merged_hooks)
        self.workflow_store: Any = self.config.workflow_store
        self.workflow_engine: Any = self.config.workflow_engine
        if self.workflow_engine is None:
            if self.workflow_store is not None or self.config.workflows:
                self.workflow_engine = WorkflowEngine(
                    store=self.workflow_store,
                    workflows=self.config.workflows,
                    telemetry=recorder,
                )
        else:
            for workflow in self.config.workflows:
                self.workflow_engine.register_workflow(workflow)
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
        self._runtime_shutdown_apps: list[Vertebra] = []
        self.chat_controller = AgentChatController(
            runtime=self.runtime,
            session_store=self.config.session_store,
            base_path=self.config.agent_base_path,
            queue_service=self.config.queue_service,
            allow_client_dynamic_context=self.config.allow_client_dynamic_context,
            workflow_engine=self.workflow_engine,
        )
        self.bots: tuple[BotAdapter, ...] = tuple(self.config.bots)
        _validate_bot_webhook_paths(self.bots)
        if self.bots:
            self.bot_router: BotRouter | None = self.config.bot_router or BotRouter(
                self.runtime,
                session_store=self.chat_controller.session_store,
                workflow_engine=self.workflow_engine,
            )
        else:
            self.bot_router = self.config.bot_router
        self._bot_loop_tasks: list[asyncio.Task[None]] = []
        self._bot_loop_stop_event: asyncio.Event | None = None

    async def start_bot_loops(self) -> None:
        """Start enabled chat bot dev loops when ``VERTEBRA_BOT_LOOPS`` is active."""
        if not self.bots or self.bot_router is None:
            return
        raw_env = os.environ.get("VERTEBRA_BOT_LOOPS", "").strip()
        if not raw_env or raw_env.lower() in {"0", "false", "no", "off"}:
            return

        normalized = raw_env.lower()
        run_all = normalized in {"1", "true", "yes", "on", "all"}
        requested_platforms = (
            set() if run_all else {item.strip().lower() for item in raw_env.split(",") if item.strip()}
        )

        runnable: list[BotAdapter] = []
        for adapter in self.bots:
            if not bool(getattr(adapter, "dev_loop_supported", False)):
                continue
            if run_all or adapter.platform in requested_platforms:
                runnable.append(adapter)
        if not runnable:
            return

        if self._bot_loop_tasks:
            self._bot_loop_tasks = [task for task in self._bot_loop_tasks if not task.done()]
        if self._bot_loop_tasks:
            return

        stop_event = asyncio.Event()
        self._bot_loop_stop_event = stop_event
        router = self.bot_router
        for adapter in runnable:
            task = asyncio.create_task(_run_bot_loop_task(adapter, router, stop_event))
            self._bot_loop_tasks.append(task)

    async def aclose(self) -> None:
        """Close configured chat bot adapters, shared stores, live bridge, and bot router."""
        if self._bot_loop_stop_event is not None:
            self._bot_loop_stop_event.set()
        tasks = list(self._bot_loop_tasks)
        self._bot_loop_tasks.clear()
        if tasks:
            for task in tasks:
                task.cancel()

            async def _drain_tasks() -> None:
                for task in tasks:
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

            await shield_cleanup(_drain_tasks())
        self._bot_loop_stop_event = None
        for adapter in self.bots:
            await aclose_quietly(adapter)
        await aclose_quietly(self.bot_router)
        await aclose_quietly(self.live_bridge)
        await aclose_quietly(self.confirmation_store)
        await aclose_quietly(self.workflow_store)

    def mount_native(self, app: Vertebra) -> None:
        """Mount agent routes and discovery endpoints on native Vertebra app."""
        AgentServices.register(
            app,
            mcp=self.mcp_service,
            a2a=self.a2a_service,
            acp=self.acp_service,
            runtime=self.runtime,
            bots=self.bots,
            bot_router=self.bot_router,
        )
        self.mcp_registry.discover_app_routes(app)
        self._mount_native_protocols(app)
        self.chat_controller.mark_native_mount()
        for route in self._native_chat_routes():
            app.add_route(route)
        for route in self._native_bot_routes():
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
                bots=self.bots,
                bot_router=self.bot_router,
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
            app_config.state["agent_hooks"] = self.runtime.hooks
            app_config.state["workflow_store"] = self.workflow_store
            app_config.state["workflow_engine"] = self.workflow_engine
            app_config.state["confirmation_store"] = self.confirmation_store
            app_config.state["agent_bots"] = self.bots
            app_config.state["agent_bot_router"] = self.bot_router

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
            app_config.route_handlers.extend(self._native_bot_routes())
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
            if self.chat_controller.aclose not in app_config.on_shutdown:
                app_config.on_shutdown.append(self.chat_controller.aclose)
            if self.runtime.aclose not in app_config.on_shutdown:
                app_config.on_shutdown.append(self.runtime.aclose)
            if self.aclose not in app_config.on_shutdown:
                app_config.on_shutdown.append(self.aclose)
            if self.bots and self.start_bot_loops not in app_config.on_startup:
                app_config.on_startup.append(self.start_bot_loops)

            return app_config

        mod_name = getattr(type(app_config), "__module__", "") or ""
        adapter = _resolve_host_adapter(mod_name)
        if adapter is not None:
            return adapter(self, app_config)

        if hasattr(app_config, "state"):
            AgentServices.register(
                app_config,
                mcp=self.mcp_service,
                a2a=self.a2a_service,
                acp=self.acp_service,
                runtime=self.runtime,
                bots=self.bots,
                bot_router=self.bot_router,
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
            app_config.state["agent_hooks"] = self.runtime.hooks
            app_config.state["workflow_store"] = self.workflow_store
            app_config.state["workflow_engine"] = self.workflow_engine
            app_config.state["confirmation_store"] = self.confirmation_store
            app_config.state["agent_bots"] = self.bots
            app_config.state["agent_bot_router"] = self.bot_router

        if hasattr(app_config, "dependencies") and isinstance(app_config.dependencies, dict):
            app_config.dependencies["mcp_registry"] = lambda: self.mcp_registry
            app_config.dependencies["agent_runtime"] = lambda: self.runtime

        handlers = getattr(app_config, "route_handlers", None)
        if handlers is not None:
            self._discover_handlers(handlers)
            if self.mcp_service is not None:
                self.mcp_service.validate()

        startup = getattr(app_config, "on_startup", None)
        shutdown = getattr(app_config, "on_shutdown", None)
        if self.mcp_service is not None:
            if self.mcp_server is not None and self.mcp_server.has_lifespan:
                if isinstance(startup, list) and self.mcp_server.startup not in startup:
                    startup.append(self.mcp_server.startup)
                if isinstance(shutdown, list) and self.mcp_server.shutdown not in shutdown:
                    shutdown.append(self.mcp_server.shutdown)
            elif isinstance(shutdown, list) and self.mcp_service.aclose not in shutdown:
                shutdown.append(self.mcp_service.aclose)
        if self.bots and isinstance(startup, list) and self.start_bot_loops not in startup:
            startup.append(self.start_bot_loops)
        if isinstance(shutdown, list):
            if self.chat_controller.aclose not in shutdown:
                shutdown.append(self.chat_controller.aclose)
            if self.runtime.aclose not in shutdown:
                shutdown.append(self.runtime.aclose)
            if self.aclose not in shutdown:
                shutdown.append(self.aclose)

        return app_config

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

    def _native_bot_routes(self) -> tuple[Route, ...]:
        """Build native POST webhook Route objects for configured chat bot adapters."""
        if not self.bots or self.bot_router is None:
            return ()
        router = self.bot_router
        return tuple(
            Route(
                method="POST",
                path=adapter.webhook_path,
                handler=_make_bot_webhook_handler(adapter, router),
            )
            for adapter in self.bots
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

        if not any(mounted is app for mounted in self._runtime_shutdown_apps):
            self._runtime_shutdown_apps.append(app)
            if self.bots and self.start_bot_loops not in app._startup_hooks:
                app.on_startup(self.start_bot_loops)
            if self.chat_controller.aclose not in app._shutdown_hooks:
                app.on_shutdown(self.chat_controller.aclose)
            if self.runtime.aclose not in app._shutdown_hooks:
                app.on_shutdown(self.runtime.aclose)
            if self.aclose not in app._shutdown_hooks:
                app.on_shutdown(self.aclose)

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
            sdk = ensure_module("vertebra.agent.a2a.sdk", package="a2a-sdk", install_package="a2a-sdk[signing]>=1.4.1")
            bindings = sdk.A2ABindingsConfig()
        return A2AHttpHandler(service, registry=self.mcp_registry, bindings=bindings)


def _validate_bot_webhook_paths(bots: Sequence[BotAdapter]) -> None:
    """Reject chat bot adapters sharing the same normalized webhook path."""
    seen: set[str] = set()
    for adapter in bots:
        raw_path = adapter.webhook_path.strip()
        normalized = raw_path if raw_path == "/" else raw_path.rstrip("/")
        if not normalized.startswith("/"):
            normalized = f"/{normalized}"
        if normalized in seen:
            msg = f"Duplicate bot webhook_path {adapter.webhook_path!r} across configured adapters"
            raise ValueError(msg)
        seen.add(normalized)


def _make_bot_webhook_handler(
    adapter: BotAdapter,
    router: BotRouter,
) -> Callable[[Request], Awaitable[tuple[int, dict[str, str], bytes]]]:
    """Bind a single ``BotAdapter`` and ``BotRouter`` into an async native route handler."""

    async def _bot_endpoint(request: Request) -> tuple[int, dict[str, str], bytes]:
        resp = await adapter.handle_webhook(request.headers_dict(), request.body or b"", router)
        return (resp.status_code, resp.headers, resp.body)

    return _bot_endpoint


async def _run_bot_loop_task(
    adapter: BotAdapter,
    router: BotRouter,
    stop_event: asyncio.Event,
) -> None:
    try:
        await adapter.run_dev_loop(router, stop_event=stop_event)
    except MissingDependencyError as exc:
        logger.warning(
            "Skipping bot dev loop for %s (%s): %s %s",
            adapter.platform,
            adapter.webhook_path,
            exc,
            exc.hint,
        )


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


def _ensure_host_adapters_loaded() -> None:
    """Lazily load entry-point host adapters once per process."""
    if _HOST_ADAPTER_GROUP in _HOST_ADAPTER_LOADED_GROUPS:
        return
    with _HOST_ADAPTER_EPS_LOCK:
        if _HOST_ADAPTER_GROUP in _HOST_ADAPTER_LOADED_GROUPS:
            return
        try:
            eps = importlib.metadata.entry_points(group=_HOST_ADAPTER_GROUP)
        except ImportError:
            _HOST_ADAPTER_LOADED_GROUPS.add(_HOST_ADAPTER_GROUP)
            return
        loaded: list[tuple[str, HostAdapter]] = []
        for ep in eps:
            try:
                candidate = ep.load()
            except ImportError:
                continue
            if callable(candidate):
                loaded.append((ep.name, cast("HostAdapter", candidate)))
        with _HOST_ADAPTERS_LOCK:
            for prefix, adapter in loaded:
                _HOST_ADAPTERS.setdefault(prefix, adapter)
        _HOST_ADAPTER_LOADED_GROUPS.add(_HOST_ADAPTER_GROUP)


def _match_host_adapter(mod_name: str) -> HostAdapter | None:
    with _HOST_ADAPTERS_LOCK:
        items = sorted(_HOST_ADAPTERS.items(), key=lambda entry: len(entry[0]), reverse=True)
    for prefix, adapter in items:
        if mod_name == prefix or mod_name.startswith(f"{prefix}."):
            return adapter
    return None


def _resolve_host_adapter(mod_name: str) -> HostAdapter | None:
    adapter = _match_host_adapter(mod_name)
    if adapter is not None:
        return adapter
    _ensure_host_adapters_loaded()
    return _match_host_adapter(mod_name)
