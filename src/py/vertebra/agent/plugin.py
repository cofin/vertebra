"""Unified AgentPlugin mounting agent harness on native vertebra App and Litestar.

This module provides AgentPlugin and AgentPluginConfig for mounting MCP 2026-07-28,
A2A 1.0, AgentChatController, and .well-known discovery manifests on both native
vertebra.framework.App and Litestar applications with automatic opt-attribute handler discovery.
"""

import contextlib
from collections.abc import AsyncIterable, AsyncIterator, Awaitable
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.agent.a2a.routes import A2AHttpHandler
from vertebra.agent.a2a.service import A2AConfig, A2AService
from vertebra.agent.controller import AgentChatController
from vertebra.agent.core.context import AgentContext
from vertebra.agent.mcp.controllers import PromptController, SkillController
from vertebra.agent.mcp.models import MCPConfig
from vertebra.agent.mcp.registry import ToolRegistry
from vertebra.agent.mcp.routes import MCPBindingsConfig, MCPHttpHandler
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.runtime import AgentRuntime
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.framework._app import App
from vertebra.utils.module_loader import ensure_module, import_optional
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from litestar import Request as LitestarRequest
    from litestar import Response as LitestarResponse

    from vertebra.agent.a2a.sdk import A2ABindingsConfig
    from vertebra.agent.core.identity import IdentitySource

__all__ = [
    "AgentPlugin",
    "AgentPluginConfig",
]


class AgentPluginConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Configuration options for mounting the agentic harness."""

    mcp: MCPConfig | None = msgspec.field(default_factory=MCPConfig)
    """Model Context Protocol server configuration, or `None` to disable MCP endpoints."""
    mcp_bindings: MCPBindingsConfig | None = None
    """Optional public MCP Server Card and transport authorization."""
    a2a: A2AConfig | None = None
    """Agent-to-Agent 1.0 protocol configuration, or `None` to disable A2A endpoints."""
    a2a_bindings: "A2ABindingsConfig | None" = None
    """Configure native A2A 1.0 bindings. Unspecified options enable the default JSON-RPC binding."""
    a2a_legacy_only: bool = False
    """Mount the older slash-method protocol without the optional A2A SDK."""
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


class AgentPlugin:
    """Agentic harness plugin mounting protocols on native App and Litestar."""

    def __init__(self, config: AgentPluginConfig | None = None) -> None:
        self.config = config or AgentPluginConfig()
        self.observability = self.config.observability or AgentTelemetryRecorder()
        recorder = getattr(self.observability, "recorder", self.observability)
        self.runtime = self.config.runtime or AgentRuntime(telemetry=recorder)
        self.mcp_registry = ToolRegistry(confirmation_gate=self.runtime.confirmation_gate)
        self.skill_catalog = SkillCatalog.coerce(self.config.skills, telemetry=recorder)
        self.mcp_service = (
            MCPCore(
                registry=self.mcp_registry,
                config=self.config.mcp,
                telemetry=recorder,
                confirmation_gate=self.runtime.confirmation_gate,
                skill_catalog=self.skill_catalog,
            )
            if self.config.mcp is not None
            else None
        )
        self.mcp_http_handler = (
            MCPHttpHandler(self.mcp_service, bindings=self.config.mcp_bindings)
            if self.mcp_service is not None
            else None
        )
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
        self.chat_controller = AgentChatController(
            runtime=self.runtime,
            session_store=self.config.session_store,
            base_path=self.config.agent_base_path,
            queue_service=self.config.queue_service,
        )

    def mount_native(self, app: App) -> None:
        """Mount agent routes and discovery endpoints on native vertebra App."""
        self.mcp_registry.discover_app_routes(app)
        prefix = self.config.agent_base_path.rstrip("/")

        if self.mcp_http_handler is not None:
            self.mcp_http_handler.mount(app, identity_source=self.config.identity_source)

        if self.a2a_service is not None:
            bindings = self.config.a2a_bindings
            if self.config.a2a_legacy_only:
                if bindings is not None:
                    raise ValueError("Legacy-only A2A cannot also configure official A2A bindings")
            elif bindings is None:
                sdk = ensure_module(
                    "vertebra.agent.a2a.sdk",
                    package="a2a-sdk",
                    extra="a2a",
                )
                bindings = sdk.A2ABindingsConfig()
            self.a2a_http_handler = A2AHttpHandler(
                self.a2a_service,
                registry=self.mcp_registry,
                bindings=bindings,
            )
            self.a2a_http_handler.mount(app, identity_source=self.config.identity_source)

        ctrl = self.chat_controller

        async def _chat_endpoint(request: Any) -> tuple[int, dict[str, str], bytes | AsyncIterable[bytes]]:
            headers = self._header_dict(request.headers)
            context = AgentContext.current() or AgentContext.from_scope(
                request.asgi_scope().copy(), identity_source=self.config.identity_source
            )
            return await ctrl.handle_request(request.method, request.path, headers, request.body or b"", context)

        for method, path in (
            ("POST", "/chat"),
            ("POST", "/turns"),
            ("POST", "/turns/async"),
            ("GET", "/turns/{turn_id}/stream"),
            ("POST", "/confirmations/{token}"),
            ("GET", "/sessions/{session_id}"),
            ("DELETE", "/sessions/{session_id}"),
        ):
            app._route(method, f"{prefix}{path}")(_chat_endpoint)

    def on_app_init(self, app_config: Any) -> Any:
        """Litestar InitPluginProtocol callback auto-discovering handlers and mounting routes."""
        if isinstance(app_config, App):
            self.mount_native(app_config)
            return app_config

        if hasattr(app_config, "state"):
            app_config.state["mcp_registry"] = self.mcp_registry
            app_config.state["mcp_service"] = self.mcp_service
            app_config.state["skill_catalog"] = self.skill_catalog
            app_config.state["a2a_service"] = self.a2a_service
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
            self._discover_handlers(handlers)
            if self.mcp_service is not None:
                self.mcp_service.validate()
            self._mount_litestar_routes(handlers, app_config=app_config)

        return app_config

    @staticmethod
    def _header_dict(headers: Any) -> dict[str, str]:
        """Normalize native header views and ordinary header mappings."""
        if headers is None:
            return {}
        return dict(headers.as_dict()) if hasattr(headers, "as_dict") else dict(headers)

    def _discover_handlers(self, handlers: list[Any]) -> None:
        """Walk route handler hierarchy and register annotated tools, resources, and prompts."""
        for item in handlers:
            self._inspect_item(item)

    def _inspect_item(self, item: Any) -> None:
        """Inspect an individual handler, controller, or router."""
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

    @staticmethod
    def _has_route_path(handlers: list[Any], target_path: str) -> bool:
        for h in handlers:
            paths = getattr(h, "paths", None)
            if paths and target_path in paths:
                return True
            if getattr(h, "path", None) == target_path:
                return True
        return False

    def _mount_litestar_routes(self, route_handlers: list[Any], *, app_config: Any = None) -> None:
        """Mount Litestar route handlers for MCP, A2A, and chat controller."""
        litestar_mod = import_optional("litestar")
        if litestar_mod is None:
            return
        get_fn = getattr(litestar_mod, "get", None)
        post_fn = getattr(litestar_mod, "post", None)
        if get_fn is None or post_fn is None:
            return

        plugins = list(getattr(app_config, "plugins", None) or ())
        litestar_mcp_plugins = [p for p in plugins if type(p).__name__ == "LitestarMCP"]
        has_litestar_mcp = bool(litestar_mcp_plugins)

        srv = self.mcp_service
        handler = self.mcp_http_handler
        if srv is not None and handler is not None:
            has_mcp_transport = has_litestar_mcp or self._has_route_path(route_handlers, srv.config.path)
            if handler.bindings.authorization is not None and has_mcp_transport:
                raise ValueError("AgentPlugin MCP authorization requires control of the configured MCP route")

            async def _litestar_mcp_metadata(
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
                if self._has_route_path(route_handlers, path):
                    raise ValueError("MCP metadata requires a distinct Litestar route")
                route_handlers.append(
                    litestar_mod.route(
                        path,
                        http_method=["GET", "HEAD", "OPTIONS"],
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                        signature_namespace={
                            "LitestarRequest": litestar_mod.Request,
                            "LitestarResponse": litestar_mod.Response,
                        },
                    )(_litestar_mcp_metadata)
                )
            well_known_already_mounted = self._has_route_path(route_handlers, srv.config.well_known_path) or any(
                self._has_route_path(list(getattr(p, "_dynamic_handlers", None) or ()), srv.config.well_known_path)
                for p in litestar_mcp_plugins
            )
            if srv.config.expose_well_known and not well_known_already_mounted:

                async def _litestar_mcp_well_known() -> dict[str, Any]:
                    return handler.well_known()

                route_handlers.append(
                    get_fn(
                        srv.config.well_known_path,
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                    )(_litestar_mcp_well_known)
                )

            if not has_mcp_transport:

                async def _litestar_mcp_endpoint(
                    request: "LitestarRequest[Any, Any, Any]",
                ) -> "LitestarResponse[bytes] | Any":
                    headers = dict(request.headers)
                    context = None
                    if request.method != "OPTIONS" and srv._is_origin_allowed(
                        headers.get("origin"), headers.get("host")
                    ):
                        context = await handler.request_context(
                            request.scope, headers, srv.config.identity_source or self.config.identity_source
                        )
                        if (
                            handler.bindings.authorization is not None
                            and len(request.headers.getall("authorization", [])) > 1
                        ):
                            headers.pop("authorization", None)
                    mcp_resp = await handler.dispatch(
                        request.method,
                        request.scope.get("path", srv.config.path),
                        headers,
                        await request.body(),
                        context,
                    )
                    if mcp_resp.stream is not None:
                        response_mod = getattr(litestar_mod, "response", None) or import_optional("litestar.response")
                        stream_cls = getattr(response_mod, "Stream", None) if response_mod is not None else None
                        if stream_cls is not None:
                            stream = mcp_resp.stream

                            async def _litestar_stream() -> AsyncIterator[bytes]:
                                try:
                                    async for chunk in stream:
                                        yield chunk
                                finally:
                                    aclose = getattr(stream, "aclose", None)
                                    if callable(aclose):
                                        with contextlib.suppress(BaseException):
                                            await cast("Awaitable[Any]", aclose())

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
                and not self._has_route_path(route_handlers, srv.config.webmcp.manifest_path)
            ):
                webmcp_cfg = srv.config.webmcp

                async def _litestar_webmcp_well_known() -> dict[str, Any]:
                    return handler.webmcp()

                route_handlers.append(
                    get_fn(
                        webmcp_cfg.manifest_path,
                        include_in_schema=False,
                        opt={"exclude_from_auth": True},
                    )(_litestar_webmcp_well_known)
                )

        a2a_srv = self.a2a_service
        if a2a_srv is not None:

            async def _litestar_a2a_agent_card(headers: dict[str, str] | None = None) -> dict[str, Any]:
                card = a2a_srv.resolve_agent_card(headers=headers, registry=self.mcp_registry)
                if card is None:
                    return {}
                return cast(dict[str, Any], decode_json(card.to_json_bytes()))

            async def _litestar_a2a_endpoint(body: bytes) -> dict[str, Any]:
                resp = await a2a_srv.handle_payload(body)
                return cast(dict[str, Any], decode_json(resp) if resp else {})

            route_handlers.append(
                get_fn("/.well-known/agent-card.json", include_in_schema=False)(_litestar_a2a_agent_card)
            )
            route_handlers.append(post_fn("/a2a", include_in_schema=False)(_litestar_a2a_endpoint))
