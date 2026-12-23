"""Full Model Context Protocol (MCP) JSON-RPC and Streamable HTTP core engine.

This module provides MCPCore implementing transport-agnostic MCP 2026-07-28
and session Streamable HTTP handling, version negotiation, session lifecycle,
server/discover, tools/*, resources/*, prompts/*, skills/*, tasks/*, logging,
and completions with OpenTelemetry observability.
"""

import asyncio
import itertools
import threading
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

import msgspec

from vertebra.agent.confirmation import AsyncConfirmationGate
from vertebra.agent.core.context import (
    AgentContext,
    LoweredHeaders,
    bind_agent_context,
    current_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.guards import (
    BudgetExceededError,
    PermissionDeniedError,
    RateLimitExceededError,
)
from vertebra.agent.core.guards import authorize as authorize_guards
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    PARSE_ERROR,
    CallableShape,
    JSONRPCError,
    JSONRPCException,
    JSONRPCRouter,
    callable_shape,
)
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolExposure, ToolSpec
from vertebra.agent.core.sse import SseEventIdSequence, SseStreamBroker
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.core.sse_hub import HubStreamBroker, StreamBody, hub_stream_broker, hub_transport_ready
from vertebra.agent.core.stream_host import StreamHostMixin
from vertebra.agent.core.validation import match_allowed_host, origin_allowed
from vertebra.agent.mcp._core.base import (
    CACHEABLE_METHODS,
    CONFIRMATION_CONTEXT_KEY,
    CONFIRMATION_REQUIRED,
    CONFIRMATION_TOKEN_META_KEY,
    EXTENSION_OWNABLE_METHODS,
    MCP_LOG_LEVEL_INDEX,
    PERMISSION_DENIED,
    RATE_LIMITED,
    SUBSCRIPTION_ID_META,
    TASKS_EXTENSION,
    logger,
)
from vertebra.agent.mcp._core.http import HttpHandlers
from vertebra.agent.mcp._core.lifecycle import LifecycleHandlers, compile_middleware_chain
from vertebra.agent.mcp._core.resources import ResourceHandlers
from vertebra.agent.mcp._core.skills import SkillHandlers
from vertebra.agent.mcp._core.streams import PendingServerRequest, StreamHandlers
from vertebra.agent.mcp._core.subscriptions import EventPushRegistration, ListenRegistration, SubscriptionHandlers
from vertebra.agent.mcp._core.tasks import TaskHandlers
from vertebra.agent.mcp._core.tools import ToolHandlers
from vertebra.agent.mcp.catalog_pages import CatalogPageCache
from vertebra.agent.mcp.controllers import coerce_prompt_messages
from vertebra.agent.mcp.events import MCP_EVENTS_EXTENSION
from vertebra.agent.mcp.extensions import ExtensionBinding, MCPExtensionRegistry
from vertebra.agent.mcp.models import (
    A2UI_MCP_EXTENSION,
    CAPABILITY_REQUIRED,
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UI_MIME_TYPE,
    MCPConfig,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPLogLevel,
    PromptEntry,
    PromptMessage,
    coerce_mcp_icons,
)
from vertebra.agent.mcp.mrtr import MCPInputRequired, MCPStepContinuation
from vertebra.agent.mcp.protocol import SERVER_INFO_META, MCPParameterHeaders
from vertebra.agent.mcp.registry import RegistryChangeKind, ToolRegistry
from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSessionStore
from vertebra.agent.mcp.skills import MCPSkillsConfig, SkillCatalog
from vertebra.agent.mcp.skills_binding import SkillsBinding
from vertebra.agent.mcp.tasks import CacheMCPTaskStore, MCPTaskStore, TaskRecord
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.cache import AsyncCacheStore
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.mcp.context import MCPContext
    from vertebra.agent.mcp.events import EventsBinding
    from vertebra.agent.mcp.middleware import MCPMiddleware
    from vertebra.agent.mcp.mrtr import MRTRManager
    from vertebra.framework.di import DependencyBinding, DIContext, DIRegistry
    from vertebra.utils.concurrency import CancelScope

__all__ = [
    "CACHEABLE_METHODS",
    "CONFIRMATION_CONTEXT_KEY",
    "CONFIRMATION_REQUIRED",
    "CONFIRMATION_TOKEN_META_KEY",
    "PERMISSION_DENIED",
    "RATE_LIMITED",
    "MCPCore",
]


class MCPCore(
    HttpHandlers,
    StreamHandlers,
    SubscriptionHandlers,
    LifecycleHandlers,
    ToolHandlers,
    ResourceHandlers,
    SkillHandlers,
    TaskHandlers,
    StreamHostMixin,
):
    """Transport-agnostic MCP HTTP and JSON-RPC protocol engine.

    Calling ``mark_native_mount()`` allows streams served through a native Vertebra route to
    use the ingress hub; calling ``require_python_streams()`` pins ASGI, WSGI, framework, and
    stdio hosts to a Python broker.
    """

    _sync_cache_key_prefix: ClassVar[str] = "vtb:mcp:"

    def __init__(
        self,
        config: MCPConfig | None = None,
        registry: ToolRegistry | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        task_store: MCPTaskStore | None = None,
        skill_catalog: SkillCatalog | MCPSkillsConfig | None = None,
        confirmation_gate: AsyncConfirmationGate | None = None,
        session_store: MCPSessionStore | CacheMCPSessionStore | None = None,
        di_registry: "DIRegistry | None" = None,
        app_di_context: "DIContext | None" = None,
        middleware: "Sequence[MCPMiddleware]" = (),
    ) -> None:
        self.config = config if config is not None else MCPConfig()
        self.confirmation_gate = confirmation_gate if confirmation_gate is not None else AsyncConfirmationGate()
        self.registry = (
            registry
            if registry is not None
            else ToolRegistry(
                confirmation_gate=self.confirmation_gate,
                infer_http_method_annotations=self.config.infer_http_method_annotations,
            )
        )
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock = threading.Lock()
        self._mcp_di_registry_cache: dict[DIRegistry, tuple[int, bool, DIRegistry]] = {}
        self._tool_di_bindings_cache: dict[
            tuple[Tool, DIRegistry], tuple[int, tuple[DependencyBinding, ...], bool]
        ] = {}
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}
        self._owned_sync_cache = None
        self._owned_async_cache: AsyncCacheStore | None = None
        self._owned_continuation_cache: AsyncCacheStore | None = None
        self._owned_stream_broker: CacheSseStreamBroker | None = None
        self._owns_task_store = False
        self._owned_session_store: CacheMCPSessionStore | None = None

        self._configured_broker = stream_broker if stream_broker is not None else self.config.stream_broker
        self._resolved_broker: SseStreamBroker | None = None
        self._broker_lock = threading.Lock()
        self._native_mount = False
        self._python_streams = False

        resolved_task_store = task_store if task_store is not None else self.config.task_store
        if resolved_task_store is None:
            if self.config.cache_url is not None:
                resolved_task_store = CacheMCPTaskStore(cache_url=self.config.cache_url, key_prefix="vtb:mcp:task:")
                self._owns_task_store = True
            else:
                resolved_task_store = MCPTaskStore()
            resolved_task_store.bind_stream_broker(lambda: self.stream_broker)
        self.task_store: MCPTaskStore = resolved_task_store

        self.skill_catalog: SkillCatalog | None = SkillCatalog.coerce(skill_catalog, telemetry=self.telemetry)

        resolved_session_store = session_store if session_store is not None else self.config.session_store
        if resolved_session_store is None:
            if self.config.cache_url is not None:
                self._owned_async_cache = AsyncCacheStore(
                    self.config.cache_url,
                    default_ttl=self.config.session_ttl_seconds,
                    key_prefix="vtb:mcp:sess:",
                )
                cache_session_store = CacheMCPSessionStore(
                    store=self._owned_async_cache,
                    key_prefix="vtb:mcp:sess:",
                    default_ttl=self.config.session_ttl_seconds,
                    max_sessions=self.config.max_sessions,
                )
                self._owned_session_store = cache_session_store
                resolved_session_store = cache_session_store
            else:
                resolved_session_store = MCPSessionStore(
                    ttl_seconds=self.config.session_ttl_seconds,
                    max_sessions=self.config.max_sessions,
                )
        self.session_store: MCPSessionStore | CacheMCPSessionStore = resolved_session_store
        self.router = JSONRPCRouter()
        self._extension_router = JSONRPCRouter()
        self._bindings = MCPExtensionRegistry()
        self._apps_binding = self.registry.apps_binding(self.config.ui_mime_types)
        self._a2ui_binding: ExtensionBinding | None = self._resolve_a2ui_binding()
        self._skills_binding = (
            SkillsBinding(self.skill_catalog, authorize=self.config.skill_resource_authorizer)
            if self.skill_catalog is not None and self.config.skills_enabled
            else None
        )
        self._events_binding: EventsBinding | None = None
        self._extensions: dict[str, dict[str, Any]] = {}
        self._parameter_headers: dict[str, tuple[ToolSpec, MCPParameterHeaders]] = {}
        self._listen_registrations: dict[str, ListenRegistration] = {}
        self._listen_registrations_lock = threading.Lock()
        self._event_subscriptions: dict[str, EventPushRegistration] = {}
        self._event_stream_index: dict[str, str] = {}
        self._event_subscriptions_lock = threading.Lock()
        self._pending_event_subscriptions: dict[tuple[str | None, str | None], int] = {}
        self._session_skill_subscribers: dict[tuple[str, str], tuple[int, AgentContext]] = {}
        self._session_skill_cleanup_at = 0
        self._event_ids = SseEventIdSequence("mcp-evt")
        self._session_streams: set[str] = set()
        self._task_runs: dict[str, tuple[asyncio.Task[None], AgentContext]] = {}
        self._dispatch_runs: dict[str, asyncio.Task[Any]] = {}
        self._task_contexts: dict[str, AgentContext] = {}
        self._cancelled_task_ids: OrderedDict[str, str] = OrderedDict()
        self._ephemeral_continuation: MRTRManager | None = None
        self._server_request_counter = itertools.count(1)
        self._pending_server_requests_lock = threading.Lock()
        self._pending_server_requests: dict[tuple[str, str | int], PendingServerRequest] = {}
        self._inflight_requests_lock = threading.Lock()
        self._inflight_requests: dict[
            tuple[str | None, str | None, type[str | int], str | int],
            list[tuple[CancelScope, AgentContext]],
        ] = {}
        self._middleware: tuple[MCPMiddleware, ...] = tuple(middleware)
        self._compiled_middleware: Callable[[MCPContext, dict[str, Any]], Awaitable[Any]] | None = (
            compile_middleware_chain(self._middleware)
        )
        self._lifespan_state: Any = None
        self._pages = CatalogPageCache()
        self._binding_generation = 0
        self._prompts_map: tuple[tuple[int, int], dict[str, PromptEntry]] | None = None
        authorizer = self.config.subscription_authorizer
        self._subscription_authorizer_shape: CallableShape | None = (
            callable_shape(authorizer) if authorizer is not None else None
        )

        self._register_handlers()
        for binding in self.config.extensions:
            self.register_binding(binding)
        if self._skills_binding is not None and self.config.resources_enabled:
            self.register_binding(self._skills_binding.binding())
        self.registry.add_listener(self._on_registry_changed)
        self.task_store.add_status_listener(self._on_task_status_changed)
        if self.skill_catalog is not None:
            self.skill_catalog.add_listener(self._on_skills_changed)

    @property
    def stream_broker(self) -> SseStreamBroker:
        """Broker for every MCP stream, resolved on first use inside a worker.

        A configured broker wins. A core served only through ``MCPHttpHandler.mount``
        on a native route uses the ingress hub when its transport is ready, sharing
        its stream logs across ingress processes when ``cache_url`` is Redis or
        Valkey; any other core uses ``CacheSseStreamBroker`` when ``cache_url`` is set and
        ``SseStreamBroker`` otherwise.
        """
        broker = self._resolved_broker
        if broker is not None:
            return broker
        with self._broker_lock:
            broker = self._resolved_broker
            if broker is None:
                broker = self._resolve_broker()
                self._resolved_broker = broker
        return broker

    @stream_broker.setter
    def stream_broker(self, broker: SseStreamBroker) -> None:
        with self._broker_lock:
            self._resolved_broker = broker
            self._owned_stream_broker = None

    @property
    def middleware(self) -> "tuple[MCPMiddleware, ...]":
        """Return registered bidirectional MCP middleware in execution order."""
        return self._middleware

    @property
    def lifespan_state(self) -> Any:
        """Return the active lifespan state bound to this core, or ``None``."""
        return self._lifespan_state

    def add_middleware(self, middleware: "MCPMiddleware") -> None:
        """Append a bidirectional ``MCPMiddleware`` to the request dispatch pipeline."""
        self._middleware = (*self._middleware, middleware)
        self._compiled_middleware = compile_middleware_chain(self._middleware)
        self._pages.clear()

    def set_lifespan_state(self, state: Any) -> None:
        """Bind or clear the active server lifespan state exposed through ``MCPContext.lifespan``."""
        self._lifespan_state = state

    def bind_di(
        self,
        registry: "DIRegistry",
        app_context: "DIContext | None" = None,
    ) -> None:
        """Bind a native Vertebra ``DIRegistry`` and optional app-scoped ``DIContext`` for tool DI."""
        self._di_registry = registry
        self._app_di_context = app_context
        with self._di_lock:
            self._tool_di_bindings_cache.clear()

    def mark_native_mount(self) -> None:
        """Record that a native Vertebra route serves this core, so its streams may use the ingress hub.

        Raises:
            RuntimeError: If the broker already resolved to a Python transport for another mount.
        """
        with self._broker_lock:
            self._native_mount = True
            broker = self._resolved_broker
        if (
            broker is not None
            and self._configured_broker is None
            and not self._python_streams
            and not isinstance(broker, HubStreamBroker)
            and hub_transport_ready()
        ):
            raise RuntimeError("MCPCore streams already resolved to a Python broker; mount natively before serving")

    def require_python_streams(self) -> None:
        """Record that an ASGI, WSGI, framework, or stdio host serves this core; its streams stay in Python.

        Raises:
            RuntimeError: If the broker already resolved to the ingress hub.
        """
        with self._broker_lock:
            self._python_streams = True
            broker = self._resolved_broker
        if isinstance(broker, HubStreamBroker) and self._configured_broker is None:
            raise RuntimeError("MCPCore streams already resolved to the ingress hub; a Python host cannot serve them")

    async def aclose(self) -> None:
        """Release owned cache stores and cancel active background task runs."""
        self.cancel_pending_server_requests(reason="MCPCore closing")
        with self._inflight_requests_lock:
            inflight_entries = [entry for entries in self._inflight_requests.values() for entry in entries]
            self._inflight_requests.clear()
        for scope, target_ctx in inflight_entries:
            target_ctx.cancellation_token.cancel("MCPCore closing")
            scope.cancel()
        for stream_id, dispatch_run in list(self._dispatch_runs.items()):
            dispatch_run.cancel()
            self._dispatch_runs.pop(stream_id, None)
        for task_id, (run, task_context) in list(self._task_runs.items()):
            task_context.cancellation_token.cancel("MCPCore closing")
            run.cancel()
            self._task_runs.pop(task_id, None)
        self._task_contexts.clear()
        self._cancelled_task_ids.clear()
        self.task_store.remove_status_listener(self._on_task_status_changed)
        with self._listen_registrations_lock:
            listen_registrations = tuple(self._listen_registrations.values())
            self._listen_registrations.clear()
        for registration in listen_registrations:
            subscription_id = registration.subscription_id
            result = {
                "resultType": "complete",
                "_meta": {
                    SUBSCRIPTION_ID_META: subscription_id,
                    SERVER_INFO_META: {"name": self.config.server_name, "version": self.config.server_version},
                },
            }
            frame = self._make_sse_frame(
                {"jsonrpc": "2.0", "id": subscription_id, "result": result},
                stateless=True,
            )
            self.stream_broker.publish(registration.stream_id, frame)
            self.stream_broker.close_session(registration.stream_id)
        await self._close_all_event_subscriptions()
        self._session_skill_subscribers.clear()
        if self._owned_session_store is not None:
            await self._owned_session_store.aclose()
            self._owned_session_store = None
        if self._owns_task_store and isinstance(self.task_store, CacheMCPTaskStore):
            await self.task_store.aclose()
        if self._owned_stream_broker is not None:
            self._owned_stream_broker.close()
            self._owned_stream_broker = None
        if isinstance(self._resolved_broker, HubStreamBroker) and self._configured_broker is None:
            await self._resolved_broker.aclose()
        if self._owned_async_cache is not None:
            await self._owned_async_cache.aclose()
            self._owned_async_cache = None
        if self._owned_continuation_cache is not None:
            await self._owned_continuation_cache.aclose()
            self._owned_continuation_cache = None
        for owned_di_ctx in list(self._owned_app_di_contexts.values()):
            await owned_di_ctx.aclose()
        self._owned_app_di_contexts.clear()
        self._close_owned_sync_cache()

    def validate(self) -> None:
        """Validate tool and resource cross-references including SEP-1865 ``ui://`` links."""
        active_mimes = self.config.ui_mime_types or (UI_MIME_TYPE,)
        self.registry.validate_ui_links(allowed_mime_types=active_mimes)
        for spec in self.registry.list_specs(exposure="mcp"):
            self._tool_parameter_headers(spec)

    def register_extension(self, name: str, payload: Mapping[str, Any] | None = None) -> None:
        """Expose session-revision custom capability metadata without enabling executable methods."""
        if MCPExtensionRegistry.reserved_capability_id(name):
            raise ValueError("Register official MCP extensions with an explicit binding")
        self._extensions[name] = dict(payload) if payload is not None else {}
        self._binding_generation += 1
        self._pages.clear()

    def register_binding(self, binding: ExtensionBinding) -> None:
        """Install an explicit extension with one owner for each registered RPC."""
        if binding.identifier == UI_EXTENSION:
            raise ValueError("Configure MCP Apps through the tool registry and ui_mime_types")
        if binding.identifier == TASKS_EXTENSION and not self.config.tasks_enabled:
            raise ValueError("Enable tasks before registering the MCP Tasks binding")
        if any(not self._is_method_enabled(method) for method in binding.methods):
            raise ValueError("Enable the MCP capability family before registering its extension")
        if any(
            method == "subscriptions/listen"
            or (self.router.has_method(method) and method not in EXTENSION_OWNABLE_METHODS)
            for method in binding.methods
        ):
            raise ValueError("An MCP extension cannot replace a core protocol method")
        self._bindings = self._bindings.with_binding(binding)
        for method, handler in binding.methods.items():
            self._extension_router.register(method, handler)
        if binding.identifier == MCP_EVENTS_EXTENSION and binding.event_binding is not None:
            self._events_binding = binding.event_binding
            if "events/subscribe" in binding.methods:
                self._extension_router.register("events/subscribe", self._handle_events_subscribe)
            if "events/unsubscribe" in binding.methods:
                self._extension_router.register("events/unsubscribe", self._handle_events_unsubscribe)
            if "events/stream" in binding.methods:
                self._extension_router.register("events/stream", self._handle_events_stream_rpc)
        self._binding_generation += 1
        self._pages.clear()

    async def handle(self, request: MCPHttpRequest, *, adopt_context: bool = False) -> MCPHttpResponse:
        """Process an HTTP request under its caller context and restore the prior binding.

        Args:
            request: HTTP request to process.
            adopt_context: Use the request's ``AgentContext`` object itself instead of a copy.
                Edges that build a request-local context pass ``True``; a caller that shares
                its context leaves it ``False`` so its metadata is not mutated.

        Returns:
            The HTTP response.
        """
        raw_context = request.context
        context: AgentContext
        if raw_context is None:
            context = AgentContext()
        elif not adopt_context:
            context = AgentContext(
                identity=raw_context.identity,
                turn_id=raw_context.turn_id,
                progress_reporter=raw_context.progress_reporter,
                cancellation_token=raw_context.cancellation_token,
                trace_context=raw_context.trace_context,
                metadata=dict(raw_context.metadata),
                meta=raw_context.meta,
            )
        else:
            context = raw_context
        context.metadata["mcp_http_transport"] = True
        token = bind_agent_context(context)
        try:
            return await self._handle_http(request, context)
        finally:
            reset_agent_context(token)

    async def handle_tool_call(
        self,
        params: Any = None,
        context: Any = None,
        *,
        exposure: ToolExposure = "mcp",
        _run_inline: bool = False,
    ) -> dict[str, Any]:
        """Execute a tool invocation with parameter validation and structured outputs."""
        effective_params, cleanup = self._prepare_a2ui_tool_call(params, context, exposure=exposure)
        try:
            return await self._handle_tools_call(
                effective_params,
                context=context,
                exposure=exposure,
                _run_inline=_run_inline,
            )
        finally:
            if cleanup is not None:
                cleanup()

    async def log(self, level: MCPLogLevel, data: Any, *, logger: str | None = None) -> int:
        """Broadcast a level-gated notifications/message SSE frame to session streams.

        On the ingress hub transport every live session in the session store is a
        target, so a stream held through another worker receives the message; the
        count is the number of sessions published to. On a Python broker the
        targets are the session streams open on this worker.
        """
        if level not in MCP_LOG_LEVEL_INDEX:
            raise ValueError(f"Invalid MCP log level {level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}")
        if not self.config.logging:
            return 0
        level_rank = MCP_LOG_LEVEL_INDEX[level]
        log_params: dict[str, Any] = {"level": level, "data": data}
        if logger is not None:
            log_params["logger"] = logger
        open_ids = self._open_session_stream_ids()
        if isinstance(self.stream_broker, HubStreamBroker):
            open_ids |= set(await self.session_store.active_session_ids())
        if not open_ids:
            return 0
        levels = await self.session_store.log_levels(tuple(open_ids))
        default_rank = MCP_LOG_LEVEL_INDEX[self.config.default_log_level]
        targets = [
            sid
            for sid in sorted(open_ids)
            if (
                level_rank >= MCP_LOG_LEVEL_INDEX[levels[sid]]
                if sid in levels
                else sid.startswith("anon-") and level_rank >= default_rank
            )
        ]
        if not targets:
            return 0
        frame = self._make_sse_frame({"jsonrpc": "2.0", "method": "notifications/message", "params": log_params})
        return sum(1 for sid in targets if self.stream_broker.publish(sid, frame))

    async def notify_resource_updated(self, uri: str) -> int:
        """Push notifications/resources/updated to subscribed sessions and listen streams.

        On the ingress hub transport the count is the number of streams published to,
        not the number of clients that received the frame.
        """
        delivered = 0
        session_ids: Sequence[str] = await self.session_store.subscribed_session_ids(uri)
        binding = self._skills_binding
        if uri.startswith("skill://") and binding is not None and binding.has_authorization:
            authorized_sessions: list[str] = []
            for session_id in session_ids:
                subscriber = self._session_skill_subscribers.get((session_id, uri))
                if subscriber is not None and await binding.can_read_slug_resource(uri, subscriber[1]):
                    authorized_sessions.append(session_id)
            session_ids = authorized_sessions
        if session_ids:
            payload = {"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": uri}}
            frame = self._make_sse_frame(payload)
            delivered += self.stream_broker.broadcast(frame, list(session_ids))

        with self._listen_registrations_lock:
            listen_registrations = tuple(self._listen_registrations.values())
        for reg in listen_registrations:
            if uri in reg.resource_uris:
                if uri.startswith("skill://") and (
                    binding is None or not await binding.can_read_resource(uri, reg.context)
                ):
                    continue
                listen_payload = {
                    "jsonrpc": "2.0",
                    "method": "notifications/resources/updated",
                    "params": {
                        "uri": uri,
                        "_meta": {SUBSCRIPTION_ID_META: reg.subscription_id},
                    },
                }
                if self.stream_broker.publish(reg.stream_id, self._make_sse_frame(listen_payload, stateless=True)):
                    delivered += 1
        return delivered

    async def handle_payload(self, raw_bytes: bytes, context: AgentContext | None = None) -> bytes | None:
        """Dispatch JSON-RPC under its caller context and restore the prior binding."""
        context = context if context is not None else AgentContext()
        token = bind_agent_context(context)
        try:
            if not raw_bytes or not raw_bytes.strip():
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": PARSE_ERROR, "message": "Parse error: empty payload"},
                    }
                )
            try:
                parsed = decode_json(raw_bytes)
            except (ValueError, msgspec.DecodeError):
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": PARSE_ERROR, "message": "Parse error: invalid JSON"},
                    }
                )
            stateless = bool(context.metadata.get("mcp_stateless_mode", False))
            return await self._dispatch_decoded(parsed, context, stateless=stateless)
        finally:
            reset_agent_context(token)

    async def open_session_stream(
        self, stream_id: str, *, owner_id: str | None, last_event_id: str | None = None
    ) -> StreamBody:
        """Attach a session-mode notification stream and record it as an MCP session stream.

        Session-wide notifications (list changes and log messages) go only to streams opened
        here, so other streams on a shared broker never receive them. A ``last_event_id``
        outside the replay window yields the resync frame and ends the stream. The attach
        goes through ``attach_async``, so a hub broker in shared mode resumes the cursor from
        the shared log written by every ingress process.

        Raises:
            StreamLimitExceededError: When the owner already holds the configured stream limit
                on a Python broker. The ingress hub answers the same case with a 503.
        """
        stream = await self.stream_broker.attach_async(
            stream_id,
            owner_id=owner_id,
            replay="cursor" if last_event_id else "live",
            cursor=last_event_id or "",
            heartbeat_seconds=self.config.sse_heartbeat_seconds,
            max_streams_per_owner=self.config.max_streams_per_owner,
            rejection=self._stream_capacity_rejection(None),
            evict_on_detach=stream_id.startswith("anon-"),
        )
        self._session_streams.add(stream_id)
        return stream

    def close_session_stream(self, stream_id: str) -> None:
        """Close a session's notification streams and stop targeting it."""
        self.cancel_pending_server_requests(stream_id, reason="Session closed")
        self._session_streams.discard(stream_id)
        self.stream_broker.close_session(stream_id)

    def submit_client_response(
        self,
        session_id: str | None,
        payload: Mapping[str, Any],
        *,
        context: AgentContext | None = None,
    ) -> bool:
        """Deliver a client JSON-RPC response to a pending server-initiated request.

        Returns:
            ``True`` when the response matched an active pending request for ``session_id``
            and the caller's owner key; ``False`` otherwise.
        """
        if not session_id or not self.is_jsonrpc_response(payload):
            return False
        req_id = cast("str | int", payload["id"])
        caller_owner = self.caller_owner(context)
        with self._pending_server_requests_lock:
            pending = self._pending_server_requests.get((session_id, req_id))
            if pending is None or pending.owner_id != caller_owner:
                return False
            self._pending_server_requests.pop((session_id, req_id), None)
        raw_error = payload.get("error")
        if isinstance(raw_error, Mapping):
            pending.resolve(error=dict(raw_error))
        else:
            pending.resolve(result=payload.get("result"))
        return True

    @staticmethod
    def is_jsonrpc_response(payload: Any) -> bool:
        """Return ``True`` when ``payload`` is a JSON-RPC 2.0 client response envelope."""
        if not isinstance(payload, Mapping):
            return False
        if payload.get("jsonrpc") != "2.0" or "method" in payload or "id" not in payload:
            return False
        req_id = payload.get("id")
        if not isinstance(req_id, (str, int)) or isinstance(req_id, bool):
            return False
        return "result" in payload or "error" in payload

    def cancel_pending_server_requests(
        self,
        session_id: str | None = None,
        *,
        reason: str = "Session closed",
    ) -> None:
        """Fail and remove pending server-initiated requests for ``session_id`` or all sessions."""
        with self._pending_server_requests_lock:
            keys = [key for key in self._pending_server_requests if session_id is None or key[0] == session_id]
            cancelled = [self._pending_server_requests.pop(key) for key in keys]
        err = {"code": INTERNAL_ERROR, "message": reason}
        for pending in cancelled:
            pending.resolve(error=err)

    def reject_early(
        self,
        method: str,
        headers: LoweredHeaders,
        *,
        skip_host_origin: bool = False,
    ) -> MCPHttpResponse | None:
        """Return the response for a request rejected from its method and headers alone.

        It covers a disallowed host or origin, an unsupported ``MCP-Protocol-Version`` on
        ``GET`` or ``DELETE``, and ``GET`` or ``DELETE`` in stateless mode. It awaits nothing and
        binds no context, so an edge can call it before entering a task.

        Args:
            method: HTTP method.
            headers: Request headers with lower-case names.
            skip_host_origin: Skip Host and Origin checks when the transport edge already validated them.

        Returns:
            The rejection response, or ``None`` when the request needs full handling.
        """
        if not skip_host_origin:
            host = headers.get("host")
            if self.config.allowed_hosts and (
                "host" in headers.duplicates or not match_allowed_host(host, self.config.allowed_hosts)
            ):
                return MCPHttpResponse(
                    status=403,
                    headers={"Content-Type": "text/plain"},
                    body=b"Host not allowed",
                )
            if "origin" in headers.duplicates or not origin_allowed(
                headers.get("origin"), host, self.config.allowed_origins
            ):
                return MCPHttpResponse(
                    status=403,
                    headers={"Content-Type": "text/plain"},
                    body=b"Forbidden: Disallowed Origin",
                )
        verb = method.upper()
        if verb in {"GET", "DELETE"}:
            header_version = headers.get("mcp-protocol-version")
            if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
                return self._unsupported_version_response(header_version)
            if header_version == MCP_PROTOCOL_VERSION or (header_version is None and not headers.get("mcp-session-id")):
                return self._stateless_method_not_allowed()
        return None

    async def start_tool_task(
        self,
        tool: Tool,
        arguments: dict[str, Any],
        context: AgentContext | None,
        *,
        ttl_ms: int | None = None,
    ) -> TaskRecord:
        """Schedule a tool that the calling operation has already authorized."""
        owner_id = self.caller_owner(context)
        task_context = (context or AgentContext()).fork()
        session_id = task_context.metadata.get("mcp_session_id")
        task = await self.task_store.create(
            tool_name=tool.name,
            owner_id=owner_id,
            ttl_ms=ttl_ms,
            notification_session=session_id if isinstance(session_id, str) else None,
        )
        if task.task_id in self._cancelled_task_ids or task.is_terminal:
            reason = self._cancelled_task_ids.pop(task.task_id, "Task cancelled by client")
            task_context.cancellation_token.cancel(reason)
            cancelled, _ = await self.task_store.cancel_if_active(task.task_id, owner_id, reason)
            return cancelled
        if task_context.metadata.get("mcp_stateless_mode"):
            task_context.metadata["mcp.task_id"] = task.task_id
        if self.task_store.queue_service is not None:
            self._task_contexts[task.task_id] = task_context
            try:
                await self.task_store.enqueue_execution(
                    task.task_id,
                    self._execute_queued_tool_task,
                    tool_name=tool.name,
                    arguments=arguments,
                    owner_id=owner_id,
                )
            except BaseException:
                self._task_contexts.pop(task.task_id, None)
                self._cancelled_task_ids.pop(task.task_id, None)
                await self.task_store.fail(
                    task.task_id, {"code": INTERNAL_ERROR, "message": "Task could not be scheduled"}
                )
                raise
            if task.task_id in self._cancelled_task_ids:
                reason = self._cancelled_task_ids.pop(task.task_id)
                task_context.cancellation_token.cancel(reason)
        else:
            background = asyncio.create_task(self._run_task_tool(task.task_id, tool, arguments, task_context))
            self._task_runs[task.task_id] = (background, task_context)

            def _cleanup_task_run(_: asyncio.Task[None]) -> None:
                self._task_runs.pop(task.task_id, None)
                self._cancelled_task_ids.pop(task.task_id, None)

            background.add_done_callback(_cleanup_task_run)
        return task

    def cancel_task_execution(self, task_id: str, reason: str | None = None) -> None:
        """Signal cancellation for a task whose owned record has already been cancelled."""
        detail = reason or "Task cancelled by client"
        queued = self._task_contexts.pop(task_id, None)
        if queued is not None:
            queued.cancellation_token.cancel(detail)
        running = self._task_runs.get(task_id)
        if running is not None:
            run, context = running
            context.cancellation_token.cancel(detail)
            run.cancel()
        if queued is None and running is None:
            self._cancelled_task_ids[task_id] = detail
            self._cancelled_task_ids.move_to_end(task_id)
            max_entries = max(1024, self.task_store.config.max_tasks * 2)
            while len(self._cancelled_task_ids) > max_entries:
                self._cancelled_task_ids.popitem(last=False)

    def caller_owner(self, context: Any) -> str | None:
        """Return the owner isolation key for ``context``, or ``None`` when anonymous."""
        if context is not None and getattr(context, "identity", None) is not None:
            key = context.identity.owner_key()
            return str(key) if key is not None else None
        return None

    def _resolve_a2ui_binding(self) -> ExtensionBinding | None:
        return self.registry.a2ui_binding(
            enabled=self.config.a2ui_enabled,
            catalog_ids=self.config.a2ui_catalog_ids,
            accept_inline_catalogs=self.config.a2ui_accept_inline_catalogs,
            configured_mime_types=self.config.ui_mime_types,
        )

    def _on_registry_changed(self, kind: RegistryChangeKind) -> None:
        if kind in ("resources", "tools"):
            self._a2ui_binding = self._resolve_a2ui_binding()
        if kind == "tools":
            with self._di_lock:
                self._tool_di_bindings_cache.clear()
        super()._on_registry_changed(kind)

    def _server_capabilities(self, *, protocol_version: str = MCP_PROTOCOL_VERSION) -> dict[str, Any]:
        capabilities = super()._server_capabilities(protocol_version=protocol_version)
        if self._a2ui_binding is not None and protocol_version in self._a2ui_binding.protocol_versions:
            extensions = dict(capabilities.get("extensions") or {})
            extensions.setdefault(A2UI_MCP_EXTENSION, _wire_extension_value(self._a2ui_binding.advertised_settings))
            capabilities["extensions"] = extensions
        return capabilities

    def _client_supports_a2ui(self, context: AgentContext | None) -> bool:
        if context is None or self.config.a2ui_enabled is False:
            return False
        client_caps = self._client_capabilities(context)
        if not client_caps:
            return False
        raw_ext = client_caps.get("extensions")
        has_key = (isinstance(raw_ext, Mapping) and A2UI_MCP_EXTENSION in raw_ext) or (
            A2UI_MCP_EXTENSION in client_caps
        )
        if not has_key:
            return False
        version = str(context.metadata.get("mcp_protocol_version", MCP_SESSION_PROTOCOL_VERSION))
        a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
        return bool(a2ui_mod.supports_a2ui_capability(client_caps, protocol_version=version))

    def _mcp_tool_visible(self, spec: ToolSpec, context: AgentContext | None) -> bool:
        audience = context.metadata.get("mcp_app_audience") if context is not None else None
        return self.registry.mcp_tool_visible(
            spec,
            apps_enabled=self._client_supports_ui(context),
            hide_app_only=self.config.hide_app_only_tools,
            audience=audience if audience in ("host", "model", "app") else "host",
            a2ui_enabled=self._client_supports_a2ui(context),
        )

    def _page_key(self, method: str, params: Any, context: AgentContext) -> Hashable | None:
        base_key = super()._page_key(method, params, context)
        if base_key is None:
            return None
        return (base_key, self._client_supports_a2ui(context))

    async def _handle_tools_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List registered tools projecting SEP-1865 and A2UI metadata independently per peer."""
        cursor = params.get("cursor") if params is not None else None
        specs = self.registry.list_specs(exposure="mcp")
        scopes = self._catalog_scopes(params, context)
        specs = [
            spec
            for spec in specs
            if self._mcp_tool_visible(spec, context) and all(spec.name in scope.tools for scope in scopes)
        ]
        page = paginate_sequence(specs, cursor=cursor, page_size=50)
        supported_ui = self._client_supports_ui(context)
        supported_a2ui = self._client_supports_a2ui(context)
        bindings = self._active_tool_bindings(context)
        default_version = (
            MCP_PROTOCOL_VERSION if context.metadata.get("mcp_stateless_mode") else MCP_SESSION_PROTOCOL_VERSION
        )
        protocol_version = str(context.metadata.get("mcp_protocol_version", default_version))
        emit_task_support = protocol_version == MCP_SESSION_PROTOCOL_VERSION
        tool_dicts: list[dict[str, Any]] = []
        for spec in page.items:
            item = (
                self.registry.project_mcp_tool(spec, apps_enabled=supported_ui, a2ui_enabled=True)
                if supported_a2ui
                else self.registry.project_mcp_tool(spec, apps_enabled=supported_ui)
            )
            needs_task_support = emit_task_support and spec.task_support is not None
            if scopes or bindings or spec.icons or needs_task_support:
                item = dict(item)
            if needs_task_support:
                item["execution"] = {"taskSupport": spec.task_support}
            if spec.icons and "icons" not in item:
                item["icons"] = [icon.to_mcp_dict() for icon in spec.icons]
            for scoped in scopes:
                if (description := scoped.tools.get(spec.name)) is not None:
                    item["description"] = description
            for binding in bindings:
                if binding.project_tool is not None:
                    item = binding.project_tool(item, context)
            tool_dicts.append(item)

        res: dict[str, Any] = {"tools": tool_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("tools/list", res, cacheable=True, context=context)

    async def _route_tools_call(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Enforce reserved ``a2ui_*`` gates and extract ``rendererDataModel`` without adding dispatch stack depth."""
        effective_params, cleanup = self._prepare_a2ui_tool_call(params, context, exposure="mcp")
        try:
            return await self._handle_tools_call(effective_params, context=context, defer_stateless_meta=True)
        finally:
            if cleanup is not None:
                cleanup()

    def _prepare_a2ui_tool_call(
        self,
        params: Any,
        context: Any,
        *,
        exposure: ToolExposure,
    ) -> tuple[Any, Callable[[], None] | None]:
        if exposure != "mcp" or not isinstance(params, Mapping) or "name" not in params:
            return params, None

        caller = context if isinstance(context, AgentContext) else current_agent_context()
        tool_name = str(params["name"])
        a2ui_accepted = self._client_supports_a2ui(caller)

        is_reserved = tool_name.startswith("a2ui_") and bool(
            ensure_module("vertebra.agent.ui.a2ui").is_reserved_a2ui_tool(tool_name)
        )
        if is_reserved and not a2ui_accepted:
            if caller is not None and "mcp_protocol_version" in caller.metadata:
                proto_version = str(caller.metadata["mcp_protocol_version"])
            elif caller is not None and caller.metadata.get("mcp_stateless_mode") is False:
                proto_version = MCP_SESSION_PROTOCOL_VERSION
            else:
                proto_version = MCP_PROTOCOL_VERSION
            err_code = CAPABILITY_REQUIRED if proto_version == MCP_PROTOCOL_VERSION else INVALID_PARAMS
            raise JSONRPCException(
                JSONRPCError(
                    code=err_code,
                    message=f"Tool '{tool_name}' requires accepted A2UI capability ({A2UI_MCP_EXTENSION})",
                    data={
                        "requiredCapabilities": {"extensions": {A2UI_MCP_EXTENSION: {}}},
                        "tool": tool_name,
                    },
                )
            )

        if not a2ui_accepted or caller is None:
            return params, None

        a2ui_mod = ensure_module("vertebra.agent.ui.a2ui")
        renderer_model, from_args = a2ui_mod.extract_renderer_data_model(params)
        version = str(caller.metadata.get("mcp_protocol_version", MCP_SESSION_PROTOCOL_VERSION))
        renderer_caps = a2ui_mod.extract_a2ui_capabilities(
            self._client_capabilities(caller),
            protocol_version=version,
        )

        effective_params: Any = params
        if renderer_model is not None and from_args:
            spec = self.registry.get_spec(tool_name)
            declared_props = spec.input_schema.get("properties", {}) if spec is not None else {}
            raw_args = params.get("arguments")
            if isinstance(raw_args, Mapping) and "rendererDataModel" not in declared_props:
                stripped_args = {k: v for k, v in raw_args.items() if k != "rendererDataModel"}
                effective_params = {**params, "arguments": stripped_args}

        if renderer_model is None and renderer_caps is None:
            return effective_params, None

        model_key = a2ui_mod.A2UI_RENDERER_DATA_MODEL_KEY
        caps_key = a2ui_mod.A2UI_RENDERER_CAPABILITIES_KEY
        had_model = model_key in caller.metadata
        prior_model = caller.metadata.get(model_key)
        had_caps = caps_key in caller.metadata
        prior_caps = caller.metadata.get(caps_key)
        if renderer_model is not None:
            caller.metadata[model_key] = renderer_model
        if renderer_caps is not None:
            caller.metadata[caps_key] = renderer_caps

        def _restore() -> None:
            if renderer_model is not None:
                if had_model:
                    caller.metadata[model_key] = prior_model
                else:
                    caller.metadata.pop(model_key, None)
            if renderer_caps is not None:
                if had_caps:
                    caller.metadata[caps_key] = prior_caps
                else:
                    caller.metadata.pop(caps_key, None)

        return effective_params, _restore

    @property
    def _has_protected_skills(self) -> bool:
        return (self._skills_binding is not None and self._skills_binding.has_authorization) or (
            self.skill_catalog is not None and self.skill_catalog.has_dynamic_sources
        )

    def _resolve_broker(self) -> SseStreamBroker:
        if self._configured_broker is not None:
            return self._configured_broker
        if self._native_mount and not self._python_streams and hub_transport_ready():
            cache = self._ensure_owned_sync_cache(self.config.cache_url) if self.config.cache_url is not None else None
            return hub_stream_broker(namespace="mcp", cache_store=cache)
        if self.config.cache_url is not None:
            broker = CacheSseStreamBroker(
                store=self._ensure_owned_sync_cache(self.config.cache_url), key_prefix="vtb:mcp:sse:"
            )
            self._owned_stream_broker = broker
            return broker
        return SseStreamBroker()

    async def _handle_resources_read(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Enforce resource guards before delegating to ``ResourceHandlers._handle_resources_read``."""
        if params is not None and "uri" in params:
            uri = str(params["uri"])
            guards = self._resource_guards_for_uri(uri)
            if guards:
                try:
                    await authorize_guards(context, _GuardCarrier(guards))
                except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                    self._raise_guard_error(uri, exc)
        return await super()._handle_resources_read(params, context)

    def _resource_guards_for_uri(self, uri: str) -> tuple[Any, ...]:
        res_entry = self.registry.get_resource(uri)
        if res_entry is not None:
            if res_entry.guards:
                return res_entry.guards
            raw_meta = getattr(res_entry.reader, "_mcp_resource", None)
            if isinstance(raw_meta, Mapping) and raw_meta.get("guards"):
                return tuple(raw_meta["guards"])
            return ()
        matched = self.registry.match_resource_template(uri)
        if matched is not None:
            tmpl, _ = matched
            if tmpl.guards:
                return tmpl.guards
            raw_tmpl = getattr(tmpl.reader, "_mcp_resource_template", None)
            if isinstance(raw_tmpl, Mapping) and raw_tmpl.get("guards"):
                return tuple(raw_tmpl["guards"])
        return ()

    async def _handle_prompts_list(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """List registered prompt templates including ``title``, ``icons``, and ``_meta`` metadata."""
        cursor = params.get("cursor") if params is not None else None
        prompts_map = await self._acombined_prompts_map(context)
        prompts = [prompts_map[k] for k in sorted(prompts_map.keys())]
        page = paginate_sequence(prompts, cursor=cursor, page_size=50)

        prompt_dicts: list[dict[str, Any]] = []
        for entry in page.items:
            title = entry.title
            icons = entry.icons
            meta = entry.meta
            if entry.getter is not None and (title is None or not icons or meta is None):
                raw_meta = getattr(entry.getter, "_mcp_prompt", None)
                if isinstance(raw_meta, Mapping):
                    if title is None:
                        title = raw_meta.get("title")
                    if not icons:
                        icons = coerce_mcp_icons(raw_meta.get("icons"))
                    if meta is None and isinstance(raw_meta.get("meta"), Mapping):
                        meta = dict(raw_meta["meta"])
            item: dict[str, Any] = {
                "name": entry.name,
                "description": entry.description,
                "arguments": [
                    {"name": arg.name, "description": arg.description, "required": arg.required}
                    for arg in entry.arguments
                ],
            }
            if title:
                item["title"] = title
            if icons:
                item["icons"] = [icon.to_mcp_dict() for icon in icons]
            if meta:
                item["_meta"] = dict(meta)
            prompt_dicts.append(item)

        res: dict[str, Any] = {"prompts": prompt_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("prompts/list", res, cacheable=True, context=context)

    async def _handle_prompts_get(self, params: dict[str, Any] | None, context: AgentContext) -> dict[str, Any]:
        """Retrieve and instantiate an MCP prompt template, coercing string returns to user messages."""
        if params is None or "name" not in params:
            msg = "Missing required 'name' in prompts/get parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        prompt_name = str(params["name"])
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            arguments = {}

        with self.telemetry.span_prompt(prompt_name):
            prompt_entry = (await self._acombined_prompts_map(context)).get(prompt_name)
            if prompt_entry is None:
                msg = f"Prompt not found: {prompt_name}"
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

            stateless = bool(context.metadata.get("mcp_stateless_mode"))
            resumed_prompt = await self._consume_continuation("prompts/get", params, context)
            if isinstance(resumed_prompt, dict):
                return resumed_prompt
            exec_ctx = self._context_with_continuation(
                context, resumed_prompt if isinstance(resumed_prompt, MCPStepContinuation) else None
            )
            messages: list[dict[str, Any]] = []
            if prompt_entry.getter is not None:
                try:
                    raw_messages = await self._invoke_with_context(prompt_entry.getter, exec_ctx, context, **arguments)
                    rounds = 0
                    while isinstance(raw_messages, MCPInputRequired):
                        if (
                            not stateless
                            and self._has_stateful_request_channel(context)
                            and raw_messages.input_requests
                        ):
                            rounds += 1
                            self._check_stateful_input_rounds(rounds)
                            fulfilled = await self._fulfill_stateful_input_requests(
                                context, raw_messages, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(context, fulfilled)
                            raw_messages = await self._invoke_with_context(
                                prompt_entry.getter, exec_ctx, context, **arguments
                            )
                            continue
                        return await self._issue_continuation("prompts/get", params, context, raw_messages)
                except JSONRPCException:
                    raise
                except ToolArgumentError as exc:
                    raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
                except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                    self._raise_guard_error(prompt_name, exc)
                except Exception as exc:
                    logger.exception("Unexpected error rendering prompt '%s'", prompt_name)
                    raise JSONRPCException(
                        JSONRPCError(code=INTERNAL_ERROR, message="Prompt rendering failed")
                    ) from exc

                for msg_item in coerce_prompt_messages(raw_messages):
                    if isinstance(msg_item, PromptMessage):
                        messages.append({"role": msg_item.role, "content": self._format_content(msg_item.content)})
                    else:
                        msg_content = msg_item.get("content")
                        if isinstance(msg_content, Mapping):
                            self._check_raw_content_blob_size(msg_content)
                        messages.append(msg_item)

            return self._with_meta(
                "prompts/get",
                {
                    "description": prompt_entry.description,
                    "messages": messages,
                },
                context=context,
            )


class _GuardCarrier:
    """Lightweight guard container passed to ``authorize_guards`` for resource entries."""

    __slots__ = ("guards",)

    def __init__(self, guards: tuple[Any, ...]) -> None:
        self.guards = guards


def _wire_extension_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _wire_extension_value(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_wire_extension_value(item) for item in value]
    return value
