"""Full Model Context Protocol (MCP) JSON-RPC and Streamable HTTP core engine.

This module provides MCPCore implementing transport-agnostic MCP 2026-07-28
and session Streamable HTTP handling, version negotiation, session lifecycle,
server/discover, tools/*, resources/*, prompts/*, skills/*, tasks/*, logging,
and completions with OpenTelemetry observability.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import dataclasses
import functools
import hashlib
import inspect
import itertools
import logging
import mimetypes
import secrets
import threading
import time
from collections.abc import Callable, Hashable, Mapping, Sequence
from typing import Any, Final, NoReturn, cast

import anyio
import msgspec

from vertebra.agent.core._validation import match_allowed_host
from vertebra.agent.core.context import (
    AgentContext,
    LoweredHeaders,
    ProgressReporter,
    bind_agent_context,
    current_agent_context,
    reset_agent_context,
)
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.guards import BudgetExceededError, PermissionDeniedError, RateLimitExceededError
from vertebra.agent.core.jsonrpc import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    PARSE_ERROR,
    UNKNOWN_CALL_SHAPE,
    CallableShape,
    JSONRPCError,
    JSONRPCException,
    JSONRPCRequest,
    JSONRPCRouter,
    callable_shape,
    parse_request,
    truncate_method_name,
)
from vertebra.agent.core.schema import Tool, ToolArgumentError, ToolExposure, ToolSpec
from vertebra.agent.core.sse import (
    CacheSseStreamBroker,
    SseEventIdSequence,
    SseFrame,
    SseStreamBroker,
    StreamLimitExceededError,
)
from vertebra.agent.core.sse_hub import HubStreamBroker, StreamBody, hub_stream_broker, hub_transport_ready
from vertebra.agent.mcp._catalog_pages import CatalogPage, CatalogPageCache, page_etag
from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionCatalogScope, MCPExtensionRegistry
from vertebra.agent.mcp.models import (
    HEADER_MISMATCH,
    MCP_LOG_LEVELS,
    MCP_PROTOCOL_VERSION,
    MCP_SESSION_PROTOCOL_VERSION,
    SESSION_CAPACITY_EXHAUSTED,
    SESSION_ONLY_METHODS,
    SESSION_PROTOCOL_VERSIONS,
    SKILLS_EXTENSION,
    SUPPORTED_PROTOCOL_VERSIONS,
    UI_EXTENSION,
    UI_MIME_TYPE,
    UNSUPPORTED_PROTOCOL_VERSION,
    BlobContent,
    ContentBlock,
    EmbeddedResourceContent,
    MCPConfig,
    MCPHttpRequest,
    MCPHttpResponse,
    MCPLogLevel,
    NegotiatedProtocol,
    PromptEntry,
    PromptMessage,
    ResourceEntry,
    ResourceLinkContent,
    ResourceTemplateEntry,
    TextContent,
    ToolCallOutput,
)
from vertebra.agent.mcp.mrtr import (
    CONTINUATION_CONTEXT_KEY,
    MCPInputRequest,
    MCPInputRequired,
    MCPStepContinuation,
    MRTRManager,
    _check_request,
    _check_response,
)
from vertebra.agent.mcp.protocol import (
    CLIENT_CAPABILITIES_META,
    CLIENT_INFO_META,
    LOG_LEVEL_META,
    MCP_NAME_FIELDS,
    PROTOCOL_VERSION_META,
    SERVER_INFO_META,
    SESSION_NAME_FIELDS,
    MCPParameterHeaders,
    compile_mcp_parameter_headers,
    decode_mcp_header_value,
    decode_session_header_value,
    mcp_parameter_headers,
)
from vertebra.agent.mcp.registry import RegistryChangeKind, ToolRegistry
from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSession, MCPSessionStore, SessionLimitExceededError
from vertebra.agent.mcp.skills import (
    SKILL_FILE_NAME,
    SKILL_URI_PREFIX,
    Skill,
    SkillAccessError,
    SkillCatalog,
    SkillIntegrityError,
    _has_invalid_skill_uri_chars,
)
from vertebra.agent.mcp.skills_binding import SkillsBinding
from vertebra.agent.mcp.tasks import CacheMCPTaskStore, MCPTaskStore, TaskLookupError, TaskRecord, TaskStateError
from vertebra.agent.runtime import ConfirmationGate
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.utils.serializers import decode_json, encode_json_bytes, encode_json_sorted
from vertebra.utils.validation import contains_control_or_whitespace

logger = logging.getLogger(__name__)

_MCP_ROUTING_HEADERS: Final = frozenset({"mcp-protocol-version", "mcp-method", "mcp-name", "mcp-session-id"})


def _has_mcp_param_header(headers: Mapping[str, str]) -> bool:
    """Return whether any lower-case header name starts with ``mcp-param-``."""
    return any(key.startswith("mcp-param-") for key in headers)


def _validate_base64_blob_size(encoded: str, max_bytes: int) -> None:
    """Reject an encoded base64 binary payload exceeding ``max_bytes`` before decoding."""
    max_encoded = 4 * ((max_bytes + 2) // 3)
    if len(encoded) > max_encoded:
        raise JSONRPCException(
            JSONRPCError(
                code=INVALID_PARAMS,
                message=f"Binary media payload exceeds max_blob_bytes ({max_bytes})",
            )
        )
    if not encoded:
        return
    stripped = encoded.rstrip("=")
    padding = len(encoded) - len(stripped)
    estimated = (len(encoded) // 4) * 3 - padding if len(encoded) % 4 == 0 else (len(stripped) * 3) // 4
    if estimated > max_bytes:
        raise JSONRPCException(
            JSONRPCError(
                code=INVALID_PARAMS,
                message=f"Binary media payload exceeds max_blob_bytes ({max_bytes})",
            )
        )


@functools.lru_cache(maxsize=64)
def _parse_accept_header(accept_header: str | None) -> tuple[str, ...]:
    """Return the media types an ``Accept`` header admits, in order, without ``q=0`` entries.

    Clients repeat a handful of distinct values, so results are cached per header string.
    """
    if not accept_header:
        return ()
    accepted: list[str] = []
    for raw_part in accept_header.split(","):
        part = raw_part.strip()
        if not part:
            continue
        segments = [seg.strip().lower() for seg in part.split(";")]
        media_type = segments[0]
        if not media_type:
            continue
        excluded = False
        for param in segments[1:]:
            if param.startswith("q="):
                with contextlib.suppress(ValueError):
                    if float(param[2:]) <= 0.0:
                        excluded = True
        if not excluded:
            accepted.append(media_type)
    return tuple(accepted)


__all__ = [
    "CACHEABLE_METHODS",
    "CONFIRMATION_CONTEXT_KEY",
    "CONFIRMATION_REQUIRED",
    "CONFIRMATION_TOKEN_META_KEY",
    "MCPCore",
    "PERMISSION_DENIED",
    "RATE_LIMITED",
]

CONFIRMATION_REQUIRED: int = -32003
PERMISSION_DENIED: int = -32004
RATE_LIMITED: int = -32005
CONFIRMATION_TOKEN_META_KEY: str = "vertebra/confirmationToken"
CONFIRMATION_CONTEXT_KEY: str = "mcp.confirmation_approved"
"""`AgentContext.metadata` key set to True on the tool's execution context once `MCPCore` has confirmed the call."""
CACHEABLE_METHODS: frozenset[str] = frozenset(
    {
        "server/discover",
        "tools/list",
        "resources/list",
        "resources/templates/list",
        "prompts/list",
        "skills/list",
    }
)
MCP_LOG_LEVEL_INDEX: dict[MCPLogLevel, int] = {lvl: idx for idx, lvl in enumerate(MCP_LOG_LEVELS)}
_LISTEN_FILTERS: dict[str, RegistryChangeKind] = {
    "toolsListChanged": "tools",
    "resourcesListChanged": "resources",
    "promptsListChanged": "prompts",
}
_SUBSCRIPTION_ID_META = "io.modelcontextprotocol/subscriptionId"
_TASKS_EXTENSION = "io.modelcontextprotocol/tasks"
_CONFIRMATION_INPUT_KEY: Final = "confirm"
_CONFIRMATION_STATE_KEY: Final = "__vertebra_confirmation__"
_DEFAULT_SERVER_REQUEST_TIMEOUT_S: Final = 60.0
_MAX_STATEFUL_INPUT_ROUNDS: Final = 8
_MCP_CONTENT_BLOCK_TYPES: Final[frozenset[str]] = frozenset({"text", "image", "audio", "resource", "resource_link"})
_EXTENSION_OWNABLE_METHODS = frozenset(
    {
        "skills/list",
        "skills/get",
        "resources/directory/read",
        "tasks/get",
        "tasks/update",
        "tasks/cancel",
        "tasks/list",
    }
)


class MCPCore:
    """Transport-agnostic MCP HTTP and JSON-RPC protocol engine."""

    def __init__(
        self,
        config: MCPConfig | None = None,
        registry: ToolRegistry | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        stream_broker: SseStreamBroker | None = None,
        task_store: MCPTaskStore | None = None,
        skill_catalog: Any | None = None,
        confirmation_gate: ConfirmationGate | None = None,
        session_store: MCPSessionStore | CacheMCPSessionStore | None = None,
    ) -> None:
        self.config = config if config is not None else MCPConfig()
        self.confirmation_gate = confirmation_gate if confirmation_gate is not None else ConfirmationGate()
        self.registry = registry if registry is not None else ToolRegistry(confirmation_gate=self.confirmation_gate)
        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self._owned_sync_cache: SyncCacheStore | None = None
        self._owned_async_cache: AsyncCacheStore | None = None
        self._owns_stream_broker = False
        self._owns_task_store = False
        self._owns_session_store = False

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
                resolved_session_store = CacheMCPSessionStore(
                    store=self._owned_async_cache,
                    key_prefix="vtb:mcp:sess:",
                    default_ttl=self.config.session_ttl_seconds,
                    max_sessions=self.config.max_sessions,
                )
                self._owns_session_store = True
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
        self._skills_binding = (
            SkillsBinding(self.skill_catalog, authorize=self.config.skill_resource_authorizer)
            if self.skill_catalog is not None and self.config.skills_enabled
            else None
        )
        self._extensions: dict[str, dict[str, Any]] = {}
        self._parameter_headers: dict[str, tuple[ToolSpec, MCPParameterHeaders]] = {}
        self._listen_registrations: dict[str, _ListenRegistration] = {}
        self._session_skill_subscribers: dict[tuple[str, str], tuple[int, AgentContext]] = {}
        self._session_skill_cleanup_at = 0
        self._event_ids = SseEventIdSequence("mcp-evt")
        self._session_streams: set[str] = set()
        self._task_runs: dict[str, tuple[asyncio.Task[None], AgentContext]] = {}
        self._dispatch_runs: dict[str, asyncio.Task[Any]] = {}
        self._task_contexts: dict[str, AgentContext] = {}
        self._ephemeral_continuation: MRTRManager | None = None
        self._server_request_counter = itertools.count(1)
        self._pending_server_requests_lock = threading.Lock()
        self._pending_server_requests: dict[tuple[str, str | int], _PendingServerRequest] = {}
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
            self._owns_stream_broker = False

    def _resolve_broker(self) -> SseStreamBroker:
        if self._configured_broker is not None:
            return self._configured_broker
        if self._native_mount and not self._python_streams and hub_transport_ready():
            cache = self._ensure_owned_sync_cache() if self.config.cache_url is not None else None
            return hub_stream_broker(namespace="mcp", cache_store=cache)
        if self.config.cache_url is not None:
            self._owns_stream_broker = True
            return CacheSseStreamBroker(store=self._ensure_owned_sync_cache(), key_prefix="vtb:mcp:sse:")
        return SseStreamBroker()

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

    def _ensure_owned_sync_cache(self) -> SyncCacheStore:
        if self._owned_sync_cache is None:
            assert self.config.cache_url is not None
            self._owned_sync_cache = SyncCacheStore(self.config.cache_url, key_prefix="vtb:mcp:")
        return self._owned_sync_cache

    async def aclose(self) -> None:
        """Release owned cache stores and cancel active background task runs."""
        self.cancel_pending_server_requests(reason="MCPCore closing")
        for stream_id, dispatch_run in list(self._dispatch_runs.items()):
            dispatch_run.cancel()
            self._dispatch_runs.pop(stream_id, None)
        for task_id, (run, task_context) in list(self._task_runs.items()):
            task_context.cancellation_token.cancel("MCPCore closing")
            run.cancel()
            self._task_runs.pop(task_id, None)
        self._task_contexts.clear()
        for registration in tuple(self._listen_registrations.values()):
            subscription_id = registration.subscription_id
            result = {
                "resultType": "complete",
                "_meta": {
                    _SUBSCRIPTION_ID_META: subscription_id,
                    SERVER_INFO_META: {"name": self.config.server_name, "version": self.config.server_version},
                },
            }
            frame = self._make_sse_frame(
                {"jsonrpc": "2.0", "id": subscription_id, "result": result},
                stateless=True,
            )
            self.stream_broker.publish(registration.stream_id, frame)
            self.stream_broker.close_session(registration.stream_id)
        self._listen_registrations.clear()
        self._session_skill_subscribers.clear()
        if self._owns_session_store:
            aclose_fn = getattr(self.session_store, "aclose", None)
            if callable(aclose_fn):
                res = aclose_fn()
                if inspect.isawaitable(res):
                    await res
        if self._owns_task_store and isinstance(self.task_store, CacheMCPTaskStore):
            await self.task_store.aclose()
        if self._owns_stream_broker and self._resolved_broker is not None:
            close_fn = getattr(self._resolved_broker, "close", None)
            if callable(close_fn):
                close_fn()
        if isinstance(self._resolved_broker, HubStreamBroker) and self._configured_broker is None:
            await self._resolved_broker.aclose()
        if self._owned_async_cache is not None:
            await self._owned_async_cache.aclose()
            self._owned_async_cache = None
        if self._owned_sync_cache is not None:
            self._owned_sync_cache.close()
            self._owned_sync_cache = None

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
        if binding.identifier == _TASKS_EXTENSION and not self.config.tasks_enabled:
            raise ValueError("Enable tasks before registering the MCP Tasks binding")
        if any(not self._is_method_enabled(method) for method in binding.methods):
            raise ValueError("Enable the MCP capability family before registering its extension")
        if any(
            method == "subscriptions/listen"
            or (self.router.has_method(method) and method not in _EXTENSION_OWNABLE_METHODS)
            for method in binding.methods
        ):
            raise ValueError("An MCP extension cannot replace a core protocol method")
        self._bindings = self._bindings.with_binding(binding)
        for method, handler in binding.methods.items():
            self._extension_router.register(method, handler)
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
        context = request.context
        if not isinstance(context, AgentContext):
            context = AgentContext()
        elif not adopt_context:
            context = AgentContext(
                identity=context.identity,
                turn_id=context.turn_id,
                progress_reporter=context.progress_reporter,
                cancellation_token=context.cancellation_token,
                trace_context=context.trace_context,
                metadata=dict(context.metadata),
            )
        context.metadata["mcp_http_transport"] = True
        token = bind_agent_context(context)
        try:
            return await self._handle_http(request, context)
        finally:
            reset_agent_context(token)

    async def handle_tool_call(
        self, params: Any = None, context: Any = None, *, exposure: ToolExposure = "mcp"
    ) -> dict[str, Any]:
        """Execute a tool invocation with parameter validation and structured outputs."""
        return await self._handle_tools_call(params, context=context, exposure=exposure)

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

        for reg in list(self._listen_registrations.values()):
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
                        "_meta": {"io.modelcontextprotocol/subscriptionId": reg.subscription_id},
                    },
                }
                if self.stream_broker.publish(reg.stream_id, self._make_sse_frame(listen_payload, stateless=True)):
                    delivered += 1
        return delivered

    async def handle_payload(self, raw_bytes: bytes, context: AgentContext | None = None) -> bytes | None:
        """Dispatch JSON-RPC under its caller context and restore the prior binding."""
        context = context if isinstance(context, AgentContext) else AgentContext()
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
            except Exception:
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

    def _next_event_id(self) -> str:
        """Return an event id unique across workers that share one replay cache."""
        return self._event_ids.next()

    def _make_sse_frame(
        self, payload: Mapping[str, Any], *, event: str = "message", stateless: bool = False
    ) -> SseFrame:
        return SseFrame(
            id="" if stateless else self._next_event_id(),
            event=event,
            data=encode_json_bytes(payload),
        )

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

    def _stream_capacity_rejection(self, req_id: Any) -> tuple[int, bytes]:
        """Return the response the ingress sends when an owner is at its stream limit."""
        body = encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": SESSION_CAPACITY_EXHAUSTED,
                    "message": f"Maximum concurrent SSE streams ({self.config.max_streams_per_owner}) exceeded for owner",
                },
            }
        )
        return 503, body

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

    def _open_session_stream_ids(self) -> set[str]:
        """Return recorded session streams that are still open, dropping closed ones."""
        open_ids = self._session_streams & set(self.stream_broker.active_stream_ids())
        self._session_streams = open_ids
        return open_ids

    def _is_family_enabled(self, kind: RegistryChangeKind) -> bool:
        if kind == "tools":
            return self.config.tools_enabled
        if kind == "resources":
            return self.config.resources_enabled
        return self.config.prompts_enabled

    def _emit_list_changed(self, method: str, *, kind: RegistryChangeKind | None = None) -> None:
        session_targets = self._open_session_stream_ids()
        if session_targets:
            self.stream_broker.broadcast(
                self._make_sse_frame({"jsonrpc": "2.0", "method": method}), sorted(session_targets)
            )
        if kind is not None:
            for reg in list(self._listen_registrations.values()):
                if kind in reg.list_changed_kinds:
                    stamped = self._make_sse_frame(
                        {
                            "jsonrpc": "2.0",
                            "method": method,
                            "params": {"_meta": {_SUBSCRIPTION_ID_META: reg.subscription_id}},
                        },
                        stateless=True,
                    )
                    self.stream_broker.publish(reg.stream_id, stamped)

    def _on_registry_changed(self, kind: RegistryChangeKind) -> None:
        self._pages.clear()
        if kind == "tools":
            self._parameter_headers.clear()
        elif kind == "resources":
            self._apps_binding = self.registry.apps_binding(self.config.ui_mime_types)
        if not self._is_family_enabled(kind):
            return
        self._emit_list_changed(f"notifications/{kind}/list_changed", kind=kind)

    def _on_skills_changed(self) -> None:
        self._pages.clear()
        if not self.config.skills_enabled or self.skill_catalog is None:
            return
        if self._skills_binding is not None and self._skills_binding.has_authorization:
            return
        if self.skill_catalog.list_changed:
            self._emit_list_changed("notifications/skills/list_changed")
        if self.config.resources_enabled:
            self._emit_list_changed("notifications/resources/list_changed", kind="resources")
        if self.config.prompts_enabled and self.skill_catalog.expose_as_prompts:
            self._emit_list_changed("notifications/prompts/list_changed", kind="prompts")

    def _server_capabilities(self, *, protocol_version: str = MCP_PROTOCOL_VERSION) -> dict[str, Any]:
        """Build the unified MCP capability map shared by server/discover and initialize."""
        stateless = protocol_version == MCP_PROTOCOL_VERSION
        capabilities: dict[str, Any] = {}
        if self.config.tools_enabled:
            capabilities["tools"] = {"listChanged": True}
        if self.config.resources_enabled:
            capabilities["resources"] = {
                "subscribe": self.config.resource_subscriptions,
                "listChanged": True,
            }
        if self.config.prompts_enabled:
            capabilities["prompts"] = {"listChanged": True}
        if self.config.logging:
            capabilities["logging"] = {}
        capabilities["completions"] = {}

        extensions = self._bindings.advertised_capabilities(protocol_version)
        if self._apps_binding is not None:
            extensions[UI_EXTENSION] = dict(self._apps_binding.advertised_settings)
        if not stateless:
            if self.config.skills_enabled and self.skill_catalog is not None:
                extensions[SKILLS_EXTENSION] = {
                    "listChanged": bool(self.skill_catalog.list_changed),
                    "directoryRead": bool(self.skill_catalog.directory_read),
                }
            extensions.update(self._extensions)
        if extensions:
            capabilities["extensions"] = extensions
        return capabilities

    def _session_tasks_admitted(self, context: AgentContext | None) -> bool:
        if not self.config.tasks_enabled or not self.task_store.config.enabled:
            return False
        if context is None or not context.metadata.get("mcp_http_transport"):
            return True
        return (
            self.config.session_task_dialect
            and context.metadata.get("mcp_protocol_version") == MCP_SESSION_PROTOCOL_VERSION
            and bool(context.metadata.get("mcp_session_id"))
        )

    def _is_method_enabled(self, method: str) -> bool:
        """Return True when configuration enables the capability family owning method."""
        if method == "resources/directory/read":
            return self.config.resources_enabled and self.config.skills_enabled
        if method in ("resources/subscribe", "resources/unsubscribe"):
            return self.config.resources_enabled and self.config.resource_subscriptions
        if method.startswith("tools/"):
            return self.config.tools_enabled
        if method == "subscriptions/listen":
            return self.config.resources_enabled or self.config.tools_enabled or self.config.prompts_enabled
        if method.startswith("resources/"):
            return self.config.resources_enabled
        if method.startswith("prompts/"):
            return self.config.prompts_enabled
        if method.startswith("tasks/"):
            return self.config.tasks_enabled and self.task_store.config.enabled
        if method.startswith("skills/"):
            return self.config.skills_enabled
        if method.startswith("logging/"):
            return self.config.logging
        return True

    def _unsupported_version_response(
        self,
        requested_version: str,
        *,
        req_id: Any = None,
    ) -> MCPHttpResponse:
        return self._jsonrpc_http_error(
            status=400,
            code=UNSUPPORTED_PROTOCOL_VERSION,
            message=f"Unsupported MCP protocol version: {requested_version}",
            req_id=req_id,
            data={
                "supported": list(SUPPORTED_PROTOCOL_VERSIONS),
                "supportedVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                "requested": requested_version,
            },
        )

    def _negotiate_protocol(
        self,
        *,
        header_version: str | None,
        meta_version: str | None,
        session_id: str | None,
        frame_method: str | None,
        session_version: str | None = None,
        req_id: Any = None,
    ) -> NegotiatedProtocol | MCPHttpResponse:
        """Validate protocol version headers and metadata and resolve stateless vs session mode."""
        if header_version is not None and meta_version is not None and header_version != meta_version:
            return self._jsonrpc_http_error(
                status=400,
                code=HEADER_MISMATCH,
                message=(
                    f"Header MCP-Protocol-Version '{header_version}' "
                    f"does not match _meta protocolVersion '{meta_version}'"
                ),
                req_id=req_id,
            )
        if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(header_version, req_id=req_id)
        if meta_version is not None and meta_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(meta_version, req_id=req_id)

        explicit_version = header_version or meta_version
        if explicit_version == MCP_PROTOCOL_VERSION:
            return NegotiatedProtocol(version=MCP_PROTOCOL_VERSION, stateless=True)
        if explicit_version is not None:
            return NegotiatedProtocol(version=explicit_version, stateless=False)
        if session_version is not None:
            return NegotiatedProtocol(version=session_version, stateless=False)
        if session_id is not None or frame_method in ("initialize", "ping", "notifications/initialized"):
            return NegotiatedProtocol(version=MCP_SESSION_PROTOCOL_VERSION, stateless=False)
        return NegotiatedProtocol(version=MCP_PROTOCOL_VERSION, stateless=True)

    @staticmethod
    def _client_capabilities(context: AgentContext) -> Mapping[str, Any]:
        value = context.metadata.get("mcp_client_capabilities")
        return value if type(value) is dict or isinstance(value, Mapping) else {}

    async def _dispatch_request(
        self,
        req: JSONRPCRequest,
        context: AgentContext,
        *,
        stateless: bool,
        in_batch: bool = False,
    ) -> dict[str, Any] | None:
        if in_batch and req.method == "initialize":
            if req.is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": INVALID_REQUEST,
                    "message": "initialize cannot be called inside a JSON-RPC batch",
                },
            }
        version = str(
            context.metadata.get(
                "mcp_protocol_version", MCP_PROTOCOL_VERSION if stateless else MCP_SESSION_PROTOCOL_VERSION
            )
        )
        client_caps = self._client_capabilities(context)
        binding = self._bindings.binding_for_method(req.method, version)
        if binding is not None and not binding.accepts(version, client_caps):
            if req.is_notification:
                return None
            context.metadata["mcp_http_status"] = 400
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": -32021,
                    "message": "Missing required client capability",
                    "data": {"requiredCapabilities": {"extensions": {binding.identifier: {}}}},
                },
            }
        if (
            (
                stateless
                and (
                    req.method in SESSION_ONLY_METHODS or (binding is None and req.method in _EXTENSION_OWNABLE_METHODS)
                )
            )
            or (not stateless and req.method == "subscriptions/listen")
            or (not stateless and req.method.startswith("tasks/") and not self._session_tasks_admitted(context))
            or not self._is_method_enabled(req.method)
        ):
            if req.is_notification:
                return None
            if stateless:
                context.metadata["mcp_http_status"] = 404
            return {
                "jsonrpc": "2.0",
                "id": req.id,
                "error": {
                    "code": METHOD_NOT_FOUND,
                    "message": f"Method not found: {truncate_method_name(req.method)}",
                },
            }
        page_key: Hashable | None = None
        if stateless and req.method in CACHEABLE_METHODS and not req.is_notification:
            page_key = self._page_key(req.method, req.params, context)
            if page_key is not None and (cached := self._pages.get(page_key)) is not None:
                context.metadata["mcp_response_etag"] = page_etag(cached, self.caller_owner(context))
                return {"jsonrpc": "2.0", "id": req.id, "result": msgspec.Raw(cached.body)}
        router = self._extension_router if binding is not None else self.router
        req_params = req.params
        params_mapping = type(req_params) is dict or isinstance(req_params, Mapping)
        if binding is not None and not params_mapping:
            req = msgspec.structs.replace(req, params={})
        req_meta = req_params.get("_meta") if params_mapping else None
        req_progress_token = (
            req_meta.get("progressToken") if type(req_meta) is dict or isinstance(req_meta, Mapping) else None
        )
        if (
            not stateless
            and isinstance(req_progress_token, (str, int))
            and not isinstance(req_progress_token, bool)
            and context.progress_reporter.callback is None
            and isinstance(context.session_id, str)
            and context.session_id
        ):
            target_sid = context.session_id
            prior_reporter = context.progress_reporter

            async def _emit_session_progress(progress_payload: dict[str, Any]) -> None:
                frame = self._make_sse_frame(
                    {
                        "jsonrpc": "2.0",
                        "method": "notifications/progress",
                        "params": progress_payload,
                    }
                )
                self.stream_broker.publish(target_sid, frame)

            context.progress_reporter = ProgressReporter(
                callback=_emit_session_progress,
                progress_token=req_progress_token,
            )
            try:
                return await router.dispatch(req, context)
            finally:
                context.progress_reporter = prior_reporter
        result = await router.dispatch(req, context)
        if stateless and result is not None:
            code = result.get("error", {}).get("code")
            if code == -32021:
                context.metadata["mcp_http_status"] = 400
            elif code == METHOD_NOT_FOUND:
                context.metadata["mcp_http_status"] = 404
        if stateless and result is not None and isinstance(result.get("result"), dict):
            payload = self._with_meta(req.method, result["result"], context=context)
            if req.method in CACHEABLE_METHODS:
                body = encode_json_bytes(payload)
                page = self._pages.put(page_key, body) if page_key is not None else CatalogPage.from_body(body)
                context.metadata["mcp_response_etag"] = page_etag(page, self.caller_owner(context))
                result["result"] = msgspec.Raw(body)
            else:
                result["result"] = payload
        return result

    def _page_key(self, method: str, params: Any, context: AgentContext) -> Hashable | None:
        """Return the page-cache key of a stateless list request, or ``None`` to bypass the cache.

        The cache is bypassed when skills are protected by an authorizer, ``params`` carries a
        field other than ``cursor`` and ``_meta``, a catalog scope applies or rejects the
        request (the handler then reports the rejection), or an active binding
        projects ``tools/list`` entries. The key holds every input that shapes the page,
        including the registry, skill-catalog, and binding generations, so a page built across
        a catalog change is never served.
        """
        if self._has_protected_skills:
            return None
        fields: Mapping[str, Any] = params if isinstance(params, Mapping) else {}
        if any(name != "cursor" and name != "_meta" for name in fields):
            return None
        cursor = fields.get("cursor")
        if cursor is not None and not isinstance(cursor, str):
            return None
        try:
            if self._catalog_scopes(fields, context):
                return None
        except JSONRPCException:
            return None
        active = self._active_tool_bindings(context)
        if method == "tools/list" and any(item.project_tool is not None for item in active):
            return None
        capabilities = context.metadata.get("mcp_client_capabilities")
        audience = context.metadata.get("mcp_app_audience")
        return (
            method,
            context.metadata.get("mcp_protocol_version"),
            cursor,
            context.identity.is_authenticated or bool(capabilities),
            self._client_supports_ui(context),
            audience if audience in ("host", "model", "app") else "host",
            tuple(item.identifier for item in active),
            self.registry.generation,
            self.skill_catalog.generation if self.skill_catalog is not None else 0,
            self._binding_generation,
        )

    def _cached_page(self, method: str, params: Any, context: AgentContext) -> CatalogPage | None:
        """Return the stored page for a stateless list request, if one exists."""
        key = self._page_key(method, params, context)
        return self._pages.get(key) if key is not None else None

    async def _dispatch_decoded(
        self,
        parsed: Any,
        context: AgentContext,
        *,
        stateless: bool,
    ) -> bytes | None:
        if isinstance(parsed, list):
            if not parsed:
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": INVALID_REQUEST, "message": "Invalid request: empty batch"},
                    }
                )
            batch_results: list[dict[str, Any] | None] = [None] * len(parsed)

            async def _process_entry(index: int, item: Any) -> None:
                try:
                    req = parse_request(item, require_object_params=True)
                except JSONRPCException as exc:
                    item_id = item.get("id") if isinstance(item, dict) else None
                    batch_results[index] = {
                        "jsonrpc": "2.0",
                        "id": item_id,
                        "error": exc.error.to_dict(),
                    }
                    return
                batch_results[index] = await self._dispatch_request(req, context, stateless=stateless, in_batch=True)

            async with anyio.create_task_group() as tg:
                for idx, entry in enumerate(parsed):
                    tg.start_soon(_process_entry, idx, entry)

            valid_responses = [res for res in batch_results if res is not None]
            if not valid_responses:
                return None
            return encode_json_bytes(valid_responses)

        if isinstance(parsed, dict):
            try:
                req = parse_request(parsed, require_object_params=True)
            except JSONRPCException as exc:
                return encode_json_bytes(
                    {
                        "jsonrpc": "2.0",
                        "id": parsed.get("id"),
                        "error": exc.error.to_dict(),
                    }
                )
            resp = await self._dispatch_request(req, context, stateless=stateless, in_batch=False)
            if resp is None:
                return None
            return encode_json_bytes(resp)

        return encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": INVALID_REQUEST, "message": "Invalid request: expected object or array"},
            }
        )

    def reject_early(self, method: str, headers: LoweredHeaders) -> MCPHttpResponse | None:
        """Return the response for a request rejected from its method and headers alone.

        It covers a disallowed host or origin, an unsupported ``MCP-Protocol-Version`` on
        ``GET`` or ``DELETE``, and ``GET`` or ``DELETE`` in stateless mode. It awaits nothing and
        binds no context, so an edge can call it before entering a task.

        Args:
            method: HTTP method.
            headers: Request headers with lower-case names.

        Returns:
            The rejection response, or ``None`` when the request needs full handling.
        """
        host = headers.get("host")
        if self.config.allowed_hosts and ("host" in headers.duplicates or not self._is_host_allowed(host)):
            return MCPHttpResponse(
                status=403,
                headers={"Content-Type": "text/plain"},
                body=b"Host not allowed",
            )
        if "origin" in headers.duplicates or not self._is_origin_allowed(headers.get("origin"), host):
            return MCPHttpResponse(
                status=403,
                headers={"Content-Type": "text/plain"},
                body=b"Forbidden: Disallowed Origin",
            )
        verb = method.upper()
        if verb == "GET" or verb == "DELETE":
            header_version = headers.get("mcp-protocol-version")
            if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
                return self._unsupported_version_response(header_version)
            if header_version == MCP_PROTOCOL_VERSION or (header_version is None and not headers.get("mcp-session-id")):
                return self._stateless_method_not_allowed()
        return None

    async def _handle_http(self, request: MCPHttpRequest, context: AgentContext) -> MCPHttpResponse:
        """Validate HTTP metadata and dispatch with the bound caller context."""
        lower_headers = (
            request.headers
            if type(request.headers) is LoweredHeaders
            else LoweredHeaders.from_pairs(request.headers.items())
        )
        early = self.reject_early(request.method, lower_headers)
        if early is not None:
            return early
        duplicated_headers = lower_headers.duplicates
        origin = lower_headers.get("origin")

        method = request.method.upper()
        if method == "OPTIONS":
            allow_origin = self._cors_allow_origin(origin, lower_headers.get("host"))
            cors_headers = {
                "Access-Control-Allow-Origin": allow_origin,
                "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
                "Access-Control-Allow-Headers": (
                    "Content-Type, MCP-Protocol-Version, Mcp-Method, Mcp-Name, "
                    "Mcp-Session-Id, If-None-Match, Authorization"
                ),
                "Allow": "GET, POST, DELETE, OPTIONS",
            }
            if allow_origin != "*":
                cors_headers["Vary"] = "Origin"
            return MCPHttpResponse(status=204, headers=cors_headers, body=b"")

        if method == "DELETE":
            header_version = lower_headers.get("mcp-protocol-version")
            session_id = lower_headers.get("mcp-session-id")
            if not session_id:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message="Missing Mcp-Session-Id header",
                )
            owner = self.caller_owner(context)
            if header_version is not None:
                active_session = await self.session_store.get(session_id, owner)
                if active_session is not None and active_session.protocol_version != header_version:
                    return self._header_error("Protocol version does not match the session", None)
            deleted = await self.session_store.delete(session_id, owner)
            if deleted is None:
                return self._jsonrpc_http_error(
                    status=404,
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                )
            self.close_session_stream(session_id)
            for subscription_key in tuple(self._session_skill_subscribers):
                if subscription_key[0] == session_id:
                    self._session_skill_subscribers.pop(subscription_key, None)
            return MCPHttpResponse(
                status=204,
                headers={"MCP-Protocol-Version": deleted.protocol_version},
                body=b"",
            )

        if method == "GET":
            return await self._handle_get(lower_headers, context)

        if method != "POST":
            return MCPHttpResponse(
                status=405,
                headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                body=b"Method Not Allowed",
            )

        try:
            decoded_body = decode_json(request.body)
        except (ValueError, msgspec.DecodeError):
            return self._jsonrpc_http_error(status=400, code=PARSE_ERROR, message="Parse error: invalid JSON")

        body_type = type(decoded_body)
        if body_type is dict and self.is_jsonrpc_response(decoded_body):
            return await self._handle_client_response_post(decoded_body, lower_headers, context)
        if body_type is list:
            frame_kind, frame_method, frame_id = 2, None, None
        elif body_type is dict:
            frame_has_id = "id" in decoded_body
            frame_id = decoded_body.get("id")
            frame_method = decoded_body.get("method")
            if (
                decoded_body.get("jsonrpc") != "2.0"
                or type(frame_method) is not str
                or not frame_method
                or (
                    frame_has_id
                    and frame_id is not None
                    and (isinstance(frame_id, bool) or not isinstance(frame_id, (str, int)))
                )
            ):
                return self._jsonrpc_http_error(status=400, code=INVALID_REQUEST, message="Invalid request envelope")
            frame_kind = 1 if frame_has_id else 0
        else:
            return self._jsonrpc_http_error(status=400, code=INVALID_REQUEST, message="Invalid request envelope")

        raw_params = decoded_body.get("params") if frame_kind != 2 else None
        if raw_params is not None and not isinstance(raw_params, dict):
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message="Invalid params: expected JSON object",
                req_id=frame_id,
            )
        params = raw_params if isinstance(raw_params, dict) else {}
        raw_meta = params.get("_meta")
        request_meta: Mapping[str, Any] | None = (
            raw_meta if type(raw_meta) is dict or isinstance(raw_meta, Mapping) else None
        )
        meta_version_raw = request_meta.get(PROTOCOL_VERSION_META) if request_meta is not None else None
        meta_version = meta_version_raw if isinstance(meta_version_raw, str) else None
        header_version = lower_headers.get("mcp-protocol-version")
        session_id = lower_headers.get("mcp-session-id")

        if duplicated_headers and any(
            header in _MCP_ROUTING_HEADERS or header.startswith("mcp-param-") for header in duplicated_headers
        ):
            return self._header_error("Duplicate MCP routing headers", frame_id)
        preliminary = self._negotiate_protocol(
            header_version=header_version,
            meta_version=meta_version,
            session_id=session_id,
            frame_method=frame_method,
            req_id=frame_id,
        )
        if isinstance(preliminary, MCPHttpResponse):
            return preliminary

        mcp_method_header = lower_headers.get("mcp-method")
        mcp_name_header = lower_headers.get("mcp-name")
        if frame_kind == 2 and (
            mcp_method_header is not None or mcp_name_header is not None or _has_mcp_param_header(lower_headers)
        ):
            return self._jsonrpc_http_error(
                status=400,
                code=HEADER_MISMATCH,
                message="Mcp-Method, Mcp-Name, and Mcp-Param-* headers cannot be used with JSON-RPC batch requests",
            )

        session: MCPSession | None = None
        if not preliminary.stateless and session_id is not None and frame_method != "initialize":
            session = await self.session_store.get(session_id, self.caller_owner(context))
            if session is None:
                return self._jsonrpc_http_error(
                    status=404,
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                    req_id=frame_id,
                )
            if header_version is not None and header_version != session.protocol_version:
                return self._header_error("Protocol version does not match the session", frame_id)

        if session is None:
            negotiated = preliminary
        else:
            renegotiated = self._negotiate_protocol(
                header_version=header_version,
                meta_version=meta_version,
                session_id=session_id,
                frame_method=frame_method,
                session_version=session.protocol_version,
                req_id=frame_id,
            )
            if isinstance(renegotiated, MCPHttpResponse):
                return renegotiated
            negotiated = renegotiated

        if frame_kind == 2:
            if negotiated.version != "2025-03-26":
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_REQUEST,
                    message=f"JSON-RPC batch arrays are not supported in MCP {negotiated.version}",
                )
            if not decoded_body:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_REQUEST,
                    message="Invalid request: empty batch",
                )

        accept_types = _parse_accept_header(lower_headers.get("accept"))
        if negotiated.stateless:
            if not header_version or not mcp_method_header:
                return self._header_error("Missing MCP-Protocol-Version or Mcp-Method", frame_id)
            name_field = MCP_NAME_FIELDS.get(frame_method or "") or self._bindings.routing_target(
                frame_method or "", negotiated.version
            )
            if name_field is not None and mcp_name_header is None:
                return self._header_error("Missing Mcp-Name", frame_id)
            if meta_version is None or request_meta is None:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message=f"Missing or invalid {PROTOCOL_VERSION_META}",
                    req_id=frame_id,
                )
            caps = request_meta.get(CLIENT_CAPABILITIES_META)
            raw_client_info = request_meta.get(CLIENT_INFO_META)
            log_level = request_meta.get(LOG_LEVEL_META)
            client_info: Mapping[str, Any] | None = (
                raw_client_info if type(raw_client_info) is dict or isinstance(raw_client_info, Mapping) else None
            )
            if (
                not (type(caps) is dict or isinstance(caps, Mapping))
                or (
                    CLIENT_INFO_META in request_meta
                    and (
                        client_info is None
                        or not all(isinstance(client_info.get(key), str) for key in ("name", "version"))
                    )
                )
                or (
                    LOG_LEVEL_META in request_meta
                    and (not isinstance(log_level, str) or log_level not in MCP_LOG_LEVEL_INDEX)
                )
            ):
                return self._jsonrpc_http_error(
                    status=400, code=INVALID_PARAMS, message="Missing or invalid MCP request metadata", req_id=frame_id
                )
            context.metadata["mcp_client_capabilities"] = dict(caps)
            if client_info is not None:
                context.metadata["mcp_client_info"] = dict(client_info)
            if log_level is not None:
                context.metadata["mcp_log_level"] = log_level
        else:
            name_field = SESSION_NAME_FIELDS.get(frame_method or "")

        if mcp_method_header is not None and frame_method is not None and mcp_method_header != frame_method:
            return self._header_error("Mcp-Method does not match the JSON-RPC method", frame_id)
        if mcp_name_header is not None and name_field is not None:
            try:
                decoded_name = (
                    decode_mcp_header_value(mcp_name_header)
                    if negotiated.stateless
                    else decode_session_header_value(mcp_name_header)
                )
            except ValueError:
                return self._header_error("Malformed Mcp-Name", frame_id)
            target = params.get(name_field)
            if not negotiated.stateless and name_field == "taskId" and target is None:
                target = params.get("task_id")
            if not isinstance(target, str) or target != decoded_name:
                return self._header_error("Mcp-Name does not match the JSON-RPC target", frame_id)

        if negotiated.stateless:
            param_error = self._validate_stateless_parameter_headers(lower_headers, frame_method, params)
            if param_error is not None:
                return self._header_error(param_error, frame_id)
        elif _has_mcp_param_header(lower_headers):
            param_mismatch = self._validate_mcp_param_headers(
                lower_headers, frame_method=frame_method, params=params, req_id=frame_id
            )
            if param_mismatch is not None:
                return param_mismatch

        if negotiated.stateless and ("application/json" not in accept_types or "text/event-stream" not in accept_types):
            return MCPHttpResponse(
                status=406,
                headers={"Content-Type": "text/plain"},
                body=b"Not Acceptable: application/json and text/event-stream are required",
            )
        context.metadata["mcp_protocol_version"] = negotiated.version
        context.metadata["mcp_stateless_mode"] = negotiated.stateless
        explicit_version = header_version or meta_version
        if explicit_version is not None:
            context.metadata["mcp_explicit_protocol_version"] = explicit_version
        if not negotiated.stateless and request_meta is not None:
            client_caps = request_meta.get(CLIENT_CAPABILITIES_META)
            if type(client_caps) is dict or isinstance(client_caps, Mapping):
                context.metadata["mcp_client_capabilities"] = dict(client_caps)
        if session is not None:
            context.session_id = session.session_id
            context.metadata["mcp_session_id"] = session.session_id
            context.metadata["mcp_log_level"] = session.log_level
            context.metadata.setdefault("mcp_client_capabilities", dict(session.client_capabilities))
            context.metadata["mcp_client_info"] = dict(session.client_info)

        cacheable_frame = frame_method in CACHEABLE_METHODS and self._is_method_enabled(frame_method)
        if_none_match = lower_headers.get("if-none-match")
        if cacheable_frame and negotiated.stateless and frame_kind == 1 and if_none_match:
            cached = self._cached_page(cast("str", frame_method), params, context)
            if cached is not None:
                cached_etag = page_etag(cached, self.caller_owner(context))
                if self._match_etag(if_none_match, cached_etag):
                    return MCPHttpResponse(
                        status=304, headers={"ETag": cached_etag, "MCP-Protocol-Version": negotiated.version}
                    )
        current_etag = self.registry.etag() if cacheable_frame else None
        if (
            current_etag is not None
            and not negotiated.stateless
            and not self._has_protected_skills
            and self._match_etag(if_none_match, current_etag)
        ):
            not_mod_headers: dict[str, str] = {
                "ETag": current_etag,
                "MCP-Protocol-Version": negotiated.version,
            }
            if not negotiated.stateless and session is not None:
                not_mod_headers["Mcp-Session-Id"] = session.session_id
            return MCPHttpResponse(status=304, headers=not_mod_headers, body=b"")

        if (
            frame_kind == 1
            and frame_method == "subscriptions/listen"
            and negotiated.stateless
            and self._is_method_enabled("subscriptions/listen")
        ):
            return await self._handle_subscriptions_listen(
                params=params,
                context=context,
                frame_id=cast("str | int", frame_id),
            )

        progress_token = request_meta.get("progressToken") if request_meta is not None else None
        if (
            frame_kind == 1
            and frame_method != "initialize"
            and isinstance(progress_token, (str, int))
            and not isinstance(progress_token, bool)
            and "text/event-stream" in accept_types
        ):
            return self._open_post_progress_stream(
                decoded_body=decoded_body,
                context=context,
                negotiated=negotiated,
                progress_token=progress_token,
                session=session,
                frame_method=frame_method,
                current_etag=current_etag,
            )

        if (
            not negotiated.stateless
            and frame_kind == 1
            and frame_method in ("tools/call", "prompts/get", "resources/read")
            and "text/event-stream" in accept_types
            and session is not None
        ):
            return await self._dispatch_stateful_post_with_lazy_sse(
                decoded_body=decoded_body,
                context=context,
                negotiated=negotiated,
                session=session,
                current_etag=current_etag,
            )

        resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=negotiated.stateless)
        final_version = str(context.metadata.get("mcp_negotiated_protocol_version", negotiated.version))
        resp_headers: dict[str, str] = {
            "Content-Type": "application/json",
            "MCP-Protocol-Version": final_version,
        }
        if cacheable_frame and resp_bytes is not None:
            if negotiated.stateless:
                response_etag = context.metadata.get("mcp_response_etag")
                current_etag = str(response_etag) if response_etag else None
                if current_etag is not None and self._match_etag(if_none_match, current_etag):
                    return MCPHttpResponse(
                        status=304, headers={"ETag": current_etag, "MCP-Protocol-Version": negotiated.version}
                    )
            if current_etag and (negotiated.stateless or not self._has_protected_skills):
                resp_headers["ETag"] = current_etag

        if not negotiated.stateless:
            created_sid = context.metadata.get("mcp_created_session_id")
            if isinstance(created_sid, str) and created_sid:
                resp_headers["Mcp-Session-Id"] = created_sid
            elif session is not None:
                resp_headers["Mcp-Session-Id"] = session.session_id

        if resp_bytes is None:
            return MCPHttpResponse(status=202, headers=resp_headers, body=b"")

        status = int(context.metadata.get("mcp_http_status", 200))
        return MCPHttpResponse(status=status, headers=resp_headers, body=resp_bytes)

    @staticmethod
    def _header_error(message: str, req_id: str | int | None) -> MCPHttpResponse:
        return MCPCore._jsonrpc_http_error(status=400, code=HEADER_MISMATCH, message=message, req_id=req_id)

    @staticmethod
    def _stateless_method_not_allowed() -> MCPHttpResponse:
        return MCPHttpResponse(status=405, headers={"Allow": "POST, OPTIONS"}, body=b"Method Not Allowed")

    def _tool_parameter_headers(self, spec: ToolSpec) -> MCPParameterHeaders:
        cached = self._parameter_headers.get(spec.name)
        if cached is not None and cached[0] is spec:
            return cached[1]
        declarations = compile_mcp_parameter_headers(spec.input_schema)
        self._parameter_headers[spec.name] = (spec, declarations)
        return declarations

    def _validate_stateless_parameter_headers(
        self, headers: Mapping[str, str], method: str | None, params: Mapping[str, Any]
    ) -> str | None:
        if method is None or not isinstance(target := params.get("name"), str):
            return None
        arguments = params.get("arguments")
        try:
            if method == "tools/call":
                spec = self.registry.get_spec(target)
                if spec is None or "mcp" not in spec.exposure:
                    return None
                declarations = self._tool_parameter_headers(spec)
            else:
                binding = self._bindings.binding_for_method(method, MCP_PROTOCOL_VERSION)
                if binding is None or binding.parameter_headers is None:
                    return None
                declarations = binding.parameter_headers(method, target)
            if not declarations:
                return None
            expected = mcp_parameter_headers(
                declarations, arguments if type(arguments) is dict or isinstance(arguments, Mapping) else {}
            )
            for name, _, _ in declarations:
                provided = headers.get(name.lower())
                wanted = expected.get(name)
                if provided is None and wanted is None:
                    continue
                if (
                    provided is None
                    or wanted is None
                    or decode_mcp_header_value(provided) != decode_mcp_header_value(wanted)
                ):
                    return f"Missing or mismatched {name}"
        except ValueError:
            return "Invalid MCP parameter header or schema"
        return None

    async def _handle_get(self, lower_headers: Mapping[str, str], context: AgentContext) -> MCPHttpResponse:
        header_version = lower_headers.get("mcp-protocol-version")
        if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(header_version)

        session_id = lower_headers.get("mcp-session-id")
        negotiated = self._negotiate_protocol(
            header_version=header_version,
            meta_version=None,
            session_id=session_id,
            frame_method=None,
        )
        if isinstance(negotiated, MCPHttpResponse):
            return negotiated
        if negotiated.stateless:
            return self._stateless_method_not_allowed()
        if not self.config.enable_get_sse:
            return MCPHttpResponse(
                status=405,
                headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                body=b"Method Not Allowed",
            )

        accept_types = _parse_accept_header(lower_headers.get("accept"))
        if "text/event-stream" not in accept_types:
            if not accept_types or "*/*" in accept_types:
                return MCPHttpResponse(
                    status=405,
                    headers={"Content-Type": "text/plain", "Allow": "POST, DELETE, OPTIONS"},
                    body=b"Method Not Allowed",
                )
            return MCPHttpResponse(
                status=406,
                headers={"Content-Type": "text/plain"},
                body=b"Not Acceptable: text/event-stream required",
            )

        owner_id = self.caller_owner(context)
        session: MCPSession | None = None
        if session_id is not None:
            session = await self.session_store.get(session_id, owner_id)
            if session is None:
                return self._jsonrpc_http_error(
                    status=404,
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                )
            if header_version is not None and header_version != session.protocol_version:
                return self._header_error("Protocol version does not match the session", None)
            stream_session_id = session.session_id
            stream_version = session.protocol_version
        else:
            stream_session_id = f"anon-{secrets.token_hex(8)}"
            stream_version = negotiated.version

        last_event_id = lower_headers.get("last-event-id") or None
        try:
            stream = await self.open_session_stream(stream_session_id, owner_id=owner_id, last_event_id=last_event_id)
        except StreamLimitExceededError as exc:
            return self._jsonrpc_http_error(
                status=503,
                code=SESSION_CAPACITY_EXHAUSTED,
                message=str(exc),
            )

        sse_headers: dict[str, str] = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "MCP-Protocol-Version": stream_version,
        }
        if session is not None:
            sse_headers["Mcp-Session-Id"] = session.session_id
        return MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream)

    def _open_post_progress_stream(
        self,
        *,
        decoded_body: Any,
        context: AgentContext,
        negotiated: NegotiatedProtocol,
        progress_token: str | int,
        session: MCPSession | None,
        frame_method: str | None,
        current_etag: str | None,
    ) -> MCPHttpResponse:
        broker = self.stream_broker
        owner_id = self.caller_owner(context)
        stream_id = f"req-{secrets.token_hex(12)}"
        broker.open_topic(stream_id, owner_id=owner_id)

        async def _emit_post_progress(progress_payload: dict[str, Any]) -> None:
            frame = self._make_sse_frame(
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/progress",
                    "params": progress_payload,
                },
                stateless=negotiated.stateless,
            )
            broker.publish(stream_id, frame)

        context.progress_reporter = ProgressReporter(
            callback=_emit_post_progress,
            progress_token=progress_token,
        )

        async def _send_post_server_request(payload: bytes) -> None:
            frame = SseFrame(
                id="" if negotiated.stateless else self._next_event_id(),
                event="message",
                data=payload,
            )
            broker.publish(stream_id, frame)

        if not negotiated.stateless:
            context.metadata["mcp_server_request_sender"] = _send_post_server_request

        async def _run_dispatch() -> None:
            token = bind_agent_context(context)
            try:
                resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=negotiated.stateless)
            except Exception as exc:
                logger.exception("MCP POST stream dispatch failed")
                req_id = decoded_body.get("id") if isinstance(decoded_body, Mapping) else None
                resp_bytes = encode_json_bytes(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": INTERNAL_ERROR, "message": str(exc)}}
                )
            finally:
                reset_agent_context(token)
            final_frame = SseFrame(
                id="" if negotiated.stateless else self._next_event_id(),
                event="message",
                data=resp_bytes if resp_bytes is not None else b"",
            )
            broker.publish(stream_id, final_frame, terminal=True)

        try:
            stream = broker.attach(
                stream_id,
                owner_id=owner_id,
                replay="retained",
                heartbeat_seconds=self.config.sse_heartbeat_seconds,
                evict_on_detach=True,
                on_detach=self._cancel_dispatch,
            )
        except BaseException:
            broker.close_session(stream_id)
            raise
        run = asyncio.get_running_loop().create_task(_run_dispatch())
        self._dispatch_runs[stream_id] = run
        run.add_done_callback(lambda _: self._dispatch_runs.pop(stream_id, None))

        sse_headers: dict[str, str] = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "MCP-Protocol-Version": negotiated.version,
        }
        if current_etag is not None:
            sse_headers["ETag"] = current_etag
        if not negotiated.stateless and session is not None:
            sse_headers["Mcp-Session-Id"] = session.session_id
        return MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream)

    def _cancel_dispatch(self, stream_id: str) -> None:
        """Cancel a POST stream's dispatch task once its client is gone."""
        run = self._dispatch_runs.pop(stream_id, None)
        if run is not None and not run.done():
            run.cancel()

    async def _handle_client_response_post(
        self,
        decoded_body: Mapping[str, Any],
        lower_headers: Mapping[str, str],
        context: AgentContext,
    ) -> MCPHttpResponse:
        """Route a stateful HTTP POST carrying a client JSON-RPC response and return 202 Accepted."""
        header_version = lower_headers.get("mcp-protocol-version")
        if header_version is not None and header_version not in SUPPORTED_PROTOCOL_VERSIONS:
            return self._unsupported_version_response(header_version)
        if header_version == MCP_PROTOCOL_VERSION:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_REQUEST,
                message="Client JSON-RPC responses are not supported in stateless mode",
            )
        session_id = lower_headers.get("mcp-session-id")
        if not session_id:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message="Missing Mcp-Session-Id header",
            )
        session = await self.session_store.get(session_id, self.caller_owner(context))
        if session is None:
            return self._jsonrpc_http_error(
                status=404,
                code=INVALID_PARAMS,
                message="Session not found or expired",
            )
        if header_version is not None and header_version != session.protocol_version:
            return self._header_error("Protocol version does not match the session", None)
        self.submit_client_response(session.session_id, decoded_body, context=context)
        return MCPHttpResponse(
            status=202,
            headers={
                "MCP-Protocol-Version": session.protocol_version,
                "Mcp-Session-Id": session.session_id,
            },
            body=b"",
        )

    async def _dispatch_stateful_post_with_lazy_sse(
        self,
        *,
        decoded_body: Any,
        context: AgentContext,
        negotiated: NegotiatedProtocol,
        session: MCPSession,
        current_etag: str | None,
    ) -> MCPHttpResponse:
        """Dispatch a stateful POST, upgrading to an SSE stream only when a server-initiated request fires."""
        broker = self.stream_broker
        owner_id = self.caller_owner(context)
        loop = asyncio.get_running_loop()
        upgrade_future: asyncio.Future[MCPHttpResponse] = loop.create_future()
        stream_id_holder: list[str] = []
        prior_sender = context.metadata.get("mcp_server_request_sender")

        async def _lazy_sse_sender(payload: bytes) -> None:
            if not stream_id_holder:
                stream_id = f"req-{secrets.token_hex(12)}"
                broker.open_topic(stream_id, owner_id=owner_id)
                try:
                    stream = broker.attach(
                        stream_id,
                        owner_id=owner_id,
                        replay="retained",
                        heartbeat_seconds=self.config.sse_heartbeat_seconds,
                        evict_on_detach=True,
                        on_detach=self._cancel_dispatch,
                    )
                except BaseException:
                    broker.close_session(stream_id)
                    raise
                stream_id_holder.append(stream_id)
                self._dispatch_runs[stream_id] = run_task
                sse_headers: dict[str, str] = {
                    "Content-Type": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "MCP-Protocol-Version": negotiated.version,
                    "Mcp-Session-Id": session.session_id,
                }
                if current_etag is not None:
                    sse_headers["ETag"] = current_etag
                if not upgrade_future.done():
                    upgrade_future.set_result(MCPHttpResponse(status=200, headers=sse_headers, body=b"", stream=stream))
            frame = SseFrame(id=self._next_event_id(), event="message", data=payload)
            broker.publish(stream_id_holder[0], frame)

        context.metadata["mcp_server_request_sender"] = _lazy_sse_sender

        async def _run_dispatch() -> bytes | None:
            token = bind_agent_context(context)
            try:
                resp_bytes = await self._dispatch_decoded(decoded_body, context, stateless=False)
            except asyncio.CancelledError:
                if stream_id_holder:
                    broker.close_session(stream_id_holder[0])
                raise
            except Exception:
                logger.exception("MCP stateful POST dispatch failed")
                req_id = decoded_body.get("id") if isinstance(decoded_body, Mapping) else None
                resp_bytes = encode_json_bytes(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": INTERNAL_ERROR, "message": "Internal error"}}
                )
            finally:
                if prior_sender is None:
                    context.metadata.pop("mcp_server_request_sender", None)
                else:
                    context.metadata["mcp_server_request_sender"] = prior_sender
                reset_agent_context(token)
                if stream_id_holder:
                    self._dispatch_runs.pop(stream_id_holder[0], None)

            if stream_id_holder:
                final_frame = SseFrame(
                    id=self._next_event_id(),
                    event="message",
                    data=resp_bytes if resp_bytes is not None else b"",
                )
                broker.publish(stream_id_holder[0], final_frame, terminal=True)
            return resp_bytes

        run_task = loop.create_task(_run_dispatch())
        wait_targets: set[asyncio.Future[Any]] = {run_task, upgrade_future}
        done, _pending = await asyncio.wait(
            wait_targets,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if upgrade_future in done and not upgrade_future.cancelled():
            return upgrade_future.result()

        resp_bytes = await run_task
        final_version = str(context.metadata.get("mcp_negotiated_protocol_version", negotiated.version))
        resp_headers: dict[str, str] = {
            "Content-Type": "application/json",
            "MCP-Protocol-Version": final_version,
            "Mcp-Session-Id": session.session_id,
        }
        if resp_bytes is None:
            return MCPHttpResponse(status=202, headers=resp_headers, body=b"")
        status = int(context.metadata.get("mcp_http_status", 200))
        return MCPHttpResponse(status=status, headers=resp_headers, body=resp_bytes)

    def _is_resolvable_resource_uri(self, uri: str) -> bool:
        if self.registry.get_resource(uri) is not None:
            return True
        if self.registry.match_resource_template(uri) is not None:
            return True
        if uri.startswith("skill://") and self.skill_catalog is not None:
            raw = uri.removeprefix("skill://").strip("/")
            if not raw:
                return False
            parts = raw.split("/", 1)
            skill = self.skill_catalog.get_skill(parts[0])
            if skill is None:
                return False
            if len(parts) == 1:
                return True
            subpath = parts[1]
            return subpath in skill.files or any(file_path.startswith(f"{subpath}/") for file_path in skill.files)
        return False

    async def _authorize_subscription(self, uri: str, context: Any) -> None:
        if not isinstance(uri, str) or not uri:
            raise JSONRPCException(
                JSONRPCError(code=PERMISSION_DENIED, message="Subscription denied for invalid resource URI")
            )
        if uri.startswith("skill://"):
            caller = context if isinstance(context, AgentContext) else AgentContext()
            binding = self._skills_binding
            stateless = caller.metadata.get("mcp_stateless_mode") is True
            if stateless or (binding is not None and binding.has_authorization):
                allowed = binding is not None and (
                    await binding.can_read_resource(uri, caller)
                    if stateless
                    else await binding.can_read_slug_resource(uri, caller)
                )
                if not allowed:
                    raise JSONRPCException(
                        JSONRPCError(code=PERMISSION_DENIED, message="Skill resource is unavailable")
                    )
        authorizer = self.config.subscription_authorizer
        if authorizer is None:
            return
        shape = self._subscription_authorizer_shape
        try:
            if shape is None:
                shape = callable_shape(authorizer)
            positional = shape.positional
            if shape.has_varargs or len(positional) >= 2:
                if positional and positional[0] in ("ctx", "context"):
                    outcome = authorizer(context, uri)
                else:
                    outcome = authorizer(uri, context)
            elif len(positional) == 1:
                outcome = authorizer(uri)
            else:
                outcome = authorizer()
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:
            logger.exception("Subscription authorizer failed for resource '%s'", uri)
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=f"Subscription unauthorized for resource '{uri}'",
                    data={"uri": uri},
                )
            ) from exc
        if not bool(outcome):
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=f"Subscription denied for resource '{uri}'",
                    data={"uri": uri},
                )
            )

    async def _handle_subscriptions_listen(
        self,
        *,
        params: Mapping[str, Any],
        context: AgentContext,
        frame_id: str | int | None,
    ) -> MCPHttpResponse:
        notifications = params.get("notifications")
        if not isinstance(notifications, Mapping):
            return self._jsonrpc_http_error(
                status=200,
                code=INVALID_PARAMS,
                message="Missing subscriptions/listen notifications filter",
                req_id=frame_id,
            )
        max_subs = self.config.max_subscriptions_per_session
        task_ids = notifications.get("taskIds")
        if task_ids is not None and (
            not isinstance(task_ids, list) or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)
        ):
            return self._jsonrpc_http_error(
                status=200, code=INVALID_PARAMS, message="taskIds must be a list of task identifiers", req_id=frame_id
            )
        if task_ids is not None and len(task_ids) > max_subs:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message=f"taskIds exceeds max_subscriptions_per_session ({max_subs})",
                req_id=frame_id,
            )
        if task_ids:
            task_binding = self._bindings.binding_for_method("tasks/get", MCP_PROTOCOL_VERSION)
            if task_binding is not None and not task_binding.accepts(
                MCP_PROTOCOL_VERSION, self._client_capabilities(context)
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=-32021,
                    message="Missing required client capability",
                    req_id=frame_id,
                    data={"requiredCapabilities": {"extensions": {_TASKS_EXTENSION: {}}}},
                )
            caller_owner = self.caller_owner(context)
            for task_id in task_ids:
                try:
                    await self.task_store.get(task_id, caller_owner)
                except TaskLookupError:
                    return self._jsonrpc_http_error(
                        status=400,
                        code=INVALID_PARAMS,
                        message="Task not found",
                        req_id=frame_id,
                    )
        if any(key in notifications and not isinstance(notifications[key], bool) for key in _LISTEN_FILTERS):
            return self._jsonrpc_http_error(
                status=200, code=INVALID_PARAMS, message="Invalid list change notification filter", req_id=frame_id
            )
        raw_resource_uris = notifications.get("resourceUris")
        if raw_resource_uris is not None:
            if not isinstance(raw_resource_uris, list) or any(
                not isinstance(uri, str) or not uri for uri in raw_resource_uris
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message="resourceUris must be a list of URI strings",
                    req_id=frame_id,
                )
            if len(raw_resource_uris) > max_subs:
                return self._jsonrpc_http_error(
                    status=400,
                    code=INVALID_PARAMS,
                    message=f"resourceUris exceeds max_subscriptions_per_session ({max_subs})",
                    req_id=frame_id,
                )
        raw_uris = notifications.get("resourceSubscriptions", [])
        if not isinstance(raw_uris, list) or any(not isinstance(uri, str) or not uri for uri in raw_uris):
            return self._jsonrpc_http_error(
                status=200,
                code=INVALID_PARAMS,
                message="resourceSubscriptions must be a list of URI strings",
                req_id=frame_id,
            )
        if len(raw_uris) > max_subs:
            return self._jsonrpc_http_error(
                status=400,
                code=INVALID_PARAMS,
                message=f"resourceSubscriptions exceeds max_subscriptions_per_session ({max_subs})",
                req_id=frame_id,
            )
        try:
            scopes = self._catalog_scopes(params, context)
        except JSONRPCException as exc:
            return self._jsonrpc_http_error(
                status=400 if exc.error.code == -32021 else 200,
                code=exc.error.code,
                message=exc.error.message,
                data=exc.error.data,
                req_id=frame_id,
            )

        acknowledged: dict[str, Any] = {}
        for key, kind in _LISTEN_FILTERS.items():
            if notifications.get(key) and self._is_family_enabled(kind):
                acknowledged[key] = True
        resource_uris: list[str] = []
        if self.config.resources_enabled and self.config.resource_subscriptions:
            for uri in dict.fromkeys(raw_uris):
                if any(uri not in scope.resources for scope in scopes):
                    continue
                if not uri.startswith("skill://") and not self._is_resolvable_resource_uri(uri):
                    continue
                try:
                    await self._authorize_subscription(uri, context)
                except JSONRPCException:
                    continue
                if len(resource_uris) >= self.config.max_subscriptions_per_session:
                    break
                resource_uris.append(uri)
            if resource_uris:
                acknowledged["resourceSubscriptions"] = resource_uris

        stream_id = f"listen-{secrets.token_hex(12)}"
        owner_id = self.caller_owner(context)
        first = self._make_sse_frame(
            {
                "jsonrpc": "2.0",
                "method": "notifications/subscriptions/acknowledged",
                "params": {"_meta": {_SUBSCRIPTION_ID_META: frame_id}, "notifications": acknowledged},
            },
            stateless=True,
        )
        try:
            stream = self.stream_broker.attach(
                stream_id,
                owner_id=owner_id,
                prelude=(first,),
                heartbeat_seconds=self.config.sse_heartbeat_seconds,
                max_streams_per_owner=self.config.max_streams_per_owner,
                rejection=self._stream_capacity_rejection(frame_id),
                on_detach=self._end_listen,
                evict_on_detach=True,
            )
        except StreamLimitExceededError as exc:
            return self._jsonrpc_http_error(
                status=503, code=SESSION_CAPACITY_EXHAUSTED, message=str(exc), req_id=frame_id
            )
        self._listen_registrations[stream_id] = _ListenRegistration(
            subscription_id=frame_id,
            stream_id=stream_id,
            resource_uris=frozenset(resource_uris),
            list_changed_kinds=frozenset(kind for key, kind in _LISTEN_FILTERS.items() if key in acknowledged),
            owner_id=owner_id,
            context=context,
        )
        return MCPHttpResponse(
            status=200,
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "MCP-Protocol-Version": MCP_PROTOCOL_VERSION,
            },
            stream=stream,
        )

    def _end_listen(self, stream_id: str) -> None:
        """Drop a subscriptions/listen registration once its stream ends."""
        if self._listen_registrations.pop(stream_id, None) is not None:
            self.stream_broker.close_session(stream_id)

    def _validate_mcp_param_headers(
        self,
        headers: Mapping[str, str],
        *,
        frame_method: str | None,
        params: Mapping[str, Any],
        req_id: Any = None,
    ) -> MCPHttpResponse | None:
        """Validate every Mcp-Param-<name> header against decoded JSON-RPC body parameters.

        ``headers`` carries lower-case names.
        """
        param_headers = [(raw_key, raw_val) for raw_key, raw_val in headers.items() if raw_key.startswith("mcp-param-")]
        if not param_headers:
            return None

        if frame_method in ("tools/call", "prompts/get"):
            raw_args = params.get("arguments")
            target_params: Mapping[str, Any] = raw_args if isinstance(raw_args, Mapping) else {}
        else:
            target_params = {k: v for k, v in params.items() if k != "_meta"}

        for raw_key, raw_val in param_headers:
            param_slug = raw_key[len("mcp-param-") :]
            if not param_slug:
                return self._jsonrpc_http_error(
                    status=400,
                    code=HEADER_MISMATCH,
                    message="Empty parameter name in Mcp-Param-* header",
                    req_id=req_id,
                )
            decoded_expected = decode_session_header_value(raw_val)
            norm_slug = param_slug.lower().replace("-", "_")
            matched_values = [
                val
                for key, val in target_params.items()
                if isinstance(key, str) and key.lower().replace("-", "_") == norm_slug
            ]
            if not matched_values or not all(
                self._mcp_param_value_matches(val, decoded_expected) for val in matched_values
            ):
                return self._jsonrpc_http_error(
                    status=400,
                    code=HEADER_MISMATCH,
                    message=f"Header {raw_key} '{decoded_expected}' does not match body parameter {param_slug!r}",
                    req_id=req_id,
                )
        return None

    @staticmethod
    def _mcp_param_value_matches(actual_val: Any, decoded_expected: str) -> bool:
        if actual_val is None:
            return False
        if isinstance(actual_val, str):
            return actual_val == decoded_expected
        if isinstance(actual_val, bool):
            return decoded_expected.lower() in ("true", "false") and (
                ("true" if actual_val else "false") == decoded_expected.lower()
            )
        if isinstance(actual_val, (int, float)):
            return str(actual_val) == decoded_expected
        if isinstance(actual_val, (Mapping, list)):
            try:
                decoded_header_val = decode_json(decoded_expected.encode("utf-8"))
                normalized_actual = dict(actual_val) if isinstance(actual_val, Mapping) else actual_val
                return ConfirmationGate.arguments_equal(decoded_header_val, normalized_actual)
            except Exception:
                return False
        return str(actual_val) == decoded_expected

    @staticmethod
    def _raise_guard_error(
        tool_name: str,
        exc: PermissionDeniedError | RateLimitExceededError | BudgetExceededError,
    ) -> NoReturn:
        if isinstance(exc, PermissionDeniedError):
            reason = str(exc) or "Permission denied"
            raise JSONRPCException(
                JSONRPCError(
                    code=PERMISSION_DENIED,
                    message=reason,
                    data={"tool": tool_name, "reason": reason},
                )
            ) from exc
        reason = str(exc) or "Rate limit exceeded"
        raise JSONRPCException(
            JSONRPCError(
                code=RATE_LIMITED,
                message=reason,
                data={"tool": tool_name, "reason": reason},
            )
        ) from exc

    def _is_host_allowed(self, host: str | None) -> bool:
        """Return True when ``host`` matches ``MCPConfig.allowed_hosts``."""
        return match_allowed_host(host, self.config.allowed_hosts)

    def _is_origin_allowed(self, origin: str | None, host: str | None) -> bool:
        if not origin:
            return True
        if not origin.isascii() or contains_control_or_whitespace(origin):
            return False
        allowed = self.config.allowed_origins
        if "*" in allowed or origin in allowed:
            return True
        return bool(host and (origin == f"http://{host}" or origin == f"https://{host}"))

    def _cors_allow_origin(self, origin: str | None, host: str | None) -> str:
        if not origin or not origin.isascii() or contains_control_or_whitespace(origin):
            return "*"
        allowed = self.config.allowed_origins
        if origin in allowed or (host and origin in {f"http://{host}", f"https://{host}"}):
            return origin
        return "*"

    @staticmethod
    def _match_etag(if_none_match: str | None, current_etag: str) -> bool:
        if not if_none_match:
            return False
        tokens = [t.strip() for t in if_none_match.split(",")]
        normalized_current = current_etag.strip('"').removeprefix("W/").removeprefix("w/").strip('"')
        for token in tokens:
            if token == "*":
                return True
            raw = token.strip('"').removeprefix("W/").removeprefix("w/").strip('"')
            if raw == normalized_current:
                return True
        return False

    @staticmethod
    def _jsonrpc_http_error(
        *,
        status: int,
        code: int,
        message: str,
        req_id: Any = None,
        data: Any = None,
    ) -> MCPHttpResponse:
        err = JSONRPCError(code=code, message=message, data=data)
        err_body = encode_json_bytes(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": err.to_dict(),
            }
        )
        return MCPHttpResponse(status=status, headers={"Content-Type": "application/json"}, body=err_body)

    def _with_meta(
        self,
        method: str,
        payload: dict[str, Any],
        *,
        cacheable: bool = False,
        context: Any = None,
    ) -> dict[str, Any]:
        resolved = context if isinstance(context, AgentContext) else current_agent_context()
        existing = payload.get("_meta")
        meta = dict(existing) if type(existing) is dict or isinstance(existing, Mapping) else {}
        if resolved is not None and resolved.metadata.get("mcp_stateless_mode"):
            meta.setdefault(SERVER_INFO_META, {"name": self.config.server_name, "version": self.config.server_version})
            payload.setdefault("resultType", "complete")
            if method == "resources/read":
                payload.setdefault("ttlMs", 0)
                payload.setdefault("cacheScope", "private")
            elif cacheable:
                capabilities = resolved.metadata.get("mcp_client_capabilities", {})
                private = resolved.identity.is_authenticated or bool(capabilities) or self._has_protected_skills
                payload.setdefault("ttlMs", 0 if private else 60_000)
                payload.setdefault("cacheScope", "private" if private else "public")
        else:
            version = (
                str(resolved.metadata.get("mcp_protocol_version", MCP_PROTOCOL_VERSION))
                if resolved
                else MCP_PROTOCOL_VERSION
            )
            meta.setdefault(PROTOCOL_VERSION_META, version)
            meta.setdefault("resultType", method)
            if cacheable:
                private = self._has_protected_skills
                meta.setdefault("ttlMs", 0 if private else 60_000)
                meta.setdefault("cacheScope", "private" if private else "public")
        payload["_meta"] = meta
        return payload

    @staticmethod
    def _task_to_dict(task: TaskRecord) -> dict[str, Any]:
        """Convert a TaskRecord into an MCP-compliant JSON dictionary."""
        data: dict[str, Any] = {
            "taskId": task.task_id,
            "status": task.status,
            "createdAt": task.created_at_iso,
            "lastUpdatedAt": task.last_updated_at_iso,
            "ttl": task.ttl_ms,
            "pollInterval": task.poll_interval_ms,
            "isTerminal": task.is_terminal,
        }
        if task.status_message is not None:
            data["statusMessage"] = task.status_message
        if task.input_requests is not None:
            data["inputRequests"] = task.input_requests
        if task.result is not None:
            data["result"] = task.result
        if task.error is not None:
            data["error"] = task.error
        return data

    def _register_handlers(self) -> None:
        """Register all MCP protocol handlers on the JSON-RPC router."""
        self.router.register("initialize", self._handle_initialize)
        self.router.register("ping", self._handle_ping)
        self.router.register("logging/setLevel", self._handle_logging_set_level)
        self.router.register("notifications/initialized", self._handle_initialized_notif)
        self.router.register("server/discover", self._handle_discover)
        self.router.register("tools/list", self._handle_tools_list)
        self.router.register("tools/call", self._route_tools_call)
        self.router.register("resources/list", self._handle_resources_list)
        self.router.register("resources/read", self._handle_resources_read)
        self.router.register("resources/subscribe", self._handle_resources_subscribe)
        self.router.register("resources/unsubscribe", self._handle_resources_unsubscribe)
        self.router.register("resources/templates/list", self._handle_resources_templates_list)
        self.router.register("prompts/list", self._handle_prompts_list)
        self.router.register("prompts/get", self._handle_prompts_get)
        self.router.register("skills/list", self._handle_skills_list)
        self.router.register("skills/get", self._handle_skills_get)
        self.router.register("skills/read_file", self._handle_skills_read_file)
        self.router.register("resources/directory/read", self._handle_resources_directory_read)
        self.router.register("tasks/get", self._handle_tasks_get)
        self.router.register("tasks/update", self._handle_tasks_update)
        self.router.register("tasks/cancel", self._handle_tasks_cancel)
        self.router.register("tasks/list", self._handle_tasks_list)
        self.router.register("completion/complete", self._handle_completion)

    async def _handle_initialize(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Negotiate a session MCP protocol revision and issue an owner-scoped session."""
        requested = params.get("protocolVersion") if isinstance(params, Mapping) else None
        explicit_header = (
            context.metadata.get("mcp_explicit_protocol_version") if isinstance(context, AgentContext) else None
        )
        if isinstance(requested, str) and requested in SESSION_PROTOCOL_VERSIONS:
            negotiated_version = requested
        elif isinstance(explicit_header, str) and explicit_header in SESSION_PROTOCOL_VERSIONS:
            negotiated_version = explicit_header
        else:
            negotiated_version = MCP_SESSION_PROTOCOL_VERSION

        raw_caps = params.get("capabilities") if isinstance(params, Mapping) else None
        client_caps = dict(raw_caps) if isinstance(raw_caps, Mapping) else {}
        raw_info = params.get("clientInfo") if isinstance(params, Mapping) else None
        client_info = dict(raw_info) if isinstance(raw_info, Mapping) else {}

        try:
            session = await self.session_store.create(
                owner_id=self.caller_owner(context),
                protocol_version=negotiated_version,
                client_capabilities=client_caps,
                client_info=client_info,
                log_level=self.config.default_log_level,
            )
        except SessionLimitExceededError as exc:
            if isinstance(context, AgentContext):
                context.metadata["mcp_http_status"] = 503
            raise JSONRPCException(JSONRPCError(code=SESSION_CAPACITY_EXHAUSTED, message=str(exc))) from exc

        self.stream_broker.open_topic(session.session_id, owner_id=session.owner_id)
        if isinstance(context, AgentContext):
            context.session_id = session.session_id
            context.metadata["mcp_created_session_id"] = session.session_id
            context.metadata["mcp_negotiated_protocol_version"] = session.protocol_version
            context.metadata["mcp_client_capabilities"] = dict(session.client_capabilities)
            context.metadata["mcp_client_info"] = dict(session.client_info)
            context.metadata["mcp_log_level"] = session.log_level

        result: dict[str, Any] = {
            "protocolVersion": negotiated_version,
            "capabilities": self._server_capabilities(protocol_version=negotiated_version),
            "serverInfo": {"name": self.config.server_name, "version": self.config.server_version},
        }
        if self.config.instructions:
            result["instructions"] = self.config.instructions
        return result

    async def _handle_ping(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Respond to session MCP ping liveness probes."""
        _ = (params, context)
        return {}

    async def _handle_logging_set_level(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Validate and persist a session minimum log severity level."""
        level_map: dict[str, MCPLogLevel] = {lvl: lvl for lvl in MCP_LOG_LEVELS}
        raw_level = params.get("level") if isinstance(params, Mapping) else None
        typed_level = level_map.get(raw_level) if isinstance(raw_level, str) else None
        if typed_level is None:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message=f"Invalid log level {raw_level!r}; expected one of {', '.join(MCP_LOG_LEVELS)}",
                )
            )
        if isinstance(context, AgentContext):
            context.metadata["mcp_log_level"] = typed_level
            session_id = context.metadata.get("mcp_session_id") or context.session_id
            if isinstance(session_id, str) and session_id:
                await self.session_store.update(
                    session_id,
                    self.caller_owner(context),
                    log_level=typed_level,
                )
        return {}

    async def _handle_initialized_notif(self, params: Any = None, context: Any = None) -> None:
        """Process notifications/initialized confirmation."""
        return None

    def _client_supports_ui(self, context: AgentContext | None) -> bool:
        if context is None or self._apps_binding is None:
            return False
        version = str(context.metadata.get("mcp_protocol_version", MCP_SESSION_PROTOCOL_VERSION))
        return self._apps_binding.accepts(version, self._client_capabilities(context))

    def _mcp_tool_visible(self, spec: ToolSpec, context: AgentContext | None) -> bool:
        audience = context.metadata.get("mcp_app_audience") if context is not None else None
        return self.registry.mcp_tool_visible(
            spec,
            apps_enabled=self._client_supports_ui(context),
            hide_app_only=self.config.hide_app_only_tools,
            audience=audience if audience in ("host", "model", "app") else "host",
        )

    def _active_tool_bindings(self, context: AgentContext | None) -> tuple[ExtensionBinding, ...]:
        if context is None or not context.metadata.get("mcp_stateless_mode"):
            return ()
        return self._bindings.active_bindings(MCP_PROTOCOL_VERSION, self._client_capabilities(context))

    def _catalog_scopes(self, params: Any, context: AgentContext | None) -> tuple[ExtensionCatalogScope, ...]:
        if context is None or not context.metadata.get("mcp_stateless_mode"):
            return ()
        capabilities = self._client_capabilities(context)
        fields = params if type(params) is dict or isinstance(params, Mapping) else {}
        return tuple(
            scope
            for binding in self._bindings.bindings
            if binding.catalog_scope is not None
            and MCP_PROTOCOL_VERSION in binding.protocol_versions
            and (scope := binding.catalog_scope(fields, context, binding.accepts(MCP_PROTOCOL_VERSION, capabilities)))
            is not None
        )

    @staticmethod
    async def _project_tool_result(
        bindings: tuple[ExtensionBinding, ...], name: str, result: dict[str, Any], caller: AgentContext
    ) -> dict[str, Any]:
        for binding in bindings:
            if binding.project_tool_result is not None:
                projection = binding.project_tool_result(name, result, caller)
                result = await projection if inspect.isawaitable(projection) else projection
        return result

    @property
    def _has_protected_skills(self) -> bool:
        return self._skills_binding is not None and self._skills_binding.has_authorization

    async def _combined_resources(self, context: AgentContext | None) -> list[ResourceEntry]:
        merged: dict[str, ResourceEntry] = {}
        binding = self._skills_binding
        if self.config.skills_enabled and self.skill_catalog is not None:
            caller = context or AgentContext()
            for entry in self.skill_catalog.resource_entries():
                if (
                    binding is None
                    or not binding.has_authorization
                    or await binding.can_read_slug_resource(entry.uri, caller)
                ):
                    merged[entry.uri] = entry
        for entry in self.registry.list_resources():
            merged[entry.uri] = entry
        return [merged[k] for k in sorted(merged.keys())]

    def _combined_resource_templates(self) -> list[ResourceTemplateEntry]:
        merged: dict[str, ResourceTemplateEntry] = {t.uriTemplate: t for t in self.registry.list_resource_templates()}
        skill_template_uri = "skill://{name}/{path}"
        if (
            self.config.skills_enabled
            and self.skill_catalog is not None
            and skill_template_uri not in merged
            and (self._skills_binding is None or not self._skills_binding.has_authorization)
        ):
            merged[skill_template_uri] = ResourceTemplateEntry(
                uriTemplate=skill_template_uri,
                name="skill_file",
                description="Read a file inside a configured skill package",
                mimeType="application/octet-stream",
            )
        return [merged[k] for k in sorted(merged.keys())]

    def _combined_prompts_map(self) -> dict[str, PromptEntry]:
        """Return registry and skill prompts by name, rebuilt only when either catalog changes."""
        generations = (
            self.registry.generation,
            self.skill_catalog.generation if self.skill_catalog is not None else 0,
        )
        stored = self._prompts_map
        if stored is not None and stored[0] == generations:
            return stored[1]
        merged: dict[str, PromptEntry] = {p.name: p for p in self.registry.list_prompts()}
        if (
            self.config.skills_enabled
            and self.skill_catalog is not None
            and self.skill_catalog.expose_as_prompts
            and (self._skills_binding is None or not self._skills_binding.has_authorization)
        ):
            for skill in self.skill_catalog.list_skills():
                if skill.name in merged:
                    continue

                def _skill_getter(_body: str = skill.body, **_: Any) -> list[PromptMessage]:
                    return [PromptMessage(role="user", content=TextContent(text=_body))]

                merged[skill.name] = PromptEntry(
                    name=skill.name,
                    description=skill.description,
                    arguments=(),
                    getter=_skill_getter,
                )
        self._prompts_map = (generations, merged)
        return merged

    @staticmethod
    def _serialize_resource_entry(entry: ResourceEntry) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "uri": entry.uri,
            "name": entry.name,
            "description": entry.description,
            "mimeType": entry.mimeType,
        }
        if entry.title:
            payload["title"] = entry.title
        if entry.icons:
            payload["icons"] = [icon.to_mcp_dict() for icon in entry.icons]
        if entry.meta:
            payload["_meta"] = dict(entry.meta)
        return payload

    @staticmethod
    def _serialize_template_entry(entry: ResourceTemplateEntry) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "uriTemplate": entry.uriTemplate,
            "name": entry.name,
            "description": entry.description,
            "mimeType": entry.mimeType,
        }
        if entry.title:
            payload["title"] = entry.title
        if entry.icons:
            payload["icons"] = [icon.to_mcp_dict() for icon in entry.icons]
        if entry.meta:
            payload["_meta"] = dict(entry.meta)
        return payload

    @staticmethod
    def _is_binary_mime(mime_type: str) -> bool:
        normalized = mime_type.split(";", 1)[0].strip().lower()
        if normalized == "image/svg+xml":
            return False
        if normalized.startswith(("image/", "audio/", "video/", "font/")):
            return True
        return normalized in {"application/octet-stream", "application/pdf", "application/zip", "application/wasm"}

    async def _handle_discover(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Return server capability manifest and registered count summaries."""
        resolved_ctx = context if isinstance(context, AgentContext) else current_agent_context()
        proto_version = (
            str(resolved_ctx.metadata.get("mcp_protocol_version", MCP_PROTOCOL_VERSION))
            if resolved_ctx is not None
            else MCP_PROTOCOL_VERSION
        )
        if resolved_ctx is not None and resolved_ctx.metadata.get("mcp_stateless_mode"):
            payload: dict[str, Any] = {
                "supportedVersions": list(SUPPORTED_PROTOCOL_VERSIONS),
                "capabilities": self._server_capabilities(protocol_version=proto_version),
            }
            if self.config.instructions:
                payload["instructions"] = self.config.instructions
            return self._with_meta("server/discover", payload, cacheable=True, context=resolved_ctx)
        tools_list = self.registry.list_specs(exposure="mcp")
        resources_list = await self._combined_resources(resolved_ctx)
        prompts_list = self._combined_prompts_map()
        skills_list = await self._slug_skills(resolved_ctx)
        return self._with_meta(
            "server/discover",
            {
                "protocolVersion": proto_version,
                "serverInfo": {"name": self.config.server_name, "version": self.config.server_version},
                "instructions": self.config.instructions,
                "capabilities": self._server_capabilities(protocol_version=proto_version),
                "counts": {
                    "tools": len(tools_list) if self.config.tools_enabled else 0,
                    "resources": len(resources_list) if self.config.resources_enabled else 0,
                    "prompts": len(prompts_list) if self.config.prompts_enabled else 0,
                    "skills": len(skills_list) if self.config.skills_enabled else 0,
                },
            },
            cacheable=True,
            context=resolved_ctx,
        )

    async def _handle_tools_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List registered tools with JSON-RPC cursor pagination and visibility filtering."""
        resolved_ctx = context if isinstance(context, AgentContext) else current_agent_context()
        cursor = params.get("cursor") if isinstance(params, Mapping) else None
        specs = self.registry.list_specs(exposure="mcp")
        scopes = self._catalog_scopes(params, resolved_ctx)
        specs = [
            spec
            for spec in specs
            if self._mcp_tool_visible(spec, resolved_ctx) and all(spec.name in scope.tools for scope in scopes)
        ]
        page = paginate_sequence(specs, cursor=cursor, page_size=50)
        supported_ui = self._client_supports_ui(resolved_ctx)
        bindings = self._active_tool_bindings(resolved_ctx)
        tool_dicts: list[dict[str, Any]] = []
        for spec in page.items:
            item = self.registry.project_mcp_tool(spec, apps_enabled=supported_ui)
            if scopes or bindings:
                item = dict(item)
            for scoped in scopes:
                if (description := scoped.tools.get(spec.name)) is not None:
                    item["description"] = description
            if resolved_ctx is not None:
                for binding in bindings:
                    if binding.project_tool is not None:
                        item = binding.project_tool(item, resolved_ctx)
            tool_dicts.append(item)

        res: dict[str, Any] = {"tools": tool_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("tools/list", res, cacheable=True, context=resolved_ctx)

    async def _route_tools_call(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Run ``tools/call`` for the router, whose caller stamps stateless results once."""
        return await self._handle_tools_call(params, context=context, defer_stateless_meta=True)

    async def _handle_tools_call(
        self,
        params: Any = None,
        context: Any = None,
        *,
        exposure: ToolExposure = "mcp",
        defer_stateless_meta: bool = False,
    ) -> dict[str, Any]:
        """Execute a tool invocation with parameter validation and structured outputs.

        Args:
            params: ``tools/call`` parameters.
            context: Caller context; the bound context when omitted.
            exposure: Surface the tool must be exposed on.
            defer_stateless_meta: Leave a stateless result unstamped because the caller,
                ``_dispatch_request``, stamps every stateless result with ``_with_meta``.

        Returns:
            The ``tools/call`` result.
        """
        if not (type(params) is dict or isinstance(params, Mapping)) or "name" not in params:
            msg = "Missing required 'name' in tools/call parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        tool_name = str(params["name"])
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            arguments = {}

        target_tool = self.registry.get_tool(tool_name)
        spec = self.registry.get_spec(tool_name)
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        scopes = self._catalog_scopes(params, caller) if exposure == "mcp" else ()
        if (
            target_tool is None
            or spec is None
            or exposure not in spec.exposure
            or (exposure == "mcp" and not self._mcp_tool_visible(spec, caller))
            or (scopes and any(tool_name not in scope.tools for scope in scopes))
        ):
            msg = f"Unknown tool: {tool_name}"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        try:
            await target_tool.authorize(caller)
        except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
            self._raise_guard_error(tool_name, exc)

        stateless = caller is not None and bool(caller.metadata.get("mcp_stateless_mode"))
        active_bindings = self._active_tool_bindings(caller) if exposure == "mcp" else ()
        for binding in active_bindings:
            if binding.before_tool_call is not None and caller is not None:
                updated = binding.before_tool_call(tool_name, arguments, caller)
                if inspect.isawaitable(updated):
                    updated = await updated
                if updated is not None:
                    arguments = dict(updated)
        meta = params.get("_meta", {})
        call_id = str(params.get("callId", "call_0"))

        consumed_request_state = False
        allow_background = True
        allow_continuation = True
        if caller is not None and exposure == "mcp":
            for binding in self._bindings.bindings:
                if binding.prepare_tool_call is None or MCP_PROTOCOL_VERSION not in binding.protocol_versions:
                    continue
                preparation = binding.prepare_tool_call(
                    tool_name, arguments, params, caller, binding in active_bindings
                )
                step = await preparation if inspect.isawaitable(preparation) else preparation
                if step is None:
                    continue
                if step.result is not None:
                    return step.result
                consumed_request_state |= step.consumed_request_state
                allow_background &= step.allow_background
                allow_continuation &= step.allow_continuation

        resumed_continuation: MCPStepContinuation | None = None
        confirmed_via_continuation = False
        if not consumed_request_state:
            continuation_outcome = self._consume_continuation("tools/call", params, caller)
            if isinstance(continuation_outcome, dict):
                return continuation_outcome
            if isinstance(continuation_outcome, MCPStepContinuation):
                if self._is_confirmation_continuation(continuation_outcome):
                    self._verify_confirmation_continuation(continuation_outcome, tool_name, arguments, caller)
                    confirmed_via_continuation = True
                else:
                    resumed_continuation = continuation_outcome

        confirmed = confirmed_via_continuation
        if not confirmed_via_continuation and resumed_continuation is None:
            confirmed = await target_tool.should_confirm(arguments, caller)
            if confirmed and not self._consume_confirmation(tool_name, arguments, meta, caller):
                has_explicit_token = isinstance(meta, Mapping) and CONFIRMATION_TOKEN_META_KEY in meta
                if has_explicit_token or not self._client_supports_form_elicitation(caller):
                    self._raise_confirmation_required(tool_name, call_id, arguments, caller)
                elif stateless or not self._has_stateful_request_channel(caller):
                    if not allow_continuation:
                        self._raise_confirmation_required(tool_name, call_id, arguments, caller)
                    else:
                        return self._issue_confirmation_continuation("tools/call", params, caller, tool_name, arguments)
                else:
                    await self._request_stateful_confirmation(
                        tool_name,
                        arguments,
                        caller,
                        timeout_s=self.config.confirmation_timeout_seconds,
                    )

        task_caller = self._context_with_continuation(caller, None, confirmed=confirmed)
        if stateless and caller is not None and allow_background and self.config.task_promoter is not None:
            task_binding = self._bindings.binding_for_method("tasks/get", MCP_PROTOCOL_VERSION)
            if task_binding is not None and task_binding.format_task is not None:
                promote = self.config.task_promoter(spec, arguments, caller)
                selected = await promote if inspect.isawaitable(promote) else promote
                if selected and task_binding in active_bindings:
                    task = await self.start_tool_task(target_tool, arguments, task_caller)
                    return task_binding.format_task(task)
                if selected == "required":
                    raise JSONRPCException(
                        JSONRPCError(
                            code=-32021,
                            message="Tool requires MCP Tasks support",
                            data={"requiredCapabilities": {"extensions": {task_binding.identifier: {}}}},
                        )
                    )
        elif (
            not stateless
            and self._session_tasks_admitted(caller)
            and isinstance(meta, dict)
            and meta.get("io.modelcontextprotocol/task")
        ):
            task = await self.start_tool_task(target_tool, arguments, task_caller)
            return self._with_meta(
                "tools/call",
                {"task": {"taskId": task.task_id, "status": task.status, "pollInterval": task.poll_interval_ms}},
            )

        exec_ctx = self._context_with_continuation(caller, resumed_continuation, confirmed=confirmed)
        with self.telemetry.span_tool(tool_name, call_id):
            try:
                raw_result = await self._invoke_with_context(
                    target_tool.call, exec_ctx, caller, arguments, context=exec_ctx
                )
                rounds = 0
                while isinstance(raw_result, MCPInputRequired):
                    if not allow_continuation:
                        raise JSONRPCException(
                            JSONRPCError(code=INVALID_PARAMS, message="This tool cannot issue a follow-up request")
                        )
                    if not stateless and self._has_stateful_request_channel(caller) and raw_result.input_requests:
                        rounds += 1
                        if rounds > _MAX_STATEFUL_INPUT_ROUNDS:
                            raise JSONRPCException(
                                JSONRPCError(
                                    code=INTERNAL_ERROR,
                                    message="Exceeded maximum stateful MCP input request rounds",
                                )
                            )
                        fulfilled = await self._fulfill_stateful_input_requests(
                            caller,
                            raw_result,
                            timeout_s=self.config.confirmation_timeout_seconds,
                        )
                        exec_ctx = self._context_with_continuation(caller, fulfilled, confirmed=confirmed)
                        raw_result = await self._invoke_with_context(
                            target_tool.call, exec_ctx, caller, arguments, context=exec_ctx
                        )
                        continue
                    return self._issue_continuation("tools/call", params, caller, raw_result)
                result = self._format_tool_output(raw_result, is_error=False)
                output_schema = target_tool.output_schema
                if (
                    isinstance(output_schema, Mapping)
                    and output_schema.get("type") == "object"
                    and not result.get("isError")
                    and not isinstance(
                        raw_result,
                        (ToolCallOutput, TextContent, BlobContent, ResourceLinkContent, EmbeddedResourceContent),
                    )
                    and not isinstance(result.get("structuredContent"), dict)
                ):
                    result = {
                        "content": [
                            {
                                "type": "text",
                                "text": f"Tool '{tool_name}' output does not match declared object outputSchema",
                            }
                        ],
                        "isError": True,
                    }
                if caller is not None and active_bindings:
                    result = await self._project_tool_result(active_bindings, tool_name, result, caller)
                if defer_stateless_meta and stateless:
                    return result
                return self._with_meta("tools/call", result)
            except JSONRPCException:
                raise
            except ToolArgumentError as exc:
                msg = f"Invalid arguments for tool '{tool_name}': {exc.message}"
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message=msg, data={"pointer": exc.pointer})
                ) from exc
            except (PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                self._raise_guard_error(tool_name, exc)
            except Exception:
                logger.exception("Tool '%s' execution raised exception", tool_name)
                return self._with_meta(
                    "tools/call",
                    {
                        "content": [{"type": "text", "text": "Tool execution failed"}],
                        "isError": True,
                    },
                )

    async def start_tool_task(
        self,
        tool: Tool,
        arguments: dict[str, Any],
        context: AgentContext | None,
    ) -> TaskRecord:
        """Schedule a tool that the calling operation has already authorized."""
        owner_id = self.caller_owner(context)
        task_context = (context or AgentContext()).fork()
        session_id = task_context.metadata.get("mcp_session_id")
        task = await self.task_store.create(
            tool_name=tool.name,
            owner_id=owner_id,
            notification_session=session_id if isinstance(session_id, str) else None,
        )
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
                await self.task_store.fail(
                    task.task_id, {"code": INTERNAL_ERROR, "message": "Task could not be scheduled"}
                )
                raise
        else:
            background = asyncio.create_task(self._run_task_tool(task.task_id, tool, arguments, task_context))
            self._task_runs[task.task_id] = (background, task_context)
            background.add_done_callback(lambda _: self._task_runs.pop(task.task_id, None))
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

    async def _run_task_tool(
        self,
        task_id: str,
        tool: Tool,
        arguments: dict[str, Any],
        context: AgentContext,
    ) -> None:
        token = bind_agent_context(context)
        try:
            with contextlib.suppress(TaskLookupError):
                try:
                    result = await tool.call(arguments, context=context)
                    output = self._format_tool_output(result)
                    bindings = self._active_tool_bindings(context)
                    if bindings:
                        output = await self._project_tool_result(bindings, tool.name, output, context)
                except JSONRPCException as exc:
                    await self.task_store.fail(task_id, exc.error.to_dict())
                except ToolArgumentError:
                    await self.task_store.fail(task_id, {"code": INVALID_PARAMS, "message": "Invalid tool arguments"})
                except (asyncio.CancelledError, TaskLookupError):
                    raise
                except Exception as exc:
                    logger.warning("MCP task tool execution failed: %s", type(exc).__name__)
                    output = self._format_tool_output("Tool execution failed", is_error=True)
                    await self.task_store.complete(task_id, output)
                else:
                    await self.task_store.complete(task_id, output)
        finally:
            reset_agent_context(token)

    @staticmethod
    def _context_with_continuation(
        context: AgentContext | None,
        continuation: MCPStepContinuation | None,
        *,
        confirmed: bool = False,
    ) -> AgentContext | None:
        """Return a request-local context copy carrying call state without mutating ``context``.

        The copy holds ``continuation`` under ``CONTINUATION_CONTEXT_KEY`` when one is resumed and
        ``CONFIRMATION_CONTEXT_KEY`` when ``confirmed`` is True, so a handler can tell that the
        call was already confirmed and skip a second confirmation round.
        """
        if context is None or (continuation is None and not confirmed):
            return context
        forked = context.fork()
        if continuation is not None:
            forked.metadata[CONTINUATION_CONTEXT_KEY] = continuation
        if confirmed:
            forked.metadata[CONFIRMATION_CONTEXT_KEY] = True
        return forked

    async def _invoke_with_context(
        self,
        fn: Callable[..., Any],
        exec_ctx: AgentContext | None,
        caller: AgentContext | None,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Invoke a resource reader or prompt getter with ``exec_ctx`` bound as the active context."""
        if exec_ctx is not None and exec_ctx is not caller:
            token = bind_agent_context(exec_ctx)
            try:
                value = fn(*args, **kwargs)
                if inspect.isawaitable(value):
                    value = await value
                return value
            finally:
                reset_agent_context(token)
        value = fn(*args, **kwargs)
        if inspect.isawaitable(value):
            value = await value
        return value

    def _get_continuation_manager(self, *, create_ephemeral: bool = False) -> MRTRManager | None:
        if self.config.continuation is not None:
            return self.config.continuation
        if not create_ephemeral:
            return self._ephemeral_continuation
        if self._ephemeral_continuation is None:
            logger.warning(
                "Using process-local ephemeral MCP continuation manager; multi-worker deployments "
                "require MCPConfig.continuation with a shared key and store"
            )
            self._ephemeral_continuation = MRTRManager()
        return self._ephemeral_continuation

    def _client_supports_form_elicitation(self, context: AgentContext | None) -> bool:
        if context is None:
            return False
        support = self._client_capabilities(context).get("elicitation")
        if not isinstance(support, Mapping):
            return False
        return "form" in support or not support

    def _has_stateful_request_channel(self, context: AgentContext | None) -> bool:
        if context is None:
            return False
        if callable(context.metadata.get("mcp_server_request_sender")):
            return True
        session_id = context.metadata.get("mcp_session_id") or context.session_id
        if not isinstance(session_id, str) or not session_id:
            return False
        has_subscribers = getattr(self.stream_broker, "has_subscribers", None)
        if callable(has_subscribers):
            return bool(has_subscribers(session_id))
        return False

    @staticmethod
    def _arguments_digest(arguments: Mapping[str, Any]) -> str:
        raw = encode_json_sorted(dict(arguments))
        return hashlib.sha256(raw if isinstance(raw, bytes) else raw.encode("utf-8")).hexdigest()

    @staticmethod
    def _build_confirmation_input_request(tool_name: str, arguments: Mapping[str, Any]) -> MCPInputRequest:
        summary = f"Confirm execution of tool '{tool_name}'"
        if arguments:
            encoded_args = encode_json_sorted(dict(arguments))
            args_text = encoded_args.decode("utf-8") if isinstance(encoded_args, bytes) else str(encoded_args)
            summary = f"{summary} with arguments {args_text}"
        return MCPInputRequest(
            method="elicitation/create",
            params={
                "mode": "form",
                "message": summary,
                "requestedSchema": {
                    "type": "object",
                    "properties": {
                        "confirm": {
                            "type": "boolean",
                            "title": "Confirm execution",
                            "description": f"Approve running '{tool_name}'",
                        }
                    },
                    "required": ["confirm"],
                },
            },
        )

    @staticmethod
    def _is_confirmation_continuation(continuation: MCPStepContinuation) -> bool:
        return isinstance(continuation.state, Mapping) and _CONFIRMATION_STATE_KEY in continuation.state

    def _issue_confirmation_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
        tool_name: str,
        arguments: Mapping[str, Any],
    ) -> dict[str, Any]:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        manager = self._get_continuation_manager(create_ephemeral=True)
        assert manager is not None
        required = MCPInputRequired(
            input_requests={_CONFIRMATION_INPUT_KEY: self._build_confirmation_input_request(tool_name, arguments)},
            state={
                _CONFIRMATION_STATE_KEY: {
                    "tool": tool_name,
                    "arguments_digest": self._arguments_digest(arguments),
                    "owner": self.caller_owner(context),
                }
            },
        )
        return manager.issue(method, params, context, self._client_capabilities(context), required)

    def _verify_confirmation_continuation(
        self,
        continuation: MCPStepContinuation,
        tool_name: str,
        arguments: Mapping[str, Any],
        context: AgentContext | None,
    ) -> None:
        raw_state = continuation.state.get(_CONFIRMATION_STATE_KEY) if isinstance(continuation.state, Mapping) else None
        if (
            not isinstance(raw_state, Mapping)
            or raw_state.get("tool") != tool_name
            or raw_state.get("arguments_digest") != self._arguments_digest(arguments)
            or raw_state.get("owner") != self.caller_owner(context)
        ):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="MCP requestState is invalid, expired, or already used")
            )
        response = continuation.input_responses.get(_CONFIRMATION_INPUT_KEY)
        self._assert_confirmation_accepted(tool_name, response)

    @staticmethod
    def _assert_confirmation_accepted(tool_name: str, response: Any) -> None:
        action = response.get("action") if isinstance(response, Mapping) else None
        content = response.get("content") if isinstance(response, Mapping) else None
        confirmed = isinstance(content, Mapping) and content.get("confirm") is True
        if action == "accept" and confirmed:
            return
        reason_action = "decline" if action == "accept" else str(action or "decline")
        raise JSONRPCException(
            JSONRPCError(
                code=CONFIRMATION_REQUIRED,
                message=f"Tool '{tool_name}' confirmation was {reason_action}",
                data={"tool": tool_name, "action": reason_action},
            )
        )

    async def _request_stateful_confirmation(
        self,
        tool_name: str,
        arguments: Mapping[str, Any],
        context: AgentContext | None,
        *,
        timeout_s: float | None = None,
    ) -> None:
        if context is None:
            raise JSONRPCException(
                JSONRPCError(code=CONFIRMATION_REQUIRED, message=f"Tool '{tool_name}' requires confirmation")
            )
        confirm_request = self._build_confirmation_input_request(tool_name, arguments)
        _check_request(confirm_request, self._client_capabilities(context))
        raw_response = await self._send_server_request(
            context,
            method=confirm_request.method,
            params=confirm_request.params or {},
            timeout_s=timeout_s,
        )
        validated = _check_response(confirm_request, raw_response)
        self._assert_confirmation_accepted(tool_name, validated)

    async def _fulfill_stateful_input_requests(
        self,
        context: AgentContext | None,
        requested: MCPInputRequired,
        *,
        timeout_s: float | None = None,
    ) -> MCPStepContinuation:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        capabilities = self._client_capabilities(context)
        for input_req in requested.input_requests.values():
            _check_request(input_req, capabilities)
        received = dict(requested.received_responses)
        for name, input_req in requested.input_requests.items():
            raw_response = await self._send_server_request(
                context,
                method=input_req.method,
                params=input_req.params,
                timeout_s=timeout_s,
            )
            received[name] = _check_response(input_req, raw_response)
        return MCPStepContinuation(state=requested.state, input_responses=received)

    async def _send_server_request(
        self,
        context: AgentContext,
        *,
        method: str,
        params: Mapping[str, Any] | None = None,
        timeout_s: float | None = None,
    ) -> Any:
        """Send a server-initiated JSON-RPC request and await the client's correlated response."""
        session_id = context.metadata.get("mcp_session_id") or context.session_id
        if not isinstance(session_id, str) or not session_id:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Server-initiated MCP requests require an active session")
            )
        server_req_id = f"srv-{next(self._server_request_counter)}-{secrets.token_hex(4)}"
        try:
            running_loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        pending = _PendingServerRequest(owner_id=self.caller_owner(context), loop=running_loop)
        key: tuple[str, str | int] = (session_id, server_req_id)
        with self._pending_server_requests_lock:
            self._pending_server_requests[key] = pending

        rpc_request: dict[str, Any] = {"jsonrpc": "2.0", "id": server_req_id, "method": method}
        if params is not None:
            rpc_request["params"] = dict(params)
        encoded = encode_json_bytes(rpc_request)

        raw_timeout = context.metadata.get("mcp_server_request_timeout_s")
        effective_timeout = (
            float(raw_timeout)
            if isinstance(raw_timeout, (int, float)) and raw_timeout > 0
            else (
                float(timeout_s)
                if isinstance(timeout_s, (int, float)) and timeout_s > 0
                else _DEFAULT_SERVER_REQUEST_TIMEOUT_S
            )
        )
        try:
            sender = context.metadata.get("mcp_server_request_sender")
            if callable(sender):
                outcome = sender(encoded)
                if inspect.isawaitable(outcome):
                    await outcome
            else:
                self.stream_broker.publish(session_id, self._make_sse_frame(rpc_request))
            with anyio.fail_after(effective_timeout):
                await pending.event.wait()
        except TimeoutError as exc:
            raise JSONRPCException(
                JSONRPCError(
                    code=INTERNAL_ERROR,
                    message=f"Timed out waiting for client response to {method}",
                )
            ) from exc
        finally:
            with self._pending_server_requests_lock:
                self._pending_server_requests.pop(key, None)

        if pending.error is not None:
            code = pending.error.get("code")
            err_code = code if isinstance(code, int) and not isinstance(code, bool) else INTERNAL_ERROR
            err_msg = str(pending.error.get("message") or f"Client rejected {method}")
            raise JSONRPCException(JSONRPCError(code=err_code, message=err_msg, data=pending.error.get("data")))
        return pending.result

    def _consume_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
    ) -> MCPStepContinuation | dict[str, Any] | None:
        if "requestState" not in params and "inputResponses" not in params:
            return None
        manager = self._get_continuation_manager(create_ephemeral=False)
        if context is None or manager is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        continuation = manager.consume(method, params, context, self._client_capabilities(context))
        if isinstance(continuation, MCPInputRequired):
            return self._issue_continuation(method, params, context, continuation)
        return continuation

    def _issue_continuation(
        self,
        method: str,
        params: Mapping[str, Any],
        context: AgentContext | None,
        requested: MCPInputRequired,
    ) -> dict[str, Any]:
        if context is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="MCP continuation is not available"))
        manager = self._get_continuation_manager(create_ephemeral=True)
        assert manager is not None
        return manager.issue(method, params, context, self._client_capabilities(context), requested)

    def _check_raw_content_blob_size(self, block: Mapping[str, Any]) -> None:
        block_type = block.get("type")
        if block_type in ("image", "audio"):
            data = block.get("data")
            if isinstance(data, str):
                _validate_base64_blob_size(data, self.config.max_blob_bytes)
        elif block_type == "resource":
            resource = block.get("resource")
            if isinstance(resource, Mapping):
                blob = resource.get("blob")
                if isinstance(blob, str):
                    _validate_base64_blob_size(blob, self.config.max_blob_bytes)

    def _format_content(self, content: ContentBlock) -> dict[str, Any]:
        if isinstance(content, TextContent):
            return {"type": "text", "text": content.text}
        if isinstance(content, BlobContent):
            _validate_base64_blob_size(content.data, self.config.max_blob_bytes)
            return {"type": content.type, "data": content.data, "mimeType": content.mimeType}
        if isinstance(content, EmbeddedResourceContent):
            if content.blob is not None:
                _validate_base64_blob_size(content.blob, self.config.max_blob_bytes)
            return content.to_mcp_dict()
        link = {"type": "resource_link", "uri": content.uri, "name": content.name or content.uri}
        if content.description is not None:
            link["description"] = content.description
        return link

    @staticmethod
    def _is_raw_content_block(value: Mapping[str, Any]) -> bool:
        block_type = value.get("type")
        return isinstance(block_type, str) and block_type in _MCP_CONTENT_BLOCK_TYPES

    def _format_tool_output(self, raw_result: Any, is_error: bool = False) -> dict[str, Any]:
        """Format arbitrary Python tool return values into MCP ToolCallOutput dictionaries."""
        result_type = type(raw_result)
        if result_type is str:
            return {"content": [{"type": "text", "text": raw_result}], "isError": is_error}
        if result_type is dict:
            if self._is_raw_content_block(raw_result):
                self._check_raw_content_blob_size(raw_result)
            payload_dict: dict[str, Any] = {
                "content": [{"type": "text", "text": encode_json_bytes(raw_result).decode("utf-8")}],
                "isError": is_error,
            }
            if not is_error and not self._is_raw_content_block(raw_result):
                payload_dict["structuredContent"] = raw_result
            return payload_dict
        content: list[dict[str, Any]] = []
        structured: dict[str, Any] | None = None

        if isinstance(raw_result, ToolCallOutput):
            effective_error = bool(raw_result.isError or is_error)
            output: dict[str, Any] = {
                "content": [self._format_content(entry) for entry in raw_result.content],
                "isError": effective_error,
            }
            if (
                not effective_error
                and raw_result.structuredContent is not None
                and not (
                    isinstance(raw_result.structuredContent, Mapping)
                    and self._is_raw_content_block(raw_result.structuredContent)
                )
            ):
                output["structuredContent"] = raw_result.structuredContent
            return output

        if isinstance(raw_result, (TextContent, BlobContent, ResourceLinkContent, EmbeddedResourceContent)):
            return {"content": [self._format_content(raw_result)], "isError": is_error}

        if isinstance(raw_result, msgspec.Struct):
            encoded = encode_json_bytes(raw_result)
            structured = decode_json(encoded)
            content.append({"type": "text", "text": encoded.decode("utf-8")})
        elif dataclasses.is_dataclass(raw_result) and not isinstance(raw_result, type):
            structured = dataclasses.asdict(raw_result)
            content.append({"type": "text", "text": encode_json_bytes(structured).decode("utf-8")})
        elif isinstance(raw_result, dict):
            structured = raw_result
            content.append({"type": "text", "text": encode_json_bytes(raw_result).decode("utf-8")})
        elif isinstance(raw_result, (str, int, float, bool)):
            content.append({"type": "text", "text": str(raw_result)})
        elif raw_result is None:
            content.append({"type": "text", "text": ""})
        else:
            content.append({"type": "text", "text": str(raw_result)})

        payload: dict[str, Any] = {"content": content, "isError": is_error}
        if not is_error and isinstance(structured, dict) and not self._is_raw_content_block(structured):
            payload["structuredContent"] = structured
        return payload

    async def _handle_resources_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List registered static resources and projected skill entries with cursor pagination."""
        cursor = params.get("cursor") if isinstance(params, Mapping) else None
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        if caller is not None and caller.metadata.get("mcp_stateless_mode"):
            combined = {
                entry.uri: entry
                for entry in (
                    await self._skills_binding.resource_entries(caller) if self._skills_binding is not None else []
                )
            }
            combined.update({entry.uri: entry for entry in self.registry.list_resources()})
            resources = [combined[uri] for uri in sorted(combined)]
        else:
            resources = await self._combined_resources(caller)
        scopes = self._catalog_scopes(params, caller)
        if scopes:
            resources = [entry for entry in resources if all(entry.uri in scope.resources for scope in scopes)]
        page = paginate_sequence(resources, cursor=cursor, page_size=50)

        res_dicts = [self._serialize_resource_entry(r) for r in page.items]

        res: dict[str, Any] = {"resources": res_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("resources/list", res, cacheable=True, context=context)

    async def _handle_resources_read(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Read content of a static resource or matched template or skill."""
        if not isinstance(params, Mapping) or "uri" not in params:
            msg = "Missing required 'uri' in resources/read parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        uri = str(params["uri"])
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        if any(uri not in scope.resources for scope in self._catalog_scopes(params, caller)):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Resource is unavailable"))
        if uri.startswith("skill://") and caller is not None and caller.metadata.get("mcp_stateless_mode"):
            if self._skills_binding is None:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resources are not available"))
            return await self._skills_binding.read_resource(params, caller)

        if uri.startswith("skill://") and self.config.skills_enabled and self.skill_catalog is not None:
            binding = self._skills_binding
            if (
                binding is not None
                and binding.has_authorization
                and not await binding.can_read_slug_resource(uri, caller or AgentContext())
            ):
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resource is unavailable"))
            try:
                descriptor = self.skill_catalog.get_file_descriptor(uri)
                file_bytes = await self.skill_catalog.read_file(uri)
                mime_type = "text/markdown"
                content_meta: dict[str, Any] | None = None
                if descriptor is not None:
                    skill_obj, skill_file, subpath = descriptor
                    if skill_file is not None:
                        mime_type = skill_file.mime_type
                    else:
                        guessed, _ = mimetypes.guess_type(uri)
                        mime_type = guessed or "text/markdown"
                    if subpath == SKILL_FILE_NAME and skill_obj.meta:
                        content_meta = dict(skill_obj.meta)
                else:
                    guessed, _ = mimetypes.guess_type(uri)
                    mime_type = guessed or "text/markdown"
                content_item: dict[str, Any] = {"uri": uri, "mimeType": mime_type}
                try:
                    if self._is_binary_mime(mime_type):
                        raise UnicodeDecodeError("binary", b"", 0, 1, "binary media type")
                    content_item["text"] = file_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
                if content_meta:
                    content_item["_meta"] = content_meta
                return self._with_meta("resources/read", {"contents": [content_item]}, context=context)
            except (SkillAccessError, SkillIntegrityError, KeyError, FileNotFoundError) as exc:
                msg = f"Failed to read skill resource '{uri}': {exc}"
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg)) from exc
            except Exception as exc:
                logger.exception("Unexpected error reading skill resource '%s'", uri)
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Failed to read skill resource")
                ) from exc

        with self.telemetry.span_resource(uri):
            stateless = caller is not None and bool(caller.metadata.get("mcp_stateless_mode"))
            res_entry = self.registry.get_resource(uri)
            if res_entry is not None:
                resumed = self._consume_continuation("resources/read", params, caller)
                if isinstance(resumed, dict):
                    return resumed
                exec_ctx = self._context_with_continuation(
                    caller, resumed if isinstance(resumed, MCPStepContinuation) else None
                )
                res_val: Any = ""
                if res_entry.reader is not None:
                    res_val = await self._invoke_with_context(res_entry.reader, exec_ctx, caller)
                    rounds = 0
                    while isinstance(res_val, MCPInputRequired):
                        if not stateless and self._has_stateful_request_channel(caller) and res_val.input_requests:
                            rounds += 1
                            if rounds > _MAX_STATEFUL_INPUT_ROUNDS:
                                raise JSONRPCException(
                                    JSONRPCError(
                                        code=INTERNAL_ERROR,
                                        message="Exceeded maximum stateful MCP input request rounds",
                                    )
                                )
                            fulfilled = await self._fulfill_stateful_input_requests(
                                caller, res_val, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(caller, fulfilled)
                            res_val = await self._invoke_with_context(res_entry.reader, exec_ctx, caller)
                            continue
                        return self._issue_continuation("resources/read", params, caller, res_val)
                item: dict[str, Any] = {
                    "uri": res_entry.uri,
                    "mimeType": res_entry.mimeType,
                    **self._encode_resource_value(res_val),
                }
                if res_entry.meta:
                    item["_meta"] = dict(res_entry.meta)
                return self._with_meta("resources/read", {"contents": [item]}, context=context)

            matched = self.registry.match_resource_template(uri)
            if matched is not None:
                resumed_tmpl = self._consume_continuation("resources/read", params, caller)
                if isinstance(resumed_tmpl, dict):
                    return resumed_tmpl
                exec_ctx = self._context_with_continuation(
                    caller, resumed_tmpl if isinstance(resumed_tmpl, MCPStepContinuation) else None
                )
                tmpl, variables = matched
                res_val = ""
                if tmpl.reader is not None:
                    res_val = await self._invoke_with_context(tmpl.reader, exec_ctx, caller, **variables)
                    rounds = 0
                    while isinstance(res_val, MCPInputRequired):
                        if not stateless and self._has_stateful_request_channel(caller) and res_val.input_requests:
                            rounds += 1
                            if rounds > _MAX_STATEFUL_INPUT_ROUNDS:
                                raise JSONRPCException(
                                    JSONRPCError(
                                        code=INTERNAL_ERROR,
                                        message="Exceeded maximum stateful MCP input request rounds",
                                    )
                                )
                            fulfilled = await self._fulfill_stateful_input_requests(
                                caller, res_val, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(caller, fulfilled)
                            res_val = await self._invoke_with_context(tmpl.reader, exec_ctx, caller, **variables)
                            continue
                        return self._issue_continuation("resources/read", params, caller, res_val)
                tmpl_item: dict[str, Any] = {
                    "uri": uri,
                    "mimeType": tmpl.mimeType,
                    **self._encode_resource_value(res_val),
                }
                if tmpl.meta:
                    tmpl_item["_meta"] = dict(tmpl.meta)
                return self._with_meta("resources/read", {"contents": [tmpl_item]}, context=context)

        msg = f"Resource not found: {uri}"
        raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg, data={"uri": uri}))

    def _encode_resource_value(self, value: Any) -> dict[str, str]:
        if isinstance(value, (bytes, bytearray, memoryview)):
            size = value.nbytes if isinstance(value, memoryview) else len(value)
            if size > self.config.max_blob_bytes:
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Resource binary payload is too large")
                )
            content = value.tobytes() if isinstance(value, memoryview) and not value.contiguous else value
            return {"blob": base64.b64encode(content).decode("ascii")}
        return {"text": value if isinstance(value, str) else str(value)}

    async def _require_initialized_session(self, context: Any) -> tuple[MCPSession, str | None]:
        owner_id = self.caller_owner(context)
        session_id = None
        if isinstance(context, AgentContext):
            raw_sid = context.metadata.get("mcp_session_id") or context.session_id
            if isinstance(raw_sid, str) and raw_sid:
                session_id = raw_sid
        if not session_id:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message="Resource subscriptions require an initialized MCP session",
                )
            )
        session = await self.session_store.get(session_id, owner_id)
        if session is None:
            raise JSONRPCException(
                JSONRPCError(
                    code=INVALID_PARAMS,
                    message="Session not found or expired",
                )
            )
        return session, owner_id

    async def _handle_resources_subscribe(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Subscribe an initialized session to updates for a resolvable, authorized resource URI."""
        session, owner_id = await self._require_initialized_session(context)
        if not isinstance(params, Mapping) or not isinstance(params.get("uri"), str) or not params["uri"]:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'uri' in resources/subscribe parameters")
            )
        uri = str(params["uri"])
        if not self._is_resolvable_resource_uri(uri):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Unknown or unresolvable resource URI: {uri}")
            )
        await self._authorize_subscription(uri, context)
        if uri not in session.subscriptions and len(session.subscriptions) >= self.config.max_subscriptions_per_session:
            raise JSONRPCException(
                JSONRPCError(
                    code=SESSION_CAPACITY_EXHAUSTED,
                    message=f"Maximum resource subscriptions ({self.config.max_subscriptions_per_session}) exceeded for session",
                )
            )
        if uri not in session.subscriptions:
            await self.session_store.update(
                session.session_id,
                owner_id,
                subscriptions=session.subscriptions | {uri},
            )
        if (
            uri.startswith("skill://")
            and isinstance(context, AgentContext)
            and (self._skills_binding is not None and self._skills_binding.has_authorization)
        ):
            now = time.time_ns() // 1_000_000
            if now >= self._session_skill_cleanup_at:
                self._session_skill_subscribers = {
                    key: item for key, item in self._session_skill_subscribers.items() if item[0] > now
                }
                self._session_skill_cleanup_at = now + 60_000
            self._session_skill_subscribers[(session.session_id, uri)] = (session.expires_at_unix_ms, context)
        return {}

    async def _handle_resources_unsubscribe(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Unsubscribe a session from resource updates idempotently."""
        session, owner_id = await self._require_initialized_session(context)
        if not isinstance(params, Mapping) or not isinstance(params.get("uri"), str) or not params["uri"]:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing required 'uri' in resources/unsubscribe parameters")
            )
        uri = str(params["uri"])
        self._session_skill_subscribers.pop((session.session_id, uri), None)
        if uri in session.subscriptions:
            await self.session_store.update(
                session.session_id,
                owner_id,
                subscriptions=session.subscriptions - {uri},
            )
        return {}

    async def _handle_resources_templates_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List registered resource URI templates and skill templates with cursor pagination."""
        cursor = params.get("cursor") if isinstance(params, Mapping) else None
        templates = self._combined_resource_templates()
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        scopes = self._catalog_scopes(params, caller)
        if scopes:
            templates = [entry for entry in templates if all(entry.uriTemplate in scope.resources for scope in scopes)]
        page = paginate_sequence(templates, cursor=cursor, page_size=50)

        tmpl_dicts = [self._serialize_template_entry(t) for t in page.items]

        res: dict[str, Any] = {"resourceTemplates": tmpl_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("resources/templates/list", res, cacheable=True, context=context)

    async def _handle_prompts_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List registered prompt templates and opt-in skill prompts with cursor pagination."""
        cursor = params.get("cursor") if isinstance(params, Mapping) else None
        prompts_map = self._combined_prompts_map()
        prompts = [prompts_map[k] for k in sorted(prompts_map.keys())]
        page = paginate_sequence(prompts, cursor=cursor, page_size=50)

        prompt_dicts: list[dict[str, Any]] = []
        for p in page.items:
            prompt_dicts.append(
                {
                    "name": p.name,
                    "description": p.description,
                    "arguments": [
                        {"name": a.name, "description": a.description, "required": a.required} for a in p.arguments
                    ],
                }
            )

        res: dict[str, Any] = {"prompts": prompt_dicts}
        if page.next_cursor is not None:
            res["nextCursor"] = page.next_cursor
        return self._with_meta("prompts/list", res, cacheable=True, context=context)

    async def _handle_prompts_get(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Retrieve and instantiate an MCP prompt template."""
        if not isinstance(params, Mapping) or "name" not in params:
            msg = "Missing required 'name' in prompts/get parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

        prompt_name = str(params["name"])
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            arguments = {}

        with self.telemetry.span_prompt(prompt_name):
            prompt_entry = self._combined_prompts_map().get(prompt_name)
            if prompt_entry is None:
                msg = f"Prompt not found: {prompt_name}"
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))

            caller = context if isinstance(context, AgentContext) else current_agent_context()
            stateless = caller is not None and bool(caller.metadata.get("mcp_stateless_mode"))
            resumed_prompt = self._consume_continuation("prompts/get", params, caller)
            if isinstance(resumed_prompt, dict):
                return resumed_prompt
            exec_ctx = self._context_with_continuation(
                caller, resumed_prompt if isinstance(resumed_prompt, MCPStepContinuation) else None
            )
            messages: list[dict[str, Any]] = []
            if prompt_entry.getter is not None:
                try:
                    raw_messages = await self._invoke_with_context(prompt_entry.getter, exec_ctx, caller, **arguments)
                    rounds = 0
                    while isinstance(raw_messages, MCPInputRequired):
                        if not stateless and self._has_stateful_request_channel(caller) and raw_messages.input_requests:
                            rounds += 1
                            if rounds > _MAX_STATEFUL_INPUT_ROUNDS:
                                raise JSONRPCException(
                                    JSONRPCError(
                                        code=INTERNAL_ERROR,
                                        message="Exceeded maximum stateful MCP input request rounds",
                                    )
                                )
                            fulfilled = await self._fulfill_stateful_input_requests(
                                caller, raw_messages, timeout_s=self.config.confirmation_timeout_seconds
                            )
                            exec_ctx = self._context_with_continuation(caller, fulfilled)
                            raw_messages = await self._invoke_with_context(
                                prompt_entry.getter, exec_ctx, caller, **arguments
                            )
                            continue
                        return self._issue_continuation("prompts/get", params, caller, raw_messages)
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
                for m in raw_messages:
                    if isinstance(m, PromptMessage):
                        messages.append({"role": m.role, "content": self._format_content(m.content)})
                    elif isinstance(m, dict):
                        msg_content = m.get("content")
                        if isinstance(msg_content, Mapping):
                            self._check_raw_content_blob_size(msg_content)
                        messages.append(m)

            return self._with_meta(
                "prompts/get",
                {
                    "description": prompt_entry.description,
                    "messages": messages,
                },
                context=context,
            )

    async def _slug_skills(
        self,
        context: AgentContext | None,
        *,
        tags: Sequence[str] | None = None,
        query: str | None = None,
    ) -> list[Skill]:
        if not self.config.skills_enabled or self.skill_catalog is None:
            return []
        skills = self.skill_catalog.list_skills(tags=tags, query=query)
        binding = self._skills_binding
        if binding is None or not binding.has_authorization:
            return skills
        caller = context or AgentContext()
        return [skill for skill in skills if await binding.can_view_slug_skill(skill, caller)]

    async def _handle_skills_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List discovered skills from the configured skill catalog with filtering and pagination."""
        if self.skill_catalog is None:
            return self._with_meta("skills/list", {"skills": []}, cacheable=True, context=context)

        cursor: str | None = None
        parsed_tags: list[str] | None = None
        parsed_query: str | None = None
        if isinstance(params, Mapping):
            raw_cursor = params.get("cursor")
            cursor = str(raw_cursor) if raw_cursor is not None else None
            raw_tags = params.get("tags")
            if raw_tags is not None:
                if isinstance(raw_tags, str):
                    parsed_tags = [raw_tags]
                elif isinstance(raw_tags, Sequence) and not isinstance(raw_tags, bytes):
                    parsed_tags = [str(t) for t in raw_tags]
                else:
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Invalid 'tags' parameter in skills/list")
                    )
            raw_query = params.get("query")
            if raw_query is not None:
                if not isinstance(raw_query, str):
                    raise JSONRPCException(
                        JSONRPCError(code=INVALID_PARAMS, message="Invalid 'query' parameter in skills/list")
                    )
                parsed_query = raw_query

        caller = context if isinstance(context, AgentContext) else current_agent_context()
        skills = await self._slug_skills(caller, tags=parsed_tags, query=parsed_query)
        page = paginate_sequence(skills, cursor=cursor, page_size=50)
        skill_items: list[dict[str, Any]] = []
        for s in page.items:
            entry: dict[str, Any] = {
                "name": s.name,
                "description": s.description,
                "files": sorted(s.files.keys()),
                "frontmatter": s.frontmatter,
            }
            if s.title:
                entry["title"] = s.title
            if s.tags:
                entry["tags"] = list(s.tags)
            if s.icons:
                entry["icons"] = [icon.to_mcp_dict() for icon in s.icons]
            if s.meta:
                entry["_meta"] = dict(s.meta)
            skill_items.append(entry)

        payload: dict[str, Any] = {"skills": skill_items}
        if page.next_cursor is not None:
            payload["nextCursor"] = page.next_cursor
        return self._with_meta("skills/list", payload, cacheable=True, context=context)

    async def _handle_skills_get(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Retrieve complete skill package details by name or uri."""
        if not isinstance(params, Mapping):
            msg = "Missing required parameters in skills/get"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        skill_name = params.get("name") or params.get("uri")
        if not skill_name:
            msg = "Missing required 'name' or 'uri' in skills/get parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        if self.skill_catalog is None:
            msg = "Skill catalog not configured"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        skill = self.skill_catalog.get_skill(str(skill_name))
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        binding = self._skills_binding
        if skill is None or (
            binding is not None
            and binding.has_authorization
            and not await binding.can_view_slug_skill(skill, caller or AgentContext())
        ):
            msg = "Skill is unavailable"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        files_summary = {
            k: {"digest": f.digest, "sizeBytes": f.size_bytes, "mimeType": f.mime_type} for k, f in skill.files.items()
        }
        skill_payload: dict[str, Any] = {
            "name": skill.name,
            "description": skill.description,
            "body": skill.body,
            "files": files_summary,
            "frontmatter": skill.frontmatter,
        }
        if skill.title:
            skill_payload["title"] = skill.title
        if skill.tags:
            skill_payload["tags"] = list(skill.tags)
        if skill.icons:
            skill_payload["icons"] = [icon.to_mcp_dict() for icon in skill.icons]
        if skill.meta:
            skill_payload["_meta"] = dict(skill.meta)
        return self._with_meta("skills/get", {"skill": skill_payload}, context=context)

    async def _handle_skills_read_file(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Read a verified file inside a configured skill package (SEP-2640 ``skills/read_file``)."""
        if not isinstance(params, Mapping):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing parameters in skills/read_file"))
        if self.skill_catalog is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill catalog not configured"))

        raw_uri = params.get("uri")
        if raw_uri is not None:
            if (
                not isinstance(raw_uri, str)
                or not raw_uri.startswith(SKILL_URI_PREFIX)
                or _has_invalid_skill_uri_chars(raw_uri)
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid 'uri' parameter in skills/read_file")
                )
            uri = raw_uri
        else:
            raw_name = params.get("name")
            raw_path = params.get("path", SKILL_FILE_NAME)
            if (
                not isinstance(raw_name, str)
                or not raw_name
                or "/" in raw_name
                or _has_invalid_skill_uri_chars(raw_name)
                or contains_control_or_whitespace(raw_name)
                or raw_name in {".", ".."}
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Missing or invalid 'name' in skills/read_file")
                )
            if (
                not isinstance(raw_path, str)
                or not raw_path
                or raw_path.startswith("/")
                or _has_invalid_skill_uri_chars(raw_path)
                or any(seg in {"", ".", ".."} for seg in raw_path.split("/"))
            ):
                raise JSONRPCException(
                    JSONRPCError(code=INVALID_PARAMS, message="Invalid 'path' parameter in skills/read_file")
                )
            uri = f"{SKILL_URI_PREFIX}{raw_name}/{raw_path}"

        caller = context if isinstance(context, AgentContext) else current_agent_context()
        binding = self._skills_binding
        if binding is not None and binding.has_authorization:
            effective_caller = caller or AgentContext()
            allowed = await binding.can_read_slug_resource(uri, effective_caller) or await binding.can_read_resource(
                uri, effective_caller
            )
            if not allowed:
                raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill file is unavailable"))

        if (
            caller is not None
            and caller.metadata.get("mcp_stateless_mode")
            and binding is not None
            and raw_uri
            and await binding.can_read_resource(uri, caller)
        ):
            return await binding.read_resource({"uri": uri}, caller)

        try:
            descriptor = self.skill_catalog.get_file_descriptor(uri)
            file_bytes = await self.skill_catalog.read_file(uri)
        except SkillAccessError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        except (KeyError, OSError, FileNotFoundError) as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill file is unavailable")) from exc
        except Exception as exc:
            logger.exception("Unexpected error reading skill file '%s'", uri)
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill resource read failed")) from exc

        mime_type = "text/markdown"
        content_meta: dict[str, Any] | None = None
        if descriptor is not None:
            skill_obj, skill_file, subpath = descriptor
            if skill_file is not None:
                mime_type = skill_file.mime_type
            else:
                guessed, _ = mimetypes.guess_type(uri)
                mime_type = guessed or "text/markdown"
            if subpath == SKILL_FILE_NAME and skill_obj.meta:
                content_meta = dict(skill_obj.meta)
        else:
            guessed, _ = mimetypes.guess_type(uri)
            mime_type = guessed or "text/markdown"

        content_item: dict[str, Any] = {"uri": uri, "mimeType": mime_type}
        try:
            if self._is_binary_mime(mime_type):
                raise UnicodeDecodeError("binary", b"", 0, 1, "binary media type")
            content_item["text"] = file_bytes.decode("utf-8")
        except UnicodeDecodeError:
            content_item["blob"] = base64.b64encode(file_bytes).decode("ascii")
        if content_meta:
            content_item["_meta"] = content_meta
        return self._with_meta("skills/read_file", {"contents": [content_item]}, context=context)

    async def _handle_resources_directory_read(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Read directory listing for a skill package URI."""
        if not isinstance(params, Mapping) or "uri" not in params:
            msg = "Missing required 'uri' in resources/directory/read parameters"
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=msg))
        if self.skill_catalog is None:
            return self._with_meta("resources/directory/read", {"files": []}, context=context)
        uri = str(params["uri"])
        caller = context if isinstance(context, AgentContext) else current_agent_context()
        binding = self._skills_binding
        if (
            binding is not None
            and binding.has_authorization
            and not await binding.can_read_slug_resource(uri, caller or AgentContext())
        ):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Skill directory is unavailable"))
        try:
            files = self.skill_catalog.read_directory(uri)
        except SkillAccessError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc
        return self._with_meta("resources/directory/read", {"files": files}, context=context)

    def caller_owner(self, context: Any) -> str | None:
        if context is not None and getattr(context, "identity", None) is not None:
            key = context.identity.owner_key()
            return str(key) if key is not None else None
        return None

    def _consume_confirmation(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        meta: Any,
        context: Any,
    ) -> bool:
        """Return True when the confirmation gate holds an approval for this tool, caller, and arguments.

        The gate is consulted on every call that needs confirmation, with the ``_meta`` ticket token
        when one is present and ``None`` otherwise, so a ``ConfirmationGate`` subclass that reads
        approvals from the tool arguments is honored before any elicitation round starts.
        """
        token = meta.get(CONFIRMATION_TOKEN_META_KEY) if isinstance(meta, Mapping) else None
        return self.confirmation_gate.consume_call_approval(
            token if isinstance(token, str) else None,
            tool_name=tool_name,
            arguments=arguments,
            owner_id=self.caller_owner(context),
        )

    def _raise_confirmation_required(
        self,
        tool_name: str,
        call_id: str,
        arguments: dict[str, Any],
        context: Any,
    ) -> NoReturn:
        """Issue a pending confirmation ticket and raise ``CONFIRMATION_REQUIRED`` carrying its token."""
        owner_id = self.caller_owner(context)
        issued = self.confirmation_gate.request_confirmation(
            tool_name,
            call_id,
            dict(arguments),
            owner_id=owner_id,
            reason=f"Tool '{tool_name}' requires confirmation.",
        )
        raise JSONRPCException(
            JSONRPCError(
                code=CONFIRMATION_REQUIRED,
                message=f"Tool '{tool_name}' requires confirmation",
                data={"confirmationToken": issued.token, "tool": tool_name},
            )
        )

    async def _handle_tasks_get(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Retrieve task execution record by task ID."""
        if not isinstance(params, Mapping):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid params"))
        task_id = params.get("taskId") or params.get("task_id")
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId'"))
        try:
            task = await self.task_store.get(str(task_id), self.caller_owner(context))
            return self._with_meta("tasks/get", {"task": self._task_to_dict(task)})
        except TaskLookupError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def _handle_tasks_update(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Submit required inputs to resume a waiting task."""
        if not isinstance(params, Mapping):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid params"))
        task_id = params.get("taskId") or params.get("task_id")
        inputs = params.get("inputs") or {}
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId'"))
        try:
            task = await self.task_store.submit_input(str(task_id), self.caller_owner(context), inputs)
            return self._with_meta("tasks/update", {"task": self._task_to_dict(task)})
        except (TaskLookupError, TaskStateError) as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def _handle_tasks_cancel(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Cancel an in-flight task."""
        if not isinstance(params, Mapping):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid params"))
        task_id = params.get("taskId") or params.get("task_id")
        reason = params.get("reason")
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId'"))
        try:
            task, changed = await self.task_store.cancel_if_active(str(task_id), self.caller_owner(context), reason)
            if changed:
                self.cancel_task_execution(str(task_id), reason)
            return self._with_meta("tasks/cancel", {"task": self._task_to_dict(task)})
        except TaskLookupError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    async def _execute_queued_tool_task(
        self,
        task_id: str,
        tool_name: str,
        arguments: dict[str, Any],
        owner_id: str | None = None,
    ) -> None:
        try:
            current = await self.task_store.get(task_id, owner_id)
        except TaskLookupError:
            self._task_contexts.pop(task_id, None)
            return
        if current.is_terminal:
            self._task_contexts.pop(task_id, None)
            return
        target_tool = self.registry.get_tool(tool_name)
        if target_tool is None:
            self._task_contexts.pop(task_id, None)
            await self.task_store.fail(task_id, {"code": INVALID_PARAMS, "message": f"Tool not found: {tool_name}"})
            return
        task_context = self._task_contexts.get(task_id) or AgentContext()
        if task_context.metadata.get("mcp_stateless_mode"):
            task_context.metadata["mcp.task_id"] = task_id
        try:
            if not task_context.cancellation_token.is_cancelled:
                await self._run_task_tool(task_id, target_tool, arguments, task_context)
        finally:
            self._task_contexts.pop(task_id, None)

    async def _handle_tasks_list(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """List tasks owned by caller."""
        cursor = params.get("cursor") if isinstance(params, Mapping) else None
        limit = int(params.get("limit", 50)) if isinstance(params, Mapping) else 50
        tasks, next_cursor = await self.task_store.list_for_owner(
            self.caller_owner(context), cursor=cursor, limit=limit
        )
        res: dict[str, Any] = {"tasks": [self._task_to_dict(t) for t in tasks]}
        if next_cursor is not None:
            res["nextCursor"] = next_cursor
        return self._with_meta("tasks/list", res)

    async def _handle_completion(self, params: Any = None, context: Any = None) -> dict[str, Any]:
        """Handle argument completion request."""
        if not isinstance(params, Mapping):
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid completion params"))
        ref = params.get("ref")
        argument = params.get("argument")
        if not isinstance(ref, Mapping) or not isinstance(argument, Mapping):
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing 'ref' or 'argument' in completion/complete")
            )
        ref_type = ref.get("type")
        if ref_type == "ref/prompt":
            ref_name = ref.get("name")
        elif ref_type == "ref/resource":
            ref_name = ref.get("uri")
        else:
            ref_name = ref.get("name") or ref.get("uri")
        if not isinstance(ref_name, str) or not ref_name:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Missing completion reference 'name' or 'uri'")
            )
        arg_name = argument.get("name")
        if not isinstance(arg_name, str) or not arg_name:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing completion argument 'name'"))
        arg_value = str(argument.get("value", ""))
        completion = self.registry.get_completion_shape(ref_name)
        if completion is None:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Unknown completion reference: {ref_name}")
            )
        callback, shape = completion
        raw_result = await self._invoke_completion_callback(callback, shape, ref_name, arg_name, arg_value, context)
        if isinstance(raw_result, Mapping):
            raw_values = [str(v) for v in raw_result.get("values", ())]
            total_raw = raw_result.get("total")
            total = (
                int(total_raw) if isinstance(total_raw, int) and not isinstance(total_raw, bool) else len(raw_values)
            )
            values = raw_values[:100]
            explicit_more = raw_result.get("hasMore", raw_result.get("has_more"))
            has_more = bool(len(raw_values) > 100 or explicit_more or total > len(values))
        else:
            raw_values = [str(v) for v in raw_result] if raw_result is not None else []
            total = len(raw_values)
            values = raw_values[:100]
            has_more = total > 100
        return self._with_meta(
            "completion/complete",
            {"completion": {"values": values, "total": total, "hasMore": has_more}},
            context=context,
        )

    async def _invoke_completion_callback(
        self,
        callback: Callable[..., Any],
        shape: CallableShape,
        ref_name: str,
        arg_name: str,
        arg_value: str,
        context: Any,
    ) -> Any:
        """Call a completion callback in the form its stored call shape accepts."""
        if shape is UNKNOWN_CALL_SHAPE:
            raw = callback(arg_name, arg_value)
        else:
            positional = shape.positional
            has_varargs = shape.has_varargs
            if len(positional) >= 3:
                if positional[2] in ("ctx", "context"):
                    raw = callback(arg_name, arg_value, context)
                else:
                    raw = callback(ref_name, arg_name, arg_value)
            elif len(positional) == 2 or has_varargs:
                raw = callback(arg_name, arg_value)
            elif len(positional) == 1:
                raw = callback(arg_value)
            else:
                raw = callback()
        if inspect.isawaitable(raw):
            raw = await raw
        return raw


class _PendingServerRequest:
    """In-flight server-initiated JSON-RPC request awaiting a correlated client response."""

    __slots__ = ("error", "event", "loop", "owner_id", "result")

    def __init__(self, *, owner_id: str | None, loop: asyncio.AbstractEventLoop | None) -> None:
        self.owner_id = owner_id
        self.loop = loop
        self.event = anyio.Event()
        self.result: Any = None
        self.error: dict[str, Any] | None = None

    def resolve(self, *, result: Any = None, error: dict[str, Any] | None = None) -> None:
        """Store the response or error and wake the awaiting coroutine on its owning loop."""
        self.result = result
        self.error = error
        if self.loop is not None and not self.loop.is_closed():
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is self.loop:
                self.event.set()
            else:
                with contextlib.suppress(RuntimeError):
                    self.loop.call_soon_threadsafe(self.event.set)
        else:
            self.event.set()


class _ListenRegistration(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Active 2026-07-28 stateless subscriptions/listen SSE registration."""

    subscription_id: str | int | None
    stream_id: str
    resource_uris: frozenset[str]
    list_changed_kinds: frozenset[RegistryChangeKind]
    context: AgentContext
    owner_id: str | None = None
