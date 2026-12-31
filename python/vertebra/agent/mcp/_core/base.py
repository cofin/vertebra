"""Shared class-level attribute annotations and constants for ``MCPCore`` mixins."""

import hashlib
import logging
import threading
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Final, NoReturn

import msgspec

from vertebra.agent.mcp.models import MCP_LOG_LEVELS, MCPLogLevel

if TYPE_CHECKING:
    import asyncio
    import itertools
    from collections.abc import Awaitable, Callable, Hashable, Mapping, Sequence

    from vertebra.agent.confirmation import AsyncConfirmationGate
    from vertebra.agent.core.context import AgentContext, LoweredHeaders
    from vertebra.agent.core.guards import BudgetExceededError, PermissionDeniedError, RateLimitExceededError
    from vertebra.agent.core.jsonrpc import CallableShape, JSONRPCRouter
    from vertebra.agent.core.schema import Tool, ToolSpec
    from vertebra.agent.core.sse import SseEventIdSequence, SseFrame, SseStreamBroker
    from vertebra.agent.mcp._core.streams import PendingServerRequest
    from vertebra.agent.mcp._core.subscriptions import EventPushRegistration, ListenRegistration
    from vertebra.agent.mcp.context import MCPContext
    from vertebra.agent.mcp.events import EventsBinding
    from vertebra.agent.mcp.extensions import ExtensionBinding, ExtensionCatalogScope, MCPExtensionRegistry
    from vertebra.agent.mcp.models import (
        ContentBlock,
        MCPConfig,
        MCPHttpResponse,
        NegotiatedProtocol,
        PromptEntry,
        ResourceEntry,
    )
    from vertebra.agent.mcp.mrtr import MCPInputRequired, MCPStepContinuation, MRTRManager
    from vertebra.agent.mcp.protocol import MCPParameterHeaders
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.agent.mcp.sessions import CacheMCPSessionStore, MCPSession, MCPSessionStore
    from vertebra.agent.mcp.skills import Skill, SkillCatalog
    from vertebra.agent.mcp.skills_binding import SkillsBinding
    from vertebra.agent.mcp.tasks import MCPTaskStore, TaskRecord
    from vertebra.agent.telemetry import AgentTelemetryRecorder
    from vertebra.cache import AsyncCacheStore
    from vertebra.di import DIContext, DIRegistry
    from vertebra.di.core import DependencyBinding
    from vertebra.framework.realtime.streams import StreamBody

__all__ = (
    "CACHEABLE_METHODS",
    "CONFIRMATION_CONTEXT_KEY",
    "CONFIRMATION_REQUIRED",
    "CONFIRMATION_TOKEN_META_KEY",
    "CONFIRMED_ACTION_CONTEXT_KEY",
    "EXTENSION_OWNABLE_METHODS",
    "MAX_STATEFUL_INPUT_ROUNDS",
    "MCP_LOG_LEVEL_INDEX",
    "PERMISSION_DENIED",
    "RATE_LIMITED",
    "SUBSCRIPTION_ID_META",
    "TASKS_EXTENSION",
    "CatalogPage",
    "CatalogPageCache",
    "CoreBase",
    "logger",
    "page_etag",
)

logger = logging.getLogger("vertebra.agent.mcp.service")

CONFIRMATION_REQUIRED: int = -32003
PERMISSION_DENIED: int = -32004
RATE_LIMITED: int = -32005
CONFIRMATION_TOKEN_META_KEY: str = "vertebra/confirmationToken"
CONFIRMATION_CONTEXT_KEY: str = "mcp.confirmation_approved"
"""`AgentContext.metadata` key set to True on the tool's execution context once `MCPCore` has confirmed the call."""
CONFIRMED_ACTION_CONTEXT_KEY: str = "mcp.confirmed_action"
"""`AgentContext.metadata` key carrying the approved ``confirmation_id`` for imperative ``confirm_tool_call()``."""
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
SUBSCRIPTION_ID_META = "io.modelcontextprotocol/subscriptionId"
TASKS_EXTENSION = "io.modelcontextprotocol/tasks"
MAX_STATEFUL_INPUT_ROUNDS: Final = 8
EXTENSION_OWNABLE_METHODS = frozenset(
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


class CatalogPage(msgspec.Struct, frozen=True, gc=False):
    """One encoded JSON-RPC ``result`` object and its SHA-256 digest."""

    body: bytes
    digest: bytes

    @classmethod
    def from_body(cls, body: bytes) -> "CatalogPage":
        """Build a page from encoded result bytes, computing the digest once."""
        return cls(body, hashlib.sha256(body).digest())


class CatalogPageCache:
    """Least-recently-used map of catalog pages guarded by a ``threading.Lock``."""

    __slots__ = ("_capacity", "_lock", "_pages")

    def __init__(self, capacity: int = 256) -> None:
        """Create an empty cache.

        Args:
            capacity: Maximum number of pages kept before the least recently used is evicted.

        Raises:
            ValueError: When ``capacity`` is less than 1.
        """
        if capacity < 1:
            msg = f"capacity must be at least 1, got {capacity!r}"
            raise ValueError(msg)
        self._capacity = capacity
        self._lock = threading.Lock()
        self._pages: OrderedDict[Hashable, CatalogPage] = OrderedDict()

    def get(self, key: "Hashable") -> CatalogPage | None:
        """Return the page stored under ``key`` and mark it most recently used."""
        with self._lock:
            page = self._pages.get(key)
            if page is not None:
                self._pages.move_to_end(key)
            return page

    def put(self, key: "Hashable", body: bytes) -> CatalogPage:
        """Store ``body`` under ``key``, evicting the least recently used page when full."""
        page = CatalogPage.from_body(body)
        with self._lock:
            self._pages[key] = page
            self._pages.move_to_end(key)
            while len(self._pages) > self._capacity:
                self._pages.popitem(last=False)
        return page

    def clear(self) -> None:
        """Drop every stored page."""
        with self._lock:
            self._pages.clear()


def page_etag(page: CatalogPage, owner: str | None) -> str:
    """Return the quoted entity tag of ``page`` as seen by ``owner``.

    Args:
        page: Encoded page.
        owner: Caller ownership key, or ``None`` for an anonymous caller.

    Returns:
        The first 24 hex characters of SHA-256 over the owner key and the page digest, in quotes.
    """
    hasher = hashlib.sha256(page.digest)
    hasher.update(b"\x00" if owner is None else b"\x01" + owner.encode("utf-8"))
    return '"' + hasher.hexdigest()[:24] + '"'


class CoreBase:
    """Attribute annotations shared across ``MCPCore`` handler mixins."""

    config: "MCPConfig"
    confirmation_gate: "AsyncConfirmationGate"
    registry: "ToolRegistry"
    telemetry: "AgentTelemetryRecorder"
    task_store: "MCPTaskStore"
    skill_catalog: "SkillCatalog | None"
    session_store: "MCPSessionStore | CacheMCPSessionStore"
    router: "JSONRPCRouter"
    _extension_router: "JSONRPCRouter"
    _bindings: "MCPExtensionRegistry"
    _apps_binding: "ExtensionBinding | None"
    _skills_binding: "SkillsBinding | None"
    _events_binding: "EventsBinding | None"
    _extensions: dict[str, dict[str, Any]]
    _parameter_headers: "dict[str, tuple[ToolSpec, MCPParameterHeaders]]"
    _listen_registrations: "dict[str, ListenRegistration]"
    _listen_registrations_lock: "threading.Lock"
    _event_subscriptions: "dict[str, EventPushRegistration]"
    _event_stream_index: "dict[str, str]"
    _event_subscriptions_lock: "threading.Lock"
    _pending_event_subscriptions: "dict[tuple[str | None, str | None], int]"
    _session_skill_subscribers: "dict[tuple[str, str], tuple[int, AgentContext]]"
    _session_skill_cleanup_at: int
    _event_ids: "SseEventIdSequence"
    _session_streams: set[str]
    _task_runs: "dict[str, tuple[asyncio.Task[None], AgentContext]]"
    _dispatch_runs: "dict[str, asyncio.Task[Any]]"
    _task_contexts: "dict[str, AgentContext]"
    _cancelled_task_ids: "OrderedDict[str, str]"
    _ephemeral_continuation: "MRTRManager | None"
    _owned_continuation_cache: "AsyncCacheStore | None"
    _server_request_counter: "itertools.count[int]"
    _pending_server_requests_lock: "threading.Lock"
    _pending_server_requests: "dict[tuple[str, str | int], PendingServerRequest]"
    _pages: "CatalogPageCache"
    _binding_generation: int
    _prompts_map: "tuple[tuple[int, int], dict[str, PromptEntry]] | None"
    _subscription_authorizer_shape: "CallableShape | None"
    _di_registry: "DIRegistry | None"
    _app_di_context: "DIContext | None"
    _di_lock: "threading.Lock"
    _mcp_di_registry_cache: "dict[DIRegistry, tuple[int, bool, DIRegistry]]"
    _tool_di_bindings_cache: "dict[tuple[Tool, DIRegistry], tuple[int, tuple[DependencyBinding, ...], bool]]"
    _owned_app_di_contexts: "dict[DIRegistry, DIContext]"
    _compiled_middleware: "Callable[[MCPContext, dict[str, Any]], Awaitable[Any]] | None"

    if TYPE_CHECKING:

        @property
        def stream_broker(self) -> "SseStreamBroker": ...

        @stream_broker.setter
        def stream_broker(self, broker: "SseStreamBroker") -> None: ...

        def reject_early(
            self,
            method: str,
            headers: "LoweredHeaders",
            *,
            skip_host_origin: bool = False,
        ) -> "MCPHttpResponse | None": ...

        def caller_owner(self, context: Any) -> str | None: ...

        async def open_session_stream(
            self, stream_id: str, *, owner_id: str | None, last_event_id: str | None = None
        ) -> "StreamBody": ...

        def close_session_stream(self, stream_id: str) -> None: ...

        def submit_client_response(
            self,
            session_id: str | None,
            payload: "Mapping[str, Any]",
            *,
            context: "AgentContext | None" = None,
        ) -> bool: ...

        @staticmethod
        def is_jsonrpc_response(payload: Any) -> bool: ...

        async def start_tool_task(
            self,
            tool: "Tool",
            arguments: dict[str, Any],
            context: "AgentContext | None",
            *,
            ttl_ms: int | None = None,
        ) -> "TaskRecord": ...

        def cancel_task_execution(self, task_id: str, reason: str | None = None) -> None: ...

        def notify_task_updated(self, task: "TaskRecord") -> int: ...

        @staticmethod
        def _jsonrpc_http_error(
            *,
            status: int,
            code: int,
            message: str,
            req_id: Any = None,
            data: Any = None,
        ) -> "MCPHttpResponse": ...

        @staticmethod
        def _header_error(message: str, req_id: str | int | None) -> "MCPHttpResponse": ...

        def _make_sse_frame(
            self, payload: "Mapping[str, Any]", *, event: str = "message", stateless: bool = False
        ) -> "SseFrame": ...

        def _stream_capacity_rejection(self, req_id: Any) -> tuple[int, bytes]: ...

        def _open_session_stream_ids(self) -> set[str]: ...

        def _open_post_progress_stream(
            self,
            *,
            decoded_body: Any,
            context: "AgentContext",
            negotiated: "NegotiatedProtocol",
            progress_token: str | int,
            session: "MCPSession | None",
            frame_method: str | None,
            current_etag: str | None,
        ) -> "MCPHttpResponse": ...

        async def _handle_client_response_post(
            self,
            decoded_body: "Mapping[str, Any]",
            lower_headers: "Mapping[str, str]",
            context: "AgentContext",
        ) -> "MCPHttpResponse": ...

        async def _dispatch_stateful_post_with_lazy_sse(
            self,
            *,
            decoded_body: Any,
            context: "AgentContext",
            negotiated: "NegotiatedProtocol",
            session: "MCPSession",
            current_etag: str | None,
        ) -> "MCPHttpResponse": ...

        def _has_stateful_request_channel(self, context: "AgentContext | None") -> bool: ...

        async def _send_server_request(
            self,
            context: "AgentContext",
            *,
            method: str,
            params: "Mapping[str, Any] | None" = None,
            timeout_s: float | None = None,
        ) -> Any: ...

        async def _authorize_subscription(self, uri: str, context: "AgentContext") -> None: ...

        async def _handle_subscriptions_listen(
            self,
            *,
            params: "Mapping[str, Any]",
            context: "AgentContext",
            frame_id: str | int | None,
        ) -> "MCPHttpResponse": ...

        async def _handle_events_subscribe(
            self, params: "Mapping[str, Any]", context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_events_unsubscribe(
            self, params: "Mapping[str, Any]", context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_events_stream_rpc(
            self, params: "Mapping[str, Any]", context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_events_stream(
            self,
            *,
            params: "Mapping[str, Any]",
            context: "AgentContext",
            frame_id: str | int | None,
            negotiated: "NegotiatedProtocol",
        ) -> "MCPHttpResponse": ...

        def _cleanup_session_event_subscriptions(self, session_id: str) -> None: ...

        async def _close_all_event_subscriptions(self) -> None: ...

        def _is_method_enabled(self, method: str) -> bool: ...

        def _unsupported_version_response(
            self,
            requested_version: str,
            *,
            req_id: Any = None,
        ) -> "MCPHttpResponse": ...

        def _negotiate_protocol(
            self,
            *,
            header_version: str | None,
            meta_version: str | None,
            session_id: str | None,
            frame_method: str | None,
            session_version: str | None = None,
            req_id: Any = None,
        ) -> "NegotiatedProtocol | MCPHttpResponse": ...

        @staticmethod
        def _client_capabilities(context: "AgentContext") -> "Mapping[str, Any]": ...

        def _cached_page(self, method: str, params: Any, context: "AgentContext") -> "CatalogPage | None": ...

        async def _dispatch_decoded(
            self,
            parsed: Any,
            context: "AgentContext",
            *,
            stateless: bool,
        ) -> bytes | None: ...

        def _with_meta(
            self,
            method: str,
            payload: dict[str, Any],
            *,
            cacheable: bool = False,
            context: Any = None,
        ) -> dict[str, Any]: ...

        def _client_supports_ui(self, context: "AgentContext | None") -> bool: ...

        def _active_tool_bindings(self, context: "AgentContext | None") -> "tuple[ExtensionBinding, ...]": ...

        def _catalog_scopes(
            self, params: Any, context: "AgentContext | None"
        ) -> "tuple[ExtensionCatalogScope, ...]": ...

        def _session_tasks_admitted(self, context: "AgentContext | None") -> bool: ...

        @property
        def _has_protected_skills(self) -> bool: ...

        async def _handle_tools_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _route_tools_call(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]: ...

        @staticmethod
        async def _project_tool_result(
            bindings: "tuple[ExtensionBinding, ...]", name: str, result: dict[str, Any], caller: "AgentContext"
        ) -> dict[str, Any]: ...

        def _format_tool_output(self, raw_result: Any, is_error: bool = False) -> dict[str, Any]: ...

        @staticmethod
        def _raise_guard_error(
            tool_name: str,
            exc: "PermissionDeniedError | RateLimitExceededError | BudgetExceededError",
        ) -> NoReturn: ...

        @staticmethod
        def _context_with_continuation(
            context: "AgentContext | None",
            continuation: "MCPStepContinuation | None",
            *,
            confirmed: bool = False,
            confirmed_action: str | None = None,
            meta: Any = ...,
        ) -> "AgentContext | None": ...

        async def _invoke_with_context(
            self,
            fn: "Callable[..., Any]",
            exec_ctx: "AgentContext | None",
            caller: "AgentContext | None",
            *args: Any,
            **kwargs: Any,
        ) -> Any: ...

        async def _invoke_tool_with_di(
            self,
            target_tool: "Tool",
            arguments: dict[str, Any],
            exec_ctx: "AgentContext | None",
            caller: "AgentContext | None",
        ) -> Any: ...

        async def _fulfill_stateful_input_requests(
            self,
            context: "AgentContext | None",
            requested: "MCPInputRequired",
            *,
            timeout_s: float | None = None,
        ) -> "MCPStepContinuation": ...

        async def _consume_continuation(
            self,
            method: str,
            params: "Mapping[str, Any]",
            context: "AgentContext | None",
        ) -> "MCPStepContinuation | dict[str, Any] | None": ...

        async def _issue_continuation(
            self,
            method: str,
            params: "Mapping[str, Any]",
            context: "AgentContext | None",
            requested: "MCPInputRequired",
        ) -> dict[str, Any]: ...

        def _check_raw_content_blob_size(self, block: "Mapping[str, Any]") -> None: ...

        def _format_content(self, content: "ContentBlock") -> dict[str, Any]: ...

        def _is_resolvable_resource_uri(self, uri: str) -> bool: ...

        async def _combined_resources(self, context: "AgentContext") -> "list[ResourceEntry]": ...

        def _combined_prompts_map(self) -> "dict[str, PromptEntry]": ...

        @staticmethod
        def _is_binary_mime(mime_type: str) -> bool: ...

        async def _handle_resources_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_resources_read(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_resources_subscribe(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_resources_unsubscribe(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_resources_templates_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_prompts_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_prompts_get(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_completion(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _slug_skills(
            self,
            context: "AgentContext",
            *,
            tags: "Sequence[str] | None" = None,
            query: str | None = None,
        ) -> "list[Skill]": ...

        async def _handle_skills_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_skills_get(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_skills_read_file(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_resources_directory_read(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_tasks_get(self, params: dict[str, Any] | None, context: "AgentContext") -> dict[str, Any]: ...

        async def _handle_tasks_result(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_tasks_update(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_tasks_cancel(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...

        async def _handle_tasks_list(
            self, params: dict[str, Any] | None, context: "AgentContext"
        ) -> dict[str, Any]: ...
