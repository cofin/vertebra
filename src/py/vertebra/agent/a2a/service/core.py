"""A2A service configuration, task lifecycle, and public endpoints."""

import asyncio
import base64
import functools
import hashlib
import secrets
from collections import OrderedDict
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Coroutine, Mapping, Sequence
from datetime import UTC, datetime
from threading import Lock
from typing import TYPE_CHECKING, Any, ClassVar, cast

import msgspec

from vertebra.agent.a2a import config as a2a_config
from vertebra.agent.a2a import push as a2a_push
from vertebra.agent.a2a.models import (
    TERMINAL_A2A_STATES,
    A2APushConfigPage,
    A2ASendOptions,
    A2ATaskEvent,
    A2ATaskPage,
    A2ATaskUpdate,
    AgentCard,
    Artifact,
    DataPart,
    Message,
    PushNotificationConfig,
    Task,
    TaskPushNotificationConfig,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
)
from vertebra.agent.a2a.policy import FileUriPolicyError
from vertebra.agent.a2a.service import execution, streaming, v03
from vertebra.agent.a2a.tasks import (
    TASK_NOT_CANCELABLE,
    TASK_NOT_FOUND,
    UNSUPPORTED_OPERATION,
    A2ATaskStore,
    CacheA2ATaskStore,
    CancellationListener,
    MessageKey,
    parse_task_page_token,
    parse_timestamp,
    task_page_token,
)
from vertebra.agent.core.context import AgentContext, bind_agent_context, reset_agent_context
from vertebra.agent.core.cursor import paginate_sequence
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, INVALID_PARAMS, JSONRPCError, JSONRPCException, JSONRPCRouter
from vertebra.agent.core.sse import SseFrame, SseStreamBroker
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.core.stream_host import StreamHostMixin
from vertebra.agent.telemetry import AgentTelemetryRecorder
from vertebra.framework.realtime.streams import HubStreamBroker, StreamBody
from vertebra.utils.concurrency import run_sync
from vertebra.utils.serializers import encode_json_bytes, to_json_builtins

if TYPE_CHECKING:
    from vertebra.agent.mcp.registry import ToolRegistry

__all__ = (
    "CONTENT_TYPE_NOT_SUPPORTED",
    "EXTENDED_CARD_NOT_CONFIGURED",
    "PUSH_NOTIFICATION_NOT_SUPPORTED",
    "TASK_NOT_CANCELABLE",
    "TASK_NOT_FOUND",
    "UNSUPPORTED_OPERATION",
    "A2AMessageResponder",
    "A2AService",
    "A2ATaskStore",
)

PUSH_NOTIFICATION_NOT_SUPPORTED: int = -32003
CONTENT_TYPE_NOT_SUPPORTED: int = -32005
EXTENDED_CARD_NOT_CONFIGURED: int = -32006
_A2UI_DEFAULT_CATALOG_ID: str = "https://a2ui.org/catalogs/standard/v1.0"

type A2AExecutorCallable = Callable[
    [Message, str | None, str],
    Coroutine[Any, Any, tuple[TaskStatus, tuple[Artifact, ...]] | Task],
]

type A2AMessageResponder = Callable[[Message, AgentContext], Awaitable[Message | None]]


class A2AService(StreamHostMixin):
    """Coordinates JSON-RPC dispatch, SSE event streaming, and durable execution for A2A 1.0.

    Calling ``mark_native_mount()`` allows 0.3 SSE streams served through a native Vertebra
    route to use the ingress hub; calling ``require_python_streams()`` keeps SSE streams in
    Python when a Python host also serves this service.
    """

    _sync_cache_key_prefix: ClassVar[str] = "vtb:a2a:"

    __slots__ = (
        "_built_push_dispatcher",
        "_closed",
        "_closing",
        "_events_lock",
        "_hub_broker",
        "_hub_checked",
        "_native_mount",
        "_owned_stream_broker",
        "_owned_sync_cache",
        "_owned_task_store",
        "_owns_push_dispatcher",
        "_python_streams",
        "_recent_events",
        "_running",
        "_running_contexts",
        "_shared_replay",
        "_stream_topics",
        "_wire_encoders",
        "_wire_stream_tasks",
        "_wire_streams",
        "a2ui_accept_inline_catalogs",
        "a2ui_catalog_ids",
        "a2ui_enabled",
        "a2ui_required",
        "config",
        "executor",
        "message_responder",
        "push_dispatcher",
        "router",
        "stream_broker",
        "task_store",
        "telemetry",
        "tool_registry",
    )

    def __init__(
        self,
        config: a2a_config.A2AConfig | None = None,
        task_store: A2ATaskStore | None = None,
        push_dispatcher: a2a_push.PushNotificationDispatcher | None = None,
        stream_broker: SseStreamBroker | None = None,
        telemetry: AgentTelemetryRecorder | None = None,
        executor: A2AExecutorCallable | None = None,
        *,
        message_responder: A2AMessageResponder | None = None,
        tool_registry: "ToolRegistry | None" = None,
        a2ui_enabled: bool | None = None,
        a2ui_catalog_ids: Sequence[str] | None = None,
        a2ui_accept_inline_catalogs: bool = False,
        a2ui_required: bool = False,
    ) -> None:
        self.config = config if config is not None else a2a_config.A2AConfig()
        self._owned_sync_cache = None
        self._owned_task_store: CacheA2ATaskStore | None = None
        self._owns_push_dispatcher = False
        self._owned_stream_broker: CacheSseStreamBroker | None = None

        resolved_task_store = task_store if task_store is not None else self.config.task_store
        if resolved_task_store is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache(self.config.cache_url)
                cache_task_store = CacheA2ATaskStore(
                    store=sync_cache,
                    key_prefix="vtb:a2a:task:",
                    max_tasks=self.config.max_tasks,
                    ttl_seconds=self.config.task_ttl_seconds,
                )
                self._owned_task_store = cache_task_store
                resolved_task_store = cache_task_store
            else:
                resolved_task_store = A2ATaskStore(
                    max_tasks=self.config.max_tasks,
                    ttl_seconds=self.config.task_ttl_seconds,
                )
        self.task_store: A2ATaskStore = resolved_task_store

        resolved_push = push_dispatcher if push_dispatcher is not None else self.config.push_dispatcher
        if resolved_push is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache(self.config.cache_url)
                resolved_push = a2a_push.PushNotificationDispatcher(
                    allow_insecure_webhooks=self.config.allow_insecure_webhooks,
                    store=sync_cache,
                    key_prefix="vtb:a2a:push:",
                    ttl_seconds=float(self.config.task_ttl_seconds),
                )
                self._owns_push_dispatcher = True
            else:
                resolved_push = a2a_push.PushNotificationDispatcher(
                    allow_insecure_webhooks=self.config.allow_insecure_webhooks,
                )
        self._built_push_dispatcher = push_dispatcher is None and self.config.push_dispatcher is None
        self.push_dispatcher: a2a_push.PushNotificationDispatcher = resolved_push

        resolved_broker = stream_broker if stream_broker is not None else self.config.stream_broker
        if resolved_broker is None:
            if self.config.cache_url is not None:
                sync_cache = self._ensure_owned_sync_cache(self.config.cache_url)
                cache_broker = CacheSseStreamBroker(
                    store=sync_cache,
                    key_prefix="vtb:a2a:sse:",
                    ttl_seconds=float(self.config.task_ttl_seconds),
                )
                self._owned_stream_broker = cache_broker
                resolved_broker = cache_broker
            else:
                resolved_broker = SseStreamBroker()
        self.stream_broker: SseStreamBroker = resolved_broker

        self.telemetry = telemetry if telemetry is not None else AgentTelemetryRecorder()
        self.executor = executor
        self.message_responder = message_responder
        self.tool_registry: ToolRegistry | None = tool_registry
        self.a2ui_enabled: bool | None = a2ui_enabled
        self.a2ui_catalog_ids: tuple[str, ...] = (
            tuple(cid.strip() for cid in a2ui_catalog_ids if cid.strip())
            if a2ui_catalog_ids is not None
            else (_A2UI_DEFAULT_CATALOG_ID,)
        ) or (_A2UI_DEFAULT_CATALOG_ID,)
        self.a2ui_accept_inline_catalogs: bool = bool(a2ui_accept_inline_catalogs)
        self.a2ui_required: bool = bool(a2ui_required)
        self.router = JSONRPCRouter()
        self._running: dict[MessageKey, asyncio.Task[Task]] = {}
        self._running_contexts: dict[asyncio.Task[Task], AgentContext] = {}
        self._closing = False
        self._closed = False
        self._shared_replay = (
            isinstance(self.stream_broker, CacheSseStreamBroker) or not self.task_store.settlement_notifications
        )
        self._events_lock = Lock()
        self._recent_events: OrderedDict[int, tuple[SseFrame, A2ATaskUpdate]] = OrderedDict()
        self._stream_topics: dict[str, None] = {}
        self._native_mount = False
        self._python_streams = False
        self._hub_broker: HubStreamBroker | None = None
        self._hub_checked = False
        self._wire_streams: dict[str, dict[str, str]] = {}
        self._wire_stream_tasks: dict[str, str] = {}
        self._wire_encoders: dict[str, Callable[[A2ATaskUpdate], bytes]] = {"0.3": encode_json_bytes}
        self.task_store.add_eviction_listener(self._close_stream)
        self._register_routes()

    @property
    def hub_broker(self) -> HubStreamBroker | None:
        """Hub broker for wire SSE streams, resolved on first use; ``None`` off a native mount.

        A Redis or Valkey ``cache_url`` turns on shared mode, so the stream log is shared
        across ingress processes.
        """
        return streaming.resolve_hub_broker(self)

    def set_wire_encoder(self, version: str, encode: Callable[[A2ATaskUpdate], bytes]) -> None:
        """Register how one protocol version encodes a task event for hub streams."""
        self._wire_encoders[version] = encode

    def open_wire_stream(self, task_id: str, owner_id: str, version: str) -> str:
        """Open a fresh hub topic for one SSE stream of ``task_id`` and return its stream id.

        ``publish_event`` encodes each event of the task once per open
        version and publishes it to every open stream of that version. Opening the
        stream before the task's next publish makes retained replay start exactly there.
        """
        return streaming.open_wire_stream(self, task_id, owner_id, version)

    def close_wire_stream(self, stream_id: str) -> None:
        """Stop publishing to one hub stream and drop its topic."""
        streaming.close_wire_stream(self, stream_id)

    def attach_wire_stream(
        self,
        stream_id: str,
        owner_id: str,
        *,
        prelude: Sequence[SseFrame] = (),
        resume_seq: int = 0,
        envelope: tuple[bytes, bytes] | None = None,
        end_on_pause: bool = False,
    ) -> StreamBody:
        """Return the hub subscription for a stream opened with ``open_wire_stream``; it closes on detach."""
        return streaming.attach_wire_stream(
            self,
            stream_id,
            owner_id,
            prelude=prelude,
            resume_seq=resume_seq,
            envelope=envelope,
            end_on_pause=end_on_pause,
        )

    def close(self) -> None:
        """Release any cache stores owned by this A2AService instance."""
        if any(not job.done() for job in self._running.values()):
            msg = "Await aclose() to stop active A2A tasks"
            raise RuntimeError(msg)
        if self._closed:
            return
        self._closing = True
        self._closed = True
        self.task_store.remove_eviction_listener(self._close_stream)
        with self._events_lock:
            topics = tuple(self._stream_topics)
            self._stream_topics.clear()
            self._recent_events.clear()
        if not isinstance(self.stream_broker, CacheSseStreamBroker):
            for task_id in topics:
                self.stream_broker.close_session(task_id)
        if self._owned_task_store is not None:
            self._owned_task_store.close()
            self._owned_task_store = None
        if self._owns_push_dispatcher:
            self.push_dispatcher.close()
            self._owns_push_dispatcher = False
        if self._owned_stream_broker is not None:
            self._owned_stream_broker.close()
            self._owned_stream_broker = None
        self._close_owned_sync_cache()

    async def aclose(self) -> None:
        """Stop active execution before releasing resources owned by the service; later calls do nothing."""
        if self._closed:
            return
        self._closing = True
        pending = tuple(self._running.items())
        for _, job in pending:
            if running := self._running_contexts.get(job):
                running.cancellation_token.cancel("A2A service is shutting down")
            job.cancel()
        if pending:
            await asyncio.gather(*(job for _, job in pending), return_exceptions=True)
        for key, _ in pending:
            reservation = self.task_store.message_outcome(key)
            if reservation is not None and not reservation.settled:
                task = reservation.task
                status = TaskStatus(state="failed", timestamp=datetime.now(UTC).isoformat())
                _, won = self.task_store.finish(reservation, msgspec.structs.replace(task, status=status))
                if won:
                    streaming.publish_event(
                        self,
                        task.task_id,
                        TaskStatusUpdateEvent(
                            task_id=task.task_id, context_id=task.context_id, status=status, final=True
                        ),
                    )
        if self._built_push_dispatcher:
            await self.push_dispatcher.aclose()
        if self._hub_broker is not None:
            await self._hub_broker.aclose()
        self.close()

    def require_atomic_task_store(self) -> None:
        """Reject an A2A 1.0 binding if the task store lacks atomic transitions."""
        if not self.task_store.atomic_operations:
            msg = "A2A 1.0 requires an atomic task store. Supply an atomic store or omit the cache task store."
            raise ValueError(msg)

    async def respond_direct(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> Message | None:
        """Try a standalone A2A 1.0 reply and return None when the request needs the task lifecycle."""
        responder = self.message_responder
        resolved = options or A2ASendOptions()
        if responder is None or message.task_id or resolved.push_notification_config or resolved.return_immediately:
            return None
        self._validate_incoming_message(message)
        self._validate_history_length(resolved.history_length)
        message = self._sanitize_incoming_message(message)
        if context is not None:
            context.cancellation_token.raise_if_cancelled()
        responder_context = execution.execution_context(
            context,
            tenant,
            resolved,
            cancellation_token=context.cancellation_token if context is not None else None,
            message_metadata=message.metadata,
        )
        token = bind_agent_context(responder_context)
        try:
            reply = await responder(message, responder_context)
        finally:
            reset_agent_context(token)
        if reply is None:
            return None
        if reply.role != "agent" or not reply.message_id or not reply.parts or reply.task_id:
            raise JSONRPCException(
                JSONRPCError(code=INTERNAL_ERROR, message="The standalone responder returned an invalid agent message")
            )
        if message.context_id and reply.context_id and reply.context_id != message.context_id:
            raise JSONRPCException(
                JSONRPCError(code=INTERNAL_ERROR, message="The standalone response context differs from the request")
            )
        context_id = message.context_id or reply.context_id or f"ctx-{secrets.token_hex(12)}"
        reply = msgspec.structs.replace(reply, context_id=context_id, task_id=None)
        policy = self.config.file_uri_policy
        if policy is not None:
            reply = policy.sanitize_message(reply)
        return reply

    async def send_message(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> Task:
        """Accept an A2A 1.0 message and return the current or settled task."""
        self.require_atomic_task_store()
        resolved = options or A2ASendOptions()
        self._validate_history_length(resolved.history_length)
        reservation, _ = await execution.begin_message(
            self, message, self._scoped_owner(context, tenant), context, resolved, tenant=tenant
        )
        task = reservation.task if resolved.return_immediately else await execution.await_message(self, reservation)
        return self._task_view(task, resolved.history_length)

    async def send_streaming_message(
        self,
        message: Message,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        options: A2ASendOptions | None = None,
    ) -> AsyncGenerator[A2ATaskEvent, None]:
        """Stream an A2A 1.0 task snapshot followed by live typed task events."""
        self.require_atomic_task_store()
        self._require_streaming()
        resolved = options or A2ASendOptions()
        self._validate_history_length(resolved.history_length)
        owner_id = self._scoped_owner(context, tenant)
        reservation, initial_frame = await execution.begin_message(
            self, message, owner_id, context, resolved, tenant=tenant
        )
        task = reservation.task
        snapshot = self._task_view(task, resolved.history_length)
        if reservation.settled:
            yield snapshot
            return
        cursor = initial_frame.id if initial_frame is not None else (await streaming.replay_from(self, task.task_id))[1]
        async with streaming.task_updates(self, task.task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
            yield snapshot
            async for _, update in updates:
                yield update

    async def subscribe_to_task(
        self, task_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> AsyncGenerator[A2ATaskEvent, None]:
        """Read an active A2A 1.0 task snapshot then follow updates without owning its execution."""
        self.require_atomic_task_store()
        self._require_streaming()
        owner_id = self._scoped_owner(context, tenant)
        task = self._task_view(await self._store(self.task_store.get, task_id, owner_id))
        if task.status.state in TERMINAL_A2A_STATES:
            raise JSONRPCException(
                JSONRPCError(code=UNSUPPORTED_OPERATION, message="Cannot subscribe to a terminal task")
            )
        if (request := streaming.HUB_WIRE.get()) is not None and self.hub_broker is not None:
            request.open_for(self, owner_id)(task_id)
        async with streaming.task_updates(
            self, task_id, owner_id, (await streaming.replay_from(self, task_id))[1]
        ) as updates:
            yield task
            async for _, update in updates:
                yield update

    def get_task(
        self,
        task_id: str,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        history_length: int | None = None,
    ) -> Task:
        """Return an owner-scoped A2A 1.0 task with the requested history window."""
        self._validate_history_length(history_length)
        return self._task_view(self.task_store.get(task_id, self._scoped_owner(context, tenant)), history_length)

    def list_tasks(
        self,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        context_id: str | None = None,
        status: TaskState | None = None,
        page_size: int = 50,
        page_token: str | None = None,
        history_length: int | None = None,
        include_artifacts: bool = False,
        status_timestamp_after: str | None = None,
    ) -> A2ATaskPage:
        """List visible A2A 1.0 tasks by status timestamp, optionally filtering their state and context."""
        self._validate_history_length(history_length)
        if not 1 <= page_size <= 100:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Page size must be in 1-100"))
        cutoff = parse_timestamp(status_timestamp_after)
        if status_timestamp_after is not None and cutoff is None:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Invalid status timestamp"))
        owner_id = self._scoped_owner(context, tenant)
        scope = hashlib.sha256(encode_json_bytes([owner_id, context_id, status, status_timestamp_after])).hexdigest()
        boundary = parse_task_page_token(page_token, scope) if page_token else None
        page, total = self.task_store.task_page(
            owner_id, context_id=context_id, status=status, not_before=cutoff, before=boundary, limit=page_size + 1
        )
        items = page[:page_size]
        next_page_token = task_page_token(scope, items[-1]) if len(page) > page_size else None
        return A2ATaskPage(
            tasks=tuple(self._task_view(task, history_length, include_artifacts=include_artifacts) for task in items),
            total_size=total,
            page_size=page_size,
            next_page_token=next_page_token,
        )

    async def cancel_task(self, task_id: str, context: AgentContext | None = None, *, tenant: str = "") -> Task:
        """Commit A2A 1.0 task cancellation before interrupting executor work."""
        return await self._cancel_task(task_id, self._scoped_owner(context, tenant))

    async def create_push_notification_config(
        self,
        task_id: str,
        config: PushNotificationConfig,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        config_id: str | None = None,
    ) -> TaskPushNotificationConfig:
        """Validate and store an A2A 1.0 webhook for a visible task."""
        self._require_push()
        owner_id = self._scoped_owner(context, tenant)
        await self._store(self.task_store.get, task_id, owner_id)
        await execution.validate_push_url(self, config)
        await self._store(self.task_store.get, task_id, owner_id)
        if config_id and config.id and config_id != config.id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Push configuration IDs differ"))
        named = msgspec.structs.replace(config, id=config_id or config.id)
        registered = self.push_dispatcher.add_config(task_id, named, owner_id)
        return TaskPushNotificationConfig(task_id=task_id, config=execution.public_push_config(registered))

    def get_push_notification_config(
        self, task_id: str, config_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> TaskPushNotificationConfig:
        """Retrieve a visible A2A 1.0 webhook configuration and omit its credentials."""
        self._require_push()
        owner_id = self._scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        registered = self.push_dispatcher.get_named_config(task_id, config_id, owner_id)
        return TaskPushNotificationConfig(task_id=task_id, config=execution.public_push_config(registered))

    def list_push_notification_configs(
        self,
        task_id: str,
        context: AgentContext | None = None,
        *,
        tenant: str = "",
        page_size: int = 50,
        page_token: str | None = None,
    ) -> A2APushConfigPage:
        """Return the caller's A2A 1.0 webhook configurations for one task."""
        self._require_push()
        owner_id = self._scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        if page_size < 1:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Page size must be positive"))
        configs = self.push_dispatcher.named_configs(task_id, owner_id)
        page = paginate_sequence(configs, cursor=page_token or None, page_size=page_size)
        return A2APushConfigPage(
            configs=tuple(
                TaskPushNotificationConfig(task_id=task_id, config=execution.public_push_config(config))
                for config in page.items
            ),
            next_page_token=page.next_cursor,
        )

    def delete_push_notification_config(
        self, task_id: str, config_id: str, context: AgentContext | None = None, *, tenant: str = ""
    ) -> None:
        """Remove a named A2A 1.0 webhook from a task visible to the caller."""
        self._require_push()
        owner_id = self._scoped_owner(context, tenant)
        self.task_store.get(task_id, owner_id)
        self.push_dispatcher.delete_named_config(task_id, config_id, owner_id)

    def resolve_agent_card(
        self,
        headers: Mapping[str, str] | None = None,
        *,
        base_url: str | None = None,
        extended: bool = False,
        registry: "ToolRegistry | None" = None,
    ) -> AgentCard | None:
        """Resolve the public or extended AgentCard with auto-populated interface, URL, and ToolSpec skills."""
        return execution.resolve_agent_card(self, headers, base_url=base_url, extended=extended, registry=registry)

    def build_a2ui_data_part(
        self,
        payload: Any,
        *,
        metadata: Mapping[str, Any] | None = None,
    ) -> DataPart:
        """Build an A2A ``DataPart`` carrying an A2UI v1.0 surface or message payload."""
        return execution.build_a2ui_data_part(self, payload, metadata=metadata)

    def build_a2ui_artifact(
        self,
        payload: Any,
        *,
        artifact_id: str | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> Artifact:
        """Build an A2A ``Artifact`` carrying A2UI v1.0 ``DataPart`` items and extension metadata."""
        return execution.build_a2ui_artifact(
            self, payload, artifact_id=artifact_id, name=name, description=description, metadata=metadata
        )

    def emit_a2ui_artifact(
        self,
        task_id: str,
        payload: Any,
        *,
        context_id: str | None = None,
        owner_id: str | None = None,
        context: AgentContext | None = None,
        artifact_id: str | None = None,
        name: str | None = None,
        description: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        append: bool = False,
        last_chunk: bool = True,
    ) -> Artifact:
        """Publish an A2UI v1.0 ``Artifact`` update event onto a task's live stream and push queue."""
        return execution.emit_a2ui_artifact(
            self,
            task_id,
            payload,
            context_id=context_id,
            owner_id=owner_id,
            context=context,
            artifact_id=artifact_id,
            name=name,
            description=description,
            metadata=metadata,
            append=append,
            last_chunk=last_chunk,
        )

    def get_extended_agent_card(
        self, context: AgentContext | None, *, headers: Mapping[str, str] | None = None
    ) -> AgentCard:
        """Serve the configured extended card to an authenticated principal for A2A 0.3 and 1.0."""
        if context is None or not context.identity.is_authenticated:
            raise JSONRPCException(JSONRPCError(code=-32000, message="Authentication required for extended card"))
        resolved_card = self.resolve_agent_card(headers=headers, extended=True)
        if resolved_card is None:
            raise JSONRPCException(
                JSONRPCError(code=EXTENDED_CARD_NOT_CONFIGURED, message="Authenticated extended card not configured")
            )
        return resolved_card

    async def handle_payload(self, body: bytes, context: AgentContext | None = None) -> bytes:
        """Process an incoming raw A2A 0.3 JSON-RPC body and return response bytes."""
        return await v03.handle_payload(self, body, context)

    async def handle_decoded(self, payload: Any, context: AgentContext | None = None) -> bytes:
        """Dispatch an already decoded A2A 0.3 JSON-RPC object or batch and return response bytes."""
        return await v03.handle_decoded(self, payload, context)

    async def execute_task_flow(
        self,
        message: Message,
        context_id: str | None,
        task_id: str,
        owner_id: str,
    ) -> Task:
        """Run a task through the A2A 0.3 entry point for a preselected task ID."""
        return await v03.execute_task_flow(self, message, context_id, task_id, owner_id)

    async def stream_message_hub(self, params: dict[str, Any], context: AgentContext | None = None) -> StreamBody:
        """Start an A2A 0.3 message stream whose events the ingress hub delivers.

        The hub stream opens as soon as the task id is reserved, before the initial
        status publish and before the executor starts, so an eager task factory cannot
        publish an event the stream misses. A settled reservation falls back to the
        Python stream.
        """
        return await v03.stream_message_hub(self, params, context)

    def stream_message(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> AsyncIterator[SseFrame]:
        """Stream A2A 0.3 events using the same message reservation and task execution."""
        return v03.stream_message(self, params, context)

    def stream_resubscribe(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> AsyncGenerator[SseFrame]:
        """Replay history then follow A2A 0.3 task updates with scoped cleanup."""
        return v03.stream_resubscribe(self, params, context)

    async def handle_message_send(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Serialize a message send through the A2A 0.3 ``message/send`` JSON-RPC route."""
        return await v03.handle_message_send(self, params, context)

    async def handle_message_stream(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Create an A2A 0.3 working task for buffered ``message/stream`` JSON-RPC requests."""
        return await v03.handle_message_stream(self, params, context)

    async def handle_tasks_get(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/get`` JSON-RPC request."""
        return await v03.handle_tasks_get(self, params, context)

    async def handle_tasks_list(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/list`` JSON-RPC request."""
        return await v03.handle_tasks_list(self, params, context)

    async def handle_tasks_cancel(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/cancel`` JSON-RPC request."""
        return await v03.handle_tasks_cancel(self, params, context)

    async def handle_tasks_resubscribe(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/resubscribe`` JSON-RPC request."""
        return await v03.handle_tasks_resubscribe(self, params, context)

    async def handle_push_set(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/pushNotificationConfig/set`` JSON-RPC request."""
        return await v03.handle_push_set(self, params, context)

    async def handle_push_get(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/pushNotificationConfig/get`` JSON-RPC request."""
        return await v03.handle_push_get(self, params, context)

    async def handle_push_list(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/pushNotificationConfig/list`` JSON-RPC request."""
        return await v03.handle_push_list(self, params, context)

    async def handle_push_delete(
        self,
        params: dict[str, Any],
        context: AgentContext | None = None,
    ) -> dict[str, Any]:
        """Handle an A2A 0.3 ``tasks/pushNotificationConfig/delete`` JSON-RPC request."""
        return await v03.handle_push_delete(self, params, context)

    async def handle_extended_card(
        self,
        params: dict[str, Any] | None = None,
        context: AgentContext | None = None,
        *,
        method: str = "agent/authenticatedExtendedCard",
    ) -> dict[str, Any]:
        """Serialize the extended AgentCard for A2A 0.3 extended-card JSON-RPC routes."""
        return await v03.handle_extended_card(self, params, context, method=method)

    def _register_routes(self) -> None:
        self.router.register("message/send", self.handle_message_send)
        self.router.register("message/stream", self.handle_message_stream)
        self.router.register("tasks/get", self.handle_tasks_get)
        self.router.register("tasks/list", self.handle_tasks_list)
        self.router.register("tasks/cancel", self.handle_tasks_cancel)
        self.router.register("tasks/resubscribe", self.handle_tasks_resubscribe)
        self.router.register("tasks/pushNotificationConfig/set", self.handle_push_set)
        self.router.register("tasks/pushNotificationConfig/get", self.handle_push_get)
        self.router.register("tasks/pushNotificationConfig/list", self.handle_push_list)
        self.router.register("tasks/pushNotificationConfig/delete", self.handle_push_delete)
        self.router.register("agent/authenticatedExtendedCard", self.handle_extended_card)
        self.router.register(
            "agent/getAuthenticatedExtendedCard",
            functools.partial(self.handle_extended_card, method="agent/getAuthenticatedExtendedCard"),
        )

    async def _cancel_task(self, task_id: str, owner_id: str) -> Task:
        updated = await self._store(
            functools.partial(self.task_store.cancel, source=self.stream_broker), task_id, owner_id
        )
        update = self._status_update(updated)
        streaming.publish_event(self, task_id, update)
        self._dispatch_update(owner_id, update)
        return self._task_view(updated)

    async def _store[T](self, operation: Callable[..., T], *args: Any) -> T:
        """Run a task store call inline, or on a worker thread when the store does network I/O."""
        if not self.task_store.blocking_io:
            return operation(*args)
        return await run_sync(operation, *args)

    def _require_streaming(self) -> None:
        if not self.config.enable_streaming:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="Streaming is disabled"))

    def _require_push(self) -> None:
        if not self.config.enable_push_notifications:
            raise JSONRPCException(
                JSONRPCError(code=PUSH_NOTIFICATION_NOT_SUPPORTED, message="Push notifications are disabled")
            )

    def _validate_incoming_message(self, message: Message) -> None:
        if self._closing:
            raise JSONRPCException(JSONRPCError(code=UNSUPPORTED_OPERATION, message="A2A service is shutting down"))
        if not message.message_id or not message.parts or message.role != "user":
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message="Expected a user message with ID and parts")
            )

    def _sanitize_incoming_message(self, message: Message) -> Message:
        policy = self.config.file_uri_policy
        if policy is None:
            return message
        try:
            return policy.sanitize_message(message)
        except FileUriPolicyError as exc:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message=str(exc))) from exc

    def _forget_job(
        self, key: MessageKey, task_id: str, listener: CancellationListener, job: asyncio.Task[Task]
    ) -> None:
        self.task_store.unwatch_cancellation(task_id, listener)
        self._running.pop(key, None)
        self._running_contexts.pop(job, None)
        if not job.cancelled():
            job.exception()

    @staticmethod
    def _require_task_id(params: dict[str, Any], *, allow_id: bool = True) -> str:
        task_id = params.get("taskId") or (params.get("id") if allow_id else None)
        if not task_id:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="Missing 'taskId' in params"))
        return str(task_id)

    async def _get_task_view(self, task_id: str, context: AgentContext | None) -> dict[str, Any]:
        task = await self._store(self.task_store.get, task_id, get_owner_key(context))
        return serialize_struct(self._task_view(task, 0))

    def _close_stream(self, task_id: str) -> None:
        """Release an evicted task's replay buffer and its hub topics."""
        streaming.close_stream(self, task_id)

    def _dispatch_update(self, owner_id: str, event: A2ATaskUpdate) -> None:
        if self.config.enable_push_notifications:
            self.push_dispatcher.enqueue(event.task_id, event, owner_id=owner_id)

    def _parse_message(self, message_data: dict[str, Any]) -> Message:
        try:
            return msgspec.convert(message_data, Message)
        except Exception as exc:
            raise JSONRPCException(
                JSONRPCError(code=INVALID_PARAMS, message=f"Invalid Message payload: {exc}")
            ) from exc

    @staticmethod
    def _task_view(task: Task, history_length: int | None = None, *, include_artifacts: bool = True) -> Task:
        history = task.history if history_length is None else task.history[-history_length:] if history_length else ()
        return msgspec.structs.replace(
            task, history=history, artifacts=task.artifacts if include_artifacts else (), owner_id=None
        )

    @staticmethod
    def _status_update(task: Task) -> TaskStatusUpdateEvent:
        return TaskStatusUpdateEvent(
            task_id=task.task_id,
            context_id=task.context_id,
            status=task.status,
            final=task.status.state in TERMINAL_A2A_STATES,
        )

    @staticmethod
    def _ends_stream(update: A2ATaskUpdate, *, stop_on_interrupt: bool) -> bool:
        return isinstance(update, TaskStatusUpdateEvent) and (
            update.final or (stop_on_interrupt and update.status.state in {"input-required", "auth-required"})
        )

    @staticmethod
    def _scoped_owner(context: AgentContext | None, tenant: str) -> str:
        identity = context.identity if context is not None else None
        effective_tenant = tenant or (identity.tenant_id if identity is not None else "default")
        owner: tuple[str | None, ...]
        if identity is None or not identity.is_authenticated:
            owner = ("anonymous", effective_tenant)
        elif identity.user_id is not None:
            owner = ("authenticated", effective_tenant, "user_id", identity.user_id)
        elif identity.email is not None:
            owner = ("authenticated", effective_tenant, "email", identity.email)
        else:
            owner = ("authenticated", effective_tenant, "client_cert_subject", identity.client_cert_subject)
        return "a2a_" + base64.urlsafe_b64encode(encode_json_bytes(owner)).decode("ascii")

    @staticmethod
    def _validate_history_length(history_length: int | None) -> None:
        if history_length is not None and history_length < 0:
            raise JSONRPCException(JSONRPCError(code=INVALID_PARAMS, message="History length cannot be negative"))

    @staticmethod
    def _status_frame(update: TaskStatusUpdateEvent) -> SseFrame:
        return SseFrame(event=update.kind, data=encode_json_bytes(update))


def get_owner_key(context: AgentContext | None) -> str:
    """Derive caller ownership key from AgentContext identity."""
    if context is not None:
        key = context.identity.owner_key()
        if key:
            return key
    return "default:anonymous"


def serialize_struct(obj: Any) -> dict[str, Any]:
    """Serialize msgspec Struct to a standard Python dictionary."""
    return cast("dict[str, Any]", to_json_builtins(obj))
