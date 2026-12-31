"""Task execution context, structured lifecycle events, bounded event log, and SSE formatting."""

import asyncio
import collections
import contextlib
import contextvars
import logging
import threading
import time
import uuid
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import msgspec

from vertebra.framework.queues.base import JobCancelledError, TaskLane
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Generator

    from vertebra.agent.core.sse import SseStreamBroker
    from vertebra.framework.realtime.streams import StreamBody

__all__ = (
    "QueueEvent",
    "QueueEventLog",
    "TaskExecutionContext",
    "beat",
    "bind_task_context",
    "format_sse_event",
    "get_current_task_context",
    "publish_task_event",
    "publish_task_log",
    "publish_task_progress",
    "require_current_task_context",
)

logger = logging.getLogger(__name__)

_TERMINAL_EVENT_TYPES: Final[frozenset[str]] = frozenset(
    {"completed", "failed", "dead_lettered", "cancelled", "expired"}
)

_CURRENT_TASK_CONTEXT: "contextvars.ContextVar[TaskExecutionContext | None]" = contextvars.ContextVar(
    "vertebra_task_execution_context",
    default=None,
)


class QueueEvent(msgspec.Struct, frozen=True, kw_only=True):
    """Structured task lifecycle, progress, log, or custom event."""

    event_id: str
    task_id: str
    event_type: str
    sequence: int = 0
    task_name: str = ""
    queue: str | None = None
    lane: str | None = None
    worker_id: str | None = None
    attempt: int = 1
    payload: dict[str, Any] = msgspec.field(default_factory=dict)
    created_at: float = 0.0


class TaskExecutionContext:
    """Execution-scoped context bound while a worker or service executes a task envelope."""

    __slots__ = (
        "_attempt",
        "_backend_cancelled",
        "_beat_detail",
        "_cancel_reason",
        "_cancelled",
        "_claim_lost",
        "_event_log",
        "_lane",
        "_last_beat_at",
        "_max_retries",
        "_on_beat",
        "_queue",
        "_task_id",
        "_task_name",
        "_worker_id",
    )

    def __init__(
        self,
        *,
        task_id: str,
        task_name: str,
        lane: TaskLane = "io",
        queue: str | None = None,
        worker_id: str = "worker-0",
        attempt: int = 1,
        max_retries: int = 3,
        event_log: "QueueEventLog | None" = None,
        on_beat: "Callable[[str | None], None] | None" = None,
    ) -> None:
        self._task_id = task_id
        self._task_name = task_name
        self._lane: TaskLane = lane
        self._queue = queue
        self._worker_id = worker_id
        self._attempt = attempt
        self._max_retries = max_retries
        self._event_log = event_log
        self._on_beat = on_beat
        self._cancelled = asyncio.Event()
        self._cancel_reason: str | None = None
        self._claim_lost = False
        self._backend_cancelled = False
        self._last_beat_at = time.monotonic()
        self._beat_detail: str | None = None

    @property
    def task_id(self) -> str:
        """Unique identifier of the executing task."""
        return self._task_id

    @property
    def task_name(self) -> str:
        """Registered task name."""
        return self._task_name

    @property
    def queue(self) -> str | None:
        """Optional logical queue name."""
        return self._queue

    @property
    def lane(self) -> TaskLane:
        """Active execution lane."""
        return self._lane

    @property
    def worker_id(self) -> str:
        """Identifier of the worker executing this attempt."""
        return self._worker_id

    @property
    def attempt(self) -> int:
        """Current 1-based attempt number."""
        return self._attempt

    @property
    def max_retries(self) -> int:
        """Maximum configured attempts for this task."""
        return self._max_retries

    @property
    def is_cancelled(self) -> bool:
        """Return True once cancellation has been signalled on this execution context."""
        return self._cancelled.is_set()

    @property
    def is_claim_lost(self) -> bool:
        """Return True once this worker's visibility claim was reported lost."""
        return self._claim_lost

    @property
    def is_backend_cancelled(self) -> bool:
        """Return True when local cancellation already settled the backend record."""
        return self._backend_cancelled

    @property
    def cancel_reason(self) -> str | None:
        """Optional human-readable cancellation reason."""
        return self._cancel_reason

    @property
    def last_beat_at(self) -> float:
        """Monotonic timestamp of the most recent handler liveness beat."""
        return self._last_beat_at

    @property
    def beat_detail(self) -> str | None:
        """Optional detail string attached to the most recent liveness beat."""
        return self._beat_detail

    async def wait_cancelled(self) -> None:
        """Await until cancellation is signalled on this execution context."""
        await self._cancelled.wait()

    def raise_if_cancelled(self, message: str | None = None) -> None:
        """Raise ``JobCancelledError`` if cancellation has been signalled."""
        if self._cancelled.is_set():
            detail = message or self._cancel_reason or f"Task {self._task_id!r} was cancelled"
            raise JobCancelledError(detail, task_id=self._task_id)

    def mark_cancelled(self, reason: str | None = None, *, backend_cancelled: bool = False) -> None:
        """Signal cooperative cancellation on this execution context."""
        if backend_cancelled:
            self._backend_cancelled = True
        if reason is not None and self._cancel_reason is None:
            self._cancel_reason = reason
        self._cancelled.set()

    def mark_claim_lost(self, reason: str | None = None) -> None:
        """Signal visibility claim loss so the handler unwinds cooperatively without settling."""
        self._claim_lost = True
        if reason is not None and self._cancel_reason is None:
            self._cancel_reason = reason
        self._cancelled.set()

    def beat(self, detail: str | None = None) -> None:
        """Record a handler liveness beat with optional progress detail."""
        self._last_beat_at = time.monotonic()
        self._beat_detail = detail
        if self._on_beat is not None:
            self._on_beat(detail)

    async def progress(
        self,
        current: float,
        total: float | None = None,
        *,
        message: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> QueueEvent:
        """Emit a structured ``progress`` event for this task."""
        payload: dict[str, Any] = {"current": current}
        if total is not None:
            payload["total"] = total
            if total > 0:
                payload["percent"] = round((float(current) / float(total)) * 100.0, 2)
        if message is not None:
            payload["message"] = message
        if metadata:
            payload["metadata"] = dict(metadata)
        return await self.event("progress", payload)

    async def log(
        self,
        message: str,
        *,
        level: str = "info",
        metadata: Mapping[str, Any] | None = None,
    ) -> QueueEvent:
        """Emit a structured ``log`` event for this task."""
        payload: dict[str, Any] = {"message": message, "level": level}
        if metadata:
            payload["metadata"] = dict(metadata)
        return await self.event("log", payload)

    async def event(
        self,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
    ) -> QueueEvent:
        """Emit a custom lifecycle event bound to this task's identity and attempt metadata."""
        if self._event_log is not None:
            return await self._event_log.emit(
                self._task_id,
                event_type,
                payload,
                task_name=self._task_name,
                queue=self._queue,
                lane=self._lane,
                worker_id=self._worker_id,
                attempt=self._attempt,
            )
        return QueueEvent(
            event_id=uuid.uuid4().hex,
            task_id=self._task_id,
            event_type=event_type,
            sequence=0,
            task_name=self._task_name,
            queue=self._queue,
            lane=self._lane,
            worker_id=self._worker_id,
            attempt=self._attempt,
            payload=dict(payload or {}),
            created_at=time.time(),
        )


class QueueEventLog:
    """Bounded in-memory event ring with optional backend persistence and live subscriber fan-out."""

    __slots__ = (
        "_backend",
        "_events",
        "_lock",
        "_max_events",
        "_pending_persist",
        "_persist_batch_size",
        "_persist_events",
        "_sequence",
        "_stream_broker",
        "_subscribers",
    )

    def __init__(
        self,
        *,
        backend: Any = None,
        max_events: int = 2048,
        persist_events: bool = True,
        persist_batch_size: int = 1,
        stream_broker: "SseStreamBroker | None" = None,
    ) -> None:
        self._backend = backend
        self._max_events = max(1, max_events)
        self._persist_events = persist_events
        self._persist_batch_size = max(1, persist_batch_size)
        self._stream_broker = stream_broker
        self._lock = threading.Lock()
        self._events: collections.deque[QueueEvent] = collections.deque(maxlen=self._max_events)
        self._pending_persist: collections.deque[tuple[str, str, dict[str, Any], str, int]] = collections.deque()
        self._sequence = 0
        self._subscribers: set[tuple[asyncio.Queue[QueueEvent | None], str | None, str | None]] = set()

    @property
    def stream_broker(self) -> "SseStreamBroker | None":
        """Optional ``SseStreamBroker`` or ``HubStreamBroker`` receiving emitted task events."""
        return self._stream_broker

    @property
    def max_events(self) -> int:
        """Maximum number of events retained in the in-memory ring buffer."""
        return self._max_events

    @property
    def persist_events(self) -> bool:
        """Whether emitted events are persisted to capable backends."""
        return self._persist_events

    @property
    def persist_batch_size(self) -> int:
        """Number of events buffered before flushing to backend persistence."""
        return self._persist_batch_size

    async def flush(self) -> int:
        """Flush buffered events to backend persistence and return the flushed count."""
        append_fn: Callable[..., Any] | None = getattr(self._backend, "append_event", None)
        if not self._persist_events or not callable(append_fn):
            with self._lock:
                self._pending_persist.clear()
            return 0
        with self._lock:
            if not self._pending_persist:
                return 0
            batch = list(self._pending_persist)
            self._pending_persist.clear()
        flushed = 0
        max_seq = 0
        for idx, (task_id, event_type, persisted_payload, event_id, created_at_ms) in enumerate(batch):
            try:
                persisted = await append_fn(
                    task_id,
                    event_type,
                    persisted_payload,
                    event_id=event_id,
                    sequence=None,
                    created_at_ms=created_at_ms,
                )
                flushed += 1
                if isinstance(persisted, Mapping) and persisted.get("sequence") is not None:
                    max_seq = max(max_seq, int(persisted["sequence"]))
            except Exception:
                logger.exception(
                    "Failed to persist queue event %r for task %r",
                    event_type,
                    task_id,
                )
            except BaseException:
                with self._lock:
                    self._pending_persist.extendleft(reversed(batch[idx:]))
                    if max_seq > 0:
                        self._sequence = max(self._sequence, max_seq)
                raise
        if max_seq > 0:
            with self._lock:
                self._sequence = max(self._sequence, max_seq)
        return flushed

    async def emit(
        self,
        task_id: str,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
        *,
        task_name: str = "",
        queue: str | None = None,
        lane: str | None = None,
        worker_id: str | None = None,
        attempt: int = 1,
    ) -> QueueEvent:
        """Append an event to the ring, persist to capable backends, and fan out to subscribers."""
        with self._lock:
            self._sequence += 1
            seq = self._sequence
        event_id = uuid.uuid4().hex
        now = time.time()
        payload_dict = dict(payload or {})

        if self._persist_events:
            append_fn: Callable[..., Any] | None = getattr(self._backend, "append_event", None)
            if callable(append_fn):
                persisted_payload = {
                    "task_name": task_name,
                    "queue": queue,
                    "lane": lane,
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "data": payload_dict,
                }
                if self._persist_batch_size > 1:
                    should_flush = False
                    with self._lock:
                        self._pending_persist.append(
                            (task_id, event_type, persisted_payload, event_id, int(now * 1000))
                        )
                        should_flush = (
                            len(self._pending_persist) >= self._persist_batch_size
                            or event_type in _TERMINAL_EVENT_TYPES
                        )
                    if should_flush:
                        await self.flush()
                else:
                    try:
                        persisted = await append_fn(
                            task_id,
                            event_type,
                            persisted_payload,
                            event_id=event_id,
                            sequence=None,
                            created_at_ms=int(now * 1000),
                        )
                        if isinstance(persisted, Mapping) and persisted.get("sequence") is not None:
                            seq = int(persisted["sequence"])
                            with self._lock:
                                self._sequence = max(self._sequence, seq)
                    except Exception:
                        logger.exception(
                            "Failed to persist queue event %r for task %r",
                            event_type,
                            task_id,
                        )

        event = QueueEvent(
            event_id=event_id,
            task_id=task_id,
            event_type=event_type,
            sequence=seq,
            task_name=task_name,
            queue=queue,
            lane=lane,
            worker_id=worker_id,
            attempt=attempt,
            payload=payload_dict,
            created_at=now,
        )
        with self._lock:
            self._events.append(event)
            subscribers = tuple(self._subscribers) if self._subscribers else ()
        if subscribers:
            self._fanout(event, subscribers)
        if self._stream_broker is not None:
            self._publish_to_stream_broker(event)
        return event

    def emit_sync(
        self,
        task_id: str,
        event_type: str,
        payload: Mapping[str, Any] | None = None,
        *,
        task_name: str = "",
        queue: str | None = None,
        lane: str | None = None,
        worker_id: str | None = None,
        attempt: int = 1,
    ) -> QueueEvent:
        """Synchronously append an event to the ring, persist to sync-capable backends, and fan out."""
        with self._lock:
            self._sequence += 1
            seq = self._sequence
        event_id = uuid.uuid4().hex
        now = time.time()
        payload_dict = dict(payload or {})

        if self._persist_events:
            append_sync_fn: Callable[..., Any] | None = getattr(self._backend, "append_event_sync", None)
            if callable(append_sync_fn):
                persisted_payload = {
                    "task_name": task_name,
                    "queue": queue,
                    "lane": lane,
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "data": payload_dict,
                }
                try:
                    persisted = append_sync_fn(
                        task_id,
                        event_type,
                        persisted_payload,
                        event_id=event_id,
                        sequence=None,
                        created_at_ms=int(now * 1000),
                    )
                    if isinstance(persisted, Mapping) and persisted.get("sequence") is not None:
                        seq = int(persisted["sequence"])
                        with self._lock:
                            self._sequence = max(self._sequence, seq)
                except Exception:
                    logger.exception(
                        "Failed to synchronously persist queue event %r for task %r",
                        event_type,
                        task_id,
                    )

        event = QueueEvent(
            event_id=event_id,
            task_id=task_id,
            event_type=event_type,
            sequence=seq,
            task_name=task_name,
            queue=queue,
            lane=lane,
            worker_id=worker_id,
            attempt=attempt,
            payload=payload_dict,
            created_at=now,
        )
        with self._lock:
            self._events.append(event)
            subscribers = tuple(self._subscribers) if self._subscribers else ()
        if subscribers:
            self._fanout(event, subscribers)
        if self._stream_broker is not None:
            self._publish_to_stream_broker(event)
        return event

    async def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[QueueEvent]:
        """List matching events ordered by ascending sequence."""
        if self._pending_persist:
            await self.flush()
        backend_list_fn: Callable[..., Any] | None = getattr(self._backend, "list_events", None)
        if callable(backend_list_fn):
            raw_rows = await backend_list_fn(
                task_id,
                event_type=event_type,
                after_sequence=after_sequence,
                limit=limit,
            )
            if raw_rows:
                return [_coerce_queue_event(row) for row in raw_rows][:limit]

        with self._lock:
            events_snapshot = tuple(self._events)
        matched: list[QueueEvent] = []
        for evt in events_snapshot:
            if task_id is not None and evt.task_id != task_id:
                continue
            if event_type is not None and evt.event_type != event_type:
                continue
            if after_sequence is not None and evt.sequence <= after_sequence:
                continue
            matched.append(evt)
            if len(matched) >= limit:
                break
        return matched

    async def stream_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        replay: bool = True,
        stop_on_terminal: bool = False,
        max_events: int | None = None,
    ) -> "AsyncIterator[QueueEvent]":
        """Yield matching historical and live ``QueueEvent`` objects as an async stream."""
        subscriber_queue: asyncio.Queue[QueueEvent | None] = asyncio.Queue(maxsize=256)
        entry = (subscriber_queue, task_id, event_type)
        with self._lock:
            self._subscribers.add(entry)
        emitted = 0
        last_seq = after_sequence if after_sequence is not None else -1

        try:
            if replay:
                historical = await self.list_events(
                    task_id,
                    event_type=event_type,
                    after_sequence=after_sequence,
                    limit=max_events if max_events is not None else self._max_events,
                )
                for evt in historical:
                    last_seq = max(last_seq, evt.sequence)
                    emitted += 1
                    yield evt
                    if max_events is not None and emitted >= max_events:
                        return
                    if stop_on_terminal and evt.event_type in _TERMINAL_EVENT_TYPES:
                        return

            while True:
                live_evt = await subscriber_queue.get()
                if live_evt is None:
                    return
                if live_evt.sequence <= last_seq:
                    continue
                last_seq = live_evt.sequence
                emitted += 1
                yield live_evt
                if max_events is not None and emitted >= max_events:
                    return
                if stop_on_terminal and live_evt.event_type in _TERMINAL_EVENT_TYPES:
                    return
        finally:
            with self._lock:
                self._subscribers.discard(entry)

    def attach_sse(
        self,
        task_id: str | None = None,
        *,
        last_event_id: str = "",
        owner_id: str | None = None,
    ) -> "StreamBody":
        """Attach an SSE stream for ``task_id`` (or all tasks) via the stream broker or in-process log."""
        if self._stream_broker is not None:
            stream_id = task_id if task_id is not None else "*"
            replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "retained"
            return self._stream_broker.attach(
                stream_id,
                owner_id=owner_id,
                replay=replay,
                cursor=last_event_id,
            )
        return self._local_sse_stream(task_id, last_event_id=last_event_id)

    async def attach_sse_async(
        self,
        task_id: str | None = None,
        *,
        last_event_id: str = "",
        owner_id: str | None = None,
    ) -> "StreamBody":
        """Asynchronously attach an SSE stream, honoring shared-log replay on ``HubStreamBroker``."""
        broker = self._stream_broker
        if broker is not None:
            stream_id = task_id if task_id is not None else "*"
            replay: Literal["live", "cursor", "retained"] = "cursor" if last_event_id else "retained"
            attach_async = getattr(broker, "attach_async", None)
            if callable(attach_async):
                return await cast(
                    "Awaitable[StreamBody]",
                    attach_async(
                        stream_id,
                        owner_id=owner_id,
                        replay=replay,
                        cursor=last_event_id,
                    ),
                )
            return broker.attach(
                stream_id,
                owner_id=owner_id,
                replay=replay,
                cursor=last_event_id,
            )
        return self._local_sse_stream(task_id, last_event_id=last_event_id)

    async def aclose(self) -> None:
        """Flush buffered persisted events and signal all active subscribers to terminate."""
        try:
            await self.flush()
        finally:
            self.close()

    def close(self) -> None:
        """Signal all active event stream subscribers to terminate cleanly.

        Call ``aclose()`` during async shutdown to flush buffered persisted events first.
        """
        with self._lock:
            subscribers = tuple(self._subscribers)
            self._subscribers.clear()
        for sub_queue, _, _ in subscribers:
            _enqueue_subscriber_item(sub_queue, None)

    def _fanout(
        self,
        event: QueueEvent,
        subscribers: tuple[tuple[asyncio.Queue[QueueEvent | None], str | None, str | None], ...],
    ) -> None:
        for sub_queue, filter_task_id, filter_event_type in subscribers:
            if filter_task_id is not None and event.task_id != filter_task_id:
                continue
            if filter_event_type is not None and event.event_type != filter_event_type:
                continue
            _enqueue_subscriber_item(sub_queue, event)

    def _publish_to_stream_broker(self, event: QueueEvent) -> None:
        broker = self._stream_broker
        if broker is None:
            return
        sse_mod = ensure_module("vertebra.agent.core.sse")
        event_id = str(event.sequence) if event.sequence > 0 else event.event_id
        frame = sse_mod.SseFrame(
            id=event_id,
            event=event.event_type,
            data=encode_json_bytes(event),
        )
        terminal = event.event_type in _TERMINAL_EVENT_TYPES
        broker.publish(event.task_id, frame, terminal=terminal)
        broker.publish("*", frame, terminal=False)

    async def _local_sse_stream(
        self,
        task_id: str | None,
        *,
        last_event_id: str,
    ) -> "AsyncIterator[bytes]":
        after_sequence = int(last_event_id) if last_event_id.isdigit() else None
        async for evt in self.stream_events(
            task_id,
            after_sequence=after_sequence,
            replay=True,
            stop_on_terminal=task_id is not None,
        ):
            yield format_sse_event(evt)


def get_current_task_context() -> TaskExecutionContext | None:
    """Return the active ``TaskExecutionContext`` for the current async/thread task, or ``None``."""
    return _CURRENT_TASK_CONTEXT.get()


def require_current_task_context() -> TaskExecutionContext:
    """Return the active ``TaskExecutionContext`` or raise ``RuntimeError`` if none is bound."""
    ctx = _CURRENT_TASK_CONTEXT.get()
    if ctx is None:
        msg = "No active TaskExecutionContext in current execution scope"
        raise RuntimeError(msg)
    return ctx


@contextlib.contextmanager
def bind_task_context(context: TaskExecutionContext) -> "Generator[TaskExecutionContext]":
    """Bind ``context`` as the active ``TaskExecutionContext`` for the duration of the block."""
    token = _CURRENT_TASK_CONTEXT.set(context)
    try:
        yield context
    finally:
        _CURRENT_TASK_CONTEXT.reset(token)


async def publish_task_progress(
    current: float,
    total: float | None = None,
    *,
    message: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    strict: bool = False,
) -> QueueEvent | None:
    """Emit a progress event on the active task context, or no-op when ``strict=False``."""
    ctx = require_current_task_context() if strict else get_current_task_context()
    if ctx is None:
        return None
    return await ctx.progress(current, total, message=message, metadata=metadata)


async def publish_task_log(
    message: str,
    *,
    level: str = "info",
    metadata: Mapping[str, Any] | None = None,
    strict: bool = False,
) -> QueueEvent | None:
    """Emit a log event on the active task context, or no-op when ``strict=False``."""
    ctx = require_current_task_context() if strict else get_current_task_context()
    if ctx is None:
        return None
    return await ctx.log(message, level=level, metadata=metadata)


async def publish_task_event(
    event_type: str,
    payload: Mapping[str, Any] | None = None,
    *,
    strict: bool = False,
) -> QueueEvent | None:
    """Emit a custom event on the active task context, or no-op when ``strict=False``."""
    ctx = require_current_task_context() if strict else get_current_task_context()
    if ctx is None:
        return None
    return await ctx.event(event_type, payload)


def beat(detail: str | None = None, *, strict: bool = False) -> None:
    """Record a liveness beat on the active task context, or no-op when ``strict=False``."""
    ctx = require_current_task_context() if strict else get_current_task_context()
    if ctx is not None:
        ctx.beat(detail)


def format_sse_event(event: QueueEvent) -> bytes:
    """Serialize a ``QueueEvent`` as a UTF-8 Server-Sent Events frame."""
    event_id = str(event.sequence) if event.sequence > 0 else event.event_id
    data_bytes = encode_json_bytes(event)
    return f"id: {event_id}\nevent: {event.event_type}\ndata: ".encode() + data_bytes + b"\n\n"


def _enqueue_subscriber_item(
    sub_queue: asyncio.Queue[QueueEvent | None],
    item: QueueEvent | None,
) -> None:
    try:
        sub_queue.put_nowait(item)
    except asyncio.QueueFull:
        with contextlib.suppress(asyncio.QueueEmpty):
            sub_queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            sub_queue.put_nowait(item)


def _coerce_queue_event(raw: Any) -> QueueEvent:
    if isinstance(raw, QueueEvent):
        return raw
    raw_payload = raw.get("payload")
    decoded: Any = None
    if isinstance(raw_payload, (bytes, bytearray)):
        if raw_payload:
            with contextlib.suppress(msgspec.DecodeError):
                decoded = decode_json(bytes(raw_payload))
    elif isinstance(raw_payload, str):
        if raw_payload:
            with contextlib.suppress(msgspec.DecodeError):
                decoded = decode_json(raw_payload.encode("utf-8"))
    elif isinstance(raw_payload, Mapping):
        decoded = dict(raw_payload)

    task_name = ""
    queue: str | None = None
    lane: str | None = None
    worker_id: str | None = None
    attempt = 1
    payload_dict: dict[str, Any] = {}
    if isinstance(decoded, Mapping):
        if "data" in decoded and isinstance(decoded["data"], Mapping):
            task_name = str(decoded.get("task_name") or "")
            queue = str(decoded["queue"]) if decoded.get("queue") is not None else None
            lane = str(decoded["lane"]) if decoded.get("lane") is not None else None
            worker_id = str(decoded["worker_id"]) if decoded.get("worker_id") is not None else None
            attempt = int(decoded.get("attempt") or 1)
            payload_dict = dict(decoded["data"])
        else:
            payload_dict = dict(decoded)

    created_at_ms = raw.get("created_at_ms")
    created_at = float(created_at_ms) / 1000.0 if created_at_ms is not None else float(raw.get("created_at") or 0.0)
    return QueueEvent(
        event_id=str(raw.get("event_id") or uuid.uuid4().hex),
        task_id=str(raw.get("task_id") or ""),
        event_type=str(raw.get("event_type") or ""),
        sequence=int(raw.get("sequence") or 0),
        task_name=str(raw.get("task_name") or task_name),
        queue=raw.get("queue", queue),
        lane=raw.get("lane", lane),
        worker_id=raw.get("worker_id", worker_id),
        attempt=int(raw.get("attempt") or attempt),
        payload=payload_dict,
        created_at=created_at,
    )
