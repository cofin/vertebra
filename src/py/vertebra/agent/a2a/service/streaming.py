"""Wire streams, replay windows, and task settlement notifications."""

import asyncio
import contextlib
import secrets
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Sequence
from contextvars import ContextVar
from typing import TYPE_CHECKING

from vertebra.agent.a2a.models import A2ATaskUpdate, Task, TaskArtifactUpdateEvent, TaskStatusUpdateEvent
from vertebra.agent.a2a.tasks import TaskReservation
from vertebra.agent.core.jsonrpc import INTERNAL_ERROR, JSONRPCError, JSONRPCException
from vertebra.agent.core.sse import SseFrame, SseReplay, SseReplayGapError, SseSubscription
from vertebra.agent.core.sse_hub import HubStreamBroker, StreamBody, hub_stream_broker, hub_transport_ready
from vertebra.utils.concurrency import CancelScope, ClosedResourceError, EndOfStream, MemoryReceiveStream
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.agent.a2a.service.core import A2AService

__all__ = (
    "HUB_WIRE",
    "HubWireRequest",
    "attach_wire_stream",
    "close_stream",
    "close_wire_stream",
    "decode_update",
    "follow_updates",
    "frames_as_bytes",
    "message_frames",
    "open_wire_stream",
    "poll_updates",
    "publish_event",
    "publish_wire",
    "replay_from",
    "replay_window_error",
    "resolve_hub_broker",
    "task_updates",
    "track_topic",
)


class HubWireRequest:
    """Request from an SSE binding that the next task stream it opens also opens a hub stream.

    ``A2AHttpHandler`` sets one in ``HUB_WIRE`` around a v1.0 streaming call; the
    service opens the hub stream before the task's next publish and records it here.
    """

    __slots__ = ("owner_id", "stream_id", "version")

    def __init__(self, version: str) -> None:
        self.version = version
        self.stream_id: str | None = None
        self.owner_id = ""

    def open_for(self, service: "A2AService", owner_id: str) -> Callable[[str], None]:
        """Return the hook that opens this request's hub stream for a task id, once."""

        def open_stream(task_id: str) -> None:
            if self.stream_id is None:
                self.owner_id = owner_id
                self.stream_id = service.open_wire_stream(task_id, owner_id, self.version)

        return open_stream


HUB_WIRE: ContextVar[HubWireRequest | None] = ContextVar("vertebra_a2a_hub_wire", default=None)
_EVENT_MEMO_SIZE = 1024


class _SettlementWake:
    """Settlement signal that interrupts one stream reader on the reader's event loop."""

    __slots__ = ("fired", "loop", "scope", "task")

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.fired = False
        self.scope: CancelScope | None = None
        self.task: asyncio.Task[SseFrame] | None = None

    def notify(self, task: Task) -> None:
        """Schedule the wake on the reader's loop; callable from any thread."""
        del task
        with contextlib.suppress(RuntimeError):
            self.loop.call_soon_threadsafe(self._fire)

    def _fire(self) -> None:
        self.fired = True
        if self.scope is not None:
            self.scope.cancel()
        if self.task is not None and not self.task.done():
            self.task.cancel()


def resolve_hub_broker(service: "A2AService") -> HubStreamBroker | None:
    """Hub broker for wire SSE streams, resolved on first use; ``None`` off a native mount.

    A Redis or Valkey ``cache_url`` turns on shared mode, so the stream log is shared
    across ingress processes.
    """
    if not service._hub_checked:
        service._hub_checked = True
        if service._native_mount and not service._python_streams and hub_transport_ready():
            service._hub_broker = hub_stream_broker(
                namespace="a2a",
                cache_store=service._ensure_owned_sync_cache(service.config.cache_url)
                if service.config.cache_url is not None
                else None,
                replay_capacity=service.stream_broker.replay_capacity,
                ttl_seconds=float(service.config.task_ttl_seconds),
            )
    return service._hub_broker


def open_wire_stream(service: "A2AService", task_id: str, owner_id: str, version: str) -> str:
    """Open a fresh hub topic for one SSE stream of ``task_id`` and return its stream id.

    ``publish_event`` encodes each event of the task once per open
    version and publishes it to every open stream of that version. Opening the
    stream before the task's next publish makes retained replay start exactly there.
    """
    hub = service.hub_broker
    if hub is None:
        raise RuntimeError("A2A hub streams require a native mount with the hub transport ready")
    stream_id = f"{task_id}:{version}:{secrets.token_hex(6)}"
    hub.open_topic(stream_id, owner_id=owner_id)
    with service._events_lock:
        streams = service._wire_streams.get(task_id)
        service._wire_streams[task_id] = {**streams, stream_id: version} if streams else {stream_id: version}
        service._wire_stream_tasks[stream_id] = task_id
    return stream_id


def close_wire_stream(service: "A2AService", stream_id: str) -> None:
    """Stop publishing to one hub stream and drop its topic."""
    with service._events_lock:
        task_id = service._wire_stream_tasks.pop(stream_id, None)
        streams = service._wire_streams.get(task_id) if task_id is not None else None
        if task_id is not None and streams is not None and stream_id in streams:
            remaining = {key: value for key, value in streams.items() if key != stream_id}
            if remaining:
                service._wire_streams[task_id] = remaining
            else:
                del service._wire_streams[task_id]
    hub = service._hub_broker
    if hub is not None:
        hub.close_session(stream_id)


def attach_wire_stream(
    service: "A2AService",
    stream_id: str,
    owner_id: str,
    *,
    prelude: Sequence[SseFrame] = (),
    resume_seq: int = 0,
    envelope: tuple[bytes, bytes] | None = None,
    end_on_pause: bool = False,
) -> StreamBody:
    """Return the hub subscription for a stream opened with ``open_wire_stream``; it closes on detach."""
    hub = service.hub_broker
    if hub is None:
        raise RuntimeError("A2A hub streams require a native mount with the hub transport ready")
    return hub.attach(
        stream_id,
        owner_id=owner_id,
        replay="retained",
        prelude=prelude,
        resume_seq=resume_seq,
        envelope=envelope,
        end_on_pause=end_on_pause,
        on_detach=service.close_wire_stream,
        evict_on_detach=True,
    )


async def message_frames(
    service: "A2AService", reservation: TaskReservation, owner_id: str, initial_frame: SseFrame | None
) -> AsyncGenerator[SseFrame]:
    """Yield the frames of a message stream whose reservation already settled, or follow it in Python."""
    task_id = reservation.task.task_id
    replay, cursor = await replay_from(service, task_id, initial_frame.id if initial_frame is not None else "")
    initial = [initial_frame, *replay] if initial_frame is not None else replay
    if reservation.settled:
        for frame in initial:
            yield frame
        return
    async with task_updates(service, task_id, owner_id, cursor, stop_on_interrupt=True) as updates:
        for frame in initial:
            yield frame
        async for frame, _ in updates:
            yield frame


async def frames_as_bytes(frames: AsyncGenerator[SseFrame]) -> AsyncIterator[bytes]:
    async with contextlib.aclosing(frames):
        async for frame in frames:
            yield frame.encode()


async def replay_from(service: "A2AService", task_id: str, last_event_id: str = "") -> tuple[SseReplay, str]:
    """Return the frames retained after a cursor and the cursor a reader continues from.

    An unknown or evicted cursor replays every retained frame.
    """
    replay = await service.stream_broker.areplay_after(task_id, last_event_id)
    return replay, replay[-1].id if replay else last_event_id


@contextlib.asynccontextmanager
async def task_updates(
    service: "A2AService", task_id: str, owner_id: str, cursor: str, *, stop_on_interrupt: bool = False
) -> AsyncGenerator[AsyncIterator[tuple[SseFrame, A2ATaskUpdate]]]:
    """Subscribe to a task's frames after `cursor` and yield the reader of `(frame, update)` pairs.

    The subscription opens on entry, so frames published while the caller yields its snapshot are
    read afterwards. A local broker is followed and a settlement wakes the reader; a shared cache
    broker is polled every 50 ms, because frames published by another worker never reach this one.
    """
    if service._shared_replay:
        stream, _ = service.stream_broker.subscribe(task_id)
        try:
            async with contextlib.aclosing(
                poll_updates(service, task_id, owner_id, stream, cursor, stop_on_interrupt=stop_on_interrupt)
            ) as polled:
                yield polled
        finally:
            stream.close()
        return
    wake = _SettlementWake(asyncio.get_running_loop())
    subscription = service.stream_broker.follow(task_id, cursor)
    try:
        async with contextlib.aclosing(
            follow_updates(service, task_id, owner_id, subscription, cursor, wake, stop_on_interrupt=stop_on_interrupt)
        ) as followed:
            yield followed
    finally:
        service.task_store.unwatch_settlement(task_id, wake.notify)
        await subscription.aclose()


async def follow_updates(
    service: "A2AService",
    task_id: str,
    owner_id: str,
    subscription: SseSubscription,
    cursor: str,
    wake: _SettlementWake,
    *,
    stop_on_interrupt: bool,
) -> AsyncGenerator[tuple[SseFrame, A2ATaskUpdate]]:
    store = service.task_store
    store.watch_settlement(task_id, owner_id, wake.notify)
    while True:
        if not wake.fired:
            frame: SseFrame | None = None
            try:
                if asyncio.current_task() is not None:
                    async with CancelScope() as scope:
                        wake.scope = scope
                        frame = await anext(subscription)
                else:
                    step_task: asyncio.Task[SseFrame] = asyncio.ensure_future(anext(subscription))
                    wake.task = step_task
                    try:
                        frame = await step_task
                    except asyncio.CancelledError:
                        if not wake.fired:
                            raise
            except StopAsyncIteration:
                return
            except SseReplayGapError:
                raise replay_window_error(service, task_id, owner_id) from None
            finally:
                wake.scope = None
                wake.task = None
            if frame is not None:
                cursor = frame.id or cursor
                update = decode_update(service, frame)
                yield frame, update
                if service._ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                    return
                continue
        wake.fired = False
        store.watch_settlement(task_id, owner_id, wake.notify, next_message=True)
        settled = service._status_update(store.get(task_id, owner_id))
        if not service._ends_stream(settled, stop_on_interrupt=stop_on_interrupt):
            continue
        retained = await service.stream_broker.areplay_after_checked(task_id, cursor)
        if retained is None:
            raise replay_window_error(service, task_id, owner_id)
        for frame in retained:
            update = decode_update(service, frame)
            yield frame, update
            if service._ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                return
        yield service._status_frame(settled), settled
        return


async def poll_updates(
    service: "A2AService",
    task_id: str,
    owner_id: str,
    stream: MemoryReceiveStream[SseFrame],
    cursor: str,
    *,
    stop_on_interrupt: bool,
) -> AsyncGenerator[tuple[SseFrame, A2ATaskUpdate]]:
    while True:
        retained = await service.stream_broker.areplay_after_checked(task_id, cursor)
        if retained is None:
            raise replay_window_error(service, task_id, owner_id)
        if retained:
            for frame in retained:
                cursor = frame.id
                update = decode_update(service, frame)
                yield frame, update
                if service._ends_stream(update, stop_on_interrupt=stop_on_interrupt):
                    return
            continue

        settled = service._status_update(await service._store(service.task_store.get, task_id, owner_id))
        if service._ends_stream(settled, stop_on_interrupt=stop_on_interrupt):
            yield service._status_frame(settled), settled
            return
        with contextlib.suppress(TimeoutError):
            try:
                await stream.receive(timeout=0.05)
            except (EndOfStream, ClosedResourceError):
                return


def replay_window_error(service: "A2AService", task_id: str, owner_id: str) -> JSONRPCException:
    authoritative = service.task_store.get(task_id, owner_id)
    return JSONRPCException(
        JSONRPCError(
            code=INTERNAL_ERROR,
            message="A2A stream exceeded its replay window. Retrieve the current task to reconcile.",
            data={"taskId": task_id, "state": authoritative.status.state},
        )
    )


def publish_event(
    service: "A2AService",
    task_id: str,
    event: TaskStatusUpdateEvent | TaskArtifactUpdateEvent,
) -> SseFrame:
    """Encode one event once, remember it for in-process readers, and publish its frame.

    The memo maps `id(frame)` to `(frame, event)` and holds the frame, so the id is not reused
    while the entry lives. Single dict operations are atomic on every supported build; the cap
    and topic bookkeeping tolerate a concurrent publisher evicting one extra entry.
    """
    if service._wire_streams:
        publish_wire(service, task_id, event)
    frame = SseFrame(id=service.task_store.next_event_id(task_id), event=event.kind, data=encode_json_bytes(event))
    with service._events_lock:
        events = service._recent_events
        events[id(frame)] = (frame, event)
        if len(events) > _EVENT_MEMO_SIZE:
            with contextlib.suppress(KeyError):
                events.popitem(last=False)
    overflow = None if task_id in service._stream_topics else track_topic(service, task_id)
    service.stream_broker.publish(task_id, frame)
    if overflow is not None:
        service.stream_broker.close_session(overflow)
    return frame


def publish_wire(service: "A2AService", task_id: str, event: TaskStatusUpdateEvent | TaskArtifactUpdateEvent) -> None:
    """Encode ``event`` once per open wire version and publish it to every open hub stream of the task."""
    streams = service._wire_streams.get(task_id)
    hub = service._hub_broker
    if not streams or hub is None:
        return
    terminal = service._ends_stream(event, stop_on_interrupt=False)
    pause = not terminal and service._ends_stream(event, stop_on_interrupt=True)
    payloads: dict[str, bytes] = {}
    for stream_id, version in streams.items():
        payload = payloads.get(version)
        if payload is None:
            payload = payloads[version] = service._wire_encoders[version](event)
        if version == "0.3":
            hub.publish_event(stream_id, event.kind, payload, terminal=terminal, pause=pause)
        else:
            hub.publish_event(stream_id, "", payload, terminal=terminal, pause=pause, assign_id=False)


def track_topic(service: "A2AService", task_id: str) -> str | None:
    """Track a task's replay topic.

    Returns:
        The oldest tracked topic when tracking exceeds the store capacity, which happens only on a
        store that announces no evictions; the caller releases its replay buffer.
    """
    with service._events_lock:
        topics = service._stream_topics
        topics[task_id] = None
        if len(topics) <= service.task_store.max_tasks:
            return None
        oldest = next(iter(topics))
        del topics[oldest]
        return oldest


def decode_update(service: "A2AService", frame: SseFrame) -> A2ATaskUpdate:
    """Return the event a frame carries, from the in-process memo when this service published it."""
    with service._events_lock:
        entry = service._recent_events.get(id(frame))
    if entry is not None and entry[0] is frame:
        return entry[1]
    return decode_json(frame.data, type=A2ATaskUpdate)


def close_stream(service: "A2AService", task_id: str) -> None:
    """Release an evicted task's replay buffer and its hub topics."""
    with service._events_lock:
        service._stream_topics.pop(task_id, None)
        streams = service._wire_streams.pop(task_id, {})
        for stream_id in streams:
            service._wire_stream_tasks.pop(stream_id, None)
    service.stream_broker.close_session(task_id)
    hub = service._hub_broker
    if hub is not None:
        for stream_id in streams:
            hub.close_session(stream_id)
