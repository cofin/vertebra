"""Engine-neutral channel fan-out, bounded replay, and capability stream bridges."""

import asyncio
import base64
import contextlib
import inspect
import threading
import weakref
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Buffer, Callable, Iterable
from typing import TYPE_CHECKING, Any, Self, cast

import msgspec

import vertebra._vertebra as _native
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.concurrency import running_loop_or_none
from vertebra.utils.serializers import (
    decode_json,
    decode_msgpack,
    encode_json_bytes,
    encode_msgpack_bytes,
)

if TYPE_CHECKING:
    from vertebra.db.cdc import ChangeEvent, ChangeFeed
    from vertebra.db.driver import AsyncChangeSource, AsyncNotificationSource, SyncNotificationSource

__all__ = (
    "ChannelBus",
    "ChannelEnvelope",
    "ChannelMessage",
    "pubsub_publish",
)

_NATIVE_PUBSUB_PUBLISH: Callable[[str, Buffer | str, str | None], int | None] | None = cast(
    "Callable[[str, Buffer | str, str | None], int | None] | None",
    vars(_native).get("pubsub_publish"),
)


def pubsub_publish(
    topic: str,
    payload: Buffer | str,
    idempotency_key: str | None = None,
) -> int | None:
    """Publish a payload to ``topic`` through the active Rust Pub/Sub bridge."""
    fn = _NATIVE_PUBSUB_PUBLISH
    if fn is None:
        fn = cast(
            "Callable[[str, Buffer | str, str | None], int | None]",
            vars(_native)["pubsub_publish"],
        )
    return fn(topic, payload, idempotency_key)


_ENVELOPE_PREFIX = b"vtb:env:"


class ChannelEnvelope(FrozenBaseStruct, frozen=True, gc=False):
    """Cross-node channel envelope stamped with origin_node_id for deduplication."""

    origin_node_id: str
    channel: str
    payload: bytes


class ChannelMessage(msgspec.Struct, frozen=True, gc=False):
    """Typed pub/sub message frame."""

    channel: str
    data: bytes


class ChannelBus:
    """Fan out local bytes and bridge notification or change-source capabilities."""

    __slots__ = (
        "_backend_kind",
        "_change_feed",
        "_change_source",
        "_closed_queues",
        "_history",
        "_listeners",
        "_lock",
        "_max_history",
        "_maxsize",
        "_native_pubsub",
        "_node_id",
        "_notification_source",
        "_pubsub_topic_prefix",
        "_pump_tasks",
        "_queues",
        "_running",
        "_subscribed_channels",
        "_subscribers",
        "_sync_notification_source",
    )

    def __init__(
        self,
        backend: "ChannelBus | str | None" = None,
        *,
        history: int = 0,
        notification_source: "AsyncNotificationSource | None" = None,
        sync_notification_source: "SyncNotificationSource | None" = None,
        change_source: "AsyncChangeSource | None" = None,
        change_feed: "ChangeFeed | None" = None,
        node_id: str | None = None,
        maxsize: int = 256,
        native_pubsub: bool = False,
        pubsub_topic_prefix: str = "",
    ) -> None:
        self._backend_kind: str = backend if isinstance(backend, str) else "memory"
        bus_backend = backend if isinstance(backend, ChannelBus) else None
        self._max_history = max(0, history)
        self._maxsize = max(1, maxsize)
        self._node_id = str(node_id) if node_id is not None else None
        self._native_pubsub = bool(native_pubsub or (bus_backend.native_pubsub if bus_backend is not None else False))
        self._pubsub_topic_prefix: str = pubsub_topic_prefix or (
            bus_backend._pubsub_topic_prefix if bus_backend is not None else ""
        )
        self._notification_source = (
            notification_source
            if notification_source is not None
            else (bus_backend.notification_source if bus_backend is not None else None)
        )
        self._sync_notification_source = (
            sync_notification_source
            if sync_notification_source is not None
            else (bus_backend.sync_notification_source if bus_backend is not None else None)
        )
        self._change_source = (
            change_source
            if change_source is not None
            else (bus_backend.change_source if bus_backend is not None else None)
        )
        self._change_feed = (
            change_feed if change_feed is not None else (bus_backend.change_feed if bus_backend is not None else None)
        )
        self._history: dict[str, deque[bytes]] = {}
        self._subscribers: dict[str, set[asyncio.Queue[tuple[str, bytes] | None]]] = {}
        self._subscribed_channels: set[str] = set()
        self._queues: dict[asyncio.Queue[tuple[str, bytes] | None], asyncio.AbstractEventLoop | None] = {}
        self._closed_queues: weakref.WeakSet[asyncio.Queue[tuple[str, bytes] | None]] = weakref.WeakSet()
        self._listeners: list[Callable[[str, bytes], None]] = []
        self._pump_tasks: list[asyncio.Task[None]] = []
        self._lock = threading.Lock()
        self._running = False
        if self._change_feed is not None:
            self._change_feed.add_listener(self._on_changefeed_event)

    @property
    def backend(self) -> Self:
        """Return this channel bus."""
        return self

    @property
    def backend_kind(self) -> str:
        """Return the logical backend kind string."""
        return self._backend_kind

    @property
    def node_id(self) -> str | None:
        """Return the unique origin node identifier for this bus if assigned."""
        return self._node_id

    @property
    def channels(self) -> tuple[str, ...]:
        """Return subscribed channels and retained history topics."""
        return tuple(sorted(self._subscribed_channels | self._history.keys()))

    @property
    def notification_source(self) -> "AsyncNotificationSource | None":
        """Return the attached notification capability."""
        return self._notification_source

    @property
    def sync_notification_source(self) -> "SyncNotificationSource | None":
        """Return the attached synchronous notification capability."""
        return self._sync_notification_source

    @property
    def change_source(self) -> "AsyncChangeSource | None":
        """Return the attached asynchronous change capability."""
        return self._change_source

    @property
    def change_feed(self) -> "ChangeFeed | None":
        """Return the feed used for local fan-in and spill hydration."""
        return self._change_feed

    @property
    def native_pubsub(self) -> bool:
        """Whether publications are forwarded to the active Rust Pub/Sub bridge."""
        return self._native_pubsub

    def start_pumps(self, *, change_channel: str | None = None) -> tuple[asyncio.Task[None], ...]:
        """Spawn background tasks pumping configured notification and change sources."""
        loop = running_loop_or_none()
        if loop is None:
            return ()
        self._pump_tasks = [task for task in self._pump_tasks if not task.done()]
        existing_names = {task.get_name() for task in self._pump_tasks}
        if self._notification_source is not None and "vertebra-channel-notify-pump" not in existing_names:
            self._pump_tasks.append(loop.create_task(self.pump_notifications(), name="vertebra-channel-notify-pump"))
        if self._change_source is not None and "vertebra-channel-change-pump" not in existing_names:
            self._pump_tasks.append(
                loop.create_task(
                    self.pump_change_source(channel=change_channel),
                    name="vertebra-channel-change-pump",
                )
            )
        return tuple(self._pump_tasks)

    async def stop_pumps(self) -> None:
        """Cancel and await any active notification and change-source pump tasks."""
        tasks = list(self._pump_tasks)
        self._pump_tasks.clear()
        if not tasks:
            return
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    def add_listener(self, listener: Callable[[str, bytes], None]) -> None:
        """Register an immediate callback for local message arrivals."""
        if listener not in self._listeners:
            self._listeners.append(listener)

    def remove_listener(self, listener: Callable[[str, bytes], None]) -> None:
        """Unregister an immediate callback."""
        if listener in self._listeners:
            self._listeners.remove(listener)

    async def on_startup(self) -> None:
        """Enable event streams for the application lifespan."""
        self._running = True

    async def on_shutdown(self) -> None:
        """Stop pump tasks, streams, and detach active subscriber queues."""
        self._running = False
        await self.stop_pumps()
        running_loop = running_loop_or_none()
        with self._lock:
            targets = list(self._queues.items())
            for queue, _ in targets:
                self._closed_queues.add(queue)
            self._queues.clear()
            self._subscribers.clear()
            self._subscribed_channels.clear()
        for queue, owner_loop in targets:
            self._deliver_to_owner(queue, owner_loop, None, running_loop)

    async def aclose(self) -> None:
        """Stop streams, close notification sources, and detach active subscriber queues."""
        await self.on_shutdown()
        if self._notification_source is not None:
            aclose_meth = getattr(self._notification_source, "aclose", None)
            if callable(aclose_meth):
                result = aclose_meth()
                if inspect.isawaitable(result):
                    await result
                return
            close_meth = getattr(self._notification_source, "close", None)
            if callable(close_meth):
                result = close_meth()
                if inspect.isawaitable(result):
                    await result

    def close(self) -> None:
        """Synchronously stop streams and close sync notification sources."""
        self._running = False
        if self._sync_notification_source is not None:
            close_meth = getattr(self._sync_notification_source, "close", None)
            if callable(close_meth):
                close_meth()

    async def publish(self, data: bytes | str, channels: Iterable[str]) -> None:
        """Forward publications to optional transports and fan out locally once."""
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        shared_feed = (
            self._change_feed is not None
            and self._notification_source is not None
            and getattr(self._notification_source, "change_feed", None) is self._change_feed
        )
        for channel in channels:
            if not shared_feed:
                self._fan_in_local(channel, payload)
            if self._native_pubsub:
                self._forward_native_pubsub(channel, payload)
            if self._notification_source is not None:
                await self._notification_source.publish(channel, self._encode_wire_payload(channel, payload))
            elif self._sync_notification_source is not None:
                self._sync_notification_source.publish(channel, self._encode_wire_payload(channel, payload))

    def publish_sync(self, data: bytes | str, channels: Iterable[str]) -> None:
        """Forward publications synchronously to optional transports and fan out locally."""
        payload = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        for channel in channels:
            self._fan_in_local(channel, payload)
            if self._native_pubsub:
                self._forward_native_pubsub(channel, payload)
            if self._sync_notification_source is not None:
                self._sync_notification_source.publish(channel, self._encode_wire_payload(channel, payload))

    async def subscribe(self, channels: Iterable[str]) -> None:
        """Register topics with the transport and attach active stream queues."""
        topics = tuple(channels)
        if self._notification_source is not None:
            await self._notification_source.subscribe(topics)
        elif self._sync_notification_source is not None:
            self._sync_notification_source.subscribe(topics)
        with self._lock:
            for channel in topics:
                self._subscribed_channels.add(channel)
                self._subscribers.setdefault(channel, set()).update(self._queues)

    def close_subscriber(self, queue: asyncio.Queue[tuple[str, bytes] | None]) -> None:
        """Mark a subscriber queue as closed, signal termination, and evict references."""
        with self._lock:
            self._closed_queues.add(queue)
            was_registered = queue in self._queues
            owner_loop = self._queues.pop(queue, None)
            for queues in self._subscribers.values():
                queues.discard(queue)
            self._evict_closed_subscribers_locked()
        if was_registered:
            self._deliver_to_owner(queue, owner_loop, None, running_loop_or_none())

    async def subscribe_messages(self, channels: Iterable[str]) -> AsyncIterator[ChannelMessage]:
        """Subscribe to ``channels``, yield typed ``ChannelMessage`` items, and clean up on exit."""
        topics = tuple(channels)
        topic_set = frozenset(topics)
        if not self._running:
            await self.on_startup()
        await self.subscribe(topics)
        queue = self._register_stream_queue()
        try:
            while self._running:
                item = await queue.get()
                if item is None:
                    break
                channel, payload = item
                if channel in topic_set and channel in self._subscribed_channels:
                    yield ChannelMessage(channel=channel, data=payload)
        finally:
            self.close_subscriber(queue)

    @contextlib.asynccontextmanager
    async def subscription(self, channels: Iterable[str]) -> AsyncGenerator[AsyncIterator[ChannelMessage]]:
        """Context-managed typed pub/sub stream guaranteeing immediate subscriber cleanup."""
        stream = self.subscribe_messages(channels)
        try:
            yield stream
        finally:
            aclose_fn = getattr(stream, "aclose", None)
            if callable(aclose_fn):
                await cast("Awaitable[Any]", aclose_fn())

    async def unsubscribe(self, channels: Iterable[str]) -> None:
        """Detach topics from the transport and active stream queues."""
        topics = tuple(channels)
        if self._notification_source is not None:
            await self._notification_source.unsubscribe(topics)
        elif self._sync_notification_source is not None:
            self._sync_notification_source.unsubscribe(topics)
        with self._lock:
            for channel in topics:
                self._subscribed_channels.discard(channel)
                self._subscribers.pop(channel, None)
            self._evict_closed_subscribers_locked()

    async def stream_events(self) -> AsyncGenerator[tuple[str, bytes], None]:
        """Yield publications until shutdown, releasing the queue on disconnect."""
        queue = self._register_stream_queue()
        try:
            while self._running:
                item = await queue.get()
                if item is None:
                    break
                if item[0] in self._subscribed_channels:
                    yield item
        finally:
            self._unregister_stream_queue(queue)

    async def get_history(self, channel: str, limit: int | None = None) -> list[bytes]:
        """Return retained publications, optionally limited to the latest entries."""
        items = list(self._history.get(channel, ()))
        return items[-limit:] if limit is not None and limit > 0 else items

    def _unpack_envelope(self, channel: str, payload: bytes) -> tuple[str, bytes] | None:
        """Extract stamped cross-node frame, dropping events originating from this node."""
        if payload.startswith(_ENVELOPE_PREFIX):
            try:
                env = decode_msgpack(payload[len(_ENVELOPE_PREFIX) :], type=ChannelEnvelope)
            except (msgspec.DecodeError, msgspec.ValidationError):
                pass
            else:
                if self._node_id is not None and env.origin_node_id == self._node_id:
                    return None
                return env.channel, env.payload
        return channel, payload

    async def pump_notifications(self, source: "AsyncNotificationSource | None" = None) -> None:
        """Consume notification frames, hydrating feed envelopes and binary wrappers."""
        resolved = source if source is not None else self._notification_source
        if resolved is None:
            return
        async for event in resolved.listen():
            if event.sender_id is not None and event.sender_id == self._node_id:
                continue
            extracted = self._unpack_envelope(event.channel, event.payload)
            if extracted is None:
                continue
            channel, payload = extracted
            if payload.startswith(b"b64:"):
                self._fan_in_local(channel, base64.b64decode(payload[4:]))
            else:
                if self._change_feed is not None and payload.lstrip().startswith(b"{"):
                    try:
                        envelope = decode_json(payload)
                    except (ValueError, UnicodeDecodeError):
                        envelope = None
                    if isinstance(envelope, dict) and {"event_id", "channel", "operation"} <= envelope.keys():
                        change = (
                            await asyncio.to_thread(self._change_feed.hydrate_notification, payload)
                            if self._change_feed.store is not None
                            else self._change_feed.hydrate_notification(payload)
                        )
                        channel, payload = self._decode_change_event(change)
                self._fan_in_local(channel, payload)

    async def pump_change_source(
        self, source: "AsyncChangeSource | None" = None, *, channel: str | None = None
    ) -> None:
        """Consume CDC frames while preserving independent shared-feed observation.

        A shared feed already delivers on the event topic. A different channel
        override adds one delivery there; an equal override avoids a duplicate.
        """
        resolved = source if source is not None else self._change_source
        if resolved is None:
            return
        shared_feed = self._change_feed is not None and getattr(resolved, "change_feed", None) is self._change_feed
        async for event in resolved.stream():
            topic, payload = self._decode_change_event(event)
            if not shared_feed or (channel is not None and channel != topic):
                self._fan_in_local(channel if channel is not None else topic, payload)

    def _forward_native_pubsub(self, channel: str, payload: bytes) -> None:
        topic = f"{self._pubsub_topic_prefix}{channel}" if self._pubsub_topic_prefix else channel
        with contextlib.suppress(KeyError, RuntimeError):
            pubsub_publish(topic, payload)

    def _encode_wire_payload(self, channel: str, payload: bytes) -> bytes:
        """Wrap ``payload`` in a stamped ``ChannelEnvelope`` when ``node_id`` is configured."""
        if self._node_id is None:
            return payload
        envelope = ChannelEnvelope(origin_node_id=self._node_id, channel=channel, payload=payload)
        return _ENVELOPE_PREFIX + encode_msgpack_bytes(envelope)

    def _register_stream_queue(self) -> asyncio.Queue[tuple[str, bytes] | None]:
        """Attach a stream queue to all subscribed topics with bounded backpressure."""
        queue: asyncio.Queue[tuple[str, bytes] | None] = asyncio.Queue(maxsize=self._maxsize)
        owner_loop = running_loop_or_none()
        with self._lock:
            self._queues[queue] = owner_loop
            for channel in self._subscribed_channels:
                self._subscribers.setdefault(channel, set()).add(queue)
        return queue

    def _unregister_stream_queue(self, queue: asyncio.Queue[tuple[str, bytes] | None]) -> None:
        """Detach a stream queue from every topic."""
        with self._lock:
            self._closed_queues.add(queue)
            self._queues.pop(queue, None)
            for queues in self._subscribers.values():
                queues.discard(queue)
            self._evict_closed_subscribers_locked()

    def _evict_closed_subscribers(self) -> None:
        """Remove closed subscriber queues and empty topic buckets from internal registries."""
        with self._lock:
            self._evict_closed_subscribers_locked()

    def _evict_closed_subscribers_locked(self) -> None:
        if self._closed_queues:
            for closed in tuple(self._closed_queues):
                self._queues.pop(closed, None)
                for topic_queues in self._subscribers.values():
                    topic_queues.discard(closed)
        empty_topics = [topic for topic, topic_queues in self._subscribers.items() if not topic_queues]
        for topic in empty_topics:
            self._subscribers.pop(topic, None)

    @staticmethod
    def _enqueue_or_evict(
        queue: asyncio.Queue[tuple[str, bytes] | None],
        item: tuple[str, bytes] | None,
    ) -> None:
        try:
            queue.put_nowait(item)
        except asyncio.QueueFull:
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(item)

    def _deliver_to_owner(
        self,
        queue: asyncio.Queue[tuple[str, bytes] | None],
        owner_loop: asyncio.AbstractEventLoop | None,
        item: tuple[str, bytes] | None,
        running_loop: asyncio.AbstractEventLoop | None,
    ) -> None:
        if owner_loop is not None and owner_loop is not running_loop:
            if not owner_loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    owner_loop.call_soon_threadsafe(self._enqueue_or_evict, queue, item)
            return
        self._enqueue_or_evict(queue, item)

    @staticmethod
    def _decode_change_event(event: "ChangeEvent") -> tuple[str, bytes]:
        if event.operation == "PUBLISH" and isinstance(event.payload.get("data_b64"), str):
            return str(event.payload.get("channel", event.channel)), base64.b64decode(event.payload["data_b64"])
        return event.channel, encode_json_bytes(event)

    def _on_changefeed_event(self, event: "ChangeEvent") -> None:
        channel, payload = self._decode_change_event(event)
        self._fan_in_local(channel, payload)

    def _fan_in_local(self, channel: str, payload: bytes) -> None:
        if self._max_history > 0:
            ring = self._history.get(channel)
            if ring is None:
                ring = deque(maxlen=self._max_history)
                self._history[channel] = ring
            ring.append(payload)
        for listener in tuple(self._listeners):
            with contextlib.suppress(Exception):
                listener(channel, payload)
        with self._lock:
            subscribers = self._subscribers.get(channel)
            if not subscribers:
                return
            targets = [(queue, self._queues[queue]) for queue in subscribers if queue in self._queues]
        if not targets:
            return
        running_loop = running_loop_or_none()
        item = (channel, payload)
        for queue, owner_loop in targets:
            self._deliver_to_owner(queue, owner_loop, item, running_loop)
