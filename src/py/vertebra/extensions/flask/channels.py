"""Channels pub/sub backend with per-subscriber fan-out queues for Flask applications."""

import collections
import contextlib
import queue
import threading
import uuid
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.db.driver import InterfaceError
from vertebra.framework.realtime.channels import create_channels_backend
from vertebra.server.channels import ChannelBus
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from flask import Flask

    from vertebra.db.driver import SyncNotificationSource

__all__ = (
    "ChannelMessage",
    "ChannelsBackend",
    "attach_channels",
)


class ChannelMessage(msgspec.Struct, frozen=True, gc=False):
    """Typed pub/sub message frame."""

    channel: str
    """Channel name on which the message was published."""

    data: bytes
    """Raw UTF-8 or binary message payload."""


class ChannelsBackend:
    """Synchronous pub/sub channel backend for Flask with per-subscriber fan-out queues."""

    __slots__ = (
        "_bus",
        "_closed",
        "_maxsize",
        "_node_id",
        "_pending",
        "_pump_lock",
        "_pump_thread",
        "_sub_lock",
        "_subscribed_channels",
        "_subscribers",
        "_sync_notification_source",
    )

    def __init__(
        self,
        backend: str | ChannelBus | None = "memory",
        *,
        url: str | None = None,
        history: int = 0,
        sync_notification_source: "SyncNotificationSource | None" = None,
        node_id: str | None = None,
        bus: ChannelBus | None = None,
        maxsize: int = 256,
        **kwargs: Any,
    ) -> None:
        self._node_id = str(node_id) if node_id is not None else uuid.uuid4().hex
        self._closed = False
        self._maxsize = max(1, int(maxsize))
        self._subscribed_channels: set[str] = set()
        self._sub_lock = threading.Lock()
        self._subscribers: list[tuple[queue.Queue[ChannelMessage | None], frozenset[str] | None]] = []
        self._pending: collections.deque[ChannelMessage] = collections.deque(maxlen=self._maxsize)
        self._pump_lock = threading.Lock()
        self._pump_thread: threading.Thread | None = None
        if bus is not None:
            self._bus = bus
            self._sync_notification_source = bus.sync_notification_source
        else:
            self._bus = create_channels_backend(
                backend=backend,
                url=url,
                history=history,
                sync_notification_source=sync_notification_source,
                node_id=self._node_id,
                **kwargs,
            )
            self._sync_notification_source = self._bus.sync_notification_source
        self._bus.add_listener(self._on_bus_message)

    @property
    def bus(self) -> ChannelBus:
        """Underlying ``ChannelBus``."""
        return self._bus

    @property
    def node_id(self) -> str:
        """Node identifier."""
        return self._node_id

    @property
    def subscribed_channels(self) -> tuple[str, ...]:
        """Currently subscribed channels."""
        with self._sub_lock:
            return tuple(sorted(self._subscribed_channels))

    def publish(self, channel: str, message: bytes | str | dict[str, Any]) -> None:
        """Synchronously publish a message payload to channel."""
        if self._closed:
            msg = "Cannot publish on closed ChannelsBackend"
            raise InterfaceError(msg)
        raw = (
            encode_json_bytes(message)
            if isinstance(message, dict)
            else (message.encode("utf-8") if isinstance(message, str) else bytes(message))
        )
        self._bus.publish_sync(raw, [channel])

    def subscribe(self, channels: "Iterable[str]") -> None:
        """Synchronously subscribe to notification channels."""
        topics = tuple(channels)
        with self._sub_lock:
            self._subscribed_channels.update(topics)
        if self._sync_notification_source is not None:
            self._sync_notification_source.subscribe(topics)

    def unsubscribe(self, channels: "Iterable[str]") -> None:
        """Synchronously unsubscribe from notification channels."""
        topics = tuple(channels)
        with self._sub_lock:
            for t in topics:
                self._subscribed_channels.discard(t)
        if self._sync_notification_source is not None:
            self._sync_notification_source.unsubscribe(topics)

    def _is_closed(self) -> bool:
        return self._closed

    def listen(self, channels: "Iterable[str] | None" = None) -> "Iterator[ChannelMessage]":
        """Create an eagerly registered blocking fan-out iterator over ``ChannelMessage`` items."""
        if self._is_closed():
            return iter(())
        topic_filter: frozenset[str] | None = None
        if channels is not None:
            topics = tuple(channels)
            topic_filter = frozenset(topics)
            self.subscribe(topics)

        sub_queue: queue.Queue[ChannelMessage | None] = queue.Queue(maxsize=self._maxsize)
        with self._sub_lock:
            if self._is_closed():
                return iter(())
            if self._pending:
                remaining: collections.deque[ChannelMessage] = collections.deque(maxlen=self._maxsize)
                while self._pending:
                    pending_msg = self._pending.popleft()
                    if topic_filter is None or pending_msg.channel in topic_filter:
                        with contextlib.suppress(queue.Full):
                            sub_queue.put_nowait(pending_msg)
                    else:
                        remaining.append(pending_msg)
                self._pending = remaining
            self._subscribers.append((sub_queue, topic_filter))

        if self._sync_notification_source is not None:
            self._ensure_pump_thread()

        return _SubscriberIterator(self, sub_queue, topic_filter)

    def close(self) -> None:
        """Close sync channels backend, wake all active subscribers, and release resources."""
        with self._sub_lock:
            self._closed = True
            subscribers = list(self._subscribers)
            self._subscribers.clear()
            self._pending.clear()
            self._subscribed_channels.clear()
        for sub_queue, _ in subscribers:
            _enqueue_close_sentinel(sub_queue)
        self._bus.remove_listener(self._on_bus_message)
        self._bus.close()

    def _on_bus_message(self, ch: str, payload: bytes) -> None:
        """Fan out incoming messages to every matching subscriber queue."""
        msg = ChannelMessage(channel=ch, data=payload)
        with self._sub_lock:
            delivered = False
            for sub_queue, sub_channels in self._subscribers:
                target_filter = sub_channels if sub_channels is not None else self._subscribed_channels
                if not target_filter or ch in target_filter:
                    delivered = True
                    with contextlib.suppress(queue.Full):
                        sub_queue.put_nowait(msg)
            if not delivered and self._subscribed_channels and ch in self._subscribed_channels:
                self._pending.append(msg)

    def _subscribed_snapshot(self) -> frozenset[str]:
        with self._sub_lock:
            return frozenset(self._subscribed_channels)

    def _remove_subscriber(self, target_queue: queue.Queue[ChannelMessage | None]) -> None:
        with self._sub_lock:
            self._subscribers = [(q, chs) for q, chs in self._subscribers if q is not target_queue]

    def _ensure_pump_thread(self) -> None:
        """Start background pump forwarding remote SyncNotificationSource events into self._bus."""
        with self._pump_lock:
            if self._pump_thread is not None and self._pump_thread.is_alive():
                return
            thread = threading.Thread(
                target=self._pump_remote_notifications,
                name=f"vtb-flask-channels-{self._node_id[:8]}",
                daemon=True,
            )
            self._pump_thread = thread
            thread.start()

    def _pump_remote_notifications(self) -> None:
        """Consume cross-node notifications and fan them into self._bus without self-echo."""
        source = self._sync_notification_source
        if source is None:
            return
        with contextlib.suppress(Exception):
            for event in source.listen():
                if self._closed:
                    break
                if event.sender_id is not None and event.sender_id == self._node_id:
                    continue
                extracted = self._bus._unpack_envelope(event.channel, event.payload)
                if extracted is None:
                    continue
                ch, data = extracted
                self._bus._fan_in_local(ch, data)


def attach_channels(
    app: "Flask | Any",
    backend: ChannelsBackend | None = None,
    **kwargs: Any,
) -> ChannelsBackend:
    """Attach ChannelsBackend to Flask app.extensions."""
    ensure_module("flask", package="flask")
    resolved = backend if backend is not None else ChannelsBackend(**kwargs)
    extensions = getattr(app, "extensions", None)
    if extensions is not None and isinstance(extensions, dict):
        extensions["channels"] = resolved
    return resolved


class _SubscriberIterator:
    """Blocking iterator owning a dedicated bounded fan-out queue with eager registration."""

    __slots__ = ("_backend", "_channels", "_closed", "_queue")

    def __init__(
        self,
        backend: ChannelsBackend,
        sub_queue: queue.Queue[ChannelMessage | None],
        channels: frozenset[str] | None,
    ) -> None:
        self._backend = backend
        self._queue = sub_queue
        self._channels = channels
        self._closed = False

    def __iter__(self) -> "Iterator[ChannelMessage]":
        return self

    def __next__(self) -> ChannelMessage:
        while not self._closed:
            item = self._queue.get()
            if item is None:
                self.close()
                raise StopIteration
            active_filter = self._channels if self._channels is not None else self._backend._subscribed_snapshot()
            if active_filter and item.channel not in active_filter:
                continue
            return item
        raise StopIteration

    def close(self) -> None:
        """Unregister this subscriber's queue from the owning ``ChannelsBackend``."""
        if self._closed:
            return
        self._closed = True
        self._backend._remove_subscriber(self._queue)
        _enqueue_close_sentinel(self._queue)


def _enqueue_close_sentinel(sub_queue: queue.Queue[ChannelMessage | None]) -> None:
    """Deliver the ``None`` wakeup sentinel, evicting one item if ``sub_queue`` is full."""
    for _ in range(2):
        try:
            sub_queue.put_nowait(None)
        except queue.Full:
            with contextlib.suppress(queue.Empty):
                sub_queue.get_nowait()
        else:
            return
