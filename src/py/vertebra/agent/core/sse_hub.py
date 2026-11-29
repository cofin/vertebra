"""Stream broker over the ingress SSE hub, and transport selection for agent streams.

On a native Vertebra route, a stream's frames are published once to a scoped hub
topic and the connection is handed to the ingress with a ``TopicSubscription``.
Framing, fan-out, replay, heartbeats, and terminal close then run in Rust. The
broker keeps only a registration map: which streams this worker opened, how many
subscriptions it attached, and the callbacks to run when they detach.
"""

import asyncio
import contextlib
import logging
import threading
import weakref
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from typing import Any, Final, NoReturn

from vertebra._vertebra import (
    TopicSubscription,
    sse_close_topic,
    sse_drain_detached,
    sse_end_topic,
    sse_hub_ready,
    sse_open_topic,
    sse_publish,
)
from vertebra.agent.core.sse import (
    CacheSseStreamBroker,
    ReplayMode,
    SseFrame,
    SseStreamBroker,
)
from vertebra.cache import SyncCacheStore

SSE_TOPIC_MAX_BYTES: Final = 200
_REAP_INTERVAL_SECONDS: Final = 1.0
_U32_MAX: Final = 0xFFFF_FFFF

logger = logging.getLogger(__name__)


def scoped_topic(namespace: str, stream_id: str) -> str:
    """Return the hub topic of ``stream_id`` within ``namespace``.

    The name depends on the stream id alone, so every worker addresses one
    stream with the same topic. The hub records the topic owner at creation and
    refuses attaches from other owners.

    Raises:
        ValueError: If the topic is longer than 200 UTF-8 bytes or ``namespace`` contains ``:``.
    """
    if not namespace or ":" in namespace:
        raise ValueError("SSE topic namespace must be non-empty and free of ':'")
    topic = f"{namespace}:{stream_id}"
    if len(topic.encode("utf-8")) > SSE_TOPIC_MAX_BYTES:
        raise ValueError(f"SSE topic {topic!r} exceeds {SSE_TOPIC_MAX_BYTES} bytes")
    return topic


def hub_transport_ready() -> bool:
    """Return whether this worker has a stream path to an ingress hub."""
    return sse_hub_ready()


class _HubStream:
    """Registration of one stream this worker opened on the hub."""

    __slots__ = ("attached", "evict_on_detach", "on_detach", "owner_id", "topic")

    def __init__(self, topic: str, owner_id: str | None) -> None:
        self.topic = topic
        self.owner_id = owner_id
        self.attached = 0
        self.on_detach: list[Callable[[str], None]] = []
        self.evict_on_detach = False


_routes: dict[str, weakref.ReferenceType["HubStreamBroker"]] = {}
_routes_lock = threading.Lock()


def _drain_detached() -> None:
    """Drain this process's detach notices and route each to the broker owning its namespace."""
    topics = sse_drain_detached()
    if not topics:
        return
    with _routes_lock:
        routes = {namespace: ref() for namespace, ref in _routes.items()}
    for topic in topics:
        namespace, _, stream_id = topic.partition(":")
        broker = routes.get(namespace)
        if broker is not None:
            broker._detached(stream_id)


class HubStreamBroker(SseStreamBroker):
    """Stream broker whose subscribers live in the ingress SSE hub.

    ``publish`` sends one control frame per event and ``attach`` returns a
    ``TopicSubscription`` for the route to return. The pull methods of the
    Python broker raise ``TypeError`` because frames never reach this worker.
    ``publish`` returns ``True`` once the frame is submitted to the hub, not
    when a client received it.
    """

    def __init__(self, *, namespace: str, replay_capacity: int = 1024, ttl_seconds: float | None = 3600.0) -> None:
        """Create a broker for topics under ``namespace``.

        Args:
            namespace: Topic prefix, unique per broker in one process.
            replay_capacity: Frames each topic retains in the hub.
            ttl_seconds: Idle time after which the hub drops a topic with no subscribers.
        """
        super().__init__(replay_capacity=replay_capacity)
        scoped_topic(namespace, "probe")
        self.namespace = namespace
        self.ttl_seconds = ttl_seconds
        self._idle_ttl_ms = 0 if ttl_seconds is None else min(_U32_MAX, max(1, int(ttl_seconds * 1000)))
        self._streams: dict[str, _HubStream] = {}
        self._topics: dict[str, str] = {}
        self._reaped: list[str] = []
        self._timer: asyncio.TimerHandle | None = None
        with _routes_lock:
            _routes[namespace] = weakref.ref(self)

    def topic_for(self, stream_id: str) -> str:
        """Return the hub topic of ``stream_id``."""
        topic = self._topics.get(stream_id)
        if topic is None:
            topic = scoped_topic(self.namespace, stream_id)
            if len(self._topics) < 65536:
                self._topics[stream_id] = topic
        return topic

    def open_topic(self, stream_id: str, *, owner_id: str | None = None) -> str:
        """Create the stream's hub topic with its owner, so the hub retains frames before the first attach."""
        topic = self.topic_for(stream_id)
        with self._lock:
            if stream_id in self._streams:
                return topic
            self._streams[stream_id] = _HubStream(topic, owner_id)
        sse_open_topic(topic, owner=owner_id or "", replay_capacity=self.replay_capacity, idle_ttl_ms=self._idle_ttl_ms)
        return topic

    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool:
        """Publish one frame to the stream's hub topic; the hub frames and fans it out."""
        event = frame.event
        sse_publish(
            self.topic_for(session_id),
            frame.id,
            "" if event == "message" else event,
            frame.data,
            terminal=terminal,
            pause=pause,
        )
        return True

    def publish_event(
        self, stream_id: str, event: str, data: bytes | str, *, terminal: bool = False, pause: bool = False
    ) -> None:
        """Publish one event whose id the hub assigns from the topic's sequence."""
        sse_publish(self.topic_for(stream_id), "", event, data, terminal=terminal, pause=pause, assign_id=True)

    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int:
        """Publish ``frame`` to ``session_ids``, or to every stream with a subscriber this worker attached."""
        targets = self.active_stream_ids() if session_ids is None else session_ids
        for session_id in targets:
            self.publish(session_id, frame)
        return len(targets)

    def attach(  # type: ignore[override]
        self,
        stream_id: str,
        *,
        owner_id: str | None = None,
        replay: ReplayMode = "live",
        cursor: str = "",
        prelude: Sequence[SseFrame] = (),
        max_streams_per_owner: int = 0,
        rejection: tuple[int, bytes] | None = None,
        exceeded_frame: SseFrame | None = None,
        envelope: tuple[bytes, bytes] | None = None,
        heartbeat_seconds: float = 15.0,
        on_detach: Callable[[str], None] | None = None,
        evict_on_detach: bool = False,
        end_on_pause: bool = False,
        resume_seq: int = 0,
    ) -> "TopicSubscription":
        """Register an attach and return the ``TopicSubscription`` the route hands to the ingress.

        The hub applies the replay, owner limit, envelope, and terminal rules of
        ``SseStreamBroker.attach``; a full owner is answered with ``rejection``
        (default 503). ``heartbeat_seconds`` is ignored: the hub interval applies.
        """
        del heartbeat_seconds
        self.reap()
        topic = self.open_topic(stream_id, owner_id=owner_id)
        prefix, suffix = envelope if envelope is not None else (b"", b"")
        subscription = TopicSubscription(
            topic,
            replay=replay,
            cursor=cursor,
            resume_seq=resume_seq,
            owner=owner_id or "",
            max_owner_streams=max_streams_per_owner,
            rejection=rejection,
            exceeded_frame=exceeded_frame.encode() if exceeded_frame is not None else None,
            prelude=b"".join(frame.encode() for frame in prelude) if prelude else None,
            data_prefix=prefix,
            data_suffix=suffix,
            notify_detach=True,
            evict_on_detach=evict_on_detach,
            end_on_pause=end_on_pause,
        )
        with self._lock:
            stream = self._streams[stream_id]
            stream.attached += 1
            stream.evict_on_detach = stream.evict_on_detach or evict_on_detach
            if on_detach is not None:
                stream.on_detach.append(on_detach)
                arm = self._timer is None
            else:
                arm = False
        if arm:
            self._arm_timer()
        return subscription

    async def attach_async(self, stream_id: str, **options: Any) -> "TopicSubscription":
        """Return ``attach``; the single-ingress hub broker does no I/O here."""
        return self.attach(stream_id, **options)

    def disconnect(self, session_id: str) -> None:
        """End the stream's hub subscribers and keep its replay ring."""
        sse_end_topic(self.topic_for(session_id))

    def close_session(self, session_id: str) -> None:
        """End the stream's hub subscribers, drop its topic, and forget its registration."""
        with self._lock:
            self._streams.pop(session_id, None)
        self._topics.pop(session_id, None)
        sse_close_topic(scoped_topic(self.namespace, session_id))

    def active_stream_ids(self) -> tuple[str, ...]:
        """Return streams with at least one subscription this worker attached and has not seen detach."""
        self.reap()
        with self._lock:
            return tuple(stream_id for stream_id, stream in self._streams.items() if stream.attached > 0)

    def has_subscribers(self, stream_id: str) -> bool:
        """Return whether this worker attached a subscription to ``stream_id`` that has not detached."""
        with self._lock:
            stream = self._streams.get(stream_id)
            return stream is not None and stream.attached > 0

    def owner_stream_count(self, owner_id: str | None = None) -> int:
        """Return attached subscriptions for ``owner_id``; the hub enforces the limit, so this is advisory."""
        with self._lock:
            return sum(stream.attached for stream in self._streams.values() if stream.owner_id == owner_id)

    def reap(self) -> tuple[str, ...]:
        """Apply pending detach notices and return the streams of this broker whose last subscriber left."""
        if not self._streams:
            return ()
        _drain_detached()
        with self._lock:
            reaped, self._reaped = self._reaped, []
        return tuple(reaped)

    def _detached(self, stream_id: str) -> None:
        with self._lock:
            stream = self._streams.get(stream_id)
            if stream is None:
                return
            stream.attached = max(0, stream.attached - 1)
            if stream.attached:
                return
            callbacks, stream.on_detach = stream.on_detach, []
            if stream.evict_on_detach:
                del self._streams[stream_id]
            self._reaped.append(stream_id)
        for callback in callbacks:
            try:
                callback(stream_id)
            except Exception:
                logger.exception("SSE on_detach callback failed for stream %r", stream_id)

    def _arm_timer(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._timer = loop.call_later(_REAP_INTERVAL_SECONDS, self._tick)

    def _tick(self) -> None:
        self._timer = None
        try:
            self.reap()
        except Exception:
            logger.exception("SSE hub detach reap failed")
        with self._lock:
            pending = any(stream.on_detach for stream in self._streams.values())
        if pending:
            self._arm_timer()

    def _pull_unsupported(self) -> NoReturn:
        raise TypeError("hub streams attach in the ingress; frames are not readable in the worker")

    def subscribe(self, session_id: str, last_event_id: str | None = None) -> NoReturn:
        """Hub streams have no worker-side queue."""
        self._pull_unsupported()

    @contextlib.contextmanager
    def replay_subscription(self, session_id: str, last_event_id: str = "") -> Iterator[NoReturn]:
        """Hub streams have no worker-side queue."""
        self._pull_unsupported()
        yield  # pragma: no cover

    def replay_after(self, session_id: str, last_event_id: str) -> NoReturn:
        """Hub replay runs in the ingress."""
        self._pull_unsupported()

    def replay_after_checked(self, session_id: str, last_event_id: str) -> NoReturn:
        """Hub replay runs in the ingress."""
        self._pull_unsupported()

    async def areplay_after(self, session_id: str, last_event_id: str) -> NoReturn:
        """Hub replay runs in the ingress."""
        self._pull_unsupported()

    async def areplay_after_checked(self, session_id: str, last_event_id: str) -> NoReturn:
        """Hub replay runs in the ingress."""
        self._pull_unsupported()

    def follow(self, session_id: str, last_event_id: str | None = None) -> NoReturn:
        """Hub streams are followed by the ingress."""
        self._pull_unsupported()

    def open_stream(self, session_id: str, **_: Any) -> NoReturn:
        """Hub streams attach with ``attach``."""
        self._pull_unsupported()


type StreamBody = AsyncIterator[bytes] | TopicSubscription
"""What a route returns as an SSE body: a byte iterator, or a ``TopicSubscription`` on the hub transport."""


def resolve_stream_broker(
    configured: SseStreamBroker | None,
    *,
    namespace: str,
    native_mount: bool,
    cache_store: SyncCacheStore | None = None,
    key_prefix: str = "vtb:sse:",
    replay_capacity: int = 1024,
    ttl_seconds: float | None = 3600.0,
) -> SseStreamBroker:
    """Pick the stream broker for a service on first use inside a worker.

    Returns ``configured`` when given; else ``HubStreamBroker`` when the service
    is served only by native routes and the hub transport is ready; else
    ``CacheSseStreamBroker`` over ``cache_store``; else ``SseStreamBroker``.
    """
    if configured is not None:
        return configured
    if native_mount and hub_transport_ready():
        return HubStreamBroker(namespace=namespace, replay_capacity=replay_capacity, ttl_seconds=ttl_seconds)
    if cache_store is not None:
        return CacheSseStreamBroker(
            store=cache_store, key_prefix=key_prefix, replay_capacity=replay_capacity, ttl_seconds=ttl_seconds
        )
    return SseStreamBroker(replay_capacity=replay_capacity)


__all__ = (
    "SSE_TOPIC_MAX_BYTES",
    "HubStreamBroker",
    "StreamBody",
    "hub_transport_ready",
    "resolve_stream_broker",
    "scoped_topic",
)
