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
import os
import secrets
import struct
import threading
import weakref
from collections import deque
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any, Final, NamedTuple, NoReturn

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
    ReplayMode,
    SseFrame,
    SseStreamBroker,
)
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.cache import AsyncCacheStore, SyncCacheStore

__all__ = (
    "SSE_TOPIC_MAX_BYTES",
    "HubStreamBroker",
    "StreamBody",
    "hub_stream_broker",
    "hub_transport_ready",
    "resolve_stream_broker",
    "scoped_topic",
)

SSE_TOPIC_MAX_BYTES: Final = 200

type StreamBody = AsyncIterator[bytes] | TopicSubscription
"""What a route returns as an SSE body: a byte iterator, or a ``TopicSubscription`` on the hub transport."""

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


class HubStreamBroker(SseStreamBroker):
    """Stream broker whose subscribers live in the ingress SSE hub.

    ``publish`` sends one control frame per event and ``attach`` returns a
    ``TopicSubscription`` for the route to return. The pull methods of the
    Python broker raise ``TypeError`` because frames never reach this worker.
    ``publish`` returns ``True`` once the frame is submitted to the hub, not
    when a client received it.
    """

    def __init__(
        self,
        *,
        namespace: str,
        replay_capacity: int = 1024,
        ttl_seconds: float | None = 3600.0,
        shared_store: AsyncCacheStore | None = None,
        key_prefix: str = "vtb:sse:",
        max_outbox_size: int = 4096,
    ) -> None:
        """Create a broker for topics under ``namespace``.

        Args:
            namespace: Topic prefix, unique per broker in one process.
            replay_capacity: Frames each topic retains in the hub and in a shared log.
            ttl_seconds: Idle time after which the hub drops a topic with no subscribers.
            shared_store: Redis or Valkey store that turns on shared mode: every event is
                appended to a capped log that assigns its sequence and relayed to the other
                ingress processes, so streams resume exactly on any process.
            key_prefix: Prefix of shared log keys and relay channels.
            max_outbox_size: Maximum queued shared-log entries retained before oldest entries drop.

        Raises:
            ValueError: If ``shared_store`` is not Redis or Valkey, or ``max_outbox_size`` is non-positive.
        """
        super().__init__(replay_capacity=replay_capacity)
        if ttl_seconds is not None:
            require_positive_finite(ttl_seconds, "HubStreamBroker.ttl_seconds")
        self.max_outbox_size = require_positive_int(max_outbox_size, "HubStreamBroker.max_outbox_size")
        scoped_topic(namespace, "probe")
        self.namespace = namespace
        self.ttl_seconds = ttl_seconds
        self._idle_ttl_ms = 0 if ttl_seconds is None else min(_U32_MAX, max(1, int(ttl_seconds * 1000)))
        self._streams: dict[str, _HubStream] = {}
        self._topics: dict[str, str] = {}
        self._reaped: list[str] = []
        self._timer: asyncio.TimerHandle | None = None
        if shared_store is not None and shared_store.scheme not in _SHARED_SCHEMES:
            raise ValueError("shared SSE mode requires a redis or valkey cache store")
        self.shared_store = shared_store
        self.key_prefix = key_prefix
        self._outbox: deque[tuple[str, _LogEntry]] = deque()
        self._wake: asyncio.Event | None = None
        self._drained: asyncio.Event | None = None
        self._writer: asyncio.Task[None] | None = None
        self._kick_handle: asyncio.Handle | None = None
        self._closed = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self.dropped = 0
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
        """Create the stream's hub topic with its owner, so the hub retains frames before the first attach.

        Every call sends ``configure`` with the owner recorded by the first call. The
        hub drops idle topics and recreates them unconfigured on the next event, and
        refuses attaches to an unconfigured topic, so re-sending ``configure`` before
        each attach re-claims a dropped topic for its original owner.
        """
        topic = self.topic_for(stream_id)
        with self._lock:
            owner = self._streams.setdefault(stream_id, _HubStream(topic, owner_id)).owner_id
        sse_open_topic(topic, owner=owner or "", replay_capacity=self.replay_capacity, idle_ttl_ms=self._idle_ttl_ms)
        return topic

    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool:
        """Publish one frame to the stream's hub topic; the hub frames and fans it out.

        In shared mode the frame is queued for the writer task and the call does no I/O.
        """
        event = frame.event
        if self.shared_store is not None:
            data = frame.data
            flags = (_FLAG_TERMINAL if terminal else 0) | (_FLAG_PAUSE if pause else 0)
            entry = _LogEntry(
                frame.id,
                "" if event == "message" else event,
                flags,
                data.encode("utf-8") if isinstance(data, str) else data,
            )
            return self._enqueue(self.topic_for(session_id), entry)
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
        self,
        stream_id: str,
        event: str,
        data: bytes | str,
        *,
        terminal: bool = False,
        pause: bool = False,
        assign_id: bool = True,
    ) -> None:
        """Publish one event; with ``assign_id`` the hub uses the topic's sequence as the event id."""
        if self.shared_store is not None:
            flags = (
                (_FLAG_TERMINAL if terminal else 0)
                | (_FLAG_PAUSE if pause else 0)
                | (_FLAG_ASSIGN_ID if assign_id else 0)
            )
            payload = data.encode("utf-8") if isinstance(data, str) else data
            self._enqueue(self.topic_for(stream_id), _LogEntry("", event, flags, payload))
            return
        sse_publish(self.topic_for(stream_id), "", event, data, terminal=terminal, pause=pause, assign_id=assign_id)

    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int:
        """Publish ``frame`` to ``session_ids``, or to every stream with a subscriber this worker attached."""
        targets = self.active_stream_ids() if session_ids is None else session_ids
        for session_id in targets:
            self.publish(session_id, frame)
        return len(targets)

    def attach(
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
        topic = self.topic_for(stream_id)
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
        self.open_topic(stream_id, owner_id=owner_id)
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
        """Return ``attach``; in shared mode first read the shared log and resume from its sequence.

        The missed frames become the prelude and ``resume_seq`` is the log's last
        sequence, so the hub adds only newer events. A cursor outside the shared log
        returns a stream that sends the exceeded frame and ends.
        """
        store = self.shared_store
        if store is None:
            return self.attach(stream_id, **options)
        self._kick()
        topic = self.topic_for(stream_id)
        last_seq, raw_entries = await store.read_capped(self._log_key(topic))
        first_seq = last_seq - len(raw_entries) + 1
        entries = [(first_seq + index, _decode_entry(raw)) for index, raw in enumerate(raw_entries)]
        replay = options.pop("replay", "live")
        cursor = options.pop("cursor", "")
        prelude = list(options.pop("prelude", ()))
        missed: list[tuple[int, _LogEntry]] = []
        exceeded = False
        if replay == "retained":
            exceeded = first_seq > 1
            missed = [(seq, entry) for seq, entry in entries if entry is not None]
        elif replay == "cursor" and cursor:
            position = next(
                (
                    index
                    for index, (seq, entry) in enumerate(entries)
                    if entry is not None and _entry_id(seq, entry) == cursor
                ),
                None,
            )
            if position is None:
                exceeded = bool(entries) or last_seq > 0
            else:
                missed = [(seq, entry) for seq, entry in entries[position + 1 :] if entry is not None]
        if exceeded:
            frame = options.pop("exceeded_frame", None) or SseFrame(event="resync")
            return self._ended_stream(stream_id, [*prelude, frame], options)
        frames = [
            SseFrame(id=_entry_id(seq, entry), event=entry.event or "message", data=entry.data)
            for seq, entry in missed
            if not entry.flags & (_FLAG_END | _FLAG_CLOSE)
        ]
        return self.attach(
            stream_id,
            replay="live" if last_seq else "retained",
            prelude=[*prelude, *frames],
            resume_seq=last_seq,
            **options,
        )

    def disconnect(self, session_id: str) -> None:
        """End the stream's hub subscribers and keep its replay ring."""
        if self.shared_store is not None:
            self._enqueue(self.topic_for(session_id), _LogEntry("", "", _FLAG_END, b""))
            return
        sse_end_topic(self.topic_for(session_id))

    def close_session(self, session_id: str) -> None:
        """End the stream's hub subscribers, drop its topic, and forget its registration."""
        with self._lock:
            self._streams.pop(session_id, None)
        topic = self._topics.pop(session_id, None) or scoped_topic(self.namespace, session_id)
        if self.shared_store is not None:
            self._enqueue(topic, _LogEntry("", "", _FLAG_CLOSE, b""))
            return
        sse_close_topic(topic)

    async def aclose(self, timeout: float = 2.0) -> None:
        """Flush queued shared-log writes for up to ``timeout`` seconds, then stop the writer."""
        self._closed = True
        kick_handle = self._kick_handle
        if kick_handle is not None:
            kick_handle.cancel()
            self._kick_handle = None
        writer = self._writer
        if writer is None and self._outbox and self.shared_store is not None:
            self._start_writer()
            writer = self._writer
        if writer is None:
            return
        drained = self._drained
        if drained is not None and not drained.is_set() and not writer.done():
            wait_drained = asyncio.create_task(drained.wait())
            try:
                await asyncio.wait({wait_drained, writer}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            finally:
                wait_drained.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await wait_drained
        with self._lock:
            self.dropped += len(self._outbox)
            self._outbox.clear()
        writer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer
        self._writer = None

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

    def subscribe(self, session_id: str, last_event_id: str | None = None) -> NoReturn:
        """Hub streams have no worker-side queue."""
        self._pull_unsupported()

    def replay_subscription(self, session_id: str, last_event_id: str = "") -> NoReturn:
        """Hub streams have no worker-side queue."""
        self._pull_unsupported()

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

    def _log_key(self, topic: str) -> str:
        return f"{self.key_prefix}log:{topic}"

    def _channel(self, topic: str) -> str:
        return f"{self.key_prefix}relay:{topic}"

    def _ended_stream(self, stream_id: str, prelude: list[SseFrame], options: dict[str, Any]) -> "TopicSubscription":
        """Return a stream on a fresh topic that sends ``prelude`` and ends at once."""
        fresh = f"{stream_id}~{secrets.token_hex(4)}"
        options.pop("on_detach", None)
        options.pop("evict_on_detach", None)
        subscription = self.attach(fresh, prelude=prelude, evict_on_detach=True, **options)
        sse_end_topic(self.topic_for(fresh))
        return subscription

    def _enqueue(self, topic: str, entry: "_LogEntry") -> bool:
        """Queue one log entry in call order and wake the writer on its owning loop."""
        with self._lock:
            if len(self._outbox) >= self.max_outbox_size:
                self._outbox.popleft()
                self.dropped += 1
            self._outbox.append((topic, entry))
        if self._drained is not None:
            self._drained.clear()
        self._kick()
        return True

    def _kick(self) -> None:
        """Start or wake the writer on the loop that owns it.

        The first running loop that calls this owns the writer, and a closed owner
        is replaced by the caller's loop. A call from another loop's thread is
        marshalled to the owner with ``call_soon_threadsafe``. A call with no
        running loop and no owner leaves the queue buffered until a loop calls.
        """
        try:
            running: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        loop = self._loop
        if running is None or loop is not running:
            with self._lock:
                loop = self._loop
                if running is not None and (loop is None or loop.is_closed()):
                    self._loop = loop = running
        if self._closed:
            return
        if loop is None:
            return
        if loop is running:
            if self._kick_handle is None:
                self._kick_handle = loop.call_soon(self._start_writer)
        elif not loop.is_closed():
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(self._start_writer)

    def _start_writer(self) -> None:
        """Ensure the writer and relay tasks run on the current loop, then wake the writer."""
        self._kick_handle = None
        if self._closed and not self._outbox:
            return
        store = self.shared_store
        assert store is not None
        loop = asyncio.get_running_loop()
        writer = self._writer
        if writer is None or writer.done() or writer.get_loop() is not loop:
            self._wake = asyncio.Event()
            self._drained = asyncio.Event()
            if not self._outbox:
                self._drained.set()
            self._writer = loop.create_task(self._write())
        _RELAY.ensure(store, self.key_prefix)
        wake = self._wake
        assert wake is not None
        wake.set()

    async def _write(self) -> None:
        """Append queued entries to the shared log in order per topic, then apply them with the store sequence."""
        store = self.shared_store
        wake = self._wake
        assert store is not None
        assert wake is not None
        while True:
            chains: dict[str, list[_LogEntry]] = {}
            with self._lock:
                batch_len = min(_WRITER_BATCH, len(self._outbox))
                for _ in range(batch_len):
                    topic, entry = self._outbox.popleft()
                    chains.setdefault(topic, []).append(entry)
            if not chains:
                if self._drained is not None:
                    self._drained.set()
                wake.clear()
                await wake.wait()
                continue
            await asyncio.gather(*(self._write_chain(store, topic, chain) for topic, chain in chains.items()))

    async def _write_chain(self, store: AsyncCacheStore, topic: str, chain: list["_LogEntry"]) -> None:
        log_key = self._log_key(topic)
        channel = self._channel(topic)
        batch_append: Callable[..., Any] | None = getattr(store, "append_capped_batch", None)
        idx = 0
        total = len(chain)
        while idx < total:
            end = idx
            while end < total and not (chain[end].flags & _FLAG_CLOSE):
                end += 1
            has_close = end < total
            segment_end = end + 1 if has_close else end
            segment = chain[idx:segment_end]
            idx = segment_end

            if len(segment) == 1:
                entry = segment[0]
                try:
                    seq = await store.append_capped(
                        log_key,
                        _encode_entry(entry),
                        maxlen=self.replay_capacity,
                        ttl=self.ttl_seconds,
                        channel=channel,
                    )
                    if entry.flags & _FLAG_CLOSE:
                        await store.delete_capped(log_key)
                except Exception:
                    logger.warning(
                        "SSE shared log append failed for %r; publishing on this process only", topic, exc_info=True
                    )
                    seq = 0
                _apply_entry(topic, entry, seq)
                continue

            if callable(batch_append):
                encoded = [_encode_entry(entry) for entry in segment]
                try:
                    raw_seqs = await batch_append(
                        log_key,
                        encoded,
                        maxlen=self.replay_capacity,
                        ttl=self.ttl_seconds,
                        channel=channel,
                    )
                    seqs = [int(seq) for seq in raw_seqs]
                    if has_close:
                        await store.delete_capped(log_key)
                except Exception:
                    logger.warning(
                        "SSE shared log batch append failed for %r; publishing on this process only",
                        topic,
                        exc_info=True,
                    )
                    seqs = [0] * len(segment)
                for entry, seq in zip(segment, seqs, strict=True):
                    _apply_entry(topic, entry, seq)
                continue

            results = await asyncio.gather(
                *(
                    store.append_capped(
                        log_key,
                        _encode_entry(entry),
                        maxlen=self.replay_capacity,
                        ttl=self.ttl_seconds,
                        channel=channel,
                    )
                    for entry in segment
                ),
                return_exceptions=True,
            )
            for entry, result in zip(segment, results, strict=True):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                if isinstance(result, BaseException):
                    logger.warning(
                        "SSE shared log append failed for %r; publishing on this process only",
                        topic,
                        exc_info=result,
                    )
                    seq = 0
                else:
                    seq = int(result)
                if entry.flags & _FLAG_CLOSE:
                    try:
                        await store.delete_capped(log_key)
                    except Exception:
                        logger.warning("SSE shared log delete failed for %r", topic, exc_info=True)
                _apply_entry(topic, entry, seq)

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


def hub_stream_broker(
    *,
    namespace: str,
    cache_store: SyncCacheStore | None = None,
    key_prefix: str = "vtb:sse:",
    replay_capacity: int = 1024,
    ttl_seconds: float | None = 3600.0,
) -> HubStreamBroker:
    """Build the hub broker for a natively mounted service.

    Shared mode turns on when ``cache_store`` is Redis or Valkey. An embedded
    worker (``VERTEBRA_EMBEDDED_WORKER=1``) with shared mode off logs one warning
    per process, because its streams then resume only on the process that opened them.
    """
    global _process_local_warned
    shared = (
        AsyncCacheStore.from_sync(cache_store)
        if cache_store is not None and cache_store.scheme in _SHARED_SCHEMES
        else None
    )
    if shared is None and not _process_local_warned and os.environ.get("VERTEBRA_EMBEDDED_WORKER") == "1":
        _process_local_warned = True
        logger.warning(
            "SSE hub streams are process-local in this embedded worker; configure a Redis or Valkey "
            "cache_url so streams resume on any ingress process"
        )
    return HubStreamBroker(
        namespace=namespace,
        replay_capacity=replay_capacity,
        ttl_seconds=ttl_seconds,
        shared_store=shared,
        key_prefix=key_prefix,
    )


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
    is served only by native routes, the hub transport is ready, and
    ``cache_store`` is ``None``, ``memory``, or in ``_SHARED_SCHEMES``; else
    ``CacheSseStreamBroker`` over ``cache_store``; else ``SseStreamBroker``.
    """
    if configured is not None:
        return configured
    if (
        native_mount
        and hub_transport_ready()
        and (cache_store is None or cache_store.scheme in _SHARED_SCHEMES or cache_store.scheme == "memory")
    ):
        return hub_stream_broker(
            namespace=namespace,
            cache_store=cache_store,
            key_prefix=key_prefix,
            replay_capacity=replay_capacity,
            ttl_seconds=ttl_seconds,
        )
    if cache_store is not None:
        return CacheSseStreamBroker(
            store=cache_store, key_prefix=key_prefix, replay_capacity=replay_capacity, ttl_seconds=ttl_seconds
        )
    return SseStreamBroker(replay_capacity=replay_capacity)


_SHARED_SCHEMES: Final = frozenset({"redis", "rediss", "valkey", "valkeys"})
_REAP_INTERVAL_SECONDS: Final = 1.0
_U32_MAX: Final = 0xFFFF_FFFF
_FLAG_TERMINAL: Final = 1
_FLAG_PAUSE: Final = 2
_FLAG_END: Final = 4
_FLAG_CLOSE: Final = 8
_FLAG_ASSIGN_ID: Final = 16
_WRITER_BATCH: Final = 64
_RELAY_BACKOFF_MIN: Final = 0.05
_RELAY_BACKOFF_MAX: Final = 5.0
_process_local_warned = False


class _HubStream:
    """Registration of one stream this worker opened on the hub."""

    __slots__ = ("attached", "evict_on_detach", "on_detach", "owner_id", "topic")

    def __init__(self, topic: str, owner_id: str | None) -> None:
        self.topic = topic
        self.owner_id = owner_id
        self.attached = 0
        self.on_detach: list[Callable[[str], None]] = []
        self.evict_on_detach = False


_routes: dict[str, weakref.ReferenceType[HubStreamBroker]] = {}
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


class _LogEntry(NamedTuple):
    """One event or control operation in a shared stream log."""

    event_id: str
    event: str
    flags: int
    data: bytes


def _encode_entry(entry: _LogEntry) -> bytes:
    event_id = entry.event_id.encode("utf-8")
    event = entry.event.encode("utf-8")
    return b"".join(
        (
            struct.pack("<H", len(event_id)),
            event_id,
            struct.pack("<H", len(event)),
            event,
            struct.pack("<B", entry.flags),
            entry.data,
        )
    )


def _decode_entry(raw: bytes) -> _LogEntry | None:
    try:
        (id_len,) = struct.unpack_from("<H", raw, 0)
        event_id = raw[2 : 2 + id_len].decode("utf-8")
        offset = 2 + id_len
        (event_len,) = struct.unpack_from("<H", raw, offset)
        event = raw[offset + 2 : offset + 2 + event_len].decode("utf-8")
        offset += 2 + event_len
        (flags,) = struct.unpack_from("<B", raw, offset)
    except (struct.error, UnicodeDecodeError):
        return None
    return _LogEntry(event_id, event, flags, raw[offset + 1 :])


def _apply_entry(topic: str, entry: _LogEntry, seq: int) -> None:
    """Apply one log entry to the local hub, carrying the store sequence."""
    if entry.flags & _FLAG_CLOSE:
        sse_close_topic(topic)
    elif entry.flags & _FLAG_END:
        sse_end_topic(topic)
    else:
        sse_publish(
            topic,
            entry.event_id,
            entry.event,
            entry.data,
            terminal=bool(entry.flags & _FLAG_TERMINAL),
            pause=bool(entry.flags & _FLAG_PAUSE),
            seq=seq,
            assign_id=bool(entry.flags & _FLAG_ASSIGN_ID),
        )


def _entry_id(seq: int, entry: _LogEntry) -> str:
    """Return the event id a log entry carries on the wire."""
    return str(seq) if entry.flags & _FLAG_ASSIGN_ID and not entry.event_id else entry.event_id


class _Relay:
    """Process-wide listener that applies events other ingress processes appended to shared logs."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.tasks: dict[str, asyncio.Task[None]] = {}

    def ensure(self, store: AsyncCacheStore, key_prefix: str) -> None:
        with self.lock:
            task = self.tasks.get(key_prefix)
            if task is not None and not task.done():
                return
            self.tasks[key_prefix] = asyncio.get_running_loop().create_task(self._run(store, key_prefix))

    async def _run(self, store: AsyncCacheStore, key_prefix: str) -> None:
        channel_prefix = f"{key_prefix}relay:"
        backoff = _RELAY_BACKOFF_MIN
        while True:
            try:
                async for channel, payload in store.relay_listener(f"{channel_prefix}*"):
                    backoff = _RELAY_BACKOFF_MIN
                    raw_seq, sep, raw_entry = payload.partition(b"\n")
                    entry = _decode_entry(raw_entry) if sep and raw_seq.isdigit() else None
                    if entry is not None and channel.startswith(channel_prefix):
                        _apply_entry(channel[len(channel_prefix) :], entry, int(raw_seq))
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning("SSE relay listener failed; reconnecting in %.2f s", backoff, exc_info=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, _RELAY_BACKOFF_MAX)


_RELAY = _Relay()
