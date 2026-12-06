"""Server-Sent Events (SSE) frame codec, bounded replay buffer, and stream broker.

This module provides SSE frame formatting compliant with the W3C EventSource
specification, bounded replay buffers supporting Last-Event-ID reconnection,
worker-unique event ids, and multi-subscriber stream brokers for streaming
agentic responses. Brokers are safe to publish to from any thread or event
loop: each subscriber is woken on the loop that owns it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import queue
import secrets
import threading
from collections import deque
from collections.abc import AsyncIterator, Callable, Generator, Iterable, Sequence
from functools import partial
from itertools import islice
from typing import TYPE_CHECKING, Final, Literal, Self

import anyio
import msgspec
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream

from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.cache import SyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.typing import VertebraError
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.agent.core.sse_hub import StreamBody

__all__ = [
    "SSE_RESYNC_EVENT",
    "CacheSseStreamBroker",
    "ReplayMode",
    "SseAttachStream",
    "SseByteStream",
    "SseEventIdSequence",
    "SseFrame",
    "SseReplay",
    "SseReplayBuffer",
    "SseReplayGapError",
    "SseStreamBroker",
    "SseSubscription",
    "StreamLimitExceededError",
]

SSE_RESYNC_EVENT: Final = "resync"
logger = logging.getLogger(__name__)

type ReplayMode = Literal["live", "cursor", "retained"]
"""Retained frames a new subscriber receives: none, after a cursor, or all."""


class StreamLimitExceededError(VertebraError):
    """Raised when opening an SSE stream would exceed max_streams_per_owner."""


class SseReplayGapError(VertebraError):
    """Raised when a followed session no longer retains the frames after a cursor.

    Attributes:
        session_id: Session whose replay window was exceeded.
        last_event_id: Cursor that could not be honored, or ``""`` for the stream start.
    """

    def __init__(self, session_id: str, last_event_id: str) -> None:
        super().__init__(f"SSE replay window for session {session_id!r} no longer holds cursor {last_event_id!r}")
        self.session_id = session_id
        self.last_event_id = last_event_id


class SseFrame(msgspec.Struct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Server-Sent Event wire frame.

    ``data`` holds the payload as ``bytes`` or ``str``. A ``bytes`` payload is
    framed without a text round trip.
    """

    id: str = ""
    event: str = "message"
    data: bytes | str = ""
    retry_ms: int | None = None

    def encode(self) -> bytes:
        """Encode the frame to raw UTF-8 bytes for HTTP text/event-stream transmission.

        Only LF (``0x0A``), CR (``0x0D``), and CRLF split the payload into
        ``data:`` lines. A payload that ends in a line break yields a final
        empty ``data:`` line.
        """
        payload = self.data
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        event_id = self.id
        head = b"id: %b\ndata: " % event_id.encode("utf-8") if event_id else b"data: "
        event = self.event
        if event != "message" or self.retry_ms is not None:
            head = b"id: %b\n" % event_id.encode("utf-8") if event_id else b""
            if event and event != "message":
                head += b"event: %b\n" % event.encode("utf-8")
            if self.retry_ms is not None:
                head += b"retry: %d\n" % self.retry_ms
            head += b"data: "
        if not payload:
            return head[:-1] + b"\n\n"
        if 0x0A in payload or 0x0D in payload:
            payload = payload.replace(b"\r\n", b"\n").replace(b"\r", b"\n").replace(b"\n", b"\ndata: ")
        return b"".join((head, payload, b"\n\n"))


class SseEventIdSequence:
    """Allocate event ids that stay unique across workers and restarts.

    Each instance draws a random token once, so two workers, or one worker
    before and after a restart, never produce the same id for one prefix.
    """

    __slots__ = ("_count", "_lock", "_stem")

    def __init__(self, prefix: str) -> None:
        """Create a sequence whose ids read ``{prefix}-{token}-{n}``.

        Args:
            prefix: Leading id segment, such as ``"mcp-evt"``.

        Raises:
            ValueError: If ``prefix`` is empty or contains CR, LF, or NUL.
        """
        if not prefix or not _EVENT_ID_FORBIDDEN.isdisjoint(prefix):
            raise ValueError("SSE event id prefix must be non-empty and free of CR, LF, and NUL")
        self._stem = f"{prefix}-{secrets.token_hex(4)}-"
        self._count = 0
        self._lock = threading.Lock()

    def next(self) -> str:
        """Return the next id. Counts start at ``1``."""
        with self._lock:
            self._count += 1
            count = self._count
        return self._stem + str(count)


class SseReplayBuffer:
    """Bounded ring buffer recording recent SSE frames for client reconnection replay.

    Every appended frame gets the next sequence number, starting at ``1``.
    ``last_seq`` is the sequence of the newest frame and ``0`` before the
    first append.
    """

    __slots__ = ("_buffer", "capacity", "last_seq")

    def __init__(self, capacity: int = 1024) -> None:
        self.capacity = require_positive_int(capacity, "SseReplayBuffer.capacity")
        self.last_seq = 0
        self._buffer: deque[SseFrame] = deque(maxlen=self.capacity)

    @property
    def first_seq(self) -> int:
        """Sequence of the oldest retained frame, or ``last_seq + 1`` when empty."""
        return self.last_seq - len(self._buffer) + 1

    def append(self, frame: SseFrame) -> None:
        """Append a frame to the replay ring buffer."""
        self._buffer.append(frame)
        self.last_seq += 1

    def seq_of(self, event_id: str) -> int | None:
        """Return the sequence of the retained frame with ``event_id``, newest first."""
        seq = self.last_seq
        for frame in reversed(self._buffer):
            if frame.id == event_id:
                return seq
            seq -= 1
        return None

    def read_after(self, seq: int) -> list[SseFrame] | None:
        """Return frames newer than ``seq``, or ``None`` when ``seq`` is older than the retained window.

        Only the ``last_seq - seq`` newest frames are visited.
        """
        behind = self.last_seq - seq
        if behind <= 0:
            return []
        buffer = self._buffer
        if behind > len(buffer):
            return None
        if behind == 1:
            return [buffer[-1]]
        frames = list(islice(reversed(buffer), behind))
        frames.reverse()
        return frames

    def replay_since(self, last_event_id: str) -> list[SseFrame]:
        """Return frames after a cursor or all retained frames if the cursor is unavailable."""
        frames = self.replay_since_checked(last_event_id)
        return list(self._buffer) if frames is None else frames

    def replay_since_checked(self, last_event_id: str) -> list[SseFrame] | None:
        """Return retained events or signal that the reader's position was evicted."""
        if not last_event_id:
            return None if self.first_seq > 1 else list(self._buffer)
        seq = self.seq_of(last_event_id)
        return None if seq is None else self.read_after(seq)

    def all_frames(self) -> tuple[SseFrame, ...]:
        """Return all currently buffered frames in chronological order."""
        return tuple(self._buffer)


class SseReplay(list[SseFrame]):
    """Replayed frames plus a marker for a cursor that could not be honored.

    ``gap`` is true when the cursor was unknown or already evicted. The list
    then holds every retained frame.
    """

    __slots__ = ("gap",)

    def __init__(self, frames: Iterable[SseFrame] = (), *, gap: bool = False) -> None:
        super().__init__(frames)
        self.gap = gap


class SseStreamBroker:
    """Manages SSE subscriber channels, replay buffers, and message distribution.

    ``follow`` and ``open_stream`` read the per-session replay log through a
    cursor, so a slow subscriber never loses a frame while it stays inside the
    retained window. ``subscribe`` and ``replay_subscription`` return bounded
    queues that only wake their reader.

    One lock guards every session map and replay buffer. ``publish`` may run
    on any thread or event loop. Followers are woken, and queue subscribers
    receive frames, on the loop that was running when they subscribed.
    """

    def __init__(self, replay_capacity: int = 1024) -> None:
        self.replay_capacity = require_positive_int(replay_capacity, "SseStreamBroker.replay_capacity")
        self._lock = threading.Lock()
        self._buffers: dict[str, SseReplayBuffer] = {}
        self._subscribers: dict[str, list[_QueueSubscriber]] = {}
        self._followers: dict[str, list[_Follower]] = {}
        self._owner_stream_counts: dict[str | None, int] = {}
        self._ended: set[str] = set()

    def subscribe(
        self,
        session_id: str,
        last_event_id: str | None = None,
    ) -> tuple[MemoryObjectReceiveStream[SseFrame], SseReplayBuffer]:
        """Create or resume an SSE stream subscription for a session.

        The returned queue is a wake channel for live frames. A full queue
        skips the enqueue, and the frame stays readable through
        ``replay_after_checked`` and ``follow``.

        Args:
            session_id: Unique identifier for the client session or stream.
            last_event_id: Optional event ID for replaying missed frames.

        Returns:
            A tuple of (receive_stream, replay_buffer).
        """
        _, recv_stream, replay_buf = self._subscribe_raw(session_id, last_event_id=last_event_id)
        return recv_stream, replay_buf

    @contextlib.contextmanager
    def replay_subscription(
        self,
        session_id: str,
        last_event_id: str = "",
    ) -> Generator[tuple[MemoryObjectReceiveStream[SseFrame], SseReplay]]:
        """Take a replay snapshot and subscribe to subsequent frames until the caller leaves.

        The queue is a wake channel for live frames. A full queue skips the
        enqueue, and the frame stays readable through ``replay_after_checked``
        and ``follow``. The replay has ``gap`` set when ``last_event_id`` was
        unknown or evicted.
        """
        send_stream, recv_stream, _ = self._subscribe_raw(session_id)
        try:
            yield recv_stream, self.replay_after(session_id, last_event_id)
        finally:
            self._unsubscribe(session_id, send_stream, recv_stream)

    def replay_after(self, session_id: str, last_event_id: str) -> SseReplay:
        """Return frames retained after a subscriber's last delivered event.

        The result has ``gap`` set and holds every retained frame when the
        cursor was unknown or evicted.
        """
        with self._lock:
            buffer = self._buffers.get(session_id)
            if buffer is None:
                return SseReplay(gap=bool(last_event_id))
            frames = buffer.replay_since_checked(last_event_id)
            if frames is None:
                return SseReplay(buffer.all_frames(), gap=True)
        return SseReplay(frames)

    def replay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Return events after a cursor and report when history no longer contains it."""
        with self._lock:
            buffer = self._buffers.get(session_id)
            if buffer is None:
                return [] if not last_event_id else None
            return buffer.replay_since_checked(last_event_id)

    async def areplay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Return ``replay_after_checked`` for a caller on an event loop without blocking it."""
        return self.replay_after_checked(session_id, last_event_id)

    async def areplay_after(self, session_id: str, last_event_id: str) -> SseReplay:
        """Return ``replay_after`` for a caller on an event loop without blocking it."""
        return self.replay_after(session_id, last_event_id)

    def follow(self, session_id: str, last_event_id: str | None = None) -> SseSubscription:
        """Follow a session's frames through a lossless replay-log cursor.

        Args:
            session_id: Session to follow.
            last_event_id: ``None`` starts after the newest frame, ``""`` starts at the
                oldest retained frame, and an event id starts after that frame.

        Returns:
            A subscription that yields every later frame in order. Iteration raises
            ``SseReplayGapError`` when the cursor is unknown, was evicted, or falls
            behind the retained window.
        """
        return SseSubscription(self, session_id, self._attach_follower(session_id, last_event_id), last_event_id)

    def open_stream(
        self,
        session_id: str,
        *,
        owner_id: str | None = None,
        last_event_id: str | None = None,
        heartbeat_seconds: float = 15.0,
        max_streams_per_owner: int = 8,
    ) -> SseByteStream:
        """Open a resumable SSE byte stream enforcing per-owner concurrency limits.

        The stream reads the replay log through a cursor with the semantics of
        ``follow``. A cursor that cannot be honored produces one
        ``event: resync`` frame, after which the stream continues from the
        oldest retained frame.

        Raises:
            ValueError: If ``heartbeat_seconds`` is not positive or ``max_streams_per_owner`` is negative.
            StreamLimitExceededError: If the owner already holds ``max_streams_per_owner`` streams.
        """
        if heartbeat_seconds <= 0:
            raise ValueError("heartbeat_seconds must be positive")
        if max_streams_per_owner < 0:
            raise ValueError("max_streams_per_owner must be non-negative")
        follower = self._attach_follower(
            session_id,
            last_event_id,
            owner_id=owner_id,
            max_streams_per_owner=max_streams_per_owner,
            resync=True,
        )
        return SseByteStream(
            self,
            session_id,
            follower,
            owner_id=owner_id,
            last_event_id=last_event_id,
            heartbeat_seconds=heartbeat_seconds,
        )

    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool:
        """Publish a frame to a specific session's replay buffer and active streams.

        Args:
            session_id: Stream to publish to.
            frame: Frame to append and deliver.
            terminal: End the stream's subscribers after this frame. The buffer is kept,
                so a later attach replays and then ends.
            pause: End only subscribers attached with ``end_on_pause``.

        Returns:
            True when the session has a follower or a live queue subscriber.
        """
        if terminal or pause or type(frame) is _MarkedFrame:
            frame = _mark(frame, terminal, pause)
            with self._lock:
                followers, subscribers = self._append_locked(session_id, frame)
        else:
            lock = self._lock
            lock.acquire()
            try:
                buffer = self._buffers.get(session_id)
                if buffer is None:
                    buffer = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
                buffer._buffer.append(frame)
                buffer.last_seq += 1
                ended = self._ended
                if ended:
                    ended.discard(session_id)
                followers = self._followers.get(session_id)
                subscribers = self._subscribers.get(session_id)
            finally:
                lock.release()
        if followers or subscribers:
            return self._fan_out(session_id, frame, followers, subscribers)
        return False

    def open_topic(self, stream_id: str, *, owner_id: str | None = None) -> str:
        """Create the stream's replay buffer so frames published before the first attach are retained.

        Returns:
            ``stream_id``, the name the stream is published under.
        """
        del owner_id
        with self._lock:
            if stream_id not in self._buffers:
                self._buffers[stream_id] = SseReplayBuffer(capacity=self.replay_capacity)
        return stream_id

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
    ) -> SseAttachStream:
        """Hand a stream to its HTTP response as an encoded SSE byte iterator.

        The iterator yields each ``prelude`` frame, then the replay for ``replay``,
        then live frames with keepalives every ``heartbeat_seconds``. A cursor
        outside the retained window yields ``exceeded_frame`` (default
        ``event: resync``) and stops. It stops after a terminal frame, after a
        pause frame when ``end_on_pause`` is set, and after ``disconnect`` or
        ``close_session``. ``envelope`` wraps each replayed and live frame's data
        as ``prefix + data + suffix``.

        ``rejection`` is the response the ingress sends on the hub transport for a
        full owner; this transport raises ``StreamLimitExceededError`` instead.

        Raises:
            ValueError: If ``heartbeat_seconds`` is not positive or ``max_streams_per_owner`` is negative.
            StreamLimitExceededError: If the owner already holds ``max_streams_per_owner`` streams.
        """
        del rejection
        if heartbeat_seconds <= 0:
            raise ValueError("heartbeat_seconds must be positive")
        if max_streams_per_owner < 0:
            raise ValueError("max_streams_per_owner must be non-negative")
        last_event_id = None if replay == "live" else (cursor if replay == "cursor" else "")
        follower = self._attach_follower(
            stream_id,
            last_event_id,
            owner_id=owner_id,
            max_streams_per_owner=max_streams_per_owner or None,
        )
        return SseAttachStream(
            self,
            stream_id,
            follower,
            prelude=[frame.encode() for frame in prelude],
            heartbeat_seconds=heartbeat_seconds,
            envelope=envelope,
            exceeded=(exceeded_frame or _RESYNC_FRAME).encode(),
            end_on_pause=end_on_pause,
            on_detach=on_detach,
            evict_on_detach=evict_on_detach,
        )

    async def attach_async(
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
    ) -> StreamBody:
        """Return ``attach`` for a caller on an event loop; a broker may read shared state here first."""
        return self.attach(
            stream_id,
            owner_id=owner_id,
            replay=replay,
            cursor=cursor,
            prelude=prelude,
            max_streams_per_owner=max_streams_per_owner,
            rejection=rejection,
            exceeded_frame=exceeded_frame,
            envelope=envelope,
            heartbeat_seconds=heartbeat_seconds,
            on_detach=on_detach,
            evict_on_detach=evict_on_detach,
            end_on_pause=end_on_pause,
        )

    def has_subscribers(self, stream_id: str) -> bool:
        """Return whether a follower or queue subscriber reads ``stream_id``."""
        with self._lock:
            return bool(self._followers.get(stream_id) or self._subscribers.get(stream_id))

    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int:
        """Broadcast a frame to all sessions known to this broker or a filtered subset."""
        if session_ids is None:
            with self._lock:
                session_ids = list(self._buffers)
        sent_count = 0
        for sid in session_ids:
            if self.publish(sid, frame):
                sent_count += 1
        return sent_count

    def disconnect(self, session_id: str) -> None:
        """End active SSE subscriptions for a session.

        Queue subscribers are closed. Followers yield the frames still after
        their cursor and then stop.
        """
        with self._lock:
            followers = self._followers.pop(session_id, ())
            for follower in followers:
                follower.ended = True
            subscribers = self._subscribers.pop(session_id, ())
        self._end_subscribers(followers, subscribers)

    def close_session(self, session_id: str) -> None:
        """Close active SSE streams and delete replay buffers for a session.

        A ``follow`` subscription stops at once. An ``open_stream`` byte stream
        delivers the frames published before the close and then stops.
        """
        with self._lock:
            followers = self._followers.pop(session_id, ())
            for follower in followers:
                follower.ended = True
                follower.closed = True
            subscribers = self._subscribers.pop(session_id, ())
            self._buffers.pop(session_id, None)
            self._ended.discard(session_id)
        self._end_subscribers(followers, subscribers)

    def active_stream_ids(self) -> tuple[str, ...]:
        """Return session IDs that currently have one or more active SSE subscribers."""
        with self._lock:
            return tuple(dict.fromkeys((*self._subscribers, *self._followers)))

    def owner_stream_count(self, owner_id: str | None = None) -> int:
        """Return the number of currently open SSE streams tracked for owner_id."""
        with self._lock:
            return self._owner_stream_counts.get(owner_id, 0)

    def _append_locked(
        self, session_id: str, frame: SseFrame
    ) -> tuple[list[_Follower] | None, list[_QueueSubscriber] | None]:
        """Append a frame to the session log and snapshot its subscribers. The caller holds the lock.

        A terminal frame marks the session ended, so its followers stop once they read it
        and later followers stop after replay. Any other frame reopens an ended session.
        """
        buffer = self._buffers.get(session_id)
        if buffer is None:
            buffer = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
        buffer.append(frame)
        followers = self._followers.get(session_id)
        if _frame_flags(frame) & _FLAG_TERMINAL:
            self._ended.add(session_id)
            for follower in followers or ():
                follower.ended = True
        elif self._ended:
            self._ended.discard(session_id)
        return followers, self._subscribers.get(session_id)

    def _fan_out(
        self,
        session_id: str,
        frame: SseFrame,
        followers: list[_Follower] | None,
        subscribers: list[_QueueSubscriber] | None,
    ) -> bool:
        """Wake followers and deliver to queue subscribers on their own loops, outside the lock."""
        current = _running_loop()
        live = False
        if followers:
            for follower in followers:
                event = follower.event
                if event is None or _call_on_loop(follower.loop, current, event.set):
                    live = True
                else:
                    self._detach_follower(session_id, follower, wake=False)
        if subscribers:
            for subscriber in subscribers:
                loop = subscriber.loop
                if loop is None or loop is current:
                    if self._deliver(session_id, subscriber, frame):
                        live = True
                elif _call_on_loop(loop, current, self._deliver, session_id, subscriber, frame):
                    live = True
                else:
                    self._drop_subscriber(session_id, subscriber)
        return live

    def _deliver(self, session_id: str, subscriber: _QueueSubscriber, frame: SseFrame) -> bool:
        """Enqueue a frame on the subscriber's loop and drop a closed queue.

        Returns:
            False when the queue was closed and the subscriber was removed.
        """
        try:
            subscriber.send_stream.send_nowait(frame)
        except anyio.WouldBlock:
            return True
        except (anyio.ClosedResourceError, anyio.BrokenResourceError):
            self._drop_subscriber(session_id, subscriber)
            return False
        return True

    def _drop_subscriber(self, session_id: str, subscriber: _QueueSubscriber) -> None:
        with self._lock:
            subscribers = self._subscribers.get(session_id)
            if subscribers is None:
                return
            remaining = [item for item in subscribers if item is not subscriber]
            if remaining:
                self._subscribers[session_id] = remaining
            else:
                self._subscribers.pop(session_id, None)

    def _end_subscribers(self, followers: Sequence[_Follower], subscribers: Sequence[_QueueSubscriber]) -> None:
        """Wake removed followers and close removed queues on their own loops."""
        if not followers and not subscribers:
            return
        current = _running_loop()
        for follower in followers:
            if follower.event is not None:
                _call_on_loop(follower.loop, current, follower.event.set)
        for subscriber in subscribers:
            if not _call_on_loop(subscriber.loop, current, _close_quietly, subscriber.send_stream):
                _close_quietly(subscriber.send_stream)

    def _subscribe_raw(
        self,
        session_id: str,
        last_event_id: str | None = None,
    ) -> tuple[MemoryObjectSendStream[SseFrame], MemoryObjectReceiveStream[SseFrame], SseReplayBuffer]:
        with self._lock:
            replay_buf = self._buffers.get(session_id)
            if replay_buf is None:
                replay_buf = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
            missed_frames = replay_buf.replay_since(last_event_id) if last_event_id else []
            seen_seq = replay_buf.last_seq

        send_stream, recv_stream = anyio.create_memory_object_stream[SseFrame](
            max(_QUEUE_SLOTS, len(missed_frames) + _QUEUE_SLOTS)
        )
        subscriber = _QueueSubscriber(send_stream, _running_loop())
        while True:
            for frame in missed_frames:
                with contextlib.suppress(anyio.WouldBlock):
                    send_stream.send_nowait(frame)
            with self._lock:
                missed_frames = replay_buf.read_after(seen_seq) or []
                if not missed_frames:
                    subscribers = self._subscribers.get(session_id)
                    self._subscribers[session_id] = [*subscribers, subscriber] if subscribers else [subscriber]
                    break
                seen_seq = replay_buf.last_seq
        return send_stream, recv_stream, replay_buf

    def _unsubscribe(
        self,
        session_id: str,
        send_stream: MemoryObjectSendStream[SseFrame],
        recv_stream: MemoryObjectReceiveStream[SseFrame],
    ) -> None:
        with self._lock:
            subscribers = self._subscribers.get(session_id)
            if subscribers is not None:
                remaining = [item for item in subscribers if item.send_stream is not send_stream]
                if remaining:
                    self._subscribers[session_id] = remaining
                else:
                    self._subscribers.pop(session_id, None)
            if (
                session_id.startswith("anon-")
                and session_id not in self._subscribers
                and session_id not in self._followers
            ):
                self._buffers.pop(session_id, None)

        _close_quietly(send_stream)
        with contextlib.suppress(Exception):
            recv_stream.close()

    def _attach_follower(
        self,
        session_id: str,
        last_event_id: str | None,
        *,
        owner_id: str | None = None,
        max_streams_per_owner: int | None = None,
        resync: bool = False,
    ) -> _Follower:
        """Register a follower at the cursor named by ``last_event_id``.

        A ``max_streams_per_owner`` value counts the follower against
        ``owner_id``. The quota check and the registration happen in one
        critical section.

        Raises:
            StreamLimitExceededError: If the owner already holds ``max_streams_per_owner`` streams.
        """
        with self._lock:
            if max_streams_per_owner is not None:
                active_count = self._owner_stream_counts.get(owner_id, 0)
                if active_count >= max_streams_per_owner:
                    raise StreamLimitExceededError(
                        f"Maximum concurrent SSE streams ({max_streams_per_owner}) exceeded for owner"
                    )
                self._owner_stream_counts[owner_id] = active_count + 1
            buffer = self._buffers.get(session_id)
            if buffer is None:
                buffer = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
            follower = self._position_follower(session_id, buffer, last_event_id, resync=resync)
            follower.ended = session_id in self._ended
            follower.owner_id = owner_id
            follower.counted = max_streams_per_owner is not None
            followers = self._followers.get(session_id)
            self._followers[session_id] = [*followers, follower] if followers else [follower]
        return follower

    def _position_follower(
        self,
        session_id: str,
        buffer: SseReplayBuffer,
        last_event_id: str | None,
        *,
        resync: bool,
    ) -> _Follower:
        """Build a follower whose cursor follows the semantics of ``follow``. The caller holds the lock."""
        del session_id, resync
        if last_event_id is None:
            return _Follower(buffer, buffer.last_seq, gap=False)
        if not last_event_id:
            return _Follower(buffer, buffer.first_seq - 1, gap=buffer.first_seq > 1)
        seq = buffer.seq_of(last_event_id)
        return _Follower(buffer, buffer.first_seq - 1 if seq is None else seq, gap=seq is None)

    def _detach_follower(self, session_id: str, follower: _Follower, *, wake: bool = True) -> None:
        """Close a follower, drop it from the session, and release its owner slot once.

        Args:
            session_id: Session the follower reads.
            follower: Follower to remove.
            wake: Wake a pending read of the follower. False when its loop is closed.
        """
        with self._lock:
            follower.closed = True
            followers = self._followers.get(session_id)
            if followers is not None:
                remaining = [item for item in followers if item is not follower]
                if remaining:
                    self._followers[session_id] = remaining
                else:
                    self._followers.pop(session_id, None)
            if follower.counted:
                follower.counted = False
                owner_id = follower.owner_id
                current = self._owner_stream_counts.get(owner_id, 0)
                if current <= 1:
                    self._owner_stream_counts.pop(owner_id, None)
                else:
                    self._owner_stream_counts[owner_id] = current - 1
            if (
                session_id.startswith("anon-")
                and session_id not in self._subscribers
                and session_id not in self._followers
            ):
                self._buffers.pop(session_id, None)
        event = follower.event
        if wake and event is not None:
            _call_on_loop(follower.loop, _running_loop(), event.set)

    def _bind_follower(self, follower: _Follower) -> asyncio.Event:
        """Bind a follower to the running loop and return its wake event."""
        loop = asyncio.get_running_loop()
        with self._lock:
            event = follower.event
            if event is None:
                follower.loop = loop
                event = follower.event = asyncio.Event()
        return event

    def _mark_gap(self, follower: _Follower) -> None:
        with self._lock:
            follower.gap = True

    def _poll_follower(self, follower: _Follower, *, resync: bool) -> list[SseFrame] | None:
        """Advance a follower's cursor over the replay log.

        Returns:
            The frames after the cursor, an empty list when the follower is caught
            up, or ``None`` when it is finished. A gap returns the resync marker
            frame alone. With ``resync`` the cursor then restarts at the oldest
            retained frame, and a closed follower still returns the frames
            published before the close.
        """
        with self._lock:
            if follower.closed and not resync:
                return None
            buffer = follower.buffer
            frames = None if follower.gap else buffer.read_after(follower.cursor)
            if frames is None:
                follower.gap = not resync
                if resync:
                    follower.cursor = buffer.first_seq - 1
                return [_RESYNC_FRAME]
            if frames:
                follower.cursor += len(frames)
                return frames
            return None if follower.ended or follower.closed else frames


class CacheSseStreamBroker(SseStreamBroker):
    """SSE stream broker that also keeps each session's replay log in a shared ``SyncCacheStore``.

    Every frame takes one cache slot, claimed with ``SyncCacheStore.add`` so
    two workers appending at once both keep their frames. Live fan-out stays
    local to the worker; the shared log serves resume and
    ``replay_after_checked``. Stores whose scheme is not ``memory`` or
    ``shm`` are written from a writer thread, so ``publish`` never waits on
    network or object I/O.

    Shared keys under ``key_prefix``: ``h:{session_id}`` holds
    ``"{epoch}:{seq}"`` of the last written slot, and
    ``f:{session_id}:{epoch}:{seq}`` holds one MessagePack frame record or the
    one-byte tombstone that marks a frame the log could not keep.
    """

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:sse:",
        replay_capacity: int = 1024,
        ttl_seconds: float | None = 3600.0,
        store_capacity: int | None = None,
        max_pending_writes: int = 4096,
    ) -> None:
        """Create a broker over ``store``, or over a store it builds from ``cache_url``.

        Args:
            store: Shared store. The broker closes only a store it built.
            cache_url: Store URL used when ``store`` is ``None``.
            key_prefix: Prefix of every shared key.
            replay_capacity: Frames retained per session, locally and in the shared log.
            ttl_seconds: Expiry of shared slots and heads, or ``None`` for none.
            store_capacity: Entry capacity of a store built from ``cache_url``.
                Defaults to ``max(2048, replay_capacity * 16)``.
            max_pending_writes: Writer-thread queue bound. A frame published while
                the queue is full fans out locally and leaves a tombstone in the shared log.

        Raises:
            ValueError: If ``max_pending_writes`` is less than ``1``.
        """
        require_positive_int(max_pending_writes, "CacheSseStreamBroker.max_pending_writes")
        if ttl_seconds is not None:
            require_positive_finite(ttl_seconds, "CacheSseStreamBroker.ttl_seconds")
        if store_capacity is not None:
            require_positive_int(store_capacity, "CacheSseStreamBroker.store_capacity")
        super().__init__(replay_capacity=replay_capacity)
        self.key_prefix = key_prefix
        self.ttl_seconds = ttl_seconds
        self.max_pending_writes = max_pending_writes
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store
            if store is not None
            else SyncCacheStore(
                cache_url,
                key_prefix=key_prefix,
                default_ttl=ttl_seconds,
                capacity=store_capacity if store_capacity is not None else max(2048, replay_capacity * 16),
            )
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
        self._write_behind = self._store.scheme not in _INLINE_SCHEMES
        self._origin = secrets.token_hex(4)
        self._origin_seq = 0
        self._pending: dict[str, dict[int, SseFrame]] = {}
        self._hints: dict[str, tuple[str, str, int]] = {}
        self._known_head: dict[str, tuple[str, int]] = {}
        self._torn: dict[str, int] = {}
        self._warned: set[str] = set()
        self._queued = 0
        self._drained = threading.Condition(self._lock)
        self._queue: queue.SimpleQueue[_WriteOp | None] | None = None
        self._writer: threading.Thread | None = None
        self._writer_pid = 0
        self._writer_failing = False

    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool:
        """Publish a frame to local streams and append it to the shared replay log."""
        frame = _mark(frame, terminal, pause)
        start_writer: threading.Thread | None = None
        overflow = False
        with self._lock:
            followers, subscribers = self._append_locked(session_id, frame)
            self._origin_seq += 1
            origin_seq = self._origin_seq
            if self._write_behind:
                if self._queued >= self.max_pending_writes:
                    self._torn.setdefault(session_id, origin_seq)
                    overflow = session_id not in self._warned
                    self._warned.add(session_id)
                else:
                    start_writer = self._enqueue_locked(_WriteOp(session_id, frame, origin_seq))
                    self._pending.setdefault(session_id, {})[origin_seq] = frame
            else:
                self._pending.setdefault(session_id, {})[origin_seq] = frame
        if start_writer is not None:
            start_writer.start()
        if overflow:
            logger.warning("SSE replay writer queue is full; session %r has a gap in its shared log", session_id)
        delivered = self._fan_out(session_id, frame, followers, subscribers) if followers or subscribers else False
        if not self._write_behind:
            try:
                self._persist(session_id, frame, origin_seq)
            finally:
                with self._lock:
                    self._forget_pending_locked(session_id, origin_seq)
        return delivered

    def replay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Read the shared replay log after a cursor, including frames published by other workers.

        Frames this broker published that the writer thread has not stored yet
        are included. ``None`` means the cursor is unknown or no longer retained.
        The read costs a bounded number of store calls: a cursor that neither
        the hint nor the id index resolves is looked for only among the newest
        ``_SCAN_LIMIT`` slots. On a network store these calls block, so event-loop
        callers use ``areplay_after_checked``.
        """
        with self._lock:
            pending = list(self._pending.get(session_id, {}).items())
        found, records = self._read_shared(session_id, last_event_id)
        if not found:
            return super().replay_after_checked(session_id, last_event_id)
        if records is None:
            return _pending_after(pending, last_event_id) if last_event_id else None
        return self._merge(records, pending, last_event_id)

    def replay_after(self, session_id: str, last_event_id: str) -> SseReplay:
        """Return shared frames after a cursor, or every readable frame with ``gap`` set."""
        frames = self.replay_after_checked(session_id, last_event_id)
        if frames is not None:
            return SseReplay(frames)
        with self._lock:
            pending = list(self._pending.get(session_id, {}).items())
        window = self._read_window(session_id)
        if window is None:
            return super().replay_after(session_id, last_event_id)
        return SseReplay(self._merge(window, pending, ""), gap=True)

    async def areplay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Return ``replay_after_checked``, reading a network store on a worker thread."""
        if self._write_behind:
            return await asyncio.to_thread(self.replay_after_checked, session_id, last_event_id)
        return self.replay_after_checked(session_id, last_event_id)

    async def areplay_after(self, session_id: str, last_event_id: str) -> SseReplay:
        """Return ``replay_after``, reading a network store on a worker thread."""
        if self._write_behind:
            return await asyncio.to_thread(self.replay_after, session_id, last_event_id)
        return self.replay_after(session_id, last_event_id)

    def close_session(self, session_id: str) -> None:
        """Close active SSE streams and delete the session's shared replay log."""
        super().close_session(session_id)
        start_writer: threading.Thread | None = None
        with self._lock:
            self._hints.pop(session_id, None)
            self._known_head.pop(session_id, None)
            self._warned.discard(session_id)
            if self._write_behind:
                start_writer = self._enqueue_locked(_WriteOp(session_id, None, 0))
            else:
                self._pending.pop(session_id, None)
                self._torn.pop(session_id, None)
        if start_writer is not None:
            start_writer.start()
        if not self._write_behind:
            self._delete_shared(session_id)

    def flush(self, timeout: float = 5.0) -> bool:
        """Block until queued shared-log writes are stored.

        Returns:
            True when the writer queue drained within ``timeout`` seconds.
        """
        if not self._write_behind:
            return True
        with self._drained:
            return self._drained.wait_for(lambda: self._queued == 0, timeout)

    def close(self, timeout: float = 5.0) -> None:
        """Drain and stop the writer thread, then release the store if this broker built it."""
        self.flush(timeout)
        with self._lock:
            writer, work = self._writer, self._queue
            self._writer = None
            self._queue = None
        if writer is not None and work is not None and writer.is_alive():
            work.put(None)
            writer.join(timeout)
        if self._owns_store:
            self._store.close()

    def _position_follower(
        self,
        session_id: str,
        buffer: SseReplayBuffer,
        last_event_id: str | None,
        *,
        resync: bool,
    ) -> _Follower:
        """Start a resuming follower at the local log head with a shared-log prefix loader."""
        if last_event_id is None:
            return super()._position_follower(session_id, buffer, last_event_id, resync=resync)
        follower = _Follower(buffer, buffer.last_seq, gap=False)
        follower.prefix_loader = partial(self._load_prefix, session_id, last_event_id, self._origin_seq, resync)
        follower.prefix_blocking = self._write_behind
        return follower

    def _load_prefix(self, session_id: str, last_event_id: str, mark: int, resync: bool) -> list[SseFrame] | None:
        """Return the frames after a cursor that precede a follower's local cursor.

        Records this broker published after ``mark`` are left out because they
        arrive through the local log.

        An empty cursor on a session with no shared head yet is not a gap: the
        prefix is this broker's unstored frames.

        Returns:
            The prefix, or ``None`` for a gap. With ``resync`` a gap returns the
            resync frame followed by every readable frame.
        """
        with self._lock:
            pending = [(seq, frame) for seq, frame in self._pending.get(session_id, {}).items() if seq <= mark]
        origin = self._origin
        found, records = self._read_shared(session_id, last_event_id)
        if found and records is not None:
            kept = [record for record in records if record.origin != origin or record.origin_seq <= mark]
            return self._merge(kept, pending, last_event_id)
        frames = _pending_after(pending, last_event_id) if last_event_id or not found else None
        if frames is not None or not resync:
            return frames
        window = self._read_window(session_id) or []
        kept = [record for record in window if record.origin != origin or record.origin_seq <= mark]
        return [_RESYNC_FRAME, *self._merge(kept, pending, "")]

    def _merge(
        self, records: Sequence[_StoredFrame], pending: Sequence[tuple[int, SseFrame]], last_event_id: str
    ) -> list[SseFrame]:
        """Append this broker's unstored frames to shared records, skipping those already stored."""
        frames = [record.to_frame() for record in records]
        if not pending:
            return frames
        after = _pending_after(pending, last_event_id) if last_event_id else None
        stored = {record.origin_seq for record in records if record.origin == self._origin}
        candidates = pending if after is None else pending[len(pending) - len(after) :]
        frames.extend(frame for seq, frame in candidates if seq not in stored)
        return frames

    def _enqueue_locked(self, op: _WriteOp) -> threading.Thread | None:
        """Queue a writer operation. The caller holds the lock and starts the returned thread, if any."""
        pid = os.getpid()
        created: threading.Thread | None = None
        if self._queue is None or self._writer is None or self._writer_pid != pid:
            if self._writer_pid and self._writer_pid != pid:
                self._pending.clear()
                self._torn.clear()
                self._queued = 0
            work: queue.SimpleQueue[_WriteOp | None] = queue.SimpleQueue()
            created = threading.Thread(target=self._run_writer, args=(work,), name=_WRITER_THREAD_NAME, daemon=True)
            self._queue, self._writer, self._writer_pid = work, created, pid
        self._queued += 1
        self._queue.put(op)
        return created

    def _run_writer(self, work: queue.SimpleQueue[_WriteOp | None]) -> None:
        """Store queued operations in order until the stop sentinel arrives."""
        while (op := work.get()) is not None:
            session_id, frame = op.session_id, op.frame
            try:
                if frame is None:
                    self._delete_shared(session_id)
                else:
                    self._persist(session_id, frame, op.origin_seq)
                if work.empty():
                    self._seal_torn()
                self._writer_failing = False
            except Exception:
                if not self._writer_failing:
                    self._writer_failing = True
                    logger.exception("SSE replay writer failed to update the shared log for session %r", session_id)
            finally:
                with self._drained:
                    if frame is None:
                        self._torn.pop(session_id, None)
                    else:
                        self._forget_pending_locked(session_id, op.origin_seq)
                    self._queued -= 1
                    if self._queued == 0:
                        self._drained.notify_all()

    def _forget_pending_locked(self, session_id: str, origin_seq: int) -> None:
        entries = self._pending.get(session_id)
        if entries is not None:
            entries.pop(origin_seq, None)
            if not entries:
                del self._pending[session_id]

    def _seal_torn(self) -> None:
        """Write one tombstone for every session that lost a frame."""
        with self._lock:
            torn = list(self._torn.items())
            self._torn.clear()
        for index, (session_id, _) in enumerate(torn):
            try:
                head = self._open_head(session_id)
                if head is not None:
                    self._claim(session_id, head[0], head[1], _TOMBSTONE)
            except Exception:
                with self._lock:
                    for lost_session, lost_seq in torn[index:]:
                        self._torn.setdefault(lost_session, lost_seq)
                raise

    def _persist(self, session_id: str, frame: SseFrame, origin_seq: int) -> None:
        """Append one frame to the shared log, after a tombstone when the session lost a frame.

        A store error marks the session so its next append starts with a tombstone.
        """
        try:
            self._append_record(session_id, frame, origin_seq)
        except BaseException:
            with self._lock:
                self._torn.setdefault(session_id, origin_seq)
            raise

    def _append_record(self, session_id: str, frame: SseFrame, origin_seq: int) -> None:
        data = frame.data
        record = encode_msgpack_bytes(
            _StoredFrame(
                frame.id,
                frame.event,
                data.encode("utf-8") if isinstance(data, str) else data,
                frame.retry_ms,
                self._origin,
                origin_seq,
                _frame_flags(frame),
            )
        )
        head = self._open_head(session_id)
        if head is None:
            logger.error("SSE replay log for session %r has no head; frame left out of the shared log", session_id)
            with self._lock:
                self._torn.setdefault(session_id, origin_seq)
            return
        epoch, seq = head
        with self._lock:
            lost_seq = self._torn.get(session_id)
            torn = lost_seq is not None and origin_seq > lost_seq
            if torn:
                del self._torn[session_id]
        if torn:
            seq = self._claim(session_id, epoch, seq, _TOMBSTONE) or seq
        self._claim(session_id, epoch, seq, record, frame.id)

    def _claim(self, session_id: str, epoch: str, after: int, value: bytes, event_id: str = "") -> int | None:
        """Claim the first free slot after ``after``, store ``value`` there, and advance the head.

        A value the store refuses becomes a tombstone in the same slot. A stored
        record with an ``event_id`` also writes the id index key, so a cursor
        resolves to its slot with one ``get``.

        Returns:
            The claimed sequence, or ``None`` when every probe found a taken slot.
        """
        store = self._store
        ttl = self.ttl_seconds
        with self._lock:
            known = self._known_head.get(session_id)
        if known is not None and known[0] == epoch and known[1] > after:
            after = known[1]
        seq = after + 1
        collided = False
        probe_limit = max(_SLOT_PROBES, self.replay_capacity)
        for _ in range(probe_limit):
            key = self._slot_key(session_id, epoch, seq)
            if store.add(key, value, ttl=ttl):
                break
            if store.has(key):
                collided = True
                latest = self._read_head(session_id)
                if latest is not None and latest[0] == epoch and latest[1] >= seq:
                    seq = latest[1] + 1
                else:
                    seq += 1
                continue
            if value == _TOMBSTONE:
                break
            with self._lock:
                warn = session_id not in self._warned
                self._warned.add(session_id)
            if warn:
                logger.warning("SSE replay store refused a frame for session %r; resume across it is a gap", session_id)
            value = _TOMBSTONE
        else:
            logger.error("SSE replay log for session %r found no free slot after %d probes", session_id, probe_limit)
            return None
        if event_id and value != _TOMBSTONE:
            store.set(self._index_key(session_id, epoch, event_id), b"%d" % seq, ttl=ttl)
        should_write_head = True
        if collided:
            current = self._read_head(session_id)
            if current is not None and current[0] == epoch and current[1] >= seq:
                should_write_head = False
        if should_write_head:
            store.set(self._head_key(session_id), f"{epoch}:{seq}".encode("ascii"), ttl=ttl)
        with self._lock:
            prev = self._known_head.get(session_id)
            if prev is None or prev[0] != epoch or seq > prev[1]:
                self._known_head[session_id] = (epoch, seq)
        if seq > self.replay_capacity:
            evicted = self._slot_key(session_id, epoch, seq - self.replay_capacity)
            if ttl is None:
                old = _decode_slot(store.get(evicted))
                if old is not None and old.id:
                    store.delete(self._index_key(session_id, epoch, old.id))
            store.delete(evicted)
        return seq

    def _head_key(self, session_id: str) -> str:
        return f"{self._relative_prefix}h:{session_id}"

    def _slot_key(self, session_id: str, epoch: str, seq: int) -> str:
        return f"{self._relative_prefix}f:{session_id}:{epoch}:{seq}"

    def _index_key(self, session_id: str, epoch: str, event_id: str) -> str:
        return f"{self._relative_prefix}i:{session_id}:{epoch}:{event_id}"

    def _read_head(self, session_id: str) -> tuple[str, int] | None:
        raw = self._store.get(self._head_key(session_id))
        if raw is None:
            return None
        epoch, _, seq = raw.decode("ascii", "replace").partition(":")
        return (epoch, int(seq)) if epoch and seq.isdigit() else None

    def _open_head(self, session_id: str) -> tuple[str, int] | None:
        """Return the session head, starting a new epoch when it is missing."""
        for _ in range(_HEAD_ATTEMPTS):
            head = self._read_head(session_id)
            if head is not None:
                return head
            epoch = secrets.token_hex(4)
            if self._store.add(self._head_key(session_id), f"{epoch}:0".encode("ascii"), ttl=self.ttl_seconds):
                return epoch, 0
        return None

    def _find_top(self, session_id: str, epoch: str, head_seq: int) -> tuple[int, dict[int, bytes]]:
        """Probe forward from the head, which out-of-order writers can leave behind the newest slot."""
        top = head_seq
        seen: dict[int, bytes] = {}
        for _ in range(max(_SLOT_PROBES, self.replay_capacity)):
            raw = self._store.get(self._slot_key(session_id, epoch, top + 1))
            if raw is None:
                break
            top += 1
            seen[top] = raw
        return top, seen

    def _fetch(self, session_id: str, epoch: str, seqs: Iterable[int], seen: dict[int, bytes]) -> None:
        """Load the slots in ``seqs`` missing from ``seen`` with batched ``get_many`` calls."""
        missing = [seq for seq in seqs if seq not in seen]
        store = self._store
        for offset in range(0, len(missing), _FETCH_BATCH):
            batch = {self._slot_key(session_id, epoch, seq): seq for seq in missing[offset : offset + _FETCH_BATCH]}
            for key, raw in store.get_many(list(batch)).items():
                seen[batch[key]] = raw

    def _locate(
        self, session_id: str, epoch: str, event_id: str, top: int, floor: int, seen: dict[int, bytes]
    ) -> int | None:
        """Return the slot holding ``event_id``, or ``None`` when it is unknown or evicted.

        The per-session hint and the id index key answer in memory or with one
        ``get``. Only an index miss scans, and the scan reads at most
        ``_SCAN_LIMIT`` of the newest slots in one batch; a cursor not found
        there reads as a gap.
        """
        with self._lock:
            hint = self._hints.get(session_id)
        if hint is not None and hint[0] == event_id and hint[1] == epoch and floor <= hint[2] <= top:
            return hint[2]
        raw = self._store.get(self._index_key(session_id, epoch, event_id))
        if raw is not None and raw.isdigit():
            seq = int(raw)
            if seq < floor:
                return None
            if seq <= top:
                return seq
        low = max(floor, top - _SCAN_LIMIT)
        self._fetch(session_id, epoch, range(top, low, -1), seen)
        for seq in range(top, low, -1):
            record = _decode_slot(seen.get(seq))
            if record is not None and record.id == event_id:
                return seq
        return None

    def _read_shared(self, session_id: str, last_event_id: str) -> tuple[bool, list[_StoredFrame] | None]:
        """Read the shared records after a cursor.

        Returns:
            Whether the session has a head, and the records after the cursor or
            ``None`` when the cursor is unknown, evicted, or behind a tombstone.
        """
        head = self._read_head(session_id)
        if head is None:
            return False, None
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        floor = max(0, top - self.replay_capacity)
        if not last_event_id:
            if floor > 0:
                return True, None
            start = 1
        else:
            found = self._locate(session_id, epoch, last_event_id, top, floor, seen)
            if found is None:
                return True, None
            start = found + 1
        self._fetch(session_id, epoch, range(start, top + 1), seen)
        records: list[_StoredFrame] = []
        for seq in range(start, top + 1):
            record = _decode_slot(seen.get(seq))
            if record is None:
                return True, None
            records.append(record)
        self._remember(session_id, epoch, start - 1, records)
        return True, records

    def _remember(self, session_id: str, epoch: str, start_seq: int, records: Sequence[_StoredFrame]) -> None:
        """Store the cursor hint for the newest returned record that has an id."""
        for offset in range(len(records) - 1, -1, -1):
            if records[offset].id:
                with self._lock:
                    if len(self._hints) >= _MAX_HINTS and session_id not in self._hints:
                        self._hints.clear()
                    self._hints[session_id] = (records[offset].id, epoch, start_seq + offset + 1)
                return

    def _read_window(self, session_id: str) -> list[_StoredFrame] | None:
        """Return every readable record in the retained window, or ``None`` when the session has no head."""
        head = self._read_head(session_id)
        if head is None:
            return None
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        seqs = range(max(0, top - self.replay_capacity) + 1, top + 1)
        self._fetch(session_id, epoch, seqs, seen)
        return [record for seq in seqs if (record := _decode_slot(seen.get(seq))) is not None]

    def _delete_shared(self, session_id: str) -> None:
        """Delete the session head, every retained slot, and their id index keys in one ``delete_many`` call."""
        head = self._read_head(session_id)
        if head is None:
            return
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        seqs = range(max(0, top - self.replay_capacity) + 1, top + 1)
        self._fetch(session_id, epoch, seqs, seen)
        keys = [self._head_key(session_id)]
        for seq in seqs:
            keys.append(self._slot_key(session_id, epoch, seq))
            record = _decode_slot(seen.get(seq))
            if record is not None and record.id:
                keys.append(self._index_key(session_id, epoch, record.id))
        self._store.delete_many(keys)


class _FollowReader:
    """Read loop shared by the frame and byte views of one follower."""

    __slots__ = ("_broker", "_follower", "_pending", "_released", "_resync", "session_id")

    def __init__(self, broker: SseStreamBroker, session_id: str, follower: _Follower, *, resync: bool) -> None:
        self.session_id = session_id
        self._broker = broker
        self._follower = follower
        self._resync = resync
        self._pending: list[SseFrame] = []
        self._released = False

    async def _next_frame(self, timeout: float | None) -> SseFrame | None:
        """Return the next frame, or ``None`` once the follower is finished.

        The first call loads the follower's prefix, the frames retained outside
        this broker's log, when it has one.

        Raises:
            TimeoutError: If ``timeout`` seconds pass without a frame.
        """
        follower = self._follower
        event = follower.event
        if event is None:
            event = self._broker._bind_follower(follower)
        loader = follower.prefix_loader
        if loader is not None:
            prefix = await asyncio.to_thread(loader) if follower.prefix_blocking else loader()
            follower.prefix_loader = None
            if prefix is None:
                self._broker._mark_gap(follower)
            elif prefix:
                prefix.reverse()
                self._pending = prefix
        while True:
            if self._released or (follower.closed and not self._resync):
                return None
            if self._pending:
                return self._pending.pop()
            event.clear()
            batch = self._broker._poll_follower(follower, resync=self._resync)
            if batch is None:
                return None
            if batch:
                batch.reverse()
                self._pending = batch
            elif timeout is None:
                await event.wait()
            elif not await _wait_event(event, timeout):
                raise TimeoutError

    def _release(self) -> None:
        if self._released:
            return
        self._released = True
        self._broker._detach_follower(self.session_id, self._follower)


class SseSubscription(_FollowReader, AsyncIterator[SseFrame]):
    """Lossless frame subscription returned by ``SseStreamBroker.follow``.

    Use it as an async context manager, or call ``aclose``, to drop the
    subscription from the broker.

    Attributes:
        session_id: Session the subscription follows.
    """

    __slots__ = ("_last_event_id",)

    def __init__(
        self,
        broker: SseStreamBroker,
        session_id: str,
        follower: _Follower,
        last_event_id: str | None,
    ) -> None:
        super().__init__(broker, session_id, follower, resync=False)
        self._last_event_id = last_event_id or ""

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> SseFrame:
        """Return the next frame.

        Raises:
            SseReplayGapError: If the frames after the cursor are no longer retained.
                The subscription is closed afterwards.
            StopAsyncIteration: If the session was disconnected or closed.
        """
        if self._released:
            raise StopAsyncIteration
        frame = await self._next_frame(None)
        if frame is None:
            self._release()
            raise StopAsyncIteration
        if frame is _RESYNC_FRAME:
            self._release()
            raise SseReplayGapError(self.session_id, self._last_event_id)
        if frame.id:
            self._last_event_id = frame.id
        return frame

    async def aclose(self) -> None:
        """Close the subscription and drop it from the broker."""
        self._release()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        self._release()


class SseByteStream(_FollowReader, AsyncIterator[bytes]):
    """Encoded SSE byte stream with keepalives, returned by ``SseStreamBroker.open_stream``.

    Attributes:
        session_id: Session the stream follows.
        owner_id: Owner whose concurrent-stream quota the stream counts against.
        last_event_id: Cursor the stream was opened with.
    """

    __slots__ = ("_heartbeat_seconds", "last_event_id", "owner_id")

    def __init__(
        self,
        broker: SseStreamBroker,
        session_id: str,
        follower: _Follower,
        *,
        owner_id: str | None,
        last_event_id: str | None,
        heartbeat_seconds: float,
    ) -> None:
        super().__init__(broker, session_id, follower, resync=True)
        self.owner_id = owner_id
        self.last_event_id = last_event_id
        self._heartbeat_seconds = heartbeat_seconds

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> bytes:
        """Return the next encoded frame, or a keepalive comment after ``heartbeat_seconds`` of silence."""
        if self._released:
            raise StopAsyncIteration
        try:
            frame = await self._next_frame(self._heartbeat_seconds)
        except TimeoutError:
            return _KEEPALIVE
        except BaseException:
            self._release()
            raise
        if frame is None:
            self._release()
            raise StopAsyncIteration
        return frame.encode()

    async def aclose(self) -> None:
        """Close the stream subscription and release owner quota immediately."""
        self._release()


class SseAttachStream(_FollowReader, AsyncIterator[bytes]):
    """Encoded SSE byte stream returned by ``SseStreamBroker.attach``.

    Attributes:
        session_id: Stream the iterator follows.
    """

    __slots__ = (
        "_end_on_pause",
        "_evict_on_detach",
        "_exceeded",
        "_finished",
        "_heartbeat_seconds",
        "_on_detach",
        "_prefix",
        "_queued",
        "_stop_next",
        "_suffix",
    )

    def __init__(
        self,
        broker: SseStreamBroker,
        session_id: str,
        follower: _Follower,
        *,
        prelude: list[bytes],
        heartbeat_seconds: float,
        envelope: tuple[bytes, bytes] | None,
        exceeded: bytes,
        end_on_pause: bool,
        on_detach: Callable[[str], None] | None,
        evict_on_detach: bool,
    ) -> None:
        super().__init__(broker, session_id, follower, resync=True)
        self._queued = deque(prelude)
        self._heartbeat_seconds = heartbeat_seconds
        self._prefix, self._suffix = envelope if envelope is not None else (b"", b"")
        self._exceeded = exceeded
        self._end_on_pause = end_on_pause
        self._on_detach = on_detach
        self._evict_on_detach = evict_on_detach
        self._stop_next = False
        self._finished = False

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> bytes:
        """Return the next prelude, replayed, or live frame, or a keepalive after ``heartbeat_seconds``."""
        if self._finished or self._stop_next:
            self._finish()
            raise StopAsyncIteration
        if self._queued:
            return self._queued.popleft()
        try:
            frame = await self._next_frame(self._heartbeat_seconds)
        except TimeoutError:
            return _KEEPALIVE
        except BaseException:
            self._finish()
            raise
        if frame is None:
            self._finish()
            raise StopAsyncIteration
        if frame is _RESYNC_FRAME:
            self._stop_next = True
            return self._exceeded
        flags = _frame_flags(frame)
        if flags & _FLAG_TERMINAL or (flags & _FLAG_PAUSE and self._end_on_pause):
            self._stop_next = True
        if self._prefix or self._suffix:
            data = frame.data
            raw = data.encode("utf-8") if isinstance(data, str) else data
            frame = SseFrame(id=frame.id, event=frame.event, data=b"".join((self._prefix, raw, self._suffix)))
        return frame.encode()

    async def aclose(self) -> None:
        """Close the stream and release its owner quota."""
        self._finish()

    def _finish(self) -> None:
        if self._finished:
            return
        self._finished = True
        self._release()
        callback = self._on_detach
        if callback is not None:
            self._on_detach = None
            try:
                callback(self.session_id)
            except Exception:
                logger.exception("SSE on_detach callback failed for stream %r", self.session_id)
        if self._evict_on_detach and not self._broker.has_subscribers(self.session_id):
            self._broker.close_session(self.session_id)


_QUEUE_SLOTS: Final = 128
_KEEPALIVE: Final = b": keepalive\n\n"
_TOMBSTONE: Final = b"\x00"
_SLOT_PROBES: Final = 64
_SCAN_LIMIT: Final = 64
_FETCH_BATCH: Final = 128
_HEAD_ATTEMPTS: Final = 8
_MAX_HINTS: Final = 4096
_INLINE_SCHEMES: Final = frozenset({"memory", "shm"})
_WRITER_THREAD_NAME: Final = "vtb-sse-replay-writer"
_EVENT_ID_FORBIDDEN: Final = frozenset("\r\n\x00")
_FLAG_TERMINAL: Final = 1
_FLAG_PAUSE: Final = 2
_RESYNC_FRAME: Final = SseFrame(event=SSE_RESYNC_EVENT, data=b'{"reason":"replay_window_exceeded"}')


class _MarkedFrame(SseFrame, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Frame published with ``terminal`` or ``pause``; ``flags`` holds the marks."""

    flags: int = 0


def _mark(frame: SseFrame, terminal: bool, pause: bool) -> SseFrame:
    """Return ``frame`` carrying the terminal and pause marks, or unchanged when neither is set."""
    flags = (_FLAG_TERMINAL if terminal else 0) | (_FLAG_PAUSE if pause else 0)
    if not flags:
        return frame
    return _MarkedFrame(id=frame.id, event=frame.event, data=frame.data, retry_ms=frame.retry_ms, flags=flags)


def _frame_flags(frame: SseFrame) -> int:
    return frame.flags if type(frame) is _MarkedFrame else 0


class _StoredFrame(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """MessagePack record of one frame in a shared replay slot."""

    id: str
    event: str
    data: bytes
    retry_ms: int | None
    origin: str
    origin_seq: int
    flags: int = 0

    def to_frame(self) -> SseFrame:
        """Return the wire frame this record stores, with its terminal and pause marks."""
        if self.flags:
            return _MarkedFrame(id=self.id, event=self.event, data=self.data, retry_ms=self.retry_ms, flags=self.flags)
        return SseFrame(id=self.id, event=self.event, data=self.data, retry_ms=self.retry_ms)


def _running_loop() -> asyncio.AbstractEventLoop | None:
    """Return the event loop running on the calling thread, or ``None``."""
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


def _call_on_loop(
    loop: asyncio.AbstractEventLoop | None,
    current: asyncio.AbstractEventLoop | None,
    callback: Callable[..., object],
    *args: object,
) -> bool:
    """Run ``callback`` on ``loop``, directly when the caller already runs there.

    Returns:
        False when ``loop`` is closed and the callback could not be scheduled.
    """
    if loop is None or loop is current:
        callback(*args)
        return True
    try:
        loop.call_soon_threadsafe(callback, *args)
    except RuntimeError:
        return False
    return True


class _QueueSubscriber:
    """Queue subscriber registered by ``subscribe`` or ``replay_subscription``."""

    __slots__ = ("loop", "send_stream")

    def __init__(self, send_stream: MemoryObjectSendStream[SseFrame], loop: asyncio.AbstractEventLoop | None) -> None:
        self.send_stream = send_stream
        self.loop = loop


class _Follower:
    """Cursor of one ``follow`` or ``open_stream`` subscriber over a session replay log.

    ``loop`` and ``event`` are set once, under the broker lock, by the first
    read. ``gap``, ``ended``, ``closed``, and ``counted`` change only under
    the broker lock.
    """

    __slots__ = (
        "buffer",
        "closed",
        "counted",
        "cursor",
        "ended",
        "event",
        "gap",
        "loop",
        "owner_id",
        "prefix_blocking",
        "prefix_loader",
    )

    def __init__(self, buffer: SseReplayBuffer, cursor: int, *, gap: bool) -> None:
        self.buffer = buffer
        self.cursor = cursor
        self.gap = gap
        self.ended = False
        self.closed = False
        self.counted = False
        self.owner_id: str | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.event: asyncio.Event | None = None
        self.prefix_loader: Callable[[], list[SseFrame] | None] | None = None
        self.prefix_blocking = False


async def _wait_event(event: asyncio.Event, timeout: float) -> bool:
    """Wait for ``event`` up to ``timeout`` seconds and return whether it was set.

    A loop timer wakes the wait instead of ``asyncio.timeout``, which needs a current
    task; native streaming routes step their body iterator outside any task.
    """
    if event.is_set():
        return True
    timed_out = False

    def expire() -> None:
        nonlocal timed_out
        timed_out = True
        event.set()

    handle = asyncio.get_running_loop().call_later(timeout, expire)
    try:
        await event.wait()
    finally:
        handle.cancel()
    return not timed_out


def _close_quietly(send_stream: MemoryObjectSendStream[SseFrame]) -> None:
    with contextlib.suppress(Exception):
        send_stream.close()


class _WriteOp(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Shared-log operation queued for the writer thread. ``frame`` is ``None`` for a session close."""

    session_id: str
    frame: SseFrame | None
    origin_seq: int


def _decode_slot(raw: bytes | None) -> _StoredFrame | None:
    """Decode a slot value, returning ``None`` for a missing slot, a tombstone, or a corrupt record."""
    if raw is None or raw == _TOMBSTONE:
        return None
    try:
        record: _StoredFrame = decode_msgpack(raw, type=_StoredFrame)
    except msgspec.DecodeError:
        return None
    return record


def _pending_after(pending: Sequence[tuple[int, SseFrame]], last_event_id: str) -> list[SseFrame] | None:
    """Return pending frames after the one whose id is ``last_event_id``, or ``None`` when none matches.

    An empty cursor returns every pending frame.
    """
    if not last_event_id:
        return [frame for _, frame in pending]
    for index in range(len(pending) - 1, -1, -1):
        if pending[index][1].id == last_event_id:
            return [frame for _, frame in pending[index + 1 :]]
    return None
