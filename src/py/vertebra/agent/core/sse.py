"""Server-Sent Events (SSE) frame codec, bounded replay buffer, and stream broker.

This module provides SSE frame formatting compliant with the W3C EventSource
specification, bounded replay buffers supporting Last-Event-ID reconnection,
and multi-subscriber stream brokers for streaming agentic responses.
"""

import asyncio
import contextlib
from collections import deque
from collections.abc import AsyncIterator, Callable, Iterable, Iterator, Sequence
from itertools import islice
from typing import Final, Self

import anyio
import msgspec
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream

from vertebra.cache import SyncCacheStore
from vertebra.typing import VertebraError
from vertebra.utils.serializers import decode_json, decode_msgpack, encode_json_bytes, encode_msgpack_bytes

SSE_RESYNC_EVENT: Final = "resync"

_QUEUE_SLOTS: Final = 128
_KEEPALIVE: Final = b": keepalive\n\n"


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


class _StoredFrame(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """MessagePack record of one frame in the shared replay cache."""

    id: str
    event: str
    data: bytes
    retry_ms: int | None = None
    origin: str = ""
    origin_seq: int = 0


class SseReplayBuffer:
    """Bounded ring buffer recording recent SSE frames for client reconnection replay.

    Every appended frame gets the next sequence number, starting at ``1``.
    ``last_seq`` is the sequence of the newest frame and ``0`` before the
    first append.
    """

    __slots__ = ("_buffer", "capacity", "last_seq")

    def __init__(self, capacity: int = 1024) -> None:
        self.capacity = capacity
        self.last_seq = 0
        self._buffer: deque[SseFrame] = deque(maxlen=capacity)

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


_RESYNC_FRAME: Final = SseFrame(event=SSE_RESYNC_EVENT, data=b'{"reason":"replay_window_exceeded"}')


class _Follower:
    """Cursor of one ``follow`` or ``open_stream`` subscriber over a session replay log."""

    __slots__ = ("buffer", "closed", "cursor", "ended", "event", "gap", "loop", "prefix_loader")

    def __init__(self, buffer: SseReplayBuffer, cursor: int, *, gap: bool) -> None:
        self.buffer = buffer
        self.cursor = cursor
        self.gap = gap
        self.ended = False
        self.closed = False
        self.loop: asyncio.AbstractEventLoop | None = None
        self.event: asyncio.Event | None = None
        self.prefix_loader: Callable[[], list[SseFrame] | None] | None = None


class SseStreamBroker:
    """Manages SSE subscriber channels, replay buffers, and message distribution.

    ``follow`` and ``open_stream`` read the per-session replay log through a
    cursor, so a slow subscriber never loses a frame while it stays inside the
    retained window. ``subscribe`` and ``replay_subscription`` return bounded
    queues that only wake their reader.
    """

    def __init__(self, replay_capacity: int = 1024) -> None:
        self.replay_capacity = replay_capacity
        self._buffers: dict[str, SseReplayBuffer] = {}
        self._subscribers: dict[str, list[MemoryObjectSendStream[SseFrame]]] = {}
        self._followers: dict[str, list[_Follower]] = {}
        self._owner_stream_counts: dict[str | None, int] = {}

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
    ) -> Iterator[tuple[MemoryObjectReceiveStream[SseFrame], SseReplay]]:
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
        buffer = self._buffers.get(session_id)
        if buffer is None:
            return SseReplay(gap=bool(last_event_id))
        frames = buffer.replay_since_checked(last_event_id)
        if frames is None:
            return SseReplay(buffer.all_frames(), gap=True)
        return SseReplay(frames)

    def replay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Return events after a cursor and report when history no longer contains it."""
        buffer = self._buffers.get(session_id)
        return buffer.replay_since_checked(last_event_id) if buffer is not None else ([] if not last_event_id else None)

    def follow(self, session_id: str, last_event_id: str | None = None) -> "SseSubscription":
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
    ) -> "SseByteStream":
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
            session_id, last_event_id, owner_id=owner_id, max_streams_per_owner=max_streams_per_owner
        )
        return SseByteStream(
            self,
            session_id,
            follower,
            owner_id=owner_id,
            last_event_id=last_event_id,
            heartbeat_seconds=heartbeat_seconds,
        )

    def publish(self, session_id: str, frame: SseFrame) -> bool:
        """Publish a frame to a specific session's replay buffer and active streams.

        Returns:
            True when the session has a follower or a live queue subscriber.
        """
        replay_buf = self._buffers.get(session_id)
        if replay_buf is None:
            replay_buf = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
        replay_buf.append(frame)

        followers = self._followers.get(session_id)
        if followers:
            for follower in followers:
                if follower.event is not None:
                    follower.event.set()

        streams = self._subscribers.get(session_id)
        if not streams:
            return bool(followers)
        alive_streams: list[MemoryObjectSendStream[SseFrame]] = []
        for send_stream in streams:
            try:
                send_stream.send_nowait(frame)
            except (anyio.ClosedResourceError, anyio.BrokenResourceError):
                continue
            except anyio.WouldBlock:
                pass
            alive_streams.append(send_stream)

        if alive_streams:
            self._subscribers[session_id] = alive_streams
        else:
            self._subscribers.pop(session_id, None)
        return bool(followers) or bool(alive_streams)

    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int:
        """Broadcast a frame to all active sessions or a filtered subset."""
        target_ids = session_ids if session_ids is not None else list(self._buffers.keys())
        sent_count = 0
        for sid in target_ids:
            if self.publish(sid, frame):
                sent_count += 1
        return sent_count

    def disconnect(self, session_id: str) -> None:
        """End active SSE subscriptions for a session.

        Queue subscribers are closed. Followers yield the frames still after
        their cursor and then stop.
        """
        for follower in self._followers.pop(session_id, ()):
            follower.ended = True
            if follower.event is not None:
                follower.event.set()
        for send_stream in self._subscribers.pop(session_id, ()):
            with contextlib.suppress(Exception):
                send_stream.close()

    def close_session(self, session_id: str) -> None:
        """Close active SSE streams and delete replay buffers for a session.

        A ``follow`` subscription stops at once. An ``open_stream`` byte stream
        delivers the frames published before the close and then stops.
        """
        for follower in self._followers.pop(session_id, ()):
            follower.closed = True
            if follower.event is not None:
                follower.event.set()
        self.disconnect(session_id)
        self._buffers.pop(session_id, None)

    def active_stream_ids(self) -> tuple[str, ...]:
        """Return session IDs that currently have one or more active SSE subscribers."""
        return tuple(dict.fromkeys((*self._subscribers, *self._followers)))

    def owner_stream_count(self, owner_id: str | None = None) -> int:
        """Return the number of currently open SSE streams tracked for owner_id."""
        return self._owner_stream_counts.get(owner_id, 0)

    def _replay_seed(self, session_id: str) -> Sequence[SseFrame]:
        """Return frames retained outside this process for a session that has no local followers."""
        del session_id
        return ()

    def _subscribe_raw(
        self,
        session_id: str,
        last_event_id: str | None = None,
    ) -> tuple[MemoryObjectSendStream[SseFrame], MemoryObjectReceiveStream[SseFrame], SseReplayBuffer]:
        seed = self._replay_seed(session_id)
        replay_buf = self._buffers.get(session_id)
        if replay_buf is None or (seed and not self._followers.get(session_id)):
            replay_buf = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
            for frame in seed:
                replay_buf.append(frame)

        missed_frames = replay_buf.replay_since(last_event_id) if last_event_id else []
        send_stream, recv_stream = anyio.create_memory_object_stream[SseFrame](
            max(_QUEUE_SLOTS, len(missed_frames) + _QUEUE_SLOTS)
        )
        for frame in missed_frames:
            send_stream.send_nowait(frame)
        self._subscribers.setdefault(session_id, []).append(send_stream)

        return send_stream, recv_stream, replay_buf

    def _unsubscribe(
        self,
        session_id: str,
        send_stream: MemoryObjectSendStream[SseFrame],
        recv_stream: MemoryObjectReceiveStream[SseFrame],
    ) -> None:
        subscribers = self._subscribers.get(session_id)
        if subscribers is not None:
            remaining = [stream for stream in subscribers if stream is not send_stream]
            if remaining:
                self._subscribers[session_id] = remaining
            else:
                self._subscribers.pop(session_id, None)

        with contextlib.suppress(Exception):
            send_stream.close()
        with contextlib.suppress(Exception):
            recv_stream.close()

        if session_id.startswith("anon-") and session_id not in self._subscribers and session_id not in self._followers:
            self._buffers.pop(session_id, None)

    def _attach_follower(
        self,
        session_id: str,
        last_event_id: str | None,
        *,
        owner_id: str | None = None,
        max_streams_per_owner: int | None = None,
    ) -> _Follower:
        """Register a follower at the cursor named by ``last_event_id``.

        A ``max_streams_per_owner`` value counts the follower against ``owner_id``.

        Raises:
            StreamLimitExceededError: If the owner already holds ``max_streams_per_owner`` streams.
        """
        seed = self._replay_seed(session_id)
        if max_streams_per_owner is not None:
            active_count = self._owner_stream_counts.get(owner_id, 0)
            if active_count >= max_streams_per_owner:
                raise StreamLimitExceededError(
                    f"Maximum concurrent SSE streams ({max_streams_per_owner}) exceeded for owner"
                )
            self._owner_stream_counts[owner_id] = active_count + 1

        followers = self._followers.get(session_id)
        buffer = self._buffers.get(session_id)
        if buffer is None or (seed and not followers):
            buffer = self._buffers[session_id] = SseReplayBuffer(capacity=self.replay_capacity)
            for frame in seed:
                buffer.append(frame)

        if last_event_id is None:
            follower = _Follower(buffer, buffer.last_seq, gap=False)
        elif not last_event_id:
            follower = _Follower(buffer, buffer.first_seq - 1, gap=buffer.first_seq > 1)
        else:
            seq = buffer.seq_of(last_event_id)
            follower = _Follower(buffer, buffer.first_seq - 1 if seq is None else seq, gap=seq is None)
        self._followers[session_id] = [*followers, follower] if followers else [follower]
        return follower

    def _detach_follower(
        self,
        session_id: str,
        follower: _Follower,
        *,
        release_owner: bool = False,
        owner_id: str | None = None,
    ) -> None:
        """Close a follower, drop it from the session, and release its owner slot when it holds one."""
        follower.closed = True
        followers = self._followers.get(session_id)
        if followers is not None:
            remaining = [item for item in followers if item is not follower]
            if remaining:
                self._followers[session_id] = remaining
            else:
                self._followers.pop(session_id, None)
        if release_owner:
            current = self._owner_stream_counts.get(owner_id, 0)
            if current <= 1:
                self._owner_stream_counts.pop(owner_id, None)
            else:
                self._owner_stream_counts[owner_id] = current - 1
        if session_id.startswith("anon-") and session_id not in self._subscribers and session_id not in self._followers:
            self._buffers.pop(session_id, None)
        if follower.event is not None:
            follower.event.set()

    def _bind_follower(self, follower: _Follower) -> asyncio.Event:
        """Bind a follower to the running loop and return its wake event."""
        event = follower.event
        if event is None:
            follower.loop = asyncio.get_running_loop()
            event = follower.event = asyncio.Event()
        return event

    def _poll_follower(self, follower: _Follower, *, resync: bool) -> list[SseFrame] | None:
        """Advance a follower's cursor over the replay log.

        Returns:
            The frames after the cursor, an empty list when the follower is caught
            up, or ``None`` when it is finished. A gap returns the resync marker
            frame alone. With ``resync`` the cursor then restarts at the oldest
            retained frame, and a closed follower still returns the frames
            published before the close.
        """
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

        Raises:
            TimeoutError: If ``timeout`` seconds pass without a frame.
        """
        follower = self._follower
        event = follower.event
        if event is None:
            event = self._broker._bind_follower(follower)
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
            else:
                async with asyncio.timeout(timeout):
                    await event.wait()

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

    def _release(self) -> None:
        if self._released:
            return
        self._released = True
        self._broker._detach_follower(self.session_id, self._follower, release_owner=True, owner_id=self.owner_id)


class CacheSseStreamBroker(SseStreamBroker):
    """SSE stream broker persisting bounded replay frames in SyncCacheStore across workers."""

    def __init__(
        self,
        store: SyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:sse:",
        replay_capacity: int = 1024,
        ttl_seconds: float | None = 3600.0,
    ) -> None:
        super().__init__(replay_capacity=replay_capacity)
        self.key_prefix = key_prefix
        self.ttl_seconds = ttl_seconds
        self._owns_store = store is None
        self._store: SyncCacheStore = (
            store if store is not None else SyncCacheStore(cache_url, key_prefix=key_prefix, default_ttl=ttl_seconds)
        )

    def publish(self, session_id: str, frame: SseFrame) -> bool:
        """Publish a frame to local streams and persist it in the shared replay cache."""
        frames = self._load_frames(session_id)
        frames.append(frame)
        if len(frames) > self.replay_capacity:
            frames = frames[-self.replay_capacity :]
        self._save_frames(session_id, frames)
        self._register_session(session_id)
        return super().publish(session_id, frame)

    def replay_after_checked(self, session_id: str, last_event_id: str) -> list[SseFrame] | None:
        """Read the shared replay cursor, including frames published by another worker."""
        frames = self._load_frames(session_id)
        if not frames:
            return super().replay_after_checked(session_id, last_event_id)
        if not last_event_id:
            return frames
        for index, frame in enumerate(frames):
            if frame.id == last_event_id:
                return frames[index + 1 :]
        return None

    def broadcast(self, frame: SseFrame, session_ids: Sequence[str] | None = None) -> int:
        """Broadcast a frame to specified sessions or all locally and remotely known sessions."""
        if session_ids is None:
            merged = list(dict.fromkeys([*self._buffers.keys(), *self._load_sessions()]))
            return super().broadcast(frame, merged)
        return super().broadcast(frame, session_ids)

    def close_session(self, session_id: str) -> None:
        """Close active SSE streams and delete persisted replay state for a session."""
        super().close_session(session_id)
        self._store.delete(self._replay_key(session_id))
        sessions = self._load_sessions()
        if session_id in sessions:
            updated = [sid for sid in sessions if sid != session_id]
            self._save_sessions(updated)

    def close(self) -> None:
        """Release the backing SyncCacheStore if owned by this stream broker."""
        if self._owns_store:
            self._store.close()

    def _replay_seed(self, session_id: str) -> Sequence[SseFrame]:
        return self._load_frames(session_id)

    def _replay_key(self, session_id: str) -> str:
        return f"{self.key_prefix}replay:{session_id}"

    def _sessions_key(self) -> str:
        return f"{self.key_prefix}sessions"

    def _load_frames(self, session_id: str) -> list[SseFrame]:
        raw = self._store.get(self._replay_key(session_id))
        if raw is None:
            return []
        try:
            stored: list[_StoredFrame] = decode_msgpack(raw, type=list[_StoredFrame])
        except msgspec.DecodeError:
            return []
        return [SseFrame(id=item.id, event=item.event, data=item.data, retry_ms=item.retry_ms) for item in stored]

    def _save_frames(self, session_id: str, frames: list[SseFrame]) -> None:
        self._store.set(
            self._replay_key(session_id),
            encode_msgpack_bytes(
                [
                    _StoredFrame(
                        frame.id,
                        frame.event,
                        frame.data.encode("utf-8") if isinstance(frame.data, str) else frame.data,
                        frame.retry_ms,
                    )
                    for frame in frames
                ]
            ),
            ttl=self.ttl_seconds,
        )

    def _load_sessions(self) -> list[str]:
        raw = self._store.get(self._sessions_key())
        if raw is None:
            return []
        parsed = decode_json(raw)
        if not isinstance(parsed, list):
            return []
        return [str(item) for item in parsed]

    def _save_sessions(self, session_ids: list[str]) -> None:
        if not session_ids:
            self._store.delete(self._sessions_key())
            return
        self._store.set(
            self._sessions_key(),
            encode_json_bytes(list(dict.fromkeys(session_ids))),
            ttl=self.ttl_seconds,
        )

    def _register_session(self, session_id: str) -> None:
        sessions = self._load_sessions()
        if session_id not in sessions:
            sessions.append(session_id)
            self._save_sessions(sessions)


__all__ = [
    "SSE_RESYNC_EVENT",
    "CacheSseStreamBroker",
    "SseByteStream",
    "SseFrame",
    "SseReplay",
    "SseReplayBuffer",
    "SseReplayGapError",
    "SseStreamBroker",
    "SseSubscription",
    "StreamLimitExceededError",
]
