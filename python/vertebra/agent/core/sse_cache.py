"""Cache-backed SSE stream broker sharing session replay logs across workers.

This module provides ``CacheSseStreamBroker``, an ``SseStreamBroker`` subclass
that mirrors each session's replay log into a ``SyncCacheStore`` so other
workers can resume streams after ``Last-Event-ID``.
"""

import asyncio
import contextlib
import logging
import os
import queue
import secrets
import threading
from collections.abc import Callable, Iterable, Sequence
from functools import partial
from typing import TYPE_CHECKING, Any, Final

import msgspec

from vertebra.agent.core.sse import (
    RESYNC_FRAME,
    Follower,
    MarkedFrame,
    ReplayMode,
    SseFrame,
    SseReplay,
    SseReplayBuffer,
    SseStreamBroker,
    call_on_loop,
    frame_flags,
    mark_frame,
    running_loop,
)
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.cache import SyncCacheStore
from vertebra.cache.keys import resolve_relative_key_prefix
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

if TYPE_CHECKING:
    from vertebra.framework.realtime.streams import StreamBody

__all__ = ("CacheSseStreamBroker",)

logger = logging.getLogger(__name__)


class CacheSseStreamBroker(SseStreamBroker):
    """SSE stream broker that also keeps each session's replay log in a shared ``SyncCacheStore``.

    Every frame takes one cache slot, claimed with ``SyncCacheStore.add`` so
    two workers appending at once both keep their frames. When local followers
    attach, an adaptive shared-log poller relays remote frames in shared-log
    order. Stores whose scheme is not ``memory`` or ``shm`` are written from a
    writer thread and read off the event loop, so ``publish`` and polling never
    block the event loop on network or object I/O.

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
        poll_interval_min_s: float = 0.02,
        poll_interval_max_s: float = 0.5,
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
            poll_interval_min_s: Initial and active shared-log poll interval in seconds.
            poll_interval_max_s: Maximum idle shared-log poll interval in seconds.

        Raises:
            ValueError: If numeric bounds are invalid or ``poll_interval_min_s > poll_interval_max_s``.
        """
        require_positive_int(max_pending_writes, "CacheSseStreamBroker.max_pending_writes")
        if ttl_seconds is not None:
            require_positive_finite(ttl_seconds, "CacheSseStreamBroker.ttl_seconds")
        if store_capacity is not None:
            require_positive_int(store_capacity, "CacheSseStreamBroker.store_capacity")
        min_poll = require_positive_finite(poll_interval_min_s, "CacheSseStreamBroker.poll_interval_min_s")
        max_poll = require_positive_finite(poll_interval_max_s, "CacheSseStreamBroker.poll_interval_max_s")
        if min_poll > max_poll:
            raise ValueError("CacheSseStreamBroker.poll_interval_min_s must not exceed poll_interval_max_s")
        super().__init__(replay_capacity=replay_capacity)
        self.key_prefix = key_prefix
        self.ttl_seconds = ttl_seconds
        self.max_pending_writes = max_pending_writes
        self.poll_interval_min_s = min_poll
        self.poll_interval_max_s = max_poll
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
        self._closed = False
        self._pollers: dict[str, _PollerState] = {}
        self._polled_head: dict[str, tuple[str, int] | None] = {}
        self._remote_slots: dict[str, dict[tuple[str, int], int]] = {}
        self._buffer_slots: dict[str, dict[int, tuple[str, int]]] = {}
        self._prefix_max: dict[int, tuple[str, int]] = {}
        self._follower_sessions: dict[int, str] = {}
        self._poller_failing: set[str] = set()

    def publish(self, session_id: str, frame: SseFrame, *, terminal: bool = False, pause: bool = False) -> bool:
        """Publish a frame to local streams and append it to the shared replay log."""
        frame = mark_frame(frame, terminal, pause)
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
    ) -> "StreamBody":
        """Snapshot the live shared head off-loop when needed and attach the SSE stream."""
        if replay == "live" and self._write_behind:
            with self._lock:
                needs_snapshot = stream_id not in self._polled_head and not self._followers.get(stream_id)
            if needs_snapshot:
                snap = await asyncio.to_thread(self._snapshot_head, stream_id)
                with self._lock:
                    if stream_id not in self._polled_head and not self._followers.get(stream_id):
                        self._polled_head[stream_id] = snap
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

    def close_session(self, session_id: str) -> None:
        """Close active SSE streams, stop the session poller, and delete the shared replay log."""
        super().close_session(session_id)
        poller: _PollerState | None = None
        start_writer: threading.Thread | None = None
        with self._lock:
            poller = self._pollers.pop(session_id, None)
            self._polled_head.pop(session_id, None)
            self._remote_slots.pop(session_id, None)
            self._buffer_slots.pop(session_id, None)
            self._poller_failing.discard(session_id)
            for fid, sid in list(self._follower_sessions.items()):
                if sid == session_id:
                    self._follower_sessions.pop(fid, None)
                    self._prefix_max.pop(fid, None)
            self._hints.pop(session_id, None)
            self._known_head.pop(session_id, None)
            self._warned.discard(session_id)
            if self._write_behind:
                start_writer = self._enqueue_locked(_WriteOp(session_id, None, 0))
            else:
                self._pending.pop(session_id, None)
                self._torn.pop(session_id, None)
        if poller is not None:
            _stop_poller(poller)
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
        """Stop active pollers, drain and stop the writer thread, and release an owned store."""
        with self._lock:
            self._closed = True
            pollers = list(self._pollers.values())
            self._pollers.clear()
            self._polled_head.clear()
            self._remote_slots.clear()
            self._buffer_slots.clear()
            self._prefix_max.clear()
            self._follower_sessions.clear()
            self._poller_failing.clear()
        for poller in pollers:
            _stop_poller(poller)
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

    def _attach_follower(
        self,
        session_id: str,
        last_event_id: str | None,
        *,
        owner_id: str | None = None,
        max_streams_per_owner: int | None = None,
        resync: bool = False,
    ) -> Follower:
        """Register a follower and ensure an adaptive shared-log poller runs while active."""
        if last_event_id is None and not self._write_behind:
            with self._lock:
                need_snapshot = session_id not in self._polled_head and not self._followers.get(session_id)
            if need_snapshot:
                snap = self._snapshot_head(session_id)
                with self._lock:
                    if session_id not in self._polled_head and not self._followers.get(session_id):
                        self._polled_head[session_id] = snap
        follower = super()._attach_follower(
            session_id,
            last_event_id,
            owner_id=owner_id,
            max_streams_per_owner=max_streams_per_owner,
            resync=resync,
        )
        loop = running_loop()
        spawn_poller: _PollerState | None = None
        with self._lock:
            self._follower_sessions[id(follower)] = session_id
            if loop is not None and not self._closed:
                spawn_poller = self._ensure_poller_locked(session_id, loop)
        if spawn_poller is not None:
            self._spawn_poller_task(session_id, spawn_poller)
        return follower

    def _bind_follower(self, follower: Follower) -> asyncio.Event:
        """Bind a follower to the running loop and start the session poller if not yet started."""
        event = super()._bind_follower(follower)
        loop = asyncio.get_running_loop()
        spawn_poller: _PollerState | None = None
        bound_session_id: str | None = None
        with self._lock:
            session_id = self._follower_sessions.get(id(follower))
            if session_id is not None and session_id in self._followers and not self._closed:
                bound_session_id = session_id
                spawn_poller = self._ensure_poller_locked(session_id, loop)
        if spawn_poller is not None and bound_session_id is not None:
            self._spawn_poller_task(bound_session_id, spawn_poller)
        return event

    def _detach_follower(self, session_id: str, follower: Follower, *, wake: bool = True) -> None:
        """Detach a follower and stop the session poller when no followers remain."""
        super()._detach_follower(session_id, follower, wake=wake)
        poller: _PollerState | None = None
        with self._lock:
            fid = id(follower)
            self._follower_sessions.pop(fid, None)
            self._prefix_max.pop(fid, None)
            if not self._followers.get(session_id):
                poller = self._pollers.pop(session_id, None)
                self._polled_head.pop(session_id, None)
                self._remote_slots.pop(session_id, None)
                self._buffer_slots.pop(session_id, None)
                self._poller_failing.discard(session_id)
        if poller is not None:
            _stop_poller(poller)

    def _poll_follower(self, follower: Follower, *, resync: bool) -> list[SseFrame] | None:
        """Advance a follower cursor while filtering frames already delivered by its shared prefix."""
        with self._lock:
            if follower.closed and not resync:
                return None
            buffer = follower.buffer
            start_seq = follower.cursor
            frames = None if follower.gap else buffer.read_after(start_seq)
            if frames is None:
                follower.gap = not resync
                if resync:
                    follower.cursor = buffer.first_seq - 1
                return [RESYNC_FRAME]
            if frames:
                follower.cursor += len(frames)
                prefix_max = self._prefix_max.get(id(follower))
                if prefix_max is not None:
                    session_id = self._follower_sessions.get(id(follower))
                    slot_map = self._buffer_slots.get(session_id) if session_id is not None else None
                    if slot_map:
                        max_epoch, max_seq = prefix_max
                        filtered: list[SseFrame] = []
                        for offset, frame in enumerate(frames, start=1):
                            shared_pos = slot_map.get(start_seq + offset)
                            if shared_pos is not None and shared_pos[0] == max_epoch and shared_pos[1] <= max_seq:
                                continue
                            filtered.append(frame)
                        return filtered
                return frames
            return None if follower.ended or follower.closed else frames

    def _position_follower(
        self,
        session_id: str,
        buffer: SseReplayBuffer,
        last_event_id: str | None,
        *,
        resync: bool,
    ) -> Follower:
        """Start a resuming follower at the local log head with a shared-log prefix loader."""
        if last_event_id is None:
            return super()._position_follower(session_id, buffer, last_event_id, resync=resync)
        follower = Follower(buffer, buffer.last_seq, gap=False)
        follower.prefix_loader = partial(
            self._load_prefix,
            session_id,
            last_event_id,
            self._origin_seq,
            buffer.last_seq,
            resync,
            follower,
        )
        follower.prefix_blocking = self._write_behind
        return follower

    def _load_prefix(
        self,
        session_id: str,
        last_event_id: str,
        mark: int,
        mark_local_seq: int,
        resync: bool,
        follower: Follower,
    ) -> list[SseFrame] | None:
        """Return the frames after a cursor that precede a follower's local cursor.

        Records this broker published after ``mark`` and remote records already
        ingested into the local buffer after ``mark_local_seq`` are left out
        because they arrive through the local log.

        An empty cursor on a session with no shared head yet is not a gap: the
        prefix is this broker's unstored frames.

        Returns:
            The prefix, or ``None`` for a gap. With ``resync`` a gap returns the
            resync frame followed by every readable frame.
        """
        with self._lock:
            pending = [(seq, frame) for seq, frame in self._pending.get(session_id, {}).items() if seq <= mark]
        origin = self._origin
        found, head_top, indexed = self._read_shared_with_top(session_id, last_event_id)
        if found and indexed is not None and head_top is not None:
            epoch, top = head_top
            with self._lock:
                remote_slots = self._remote_slots.get(session_id)
                kept = [
                    record
                    for seq, record in indexed
                    if (record.origin != origin or record.origin_seq <= mark)
                    and (remote_slots is None or remote_slots.get((epoch, seq), 0) <= mark_local_seq)
                ]
                self._sync_prefix_cursor_locked(session_id, follower, epoch, top)
            return self._merge(kept, pending, last_event_id)
        frames = _pending_after(pending, last_event_id) if last_event_id or not found else None
        if frames is not None or not resync:
            if not found and head_top is None:
                with self._lock:
                    if session_id not in self._polled_head:
                        self._polled_head[session_id] = None
            return frames
        head_top, indexed_window = self._read_window_with_top(session_id)
        if head_top is not None:
            epoch, top = head_top
            with self._lock:
                remote_slots = self._remote_slots.get(session_id)
                kept = [
                    record
                    for seq, record in indexed_window
                    if (record.origin != origin or record.origin_seq <= mark)
                    and (remote_slots is None or remote_slots.get((epoch, seq), 0) <= mark_local_seq)
                ]
                self._sync_prefix_cursor_locked(session_id, follower, epoch, top)
        else:
            kept = []
        return [RESYNC_FRAME, *self._merge(kept, pending, "")]

    def _sync_prefix_cursor_locked(self, session_id: str, follower: Follower, epoch: str, top: int) -> None:
        has_active_live = any(
            item is not follower and item.prefix_loader is None for item in self._followers.get(session_id, ())
        )
        if not has_active_live:
            prev = self._polled_head.get(session_id)
            if prev is None or prev[0] != epoch or top > prev[1]:
                self._polled_head[session_id] = (epoch, top)
        else:
            self._prefix_max[id(follower)] = (epoch, top)

    def _record_remote_slot_locked(self, session_id: str, epoch: str, shared_seq: int, local_seq: int) -> None:
        limit = self.replay_capacity * 2
        remote_map = self._remote_slots.setdefault(session_id, {})
        remote_map[(epoch, shared_seq)] = local_seq
        if len(remote_map) > limit:
            remote_map.pop(next(iter(remote_map)))
        buffer_map = self._buffer_slots.setdefault(session_id, {})
        buffer_map[local_seq] = (epoch, shared_seq)
        if len(buffer_map) > limit:
            buffer_map.pop(next(iter(buffer_map)))

    def _ensure_poller_locked(self, session_id: str, loop: asyncio.AbstractEventLoop) -> "_PollerState | None":
        if self._closed or loop.is_closed():
            return None
        existing = self._pollers.get(session_id)
        if (
            existing is not None
            and not existing.stop_event.is_set()
            and not existing.loop.is_closed()
            and (existing.task is None or not existing.task.done())
        ):
            return None
        stop_event = asyncio.Event()
        poller = _PollerState(loop, stop_event)
        self._pollers[session_id] = poller
        if loop is running_loop():
            return poller
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._start_poller_on_loop, session_id, poller)
        return None

    def _spawn_poller_task(self, session_id: str, poller: "_PollerState") -> None:
        if poller.stop_event.is_set() or poller.loop.is_closed():
            return
        task = poller.loop.create_task(self._poll_loop(session_id, poller))
        with self._lock:
            if self._closed or self._pollers.get(session_id) is not poller:
                task.cancel()
                return
            poller.task = task

    def _start_poller_on_loop(self, session_id: str, poller: "_PollerState") -> None:
        if poller.stop_event.is_set():
            return
        with self._lock:
            if self._closed or self._pollers.get(session_id) is not poller:
                return
        self._spawn_poller_task(session_id, poller)

    def _snapshot_head(self, session_id: str) -> tuple[str, int] | None:
        if self._closed:
            return None
        head = self._read_head(session_id)
        if head is None:
            return None
        epoch, head_seq = head
        top, _ = self._find_top(session_id, epoch, head_seq)
        return epoch, top

    def _poll_read_step(
        self, session_id: str, polled: tuple[str, int] | None, has_baseline: bool
    ) -> "tuple[str, tuple[str, int] | None, list[tuple[str, int, _StoredFrame | None]]]":
        if not has_baseline:
            return ("baseline", self._snapshot_head(session_id), [])
        head = self._read_head(session_id)
        if head is None:
            return ("idle", polled, [])
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        if top <= 0:
            return ("idle", polled, [])
        floor = max(0, top - self.replay_capacity)
        gap = False
        if polled is None:
            if floor > 0:
                gap = True
            start = floor + 1
        elif polled[0] != epoch:
            gap = True
            start = floor + 1
        else:
            prev_seq = polled[1]
            if top <= prev_seq:
                return ("idle", polled, [])
            if prev_seq < floor:
                gap = True
                start = floor + 1
            else:
                start = prev_seq + 1
        items: list[tuple[str, int, _StoredFrame | None]] = []
        if gap:
            items.append(("gap", start - 1, None))
        if start <= top:
            seqs = range(start, top + 1)
            self._fetch(session_id, epoch, seqs, seen)
            for seq in seqs:
                record = _decode_slot(seen.get(seq))
                if record is None:
                    items.append(("gap", seq, None))
                else:
                    items.append(("frame", seq, record))
        return ("data", (epoch, top), items)

    def _apply_poll_outcome(
        self,
        session_id: str,
        poller: "_PollerState",
        outcome: "tuple[str, tuple[str, int] | None, list[tuple[str, int, _StoredFrame | None]]]",
    ) -> bool:
        kind, new_head, items = outcome
        to_fan_out: list[tuple[SseFrame, list[Follower] | None, list[Any] | None]] = []
        gap_followers: list[Follower] = []
        progressed = False
        with self._lock:
            if self._closed or self._pollers.get(session_id) is not poller:
                return False
            if kind == "baseline":
                if session_id not in self._polled_head:
                    self._polled_head[session_id] = new_head
                return False
            if kind != "data" or new_head is None:
                return False
            epoch, top = new_head
            current = self._polled_head.get(session_id)
            skip_up_to = current[1] if (current is not None and current[0] == epoch) else -1
            if current is None or current[0] != epoch or top > current[1]:
                self._polled_head[session_id] = (epoch, top)
            prev_known = self._known_head.get(session_id)
            if prev_known is None or prev_known[0] != epoch or top > prev_known[1]:
                self._known_head[session_id] = (epoch, top)
            has_gap = False
            for item_kind, seq, record in items:
                if seq <= skip_up_to:
                    continue
                progressed = True
                if item_kind == "gap":
                    has_gap = True
                    for follower in self._followers.get(session_id, ()):
                        follower.gap = True
                    continue
                if record is None or record.origin == self._origin:
                    continue
                frame = record.to_frame()
                followers, subscribers = self._append_locked(session_id, frame)
                buffer = self._buffers[session_id]
                self._record_remote_slot_locked(session_id, epoch, seq, buffer.last_seq)
                if followers or subscribers:
                    to_fan_out.append(
                        (
                            frame,
                            list(followers) if followers else None,
                            list(subscribers) if subscribers else None,
                        )
                    )
            if has_gap and not to_fan_out:
                gap_followers = list(self._followers.get(session_id, ()))
        for frame, followers, subscribers in to_fan_out:
            self._fan_out(session_id, frame, followers, subscribers)
        if gap_followers:
            current_loop = running_loop()
            for follower in gap_followers:
                event = follower.event
                if event is not None:
                    call_on_loop(follower.loop, current_loop, event.set)
        return progressed

    async def _poll_loop(self, session_id: str, poller: "_PollerState") -> None:
        interval = self.poll_interval_min_s
        try:
            while not poller.stop_event.is_set():
                with self._lock:
                    if self._closed or self._pollers.get(session_id) is not poller:
                        return
                    followers = self._followers.get(session_id)
                    if not followers:
                        return
                    has_baseline = session_id in self._polled_head
                    polled = self._polled_head.get(session_id)
                    pending_only = not has_baseline and all(f.prefix_loader is not None for f in followers)
                if pending_only:
                    if await _wait_stop(poller.stop_event, interval):
                        return
                    interval = min(interval * 2.0, self.poll_interval_max_s)
                    continue
                try:
                    if self._write_behind:
                        outcome = await asyncio.to_thread(self._poll_read_step, session_id, polled, has_baseline)
                    else:
                        outcome = self._poll_read_step(session_id, polled, has_baseline)
                    with self._lock:
                        self._poller_failing.discard(session_id)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    with self._lock:
                        active = self._pollers.get(session_id) is poller
                        should_log = active and session_id not in self._poller_failing
                        if should_log:
                            self._poller_failing.add(session_id)
                    if not active:
                        return
                    if should_log:
                        logger.warning(
                            "SSE shared-log poller failed for session %r; retrying with backoff",
                            session_id,
                            exc_info=True,
                        )
                    if await _wait_stop(poller.stop_event, interval):
                        return
                    interval = min(interval * 2.0, self.poll_interval_max_s)
                    continue

                progressed = self._apply_poll_outcome(session_id, poller, outcome)
                interval = self.poll_interval_min_s if progressed else min(interval * 2.0, self.poll_interval_max_s)
                if await _wait_stop(poller.stop_event, interval):
                    return
        except asyncio.CancelledError:
            return
        finally:
            with self._lock:
                if self._pollers.get(session_id) is poller:
                    del self._pollers[session_id]

    def _merge(
        self, records: "Sequence[_StoredFrame]", pending: Sequence[tuple[int, SseFrame]], last_event_id: str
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

    def _enqueue_locked(self, op: "_WriteOp") -> threading.Thread | None:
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

    def _run_writer(self, work: "queue.SimpleQueue[_WriteOp | None]") -> None:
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
                frame_flags(frame),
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

    def _read_shared(self, session_id: str, last_event_id: str) -> "tuple[bool, list[_StoredFrame] | None]":
        """Read the shared records after a cursor.

        Returns:
            Whether the session has a head, and the records after the cursor or
            ``None`` when the cursor is unknown, evicted, or behind a tombstone.
        """
        found, _, indexed = self._read_shared_with_top(session_id, last_event_id)
        if not found or indexed is None:
            return found, None
        return True, [record for _, record in indexed]

    def _read_shared_with_top(
        self, session_id: str, last_event_id: str
    ) -> "tuple[bool, tuple[str, int] | None, list[tuple[int, _StoredFrame]] | None]":
        head = self._read_head(session_id)
        if head is None:
            return False, None, None
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        floor = max(0, top - self.replay_capacity)
        if not last_event_id:
            if floor > 0:
                return True, (epoch, top), None
            start = 1
        else:
            found = self._locate(session_id, epoch, last_event_id, top, floor, seen)
            if found is None:
                return True, (epoch, top), None
            start = found + 1
        self._fetch(session_id, epoch, range(start, top + 1), seen)
        indexed: list[tuple[int, _StoredFrame]] = []
        for seq in range(start, top + 1):
            record = _decode_slot(seen.get(seq))
            if record is None:
                return True, (epoch, top), None
            indexed.append((seq, record))
        self._remember(session_id, epoch, start - 1, [record for _, record in indexed])
        return True, (epoch, top), indexed

    def _remember(self, session_id: str, epoch: str, start_seq: int, records: "Sequence[_StoredFrame]") -> None:
        """Store the cursor hint for the newest returned record that has an id."""
        for offset in range(len(records) - 1, -1, -1):
            if records[offset].id:
                with self._lock:
                    if len(self._hints) >= _MAX_HINTS and session_id not in self._hints:
                        self._hints.clear()
                    self._hints[session_id] = (records[offset].id, epoch, start_seq + offset + 1)
                return

    def _read_window(self, session_id: str) -> "list[_StoredFrame] | None":
        """Return every readable record in the retained window, or ``None`` when the session has no head."""
        head_top, indexed = self._read_window_with_top(session_id)
        if head_top is None:
            return None
        return [record for _, record in indexed]

    def _read_window_with_top(self, session_id: str) -> "tuple[tuple[str, int] | None, list[tuple[int, _StoredFrame]]]":
        head = self._read_head(session_id)
        if head is None:
            return None, []
        epoch, head_seq = head
        top, seen = self._find_top(session_id, epoch, head_seq)
        seqs = range(max(0, top - self.replay_capacity) + 1, top + 1)
        self._fetch(session_id, epoch, seqs, seen)
        return (
            (epoch, top),
            [(seq, record) for seq in seqs if (record := _decode_slot(seen.get(seq))) is not None],
        )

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


_TOMBSTONE: Final = b"\x00"
_SLOT_PROBES: Final = 64
_SCAN_LIMIT: Final = 64
_FETCH_BATCH: Final = 128
_HEAD_ATTEMPTS: Final = 8
_MAX_HINTS: Final = 4096
_INLINE_SCHEMES: Final = frozenset({"memory", "shm"})
_WRITER_THREAD_NAME: Final = "vtb-sse-replay-writer"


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
            return MarkedFrame(id=self.id, event=self.event, data=self.data, retry_ms=self.retry_ms, flags=self.flags)
        return SseFrame(id=self.id, event=self.event, data=self.data, retry_ms=self.retry_ms)


class _WriteOp(msgspec.Struct, frozen=True, gc=False, array_like=True):
    """Shared-log operation queued for the writer thread. ``frame`` is ``None`` for a session close."""

    session_id: str
    frame: SseFrame | None
    origin_seq: int


class _PollerState:
    """Lifecycle state of one per-session shared-log polling task."""

    __slots__ = ("loop", "stop_event", "task")

    def __init__(self, loop: asyncio.AbstractEventLoop, stop_event: asyncio.Event) -> None:
        self.loop = loop
        self.stop_event = stop_event
        self.task: asyncio.Task[None] | None = None


def _stop_poller(poller: _PollerState) -> None:
    """Signal a session poller to exit and cancel its task on its owning loop."""

    def _cancel() -> None:
        poller.stop_event.set()
        if poller.task is not None and not poller.task.done():
            poller.task.cancel()

    if poller.loop is running_loop():
        _cancel()
    elif not poller.loop.is_closed():
        with contextlib.suppress(RuntimeError):
            poller.loop.call_soon_threadsafe(_cancel)


async def _wait_stop(stop_event: asyncio.Event, timeout: float) -> bool:
    """Wait up to ``timeout`` seconds for ``stop_event``, returning whether it fired."""
    if stop_event.is_set():
        return True
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=timeout)
    except TimeoutError:
        return False
    return True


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
