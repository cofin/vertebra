"""Cache-backed SSE stream broker sharing session replay logs across workers.

This module provides ``CacheSseStreamBroker``, an ``SseStreamBroker`` subclass
that mirrors each session's replay log into a ``SyncCacheStore`` so other
workers can resume streams after ``Last-Event-ID``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import queue
import secrets
import threading
from collections.abc import Iterable, Sequence
from functools import partial
from typing import Final

import msgspec

from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.agent.core.sse import (
    RESYNC_FRAME,
    Follower,
    MarkedFrame,
    SseFrame,
    SseReplay,
    SseReplayBuffer,
    SseStreamBroker,
    frame_flags,
    mark_frame,
)
from vertebra.cache import SyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.utils.serializers import decode_msgpack, encode_msgpack_bytes

__all__ = ("CacheSseStreamBroker",)

logger = logging.getLogger(__name__)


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
    ) -> Follower:
        """Start a resuming follower at the local log head with a shared-log prefix loader."""
        if last_event_id is None:
            return super()._position_follower(session_id, buffer, last_event_id, resync=resync)
        follower = Follower(buffer, buffer.last_seq, gap=False)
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
        return [RESYNC_FRAME, *self._merge(kept, pending, "")]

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
