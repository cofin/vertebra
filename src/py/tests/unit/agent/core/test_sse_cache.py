"""Unit tests for cache-backed SSE stream broker persistence, replay, and writer lifecycle."""

import asyncio
import logging
import math
import threading
import time
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import anyio
import pytest

from tests.unit.agent.core._sse_doubles import _drain, _run_threads, _take
from vertebra.agent.core.sse import (
    SseAttachStream,
    SseEventIdSequence,
    SseFrame,
    SseReplayGapError,
)
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.agent.mcp import MCPConfig, MCPCore
from vertebra.agent.mcp.routes import AsgiMCPApp
from vertebra.cache import SyncCacheStore
from vertebra.storage import SyncObjectStore
from vertebra.typing import PreconditionError
from vertebra.utils.serializers import encode_json_bytes


def test_cache_sse_broker_round_trips_byte_payloads() -> None:
    """Frames with byte payloads published by one cache broker replay from another on the same store."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    frames = [
        SseFrame(id="e1", data=b'{"n":1}'),
        SseFrame(id="e2", event="update", data="sn\u00f6 \u2028".encode(), retry_ms=250),
        SseFrame(id="e3", data=b"\x00\xff raw"),
        SseFrame(id="e4", data="text"),
    ]
    for frame in frames:
        writer.publish("sess-bytes", frame)

    replayed = reader.replay_after_checked("sess-bytes", "")
    assert replayed is not None
    assert [(f.id, f.event, f.retry_ms) for f in replayed] == [(f.id, f.event, f.retry_ms) for f in frames]
    assert [f.data for f in replayed] == [b'{"n":1}', "sn\u00f6 \u2028".encode(), b"\x00\xff raw", b"text"]

    tail = reader.replay_after_checked("sess-bytes", "e2")
    assert tail is not None
    assert [(f.id, f.data) for f in tail] == [("e3", b"\x00\xff raw"), ("e4", b"text")]
    assert reader.replay_after_checked("sess-bytes", "missing") is None


def test_sse_shared_replay_resolves_ids_from_two_workers() -> None:
    """Ids from two workers' sequences stay distinct in one shared log, so a cursor resolves to one frame."""
    store = SyncCacheStore("memory://")
    workers = [(CacheSseStreamBroker(store), SseEventIdSequence("evt")) for _ in range(2)]
    published: list[str] = []
    for _ in range(3):
        for broker, sequence in workers:
            frame = SseFrame(id=sequence.next(), data=b"x")
            broker.publish("s", frame)
            published.append(frame.id)

    tail = workers[0][0].replay_after_checked("s", published[1])
    assert tail is not None
    assert [f.id for f in tail] == published[2:]


class _CountingStore(SyncCacheStore):
    """Memory store that counts calls and tracks the largest value written."""

    def __init__(self, capacity: int = 65536) -> None:
        super().__init__("memory://", capacity=capacity)
        self.calls = 0
        self.largest_write = 0

    def get(self, key: str) -> bytes | None:
        self.calls += 1
        return super().get(key)

    def has(self, key: str) -> bool:
        self.calls += 1
        return super().has(key)

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self.calls += 1
        self.largest_write = max(self.largest_write, len(value))
        super().set(key, value, ttl=ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self.calls += 1
        self.largest_write = max(self.largest_write, len(value))
        return super().add(key, value, ttl=ttl)

    def delete(self, key: str) -> bool:
        self.calls += 1
        return super().delete(key)

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        self.calls += 1
        return {key: value for key in keys if (value := SyncCacheStore.get(self, key)) is not None}


class _SmallValueStore(SyncCacheStore):
    """Memory store that refuses values over 64 bytes, as an SHM tier refuses oversized records."""

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        if len(value) > 64:
            return False
        return super().add(key, value, ttl=ttl)


def _shared_ids(broker: CacheSseStreamBroker, session_id: str, cursor: str) -> list[str] | None:
    """Return the ids a broker reads from the shared log after ``cursor``, or ``None`` for a gap."""
    frames = broker.replay_after_checked(session_id, cursor)
    return None if frames is None else [f.id for f in frames]


def test_cache_sse_publish_uses_constant_store_calls() -> None:
    """Each publish costs at most five small store calls however long the retained log is."""
    store = _CountingStore()
    broker = CacheSseStreamBroker(store, replay_capacity=1024)
    frame = SseFrame(id="e", data=b'{"jsonrpc":"2.0","method":"notifications/progress"}')
    broker.publish("s", frame)

    per_publish: list[int] = []
    for _ in range(2000):
        before = store.calls
        broker.publish("s", frame)
        per_publish.append(store.calls - before)

    assert max(per_publish) <= 5
    assert store.largest_write <= 2 * len(frame.encode())


def test_cache_sse_two_workers_keep_every_frame() -> None:
    """Two workers appending alternately and from many threads keep every frame in per-producer order."""
    store = SyncCacheStore("memory://", capacity=65536)
    brokers = {name: CacheSseStreamBroker(store, replay_capacity=4096) for name in ("a", "b")}
    for n in range(50):
        for name, broker in brokers.items():
            broker.publish("s", SseFrame(id=f"{name}-{n}", data=b"x"))

    def publish_batch(index: int) -> None:
        name = "ab"[index % 2]
        producer = f"{name}{index // 2}-"
        for n in range(200):
            brokers[name].publish("s", SseFrame(id=f"{producer}{n}", data=b"x"))

    _run_threads(publish_batch, 8)

    ids = _shared_ids(CacheSseStreamBroker(store, replay_capacity=4096), "s", "")
    assert ids is not None
    assert len(ids) == len(set(ids)) == 1700
    for producer, count in [("a-", 50), ("b-", 50), *((f"{name}{t}-", 200) for name in "ab" for t in range(4))]:
        assert [i for i in ids if i.startswith(producer)] == [f"{producer}{n}" for n in range(count)]


@pytest.mark.anyio
async def test_cache_sse_resume_across_workers_is_complete() -> None:
    """A follower and a byte stream on a second worker resume every frame after the cursor."""
    store = SyncCacheStore("memory://", capacity=65536)
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(499):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))

    async with reader.follow("s", "0") as subscription:
        frames = await _take(subscription, 498)
    assert [f.id for f in frames] == [str(n) for n in range(1, 499)]

    stream = reader.open_stream("s", last_event_id="0", heartbeat_seconds=1.0)
    chunks = await _take(stream, 498)
    await stream.aclose()
    assert chunks == [b"id: %d\ndata: x\n\n" % n for n in range(1, 499)]


@pytest.mark.anyio
@pytest.mark.parametrize("cursor", ["never-published", "1", ""], ids=["unknown", "evicted", "start-after-eviction"])
async def test_cache_sse_gap_when_cursor_evicted_or_unknown(cursor: str) -> None:
    """A shared-log cursor that is unknown or evicted reads as a gap through every replay surface."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store, replay_capacity=4)
    reader = CacheSseStreamBroker(store, replay_capacity=4)
    for n in range(1, 11):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))

    assert reader.replay_after_checked("s", cursor) is None
    replay = reader.replay_after("s", cursor)
    assert replay.gap is True
    assert [f.id for f in replay] == ["7", "8", "9", "10"]
    subscription = reader.follow("s", cursor)
    with pytest.raises(SseReplayGapError):
        await _take(subscription, 1)

    stream = reader.open_stream("s", last_event_id=cursor, heartbeat_seconds=1.0)
    chunks = await _take(stream, 5)
    await stream.aclose()
    assert chunks[0].startswith(b"event: resync\n")
    assert chunks[1:] == [b"id: %d\ndata: x\n\n" % n for n in range(7, 11)]


@pytest.mark.anyio
async def test_cache_sse_retained_attach_before_first_publish_has_no_gap() -> None:
    """A retained attach opened before the session's first shared write streams frames, not a resync."""
    broker = CacheSseStreamBroker(SyncCacheStore("memory://"))
    broker.open_topic("req-1")
    stream = broker.attach("req-1", replay="retained", heartbeat_seconds=1.0)
    assert isinstance(stream, SseAttachStream)

    async def publish_later() -> None:
        await anyio.sleep(0.05)
        broker.publish("req-1", SseFrame(id="e1", data=b"progress"))
        broker.publish("req-1", SseFrame(id="e2", data=b"final"), terminal=True)

    chunks: list[bytes] = []
    async with anyio.create_task_group() as tg:
        tg.start_soon(publish_later)
        chunks.extend([chunk async for chunk in stream])
    assert chunks == [b"id: e1\ndata: progress\n\n", b"id: e2\ndata: final\n\n"]

    async with broker.follow("fresh", "") as subscription:
        broker.publish("fresh", SseFrame(id="f1", data=b"x"))
        frames = await _take(subscription, 1)
    assert [f.id for f in frames] == ["f1"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("cursor", "drop_index", "expected", "max_calls"),
    [
        ("never-published", False, None, 4),
        ("10", True, None, 4),
        ("10", False, 1013, 11),
        ("1020", True, 3, 4),
    ],
    ids=["unknown", "index-miss-beyond-scan", "indexed-deep", "index-miss-near-top"],
)
async def test_cache_sse_cursor_resolution_costs_bounded_store_calls(
    cursor: str, drop_index: bool, expected: int | None, max_calls: int
) -> None:
    """A cursor resolves through the id index or a capped scan, and an unresolved cursor is a gap after a few calls."""
    store = _CountingStore()
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(1024):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    if drop_index:
        head = store.get("vtb:sse:h:s")
        assert head is not None
        assert store.delete(f"vtb:sse:i:s:{head.decode('ascii').partition(':')[0]}:{cursor}") is True

    before = store.calls
    frames = reader.replay_after_checked("s", cursor)
    assert store.calls - before <= max_calls
    if expected is None:
        assert frames is None
        with pytest.raises(SseReplayGapError):
            await _take(reader.follow("s", cursor), 1)
    else:
        assert frames is not None
        assert [f.id for f in frames] == [str(n) for n in range(1024 - expected, 1024)]


@pytest.mark.anyio
async def test_cache_sse_async_replay_reads_network_store_off_loop() -> None:
    """The async replay reads run every store call of a network-scheme store on a worker thread."""
    store = _RemoteStore(delay=0.0005)
    writer = CacheSseStreamBroker(store)
    for n in range(30):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    assert writer.flush() is True
    store.threads.clear()
    reader = CacheSseStreamBroker(store)

    checked = await reader.areplay_after_checked("s", "0")
    unknown = await reader.areplay_after("s", "never-published")

    assert checked is not None
    assert [f.id for f in checked] == [str(n) for n in range(1, 30)]
    assert unknown.gap is True
    assert [f.id for f in unknown] == [str(n) for n in range(30)]
    assert store.threads
    assert threading.get_ident() not in store.threads
    writer.close()
    reader.close()


def test_cache_sse_tombstone_signals_gap() -> None:
    """A frame the store refuses leaves a tombstone, and a read across it reports a gap."""
    store = _SmallValueStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    writer.publish("s", SseFrame(id="small-1", data=b"x"))
    writer.publish("s", SseFrame(id="large", data=b"x" * 200))
    writer.publish("s", SseFrame(id="small-3", data=b"x"))

    assert _shared_ids(reader, "s", "small-1") is None
    assert _shared_ids(reader, "s", "small-3") == []


def test_cache_sse_new_epoch_after_head_loss() -> None:
    """Losing the head key starts a new epoch, and cursors from the old one read as a gap."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    for n in range(3):
        writer.publish("s", SseFrame(id=f"old-{n}", data=b"x"))
    assert store.delete("vtb:sse:h:s") is True
    for n in range(2):
        writer.publish("s", SseFrame(id=f"new-{n}", data=b"x"))

    assert _shared_ids(reader, "s", "old-0") is None
    assert _shared_ids(reader, "s", "") == ["new-0", "new-1"]


@pytest.mark.anyio
async def test_cache_sse_follow_merges_shared_prefix_and_local_frames() -> None:
    """A resuming follower yields other workers' frames from the shared log and its own from the local log, once each."""
    store = SyncCacheStore("memory://")
    remote = CacheSseStreamBroker(store)
    local = CacheSseStreamBroker(store)
    remote.publish("s", SseFrame(id="cursor", data=b"x"))

    subscription = local.follow("s", "cursor")
    remote.publish("s", SseFrame(id="remote-1", data=b"x"))
    remote.publish("s", SseFrame(id="remote-2", data=b"x"))
    local.publish("s", SseFrame(id="local-1", data=b"x"))
    local.publish("s", SseFrame(id="local-2", data=b"x"))

    frames = await _take(subscription, 4)
    assert [f.id for f in frames] == ["remote-1", "remote-2", "local-1", "local-2"]
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await anext(subscription)
    await subscription.aclose()


def test_cache_sse_close_session_removes_shared_slots() -> None:
    """Closing a session deletes its head and every retained slot from the shared store."""
    store = SyncCacheStore("memory://")
    broker = CacheSseStreamBroker(store)
    for n in range(5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    head = store.get("vtb:sse:h:s")
    assert head is not None
    epoch = head.decode("ascii").partition(":")[0]
    slots = [f"vtb:sse:f:s:{epoch}:{seq}" for seq in range(1, 6)]
    assert all(store.get(key) is not None for key in slots)

    broker.close_session("s")

    assert store.get("vtb:sse:h:s") is None
    assert all(store.get(key) is None for key in slots)


def test_cache_sse_broadcast_targets_local_sessions() -> None:
    """``broadcast`` without targets reaches only sessions this worker knows and writes nothing for others."""
    store = SyncCacheStore("memory://")
    first = CacheSseStreamBroker(store)
    second = CacheSseStreamBroker(store)
    first.publish("s1", SseFrame(id="1", data=b"x"))

    assert second.broadcast(SseFrame(id="2", data=b"x")) == 0
    assert _shared_ids(first, "s1", "") == ["1"]


class _RemoteStore(SyncCacheStore):
    """Memory store that reports the ``redis`` scheme, delays calls, can fail or hold writes, and records threads."""

    def __init__(self, delay: float = 0.0) -> None:
        super().__init__("memory://", capacity=65536)
        self.delay = delay
        self.threads: list[int] = []
        self.write_gate = threading.Event()
        self.write_gate.set()
        self.failures = 0
        self.failures_lock = threading.Lock()

    @property
    def scheme(self) -> str:
        return "redis"

    def _enter(self, *, write: bool) -> None:
        self.threads.append(threading.get_ident())
        if write:
            self.write_gate.wait(10)
        with self.failures_lock:
            if self.failures:
                self.failures -= 1
                raise ConnectionError("store unavailable")
        if self.delay:
            time.sleep(self.delay)

    def get(self, key: str) -> bytes | None:
        self._enter(write=False)
        return super().get(key)

    def has(self, key: str) -> bool:
        self._enter(write=False)
        return super().has(key)

    def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        self._enter(write=True)
        super().set(key, value, ttl=ttl)

    def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        self._enter(write=True)
        return super().add(key, value, ttl=ttl)

    def delete(self, key: str) -> bool:
        self._enter(write=True)
        return super().delete(key)


def _writer_threads_alive() -> int:
    return sum(1 for thread in threading.enumerate() if thread.name == "vtb-sse-replay-writer" and thread.is_alive())


@pytest.mark.anyio
async def test_cache_sse_publish_does_not_call_slow_store_on_caller_thread() -> None:
    """Publishing to a network-scheme store never calls the store on the event loop thread."""
    store = _RemoteStore(delay=0.02)
    broker = CacheSseStreamBroker(store)
    start = time.perf_counter()
    for n in range(20):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))
    elapsed = time.perf_counter() - start
    broker.close()

    assert store.threads
    assert threading.get_ident() not in store.threads
    assert elapsed < 0.25


def test_cache_sse_flush_persists_queued_frames_in_order() -> None:
    """``flush`` returns once every queued frame is stored, in publish order."""
    store = _RemoteStore(delay=0.0005)
    broker = CacheSseStreamBroker(store)
    for n in range(50):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(50)]
    broker.close()


def test_cache_sse_replay_reads_own_pending_frames() -> None:
    """A broker reads its own frames back before the writer thread has stored them."""
    store = _RemoteStore()
    store.write_gate.clear()
    broker = CacheSseStreamBroker(store)
    for n in range(3):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert _shared_ids(broker, "s", "0") == ["1", "2"]
    assert store.get("vtb:sse:h:s") is None
    store.write_gate.set()
    broker.close()


@pytest.mark.anyio
async def test_cache_sse_follow_resume_runs_shared_read_off_loop() -> None:
    """A resuming follower over a network-scheme store reads the shared log on a worker thread."""
    store = _RemoteStore(delay=0.0005)
    writer = CacheSseStreamBroker(store)
    for n in range(30):
        writer.publish("s", SseFrame(id=str(n), data=b"x"))
    assert writer.flush() is True
    store.threads.clear()

    reader = CacheSseStreamBroker(store)
    async with reader.follow("s", "0") as subscription:
        frames = await _take(subscription, 29)

    assert [f.id for f in frames] == [str(n) for n in range(1, 30)]
    assert store.threads
    assert threading.get_ident() not in store.threads
    writer.close()
    reader.close()


@pytest.mark.anyio
async def test_cache_sse_pending_limit_marks_gap() -> None:
    """Frames over the writer queue bound still fan out locally and leave a gap in the shared log."""
    store = _RemoteStore()
    store.write_gate.clear()
    broker = CacheSseStreamBroker(store, max_pending_writes=4)
    subscription = broker.follow("s")
    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    frames = await _take(subscription, 10)
    assert [f.id for f in frames] == [str(n) for n in range(10)]
    store.write_gate.set()
    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "0") is None
    await subscription.aclose()
    broker.close()


def test_cache_sse_writer_recovers_after_store_error(caplog: pytest.LogCaptureFixture) -> None:
    """After store errors the writer marks the lost frames with a tombstone and keeps storing later ones."""
    store = _RemoteStore()
    broker = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    broker.publish("s", SseFrame(id="kept-0", data=b"x"))
    assert broker.flush() is True

    store.failures = 3
    with caplog.at_level(logging.ERROR, logger="vertebra.agent.core.sse_cache"):
        for n in range(3):
            broker.publish("s", SseFrame(id=f"lost-{n}", data=b"x"))
        assert broker.flush() is True
    for n in range(1, 3):
        broker.publish("s", SseFrame(id=f"kept-{n}", data=b"x"))
    assert broker.flush() is True

    assert len([record for record in caplog.records if record.levelno >= logging.ERROR]) == 1
    assert _shared_ids(reader, "s", "kept-0") is None
    assert _shared_ids(reader, "s", "kept-1") == ["kept-2"]
    broker.close()


def test_cache_sse_close_drains_and_stops_writer() -> None:
    """``close`` stores every queued frame and stops the writer thread."""
    store = _RemoteStore(delay=0.0005)
    broker = CacheSseStreamBroker(store)
    for n in range(10):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    broker.close()

    assert _writer_threads_alive() == 0
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(10)]


def test_cache_sse_memory_store_writes_inline() -> None:
    """A ``memory`` store is written on the publishing thread, so no writer thread starts."""
    store = SyncCacheStore("memory://")
    broker = CacheSseStreamBroker(store)
    for n in range(5):
        broker.publish("s", SseFrame(id=str(n), data=b"x"))

    assert _writer_threads_alive() == 0
    assert broker.flush() is True
    assert _shared_ids(CacheSseStreamBroker(store), "s", "") == [str(n) for n in range(5)]
    broker.close()


def test_cache_sse_broker_module_split() -> None:
    """``CacheSseStreamBroker`` resolves only from ``sse_cache`` and is absent from ``sse``."""
    import vertebra.agent.core.sse as sse_mod
    import vertebra.agent.core.sse_cache as sse_cache_mod

    assert sse_cache_mod.__all__ == ("CacheSseStreamBroker",)
    assert sse_cache_mod.CacheSseStreamBroker is CacheSseStreamBroker
    assert "CacheSseStreamBroker" not in sse_mod.__all__
    assert not hasattr(sse_mod, "CacheSseStreamBroker")


@pytest.mark.anyio
async def test_cache_broker_attach_resumes_frames_from_another_broker() -> None:
    """A cache broker attach resumes after a cursor with frames another broker published, including marks."""
    store = SyncCacheStore("memory://")
    writer = CacheSseStreamBroker(store)
    reader = CacheSseStreamBroker(store)
    writer.publish("s", SseFrame(id="1", data=b"a"))
    writer.publish("s", SseFrame(id="2", data=b"b"))
    writer.publish("s", SseFrame(id="3", data=b"c"), terminal=True)
    stream = reader.attach("s", replay="cursor", cursor="1")
    assert isinstance(stream, SseAttachStream)
    assert await _drain(stream) == [
        b"id: 2\ndata: b\n\n",
        b"id: 3\ndata: c\n\n",
    ]


def test_object_store_cache_broker_claims_each_slot_once(tmp_path: Any) -> None:
    """Two brokers on one ``file://`` store never claim one slot: every frame survives in the shared log."""
    store = SyncCacheStore(f"file://{tmp_path}", capacity=65536)
    brokers = [CacheSseStreamBroker(store, replay_capacity=4096) for _ in range(2)]

    def publish_batch(index: int) -> None:
        for n in range(40):
            brokers[index % 2].publish("s", SseFrame(id=f"{index}-{n}", data=b"x"))

    _run_threads(publish_batch, 4)
    for broker in brokers:
        assert broker.flush()
    ids = _shared_ids(CacheSseStreamBroker(store, replay_capacity=4096), "s", "")
    assert ids is not None
    assert len(ids) == len(set(ids)) == 160
    for broker in brokers:
        broker.close()


class _RacingSyncObjectStore:
    """Object-store double forcing two writers to collide on one conditional ``put``."""

    def __init__(self, inner: SyncObjectStore, *, conflict_mode: str) -> None:
        self._inner = inner
        self._conflict_mode = conflict_mode
        self._gate_lock = threading.Lock()
        self._barrier = threading.Barrier(2, timeout=5.0)
        self._waiters = 0
        self._barrier_claimed = False
        self.file_exists_errors = 0
        self.precondition_errors = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _enter_once(self) -> None:
        with self._gate_lock:
            should_wait = not self._barrier_claimed and self._waiters < 2
            if should_wait:
                self._waiters += 1
                if self._waiters == 2:
                    self._barrier_claimed = True
        if should_wait:
            self._barrier.wait()

    def put(self, path: str, data: bytes, **kwargs: Any) -> Any:
        """Forward ``put`` after aligning the first contested conditional write across two writers."""
        if (self._conflict_mode == "file_exists" and kwargs.get("if_not_exists")) or (
            self._conflict_mode == "precondition" and kwargs.get("if_match") is not None
        ):
            self._enter_once()
        try:
            return self._inner.put(path, data, **kwargs)
        except FileExistsError:
            with self._gate_lock:
                self.file_exists_errors += 1
            raise
        except PreconditionError:
            with self._gate_lock:
                self.precondition_errors += 1
            raise


@pytest.mark.parametrize("conflict_mode", ["file_exists", "precondition"])
def test_object_store_add_contention_allows_single_writer(conflict_mode: str, tmp_path: Path) -> None:
    """Contending object-store ``add`` calls trigger ``FileExistsError`` or ``PreconditionError`` with one winner."""
    now = [100.0]
    store = SyncCacheStore(f"file://{tmp_path}", capacity=65536, _clock=lambda: now[0])
    if conflict_mode == "precondition":
        store._store = SyncObjectStore(f"memory://sse-add-race-{uuid.uuid4().hex}")
        assert store.add("contested", b"stale", ttl=5.0) is True
        now[0] += 10.0

    inner = store._store
    assert inner is not None
    racing = _RacingSyncObjectStore(inner, conflict_mode=conflict_mode)
    store._store = cast("Any", racing)

    results: list[bool] = []
    results_lock = threading.Lock()

    def claim(index: int) -> None:
        won = store.add("contested", f"writer-{index}".encode(), ttl=60.0)
        with results_lock:
            results.append(won)

    _run_threads(claim, 2)

    assert sorted(results) == [False, True]
    assert store.get("contested") in {b"writer-0", b"writer-1"}
    if conflict_mode == "file_exists":
        assert racing.file_exists_errors == 1
    else:
        assert racing.file_exists_errors == 2
        assert racing.precondition_errors == 1
    store.close()


@pytest.mark.parametrize("conflict_mode", ["file_exists", "precondition"])
def test_object_store_cache_broker_advances_past_contended_slots(conflict_mode: str, tmp_path: Path) -> None:
    """Contending brokers hitting ``FileExistsError`` or ``PreconditionError`` advance to distinct ordered slots."""
    now = [100.0]
    store = SyncCacheStore(f"file://{tmp_path}", capacity=65536, _clock=lambda: now[0])
    if conflict_mode == "precondition":
        store._store = SyncObjectStore(f"memory://sse-broker-race-{uuid.uuid4().hex}")
    seed_broker = CacheSseStreamBroker(store, replay_capacity=4096, ttl_seconds=60.0)
    seed_broker.publish("s", SseFrame(id="seed", data=b"0"))
    assert seed_broker.flush()
    seed_broker.close()

    if conflict_mode == "precondition":
        head = store.get("vtb:sse:h:s")
        assert head is not None
        epoch = head.decode("ascii").partition(":")[0]
        store.set(f"vtb:sse:f:s:{epoch}:2", b"\x00", ttl=5.0)
        now[0] += 10.0

    inner = store._store
    assert inner is not None
    racing = _RacingSyncObjectStore(inner, conflict_mode=conflict_mode)
    store._store = cast("Any", racing)

    brokers = [CacheSseStreamBroker(store, replay_capacity=4096, ttl_seconds=60.0) for _ in range(2)]

    def publish_batch(index: int) -> None:
        for n in range(25):
            brokers[index].publish("s", SseFrame(id=f"b{index}-{n}", data=b"x"))

    _run_threads(publish_batch, 2)
    for broker in brokers:
        assert broker.flush()

    ids = _shared_ids(CacheSseStreamBroker(store, replay_capacity=4096, ttl_seconds=60.0), "s", "")
    assert ids is not None
    assert len(ids) == len(set(ids)) == 51
    assert ids[0] == "seed"
    for index in range(2):
        prefix = f"b{index}-"
        assert [item for item in ids if item.startswith(prefix)] == [f"{prefix}{n}" for n in range(25)]
    if conflict_mode == "file_exists":
        assert racing.file_exists_errors >= 1
    else:
        assert racing.precondition_errors >= 1
    for broker in brokers:
        broker.close()
    store.close()


@pytest.mark.parametrize(
    ("min_s", "max_s"),
    [
        (0.0, 0.5),
        (-0.01, 0.5),
        (math.nan, 0.5),
        (math.inf, 0.5),
        (True, 0.5),
        (0.02, 0.0),
        (0.02, math.inf),
        (0.6, 0.5),
    ],
)
def test_cache_sse_poll_interval_validation(min_s: Any, max_s: Any) -> None:
    """``CacheSseStreamBroker`` rejects non-positive, non-finite, boolean, or inverted poll intervals."""
    with pytest.raises(ValueError):
        CacheSseStreamBroker(
            SyncCacheStore("memory://"),
            poll_interval_min_s=min_s,
            poll_interval_max_s=max_s,
        )


@pytest.mark.anyio
@pytest.mark.parametrize("store_kind", ["memory", "file"])
@pytest.mark.parametrize("surface", ["follow", "open_stream", "attach_async"])
async def test_cache_sse_live_cross_worker_fanout_in_order(tmp_path: Path, store_kind: str, surface: str) -> None:
    """Worker B receives live frames published on worker A in order, skips pre-attach frames, and stops cleanly."""
    store = (
        SyncCacheStore("memory://") if store_kind == "memory" else SyncCacheStore(f"file://{tmp_path}", capacity=65536)
    )
    worker_a = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.05)
    worker_b = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.05)
    try:
        worker_a.publish("s", SseFrame(id="pre-0", data=b"old"))
        assert worker_a.flush() is True

        if surface == "follow":
            stream: Any = worker_b.follow("s")
        elif surface == "open_stream":
            stream = worker_b.open_stream("s", heartbeat_seconds=2.0)
        else:
            stream = await worker_b.attach_async("s", replay="live", heartbeat_seconds=2.0)

        if store_kind == "file" and surface != "attach_async":
            await anyio.sleep(0.03)

        worker_a.publish("s", SseFrame(id="live-1", data=b"one"))
        worker_a.publish("s", SseFrame(id="live-2", data=b"two"))
        assert worker_a.flush() is True

        received: list[str] = []
        async with asyncio.timeout(3.0):
            if surface == "follow":
                async with stream:
                    while len(received) < 2:
                        received.append((await anext(stream)).id)
                    worker_b.publish("s", SseFrame(id="local-3", data=b"three"))
                    assert worker_b.flush() is True
                    worker_a.publish("s", SseFrame(id="final-4", data=b"four"), terminal=True)
                    received.extend([frame.id async for frame in stream])
            else:
                try:
                    while len(received) < 2:
                        chunk = await anext(stream)
                        received.extend(
                            line[4:] for line in chunk.decode("utf-8").splitlines() if line.startswith("id: ")
                        )
                    worker_b.publish("s", SseFrame(id="local-3", data=b"three"))
                    assert worker_b.flush() is True
                    worker_a.publish("s", SseFrame(id="final-4", data=b"four"), terminal=True)
                    async for chunk in stream:
                        received.extend(
                            line[4:] for line in chunk.decode("utf-8").splitlines() if line.startswith("id: ")
                        )
                finally:
                    await stream.aclose()

        await asyncio.sleep(0)
        assert received == ["live-1", "live-2", "local-3", "final-4"]
        assert worker_b._pollers == {}
    finally:
        worker_a.close()
        worker_b.close()
        store.close()


@pytest.mark.anyio
async def test_cache_sse_poller_backoff_off_loop_and_cleanup() -> None:
    """Write-behind polling runs off-loop, backs off while idle, resets on new frames, and stops on close."""
    store = _RemoteStore(delay=0.0)
    writer = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.16)
    reader = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.16)
    try:
        sub = reader.follow("s")
        await anyio.sleep(0.03)
        store.threads.clear()
        calls_before_idle = store.calls if hasattr(store, "calls") else len(store.threads)
        await anyio.sleep(0.25)
        idle_calls = len(store.threads) - calls_before_idle
        assert store.threads
        assert threading.get_ident() not in store.threads
        assert idle_calls < 14

        writer.publish("s", SseFrame(id="wake-1", data=b"one"))
        async with asyncio.timeout(1.0):
            frame = await anext(sub)
        assert frame.id == "wake-1"

        writer.publish("s", SseFrame(id="wake-2", data=b"two"))
        async with asyncio.timeout(0.2):
            frame2 = await anext(sub)
        assert frame2.id == "wake-2"

        await sub.aclose()
        await asyncio.sleep(0)
        assert reader._pollers == {}

        sub2 = reader.follow("s2")
        await anyio.sleep(0.02)
        assert "s2" in reader._pollers
        reader.close_session("s2")
        await asyncio.sleep(0)
        assert reader._pollers == {}
        await sub2.aclose()

        reader.follow("s3")
        await anyio.sleep(0.02)
        assert "s3" in reader._pollers
        reader.close()
        await asyncio.sleep(0)
        assert reader._pollers == {}
    finally:
        writer.close()
        reader.close()
        store.close()


@pytest.mark.anyio
async def test_cache_sse_poller_propagates_remote_pause_and_tombstone_gap() -> None:
    """Remote pause marks and shared-log tombstones close or resync local streams cleanly."""
    store = _SmallValueStore("memory://")
    worker_a = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.05)
    worker_b = CacheSseStreamBroker(store, poll_interval_min_s=0.01, poll_interval_max_s=0.05)
    try:
        pause_stream = await worker_b.attach_async("s-pause", replay="live", end_on_pause=True)
        assert isinstance(pause_stream, SseAttachStream)
        worker_a.publish("s-pause", SseFrame(id="p1", data=b"a"))
        worker_a.publish("s-pause", SseFrame(id="p2", data=b"b"), pause=True)
        chunks = [chunk async for chunk in pause_stream]
        await asyncio.sleep(0)
        assert chunks == [b"id: p1\ndata: a\n\n", b"id: p2\ndata: b\n\n"]
        assert worker_b._pollers == {}

        follow_sub = worker_b.follow("s-gap")
        byte_stream = worker_b.open_stream("s-gap", heartbeat_seconds=2.0)
        worker_a.publish("s-gap", SseFrame(id="ok-1", data=b"x"))
        assert (await anext(follow_sub)).id == "ok-1"
        assert await anext(byte_stream) == b"id: ok-1\ndata: x\n\n"

        worker_a.publish("s-gap", SseFrame(id="oversize", data=b"x" * 200))
        worker_a.publish("s-gap", SseFrame(id="ok-3", data=b"y"))

        with pytest.raises(SseReplayGapError):
            async with asyncio.timeout(1.0):
                await anext(follow_sub)

        async with asyncio.timeout(1.0):
            resync_chunk = await anext(byte_stream)
        assert resync_chunk.startswith(b"event: resync\n")
        await byte_stream.aclose()
        await asyncio.sleep(0)
        assert worker_b._pollers == {}
    finally:
        worker_a.close()
        worker_b.close()
        store.close()


@pytest.mark.anyio
async def test_asgi_mcp_app_cross_worker_live_sse_and_reconnect(tmp_path: Path) -> None:
    """Two AsgiMCPApp workers sharing a file:// cache deliver live SSE events and honor Last-Event-ID."""
    cache_url = f"file://{tmp_path}"
    core_a = MCPCore(config=MCPConfig(cache_url=cache_url, sse_heartbeat_seconds=5.0))
    core_b = MCPCore(config=MCPConfig(cache_url=cache_url, sse_heartbeat_seconds=5.0))
    app_a = AsgiMCPApp(core_a)
    app_b = AsgiMCPApp(core_b)

    async def _post_asgi(
        app: AsgiMCPApp, payload: dict[str, Any], extra_headers: list[tuple[bytes, bytes]]
    ) -> dict[str, str]:
        body = encode_json_bytes(payload)
        sent: list[dict[str, Any]] = []
        scope: dict[str, Any] = {
            "type": "http",
            "method": "POST",
            "path": "/mcp",
            "headers": [
                (b"content-type", b"application/json"),
                (b"accept", b"application/json, text/event-stream"),
                *extra_headers,
            ],
        }

        async def _receive() -> dict[str, Any]:
            return {"type": "http.request", "body": body, "more_body": False}

        async def _send(msg: dict[str, Any]) -> None:
            sent.append(msg)

        await app(scope, _receive, _send)
        assert sent[0]["status"] in (200, 202)
        return {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in sent[0]["headers"]}

    try:
        init_headers = await _post_asgi(
            app_a,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {},
                    "clientInfo": {"name": "client", "version": "1.0"},
                },
            },
            [],
        )
        sid = init_headers["mcp-session-id"]
        await _post_asgi(
            app_a,
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            [(b"mcp-session-id", sid.encode()), (b"mcp-protocol-version", b"2025-11-25")],
        )

        async def _run_get_stream(
            last_event_id: str | None,
            publish_after_start: Any,
            expected_chunks: int,
        ) -> list[bytes]:
            started = anyio.Event()
            done_chunks = anyio.Event()
            disconnect = anyio.Event()
            chunks: list[bytes] = []
            headers: list[tuple[bytes, bytes]] = [
                (b"accept", b"text/event-stream"),
                (b"mcp-session-id", sid.encode()),
                (b"mcp-protocol-version", b"2025-11-25"),
            ]
            if last_event_id is not None:
                headers.append((b"last-event-id", last_event_id.encode()))
            recv_calls = 0

            async def _receive() -> dict[str, Any]:
                nonlocal recv_calls
                recv_calls += 1
                if recv_calls == 1:
                    return {"type": "http.request", "body": b"", "more_body": False}
                await disconnect.wait()
                return {"type": "http.disconnect"}

            async def _send(msg: dict[str, Any]) -> None:
                if msg.get("type") == "http.response.start":
                    assert msg["status"] == 200
                    started.set()
                elif msg.get("type") == "http.response.body" and msg.get("body"):
                    chunks.append(bytes(msg["body"]))
                    if len(chunks) >= expected_chunks:
                        done_chunks.set()

            scope: dict[str, Any] = {"type": "http", "method": "GET", "path": "/mcp", "headers": headers}
            async with anyio.create_task_group() as tg:
                tg.start_soon(app_b, scope, _receive, _send)
                async with asyncio.timeout(3.0):
                    await started.wait()
                    await publish_after_start()
                    await done_chunks.wait()
                disconnect.set()
            return chunks

        async def _publish_first_pair() -> None:
            core_a.stream_broker.publish(
                sid,
                SseFrame(
                    id="evt-1",
                    event="message",
                    data=encode_json_bytes(
                        {"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "m1"}}
                    ),
                ),
            )
            core_a.stream_broker.publish(
                sid,
                SseFrame(
                    id="evt-2",
                    event="message",
                    data=encode_json_bytes({"jsonrpc": "2.0", "method": "notifications/resources/list_changed"}),
                ),
            )

        first_chunks = await _run_get_stream(None, _publish_first_pair, 2)
        first_joined = b"".join(first_chunks)
        assert b"id: evt-1" in first_joined
        assert b"notifications/message" in first_joined
        assert b"id: evt-2" in first_joined
        assert b"notifications/resources/list_changed" in first_joined
        assert first_joined.index(b"id: evt-1") < first_joined.index(b"id: evt-2")
        assert isinstance(core_b.stream_broker, CacheSseStreamBroker)
        await asyncio.sleep(0)
        assert core_b.stream_broker._pollers == {}

        core_a.stream_broker.publish(
            sid,
            SseFrame(
                id="evt-3",
                event="message",
                data=encode_json_bytes(
                    {"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "m3"}}
                ),
            ),
        )
        assert cast("CacheSseStreamBroker", core_a.stream_broker).flush() is True

        async def _publish_fourth() -> None:
            core_a.stream_broker.publish(
                sid,
                SseFrame(
                    id="evt-4",
                    event="message",
                    data=encode_json_bytes({"jsonrpc": "2.0", "method": "notifications/resources/list_changed"}),
                ),
            )

        replayed_chunks = await _run_get_stream("evt-1", _publish_fourth, 3)
        replayed_joined = b"".join(replayed_chunks)
        assert b"id: evt-1" not in replayed_joined
        assert b"id: evt-2" in replayed_joined
        assert b"id: evt-3" in replayed_joined
        assert b"id: evt-4" in replayed_joined
        assert (
            replayed_joined.index(b"id: evt-2")
            < replayed_joined.index(b"id: evt-3")
            < replayed_joined.index(b"id: evt-4")
        )
        await asyncio.sleep(0)
        assert core_b.stream_broker._pollers == {}
    finally:
        await core_a.aclose()
        await core_b.aclose()
