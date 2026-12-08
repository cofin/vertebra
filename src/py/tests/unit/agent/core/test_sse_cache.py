"""Unit tests for cache-backed SSE stream broker persistence, replay, and writer lifecycle."""

import asyncio
import logging
import threading
import time
from collections.abc import Sequence
from typing import Any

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
from vertebra.cache import SyncCacheStore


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
