"""Unit tests for hub SSE stream broker, topic scoping, and shared-mode relay."""

import asyncio
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast

import pytest

from tests.unit.agent._sse import FakeSharedStore, HubCapture, reset_shared_relay
from vertebra.agent.core.sse import (
    SseFrame,
    SseStreamBroker,
)
from vertebra.agent.core.sse_cache import CacheSseStreamBroker
from vertebra.cache import AsyncCacheStore, SyncCacheStore
from vertebra.framework.realtime.streams import _FLAG_CLOSE, HubStreamBroker


def test_hub_broker_publish_sends_one_frame_per_event() -> None:
    """Each publish crosses the bridge once as a decodable event op on the scoped topic."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="test")
        assert broker.publish("s1", SseFrame(id="e1", data=b"one")) is True
        broker.publish("s1", SseFrame(id="e2", event="progress", data="two"), pause=True)
        broker.publish_event("s1", "status", b"three", terminal=True)
        frames = hub.frames()
    assert [(f["op"], f["topic"], f["id"], f["event"], f["data"]) for f in frames] == [
        ("event", "test:s1", "e1", "", b"one"),
        ("event", "test:s1", "e2", "progress", b"two"),
        ("terminal", "test:s1", "", "status", b"three"),
    ]
    assert frames[1]["pause"] is True
    assert frames[2]["assign_id"] is True


def test_hub_broker_attach_returns_marker_with_scoped_topic_and_prelude() -> None:
    """``attach`` opens the topic with its owner, then returns a marker carrying every option."""
    from vertebra._vertebra import TopicSubscription
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="test", replay_capacity=64, ttl_seconds=30.0)
        marker = broker.attach(
            "s1",
            owner_id="alice",
            replay="cursor",
            cursor="e9",
            prelude=[SseFrame(data=b"hello")],
            max_streams_per_owner=2,
            rejection=(503, b"{}"),
            envelope=(b"[", b"]"),
            end_on_pause=True,
        )
        frames = hub.frames()
    assert type(marker) is TopicSubscription
    assert (marker.topic, marker.replay, marker.cursor, marker.prelude) == (
        "test:s1",
        "cursor",
        "e9",
        b"data: hello\n\n",
    )
    assert [(f["op"], f["owner"], f["replay_capacity"], f["idle_ttl_ms"]) for f in frames] == [
        ("configure", "alice", 64, 30000)
    ]
    assert broker.active_stream_ids() == ("s1",)
    assert broker.owner_stream_count("alice") == 1


def test_hub_broker_reap_runs_on_detach_and_updates_active_ids() -> None:
    """A detach notice for the last subscription runs ``on_detach`` once and clears the stream."""
    from vertebra._vertebra import sse_push_detached
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture():
        broker = HubStreamBroker(namespace="reap")
        other = HubStreamBroker(namespace="other")
        detached: list[str] = []
        broker.attach("s1", on_detach=detached.append, evict_on_detach=True)
        broker.attach("s1")
        other.attach("s2")
        sse_push_detached("reap:s1")
        assert broker.reap() == ()
        assert detached == []
        sse_push_detached("reap:s1")
        sse_push_detached("reap:unknown")
        assert broker.reap() == ("s1",)
        assert detached == ["s1"]
        assert broker.active_stream_ids() == ()
        assert other.active_stream_ids() == ("s2",)


def test_hub_broker_reattach_reconfigures_topic_for_first_owner() -> None:
    """Every attach re-sends ``configure`` with the first owner, so a dropped topic is re-claimed for it."""
    from vertebra._vertebra import sse_push_detached
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="reclaim")
        broker.attach("s1", owner_id="alice")
        sse_push_detached("reclaim:s1")
        assert broker.reap() == ("s1",)
        broker.attach("s1", owner_id="bob")
        frames = hub.frames()
    assert [(f["op"], f["topic"], f["owner"]) for f in frames] == [
        ("configure", "reclaim:s1", "alice"),
        ("configure", "reclaim:s1", "alice"),
    ]


async def test_hub_broker_reap_timer_runs_while_callbacks_exist(monkeypatch: pytest.MonkeyPatch) -> None:
    """A loop timer reaps detach notices while any stream holds an ``on_detach`` callback."""
    from vertebra._vertebra import sse_push_detached
    from vertebra.framework.realtime import streams as sse_hub

    monkeypatch.setattr(sse_hub, "_REAP_INTERVAL_SECONDS", 0.01)
    with HubCapture():
        broker = sse_hub.HubStreamBroker(namespace="timer")
        detached: list[str] = []
        broker.attach("s1", on_detach=detached.append)
        sse_push_detached("timer:s1")
        async with asyncio.timeout(2):
            while not detached:
                await asyncio.sleep(0.01)
    assert detached == ["s1"]


def test_hub_broker_pull_methods_raise_type_error() -> None:
    """Frames never reach the worker on the hub transport, so the pull methods refuse."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    broker = HubStreamBroker(namespace="pull")
    calls: tuple[Callable[[], object], ...] = (
        lambda: broker.subscribe("s"),
        lambda: broker.replay_after("s", ""),
        lambda: broker.replay_after_checked("s", ""),
        lambda: broker.follow("s"),
        lambda: broker.open_stream("s"),
    )
    for call in calls:
        with pytest.raises(TypeError, match="ingress"):
            call()


def test_hub_broker_close_and_disconnect_send_control_ops() -> None:
    """``disconnect`` ends the topic and ``close_session`` drops it and forgets the registration."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="ctl")
        broker.attach("s1")
        broker.disconnect("s1")
        broker.close_session("s1")
        assert [f["op"] for f in hub.frames()] == ["configure", "end", "close"]
        assert broker.active_stream_ids() == ()


@pytest.mark.parametrize(
    ("configured", "native", "ready", "cache", "expected"),
    [
        (True, True, True, True, "configured"),
        (False, True, True, True, "HubStreamBroker"),
        (False, True, False, True, "CacheSseStreamBroker"),
        (False, False, True, True, "CacheSseStreamBroker"),
        (False, False, True, False, "SseStreamBroker"),
    ],
)
def test_resolve_stream_broker_prefers_configured_then_hub_then_cache_then_memory(
    monkeypatch: pytest.MonkeyPatch, configured: bool, native: bool, ready: bool, cache: bool, expected: str
) -> None:
    """Selection order: a configured broker, the hub on a native mount, a cache broker, then memory."""
    from vertebra.framework.realtime import streams as sse_hub

    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: ready)
    given = SseStreamBroker() if configured else None
    broker = sse_hub.resolve_stream_broker(
        given, namespace="sel", native_mount=native, cache_store=SyncCacheStore("memory://") if cache else None
    )
    assert (broker is given) if expected == "configured" else type(broker).__name__ == expected


def test_scoped_topic_bounds_length_and_namespace() -> None:
    """Topics are ``namespace:stream_id`` and refuse oversize names and namespaces containing ``:``."""
    from vertebra.framework.realtime.streams import scoped_topic

    assert scoped_topic("mcp", "abc") == "mcp:abc"
    with pytest.raises(ValueError, match="200"):
        scoped_topic("mcp", "x" * 200)
    with pytest.raises(ValueError, match="namespace"):
        scoped_topic("a:b", "x")


async def _settle(hub: HubCapture, count: int) -> list[dict[str, Any]]:
    """Collect captured frames until ``count`` event or terminal frames arrive and ten loop turns add none."""
    frames: list[dict[str, Any]] = []
    async with asyncio.timeout(2):
        while len([f for f in frames if f["op"] in {"event", "terminal"}]) < count:
            frames += hub.frames()
            await asyncio.sleep(0.005)
        quiet = 0
        while quiet < 10:
            await asyncio.sleep(0)
            batch = hub.frames()
            frames += batch
            quiet = 0 if batch else quiet + 1
    return frames


@pytest.fixture
def shared_relay_reset() -> Iterator[None]:
    """Stop the shared-mode relay tasks a test started."""
    yield
    reset_shared_relay()


async def test_shared_publish_appends_then_publishes_with_store_sequence(shared_relay_reset: Any) -> None:
    """In shared mode publish does no I/O; the writer appends, then publishes with the store's sequence."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="shared", shared_store=cast("Any", store), key_prefix=f"t{time.monotonic_ns()}:"
        )
        for index in range(3):
            assert broker.publish("s", SseFrame(id=f"e{index}", data=b"x")) is True
        assert store.logs == {}
        frames = [f for f in await _settle(hub, 3) if f["op"] == "event"]
        await broker.aclose()
    local = [f for f in frames if f["id"].startswith("e")]
    assert [(f["id"], f["seq"]) for f in local][:3] == [("e0", 1), ("e1", 2), ("e2", 3)]
    assert len(next(iter(store.logs.values()))[1]) == 3


async def test_shared_publish_without_a_loop_waits_for_the_writer_in_order(shared_relay_reset: Any) -> None:
    """A shared-mode publish from a thread with no loop is buffered and applied in order with store sequences."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="noloop", shared_store=cast("Any", store), key_prefix=f"n{time.monotonic_ns()}:"
        )
        worker = threading.Thread(target=broker.publish, args=("s", SseFrame(id="early", data=b"x")))
        worker.start()
        worker.join()
        assert [f for f in hub.frames() if f["op"] == "event"] == []
        broker.publish("s", SseFrame(id="late", data=b"y"))
        frames = [f for f in await _settle(hub, 2) if f["op"] == "event"]
        await broker.aclose()
    assert list(dict.fromkeys((f["id"], f["seq"]) for f in frames)) == [("early", 1), ("late", 2)]


async def test_shared_publish_from_another_loop_runs_on_the_owning_loop(shared_relay_reset: Any) -> None:
    """A shared-mode publish from another loop's thread is appended by the writer on the owning loop."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="xloop", shared_store=cast("Any", store), key_prefix=f"x{time.monotonic_ns()}:"
        )
        broker.publish("s", SseFrame(id="owner", data=b"x"))
        await _settle(hub, 1)
        owner = broker._writer

        async def publish_elsewhere() -> None:
            broker.publish("s", SseFrame(id="foreign", data=b"y"))

        worker = threading.Thread(target=asyncio.run, args=(publish_elsewhere(),))
        worker.start()
        worker.join()
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        assert broker._writer is owner
        await broker.aclose()
    assert {(f["id"], f["seq"]) for f in frames} == {("foreign", 2)}


async def test_shared_relay_delivers_remote_events_with_the_same_sequence(shared_relay_reset: Any) -> None:
    """An event appended by another ingress reaches this hub through the relay with the store sequence."""
    from vertebra.framework.realtime.streams import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"r{time.monotonic_ns()}:"
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="relay", shared_store=cast("Any", store), key_prefix=prefix)
        await broker.attach_async("s")
        await asyncio.sleep(0.01)
        hub.frames()
        await store.append_capped(
            f"{prefix}log:relay:s",
            _encode_entry(_LogEntry("remote-1", "", 0, b"r")),
            maxlen=8,
            channel=f"{prefix}relay:relay:s",
        )
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        await broker.aclose()
    assert [(f["topic"], f["id"], f["seq"], f["data"]) for f in frames] == [("relay:s", "remote-1", 1, b"r")]


async def test_shared_attach_builds_prelude_and_resume_seq_from_the_log(shared_relay_reset: Any) -> None:
    """A shared attach replays the log after its cursor as prelude and resumes the hub above the log's sequence."""
    from vertebra.framework.realtime.streams import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"a{time.monotonic_ns()}:"
    for index in range(1, 4):
        await store.append_capped(f"{prefix}log:att:s", _encode_entry(_LogEntry(f"e{index}", "", 0, b"v")), maxlen=8)
    with HubCapture():
        broker = HubStreamBroker(namespace="att", shared_store=cast("Any", store), key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="e1")
        await broker.aclose()
    assert marker.resume_seq == 3 and marker.replay == "live"
    assert marker.prelude == b"id: e2\ndata: v\n\nid: e3\ndata: v\n\n"


async def test_shared_attach_cursor_outside_log_yields_an_ended_exceeded_stream(shared_relay_reset: Any) -> None:
    """A cursor the shared log no longer holds returns a fresh topic whose prelude is the exceeded frame, ended at once."""
    from vertebra.framework.realtime.streams import HubStreamBroker, _encode_entry, _LogEntry

    store = FakeSharedStore()
    prefix = f"x{time.monotonic_ns()}:"
    await store.append_capped(f"{prefix}log:exc:s", _encode_entry(_LogEntry("e9", "", 0, b"v")), maxlen=8)
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="exc", shared_store=cast("Any", store), key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="gone")
        ops = [(f["op"], f["topic"]) for f in hub.frames()]
        await broker.aclose()
    assert marker.prelude == b"event: resync\ndata:\n\n"
    assert marker.topic.startswith("exc:s~")
    assert ("end", marker.topic) in ops


async def test_shared_publish_order_is_preserved_per_topic_under_batching(shared_relay_reset: Any) -> None:
    """Batched appends keep each topic's order while topics proceed side by side."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="order", shared_store=cast("Any", store), key_prefix=f"o{time.monotonic_ns()}:"
        )
        for index in range(100):
            broker.publish("a" if index % 2 else "b", SseFrame(id=str(index), data=b"x"))
        frames = [f for f in await _settle(hub, 100) if f["op"] == "event"]
        await broker.aclose()
    for topic in ("order:a", "order:b"):
        seqs = list(dict.fromkeys(f["seq"] for f in frames if f["topic"] == topic))
        assert seqs == list(range(1, 51))


async def test_shared_append_failure_keeps_the_local_stream_live(shared_relay_reset: Any) -> None:
    """When the shared log fails, the event is still published to this hub with a local sequence."""
    from vertebra.framework.realtime.streams import HubStreamBroker

    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="fail",
            shared_store=cast("Any", FakeSharedStore(fail=True)),
            key_prefix=f"f{time.monotonic_ns()}:",
        )
        broker.publish("s", SseFrame(id="e1", data=b"x"))
        frames = [f for f in await _settle(hub, 1) if f["op"] == "event"]
        await broker.aclose()
    assert [(f["id"], f["seq"]) for f in frames] == [("e1", 0)]


def test_shared_mode_requires_a_redis_or_valkey_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """A memory store cannot run shared mode, and the resolver keeps a memory-backed hub broker single-ingress."""
    from vertebra.cache import AsyncCacheStore
    from vertebra.framework.realtime import streams as sse_hub

    with pytest.raises(ValueError, match="redis or valkey"):
        sse_hub.HubStreamBroker(namespace="mem", shared_store=AsyncCacheStore("memory://"))
    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    broker = sse_hub.resolve_stream_broker(
        None, namespace="mem2", native_mount=True, cache_store=SyncCacheStore("memory://")
    )
    assert isinstance(broker, sse_hub.HubStreamBroker) and broker.shared_store is None


class _SchemeSyncStore(SyncCacheStore):
    """Memory store reporting a specific cache URL scheme for broker selection checks."""

    def __init__(self, scheme_name: str) -> None:
        super().__init__("memory://")
        self._scheme_name = scheme_name

    @property
    def scheme(self) -> str:
        return self._scheme_name


@pytest.mark.parametrize(
    ("scheme_name", "expected_type"),
    [
        ("file", "CacheSseStreamBroker"),
        ("shm", "CacheSseStreamBroker"),
        ("sqlite", "CacheSseStreamBroker"),
        ("memory", "HubStreamBroker"),
        ("redis", "HubStreamBroker"),
        ("valkey", "HubStreamBroker"),
    ],
)
def test_resolve_stream_broker_falls_back_to_cache_for_non_redis_shared_stores(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, scheme_name: str, expected_type: str
) -> None:
    """Native mounts use CacheSseStreamBroker for non-Redis shared stores and keep HubStreamBroker for Redis/memory."""
    from vertebra.framework.realtime import streams as sse_hub

    monkeypatch.setattr(sse_hub, "hub_transport_ready", lambda: True)
    monkeypatch.setattr(AsyncCacheStore, "from_sync", lambda _store: FakeSharedStore())
    store = (
        SyncCacheStore(f"file://{tmp_path}")
        if scheme_name == "file"
        else SyncCacheStore("memory://")
        if scheme_name == "memory"
        else _SchemeSyncStore(scheme_name)
    )
    broker = sse_hub.resolve_stream_broker(None, namespace="native-fallback", native_mount=True, cache_store=store)
    try:
        assert type(broker).__name__ == expected_type
        if expected_type == "CacheSseStreamBroker":
            assert isinstance(broker, CacheSseStreamBroker)
        else:
            assert isinstance(broker, sse_hub.HubStreamBroker)
            if scheme_name == "memory":
                assert broker.shared_store is None
            else:
                assert broker.shared_store is not None
    finally:
        if isinstance(broker, CacheSseStreamBroker):
            broker.close()
        store.close()


async def test_hub_broker_outbox_bounds_overflow_and_increments_dropped(shared_relay_reset: Any) -> None:
    """HubStreamBroker bounds _outbox to max_outbox_size, dropping oldest entries and incrementing dropped."""
    store = FakeSharedStore()
    broker = HubStreamBroker(
        namespace="bounded",
        shared_store=cast("Any", store),
        key_prefix=f"b{time.monotonic_ns()}:",
        max_outbox_size=3,
    )
    broker._closed = True
    for index in range(5):
        broker.publish("s", SseFrame(id=f"e{index}", data=b"x"))
    assert len(broker._outbox) == 3
    assert broker.dropped == 2
    assert [entry.event_id for _topic, entry in broker._outbox] == ["e2", "e3", "e4"]


async def test_hub_broker_outbox_preserves_close_entries_on_overflow(shared_relay_reset: Any) -> None:
    """HubStreamBroker evicts non-close entries before _FLAG_CLOSE and drops new data when full of closes."""
    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="closecap",
            shared_store=cast("Any", store),
            key_prefix=f"c{time.monotonic_ns()}:",
            max_outbox_size=2,
        )
        broker._closed = True
        broker.close_session("s1")
        assert broker.publish("s2", SseFrame(id="e1", data=b"x")) is True
        assert broker.publish("s2", SseFrame(id="e2", data=b"y")) is True
        assert [(topic, bool(entry.flags & _FLAG_CLOSE), entry.event_id) for topic, entry in broker._outbox] == [
            ("closecap:s1", True, ""),
            ("closecap:s2", False, "e2"),
        ]
        assert broker.dropped == 1

        broker.close_session("s2")
        assert broker.publish("s3", SseFrame(id="e3", data=b"z")) is False
        assert broker.dropped == 3
        assert [topic for topic, _entry in broker._outbox] == ["closecap:s1", "closecap:s2"]

        broker.close_session("s3")
        assert broker.dropped == 4
        assert [topic for topic, _entry in broker._outbox] == ["closecap:s2", "closecap:s3"]
        evicted_ops = [(f["op"], f["topic"]) for f in hub.frames()]
        assert ("close", "closecap:s1") in evicted_ops


async def test_hub_broker_burst_writes_flush_sequentially_in_order(shared_relay_reset: Any) -> None:
    """Burst publishes on one topic flush sequentially via append_capped in strict FIFO order."""

    class _SequentialStore(FakeSharedStore):
        def __init__(self) -> None:
            super().__init__()
            self.in_flight = 0
            self.max_in_flight = 0
            self.append_calls = 0

        async def append_capped(
            self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
        ) -> int:
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            self.append_calls += 1
            try:
                loop = asyncio.get_running_loop()
                tick: asyncio.Future[None] = loop.create_future()
                loop.call_soon(tick.set_result, None)
                await tick
                return await super().append_capped(key, value, maxlen=maxlen, ttl=ttl, channel=channel)
            finally:
                self.in_flight -= 1

    store = _SequentialStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="pipe",
            shared_store=cast("Any", store),
            key_prefix=f"p{time.monotonic_ns()}:",
        )
        for index in range(8):
            broker.publish("s", SseFrame(id=f"e{index}", data=b"x"))
        frames = [f for f in await _settle(hub, 8) if f["op"] == "event"]
        await broker.aclose()
        frames.extend(f for f in hub.frames() if f["op"] == "event")
    assert store.append_calls == 8
    assert store.max_in_flight == 1
    unique_frames = list(dict.fromkeys((f["id"], f["seq"]) for f in frames))
    assert unique_frames == [(f"e{i}", i + 1) for i in range(8)]


async def test_hub_broker_kick_on_empty_outbox_keeps_drained_set(shared_relay_reset: Any) -> None:
    """_kick() with an empty _outbox preserves _drained so aclose() returns without waiting for timeout."""
    _ = shared_relay_reset
    store = FakeSharedStore()
    with HubCapture() as hub:
        broker = HubStreamBroker(
            namespace="kick",
            shared_store=cast("Any", store),
            key_prefix=f"k{time.monotonic_ns()}:",
        )
        try:
            broker.publish("s", SseFrame(id="e0", data=b"x"))
            await _settle(hub, 1)
            assert broker._drained is not None
            await asyncio.wait_for(broker._drained.wait(), timeout=5.0)
            assert not broker._outbox

            broker._kick()
            assert broker._drained.is_set() is True
            await asyncio.wait_for(broker.aclose(timeout=30.0), timeout=2.0)
        finally:
            await asyncio.wait_for(broker.aclose(timeout=0.1), timeout=2.0)
