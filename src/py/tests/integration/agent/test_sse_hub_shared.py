"""Live Redis and Valkey runs of ``HubStreamBroker`` shared mode."""

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest

from tests.unit.agent._sse import HubCapture
from vertebra.agent.core import sse_hub
from vertebra.agent.core.sse import SseFrame
from vertebra.agent.core.sse_hub import HubStreamBroker, _encode_entry, _LogEntry
from vertebra.cache import AsyncCacheStore

pytestmark = pytest.mark.anyio


@pytest.fixture(
    params=[
        pytest.param(("redis", "redis_service"), marks=pytest.mark.driver_engine("redis"), id="redis"),
        pytest.param(("valkey", "valkey_service"), marks=pytest.mark.driver_engine("valkey"), id="valkey"),
    ]
)
def shared_url(request: pytest.FixtureRequest) -> str:
    """Return the cache URL of a live Redis or Valkey container."""
    scheme, fixture_name = request.param
    service: Any = request.getfixturevalue(fixture_name)
    return f"{scheme}://{service.host}:{service.port}/0"


@pytest.fixture
async def shared_stores(shared_url: str) -> AsyncIterator[tuple[AsyncCacheStore, AsyncCacheStore]]:
    """Yield two stores on separate connections to the same server, standing in for two ingress processes."""
    first = AsyncCacheStore(shared_url)
    second = AsyncCacheStore(shared_url)
    try:
        yield first, second
    finally:
        for task in sse_hub._RELAY.tasks.values():
            task.cancel()
        sse_hub._RELAY.tasks.clear()
        await first.aclose()
        await second.aclose()


async def _events(hub: HubCapture, count: int, *, timeout: float = 5.0) -> list[dict[str, Any]]:
    """Collect captured hub ``event`` frames until ``count`` distinct ``(topic, id, seq)`` triples arrive."""
    seen: dict[tuple[str, str, int], dict[str, Any]] = {}
    async with asyncio.timeout(timeout):
        while len(seen) < count:
            for frame in hub.frames():
                if frame["op"] == "event":
                    seen.setdefault((frame["topic"], frame["id"], frame["seq"]), frame)
            await asyncio.sleep(0.01)
    return list(seen.values())


async def test_capped_log_round_trip_and_relay_listener(shared_stores: tuple[AsyncCacheStore, AsyncCacheStore]) -> None:
    """``append_capped`` trims and sequences the log and publishes ``seq LF entry`` to the relay subscribers."""
    writer, reader = shared_stores
    prefix = f"live{time.monotonic_ns()}:"
    listener = reader.relay_listener(f"{prefix}relay:*")
    received = asyncio.ensure_future(anext(listener))
    await asyncio.sleep(0.2)
    for index in range(4):
        await writer.append_capped(f"{prefix}log:t", b"e%d" % index, maxlen=3, ttl=60, channel=f"{prefix}relay:t")
    channel, payload = await asyncio.wait_for(received, 5)
    await listener.aclose()
    assert channel == f"{prefix}relay:t" and payload == b"1\ne0"
    assert await reader.read_capped(f"{prefix}log:t") == (4, [b"e1", b"e2", b"e3"])
    assert await writer.delete_capped(f"{prefix}log:t") is True
    assert await reader.read_capped(f"{prefix}log:t") == (0, [])


async def test_shared_publish_reaches_the_log_and_a_second_ingress_resumes_from_it(
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore],
) -> None:
    """Events published on one ingress carry the server's sequence and replay on another ingress after a cursor."""
    first_store, second_store = shared_stores
    prefix = f"live{time.monotonic_ns()}:"
    with HubCapture() as hub:
        origin = HubStreamBroker(namespace="ing", shared_store=first_store, key_prefix=prefix)
        for index in range(1, 4):
            assert origin.publish("s", SseFrame(id=f"e{index}", data=b"v%d" % index)) is True
        frames = await _events(hub, 3)
        await origin.aclose()
        assert sorted((f["id"], f["seq"]) for f in frames) == [("e1", 1), ("e2", 2), ("e3", 3)]
        other = HubStreamBroker(namespace="ing", shared_store=second_store, key_prefix=prefix)
        marker = await other.attach_async("s", replay="cursor", cursor="e1")
        await other.aclose()
    assert marker.replay == "live" and marker.resume_seq == 3
    assert marker.prelude == b"id: e2\ndata: v2\n\nid: e3\ndata: v3\n\n"


async def test_shared_relay_delivers_another_ingress_entry_with_its_sequence(
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore],
) -> None:
    """An entry appended through another connection reaches this hub through the live pattern subscription."""
    local_store, remote_store = shared_stores
    prefix = f"live{time.monotonic_ns()}:"
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="rel", shared_store=local_store, key_prefix=prefix)
        await broker.attach_async("s")
        await asyncio.sleep(0.3)
        hub.frames()
        for index in range(1, 3):
            await remote_store.append_capped(
                f"{prefix}log:rel:s",
                _encode_entry(_LogEntry(f"r{index}", "", 0, b"x")),
                maxlen=8,
                ttl=60,
                channel=f"{prefix}relay:rel:s",
            )
        frames = await _events(hub, 2)
        await broker.aclose()
    assert sorted((f["topic"], f["id"], f["seq"]) for f in frames) == [("rel:s", "r1", 1), ("rel:s", "r2", 2)]


async def test_shared_attach_with_a_cursor_outside_the_live_log_is_exceeded(
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore],
) -> None:
    """A cursor the server's log no longer holds returns the exceeded frame on a stream that ends at once."""
    store, _ = shared_stores
    prefix = f"live{time.monotonic_ns()}:"
    await store.append_capped(f"{prefix}log:exc:s", _encode_entry(_LogEntry("e9", "", 0, b"v")), maxlen=8, ttl=60)
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="exc", shared_store=store, key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="gone")
        ops = [(f["op"], f["topic"]) for f in hub.frames()]
        await broker.aclose()
    assert marker.prelude == b"event: resync\ndata:\n\n"
    assert ("end", marker.topic) in ops
