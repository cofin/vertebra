"""Live Redis and Valkey runs of ``HubStreamBroker`` shared mode."""

import asyncio
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest

from tests.unit.agent._sse import HubCapture, reset_shared_relay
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
        await asyncio.gather(*reset_shared_relay(), return_exceptions=True)
        await first.aclose()
        await second.aclose()


@pytest.fixture
def prefix() -> str:
    """Return a key prefix unique to the test, so tests sharing one server never see each other's logs."""
    return f"live{time.monotonic_ns()}:"


async def _await_subscription(store: AsyncCacheStore, prefix: str, receive: Any) -> None:
    """Publish a probe on a ``relay:`` channel under ``prefix`` until ``receive()`` yields it.

    Args:
        store: Store used to publish the probe.
        prefix: Key prefix whose ``relay:*`` pattern the subscriber listens on.
        receive: Zero-argument coroutine function returning the subscriber's next ``(channel, payload)``.
    """
    probe = f"{prefix}relay:probe"
    async with asyncio.timeout(5):
        while True:
            await store.append_capped(f"{prefix}log:probe", b"p", maxlen=1, ttl=60, channel=probe)
            try:
                channel, _ = await asyncio.wait_for(receive(), 0.05)
            except TimeoutError:
                continue
            if channel == probe:
                return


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


async def _await_relay(hub: HubCapture, store: AsyncCacheStore, prefix: str) -> None:
    """Append probe entries to the ``rel:probe`` topic until one reaches the hub through the relay, then clear the capture.

    Args:
        hub: Capture recording hub control frames.
        store: Store on another connection used to append the probes.
        prefix: Key prefix of the broker under test.
    """
    async with asyncio.timeout(5):
        while True:
            await store.append_capped(
                f"{prefix}log:rel:probe",
                _encode_entry(_LogEntry("probe", "", 0, b"")),
                maxlen=1,
                ttl=60,
                channel=f"{prefix}relay:rel:probe",
            )
            await asyncio.sleep(0.05)
            if any(f["op"] == "event" and f["topic"] == "rel:probe" for f in hub.frames()):
                return


async def test_capped_log_round_trip_and_relay_listener(
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore], prefix: str
) -> None:
    """``append_capped`` trims and sequences the log and publishes ``seq LF entry`` to the relay subscribers."""
    writer, reader = shared_stores
    listener = reader.relay_listener(f"{prefix}relay:*")
    pending: asyncio.Future[tuple[str, bytes]] | None = None

    async def receive() -> tuple[str, bytes]:
        nonlocal pending
        if pending is None:
            pending = asyncio.ensure_future(anext(listener))
        item = await asyncio.shield(pending)
        pending = None
        return item

    await _await_subscription(writer, prefix, receive)
    for index in range(4):
        await writer.append_capped(f"{prefix}log:t", b"e%d" % index, maxlen=3, ttl=60, channel=f"{prefix}relay:t")
    async with asyncio.timeout(5):
        channel, payload = await receive()
        while channel != f"{prefix}relay:t":
            channel, payload = await receive()
    if pending is not None:
        pending.cancel()
    await listener.aclose()
    assert channel == f"{prefix}relay:t" and payload == b"1\ne0"
    assert await reader.read_capped(f"{prefix}log:t") == (4, [b"e1", b"e2", b"e3"])
    assert await writer.delete_capped(f"{prefix}log:t") is True
    assert await reader.read_capped(f"{prefix}log:t") == (0, [])


async def test_shared_publish_reaches_the_log_and_a_second_ingress_resumes_from_it(
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore], prefix: str
) -> None:
    """Events published on one ingress carry the server's sequence and replay on another ingress after a cursor."""
    first_store, second_store = shared_stores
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
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore], prefix: str
) -> None:
    """An entry appended through another connection reaches this hub through the live pattern subscription."""
    local_store, remote_store = shared_stores
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="rel", shared_store=local_store, key_prefix=prefix)
        await broker.attach_async("s")
        await _await_relay(hub, remote_store, prefix)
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
    shared_stores: tuple[AsyncCacheStore, AsyncCacheStore], prefix: str
) -> None:
    """A cursor the server's log no longer holds returns the exceeded frame on a stream that ends at once."""
    store, _ = shared_stores
    await store.append_capped(f"{prefix}log:exc:s", _encode_entry(_LogEntry("e9", "", 0, b"v")), maxlen=8, ttl=60)
    with HubCapture() as hub:
        broker = HubStreamBroker(namespace="exc", shared_store=store, key_prefix=prefix)
        marker = await broker.attach_async("s", replay="cursor", cursor="gone")
        ops = [(f["op"], f["topic"]) for f in hub.frames()]
        await broker.aclose()
    assert marker.prelude == b"event: resync\ndata:\n\n"
    assert marker.topic.startswith("exc:s~")
    assert ("end", marker.topic) in ops
