"""Async drivers wait for a broker lease without blocking the event loop."""

import asyncio
import time
from typing import Any, cast

import pytest

from vertebra._vertebra import InterfaceError, LeaseBroker, PoolExhaustedError
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.extensions.broker import AsyncBrokerLeaseSource, AsyncSHMBrokerTransport, BrokerConfig

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    """Run these tests on asyncio, the loop the native broker wake integrates with."""
    return "asyncio"


async def test_waiting_acquire_lets_the_lease_holder_release() -> None:
    """A task waiting for the only slot gets it once another task on the same loop releases it."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _Driver(object(), broker=broker)
    held = await driver._acquire_broker_lease_async()
    assert held is not None

    async def release_soon() -> None:
        await asyncio.sleep(0.05)
        broker.release(held.slot_index, held.generation)

    releaser = asyncio.create_task(release_soon())
    started = time.perf_counter()
    lease = await driver._acquire_broker_lease_async(timeout_ms=3000)
    await releaser
    assert lease is not None
    assert time.perf_counter() - started < 1.0


async def test_acquire_times_out_without_stalling_other_tasks() -> None:
    """With every slot held, the acquire raises ``PoolExhaustedError`` at its timeout while other tasks keep running."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _Driver(object(), broker=broker)
    assert await driver._acquire_broker_lease_async() is not None
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        for _ in range(5):
            await asyncio.sleep(0.01)
            ticks += 1

    ticker = asyncio.create_task(tick())
    started = time.perf_counter()
    with pytest.raises(PoolExhaustedError, match=r"within 0\.2s"):
        await driver._acquire_broker_lease_async(timeout_ms=200)
    elapsed = time.perf_counter() - started
    await ticker
    assert ticks == 5
    assert 0.15 < elapsed < 1.5


class _Driver(CommonDriverMixin[Any]):
    """Minimal driver exposing the shared lease helpers."""

    __slots__ = ()


async def test_async_transport_and_custom_async_source_checkout_and_reject_sync() -> None:
    """Async transports and AsyncBrokerLeaseSource acquire asynchronously and reject synchronous acquire."""
    transport = AsyncSHMBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    driver = _Driver(object(), broker=transport)
    with pytest.raises(InterfaceError, match="SyncSHMBrokerTransport"):
        driver._acquire_broker_lease()
    lease = await driver._acquire_broker_lease_async(timeout_ms=500)
    assert transport.metrics().active_leases == 1
    driver._release_pid_lease(lease)
    assert transport.metrics().active_leases == 0

    class _CustomAsyncLease:
        def __init__(self) -> None:
            self.released = 0

        def release_sync(self) -> None:
            self.released += 1

    class _CustomAsyncSource:
        def __init__(self) -> None:
            self.acquired: list[tuple[str | None, int | None]] = []

        async def acquire(
            self,
            *,
            bind_key: str | None = "default",
            worker_id: int | None = None,
        ) -> _CustomAsyncLease:
            self.acquired.append((bind_key, worker_id))
            return _CustomAsyncLease()

        async def quarantine(self, lease: Any) -> None:
            _ = lease

    source = _CustomAsyncSource()
    assert isinstance(source, AsyncBrokerLeaseSource)
    source_driver = _Driver(object(), broker=source)
    with pytest.raises(InterfaceError, match="SyncSHMBrokerTransport"):
        source_driver._acquire_broker_lease()
    custom_lease = await source_driver._acquire_broker_lease_async()
    assert len(source.acquired) == 1
    source_driver._release_pid_lease(custom_lease)
    assert custom_lease.released == 1

    class _BadAsyncBroker:
        async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> object:
            _ = (bind_key, worker_id)
            return object()

    with pytest.raises(TypeError, match=r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        _Driver(object(), broker=cast("Any", _BadAsyncBroker()))
