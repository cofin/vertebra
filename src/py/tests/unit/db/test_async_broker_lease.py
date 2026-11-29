"""Async drivers wait for a broker lease without blocking the event loop."""

import asyncio
import time
from typing import Any

import pytest

from vertebra._vertebra import LeaseBroker, PoolExhaustedError
from vertebra.db.driver._common import CommonDriverMixin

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
