"""Unit tests for sync and async driver broker lease acquisition, attachment, and release."""

import asyncio
import gc
import threading
import time
import weakref
from typing import Any, cast

import pytest

from tests.unit.db.adapters.postgres._doubles.ports import (
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._vertebra import InterfaceError, LeaseBroker, PoolExhaustedError
from vertebra.db.adapters.postgres import PostgreSQLConfig, SyncPostgreSQLDriver
from vertebra.db.driver import BaseDatabaseConfig
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    AsyncBrokerTransport,
    BrokerConfig,
    SyncBrokerLeaseSource,
    SyncBrokerTransport,
)
from vertebra.utils.concurrency import checkpoint


class _LeaseTestConfig(BaseDatabaseConfig, frozen=True, gc=False):
    """Minimal database config struct for lease helper contract tests."""


class _LeaseTestDriver(CommonDriverMixin[_LeaseTestConfig]):
    """Minimal driver subclass exposing CommonDriverMixin lease helpers."""

    __slots__ = ("__weakref__",)


class _SelfReleasingLease:
    """Lease double exposing a synchronous release() method."""

    __slots__ = ("releases",)

    def __init__(self) -> None:
        self.releases = 0

    def release(self) -> None:
        self.releases += 1


class _RecordingLeaseSource:
    """Protocol-conforming SyncBrokerLeaseSource double recording acquire and quarantine calls."""

    def __init__(self, *, fail_acquire: bool = False, lease: Any = None) -> None:
        self.fail_acquire = fail_acquire
        self.lease = lease if lease is not None else _SelfReleasingLease()
        self.acquired: list[tuple[str | None, int | None]] = []
        self.quarantined: list[Any] = []

    def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> Any:
        self.acquired.append((bind_key, worker_id))
        if self.fail_acquire:
            return None
        return self.lease

    def quarantine(self, lease: Any) -> None:
        self.quarantined.append(lease)


class _RecordingLeaseClient:
    """Native client double recording attach_lease calls."""

    def __init__(self) -> None:
        self.attached: list[Any] = []

    def attach_lease(self, releaser: Any) -> None:
        self.attached.append(releaser)


def _direct_and_arg_referents(obj: Any) -> list[Any]:
    """Return direct gc referents and elements of any referent tuples."""
    referents = gc.get_referents(obj)
    expanded: list[Any] = list(referents)
    for item in referents:
        if isinstance(item, tuple):
            expanded.extend(item)
    return expanded


@pytest.mark.parametrize("shape", ["native_broker", "sync_transport", "self_releasing"])
def test_driver_releases_broker_lease_for_each_broker_shape(shape: str) -> None:
    """Public driver checkout and commit acquire and release one lease for every typed broker shape."""
    cfg = PostgreSQLConfig(dsn="postgresql://localhost/test")
    pool = FakeSyncPostgresPool(FakePostgresCluster())
    if shape == "native_broker":
        broker = LeaseBroker(pool_size=1, max_overflow=0)
        driver = SyncPostgreSQLDriver(cfg, pool=pool, broker=broker)
        try:
            driver.begin()
            assert broker.stats().active_leases == 1
            driver.commit()
            assert broker.stats().active_leases == 0
            assert broker.stats().total_released == 1
        finally:
            driver.close()
    elif shape == "sync_transport":
        transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
        driver = SyncPostgreSQLDriver(cfg, pool=pool, broker=transport)
        try:
            driver.begin()
            assert transport.metrics().active_leases == 1
            driver.commit()
            assert transport.metrics().active_leases == 0
            assert transport.metrics().total_released == 1
        finally:
            driver.close()
    else:
        self_lease = _SelfReleasingLease()
        source = _RecordingLeaseSource(lease=self_lease)
        assert isinstance(source, SyncBrokerLeaseSource)
        driver = SyncPostgreSQLDriver(cfg, pool=pool, broker=source)
        try:
            driver.begin()
            assert len(source.acquired) == 1
            assert self_lease.releases == 0
            driver.commit()
            assert self_lease.releases == 1
        finally:
            driver.close()


def test_lease_releaser_holds_no_driver_reference() -> None:
    """_lease_releaser references only the broker and lease, allowing driver collection."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=broker)
    client = _RecordingLeaseClient()
    assert driver._attach_checkout_lease(client) is True
    assert len(client.attached) == 1
    assert broker.stats().active_leases == 1
    releaser = client.attached[0]

    referents = _direct_and_arg_referents(releaser)
    assert any(ref is broker for ref in referents)
    assert all(ref is not driver for ref in referents)

    driver_ref = weakref.ref(driver)
    del driver
    gc.collect()
    assert driver_ref() is None

    releaser()
    assert broker.stats().active_leases == 0
    assert broker.stats().total_released == 1


@pytest.mark.parametrize(
    ("broker_mode", "expected_attached"),
    [
        ("none", False),
        ("native", True),
        ("sync_source", True),
    ],
)
def test_attach_checkout_lease_behavior(broker_mode: str, expected_attached: bool) -> None:
    """_attach_checkout_lease attaches a callable on granted acquire and skips when no broker is attached."""
    client = _RecordingLeaseClient()
    if broker_mode == "none":
        driver = _LeaseTestDriver(_LeaseTestConfig(), broker=None)
        assert driver._attach_checkout_lease(client, timeout_ms=250) is expected_attached
        assert client.attached == []
    elif broker_mode == "native":
        native = LeaseBroker(pool_size=1, max_overflow=0)
        driver = _LeaseTestDriver(_LeaseTestConfig(), broker=native)
        assert driver._attach_checkout_lease(client, timeout_ms=250) is expected_attached
        assert native.stats().active_leases == 1
        assert len(client.attached) == 1
        assert callable(client.attached[0])
        client.attached[0]()
        assert native.stats().active_leases == 0
    else:
        self_lease = _SelfReleasingLease()
        source = _RecordingLeaseSource(lease=self_lease)
        driver = _LeaseTestDriver(_LeaseTestConfig(), broker=source)
        assert driver._attach_checkout_lease(client, timeout_ms=250) is expected_attached
        assert len(source.acquired) == 1
        assert len(client.attached) == 1
        client.attached[0]()
        assert self_lease.releases == 1


def test_attach_checkout_lease_raises_when_the_broker_refuses() -> None:
    """A refused checkout lease raises ``PoolExhaustedError`` and attaches nothing."""
    client = _RecordingLeaseClient()
    source = _RecordingLeaseSource(fail_acquire=True)
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=source)

    with pytest.raises(PoolExhaustedError, match=r"within 0\.25s"):
        driver._attach_checkout_lease(client, timeout_ms=250)

    assert len(source.acquired) == 1
    assert client.attached == []


def test_lease_wait_defaults_to_thirty_seconds_without_an_acquire_timeout() -> None:
    """A config without ``acquire_timeout`` waits 30 seconds for a lease, matching the native pools."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=broker)

    assert driver._lease_timeout_ms() == 30_000


async def test_pid_lease_helpers_return_none_without_a_broker() -> None:
    driver = _LeaseTestDriver(_LeaseTestConfig())
    assert driver._acquire_pid_lease() is None
    assert await driver._acquire_pid_lease_async() is None
    driver._release_pid_lease(None)


def test_release_pid_lease_releases_native_broker_slot() -> None:
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=broker)
    lease = driver._acquire_pid_lease()
    assert broker.stats().active_leases == 1
    driver._release_pid_lease(lease)
    assert broker.stats().active_leases == 0
    driver._release_pid_lease(lease)
    assert broker.stats().total_released == 1


@pytest.mark.parametrize(
    ("exc_type", "propagates"), [(RuntimeError, False), (OSError, False), (InterfaceError, False), (ValueError, True)]
)
def test_release_pid_lease_suppression_is_narrow(exc_type: type[Exception], *, propagates: bool) -> None:
    class FailingLease(_SelfReleasingLease):
        def release(self) -> None:
            super().release()
            raise exc_type("failed to release lease")

    source = _RecordingLeaseSource(lease=FailingLease())
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=source)
    lease = driver._acquire_pid_lease()
    if propagates:
        with pytest.raises(exc_type, match="failed to release lease"):
            driver._release_pid_lease(lease)
    else:
        driver._release_pid_lease(lease)
    assert lease.releases == 1


def test_acquire_broker_lease_supports_native_transport_and_custom_source() -> None:
    """_acquire_broker_lease works with LeaseBroker, SyncBrokerTransport, and SyncBrokerLeaseSource."""
    native = LeaseBroker(pool_size=1, max_overflow=0)
    native_driver = _LeaseTestDriver(_LeaseTestConfig(), broker=native)
    grant = native_driver._acquire_broker_lease(timeout_ms=125)
    assert grant is not None
    assert native.stats().active_leases == 1
    native_driver._release_pid_lease(grant)
    assert native.stats().active_leases == 0

    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    transport_driver = _LeaseTestDriver(_LeaseTestConfig(), broker=transport)
    sync_lease = transport_driver._acquire_broker_lease(timeout_ms=125)
    assert transport.metrics().active_leases == 1
    transport_driver._release_pid_lease(sync_lease)
    assert transport.metrics().active_leases == 0

    self_lease = _SelfReleasingLease()
    source = _RecordingLeaseSource(lease=self_lease)
    source_driver = _LeaseTestDriver(_LeaseTestConfig(), broker=source)
    acquired = source_driver._acquire_broker_lease(timeout_ms=125)
    assert acquired is self_lease
    assert len(source.acquired) == 1
    source_driver._release_pid_lease(acquired)
    assert self_lease.releases == 1


def test_driver_rejects_non_conforming_broker_without_quarantine() -> None:
    """CommonDriverMixin rejects duck-typed brokers lacking quarantine() with TypeError."""

    class _AcquireReleaseOnlyBroker:
        def acquire(self, pid: int, timeout_ms: int = 5000) -> object:
            _ = (pid, timeout_ms)
            return object()

        def release(self, slot_index: int, generation: int) -> None:
            _ = (slot_index, generation)

    with pytest.raises(TypeError, match=r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        _LeaseTestDriver(_LeaseTestConfig(), broker=cast("Any", _AcquireReleaseOnlyBroker()))
    with pytest.raises(TypeError, match=r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        _LeaseTestDriver(_LeaseTestConfig(), broker=cast("Any", object()))

    async_transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    async_driver = _LeaseTestDriver(_LeaseTestConfig(), broker=async_transport)
    assert async_driver.broker is async_transport


class _Driver(CommonDriverMixin[Any]):
    """Minimal driver exposing the shared lease helpers."""

    __slots__ = ()


async def test_waiting_acquire_lets_the_lease_holder_release() -> None:
    """A task waiting for the only slot gets it once another task on the same loop releases it."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    driver = _Driver(object(), broker=broker)
    held = await driver._acquire_broker_lease_async()
    assert held is not None

    async def release_soon() -> None:
        await asyncio.sleep(0)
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


async def test_async_transport_and_custom_async_source_checkout_and_reject_sync() -> None:
    """Async transports and AsyncBrokerLeaseSource acquire asynchronously and reject synchronous acquire."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    driver = _Driver(object(), broker=transport)
    with pytest.raises(InterfaceError, match="SyncBrokerTransport"):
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
    with pytest.raises(InterfaceError, match="SyncBrokerTransport"):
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


async def test_acquire_broker_lease_async_offloads_sync_broker_without_blocking_loop() -> None:
    """Sync broker acquire in `_acquire_broker_lease_async` runs off-loop so concurrent tasks keep ticking."""
    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    entered = asyncio.Event()
    release = threading.Event()
    acquire_threads: list[int] = []

    class _BlockingSyncSource:
        def __init__(self) -> None:
            self.lease = _SelfReleasingLease()

        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> _SelfReleasingLease:
            _ = (bind_key, worker_id)
            acquire_threads.append(threading.get_ident())
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(timeout=5.0)
            return self.lease

        def quarantine(self, lease: Any) -> None:
            _ = lease

    source = _BlockingSyncSource()
    driver = _LeaseTestDriver(_LeaseTestConfig(), broker=source)
    ticks = 0

    async def ticker() -> None:
        nonlocal ticks
        try:
            await asyncio.wait_for(entered.wait(), timeout=5.0)
            for _ in range(4):
                await checkpoint()
                ticks += 1
        finally:
            release.set()

    acquire_task = asyncio.create_task(driver._acquire_broker_lease_async(timeout_ms=1000))
    tick_task = asyncio.create_task(ticker())
    try:
        lease = await asyncio.wait_for(acquire_task, timeout=5.0)
        await tick_task
    finally:
        release.set()
    assert lease is source.lease
    assert ticks == 4
    assert acquire_threads and acquire_threads[0] != loop_thread
    driver._release_pid_lease(lease)
    assert source.lease.releases == 1
