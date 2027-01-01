"""Tests for cross-process shared-memory connection broker."""

import asyncio
import contextlib
import gc
import inspect
import multiprocessing as mp
import os
import sys
import tempfile
import threading
import time
import traceback
import warnings
import weakref
from multiprocessing.synchronize import Barrier, Event
from typing import Any, cast

import pytest

from tests._support import assert_conforms_protocol
from tests._support.broker import (
    AsyncRecordingBroker,
    BlockingSyncLeaseSource,
    CancelBrokerDouble,
    EventLoopAsyncBroker,
    FakeRedisStreamClient,
    InMemoryAsyncNotificationSource,
    NoQuarantineBroker,
    RecordingBroker,
    StatefulAsyncQueueStore,
)
from tests.unit.db.adapters.postgres._doubles.ports import FakeAsyncPostgresPool, FakePostgresCluster
from tests.unit.shm_test_support import shm_exists, unique_shm_name
from vertebra._testing import advance_lease_broker_clock_ms
from vertebra._vertebra import BrokerAttachClient, BrokerAttachServer, LeaseBroker, StatementCache
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, PostgreSQLConfig
from vertebra.db.driver import InterfaceError
from vertebra.db.driver.capabilities import AsyncNotificationSource, AsyncQueueStore
from vertebra.extensions.alchemy import broker as alchemy_broker
from vertebra.extensions.alchemy.broker import AsyncSessionBroker, SyncSessionBroker
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    AsyncBrokerTransport,
    BrokerAttachError,
    BrokerConfig,
    BrokerHost,
    BrokerSegmentInUseError,
    LeaseQuarantinedError,
    SyncBrokerLeaseSource,
    SyncBrokerTransport,
)
from vertebra.extensions.broker import transport as transport_mod
from vertebra.framework.queues.backends.resp import AsyncRESPStreamClient
from vertebra.utils.module_loader import import_optional


def _worker_contention_loop(name: str, iterations: int, start_barrier: Barrier) -> None:
    """Worker process contending for connection leases from a shared named broker.

    Args:
        name: Name of the POSIX shared-memory segment.
        iterations: Number of acquire-release cycles to perform.
        start_barrier: Barrier synchronizing worker start for contention.
    """
    broker = LeaseBroker.open_named(name, pool_size=3, max_overflow=1)
    pid = os.getpid()
    start_barrier.wait()
    for _ in range(iterations):
        grant = broker.acquire(worker_pid=pid, ttl_ns=0, timeout_ms=2000, bind_key_hash=0)
        if grant is not None:
            broker.release(grant.slot_index, grant.generation)


def _worker_hold_and_pause(
    name: str,
    ready_event: Event,
    stop_event: Event,
) -> None:
    """Worker process acquiring leases and pausing until killed.

    Args:
        name: Name of the POSIX shared-memory segment.
        ready_event: Event to notify parent when leases are held.
        stop_event: Event waited on until parent terminates the worker.
    """
    broker = LeaseBroker.open_named(name, pool_size=4, max_overflow=2)
    pid = os.getpid()
    g1 = broker.acquire(worker_pid=pid, ttl_ns=0, timeout_ms=2000, bind_key_hash=0)
    g2 = broker.acquire(worker_pid=pid, ttl_ns=0, timeout_ms=2000, bind_key_hash=0)
    if g1 is not None and g2 is not None:
        ready_event.set()
        stop_event.wait()


def _worker_hold_and_release_named(
    name: str,
    ready_event: Event,
    release_event: Event,
) -> None:
    """Acquire the sole lease in a named SHM broker and release it once signaled."""
    broker = LeaseBroker.open_named(name, pool_size=1, max_overflow=0)
    grant = broker.acquire(worker_pid=os.getpid(), ttl_ns=0, timeout_ms=2000, bind_key_hash=0)
    assert grant is not None
    ready_event.set()
    release_event.wait(timeout=10.0)
    assert broker.release(grant.slot_index, grant.generation) is True


def test_native_lease_broker_named_cross_process_cap() -> None:
    """Verify cross-process lease contention adheres to pool_size and max_overflow."""
    name = unique_shm_name("ctn")
    broker = LeaseBroker.create_named(name, pool_size=3, max_overflow=1)
    ctx = mp.get_context("spawn")
    start_barrier = ctx.Barrier(4)

    workers = [ctx.Process(target=_worker_contention_loop, args=(name, 40, start_barrier)) for _ in range(4)]
    for w in workers:
        w.start()
    for w in workers:
        w.join(timeout=30)
        assert w.exitcode == 0

    stats = broker.stats()
    assert stats.total_acquired >= 160
    assert stats.active_leases == 0


def test_native_lease_broker_sigkill_worker_reclamation() -> None:
    """Verify child worker crash reclamation recovers slots and resets active lease gauge."""
    name = unique_shm_name("kill")
    broker = LeaseBroker.create_named(name, pool_size=4, max_overflow=2)
    ctx = mp.get_context("spawn")

    ready_event = ctx.Event()
    stop_event = ctx.Event()
    proc = ctx.Process(target=_worker_hold_and_pause, args=(name, ready_event, stop_event))
    proc.start()

    assert ready_event.wait(timeout=10)

    stats = broker.stats()
    assert stats.active_leases == 2

    assert proc.pid is not None
    proc.kill()
    proc.join(timeout=10)

    reclaimed = broker.reclaim_worker(proc.pid)
    assert reclaimed == 2
    assert broker.stats().active_leases == 0


def test_native_lease_broker_from_env_fd_inheritance(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify from_env handles unset environment variables and from_fd attaches via shm_fd."""
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_FD", raising=False)
    monkeypatch.delenv("VERTEBRA_BROKER_SHM_SIZE", raising=False)
    assert LeaseBroker.from_env() is None

    broker = LeaseBroker(pool_size=4, max_overflow=2)
    assert broker.pool_size == 4
    assert broker.max_overflow == 2
    assert broker.total_capacity == 6
    assert broker.shm_fd is not None

    attached = LeaseBroker.from_fd(broker.shm_fd, broker.shm_size)
    assert attached.pool_size == 4
    assert attached.max_overflow == 2
    assert attached.total_capacity == 6
    grant = attached.try_acquire(worker_pid=os.getpid())
    assert grant is not None
    assert broker.stats().active_leases == 1
    assert attached.release(grant.slot_index, grant.generation) is True
    assert broker.stats().active_leases == 0


@pytest.mark.parametrize("bad_handle", [-1, -2, -99])
def test_broker_attach_close_handle_and_from_fd_reject_invalid_handles(bad_handle: int) -> None:
    """Verify close_handle, LeaseBroker.from_fd, and BrokerAttachServer reject invalid handles."""
    with pytest.raises(OSError):
        BrokerAttachClient.close_handle(bad_handle)
    with pytest.raises(OSError):
        LeaseBroker.from_fd(bad_handle)
    with tempfile.TemporaryDirectory(prefix="vtb-bad-handle-") as raw_dir:
        if sys.platform != "win32":
            os.chmod(raw_dir, 0o700)
        sock_path = os.path.join(raw_dir, "broker.sock")
        with pytest.raises((OSError, RuntimeError)):
            BrokerAttachServer(sock_path, b"test-token-placeholder", bad_handle, 0)


def test_broker_attach_close_handle_rejects_reserved_stdio_handles() -> None:
    """Verify close_handle rejects 0 on all platforms and 1/2 on POSIX without closing stdio."""
    reserved_handles = (0, 1, 2) if sys.platform != "win32" else (0,)
    for reserved_handle in reserved_handles:
        with pytest.raises(OSError):
            BrokerAttachClient.close_handle(reserved_handle)


def test_broker_attach_close_handle_closes_duplicated_handle() -> None:
    """Verify BrokerAttachClient.attach returns a handle that attaches via from_fd and closes once."""
    broker = LeaseBroker(pool_size=2, max_overflow=0)
    assert broker.shm_fd is not None
    with tempfile.TemporaryDirectory(prefix="vtb-attach-") as raw_dir:
        if sys.platform != "win32":
            os.chmod(raw_dir, 0o700)
        sock_path = os.path.join(raw_dir, "broker.sock")
        secret = b"test-token-placeholder"
        server = BrokerAttachServer(sock_path, secret, broker.shm_fd, broker.shm_size)
        server.start()
        try:
            handle, shm_size = BrokerAttachClient.attach(sock_path, secret, timeout_ms=2000)
            attached = LeaseBroker.from_fd(handle, shm_size)
            grant = attached.try_acquire(worker_pid=os.getpid())
            assert grant is not None
            assert broker.stats().active_leases == 1
            assert attached.release(grant.slot_index, grant.generation) is True
        finally:
            server.stop()
        BrokerAttachClient.close_handle(handle)
        with pytest.raises(OSError):
            BrokerAttachClient.close_handle(handle)


def test_open_or_create_named_broker_and_statement_cache() -> None:
    """Verify open_or_create_named reports created status, owner_pid, and clean unlink."""
    broker_name = unique_shm_name("ooc-b")
    cache_name = unique_shm_name("ooc-s")

    broker1, created1 = LeaseBroker.open_or_create_named(broker_name, pool_size=3, max_overflow=1, stmt_capacity=16)
    assert created1 is True
    assert broker1.owner_pid == os.getpid()

    broker2, created2 = LeaseBroker.open_or_create_named(broker_name, pool_size=3, max_overflow=1, stmt_capacity=16)
    assert created2 is False
    assert broker2.owner_pid == os.getpid()
    assert broker1.unlink() is True
    del broker1
    del broker2
    gc.collect()
    assert not shm_exists(broker_name)

    sc1, sc_created1 = StatementCache.open_or_create_named(cache_name, capacity=16)
    assert sc_created1 is True
    assert sc1.owner_pid == os.getpid()
    sc2, sc_created2 = StatementCache.open_or_create_named(cache_name, capacity=16)
    assert sc_created2 is False
    assert sc2.owner_pid == os.getpid()
    assert sc1.unlink() is True
    del sc1
    del sc2
    gc.collect()
    assert not shm_exists(cache_name)


@pytest.mark.parametrize("case", ["enoent", "capacity_mismatch", "worker_missing_name"])
def test_worker_role_attach_failures_raise_without_fallback(case: str) -> None:
    """Verify worker role never falls back to create_named and raises typed attach errors."""
    if case == "worker_missing_name":
        with pytest.raises(BrokerAttachError):
            SyncBrokerTransport(BrokerConfig(role="worker"))
        return

    name = unique_shm_name("werr")

    if case == "enoent":
        with pytest.raises(BrokerAttachError):
            SyncBrokerTransport(BrokerConfig(shm_name=name, role="worker"))
        assert not shm_exists(name)
        return

    owner = SyncBrokerTransport(
        BrokerConfig(pool_size=2, max_overflow=0, statement_cache_capacity=16, shm_name=name, role="owner")
    )
    try:
        with pytest.raises(BrokerSegmentInUseError) as exc_info:
            SyncBrokerTransport(
                BrokerConfig(pool_size=6, max_overflow=2, statement_cache_capacity=16, shm_name=name, role="worker")
            )
        assert exc_info.value.segment_name == name
        assert exc_info.value.owner_pid == os.getpid()
    finally:
        owner.unlink()


def test_owner_and_worker_roles_share_pool_capacity() -> None:
    """Verify owner and worker role transports share a single underlying LeaseBroker capacity."""
    name = unique_shm_name("role")
    owner = SyncBrokerTransport(
        BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50, shm_name=name, role="owner")
    )
    worker = SyncBrokerTransport(
        BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50, shm_name=name, role="worker")
    )
    try:
        assert owner.created is True
        assert worker.created is False
        assert worker.owner_pid == os.getpid()
        with owner.acquire(worker_id=1), worker.acquire(worker_id=2), pytest.raises(TimeoutError):
            worker.acquire(worker_id=3, timeout_ms=20)
        assert owner.metrics().active_leases == 0
    finally:
        owner.unlink()


def test_size_one_quarantine_blocks_until_disposal_and_release_raises() -> None:
    """Verify quarantining a slot blocks reuse until disposed and rejecting direct release."""
    broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    part_id = broker.register_partition(0xABCDEF01, 1, 0)
    grant = broker.acquire_in(part_id, worker_pid=51001, ttl_ns=0, timeout_ms=50, bind_key_hash=0)
    assert grant is not None

    broker.quarantine(grant.slot_index, grant.generation)
    assert broker.quarantined_count() == 1
    stats = broker.stats()
    assert stats.quarantined == 1
    assert stats.total_quarantined == 1
    assert broker.try_acquire_in(part_id, worker_pid=51002, ttl_ns=0, bind_key_hash=0) is None

    with pytest.raises(LeaseQuarantinedError):
        broker.release(grant.slot_index, grant.generation)

    broker.dispose_quarantined(grant.slot_index, grant.generation)
    assert broker.quarantined_count() == 0
    assert broker.stats().total_disposed == 1

    reused = broker.try_acquire_in(part_id, worker_pid=51002, ttl_ns=0, bind_key_hash=0)
    assert reused is not None
    assert broker.release(reused.slot_index, reused.generation) is True


def test_reclaim_worker_leases_isolates_dead_pid_without_disturbing_live_worker() -> None:
    """Verify reclaim_worker_leases quarantines only dead_pid slots and bumps generations."""
    broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    dead_grant = broker.try_acquire(worker_pid=62001, ttl_ns=0, bind_key_hash=0)
    live_grant = broker.try_acquire(worker_pid=62002, ttl_ns=0, bind_key_hash=0)
    assert dead_grant is not None and live_grant is not None

    reclaimed = broker.reclaim_worker_leases(62001)
    assert len(reclaimed) == 1
    assert reclaimed[0].slot_index == dead_grant.slot_index
    assert reclaimed[0].generation == dead_grant.generation + 1
    assert broker.quarantined_count() == 1
    assert broker.try_acquire(worker_pid=62003, ttl_ns=0, bind_key_hash=0) is None

    broker.dispose_quarantined(reclaimed[0].slot_index, reclaimed[0].generation)
    assert broker.quarantined_count() == 0
    assert broker.release(live_grant.slot_index, live_grant.generation) is True
    assert broker.stats().active_leases == 0


def test_alchemy_broker_uses_shared_lease_source_protocols() -> None:
    """Verify shared lease source protocols are imported by alchemy.broker."""
    assert alchemy_broker.SyncBrokerLeaseSource is SyncBrokerLeaseSource
    assert alchemy_broker.AsyncBrokerLeaseSource is AsyncBrokerLeaseSource


class _MinimalSyncLease:
    def __init__(self, key: str) -> None:
        self.lease_id = key
        self.released = False

    def release(self) -> None:
        self.released = True


class _MinimalSyncLeaseSource:
    def __init__(self) -> None:
        self.leases: list[_MinimalSyncLease] = []
        self.quarantined: list[Any] = []

    def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> _MinimalSyncLease:
        _ = (bind_key, worker_id)
        lease = _MinimalSyncLease(f"min-sync-{len(self.leases)}")
        self.leases.append(lease)
        return lease

    def quarantine(self, lease: Any) -> None:
        self.quarantined.append(lease)


class _MinimalAsyncLease:
    def __init__(self, key: str) -> None:
        self.lease_id = key
        self.released = False

    async def release(self) -> None:
        self.released = True


class _MinimalAsyncLeaseSource:
    def __init__(self) -> None:
        self.leases: list[_MinimalAsyncLease] = []
        self.quarantined: list[Any] = []

    async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> _MinimalAsyncLease:
        _ = (bind_key, worker_id)
        lease = _MinimalAsyncLease(f"min-async-{len(self.leases)}")
        self.leases.append(lease)
        return lease

    async def quarantine(self, lease: Any) -> None:
        self.quarantined.append(lease)


@pytest.mark.parametrize("use_minimal_source", [False, True])
def test_sync_session_broker_transport_delegation_and_non_underflow(use_minimal_source: bool) -> None:
    """Verify SyncSessionBroker delegates acquire/release/in_use without underflowing or requiring transport.release."""
    if use_minimal_source:
        source = _MinimalSyncLeaseSource()
        assert isinstance(source, SyncBrokerLeaseSource)
        broker = SyncSessionBroker(transport=source, capacity=2)
        assert broker.in_use == 0
        assert broker.acquire() is True
        assert broker.in_use == 1
        broker.release()
        assert source.leases[0].released is True
        assert broker.in_use == 0
        broker.release()
        assert broker.in_use == 0

        lease = broker.acquire_lease()
        assert broker.in_use == 1
        assert broker.release_lease(lease) is True
        assert lease.released is True
        assert broker.in_use == 0
        return

    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    broker = SyncSessionBroker(transport=transport, capacity=1)
    assert broker.in_use == 0
    assert broker.acquire() is True
    assert transport.metrics().active_leases == 1
    assert broker.in_use == 1
    assert broker.acquire(timeout=0.01) is False
    assert broker.in_use == 1
    broker.release()
    assert transport.metrics().active_leases == 0
    assert broker.in_use == 0
    broker.release()
    assert transport.metrics().active_leases == 0
    assert broker.in_use == 0


@pytest.mark.parametrize("use_minimal_source", [False, True])
async def test_async_session_broker_transport_delegation_and_sync_hook_error(use_minimal_source: bool) -> None:
    """Verify AsyncSessionBroker delegates async acquire/release/in_use and rejects sync pool hooks."""
    if use_minimal_source:
        source = _MinimalAsyncLeaseSource()
        assert isinstance(source, AsyncBrokerLeaseSource)
        broker = AsyncSessionBroker(transport=source, capacity=2)
        assert broker.in_use == 0
        assert await broker.acquire() is True
        assert broker.in_use == 1
        await broker.release()
        assert source.leases[0].released is True
        assert broker.in_use == 0
        await broker.release()
        assert broker.in_use == 0

        lease = await broker.acquire_lease()
        assert broker.in_use == 1
        assert await broker.release_lease(lease) is True
        assert lease.released is True
        assert broker.in_use == 0
    else:
        transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
        broker = AsyncSessionBroker(transport=transport, capacity=1)
        assert broker.in_use == 0
        assert await broker.acquire() is True
        assert transport.metrics().active_leases == 1
        assert broker.in_use == 1
        assert await broker.acquire(timeout=0.01) is False
        assert broker.in_use == 1
        await broker.release()
        assert transport.metrics().active_leases == 0
        assert broker.in_use == 0
        await broker.release()
        assert transport.metrics().active_leases == 0
        assert broker.in_use == 0

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with pytest.raises(InterfaceError, match="AsyncSessionBroker.*SyncSessionBroker"):
            broker.on_checkout(object())
        with pytest.raises(InterfaceError, match="AsyncSessionBroker.*SyncSessionBroker"):
            broker.on_checkin(object())

    runtime_warnings = [w for w in caught if issubclass(w.category, RuntimeWarning)]
    assert runtime_warnings == []


def test_sync_session_broker_single_index_checkout_and_checkin() -> None:
    """Verify on_checkout indexes each lease once in _active_leases and on_checkin clears both maps."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    broker = SyncSessionBroker(transport=transport, capacity=2)
    conn = object()

    broker.on_checkout(conn)
    assert len(broker._active_leases) == 1
    assert len(broker._conn_leases) == 1
    assert id(conn) in broker._conn_leases
    assert transport.metrics().active_leases == 1

    broker.on_checkin(conn)
    assert broker._active_leases == {}
    assert broker._conn_leases == {}
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_released == 1


async def test_session_broker_attach_and_acquire_avoid_placeholder_compile_and_signature_inspection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify attach_to_engine never compiles placeholder SQL and acquire_lease avoids inspect.signature."""
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    compile_calls = 0

    def _fail_if_called(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal compile_calls
        compile_calls += 1
        raise AssertionError("get_or_compile_statement must not be invoked by attach_to_engine")

    monkeypatch.setattr(sync_transport, "get_or_compile_statement", _fail_if_called)

    sync_broker = SyncSessionBroker(transport=sync_transport, capacity=2)

    sa_mod = import_optional("sqlalchemy")
    if sa_mod is not None:
        engine = sa_mod.create_engine("sqlite:///:memory:")
        try:
            sync_broker.attach_to_engine(engine)
            with engine.connect() as conn:
                assert conn.execute(sa_mod.text("SELECT 1")).scalar() == 1
        finally:
            engine.dispose()
    assert compile_calls == 0

    def _forbid_signature(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("inspect.signature must not be called during lease acquisition")

    monkeypatch.setattr(inspect, "signature", _forbid_signature)

    sync_lease = sync_broker.acquire_lease()
    assert sync_broker.release_lease(sync_lease) is True

    async_broker = AsyncSessionBroker(
        transport=AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0)),
        capacity=2,
    )
    async_lease = await async_broker.acquire_lease()
    assert await async_broker.release_lease(async_lease) is True


async def test_async_driver_releases_async_broker_transport_lease_without_warnings() -> None:
    """Verify an async driver releases AsyncBrokerTransport leases cleanly on query and transaction end."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    driver = AsyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost/test"),
        pool=FakeAsyncPostgresPool(FakePostgresCluster()),
        broker=transport,
    )
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            assert await driver.select_value("SELECT 1") == 1
            assert transport.metrics().active_leases == 0
            assert transport.metrics().total_released == 1

            await driver.begin()
            assert transport.metrics().active_leases == 1
            await driver.commit()
            assert transport.metrics().active_leases == 0
            assert transport.metrics().total_released == 2
        assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
    finally:
        await driver.close()


def test_session_brokers_reject_non_conforming_transport_without_quarantine() -> None:
    """Verify SyncSessionBroker and AsyncSessionBroker reject transports missing quarantine()."""
    bad_transport: Any = NoQuarantineBroker()
    assert not isinstance(bad_transport, SyncBrokerLeaseSource)
    assert not isinstance(bad_transport, AsyncBrokerLeaseSource)
    with pytest.raises(TypeError, match="SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        SyncSessionBroker(transport=bad_transport)
    with pytest.raises(TypeError, match="SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        AsyncSessionBroker(transport=bad_transport)
    with pytest.raises(TypeError, match="SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"):
        SyncSessionBroker(transport=cast("Any", object()))


def test_support_broker_and_queue_doubles_conform_to_protocols() -> None:
    """Verify shared broker and queue doubles conform to public Vertebra protocols."""
    assert_conforms_protocol(RecordingBroker(), SyncBrokerLeaseSource)
    assert_conforms_protocol(BlockingSyncLeaseSource(), SyncBrokerLeaseSource)
    assert_conforms_protocol(AsyncRecordingBroker(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(CancelBrokerDouble(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(EventLoopAsyncBroker(), AsyncBrokerLeaseSource)
    assert_conforms_protocol(FakeRedisStreamClient(), AsyncRESPStreamClient)
    assert_conforms_protocol(InMemoryAsyncNotificationSource(), AsyncNotificationSource)
    assert_conforms_protocol(StatefulAsyncQueueStore(), AsyncQueueStore)


async def test_async_broker_release_bypasses_sync_pool_waiters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify AsyncBrokerTransport.release executes inline without queuing behind SyncPool waiters."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    lease = await transport.acquire(worker_id=1)
    assert transport.metrics().active_leases == 1

    class _ForbidSyncPool:
        @classmethod
        def default(cls) -> "_ForbidSyncPool":
            raise AssertionError("release() must not queue behind SyncPool.default()")

    monkeypatch.setattr(transport_mod, "SyncPool", _ForbidSyncPool)
    assert await transport.release(lease.lease_id) is True
    assert transport.metrics().active_leases == 0


async def test_async_broker_c128_contention_bypasses_sync_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify c=128 concurrent async acquires over 10 slots complete without SyncPool submissions."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=10, max_overflow=0, acquire_timeout_ms=5000))

    class _ForbidSyncPool:
        @classmethod
        def default(cls) -> "_ForbidSyncPool":
            raise AssertionError("acquire() must not submit contended waits to SyncPool.default()")

    monkeypatch.setattr(transport_mod, "SyncPool", _ForbidSyncPool)

    completed = 0

    async def _worker(idx: int) -> None:
        nonlocal completed
        lease = await transport.acquire(worker_id=idx + 1, timeout_ms=5000)
        try:
            await asyncio.sleep(0.001)
            completed += 1
        finally:
            assert await transport.release(lease.lease_id) is True

    await asyncio.gather(*(_worker(i) for i in range(128)))
    assert completed == 128
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_acquired == 128
    assert transport.metrics().total_released == 128


async def _wait_until_waiters_queued(
    transport: AsyncBrokerTransport,
    expected: int,
    *,
    partition: int | None = None,
    timeout: float = 2.0,
) -> None:
    """Yield until at least expected broker waiters are queued on the active loop."""
    loop = asyncio.get_running_loop()
    deadline = time.monotonic() + timeout
    while True:
        with transport._waiter_lock:
            loop_queues = transport._waiter_queues.get(loop)
            queue = loop_queues.get(partition) if loop_queues is not None else None
            ready = (
                queue is not None
                and len(queue.waiters) >= expected
                and (queue.watcher_task is not None or not queue.watcher_active)
            )
            actual = len(queue.waiters) if queue is not None else 0
        if ready:
            await asyncio.sleep(0)
            return
        if time.monotonic() >= deadline:
            msg = f"timed out waiting for {expected} broker waiters (observed {actual})"
            raise TimeoutError(msg)
        await asyncio.sleep(0)


async def test_async_broker_leader_cancel_promotes_follower() -> None:
    """Verify cancelling the oldest waiter still wakes remaining followers on remote/native release."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    held = await transport.acquire(worker_id=1)

    first_waiter = asyncio.create_task(transport.acquire(worker_id=2, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 1)

    completed: list[int] = []

    async def _follower(idx: int) -> None:
        lease = await transport.acquire(worker_id=3 + idx, timeout_ms=2000)
        try:
            completed.append(idx)
        finally:
            assert transport._native.release(lease.slot_index, lease.generation) is True

    followers = [asyncio.create_task(_follower(idx)) for idx in range(10)]
    await _wait_until_waiters_queued(transport, 11)

    first_waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first_waiter

    assert transport._native.release(held.slot_index, held.generation) is True

    await asyncio.wait_for(asyncio.gather(*followers), timeout=2.0)
    assert sorted(completed) == list(range(10))
    assert transport.metrics().active_leases == 0


async def test_async_broker_multi_slot_remote_release_wakes_all_waiters() -> None:
    """Verify remote multi-slot releases wake queued waiters without losing the cross-process watcher."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=3, max_overflow=0, acquire_timeout_ms=2000))
    held = [await transport.acquire(worker_id=idx + 1) for idx in range(3)]

    w1 = asyncio.create_task(transport.acquire(worker_id=11, timeout_ms=2000))
    w2 = asyncio.create_task(transport.acquire(worker_id=12, timeout_ms=2000))
    w3 = asyncio.create_task(transport.acquire(worker_id=13, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 3)

    assert transport._native.release(held[0].slot_index, held[0].generation) is True
    assert transport._native.release(held[1].slot_index, held[1].generation) is True
    l1, l2 = await asyncio.wait_for(asyncio.gather(w1, w2), timeout=1.0)
    assert not w3.done()

    started = time.monotonic()
    assert transport._native.release(held[2].slot_index, held[2].generation) is True
    l3 = await asyncio.wait_for(w3, timeout=1.0)
    assert (time.monotonic() - started) * 1000.0 < 200.0

    for lease in (l1, l2, l3):
        assert await transport.release(lease.lease_id) is True
    assert transport.metrics().active_leases == 0


async def test_async_broker_sustained_local_contention_fifo_no_starvation() -> None:
    """Verify oldest queued waiter acquires in FIFO order without starvation under continuous local churn."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    held = await transport.acquire(worker_id=1)

    order: list[str] = []

    async def _named_waiter(label: str) -> None:
        lease = await transport.acquire(worker_id=10, timeout_ms=2000)
        try:
            order.append(label)
            await asyncio.sleep(0)
        finally:
            assert await transport.release(lease.lease_id) is True

    oldest = asyncio.create_task(_named_waiter("oldest"))
    await _wait_until_waiters_queued(transport, 1)
    followers = [asyncio.create_task(_named_waiter(f"follower-{idx}")) for idx in range(16)]
    await _wait_until_waiters_queued(transport, 17)

    assert await transport.release(held.lease_id) is True
    await asyncio.wait_for(asyncio.gather(oldest, *followers), timeout=2.0)
    assert order[0] == "oldest"
    assert len(order) == 17
    assert transport.metrics().active_leases == 0


async def test_async_broker_cross_thread_release_sync_wakes_other_loop() -> None:
    """Verify release_sync() from another OS thread wakes a waiting coroutine via call_soon_threadsafe."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    held = await transport.acquire(worker_id=1)

    waiter = asyncio.create_task(transport.acquire(worker_id=2, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 1)
    assert not waiter.done()

    started = time.monotonic()

    def _release_from_thread() -> None:
        held.release_sync()

    releaser = threading.Thread(target=_release_from_thread)
    releaser.start()
    lease = await asyncio.wait_for(waiter, timeout=1.0)
    releaser.join(timeout=2.0)
    assert (time.monotonic() - started) * 1000.0 < 200.0
    assert await transport.release(lease.lease_id) is True
    assert transport.metrics().active_leases == 0


@pytest.mark.parametrize("disable_add_reader", [False, True])
def test_async_broker_weakref_evicts_closed_event_loop(disable_add_reader: bool) -> None:
    """Verify closed event loops that contended on AsyncBrokerTransport are garbage-collected."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))

    async def _contend_once() -> None:
        held = await transport.acquire(worker_id=1)
        try:
            with pytest.raises(TimeoutError) as exc_info:
                await transport.acquire(worker_id=2, timeout_ms=15)
            traceback.clear_frames(exc_info.tb)
            exc_info.value.__traceback__ = None
            del exc_info
        finally:
            assert await transport.release(held.lease_id) is True

    async def _drain_pending_tasks() -> None:
        current = asyncio.current_task()
        pending = [task for task in asyncio.all_tasks() if task is not current and not task.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    finalized = threading.Event()

    def _reject_add_reader(*_args: Any) -> None:
        raise NotImplementedError

    def _run_and_close_loop() -> weakref.ref[asyncio.AbstractEventLoop]:
        loop = asyncio.new_event_loop()
        if disable_add_reader:
            cast("Any", loop).add_reader = _reject_add_reader
        loop_ref = weakref.ref(loop, lambda _ref: finalized.set())
        try:
            loop.run_until_complete(_contend_once())
            loop.run_until_complete(_drain_pending_tasks())
            loop.run_until_complete(asyncio.sleep(0))
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.run_until_complete(loop.shutdown_default_executor())
        finally:
            loop.close()
        return loop_ref

    loop_ref = _run_and_close_loop()
    gc.collect()
    deadline = time.monotonic() + 1.0
    while loop_ref() is not None and time.monotonic() < deadline:
        transport.metrics()
        gc.collect()
        if loop_ref() is None:
            break
        finalized.wait(timeout=0.05)
    assert loop_ref() is None


async def test_async_broker_release_sync_wakes_local_waiter() -> None:
    """Verify lease.release_sync() wakes a queued async waiter directly on the same loop."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    held = await transport.acquire(worker_id=1)

    waiter_one = asyncio.create_task(transport.acquire(worker_id=2, timeout_ms=2000))
    waiter_two = asyncio.create_task(transport.acquire(worker_id=3, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 2)

    started = time.monotonic()
    held.release_sync()

    done, pending = await asyncio.wait({waiter_one, waiter_two}, return_when=asyncio.FIRST_COMPLETED, timeout=1.0)
    elapsed_ms = (time.monotonic() - started) * 1000.0
    assert len(done) == 1
    assert elapsed_ms < 200.0

    first_lease = next(iter(done)).result()
    first_lease.release_sync()
    second_lease = await asyncio.wait_for(next(iter(pending)), timeout=1.0)
    second_lease.release_sync()
    assert transport.metrics().active_leases == 0


async def test_async_broker_cross_process_wake_via_named_shm() -> None:
    """Verify a remote OS process releasing a named SHM slot wakes AsyncBrokerTransport promptly."""
    name = unique_shm_name("wake")
    transport = AsyncBrokerTransport(
        BrokerConfig(pool_size=1, max_overflow=0, shm_name=name, role="owner", acquire_timeout_ms=2000)
    )
    ctx = mp.get_context("spawn")
    ready_event = ctx.Event()
    release_event = ctx.Event()
    proc = ctx.Process(target=_worker_hold_and_release_named, args=(name, ready_event, release_event))
    try:
        proc.start()
        assert ready_event.wait(timeout=10.0)
        waiter = asyncio.create_task(transport.acquire(worker_id=os.getpid(), timeout_ms=3000))
        await _wait_until_waiters_queued(transport, 1)
        assert not waiter.done()

        started = time.monotonic()
        release_event.set()
        lease = await asyncio.wait_for(waiter, timeout=2.0)
        elapsed_ms = (time.monotonic() - started) * 1000.0
        assert elapsed_ms < 500.0
        assert await transport.release(lease.lease_id) is True
        proc.join(timeout=10.0)
        assert proc.exitcode == 0
        assert transport.metrics().active_leases == 0
    finally:
        if proc.is_alive():
            proc.terminate()
            proc.join(timeout=5.0)
        with contextlib.suppress(Exception):
            transport.unlink()


async def test_async_broker_multi_partition_waiters_no_starvation() -> None:
    """Verify releasing partition A wakes a waiter blocked on global capacity in partition B."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    part_a = transport.register_partition("pool-a", pool_size=1, max_overflow=0)
    part_b = transport.register_partition("pool-b", pool_size=1, max_overflow=0)

    lease_a = await transport.acquire(worker_id=1, bind_key="pool-a", partition=part_a)
    waiter_b = asyncio.create_task(transport.acquire(worker_id=2, bind_key="pool-b", partition=part_b, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 1, partition=part_b)
    assert not waiter_b.done()

    assert await transport.release(lease_a.lease_id) is True
    lease_b = await asyncio.wait_for(waiter_b, timeout=1.0)
    assert lease_b.pool_id == part_b
    assert await transport.release(lease_b.lease_id) is True
    assert transport.metrics().active_leases == 0


async def test_async_broker_zero_and_short_timeout_cleanup() -> None:
    """Verify zero-timeout fails immediately and short timeouts leave zero leaked waiters or leases."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=2000))
    held = await transport.acquire(worker_id=1)

    with pytest.raises(TimeoutError, match="Connection broker pool exhausted"):
        await transport.acquire(worker_id=2, timeout_ms=0)
    with pytest.raises(TimeoutError, match="Connection broker pool exhausted"):
        await transport.acquire(worker_id=3, timeout=0.0)

    results = await asyncio.gather(
        *(transport.acquire(worker_id=10 + idx, timeout_ms=20) for idx in range(5)),
        return_exceptions=True,
    )
    assert all(isinstance(exc, TimeoutError) for exc in results)

    loop = asyncio.get_running_loop()
    await asyncio.sleep(0)
    queue = transport._waiter_queues[loop][None]
    assert queue.watcher_active is False
    assert queue.watcher_task is None
    assert len(queue.waiters) == 0
    assert transport.metrics().total_timeouts == 7

    assert await transport.release(held.lease_id) is True
    assert transport.metrics().active_leases == 0


async def test_async_broker_cross_thread_release_no_stale_local_wake_debt() -> None:
    """Verify late _on_slot_freed after watcher advances seq never swallows a subsequent remote release."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=2000))
    held1 = await transport.acquire(worker_id=1)
    held2 = await transport.acquire(worker_id=2)

    w1 = asyncio.create_task(transport.acquire(worker_id=11, timeout_ms=2000))
    w2 = asyncio.create_task(transport.acquire(worker_id=12, timeout_ms=2000))
    await _wait_until_waiters_queued(transport, 2)

    assert transport._native.release(held1.slot_index, held1.generation) is True
    l1 = await asyncio.wait_for(w1, timeout=1.0)
    assert not w2.done()

    transport._on_slot_freed(None)
    await _wait_until_waiters_queued(transport, 1)
    assert not w2.done()

    loop = asyncio.get_running_loop()
    assert transport._waiter_queues[loop][None].local_wakes == 0

    started = time.monotonic()
    assert transport._native.release(held2.slot_index, held2.generation) is True
    l2 = await asyncio.wait_for(w2, timeout=1.0)
    assert (time.monotonic() - started) * 1000.0 < 200.0

    for lease in (l1, l2):
        assert await transport.release(lease.lease_id) is True
    assert transport.metrics().active_leases == 0


def test_async_broker_eager_task_factory_no_deadlock() -> None:
    """Verify contended acquire never deadlocks _waiter_lock when loop uses asyncio.eager_task_factory."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=2000))

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        loop.set_task_factory(asyncio.eager_task_factory)

        async def _worker(idx: int) -> None:
            lease = await transport.acquire(worker_id=idx + 1, timeout_ms=2000)
            try:
                await asyncio.sleep(0.001)
            finally:
                lease.release_sync()

        await asyncio.wait_for(asyncio.gather(*(_worker(i) for i in range(64))), timeout=5.0)

    asyncio.run(_run())
    assert transport.metrics().active_leases == 0
    assert transport.metrics().total_acquired == 64
    assert transport.metrics().total_released == 64


@pytest.mark.parametrize("use_partition", [False, True])
def test_lease_broker_acquire_fastpath_contention_and_zero_timeout(use_partition: bool) -> None:
    """Verify LeaseBroker.acquire and acquire_in fastpath, contended wakeup, and zero-timeout metrics."""
    broker = LeaseBroker(pool_size=1, max_overflow=0)
    pid = os.getpid()
    partition = broker.register_partition(pool_key_hash=4242, pool_size=1, max_overflow=0) if use_partition else None

    def _acquire(timeout_ms: int) -> Any:
        if partition is None:
            return broker.acquire(worker_pid=pid, ttl_ns=0, timeout_ms=timeout_ms, bind_key_hash=0)
        return broker.acquire_in(partition=partition, worker_pid=pid, ttl_ns=0, timeout_ms=timeout_ms, bind_key_hash=0)

    first = _acquire(timeout_ms=500)
    assert first is not None
    assert broker.stats().active_leases == 1
    assert broker.stats().total_acquired == 1

    assert _acquire(timeout_ms=0) is None
    assert broker.stats().total_timeouts == 1
    assert _acquire(timeout_ms=0) is None
    assert broker.stats().total_timeouts == 2

    acquired_event = threading.Event()
    waiter_result: list[Any] = []

    def _waiter() -> None:
        waiter_result.append(_acquire(timeout_ms=2000))
        acquired_event.set()

    waiter_thread = threading.Thread(target=_waiter, daemon=True)
    waiter_thread.start()
    time.sleep(0.03)
    assert not acquired_event.is_set()

    assert broker.release(first.slot_index, first.generation) is True
    assert acquired_event.wait(timeout=2.0)
    waiter_thread.join(timeout=2.0)

    assert len(waiter_result) == 1
    second = waiter_result[0]
    assert second is not None
    assert broker.release(second.slot_index, second.generation) is True
    assert broker.stats().active_leases == 0
    assert broker.stats().total_acquired == 2
    assert broker.stats().total_timeouts == 2

    if partition is not None:
        with pytest.raises(ValueError):
            broker.acquire_in(partition=999, worker_pid=pid, ttl_ns=0, timeout_ms=100, bind_key_hash=0)


@pytest.mark.parametrize(
    ("max_partitions", "register_count", "expect_overflow_error"),
    [
        (4, 4, True),
        (96, 80, False),
    ],
)
def test_lease_broker_configurable_max_partitions(
    max_partitions: int,
    register_count: int,
    expect_overflow_error: bool,
) -> None:
    """Verify LeaseBroker enforces custom max_partitions bounds and supports > 64 partitions."""
    broker = LeaseBroker(pool_size=4, max_partitions=max_partitions)
    assert broker.max_partitions == max_partitions
    for idx in range(register_count):
        part_id = broker.register_partition(pool_key_hash=100_000 + idx, pool_size=1, max_overflow=0)
        assert part_id == idx
    assert broker.partition_count() == register_count
    if expect_overflow_error:
        with pytest.raises(RuntimeError):
            broker.register_partition(pool_key_hash=200_000, pool_size=1, max_overflow=0)


@pytest.mark.parametrize(
    ("kwargs"),
    [
        {"max_partitions": 0},
        {"max_partitions": 4097},
        {"max_tracked_segments": 0},
        {"max_tracked_segments": 4097},
    ],
)
def test_lease_broker_invalid_partition_and_tracked_segment_bounds(kwargs: dict[str, int]) -> None:
    """Verify invalid max_partitions and max_tracked_segments inputs raise ValueError."""
    name = unique_shm_name("bnd-inv")
    with pytest.raises(ValueError):
        LeaseBroker(pool_size=4, **kwargs)
    with pytest.raises(ValueError):
        LeaseBroker.create_named(name, pool_size=4, **kwargs)
    with pytest.raises(ValueError):
        LeaseBroker.open_or_create_named(name, pool_size=4, **kwargs)
    if "max_partitions" in kwargs:
        with pytest.raises(ValueError):
            LeaseBroker.open_named(name, max_partitions=kwargs["max_partitions"])


@pytest.mark.parametrize(
    ("max_partitions", "max_tracked_segments"),
    [
        (4, 32),
        (96, 512),
    ],
)
def test_lease_broker_named_honors_custom_bounds(
    max_partitions: int,
    max_tracked_segments: int,
) -> None:
    """Verify create_named, open_or_create_named, and open_named honor custom bounds."""
    prev_tracked = LeaseBroker.max_tracked_segments()
    created_name = unique_shm_name("bnd-cr")
    attached_name = unique_shm_name("bnd-oc")
    try:
        created = LeaseBroker.create_named(
            created_name,
            pool_size=4,
            max_overflow=1,
            stmt_capacity=16,
            max_partitions=max_partitions,
            max_tracked_segments=max_tracked_segments,
        )
        try:
            assert created.max_partitions == max_partitions
            assert LeaseBroker.max_tracked_segments() == max_tracked_segments
            opened = LeaseBroker.open_named(
                created_name,
                pool_size=4,
                max_overflow=1,
                stmt_capacity=16,
                max_partitions=max_partitions,
            )
            assert opened.max_partitions == max_partitions
            with pytest.raises(FileExistsError):
                LeaseBroker.open_named(created_name, max_partitions=max_partitions + 1)
        finally:
            created.unlink()

        broker1, was_created1 = LeaseBroker.open_or_create_named(
            attached_name,
            pool_size=4,
            max_overflow=1,
            stmt_capacity=16,
            max_partitions=max_partitions,
            max_tracked_segments=max_tracked_segments,
        )
        try:
            assert was_created1 is True
            assert broker1.max_partitions == max_partitions
            assert LeaseBroker.max_tracked_segments() == max_tracked_segments
            broker2, was_created2 = LeaseBroker.open_or_create_named(
                attached_name,
                pool_size=4,
                max_overflow=1,
                stmt_capacity=16,
                max_partitions=max_partitions,
                max_tracked_segments=max_tracked_segments,
            )
            assert was_created2 is False
            assert broker2.max_partitions == max_partitions
            with pytest.raises(FileExistsError):
                LeaseBroker.open_or_create_named(
                    attached_name,
                    pool_size=4,
                    max_overflow=1,
                    stmt_capacity=16,
                    max_partitions=max_partitions + 1,
                )
        finally:
            broker1.unlink()
    finally:
        LeaseBroker(pool_size=1, max_overflow=0, max_tracked_segments=prev_tracked)


@pytest.mark.parametrize(
    ("replica_input", "expected_replica_names"),
    [
        ("mapping", ("ro1", "ro2")),
        ("sequence", ("0", "1")),
        ("empty", ()),
    ],
)
async def test_broker_host_multi_url_pool_routing_and_shutdown(
    tmp_path: Any,
    replica_input: str,
    expected_replica_names: tuple[str, ...],
) -> None:
    """Verify BrokerHost.open_multi_url_pool routes primary/replica leases and closes all pools on stop."""
    primary_dsn = f"duckdb:///{tmp_path / 'primary.duckdb'}"
    replica_dsns: dict[str, str] | list[str]
    if replica_input == "mapping":
        replica_dsns = {
            "ro1": f"duckdb:///{tmp_path / 'ro1.duckdb'}",
            "ro2": f"duckdb:///{tmp_path / 'ro2.duckdb'}",
        }
    elif replica_input == "sequence":
        replica_dsns = [
            f"duckdb:///{tmp_path / 'seq0.duckdb'}",
            f"duckdb:///{tmp_path / 'seq1.duckdb'}",
        ]
    else:
        replica_dsns = []

    host = BrokerHost(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500))
    host.start()
    try:
        pool_ids = host.open_multi_url_pool(
            "orders",
            6,
            primary_url=primary_dsn,
            replica_urls=replica_dsns,
            max_size=2,
            replica_max_size=3,
        )
        expected_keys = ["orders", *(f"orders:replica:{name}" for name in expected_replica_names)]
        assert list(pool_ids.keys()) == expected_keys
        assert len(set(pool_ids.values())) == len(expected_keys)

        primary_lease = host.transport.acquire(bind_key="orders", role="primary")
        assert primary_lease.bind_key == "orders"
        assert primary_lease.pool_name == "orders"
        primary_lease.release()

        default_lease = host.transport.acquire(bind_key="orders")
        assert default_lease.bind_key == "orders"
        default_lease.release()

        if expected_replica_names:
            first_name, second_name = expected_replica_names
            named_lease = host.transport.acquire(bind_key="orders", role="read", replica_name=second_name)
            assert named_lease.bind_key == f"orders:replica:{second_name}"
            assert named_lease.pool_name == f"orders:replica:{second_name}"
            named_lease.release()

            rr1 = host.transport.acquire(bind_key="orders", role="read")
            rr2 = host.transport.acquire(bind_key="orders", role="read")
            rr3 = host.transport.acquire(bind_key="orders", role="read")
            assert rr1.bind_key == f"orders:replica:{first_name}"
            assert rr2.bind_key == f"orders:replica:{second_name}"
            assert rr3.bind_key == f"orders:replica:{first_name}"
            rr1.release()
            rr2.release()
            rr3.release()
        else:
            fallback_lease = host.transport.acquire(bind_key="orders", role="read")
            assert fallback_lease.bind_key == "orders"
            assert fallback_lease.pool_name == "orders"
            fallback_lease.release()

        with pytest.raises(KeyError):
            host.transport.acquire(bind_key="orders", role="read", replica_name="missing-replica")
        with pytest.raises(ValueError):
            host.transport.resolve_route_bind_key("orders", role="analytics")

        async_transport = AsyncBrokerTransport(
            BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500),
            native=host.transport._native,
        )
        async_transport.register_pool_routes(
            "orders",
            primary_url=primary_dsn,
            replica_urls=replica_dsns,
        )
        async_lease = await async_transport.acquire(bind_key="orders", role="read")
        expected_async_key = f"orders:replica:{expected_replica_names[0]}" if expected_replica_names else "orders"
        assert async_lease.bind_key == expected_async_key
        await async_lease.release()

        report = host.stop(timeout=5.0)
        assert report.completed is True
        assert report.pool_close_errors == 0
        assert report.closed_pools == len(expected_keys)
    finally:
        if host.started:
            host.stop(timeout=2.0)


def test_broker_host_open_multi_url_pool_closes_opened_pools_on_failure(tmp_path: Any) -> None:
    """Verify open_multi_url_pool rolls back routes and closes opened pools when opening a replica URL fails."""
    host = BrokerHost(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=500))
    host.start()
    try:
        healthy_primary = f"duckdb:///{tmp_path / 'healthy_primary.duckdb'}"
        healthy_replica = f"duckdb:///{tmp_path / 'healthy_ro.duckdb'}"
        initial_ids = host.open_multi_url_pool(
            "orders",
            6,
            primary_url=healthy_primary,
            replica_urls={"ro1": healthy_replica},
        )
        assert host.transport.resolve_route_bind_key("orders", role="read") == "orders:replica:ro1"

        with pytest.raises(RuntimeError):
            host.open_multi_url_pool(
                "orders",
                6,
                primary_url=f"duckdb:///{tmp_path / 'replacement_primary.duckdb'}",
                replica_urls={"bad": "invalid://localhost/db"},
            )
        assert host.transport.resolve_route_bind_key("orders", role="read", replica_name="ro1") == "orders:replica:ro1"
        with pytest.raises(KeyError):
            host.transport.resolve_route_bind_key("orders", role="read", replica_name="bad")

        with pytest.raises(RuntimeError):
            host.open_multi_url_pool(
                "broken",
                6,
                primary_url=f"duckdb:///{tmp_path / 'broken_primary.duckdb'}",
                replica_urls={"bad": "invalid://localhost/db"},
            )
        assert "broken" not in host.transport._pool_routes
        with pytest.raises(KeyError):
            host.transport.resolve_route_bind_key("broken", role="read", replica_name="bad")

        report = host.stop(timeout=2.0)
        assert report.completed is True
        assert report.closed_pools == len(initial_ids)
        assert report.pool_close_errors == 0
    finally:
        if host.started:
            host.stop(timeout=2.0)


def test_broker_plugin_declares_explicit_all() -> None:
    """Verify vertebra.extensions.broker.plugin exports BrokerPlugin in __all__."""
    from vertebra.extensions.broker import plugin as broker_plugin

    assert broker_plugin.__all__ == ("BrokerPlugin",)
    assert hasattr(broker_plugin, "BrokerPlugin")


async def test_lease_renew_extends_ttl_rejects_stale_and_strict_release_id_parsing() -> None:
    """Verify sync/async renew() extends TTL, rejects stale/quarantined leases, and release parses ASCII decimal IDs."""
    sync_t = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, lease_ttl_ms=120, acquire_timeout_ms=50))
    try:
        lease = sync_t.acquire(worker_id=52001)
        advance_lease_broker_clock_ms(sync_t._native, 70)
        lease.renew()
        advance_lease_broker_clock_ms(sync_t._native, 70)
        assert sync_t._native.reap_expired() == 0
        advance_lease_broker_clock_ms(sync_t._native, 150)
        assert sync_t._native.reap_expired() == 1

        replacement = sync_t.acquire(worker_id=52002)
        with pytest.raises(RuntimeError, match="stale"):
            lease.renew()
        replacement.renew()

        sync_t.quarantine(replacement)
        with pytest.raises(LeaseQuarantinedError):
            replacement.renew()
        sync_t.dispose_quarantined(replacement)

        fresh = sync_t.acquire(worker_id=52003)
        fresh_id = fresh.lease_id
        assert sync_t.release(fresh_id) is True
        assert sync_t.release(fresh_id) is False
        with pytest.raises(RuntimeError, match="no longer active|released"):
            fresh.renew()

        for bad_id in ("", "abc", "-1:1", "1:-2", "1:²", "4294967296:1", "1:18446744073709551616", "1:2:3", " 1:2"):
            with pytest.raises(ValueError):
                sync_t.release(bad_id)
    finally:
        sync_t.close()

    async_t = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, lease_ttl_ms=120, acquire_timeout_ms=50))
    try:
        async with await async_t.acquire(worker_id=52004) as alease:
            await alease.renew()
        with pytest.raises(RuntimeError):
            await alease.renew()
    finally:
        await async_t.close()
