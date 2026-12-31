"""Unit tests for SQLAlchemy SyncBrokerPool, AsyncBrokerPool, and DBAPI broker isolation."""

import asyncio
import os
import threading
import warnings
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine.url import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, QueuePool
from sqlalchemy.util.concurrency import greenlet_spawn

from vertebra._vertebra import LeaseBroker
from vertebra.db import DatabaseRegistry
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver, SyncPostgreSQLDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.dbapi import (
    AsyncDBAPIConnection,
    InterfaceError,
    SyncDBAPIConnection,
    SyncDBAPIModule,
)
from vertebra.db.driver import InterfaceError as DriverInterfaceError
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy import (
    SyncPostgreSQLDialect,
)
from vertebra.extensions.sqlalchemy.async_adapter import (
    AsyncSQLAlchemyDBAPI,
    SQLAlchemyAsyncConnection,
)
from vertebra.extensions.sqlalchemy.dialects import (
    AsyncPostgreSQLDialect,
)
from vertebra.extensions.sqlalchemy.pool import (
    AsyncBrokerPool,
    SyncBrokerPool,
    _resolve_pool_broker_target,
    broker_creator,
)
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteSyncConfig,
)
from vertebra.extensions.sqlspec.provider import (
    AsyncBrokerLeaseSource,
    SQLSpecSyncProvider,
)
from vertebra.extensions.sqlspec.proxy import ProxySyncDriver
from vertebra.typing import ImproperConfigurationError


def test_sync_dbapi_connection_driver_ownership_and_broker_isolation() -> None:
    """Shared registry drivers survive connection close while dedicated and custom-broker drivers close."""
    url = "postgresql+vertebra://localhost:5432/ownership_sync_db"
    shared_conn = SyncDBAPIConnection(url, share_pool=True)
    shared_driver: object = shared_conn.driver
    assert isinstance(shared_driver, SyncPostgreSQLDriver)
    assert shared_conn.config is not None
    assert shared_driver is DatabaseRegistry.default().get_shared_sync_driver(shared_conn.config)
    shared_conn.close()
    assert shared_driver._closed is False

    owned_conn = SyncDBAPIConnection(url, share_pool=False)
    owned_driver: object = owned_conn.driver
    assert isinstance(owned_driver, SyncPostgreSQLDriver)
    assert owned_driver is not shared_driver
    owned_conn.close()
    assert owned_driver._closed is True
    assert shared_driver._closed is False

    custom_broker = LeaseBroker(pool_size=4, max_overflow=2)
    broker_conn = SyncDBAPIConnection(url, broker=custom_broker, share_pool=True)
    broker_driver: object = broker_conn.driver
    assert isinstance(broker_driver, SyncPostgreSQLDriver)
    assert broker_driver is not shared_driver
    assert broker_driver.config.broker is custom_broker
    broker_conn.close()
    assert broker_driver._closed is True
    assert shared_driver._closed is False


async def test_async_dbapi_connection_driver_ownership_broker_isolation_and_close_settlement(
    tmp_path: Path,
) -> None:
    """Async DBAPI connections keep shared drivers open, isolate custom brokers, and settle active transactions."""
    url = "postgresql+vertebra_async://localhost:5432/ownership_async_db"
    shared_conn = AsyncDBAPIConnection(url, share_pool=True)
    shared_driver: object = shared_conn.driver
    assert isinstance(shared_driver, AsyncPostgreSQLDriver)
    assert shared_conn.config is not None
    assert shared_driver is DatabaseRegistry.default().get_shared_driver(shared_conn.config)
    await shared_conn.close()
    assert shared_driver._closed is False

    owned_conn = AsyncDBAPIConnection(url, share_pool=False)
    owned_driver: object = owned_conn.driver
    assert isinstance(owned_driver, AsyncPostgreSQLDriver)
    assert owned_driver is not shared_driver
    await owned_conn.close()
    assert owned_driver._closed is True
    assert shared_driver._closed is False

    custom_broker = LeaseBroker(pool_size=4, max_overflow=2)
    broker_conn = AsyncDBAPIConnection(url, broker=custom_broker, share_pool=True)
    broker_driver: object = broker_conn.driver
    assert isinstance(broker_driver, AsyncPostgreSQLDriver)
    assert broker_driver is not shared_driver
    assert broker_driver.config.broker is custom_broker
    await broker_conn.close()
    assert broker_driver._closed is True
    assert shared_driver._closed is False

    sqlite_url = f"sqlite+vertebra_async:///{tmp_path / 'close_tx.db'}"
    setup_conn = AsyncDBAPIConnection(sqlite_url, share_pool=True)
    sqlite_drv: object = setup_conn.driver
    assert isinstance(sqlite_drv, AsyncSQLiteDriver)
    await setup_conn.cursor().execute("CREATE TABLE close_tx_items (id INTEGER)")
    await setup_conn.commit()
    await setup_conn.close()

    tx_conn = AsyncDBAPIConnection(sqlite_url, share_pool=True)
    tx_driver: object = tx_conn.driver
    assert tx_driver is sqlite_drv
    await tx_conn.cursor().execute("INSERT INTO close_tx_items VALUES (?)", (1,))
    await tx_conn.close()
    assert sqlite_drv._sync._closed is False
    assert await sqlite_drv.select_value("SELECT COUNT(*) FROM close_tx_items") == 0
    await sqlite_drv.close()


def test_sync_dbapi_connection_rejects_unparsable_url() -> None:
    """SyncDBAPIConnection and SyncDBAPIModule.connect raise PEP 249 InterfaceError on unparsable URLs."""
    with pytest.raises(
        InterfaceError,
        match=r"Cannot parse Vertebra database URL: Unsupported database URL scheme: 'nonsense\+vertebra'",
    ) as exc_info:
        SyncDBAPIConnection("nonsense+vertebra://host/db", share_pool=False)
    assert isinstance(exc_info.value.__cause__, ValueError)

    assert SyncDBAPIModule.InterfaceError is InterfaceError
    with pytest.raises(InterfaceError):
        SyncDBAPIModule().connect("nonsense+vertebra://host/db")

    with pytest.raises(InterfaceError) as empty_exc:
        SyncDBAPIConnection("", share_pool=False)
    assert isinstance(empty_exc.value.__cause__, ValueError)
    assert str(empty_exc.value.__cause__) == "Unsupported database URL scheme: ''"

    driver = SyncSQLiteDriver()
    try:
        with pytest.raises(InterfaceError):
            SyncDBAPIConnection("nonsense+vertebra://host/db", driver=driver, share_pool=False)
    finally:
        driver.close()


def test_async_dbapi_connection_rejects_unparsable_url() -> None:
    """AsyncDBAPIConnection and AsyncDBAPIModule.connect raise PEP 249 InterfaceError on unparsable URLs."""
    with pytest.raises(
        InterfaceError,
        match=r"'nonsense\+vertebra_async'",
    ) as exc_info:
        AsyncDBAPIConnection("nonsense+vertebra_async://host/db", share_pool=False)
    assert isinstance(exc_info.value.__cause__, ValueError)

    assert cast("Any", AsyncSQLAlchemyDBAPI.InterfaceError) is InterfaceError
    with pytest.raises(InterfaceError):
        AsyncSQLAlchemyDBAPI().connect("nonsense+vertebra_async://host/db")


@pytest.mark.parametrize(
    "factory",
    [
        SyncBrokerPool,
        AsyncBrokerPool,
        lambda: SyncBrokerPool(broker=SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))),
        lambda: broker_creator("sqlite+vertebra:///:memory:", broker=None),
        lambda: broker_creator("", broker=SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))),
    ],
)
def test_broker_pool_and_creator_reject_unconfigured_inputs(factory: Any) -> None:
    """Verify SyncBrokerPool, AsyncBrokerPool, and broker_creator raise ImproperConfigurationError when unconfigured."""
    with pytest.raises(ImproperConfigurationError):
        factory()


def test_sync_broker_pool_checkout_rollback_quarantine_and_recreate(tmp_path: Path) -> None:
    """Verify SyncBrokerPool acquires partition leases, releases healthy checkins, and quarantines rollback errors."""
    url = f"sqlite+vertebra:///{tmp_path / 'broker_pool.db'}"
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    pool = SyncBrokerPool(broker=transport, url=url)
    pool_key_tuple = DatabaseRegistry.parse_url(url, broker=transport).pool_key()
    assert pool_key_tuple is not None
    expected_partition = "|".join(str(part) for part in pool_key_tuple)
    assert pool.partition_key == expected_partition

    engine = create_engine(url, pool=pool)
    try:
        try:
            with engine.connect() as conn:
                row = conn.exec_driver_sql("SELECT 7").fetchone()
                assert row == (7,)
                assert transport.metrics().active_leases == 1
            assert transport.metrics().active_leases == 0
            assert transport.metrics().total_released == 1
            assert transport.quarantined_count() == 0

            recreated = pool.recreate()
            try:
                assert isinstance(recreated, SyncBrokerPool)
                assert recreated.partition_key == expected_partition
            finally:
                recreated.dispose()
        finally:
            engine.dispose()

        def _boom_rollback(_conn: Any) -> None:
            raise RuntimeError("dirty connection reset error")

        fail_pool = SyncBrokerPool(broker=transport, url=url, on_rollback=_boom_rollback)
        fail_engine = create_engine(url, pool=fail_pool)
        try:
            with fail_engine.connect() as conn:
                lease = conn.connection.info["vtb_broker_lease"]
                raw_dbapi = conn.connection.dbapi_connection
                conn.exec_driver_sql("SELECT 1").fetchone()
            assert raw_dbapi is not None and raw_dbapi.closed is True
            assert transport.quarantined_count() == 1
            assert transport.metrics().total_quarantined == 1
            assert transport.metrics().total_released == 1
            transport.dispose_quarantined(lease.slot_index, lease.generation)
            assert transport.quarantined_count() == 0
        finally:
            fail_engine.dispose()
    finally:
        transport.close()


async def test_async_broker_pool_checkout_rollback_and_quarantine() -> None:
    """Verify AsyncBrokerPool coordinates greenlet checkouts with AsyncBrokerTransport and quarantines failures."""
    url = "sqlite+vertebra_async:///:memory:"
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    pool = AsyncBrokerPool(broker=transport, url=url)
    async_engine = create_async_engine(url, pool=pool)
    try:
        try:
            async with async_engine.connect() as conn:
                res = await conn.exec_driver_sql("SELECT 9")
                assert res.fetchone() == (9,)
                assert transport.metrics().active_leases == 1
            assert transport.metrics().active_leases == 0
            assert transport.metrics().total_released == 1
            assert transport.quarantined_count() == 0
        finally:
            await async_engine.dispose()

        def _boom_async_rollback(_conn: Any) -> None:
            raise RuntimeError("async dirty rollback error")

        fail_pool = AsyncBrokerPool(broker=transport, url=url, on_rollback=_boom_async_rollback)
        fail_engine = create_async_engine(url, pool=fail_pool)
        try:
            async with fail_engine.connect() as conn:
                raw_fairy = await conn.get_raw_connection()
                lease = raw_fairy.info["vtb_broker_lease"]
                raw_dbapi = raw_fairy.driver_connection
                await conn.exec_driver_sql("SELECT 1")
            assert raw_dbapi is not None and raw_dbapi.closed is True
            assert transport.quarantined_count() == 1
            assert transport.metrics().total_quarantined == 1
            await transport.dispose_quarantined(lease.slot_index, lease.generation)
        finally:
            await fail_engine.dispose()
    finally:
        await transport.close()


@pytest.mark.parametrize("is_async", [False, True])
def test_alchemy_plugin_wires_broker_pool_classes(is_async: bool) -> None:
    """Verify create_sync_alchemy_config and create_async_alchemy_config wire SyncBrokerPool/AsyncBrokerPool."""
    broker = (
        AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
        if is_async
        else SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    )
    try:
        if is_async:
            async_cfg = create_async_alchemy_config("sqlite+vertebra_async:///:memory:", broker=broker)
            assert isinstance(async_cfg.engine_config.poolclass, type)
            assert issubclass(async_cfg.engine_config.poolclass, AsyncBrokerPool)
        else:
            sync_cfg = create_sync_alchemy_config("sqlite+vertebra:///:memory:", broker=broker)
            assert isinstance(sync_cfg.engine_config.poolclass, type)
            assert issubclass(sync_cfg.engine_config.poolclass, SyncBrokerPool)
    finally:
        if isinstance(broker, AsyncBrokerTransport):
            asyncio.run(broker.close())
        else:
            broker.close()


async def test_broker_pool_partitions_timeouts_real_rollback_invalidate_and_alchemy_execution(tmp_path: Path) -> None:
    """Verify partition isolation, pool_size=1 timeouts, real rollback quarantine, recreate/invalidate, and Alchemy SQL."""
    db1 = tmp_path / "one.db"
    db2 = tmp_path / "two.db"
    sync_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    p1 = SyncBrokerPool(
        broker=sync_t, url=f"sqlite+vertebra:///{db1}", pool_size=1, max_overflow=0, acquire_timeout_ms=50
    )
    p2 = SyncBrokerPool(
        broker=sync_t, url=f"sqlite+vertebra:///{db2}", pool_size=1, max_overflow=0, acquire_timeout_ms=50
    )
    mem_pool = SyncBrokerPool(broker=sync_t, url="sqlite+vertebra:///:memory:", pool_size=1, max_overflow=0)
    try:
        try:
            assert p1.partition_key != p2.partition_key
            assert mem_pool.partition_key is not None
            assert "None" not in mem_pool.partition_key
            assert mem_pool.partition_key.endswith(f"#pool-{id(mem_pool)}")

            c1 = p1.connect()
            c2 = p2.connect()
            try:
                with pytest.raises(TimeoutError):
                    p1.connect()
            finally:
                c2.close()
            try:
                with pytest.raises(TimeoutError):
                    p1.connect()
            finally:
                c1.close()

            recreated = p1.recreate()
            try:
                assert isinstance(recreated, SyncBrokerPool)
                inv_conn = recreated.connect()
                inv_conn.invalidate()
                assert sync_t.metrics().active_leases == 0
            finally:
                recreated.dispose()
        finally:
            mem_pool.dispose()
            p2.dispose()
            p1.dispose()

        creator_sync = broker_creator("sqlite+vertebra:///:memory:", broker=sync_t)
        raw_sync = creator_sync()
        try:
            assert raw_sync.broker is sync_t
        finally:
            raw_sync.close()
    finally:
        sync_t.close()

    rollback_t = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    rollback_db = tmp_path / "rollback.db"
    should_fail_rollback = True

    class FailingRollbackConnection(SyncDBAPIConnection):
        def rollback(self) -> None:
            if should_fail_rollback:
                raise RuntimeError("real rollback failed")
            super().rollback()

    rollback_pool = SyncBrokerPool(
        creator=lambda: FailingRollbackConnection(driver=SyncSQLiteDriver(), broker=rollback_t, lease_managed=True),
        broker=rollback_t,
        pool_key=f"sqlite://{rollback_db}",
        pool_size=1,
        max_overflow=0,
        acquire_timeout_ms=50,
        reset_on_return="rollback",
    )
    try:
        try:
            conn = rollback_pool.connect()
            lease = conn.info["vtb_broker_lease"]
            poisoned_dbapi = conn.dbapi_connection
            conn.close()
            assert poisoned_dbapi is not None and poisoned_dbapi.closed is True
            assert rollback_t.quarantined_count() == 1
            with pytest.raises(TimeoutError):
                rollback_pool.connect()
            should_fail_rollback = False
            rollback_t.dispose_quarantined(lease.slot_index, lease.generation)
            assert rollback_t.quarantined_count() == 0
            recovered = rollback_pool.connect()
            assert recovered.dbapi_connection is not poisoned_dbapi
            recovered.close()
        finally:
            rollback_pool.dispose()
    finally:
        rollback_t.close()

    async_t = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    try:
        creator_async = broker_creator("sqlite+vertebra_async:///:memory:", broker=async_t, is_async=True)
        raw_async = await greenlet_spawn(creator_async)
        try:
            assert raw_async._connection.broker is async_t
        finally:
            await greenlet_spawn(raw_async.close)
    finally:
        await async_t.close()

    alchemy_sync_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    try:
        sync_cfg = create_sync_alchemy_config("sqlite+vertebra:///:memory:", broker=alchemy_sync_t)
        sync_engine = sync_cfg.get_engine()
        try:
            with sync_engine.connect() as sa_conn:
                assert sa_conn.exec_driver_sql("SELECT 1").fetchone() == (1,)
                raw_sync_fairy = sa_conn.connection
                assert raw_sync_fairy is not None
                assert raw_sync_fairy.driver_connection is not None
                assert raw_sync_fairy.driver_connection.broker is alchemy_sync_t
            assert alchemy_sync_t.metrics().active_leases == 0
            assert alchemy_sync_t.metrics().total_released == 1
        finally:
            sync_engine.dispose()
    finally:
        alchemy_sync_t.close()

    alchemy_async_t = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    try:
        async_cfg = create_async_alchemy_config("sqlite+vertebra_async:///:memory:", broker=alchemy_async_t)
        async_engine = async_cfg.get_engine()
        try:
            async with async_engine.connect() as asa_conn:
                res = await asa_conn.exec_driver_sql("SELECT 1")
                assert res.fetchone() == (1,)
                raw_async_fairy = await asa_conn.get_raw_connection()
                assert raw_async_fairy.driver_connection is not None
                assert raw_async_fairy.driver_connection.broker is alchemy_async_t
            assert alchemy_async_t.metrics().active_leases == 0
            assert alchemy_async_t.metrics().total_released == 1
        finally:
            await async_engine.dispose()
    finally:
        await alchemy_async_t.close()


def test_broker_pool_shared_contention_dispose_creator_failure_bind_class_and_non_sqlite_url(
    tmp_path: Path,
) -> None:
    """Verify shared file pool contention, active dispose, creator failure quarantine, bind_class, and non-SQLite URL."""
    shared_db = tmp_path / "shared_sync.db"
    shared_url = f"sqlite+vertebra:///{shared_db}"
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    e1 = create_engine(
        shared_url,
        pool=SyncBrokerPool(broker=transport, url=shared_url, pool_size=1, max_overflow=0, acquire_timeout_ms=50),
    )
    e2 = create_engine(
        shared_url,
        pool=SyncBrokerPool(broker=transport, url=shared_url, pool_size=1, max_overflow=0, acquire_timeout_ms=50),
    )
    try:
        try:
            with e1.connect() as c1:
                c1.exec_driver_sql("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)")
                with pytest.raises(TimeoutError):
                    e2.connect()
            with e2.connect() as c2:
                assert c2.exec_driver_sql("SELECT 1").fetchone() == (1,)

            with e1.connect() as inv_conn:
                inv_lease = inv_conn.info["vtb_broker_lease"]
                inv_conn.invalidate(RuntimeError("boom"))
            assert transport.quarantined_count() == 1
            transport.dispose_quarantined(inv_lease.slot_index, inv_lease.generation)
            assert transport.quarantined_count() == 0
            e1.dispose()
        finally:
            e1.dispose()
            e2.dispose()
    finally:
        transport.close()

    dispose_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    dispose_pool = SyncBrokerPool(
        broker=dispose_t,
        url=f"sqlite+vertebra:///{tmp_path / 'dispose.db'}",
        pool_size=2,
        max_overflow=0,
        acquire_timeout_ms=50,
    )
    try:
        active_conn = dispose_pool.connect()
        idle_conn = dispose_pool.connect()
        idle_dbapi = idle_conn.dbapi_connection
        idle_conn.close()
        assert idle_dbapi is not None
        idle_closed_before = idle_dbapi.closed
        assert idle_closed_before is False
        dispose_pool.dispose()
        assert idle_dbapi.closed is True
        assert dispose_t.quarantined_count() == 0
        assert dispose_t.metrics().active_leases == 1
        active_dbapi = active_conn.dbapi_connection
        assert active_dbapi is not None
        active_closed_before = active_dbapi.closed
        assert active_closed_before is False
        active_conn.close()
        assert active_dbapi.closed is True
        assert dispose_t.metrics().active_leases == 0
    finally:
        dispose_t.close()

    def _failing_creator() -> Any:
        raise RuntimeError("creator boom")

    fail_t = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    fail_pool = SyncBrokerPool(
        creator=_failing_creator,
        broker=fail_t,
        pool_key="failing-creator",
        pool_size=1,
        max_overflow=0,
        acquire_timeout_ms=50,
    )
    try:
        try:
            with pytest.raises(RuntimeError, match="creator boom"):
                fail_pool.connect()
            assert fail_t.quarantined_count() == 1
        finally:
            fail_pool.dispose()

        pg_cfg = create_sync_alchemy_config(
            "postgresql+vertebra://user:secret@db.internal:5432/orders?shm_broker=true",
            broker=fail_t,
        )
        pg_engine = pg_cfg.get_engine()
        try:
            assert (
                pg_cfg.connection_string == "postgresql+vertebra://user:secret@db.internal:5432/orders?shm_broker=true"
            )
            assert cast("Any", SyncPostgreSQLDialect)().create_connect_args(pg_engine.url) == (
                [],
                {"url": "postgresql+vertebra://user:secret@db.internal:5432/orders"},
            )
        finally:
            pg_engine.dispose()
    finally:
        fail_t.close()

    with pytest.raises(ImproperConfigurationError):
        SyncBrokerPool.bind_class(broker=None)

    async def _sample_coro() -> int:
        return 1

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        coro = _sample_coro()
        with pytest.raises(ImproperConfigurationError):
            SyncBrokerPool._await_if_needed(coro)
    assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []


async def test_async_broker_pool_shared_contention_dispose_and_real_rollback_failure(
    tmp_path: Path,
) -> None:
    """Verify shared async contention, minimal async double dispose, and async rollback quarantine."""
    async_db = tmp_path / "shared_async.db"
    async_url = f"sqlite+vertebra_async:///{async_db}"
    async_t = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    e1 = create_async_engine(
        async_url,
        pool=AsyncBrokerPool(broker=async_t, url=async_url, pool_size=1, max_overflow=0, acquire_timeout_ms=50),
    )
    e2 = create_async_engine(
        async_url,
        pool=AsyncBrokerPool(broker=async_t, url=async_url, pool_size=1, max_overflow=0, acquire_timeout_ms=50),
    )
    try:
        try:
            async with e1.connect() as c1:
                await c1.exec_driver_sql("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY)")
                with pytest.raises(TimeoutError):
                    await e2.connect()
            async with e2.connect() as c2:
                res = await c2.exec_driver_sql("SELECT 2")
                assert res.fetchone() == (2,)
        finally:
            await e1.dispose()
            await e2.dispose()
    finally:
        await async_t.close()

    class MinimalAsyncLease:
        def __init__(self, slot: int, gen: int) -> None:
            self.slot_index = slot
            self.generation = gen

        async def release(self) -> None:
            return None

    class MinimalAsyncBrokerDouble:
        def __init__(self) -> None:
            self.next_slot = 0
            self.quarantined: list[int] = []

        async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> MinimalAsyncLease:
            _ = (bind_key, worker_id)
            self.next_slot += 1
            return MinimalAsyncLease(self.next_slot, 1)

        async def quarantine(self, lease: MinimalAsyncLease) -> None:
            self.quarantined.append(lease.slot_index)

    fake_broker = MinimalAsyncBrokerDouble()
    assert isinstance(fake_broker, AsyncBrokerLeaseSource)
    fake_pool = AsyncBrokerPool(
        creator=lambda: SyncDBAPIConnection(driver=SyncSQLiteDriver(), share_pool=False),
        broker=fake_broker,
        pool_key="minimal-async-double",
        pool_size=2,
        max_overflow=0,
    )
    try:
        conn_a = await greenlet_spawn(fake_pool.connect)
        conn_b = await greenlet_spawn(fake_pool.connect)
        b_dbapi = conn_b.dbapi_connection
        await greenlet_spawn(conn_b.close)
        assert b_dbapi is not None
        b_closed_before = b_dbapi.closed
        assert b_closed_before is False
        await greenlet_spawn(fake_pool.dispose)
        assert b_dbapi.closed is True
        assert fake_broker.quarantined == []
        a_dbapi = conn_a.dbapi_connection
        assert a_dbapi is not None
        a_closed_before = a_dbapi.closed
        assert a_closed_before is False
        await greenlet_spawn(conn_a.close)
        assert a_dbapi.closed is True
    finally:
        await greenlet_spawn(fake_pool.dispose)

    rollback_t = AsyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    try:
        should_fail = True

        class FailingAsyncRollbackConnection(AsyncDBAPIConnection):
            async def rollback(self) -> None:
                if should_fail:
                    raise RuntimeError("real async rollback failed")
                await super().rollback()

        async_dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")

        def _create_failing_async() -> Any:
            return SQLAlchemyAsyncConnection(
                async_dbapi,
                cast(
                    "Any",
                    FailingAsyncRollbackConnection(
                        driver=AsyncSQLiteDriver(),
                        broker=rollback_t,
                        lease_managed=True,
                    ),
                ),
            )

        rollback_pool = AsyncBrokerPool(
            creator=_create_failing_async,
            broker=rollback_t,
            pool_key="async-real-rollback",
            pool_size=1,
            max_overflow=0,
            acquire_timeout_ms=50,
            reset_on_return="rollback",
        )
        try:
            bad_conn = await greenlet_spawn(rollback_pool.connect)
            lease = bad_conn.info["vtb_broker_lease"]
            assert bad_conn.driver_connection is not None
            bad_driver_conn = bad_conn.driver_connection._connection
            await greenlet_spawn(bad_conn.close)
            assert bad_driver_conn is not None and bad_driver_conn.closed is True
            assert rollback_t.quarantined_count() == 1
            with pytest.raises(TimeoutError):
                await greenlet_spawn(rollback_pool.connect)
            should_fail = False
            await rollback_t.dispose_quarantined(lease.slot_index, lease.generation)
            ok_conn = await greenlet_spawn(rollback_pool.connect)
            assert ok_conn.driver_connection is not None
            assert ok_conn.driver_connection._connection is not bad_driver_conn
            await greenlet_spawn(ok_conn.close)
        finally:
            await greenlet_spawn(rollback_pool.dispose)
    finally:
        await rollback_t.close()


def test_sync_shm_broker_across_pool_proxy_and_async_transport_rejects_sync() -> None:
    """Verify SyncBrokerTransport across pool/proxy/driver and InterfaceError on sync AsyncBrokerTransport use."""
    sync_transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    async_transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=100))
    pool: SyncBrokerPool | None = None
    async_pool: SyncBrokerPool | None = None
    sqlite_driver = SyncSQLiteDriver(broker=sync_transport)
    sqlspec_sqlite_cfg = SQLiteSyncConfig(path=":memory:", share_pool=False)
    sync_provider: SQLSpecSyncProvider | None = None
    proxy_sync: ProxySyncDriver | None = None
    try:
        lease = sync_transport.acquire(bind_key="direct", worker_id=os.getpid())
        try:
            assert lease.lease_id
            assert sync_transport.metrics().active_leases == 1
        finally:
            lease.release()
        assert sync_transport.metrics().active_leases == 0

        pool = SyncBrokerPool(broker=sync_transport, url="sqlite+vertebra:///%3Amemory%3A", pool_size=1, max_overflow=0)
        assert pool.partition_key is not None
        assert pool.partition_key.endswith(f"#pool-{id(pool)}")
        conn = pool.connect()
        try:
            assert sync_transport.metrics().active_leases == 1
        finally:
            conn.close()
        assert sync_transport.metrics().active_leases == 0

        rows, _cols = sqlite_driver.execute_with_description("SELECT 99")
        assert rows == [(99,)]
        assert sync_transport.metrics().active_leases == 0

        sync_provider = SQLSpecSyncProvider(sqlspec_sqlite_cfg, broker=sync_transport)
        proxy_sync = ProxySyncDriver(sync_provider, broker=sync_transport, pool_name="sync_via_shm")
        assert proxy_sync.select_value("SELECT 55") == 55
        assert sync_transport.metrics().active_leases == 0

        async_pool = SyncBrokerPool(
            broker=async_transport, url="sqlite+vertebra:///%3Amemory%3A", pool_size=1, max_overflow=0
        )
        with pytest.raises(DriverInterfaceError):
            async_pool.connect()
        async_sqlite = SyncSQLiteDriver(broker=async_transport)
        try:
            with pytest.raises(DriverInterfaceError):
                async_sqlite._acquire_broker_lease()
        finally:
            async_sqlite.close()

        async_proxy = ProxySyncDriver(sync_provider, broker=async_transport, pool_name="async_rejected")
        try:
            with pytest.raises(DriverInterfaceError):
                async_proxy._acquire_broker_lease()
        finally:
            async_proxy.close()

        async def _exercise_async_quarantine() -> None:
            q_lease = await async_transport.acquire(bind_key="qasync")
            await async_transport.quarantine(q_lease)
            assert async_transport.quarantined_count() == 1
            await async_transport.dispose_quarantined(q_lease)
            assert async_transport.quarantined_count() == 0

        asyncio.run(_exercise_async_quarantine())
    finally:
        if proxy_sync is not None:
            proxy_sync.close()
        if sync_provider is not None:
            sync_provider.close()
        sqlspec_sqlite_cfg.close_pool()
        sqlite_driver.close()
        if pool is not None:
            pool.dispose()
        if async_pool is not None:
            async_pool.dispose()
        sync_transport.close()
        asyncio.run(async_transport.close())


@pytest.mark.parametrize(
    ("is_async", "expected_default_pool", "expected_broker_base"),
    [
        (False, QueuePool, SyncBrokerPool),
        (True, AsyncAdaptedQueuePool, AsyncBrokerPool),
    ],
)
def test_get_pool_class_broker_query_param(
    monkeypatch: pytest.MonkeyPatch,
    is_async: bool,
    expected_default_pool: type[Any],
    expected_broker_base: type[SyncBrokerPool],
) -> None:
    """Verify ?broker=true resolves DatabaseRegistry.default_broker() or raises ImproperConfigurationError."""
    dialect_cls: Any = AsyncPostgreSQLDialect if is_async else SyncPostgreSQLDialect
    scheme = "postgresql+vertebra_async" if is_async else "postgresql+vertebra"
    assert dialect_cls.get_pool_class(make_url(f"{scheme}://localhost/app")) is expected_default_pool
    assert dialect_cls.get_pool_class(make_url(f"{scheme}://localhost/app?shm_broker=true")) is NullPool

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        bound_cls = dialect_cls.get_pool_class(make_url(f"{scheme}://localhost/app?broker=true"))
        assert issubclass(bound_cls, expected_broker_base)
        assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{scheme}://localhost/app?broker=true"))
    finally:
        fake_broker.close()


def test_broker_pool_reuses_connections_across_checkins(tmp_path: Path) -> None:
    """Verify SyncBrokerPool keeps checked-in DBAPI connections open and reuses them across checkouts."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=50))
    db_path = tmp_path / "reuse.db"
    url = f"sqlite+vertebra:///{db_path}"
    created_conns: list[SyncDBAPIConnection] = []

    def _creator() -> SyncDBAPIConnection:
        conn = SyncDBAPIConnection(url, broker=transport, share_pool=False, lease_managed=True)
        created_conns.append(conn)
        return conn

    pool = SyncBrokerPool(creator=_creator, broker=transport, url=url, pool_size=2, max_overflow=0)
    try:
        for idx in range(4):
            conn = pool.connect()
            try:
                cur = conn.cursor()
                cur.execute("SELECT ?", (idx,))
                assert cur.fetchone() == (idx,)
            finally:
                conn.close()
            assert created_conns[0].closed is False
        assert len(created_conns) == 1

        engine = create_engine(
            url,
            poolclass=SyncBrokerPool.bind_class(broker=transport, url=url),
            pool_size=2,
            max_overflow=0,
        )
        try:
            assert isinstance(engine.pool, SyncBrokerPool)
            assert engine.pool._pool_size == 2
            assert engine.pool._max_overflow == 0
        finally:
            engine.dispose()

        with pytest.raises(ImproperConfigurationError):
            SyncBrokerPool(broker=transport, url=url, pool_size=-1)
        with pytest.raises(ImproperConfigurationError):
            SyncBrokerPool(broker=transport, url=url, max_overflow=-2)
    finally:
        pool.dispose()
        transport.close()


def test_broker_pool_single_reset_on_return_and_quarantine(tmp_path: Path) -> None:
    """Verify Pool delegates reset_on_return once per checkin and quarantines poisoned slots on failure."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0, acquire_timeout_ms=50))
    url = f"sqlite+vertebra:///{tmp_path / 'reset_once.db'}"
    rollback_calls = 0
    fail_next_rollback = False
    created: list[SyncDBAPIConnection] = []

    class _CountingConnection(SyncDBAPIConnection):
        def rollback(self) -> None:
            nonlocal rollback_calls
            rollback_calls += 1
            if fail_next_rollback:
                raise RuntimeError("reset failure")
            super().rollback()

    def _creator() -> _CountingConnection:
        conn = _CountingConnection(driver=SyncSQLiteDriver(), broker=transport, lease_managed=True)
        created.append(conn)
        return conn

    pool = SyncBrokerPool(
        creator=_creator,
        broker=transport,
        url=url,
        pool_size=1,
        max_overflow=0,
        acquire_timeout_ms=50,
        reset_on_return="rollback",
    )
    try:
        c1 = pool.connect()
        c1.close()
        assert rollback_calls == 1
        first_closed_before = created[0].closed
        assert first_closed_before is False

        c2 = pool.connect()
        lease = c2.info["vtb_broker_lease"]
        fail_next_rollback = True
        c2.close()
        assert rollback_calls == 2
        assert created[0].closed is True
        assert transport.quarantined_count() == 1

        fail_next_rollback = False
        transport.dispose_quarantined(lease.slot_index, lease.generation)
        c3 = pool.connect()
        assert len(created) == 2
        assert c3.driver_connection is created[1]
        c3.close()
    finally:
        pool.dispose()
        transport.close()


def test_broker_pool_dispose_keeps_checked_out_and_closes_idle(tmp_path: Path) -> None:
    """Verify pool.dispose() closes idle connections immediately while checked-out connections finish cleanly."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=4, max_overflow=0, acquire_timeout_ms=50))
    url = f"sqlite+vertebra:///{tmp_path / 'dispose_idle.db'}"
    pool = SyncBrokerPool(broker=transport, url=url, pool_size=2, max_overflow=0)
    try:
        conn_a = pool.connect()
        conn_b = pool.connect()
        raw_a = conn_a.dbapi_connection
        raw_b = conn_b.dbapi_connection
        assert raw_a is not None and raw_b is not None

        conn_b.close()
        raw_b_closed_before = raw_b.closed
        assert raw_b_closed_before is False

        pool.dispose()
        assert raw_b.closed is True
        raw_a_closed_before = raw_a.closed
        assert raw_a_closed_before is False
        assert transport.metrics().active_leases == 1

        cur_a = conn_a.cursor()
        cur_a.execute("SELECT 99")
        assert cur_a.fetchone() == (99,)
        cur_a.close()

        conn_a.close()
        assert raw_a.closed is True
        assert transport.metrics().active_leases == 0
    finally:
        pool.dispose()
        transport.close()


async def test_async_broker_pool_in_greenlet_and_unawaited_guard(tmp_path: Path) -> None:
    """Verify AsyncBrokerPool reuses connections in greenlets and emits zero RuntimeWarnings outside greenlet."""
    transport = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    url = f"sqlite+vertebra_async:///{tmp_path / 'async_guard.db'}"
    created: list[Any] = []
    async_dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")

    def _creator() -> SQLAlchemyAsyncConnection:
        conn = AsyncDBAPIConnection(driver=AsyncSQLiteDriver(), broker=transport, lease_managed=True)
        adapted = SQLAlchemyAsyncConnection(async_dbapi, cast("Any", conn))
        created.append(conn)
        return adapted

    pool = AsyncBrokerPool(
        creator=_creator,
        broker=transport,
        url=url,
        pool_size=2,
        max_overflow=0,
        acquire_timeout_ms=50,
    )
    try:
        c1 = await greenlet_spawn(pool.connect)
        await greenlet_spawn(c1.close)
        assert created[0].closed is False

        c2 = await greenlet_spawn(pool.connect)
        assert len(created) == 1
        await greenlet_spawn(c2.close)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", RuntimeWarning)
            with pytest.raises((ImproperConfigurationError, DriverInterfaceError)):
                pool.connect()
            with pytest.raises((ImproperConfigurationError, DriverInterfaceError)):
                pool._release_lease(type("_AsyncLease", (), {"release": _creator})())
            pool.dispose()
        assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
        assert created[0].closed is True
    finally:
        await greenlet_spawn(pool.dispose)
        await transport.close()


def test_broker_pool_rejects_non_conforming_broker_without_quarantine() -> None:
    """Verify SyncBrokerPool, AsyncBrokerPool, bind_class, and broker_creator reject brokers lacking quarantine()."""

    class _AcquireReleaseOnlyBroker:
        def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> object:
            _ = (bind_key, worker_id)
            return object()

        def release(self, lease_id: str) -> bool:
            _ = lease_id
            return True

    bad_broker: Any = _AcquireReleaseOnlyBroker()
    pattern = r"SyncBrokerLeaseSource.*AsyncBrokerLeaseSource"
    with pytest.raises(TypeError, match=pattern):
        SyncBrokerPool(creator=object, broker=bad_broker, pool_key="bad-sync")
    with pytest.raises(TypeError, match=pattern):
        AsyncBrokerPool(creator=object, broker=bad_broker, pool_key="bad-async")
    with pytest.raises(TypeError, match=pattern):
        SyncBrokerPool.bind_class(broker=bad_broker)
    with pytest.raises(TypeError, match=pattern):
        broker_creator("sqlite+vertebra:///:memory:", broker=bad_broker)

    async def _sample_coro() -> None:
        return None

    async def _check_loop_error() -> None:
        coro = _sample_coro()
        with pytest.raises(ImproperConfigurationError, match="SyncBrokerLeaseSource") as exc_info:
            SyncBrokerPool._run_coro_sync(coro)
        assert "quarantine_sync" not in str(exc_info.value)

    asyncio.run(_check_loop_error())


def test_sync_broker_pool_idle_do_get_acquires_lease_lock_once(tmp_path: Path) -> None:
    """Verify SyncBrokerPool._do_get acquires _lease_lock only once on the hot idle-hit path."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0, acquire_timeout_ms=50))
    url = f"sqlite+vertebra:///{tmp_path / 'single_lock.db'}"
    pool = SyncBrokerPool(broker=transport, url=url, pool_size=2, max_overflow=0)
    try:
        conn = pool.connect()
        conn.close()

        lock_entries = 0
        real_lock = pool._lease_lock

        class _CountingLock:
            def __enter__(self) -> bool:
                nonlocal lock_entries
                lock_entries += 1
                return real_lock.__enter__()

            def __exit__(self, *args: Any) -> None:
                real_lock.__exit__(*args)

        pool._lease_lock = cast("threading.Lock", _CountingLock())
        reused = pool._do_get()
        assert lock_entries == 1
        assert reused.info["vtb_dispose_epoch"] == pool._dispose_epoch
        assert id(reused) in pool._entry_leases
        pool._do_return_conn(reused)
    finally:
        pool.dispose()
        transport.close()


def test_resolve_pool_broker_target_accepts_async_broker_lease_source() -> None:
    """_resolve_pool_broker_target accepts AsyncBrokerLeaseSource implementations directly."""

    class _AsyncOnlyLeaseSource:
        async def acquire(self, *, bind_key: str | None = "default", worker_id: int | None = None) -> object:
            _ = (bind_key, worker_id)
            return object()

        async def quarantine(self, lease: object) -> None:
            _ = lease

    source = _AsyncOnlyLeaseSource()
    assert isinstance(source, AsyncBrokerLeaseSource)
    assert _resolve_pool_broker_target(source) is source
