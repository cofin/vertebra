"""Unit tests for Oracle pools, DRCP, leases, single-call routing, and session callbacks."""

import asyncio
import gc
import time
from collections.abc import Mapping, Sequence
from typing import Any, Literal, cast

import pytest

from tests._support import settle
from tests._support.broker import AsyncRecordingBroker, RecordingBroker
from tests._support.sql import CountingAwaitable
from tests._support.sql_adapters.oracle import (
    StubAsyncOracleClient,
    StubAsyncOraclePool,
    StubSyncOracleClient,
    StubSyncOraclePool,
    reserve_closed_local_port,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePool,
    SyncOracleDriver,
    SyncOraclePool,
)
from vertebra.db.adapters.oracle import _native as _oracle
from vertebra.db.adapters.oracle.config import (
    OracleConfig,
)
from vertebra.db.driver import (
    ConnectionFailure,
    InterfaceError,
    OperationalError,
    PoolExhaustedError,
)


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"max_size": 0},
        {"min_size": -1, "max_size": 4},
        {"min_size": 5, "max_size": 2},
        {"acquire_timeout": 0.0},
        {"reset_timeout": -1.0},
        {"close_timeout": 0.0},
    ],
)
def test_oracle_pool_zero_io_init_and_bounds_validation(bad_kwargs: dict[str, Any]) -> None:
    """Verify native `_oracle` SyncOraclePool and AsyncOraclePool construct with zero I/O and validate bounds."""
    start = time.perf_counter()
    pool = _oracle.SyncOraclePool(host="nonexistent.invalid", min_size=1, max_size=4)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    assert elapsed_ms < 25.0
    assert pool.min_size == 1
    assert pool.max_size == 4
    assert pool.size == 0
    assert pool.idle_size == 0
    assert pool.borrowed_size == 0
    pool_closed = pool.closed
    assert pool_closed is False
    stats = pool.stats()
    assert stats == {
        "min_size": 1,
        "max_size": 4,
        "size": 0,
        "idle": 0,
        "idle_size": 0,
        "borrowed": 0,
        "borrowed_size": 0,
        "opening": 0,
        "closed": 0,
    }
    pool.close()
    pool_closed = pool.closed
    assert pool_closed is True
    assert pool.stats()["closed"] == 1

    with pytest.raises((InterfaceError, ValueError)):
        _oracle.SyncOraclePool(host="nonexistent.invalid", **bad_kwargs)
    with pytest.raises((InterfaceError, ValueError)):
        _oracle.AsyncOraclePool(host="nonexistent.invalid", **bad_kwargs)


async def test_native_oracle_pool_fail_loud_connect_rolls_back_opening_slot() -> None:
    """Verify native `_oracle` pools raise ConnectionFailure on dead ports and release reserved opening slots."""
    closed_port = reserve_closed_local_port()
    pool = _oracle.SyncOraclePool(
        host="127.0.0.1",
        port=closed_port,
        min_size=0,
        max_size=1,
        connect_timeout=0.5,
    )
    with pytest.raises((InterfaceError, ValueError)):
        pool.acquire(purity="BOGUS")
    with pytest.raises(ConnectionFailure) as exc_info:
        pool.acquire()
    assert exc_info.value.sqlstate == "08006"
    assert exc_info.value.is_transient is True
    assert pool.size == 0
    assert pool.borrowed_size == 0
    assert pool.idle_size == 0
    pool.close()
    with pytest.raises(InterfaceError):
        pool.acquire()

    apool = _oracle.AsyncOraclePool(
        host="127.0.0.1",
        port=closed_port,
        min_size=0,
        max_size=1,
        connect_timeout=0.5,
    )
    with pytest.raises((InterfaceError, ValueError)):
        await apool.acquire(purity="BOGUS")
    with pytest.raises(ConnectionFailure) as aexc:
        await apool.acquire()
    assert aexc.value.sqlstate == "08006"
    assert aexc.value.is_transient is True
    assert apool.size == 0
    assert apool.borrowed_size == 0
    assert apool.idle_size == 0
    await apool.close()


async def test_oracle_pool_acquire_release_exhaustion_rollback_and_evict() -> None:
    """Verify Python pool facades propagate PoolExhaustedError (53300), rollback dirty leases, and evict."""
    pool = SyncOraclePool(native_pool=StubSyncOraclePool(min_size=0, max_size=1))
    c1 = pool.acquire()
    assert pool.size == 1
    assert pool.borrowed_size == 1
    assert pool.idle_size == 0
    c1.begin()
    in_tx = c1.in_transaction
    assert in_tx is True

    with pytest.raises(PoolExhaustedError) as exc_info:
        pool.acquire(timeout=0.03)
    assert getattr(exc_info.value, "sqlstate", None) == "53300"
    assert getattr(exc_info.value, "is_transient", None) is True

    pool.release(c1)
    in_tx = c1.in_transaction
    assert in_tx is False
    assert ("rollback", None) in cast("StubSyncOracleClient", c1).calls
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1

    reused = pool.acquire()
    assert reused is c1
    pool.release(reused, discard=True)
    assert pool.size == 0
    assert reused.closed is True

    c2 = pool.acquire()
    pool.evict(c2)
    assert pool.size == 0
    assert c2.closed is True
    pool.close()

    apool = AsyncOraclePool(native_pool=StubAsyncOraclePool(min_size=0, max_size=1))
    ac1 = await apool.acquire()
    await ac1.begin()
    with pytest.raises(PoolExhaustedError) as aexc:
        await apool.acquire(timeout=0.03)
    assert getattr(aexc.value, "sqlstate", None) == "53300"
    await apool.release(ac1)
    assert ac1.in_transaction is False
    assert apool.idle_size == 1
    await apool.evict(ac1)
    assert apool.size == 0
    await apool.close()


async def test_oracle_drcp_purity_validation_and_tag_matching() -> None:
    """Verify DRCP cclass, purity (SELF vs NEW), and connection_tag matching on pool checkout."""
    pool = SyncOraclePool(native_pool=StubSyncOraclePool(min_size=0, max_size=2, cclass="VTB_POOL", purity="SELF"))
    c_a = pool.acquire_from_pool()
    c_b = pool.acquire_from_pool()
    assert c_a.cclass == "VTB_POOL"
    assert c_a.purity == "SELF"
    assert c_a.tag_matched is False
    pool.release_to_pool(c_a, connection_tag="TAG_A")
    pool.release_to_pool(c_b, connection_tag="TAG_B")

    matched = pool.acquire_from_pool(connection_tag="TAG_B", purity="SELF")
    assert matched.connection_tag == "TAG_B"
    assert matched.tag_matched is True
    pool.release_to_pool(matched, connection_tag="TAG_B")

    fresh = pool.acquire_from_pool(connection_tag="TAG_B", purity="NEW")
    assert fresh.purity == "NEW"
    assert fresh.tag_matched is False
    assert fresh.connection_tag is None
    pool.release_to_pool(fresh)

    with pytest.raises((InterfaceError, ValueError)):
        pool.acquire(purity="BOGUS")
    pool.close()

    apool = AsyncOraclePool(
        native_pool=StubAsyncOraclePool(min_size=0, max_size=2, cclass="VTB_ASYNC_POOL", purity="SELF")
    )
    ac1 = await apool.acquire_from_pool()
    await apool.release_to_pool(ac1, connection_tag="ASYNC_TAG")
    ac_matched = await apool.acquire_from_pool(connection_tag="ASYNC_TAG", purity="SELF")
    assert ac_matched.tag_matched is True
    assert ac_matched.connection_tag == "ASYNC_TAG"
    await apool.release_to_pool(ac_matched)
    await apool.close()


async def test_python_oracle_pool_lease_and_driver_piggyback() -> None:
    """Verify SyncOraclePool and AsyncOraclePool lease() checkout and driver last_piggyback_frame."""
    one_row = _oracle.OracleQueryResult([_oracle.OracleColumn("VAL", "NUMBER")], [(1,)], rowcount=1)

    sync_native = StubSyncOraclePool(min_size=0, max_size=2)
    with SyncOraclePool(native_pool=sync_native) as pool:
        assert pool.min_size == 0
        assert pool.max_size == 2
        pool_closed = pool.closed
        assert pool_closed is False
        pool_is_closed = pool.is_closed
        assert pool_is_closed is False
        with pool.lease(client_identifier="t-0") as drv:
            assert pool.borrowed_size == 1
            cast("StubSyncOracleClient", drv.client).queued_results.append(one_row)
            drv.set_session_attrs(client_identifier="t-1", module="api")
            assert drv.select_value("SELECT 1 FROM DUAL") == 1
            frame = drv.last_piggyback_frame
            assert frame is not None
            assert frame.startswith(b"\x11\x6e\x02")
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1
    pool_closed = pool.closed
    assert pool_closed is True
    pool_is_closed = pool.is_closed
    assert pool_is_closed is True

    async_native = StubAsyncOraclePool(min_size=0, max_size=2)
    async with AsyncOraclePool(native_pool=async_native) as apool:
        async with apool.lease() as adrv:
            assert apool.borrowed_size == 1
            cast("StubAsyncOracleClient", adrv.client).queued_results.append(one_row)
            adrv.set_session_attrs(client_identifier="t-async", module="worker")
            assert await adrv.select_value("SELECT 1 FROM DUAL") == 1
            aframe = adrv.last_piggyback_frame
            assert aframe is not None
            assert aframe.startswith(b"\x11\x6e\x02")
        assert apool.borrowed_size == 0
        assert apool.idle_size == 1
    assert apool.closed is True


async def test_oracle_driver_transaction_pins_lease_and_guards_child_tasks() -> None:
    """Verify AsyncOracleDriver transaction() pins a dedicated lease and isolates spawned child tasks."""
    ok_res = _oracle.OracleQueryResult([_oracle.OracleColumn("OK", "NUMBER")], [(1,)], rowcount=1)
    async_native = StubAsyncOraclePool(min_size=0, max_size=2)
    async with AsyncOraclePool(native_pool=async_native) as apool:
        driver = AsyncOracleDriver(pool=apool)
        in_tx = driver.in_transaction
        assert in_tx is False

        async with driver.transaction():
            in_tx = driver.in_transaction
            assert in_tx is True
            assert apool.borrowed_size == 1
            pinned_client = driver.client
            await driver.execute("INSERT INTO tx_guard (id, name) VALUES (1, 'parent')")
            assert driver.client is pinned_client

            async def _child_query() -> tuple[bool, int, Any, list[dict[str, Any]]]:
                in_tx = driver.in_transaction
                rows = await driver.select("SELECT 1 AS ok FROM DUAL")
                return in_tx, apool.size, driver.client, rows

            child_client = StubAsyncOracleClient()
            child_client.queued_results.append(ok_res)
            async_native._idle.append(child_client)

            child_in_tx, total_size, child_default_client, child_rows = await asyncio.create_task(_child_query())
            assert child_in_tx is False
            assert child_rows == [{"ok": 1}]
            assert total_size == 2
            assert child_default_client is not pinned_client
            assert apool.borrowed_size == 1
            assert apool.idle_size == 1

            cast("StubAsyncOracleClient", pinned_client).queued_results.append(ok_res)
            assert await driver.select_value("SELECT COUNT(*) FROM tx_guard") == 1

        assert driver.in_transaction is False
        assert apool.borrowed_size == 0
        assert apool.idle_size == 2
        await driver.close()


async def test_oracle_driver_savepoint_and_rollback_to_savepoint() -> None:
    """Verify savepoint, rollback_to_savepoint, release_savepoint, and identifier validation."""
    sync_stub = StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as sync_driver, sync_driver.transaction():
        sync_driver.savepoint("sp_1")
        sync_driver.rollback_to_savepoint("sp_1")
        sync_driver.release_savepoint("sp_1")
        assert list(sync_driver.transaction_events) == [
            "BEGIN",
            "SAVEPOINT sp_1",
            "ROLLBACK TO SAVEPOINT sp_1",
        ]

        with pytest.raises(ValueError, match="savepoint"):
            sync_driver.savepoint("bad;name")
        with pytest.raises(ValueError, match="savepoint"):
            sync_driver.rollback_to_savepoint("bad;name")
        with pytest.raises(ValueError, match="savepoint"):
            sync_driver.release_savepoint("bad;name")

    async_stub = StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as async_driver, async_driver.transaction():
        await async_driver.savepoint("sp_1")
        await async_driver.rollback_to_savepoint("sp_1")
        await async_driver.release_savepoint("sp_1")
        assert list(async_driver.transaction_events) == [
            "BEGIN",
            "SAVEPOINT sp_1",
            "ROLLBACK TO SAVEPOINT sp_1",
        ]

        with pytest.raises(ValueError, match="savepoint"):
            await async_driver.savepoint("bad;name")
        with pytest.raises(ValueError, match="savepoint"):
            await async_driver.rollback_to_savepoint("bad;name")
        with pytest.raises(ValueError, match="savepoint"):
            await async_driver.release_savepoint("bad;name")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_lease_no_broker_runs_no_lease_calls(mode: Literal["sync", "async"]) -> None:
    """Verify ten statements with broker=None never invoke lease attachment or release."""
    stub_cls: Any = {"sync": StubSyncOracleClient, "async": StubAsyncOracleClient}[mode]
    driver_cls: Any = {"sync": SyncOracleDriver, "async": AsyncOracleDriver}[mode]
    stub = stub_cls()
    driver = driver_cls(client=stub, broker=None)
    await settle(mode, driver.connect())
    for _ in range(10):
        stub.queued_results.append(_oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1))
        assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    await settle(mode, driver.close())
    assert stub.attach_lease_calls == 0
    assert stub.release_lease_calls == 1


def test_sync_oracle_driver_lease_pooled_transaction_and_error_discard() -> None:
    """Verify pooled checkout acquires one lease per checkout and releases on commit or fatal error."""
    broker = RecordingBroker()
    raw_pool = StubSyncOraclePool(min_size=0, max_size=2)
    pool = SyncOraclePool(native_pool=raw_pool)
    driver = SyncOracleDriver(pool=pool, broker=broker)

    driver.begin()
    for _ in range(5):
        driver.execute("UPDATE items SET n = n + 1")
    driver.commit()
    assert len(broker.acquire_calls) == 1
    assert len(broker.release_calls) == 1
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1

    fatal_err = OperationalError("ORA-03113: end-of-file on communication channel")
    fatal_err.vendor_code = 3113
    fatal_err.is_transient = True
    raw_pool._idle[0].queued_results.append(fatal_err)
    with pytest.raises(OperationalError, match="ORA-03113"):
        driver.execute("SELECT 1 FROM dual")
    assert len(broker.acquire_calls) == 2
    assert len(broker.release_calls) == 2
    assert pool.borrowed_size == 0
    assert pool.idle_size == 0

    driver.close()
    pool.close()


def test_sync_oracle_driver_lease_pool_attach_failure_releases_client() -> None:
    """Verify a raising lease attach returns the pooled client before propagating."""
    raw_pool = StubSyncOraclePool(min_size=0, max_size=2)
    pool = SyncOraclePool(native_pool=raw_pool)

    class _AsyncBroker:
        async def acquire(
            self,
            *,
            bind_key: str | None = "default",
            worker_id: int | None = None,
        ) -> Any:
            return (bind_key, worker_id)

        async def quarantine(self, lease: Any, /) -> None:
            _ = lease

    driver = SyncOracleDriver(pool=pool, broker=_AsyncBroker())
    with pytest.raises(InterfaceError, match="Async broker transport"):
        driver.execute("SELECT 1 FROM dual")
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1
    driver.close()
    pool.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_lease_unpooled_lifecycle_refusal_and_gc(mode: Literal["sync", "async"]) -> None:
    """Verify single-client lease connect/close, refused acquire, and GC drop release."""
    broker_cls: Any = {"sync": RecordingBroker, "async": AsyncRecordingBroker}[mode]
    stub_cls: Any = {"sync": StubSyncOracleClient, "async": StubAsyncOracleClient}[mode]
    driver_cls: Any = {"sync": SyncOracleDriver, "async": AsyncOracleDriver}[mode]

    broker = broker_cls()
    stub = stub_cls()
    driver = driver_cls(client=stub, broker=broker)
    await settle(mode, driver.connect())
    assert len(broker.acquire_calls) == 1
    assert len(broker.release_calls) == 0
    for _ in range(10):
        stub.queued_results.append(_oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1))
        assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert len(broker.acquire_calls) == 1
    assert len(broker.release_calls) == 0
    await settle(mode, driver.close())
    assert len(broker.acquire_calls) == 1
    assert len(broker.release_calls) == 1

    refusing_broker = broker_cls(refuse=True)
    refused_stub = stub_cls()
    refused_driver = driver_cls(client=refused_stub, broker=refusing_broker)
    with pytest.raises(PoolExhaustedError):
        await settle(mode, refused_driver.connect())
    assert refused_stub.attach_lease_calls == 0
    assert refused_stub.closed
    assert len(refusing_broker.release_calls) == 0
    await settle(mode, refused_driver.close())

    gc_broker = broker_cls()
    gc_driver = driver_cls(client=stub_cls(), broker=gc_broker)
    await settle(mode, gc_driver.connect())
    await settle(mode, gc_driver.execute("UPDATE items SET n = 1"))
    assert len(gc_broker.acquire_calls) == 1
    assert len(gc_broker.release_calls) == 0
    del gc_driver
    gc.collect()
    assert len(gc_broker.release_calls) == 1


@pytest.mark.parametrize(
    "broker_factory",
    [
        RecordingBroker,
        AsyncRecordingBroker,
    ],
)
def test_async_oracle_driver_lease_pooled_transaction_and_cancel(
    broker_factory: type[Any],
) -> None:
    """Verify pooled async checkout acquires one lease per checkout and releases on commit or cancel."""

    async def _run() -> None:
        broker = broker_factory()
        raw_pool = StubAsyncOraclePool(min_size=0, max_size=2)
        pool = AsyncOraclePool(native_pool=raw_pool)
        driver = AsyncOracleDriver(pool=pool, broker=broker)

        await driver.begin()
        for _ in range(5):
            await driver.execute("UPDATE items SET n = n + 1")
        await driver.commit()
        assert len(broker.acquire_calls) == 1
        assert len(broker.release_calls) == 1
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1

        entered = asyncio.Event()

        async def _cancellable_checkout() -> None:
            async with driver.checkout_cursor():
                entered.set()
                await asyncio.Event().wait()

        task = asyncio.create_task(_cancellable_checkout())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(broker.acquire_calls) == 2
        assert len(broker.release_calls) == 2
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1

        await driver.close()
        await pool.close()

    asyncio.run(_run())


_SINGLE_CALL_NATIVE_METHODS: frozenset[str] = frozenset({"fetch_rows", "fetch_dicts", "fetch_value", "execute_dml"})


_SYNC_SINGLE_CALL_CASES: list[tuple[str, str, str, Any]] = [
    ("select", "SELECT 1 AS a FROM dual", "fetch_dicts", [{"a": 1}]),
    ("select_one", "SELECT 1 AS a FROM dual", "fetch_rows", {"a": 1}),
    ("select_one_or_none", "SELECT 1 AS a FROM dual", "fetch_rows", {"a": 1}),
    ("select_value", "SELECT 1 AS a FROM dual", "fetch_value", 1),
    ("execute_with_description", "SELECT 1 AS a FROM dual", "fetch_rows", ([(1,)], ("a",))),
    ("execute_tuples", "SELECT 1 AS a FROM dual", "fetch_rows", [(1,)]),
    ("execute", "UPDATE items SET n = 1", "execute_dml", 2),
    ("execute_dml", "UPDATE items SET n = 1", "execute_dml", (2, None)),
]


def _make_single_call_result(method_name: str) -> _oracle.OracleQueryResult:
    if method_name in {"execute", "execute_dml"}:
        return _oracle.OracleQueryResult([], [], rowcount=2)
    return _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
async def test_oracle_driver_single_call_single_client(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify each sync/async OracleDriver query method makes one native single-call without cursor()."""
    stub: Any = StubSyncOracleClient() if mode == "sync" else _CountingAsyncOracleClient()
    stub.queued_results.append(_make_single_call_result(method_name))
    driver: Any = SyncOracleDriver(client=stub) if mode == "sync" else AsyncOracleDriver(client=stub)

    if mode == "async":

        async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("direct single-client route must not enter _single_call_checked")

        monkeypatch.setattr(driver, "_single_call_checked", _spy_checked)

    result = await settle(mode, getattr(driver, method_name)(sql))

    assert result == expected_result
    single_entries = [kind for kind, _ in stub.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
    assert single_entries == [expected_native]
    assert stub.cursor_calls == []
    if mode == "async":
        assert stub.await_counter == [1]
    await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
async def test_oracle_driver_single_call_pooled_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify pooled sync/async OracleDriver without a broker dispatches directly to native pool single-call methods."""
    raw_pool: Any = (
        StubSyncOraclePool(min_size=0, max_size=2)
        if mode == "sync"
        else _CountingAsyncOraclePool(min_size=0, max_size=2)
    )
    raw_pool.single_call_results.append(_make_single_call_result(method_name))
    pool: Any = SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    driver: Any = SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)

    def _forbid_acquire(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("direct pool route must not acquire from Python")

    monkeypatch.setattr(pool, "acquire", _forbid_acquire)
    monkeypatch.setattr(pool, "acquire_from_pool", _forbid_acquire)
    monkeypatch.setattr(driver, "_acquire_pool_client", _forbid_acquire)
    if mode == "async":
        monkeypatch.setattr(driver, "_single_call_checked", _forbid_acquire)

    result = await settle(mode, getattr(driver, method_name)(sql))

    assert result == expected_result
    assert [entry[0] for entry in raw_pool.single_calls] == [expected_native]
    if mode == "async":
        assert raw_pool.await_counter == [1]
    assert pool.borrowed_size == 0
    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_single_call_pinned_transaction_route(mode: Literal["sync", "async"]) -> None:
    """Verify statements inside begin()/rollback() run on the pinned client without pool single-calls."""
    raw_pool: Any = (
        StubSyncOraclePool(min_size=0, max_size=2)
        if mode == "sync"
        else _CountingAsyncOraclePool(min_size=0, max_size=2)
    )
    if mode == "async":
        raw_pool._idle.append(_CountingAsyncOracleClient())
    pool: Any = SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    driver: Any = SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)

    await settle(mode, driver.begin())
    pinned: Any = driver.client
    pinned.queued_results.extend(
        [
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=3, lastrowid="AAARowId"),
        ]
    )

    assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]
    assert await settle(mode, driver.execute("UPDATE items SET n = 1")) == 2
    assert await settle(mode, driver.execute_dml("UPDATE items SET n = 2")) == (3, "AAARowId")
    await settle(mode, driver.rollback())

    single_entries = [kind for kind, _ in pinned.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
    assert single_entries == ["fetch_dicts", "execute_dml", "execute_dml"]
    assert pinned.cursor_calls == []
    if mode == "async":
        assert pinned.await_counter == [3]
    assert raw_pool.single_calls == []
    assert pool.borrowed_size == 0
    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("route", ["single", "pooled", "pinned"])
async def test_oracle_driver_query_methods_skip_checkout_generators(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    route: str,
) -> None:
    """Verify none of the eight sync or async query methods enter checkout_cursor or _checkout_client."""
    stub_cls: Any = {"sync": StubSyncOracleClient, "async": StubAsyncOracleClient}[mode]
    raw_pool_cls: Any = {"sync": StubSyncOraclePool, "async": StubAsyncOraclePool}[mode]
    pool_cls: Any = {"sync": SyncOraclePool, "async": AsyncOraclePool}[mode]
    driver_cls: Any = {"sync": SyncOracleDriver, "async": AsyncOracleDriver}[mode]

    raw_pool: Any = None
    pool: Any = None
    stub: Any = None
    if route == "single":
        stub = stub_cls()
        driver = driver_cls(client=stub)
    else:
        raw_pool = raw_pool_cls(min_size=0, max_size=2)
        pool = pool_cls(native_pool=raw_pool)
        driver = driver_cls(pool=pool)
        if route == "pinned":
            await settle(mode, driver.begin())

    generator_calls: list[str] = []

    def _spy_checkout_cursor(*args: Any, **kwargs: Any) -> Any:
        generator_calls.append("checkout_cursor")
        raise AssertionError("checkout_cursor must not be entered by query methods")

    def _spy_checkout_client(*args: Any, **kwargs: Any) -> Any:
        generator_calls.append("_checkout_client")
        raise AssertionError("_checkout_client must not be entered by query methods")

    monkeypatch.setattr(driver, "checkout_cursor", _spy_checkout_cursor)
    monkeypatch.setattr(driver, "_checkout_client", _spy_checkout_client)

    target_queue = (
        stub.queued_results
        if stub is not None
        else (driver.client.queued_results if route == "pinned" else raw_pool.single_call_results)
    )
    for method_name, sql, _, expected_result in _SYNC_SINGLE_CALL_CASES:
        target_queue.append(_make_single_call_result(method_name))
        assert await settle(mode, getattr(driver, method_name)(sql)) == expected_result

    assert generator_calls == []
    if route == "pinned":
        await settle(mode, driver.rollback())
    await settle(mode, driver.close())
    if pool is not None:
        await settle(mode, pool.close())


@pytest.mark.parametrize("use_pool", [False, True])
def test_sync_oracle_driver_pending_session_attrs_then_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    use_pool: bool,
) -> None:
    """Verify pending session attributes apply once on first statement, then later statements take the direct route."""
    cfg = OracleConfig(client_identifier="user-7")
    if use_pool:
        raw_pool = StubSyncOraclePool(min_size=0, max_size=2)
        pool = SyncOraclePool(cfg, native_pool=raw_pool)
        driver = SyncOracleDriver(cfg, pool=pool)
        assert raw_pool.created_clients == []

        assert driver.execute("UPDATE items SET n = 1") == 1
        assert driver.last_piggyback_frame is not None
        assert raw_pool.single_calls == []
        assert len(raw_pool.created_clients) == 1
        assert raw_pool.created_clients[0].active_session_attrs["client_identifier"] == "user-7"

        raw_pool.single_call_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
        )
        assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        assert [entry[0] for entry in raw_pool.single_calls] == ["fetch_dicts"]
        driver.close()
        pool.close()
        return

    stub = StubSyncOracleClient()
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(2,)], rowcount=1),
        ]
    )
    set_attr_calls: list[dict[str, str | None]] = []
    orig_set_session_attrs = stub.set_session_attrs

    def _spy_set_session_attrs(**kwargs: Any) -> None:
        set_attr_calls.append(dict(kwargs))
        orig_set_session_attrs(**kwargs)

    monkeypatch.setattr(stub, "set_session_attrs", _spy_set_session_attrs)
    driver = SyncOracleDriver(cfg, client=stub)
    assert set_attr_calls == []

    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert len(set_attr_calls) == 1
    assert stub.active_session_attrs["client_identifier"] == "user-7"
    assert driver.last_piggyback_frame is not None

    assert driver.select("SELECT 2 AS a FROM dual") == [{"a": 2}]
    assert len(set_attr_calls) == 1
    assert stub.cursor_calls == []
    driver.close()


def test_sync_oracle_driver_pooled_broker_autocommit_leases_and_fatal_discard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify pooled driver with broker acquires one lease per autocommit statement and discards on ORA-03113."""
    broker = RecordingBroker()
    raw_pool = StubSyncOraclePool(min_size=0, max_size=2)
    pool = SyncOraclePool(native_pool=raw_pool)
    driver = SyncOracleDriver(pool=pool, broker=broker)

    release_discards: list[bool] = []
    original_release = pool.release_to_pool

    def _spy_release(client: Any, **kwargs: Any) -> None:
        release_discards.append(bool(kwargs.get("discard", False)))
        original_release(client, **kwargs)

    monkeypatch.setattr(pool, "release_to_pool", _spy_release)

    assert driver.execute("UPDATE items SET n = 1") == 1
    raw_pool._idle[0].queued_results.append(
        _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
    )
    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    raw_pool._idle[0].queued_results.append(
        _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(9,)], rowcount=1)
    )
    assert driver.select_value("SELECT 9 AS a FROM dual") == 9

    assert len(broker.acquire_calls) == 3
    assert len(broker.release_calls) == 3
    assert raw_pool.single_calls == []
    assert release_discards == [False, False, False]

    fatal_err = OperationalError("ORA-03113: end-of-file on communication channel")
    fatal_err.vendor_code = 3113
    fatal_err.is_transient = True
    raw_pool._idle[0].queued_results.append(fatal_err)
    with pytest.raises(OperationalError, match="ORA-03113"):
        driver.execute("SELECT 1 FROM dual")

    assert len(broker.acquire_calls) == 4
    assert len(broker.release_calls) == 4
    assert release_discards == [False, False, False, True]
    assert pool.idle_size == 0
    assert pool.borrowed_size == 0
    driver.close()
    pool.close()


class _CountingAsyncOracleClient(StubAsyncOracleClient):
    """Async client double returning `CountingAwaitable` from plain `def` single-call methods."""

    def __init__(self, *, counter: list[int] | None = None) -> None:
        super().__init__()
        self.await_counter: list[int] = counter if counter is not None else [0]

    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
        list_names: bool = False,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOracleClient.fetch_rows`."""
        return CountingAwaitable(
            super().fetch_rows(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
                list_names=list_names,
            ),
            self.await_counter,
        )

    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOracleClient.fetch_dicts`."""
        return CountingAwaitable(
            super().fetch_dicts(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )

    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOracleClient.fetch_value`."""
        return CountingAwaitable(
            super().fetch_value(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )

    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOracleClient.execute_dml`."""
        return CountingAwaitable(
            super().execute_dml(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )


class _CountingAsyncOraclePool(StubAsyncOraclePool):
    """Async pool double returning `CountingAwaitable` from plain `def` single-call methods."""

    def __init__(self, *, min_size: int = 0, max_size: int = 2) -> None:
        super().__init__(min_size=min_size, max_size=max_size)
        self.await_counter: list[int] = [0]

    def fetch_rows(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
        list_names: bool = False,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOraclePool.fetch_rows`."""
        return CountingAwaitable(
            super().fetch_rows(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
                list_names=list_names,
            ),
            self.await_counter,
        )

    def fetch_dicts(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOraclePool.fetch_dicts`."""
        return CountingAwaitable(
            super().fetch_dicts(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )

    def fetch_value(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOraclePool.fetch_value`."""
        return CountingAwaitable(
            super().fetch_value(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )

    def execute_dml(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = (),
        *,
        out_binds: Mapping[str, str] | Sequence[str] | None = None,
        enable_uuid_binary: bool = True,
        fetch_decimals: bool = False,
        vector_return_format: str = "list",
        enable_lowercase_column_names: bool = True,
    ) -> Any:
        """Return a counted awaitable delegating to `StubAsyncOraclePool.execute_dml`."""
        return CountingAwaitable(
            super().execute_dml(
                sql,
                params,
                out_binds=out_binds,
                enable_uuid_binary=enable_uuid_binary,
                fetch_decimals=fetch_decimals,
                vector_return_format=vector_return_format,
                enable_lowercase_column_names=enable_lowercase_column_names,
            ),
            self.await_counter,
        )


@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
async def test_async_oracle_driver_single_call_pinned_each_method(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify each AsyncOracleDriver query method awaits one native single-call on a pinned transaction client."""
    raw_pool = _CountingAsyncOraclePool(min_size=0, max_size=2)
    counting_client = _CountingAsyncOracleClient()
    raw_pool._idle.append(counting_client)
    pool = AsyncOraclePool(native_pool=raw_pool)
    driver = AsyncOracleDriver(pool=pool)

    await driver.begin()
    assert cast("Any", driver.client) is counting_client
    counting_client.queued_results.append(_make_single_call_result(method_name))

    async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("pinned direct route must not enter _single_call_checked")

    monkeypatch.setattr(driver, "_single_call_checked", _spy_checked)

    result = await getattr(driver, method_name)(sql)
    await driver.rollback()

    assert result == expected_result
    single_entries = [kind for kind, _ in counting_client.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
    assert single_entries == [expected_native]
    assert counting_client.cursor_calls == []
    assert counting_client.await_counter == [1]
    assert raw_pool.single_calls == []
    assert raw_pool.await_counter == [0]
    assert pool.borrowed_size == 0
    await driver.close()
    await pool.close()


@pytest.mark.parametrize("use_pool", [False, True])
def test_async_oracle_driver_pending_session_attrs_then_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    use_pool: bool,
) -> None:
    """Verify async pending session attributes apply once, then later statements take the direct route."""

    async def _run() -> None:
        cfg = OracleConfig(client_identifier="user-7")
        if use_pool:
            raw_pool = _CountingAsyncOraclePool(min_size=0, max_size=2)
            pool = AsyncOraclePool(cfg, native_pool=raw_pool)
            driver = AsyncOracleDriver(cfg, pool=pool)
            assert raw_pool.created_clients == []

            assert await driver.execute("UPDATE items SET n = 1") == 1
            assert driver.last_piggyback_frame is not None
            assert raw_pool.single_calls == []
            assert len(raw_pool.created_clients) == 1
            assert raw_pool.created_clients[0].active_session_attrs["client_identifier"] == "user-7"

            checked_calls: list[str] = []

            async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
                checked_calls.append("checked")
                raise AssertionError("subsequent pooled statements must take the direct route")

            monkeypatch.setattr(driver, "_single_call_checked", _spy_checked)
            raw_pool.single_call_results.append(
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
            )
            assert await driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
            assert [entry[0] for entry in raw_pool.single_calls] == ["fetch_dicts"]
            assert raw_pool.await_counter == [1]
            assert checked_calls == []
            await driver.close()
            await pool.close()
            return

        stub = _CountingAsyncOracleClient()
        stub.queued_results.extend(
            [
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(2,)], rowcount=1),
            ]
        )
        set_attr_calls: list[dict[str, str | None]] = []
        orig_set_session_attrs = stub.set_session_attrs

        def _spy_set_session_attrs(**kwargs: Any) -> None:
            set_attr_calls.append(dict(kwargs))
            orig_set_session_attrs(**kwargs)

        monkeypatch.setattr(stub, "set_session_attrs", _spy_set_session_attrs)
        driver = AsyncOracleDriver(cfg, client=stub)
        assert set_attr_calls == []

        assert await driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        assert len(set_attr_calls) == 1
        assert stub.active_session_attrs["client_identifier"] == "user-7"
        assert driver.last_piggyback_frame is not None

        checked_calls = []

        async def _spy_checked_single(*args: Any, **kwargs: Any) -> Any:
            checked_calls.append("checked")
            raise AssertionError("subsequent single-client statements must take the direct route")

        monkeypatch.setattr(driver, "_single_call_checked", _spy_checked_single)
        assert await driver.select("SELECT 2 AS a FROM dual") == [{"a": 2}]
        assert len(set_attr_calls) == 1
        assert checked_calls == []
        assert stub.cursor_calls == []
        assert stub.await_counter == [2]
        await driver.close()

    asyncio.run(_run())


def test_async_oracle_driver_pooled_broker_autocommit_cancel_and_fatal_discard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify pooled async broker leases per autocommit statement, cancel cleanup, and ORA-03113 discard."""

    async def _run() -> None:
        broker = AsyncRecordingBroker()
        raw_pool = StubAsyncOraclePool(min_size=0, max_size=2)
        pool = AsyncOraclePool(native_pool=raw_pool)
        driver = AsyncOracleDriver(pool=pool, broker=broker)

        release_discards: list[bool] = []
        original_release = pool.release_to_pool

        async def _spy_release(client: Any, **kwargs: Any) -> None:
            release_discards.append(bool(kwargs.get("discard", False)))
            await original_release(client, **kwargs)

        monkeypatch.setattr(pool, "release_to_pool", _spy_release)

        assert await driver.execute("UPDATE items SET n = 1") == 1
        raw_pool._idle[0].queued_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
        )
        assert await driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        raw_pool._idle[0].queued_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(9,)], rowcount=1)
        )
        assert await driver.select_value("SELECT 9 AS a FROM dual") == 9

        assert len(broker.acquire_calls) == 3
        assert len(broker.release_calls) == 3
        assert raw_pool.single_calls == []
        assert release_discards == [False, False, False]

        entered = asyncio.Event()
        idle_client = raw_pool._idle[0]
        original_fetch_value = idle_client.fetch_value

        async def _blocking_fetch_value(*args: Any, **kwargs: Any) -> Any:
            entered.set()
            await asyncio.Event().wait()
            return await original_fetch_value(*args, **kwargs)

        monkeypatch.setattr(idle_client, "fetch_value", _blocking_fetch_value)
        task = asyncio.create_task(driver.select_value("SELECT 1 FROM dual"))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        monkeypatch.setattr(idle_client, "fetch_value", original_fetch_value)

        assert len(broker.acquire_calls) == 4
        assert len(broker.release_calls) == 4
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1

        fatal_err = OperationalError("ORA-03113: end-of-file on communication channel")
        fatal_err.vendor_code = 3113
        fatal_err.is_transient = True
        raw_pool._idle[0].queued_results.append(fatal_err)
        with pytest.raises(OperationalError, match="ORA-03113"):
            await driver.execute("SELECT 1 FROM dual")

        assert len(broker.acquire_calls) == 5
        assert len(broker.release_calls) == 5
        assert release_discards == [False, False, False, False, True]
        assert pool.idle_size == 0
        assert pool.borrowed_size == 0
        await driver.close()
        await pool.close()

    asyncio.run(_run())


async def test_oracle_pool_checkout_session_callbacks_and_driver_close() -> None:
    """Verify pool checkout session callbacks and driver close work directly on typed fakes."""
    sync_events: list[str | None] = []

    def _sync_cb(conn: Any, tag: str | None) -> None:
        _ = conn
        sync_events.append(tag)

    sync_cfg = OracleConfig(session_callback=_sync_cb)
    with SyncOraclePool(sync_cfg, native_pool=StubSyncOraclePool(min_size=0, max_size=2)) as sync_pool:
        c1 = sync_pool.acquire(connection_tag="alpha")
        assert sync_events == ["alpha"]
        sync_pool.release(c1, connection_tag="alpha")
        c2 = sync_pool.acquire(connection_tag="alpha")
        assert c2 is c1
        assert sync_events == ["alpha"]
        sync_pool.release(c2, connection_tag="alpha")
        c3 = sync_pool.acquire(connection_tag="beta")
        assert sync_events == ["alpha", "beta"]
        sync_pool.release(c3, connection_tag="beta")

    sync_stub = StubSyncOracleClient()
    sync_drv = SyncOracleDriver(sync_cfg, client=sync_stub)
    sync_drv.connect()
    assert sync_events == ["alpha", "beta", None]
    sync_drv.close()
    assert sync_drv.closed is True
    assert sync_stub.closed is True

    async_events: list[str | None] = []

    async def _async_cb(conn: Any, tag: str | None) -> None:
        _ = conn
        async_events.append(tag)

    async_cfg = OracleConfig(session_callback=_async_cb)
    async with AsyncOraclePool(async_cfg, native_pool=StubAsyncOraclePool(min_size=0, max_size=2)) as async_pool:
        ac1 = await async_pool.acquire(connection_tag="alpha")
        assert async_events == ["alpha"]
        await async_pool.release(ac1, connection_tag="alpha")
        ac2 = await async_pool.acquire(connection_tag="alpha")
        assert ac2 is ac1
        assert async_events == ["alpha"]
        await async_pool.release(ac2, connection_tag="alpha")
        ac3 = await async_pool.acquire(connection_tag="beta")
        assert async_events == ["alpha", "beta"]
        await async_pool.release(ac3, connection_tag="beta")

    async_stub = StubAsyncOracleClient()
    async_drv = AsyncOracleDriver(async_cfg, client=async_stub)
    await async_drv.connect()
    assert async_events == ["alpha", "beta", None]
    await async_drv.close()
    assert async_drv.closed is True
    assert async_stub.closed is True


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("rollback_fails", [False, True])
async def test_oracle_driver_close_rolls_back_uncommitted_pooled_transaction(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    rollback_fails: bool,
) -> None:
    """Verify driver.close() rolls back pinned uncommitted pooled transactions before releasing to the pool."""
    raw_pool: StubSyncOraclePool | StubAsyncOraclePool = (
        StubSyncOraclePool(min_size=0, max_size=2) if mode == "sync" else StubAsyncOraclePool(min_size=0, max_size=2)
    )
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    await settle(mode, driver.begin())
    await settle(mode, driver.execute("INSERT INTO items (n) VALUES (1)"))
    pinned_client = raw_pool.created_clients[0]
    assert pinned_client.in_transaction is True

    events: list[str] = []
    orig_rollback = pinned_client.rollback
    orig_release = raw_pool.release_to_pool
    release_discards: list[bool] = []

    if mode == "sync":

        def _spy_rollback_sync() -> None:
            events.append("rollback")
            if rollback_fails:
                raise OperationalError("ORA-03113: rollback transport lost")
            orig_rollback()

        def _spy_release_sync(client: Any, **kwargs: Any) -> None:
            events.append("release")
            release_discards.append(bool(kwargs.get("discard", False)))
            orig_release(client, **kwargs)

        monkeypatch.setattr(pinned_client, "rollback", _spy_rollback_sync)
        monkeypatch.setattr(raw_pool, "release_to_pool", _spy_release_sync)
    else:

        async def _spy_rollback_async() -> None:
            events.append("rollback")
            if rollback_fails:
                raise OperationalError("ORA-03113: rollback transport lost")
            await cast("Any", orig_rollback())

        async def _spy_release_async(client: Any, **kwargs: Any) -> None:
            events.append("release")
            release_discards.append(bool(kwargs.get("discard", False)))
            await cast("Any", orig_release(client, **kwargs))

        monkeypatch.setattr(pinned_client, "rollback", _spy_rollback_async)
        monkeypatch.setattr(raw_pool, "release_to_pool", _spy_release_async)

    await settle(mode, driver.close())

    assert events == ["rollback", "release"]
    assert release_discards == [rollback_fails]
    assert bool(pinned_client.closed) is rollback_fails
    if rollback_fails:
        assert pool.idle_size == 0
    else:
        assert pool.idle_size == 1
        assert pinned_client.in_transaction is False

    await settle(mode, pool.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_execute_with_description_list_names(mode: Literal["sync", "async"]) -> None:
    """`execute_with_description` returns list column names when `list_names=True`."""
    stub: Any = StubSyncOracleClient() if mode == "sync" else _CountingAsyncOracleClient()
    stub.queued_results.append(_make_single_call_result("execute_with_description"))
    stub.queued_results.append(_make_single_call_result("execute_with_description"))
    driver: Any = SyncOracleDriver(client=stub) if mode == "sync" else AsyncOracleDriver(client=stub)
    try:
        rows, cols = await settle(mode, driver.execute_with_description("SELECT 1 AS a FROM dual"))
        assert rows == [(1,)]
        assert cols == ("a",)
        list_rows, list_cols = await settle(
            mode, driver.execute_with_description("SELECT 1 AS a FROM dual", list_names=True)
        )
        assert list_rows == [(1,)]
        assert list_cols == ["a"]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_non_pooled_failed_commit_keeps_in_transaction(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-fatal commit failure on a non-pooled Oracle driver leaves `in_transaction` True until rollback."""
    stub: Any = StubSyncOracleClient() if mode == "sync" else StubAsyncOracleClient()
    driver: Any = SyncOracleDriver(client=stub) if mode == "sync" else AsyncOracleDriver(client=stub)
    try:
        await settle(mode, driver.begin())
        assert driver.in_transaction is True

        if mode == "sync":

            def _fail_commit_sync() -> None:
                raise OperationalError("ORA-02091: transaction rolled back deferred constraint")

            monkeypatch.setattr(stub, "commit", _fail_commit_sync)
        else:

            async def _fail_commit_async() -> None:
                raise OperationalError("ORA-02091: transaction rolled back deferred constraint")

            monkeypatch.setattr(stub, "commit", _fail_commit_async)

        with pytest.raises(OperationalError, match="ORA-02091"):
            await settle(mode, driver.commit())
        assert driver.in_transaction is True

        await settle(mode, driver.rollback())
        assert driver.in_transaction is False
    finally:
        await settle(mode, driver.close())
