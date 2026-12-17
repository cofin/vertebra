"""Unit tests for Oracle drivers, pools, relay, leases, single-call routing, and session context."""

import asyncio
import gc
import importlib
import inspect
import io
import sys
import time
import zipfile
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

import pyarrow as pa
import pytest
from sqlspec import StatementStack
from sqlspec.core.parameters import ParameterStyle

import vertebra._oracle as _oracle
from tests.unit.db._doubles import AsyncRecordingBroker, CountingAwaitable, RecordingBroker, settle
from tests.unit.db.adapters.oracle._doubles import (
    _AsyncDriverDouble,
    _EmployeeRow,
    _reserve_closed_local_port,
    _StubAsyncOracleClient,
    _StubAsyncOraclePool,
    _StubSyncOracleClient,
    _StubSyncOraclePool,
    _SyncDriverDouble,
)
from vertebra.db.adapters.oracle import (
    OSON_MAGIC,
    AsyncOracleDriver,
    AsyncOraclePool,
    OracleConnectDescriptor,
    OracleEmbeddingPushdown,
    OracleWallet,
    SyncOracleDriver,
    SyncOraclePool,
    parse_tnsnames_ora,
    resolve_tns_alias,
)
from vertebra.db.adapters.oracle.config import (
    OracleConfig,
    OracleDriverFeatures,
    OracleSessionAttrs,
)
from vertebra.db.adapters.oracle.core import OracleCore
from vertebra.db.arrow import ArrowCursor
from vertebra.db.driver import (
    ConnectionFailure,
    IntegrityError,
    InterfaceError,
    NotFoundError,
    OperationalError,
    PoolExhaustedError,
    ProgrammingError,
)
from vertebra.db.rls import AsyncTenantConnectionScope, SyncTenantConnectionScope, TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncDriver,
    OracleSyncConfig,
    OracleSyncDriver,
)
from vertebra.typing import (
    ImproperConfigurationError,
    VertebraError,
)

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.parametrize(
    ("bad_kwargs", "match_substr"),
    [
        ({"port": 0}, "port"),
        ({"purity": "SHARED"}, "purity"),
        ({"auth_mode": "kerberos"}, "auth_mode"),
        ({"connect_timeout": -5.0}, "connect_timeout"),
    ],
)
def test_oracle_native_client_constructor_validation_and_immutability(
    bad_kwargs: dict[str, Any],
    match_substr: str,
) -> None:
    """Verify zero-I/O constructor validation, GIL_USED=False, and immutable PyO3 types."""
    assert _oracle.GIL_USED is False

    sync_client = _oracle.SyncOracleClient(
        host="nonexistent.invalid",
        port=1521,
        service_name="FREEPDB1",
        user="hr",
        password="pw",
    )
    is_closed = sync_client.closed
    assert is_closed is False
    assert sync_client.in_transaction is False
    sync_client.close()
    is_closed = sync_client.closed
    assert is_closed is True

    attr_name = "_custom_attr"
    with pytest.raises(TypeError):
        setattr(_oracle.SyncOracleClient, attr_name, 1)
    with pytest.raises(TypeError):
        setattr(_oracle.AsyncOracleClient, attr_name, 1)

    with pytest.raises(InterfaceError, match=match_substr):
        _oracle.SyncOracleClient(**bad_kwargs)
    with pytest.raises(InterfaceError, match=match_substr):
        _oracle.AsyncOracleClient(**bad_kwargs)


def test_sync_oracle_client_fail_loud_connect_local_state_and_post_close() -> None:
    """Verify SyncOracleClient fails loud on unreachable ports and preserves local state invariants."""
    closed_port = _reserve_closed_local_port()
    client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=closed_port,
        service_name="FREEPDB1",
        user="hr",
        password="pw",
        connect_timeout=0.5,
    )
    client.cancel()

    with pytest.raises(ConnectionFailure) as conn_exc:
        client.connect()
    assert issubclass(ConnectionFailure, OperationalError)
    assert conn_exc.value.sqlstate == "08006"
    assert conn_exc.value.is_transient is True

    in_tx = client.in_transaction
    assert in_tx is False
    client.begin()
    in_tx = client.in_transaction
    assert in_tx is True
    client.commit()
    in_tx = client.in_transaction
    assert in_tx is False

    client.begin()
    in_tx = client.in_transaction
    assert in_tx is True
    client.rollback()
    in_tx = client.in_transaction
    assert in_tx is False

    with pytest.raises(ProgrammingError) as sp_exc:
        client.savepoint("sp;drop")
    assert sp_exc.value.sqlstate == "42000"

    with pytest.raises(OperationalError) as missing_sp_exc:
        client.rollback_to_savepoint("sp_missing")
    assert missing_sp_exc.value.vendor_code == 1086

    assert client.execute_many("INSERT INTO items (id) VALUES (:1)", []) == 0

    client.close()
    assert client.closed is True
    client.close()
    client.cancel()
    with pytest.raises(InterfaceError, match="closed"):
        client.execute("SELECT 1 FROM DUAL")


@pytest.mark.anyio
async def test_async_oracle_client_drainer_fail_loud_connect_and_lifecycle() -> None:
    """Verify AsyncOracleClient completion drainer, fail-loud connect(), and post-close checks."""
    closed_port = _reserve_closed_local_port()
    client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=closed_port,
        service_name="FREEPDB1",
        user="hr",
        password="pw",
        connect_timeout=0.5,
    )
    await client.begin()
    in_tx = client.in_transaction
    assert in_tx is True

    loop = asyncio.get_running_loop()
    assert hasattr(loop, "_vertebra_oracle_completion_drainer")

    await client.commit()
    in_tx = client.in_transaction
    assert in_tx is False
    await client.begin()
    await client.rollback()
    in_tx = client.in_transaction
    assert in_tx is False
    assert await client.execute_many("INSERT INTO items (id) VALUES (:1)", []) == 0

    with pytest.raises(ProgrammingError) as sp_exc:
        await client.savepoint("sp;drop")
    assert sp_exc.value.sqlstate == "42000"

    with pytest.raises(ConnectionFailure) as conn_exc:
        await client.connect()
    assert conn_exc.value.sqlstate == "08006"
    assert conn_exc.value.is_transient is True

    client.cancel()
    await client.close()
    assert client.closed is True
    with pytest.raises(InterfaceError, match="closed"):
        await client.execute("SELECT 1 FROM DUAL")


@pytest.mark.anyio
async def test_oracle_execute_many_batches_and_empty_short_circuit() -> None:
    """Verify execute_many dispatches a single batch call and short-circuits empty inputs."""
    batch = [(1, "a"), (2, "b"), (3, "c")]
    sync_stub = _StubSyncOracleClient()
    sync_driver = SyncOracleDriver(client=sync_stub)
    assert sync_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", []) == 0
    assert sync_stub.calls == []
    assert sync_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", batch) == 3
    assert len(sync_stub.calls) == 1
    assert sync_stub.calls[0][0] == "execute_many"
    assert sync_stub.calls[0][1]["params_seq"] == [[1, "a"], [2, "b"], [3, "c"]]
    sync_driver.close()

    async_stub = _StubAsyncOracleClient()
    async_driver = AsyncOracleDriver(client=async_stub)
    assert await async_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", []) == 0
    assert async_stub.calls == []
    assert await async_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", batch) == 3
    assert len(async_stub.calls) == 1
    assert async_stub.calls[0][0] == "execute_many"
    await async_driver.close()


@pytest.mark.anyio
async def test_oracle_lowercase_column_names_toggle() -> None:
    """Verify enable_lowercase_column_names=True (default) vs False across description, dicts, and structs."""
    query = "SELECT 1 AS EMPLOYEE_ID, 'Ada' AS FIRST_NAME FROM DUAL"
    raw_res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
        [(1, "Ada")],
        rowcount=1,
    )

    lower_stub = _StubSyncOracleClient()
    lower_stub.queued_results.extend([raw_res, raw_res, raw_res])
    lower_driver = SyncOracleDriver(
        OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=True)),
        client=lower_stub,
    )
    rows, cols = lower_driver.execute_with_description(query)
    assert cols == ("employee_id", "first_name")
    assert rows == [(1, "Ada")]
    assert lower_driver.select(query) == [{"employee_id": 1, "first_name": "Ada"}]
    assert lower_driver.select(query, schema_type=_EmployeeRow) == [_EmployeeRow(employee_id=1, first_name="Ada")]
    lower_driver.close()

    upper_stub = _StubSyncOracleClient()
    upper_stub.queued_results.extend([raw_res, raw_res])
    upper_driver = SyncOracleDriver(
        OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=False)),
        client=upper_stub,
    )
    rows_u, cols_u = upper_driver.execute_with_description(query)
    assert cols_u == ("EMPLOYEE_ID", "FIRST_NAME")
    assert rows_u == [(1, "Ada")]
    assert upper_driver.select(query) == [{"EMPLOYEE_ID": 1, "FIRST_NAME": "Ada"}]
    upper_driver.close()

    async_stub = _StubAsyncOracleClient()
    async_stub.queued_results.extend([raw_res, raw_res])
    async_upper = AsyncOracleDriver(
        OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=False)),
        client=async_stub,
    )
    _, acols_u = await async_upper.execute_with_description(query)
    assert acols_u == ("EMPLOYEE_ID", "FIRST_NAME")
    assert await async_upper.select(query) == [{"EMPLOYEE_ID": 1, "FIRST_NAME": "Ada"}]
    await async_upper.close()


@pytest.mark.anyio
async def test_oracle_arrow59_inline_and_shm_escalation() -> None:
    """Verify inline vs VTBARROW SHM escalation across SyncOracleDriver and AsyncOracleDriver."""
    query = "SELECT LEVEL AS ID, 'item_' AS NAME FROM DUAL CONNECT BY LEVEL <= 5"
    sample_rows = [(idx, f"item_{idx}") for idx in range(1, 6)]
    sample_cols = ("ID", "NAME")

    sync_stub = _StubSyncOracleClient()
    sync_stub.queued_arrow.extend([(sample_rows, sample_cols), (sample_rows, sample_cols)])
    sync_driver = SyncOracleDriver(client=sync_stub)
    with sync_driver.select_to_arrow(query, force_shm=False) as inline_cur:
        assert inline_cur.used_shm is False
        assert len(inline_cur) == 5
        inline_tbl = pa.ipc.open_stream(pa.py_buffer(inline_cur.buffer_view())).read_all()
        assert inline_tbl.column_names == ["id", "name"]
        assert inline_tbl.num_rows == 5

    with sync_driver.select_to_arrow(query, force_shm=True) as shm_cur:
        assert shm_cur.used_shm is True
        assert len(shm_cur) == 5
        shm_tbl = pa.ipc.open_stream(pa.py_buffer(shm_cur.buffer_view())).read_all()
        assert shm_tbl.column_names == ["id", "name"]
        assert shm_tbl.to_pydict()["id"] == [1, 2, 3, 4, 5]
    sync_driver.close()

    async_stub = _StubAsyncOracleClient()
    async_stub.queued_arrow.extend([(sample_rows, sample_cols), (sample_rows, sample_cols)])
    async_driver = AsyncOracleDriver(client=async_stub)
    with await async_driver.select_to_arrow(query, force_shm=False) as a_inline:
        assert a_inline.used_shm is False
        assert len(a_inline) == 5

    with await async_driver.select_to_arrow(query, force_shm=True) as a_shm:
        assert a_shm.used_shm is True
        assert len(a_shm) == 5
        ashm_tbl = pa.ipc.open_stream(pa.py_buffer(a_shm.buffer_view())).read_all()
        assert ashm_tbl.column_names == ["id", "name"]
        assert ashm_tbl.num_rows == 5
    await async_driver.close()


@pytest.mark.anyio
async def test_oracle_stream_arrow_batches_sync_and_async() -> None:
    """Verify stream_arrow_batches yields chunked ArrowCursor batches with matching IPC streams."""
    query = "SELECT LEVEL AS ID, 'item' AS NAME FROM DUAL CONNECT BY LEVEL <= 5"
    res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("NAME", "VARCHAR2")],
        [(idx, "item") for idx in range(1, 6)],
        rowcount=5,
    )

    sync_stub = _StubSyncOracleClient()
    sync_stub.queued_results.append(res)
    sync_driver = SyncOracleDriver(client=sync_stub)
    sync_batches = list(sync_driver.stream_arrow_batches(query, batch_size=2))
    assert [len(b) for b in sync_batches] == [2, 2, 1]
    assert sum(len(b.buffer_view()) for b in sync_batches) > 0
    sync_driver.close()

    async_stub = _StubAsyncOracleClient()
    async_stub.queued_results.append(res)
    async_driver = AsyncOracleDriver(client=async_stub)
    async_lengths: list[int] = []
    async for batch in async_driver.stream_arrow_batches(query, batch_size=2):
        with batch:
            async_lengths.append(len(batch))
            assert len(batch.buffer_view()) > 0
    assert async_lengths == [2, 2, 1]
    await async_driver.close()


@pytest.mark.anyio
async def test_oracle_load_from_arrow_direct_path_and_identifier_validation() -> None:
    """Verify load_from_arrow APPEND_VALUES hint precedence, empty short-circuit, and identifier validation."""
    table = pa.Table.from_pydict({"id": [1, 2], "name": ["a", "b"]})
    empty_table = pa.Table.from_pydict({"id": [], "name": []})

    sync_stub = _StubSyncOracleClient()
    sync_driver = SyncOracleDriver(client=sync_stub)
    assert sync_driver.load_from_arrow("items", empty_table) == 0
    assert sync_stub.calls == []
    assert sync_driver.load_from_arrow("hr.items", table, direct_path=True) == 2
    assert sync_stub.calls[0][1]["sql"] == "INSERT /*+ APPEND_VALUES */ INTO hr.items (id, name) VALUES (:1, :2)"
    assert sync_driver.load_from_arrow("items", [{"id": 3, "name": "c"}], direct_path=False) == 1
    assert sync_stub.calls[1][1]["sql"] == "INSERT INTO items (id, name) VALUES (:1, :2)"

    with pytest.raises((ValueError, ProgrammingError)):
        sync_driver.load_from_arrow("bad;table", table)
    with pytest.raises((ValueError, ProgrammingError)):
        sync_driver.load_from_arrow("items", table, columns=("id", "bad;col"))
    sync_driver.close()

    async_stub = _StubAsyncOracleClient()
    async_driver = AsyncOracleDriver(client=async_stub)
    assert await async_driver.load_from_arrow("items", empty_table) == 0
    assert await async_driver.load_from_arrow("items", table, direct_path=True) == 2
    assert async_stub.calls[0][1]["sql"] == "INSERT /*+ APPEND_VALUES */ INTO items (id, name) VALUES (:1, :2)"
    with pytest.raises((ValueError, ProgrammingError)):
        await async_driver.load_from_arrow("bad;table", table)
    await async_driver.close()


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


@pytest.mark.anyio
async def test_native_oracle_pool_fail_loud_connect_rolls_back_opening_slot() -> None:
    """Verify native `_oracle` pools raise ConnectionFailure on dead ports and release reserved opening slots."""
    closed_port = _reserve_closed_local_port()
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


@pytest.mark.anyio
async def test_oracle_pool_acquire_release_exhaustion_rollback_and_evict() -> None:
    """Verify Python pool facades propagate PoolExhaustedError (53300), rollback dirty leases, and evict."""
    pool = SyncOraclePool(native_pool=_StubSyncOraclePool(min_size=0, max_size=1))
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
    assert ("rollback", None) in cast("_StubSyncOracleClient", c1).calls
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

    apool = AsyncOraclePool(native_pool=_StubAsyncOraclePool(min_size=0, max_size=1))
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


@pytest.mark.anyio
async def test_oracle_drcp_purity_validation_and_tag_matching() -> None:
    """Verify DRCP cclass, purity (SELF vs NEW), and connection_tag matching on pool checkout."""
    pool = SyncOraclePool(native_pool=_StubSyncOraclePool(min_size=0, max_size=2, cclass="VTB_POOL", purity="SELF"))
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
        native_pool=_StubAsyncOraclePool(min_size=0, max_size=2, cclass="VTB_ASYNC_POOL", purity="SELF")
    )
    ac1 = await apool.acquire_from_pool()
    await apool.release_to_pool(ac1, connection_tag="ASYNC_TAG")
    ac_matched = await apool.acquire_from_pool(connection_tag="ASYNC_TAG", purity="SELF")
    assert ac_matched.tag_matched is True
    assert ac_matched.connection_tag == "ASYNC_TAG"
    await apool.release_to_pool(ac_matched)
    await apool.close()


def test_oracle_native_set_session_attrs_coalescing_and_ttc_frame_encoding() -> None:
    """Verify native `_oracle.SyncOracleClient.set_session_attrs` coalesces zero-I/O and encodes `[0x11, 0x6e]`."""
    client = _oracle.SyncOracleClient(host="nonexistent.invalid", service_name="FREEPDB1")
    client.set_session_attrs(client_identifier="t1", module="m1")
    client.set_session_attrs(action="a1")
    assert client.pending_session_attrs == {
        "client_identifier": "t1",
        "module": "m1",
        "action": "a1",
        "ecid": None,
    }
    assert client.last_piggyback_frame is None
    client.close()

    attrs = OracleSessionAttrs(client_identifier="t1", module="m1", action="a1")
    frame = attrs.encode_ttc_piggyback()
    assert frame.startswith(b"\x11\x6e\x03")


@pytest.mark.anyio
async def test_python_oracle_pool_lease_and_driver_piggyback() -> None:
    """Verify SyncOraclePool and AsyncOraclePool lease() checkout and driver last_piggyback_frame."""
    one_row = _oracle.OracleQueryResult([_oracle.OracleColumn("VAL", "NUMBER")], [(1,)], rowcount=1)

    sync_native = _StubSyncOraclePool(min_size=0, max_size=2)
    with SyncOraclePool(native_pool=sync_native) as pool:
        assert pool.min_size == 0
        assert pool.max_size == 2
        pool_closed = pool.closed
        assert pool_closed is False
        pool_is_closed = pool.is_closed
        assert pool_is_closed is False
        with pool.lease(client_identifier="t-0") as drv:
            assert pool.borrowed_size == 1
            cast("_StubSyncOracleClient", drv.client).queued_results.append(one_row)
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

    async_native = _StubAsyncOraclePool(min_size=0, max_size=2)
    async with AsyncOraclePool(native_pool=async_native) as apool:
        async with apool.lease() as adrv:
            assert apool.borrowed_size == 1
            cast("_StubAsyncOracleClient", adrv.client).queued_results.append(one_row)
            adrv.set_session_attrs(client_identifier="t-async", module="worker")
            assert await adrv.select_value("SELECT 1 FROM DUAL") == 1
            aframe = adrv.last_piggyback_frame
            assert aframe is not None
            assert aframe.startswith(b"\x11\x6e\x02")
        assert apool.borrowed_size == 0
        assert apool.idle_size == 1
    assert apool.closed is True


@pytest.mark.anyio
async def test_oracle_driver_transaction_pins_lease_and_guards_child_tasks() -> None:
    """Verify AsyncOracleDriver transaction() pins a dedicated lease and isolates spawned child tasks."""
    ok_res = _oracle.OracleQueryResult([_oracle.OracleColumn("OK", "NUMBER")], [(1,)], rowcount=1)
    async_native = _StubAsyncOraclePool(min_size=0, max_size=2)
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

            child_client = _StubAsyncOracleClient()
            child_client.queued_results.append(ok_res)
            async_native._idle.append(child_client)

            child_in_tx, total_size, child_default_client, child_rows = await asyncio.create_task(_child_query())
            assert child_in_tx is False
            assert child_rows == [{"ok": 1}]
            assert total_size == 2
            assert child_default_client is not pinned_client
            assert apool.borrowed_size == 1
            assert apool.idle_size == 1

            cast("_StubAsyncOracleClient", pinned_client).queued_results.append(ok_res)
            assert await driver.select_value("SELECT COUNT(*) FROM tx_guard") == 1

        assert driver.in_transaction is False
        assert apool.borrowed_size == 0
        assert apool.idle_size == 2
        await driver.close()


@pytest.mark.anyio
async def test_oracle_driver_savepoint_and_rollback_to_savepoint() -> None:
    """Verify savepoint, rollback_to_savepoint, release_savepoint, and identifier validation."""
    sync_stub = _StubSyncOracleClient()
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

    async_stub = _StubAsyncOracleClient()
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


def test_oracle_driver_defers_native_extension_import() -> None:
    """Verify importing vertebra.db.adapters.oracle.driver does not eagerly import vertebra._oracle."""
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name == "vertebra._oracle"
        or name == "vertebra.db.adapters.oracle.driver"
        or name == "vertebra.db.adapters.oracle.driver"
        or name == "vertebra.db.adapters.oracle.driver"
    }
    try:
        drv_mod = importlib.import_module("vertebra.db.adapters.oracle.driver")
        assert "vertebra._oracle" not in sys.modules
        flag = drv_mod.ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED
        assert isinstance(flag, bool)
    finally:
        sys.modules.update(saved)


@pytest.mark.parametrize(
    ("cls", "is_async"),
    [
        (_oracle.SyncOracleClient, False),
        (_oracle.AsyncOracleClient, True),
        (_oracle.SyncOraclePool, False),
        (_oracle.AsyncOraclePool, True),
    ],
)
def test_relay_constructor_accepts_flag(cls: type[Any], is_async: bool) -> None:
    """Verify each native Oracle constructor accepts enable_reset_relay=False without connecting."""
    instance = cls(
        host="nonexistent.invalid",
        port=1521,
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        enable_reset_relay=False,
    )
    assert instance.closed is False
    if is_async:

        async def _close() -> None:
            await instance.close()

        asyncio.run(_close())
    else:
        instance.close()
    assert instance.closed is True


@pytest.mark.parametrize(
    ("cls", "is_async"),
    [
        (_oracle.SyncOracleClient, False),
        (_oracle.AsyncOracleClient, True),
        (_oracle.SyncOraclePool, False),
        (_oracle.AsyncOraclePool, True),
    ],
)
def test_relay_constructor_default(cls: type[Any], is_async: bool) -> None:
    """Verify each native Oracle constructor succeeds when enable_reset_relay is omitted."""
    instance = cls(
        host="nonexistent.invalid",
        port=1521,
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )
    assert instance.closed is False
    if is_async:

        async def _close() -> None:
            await instance.close()

        asyncio.run(_close())
    else:
        instance.close()
    assert instance.closed is True


@pytest.mark.parametrize(
    "cls",
    [
        _oracle.SyncOracleClient,
        _oracle.AsyncOracleClient,
        _oracle.SyncOraclePool,
        _oracle.AsyncOraclePool,
    ],
)
def test_relay_constructor_wrong_type(cls: type[Any]) -> None:
    """Verify passing a non-bool enable_reset_relay raises TypeError."""
    with pytest.raises(TypeError):
        cls(
            host="nonexistent.invalid",
            port=1521,
            service_name="FREEPDB1",
            user="hr",
            password="test-token-placeholder",
            enable_reset_relay="no",
        )


def test_sync_oracle_driver_execute_dml_ddl_tuples_out_bind_and_errors() -> None:
    """Verify DML rowcount, DDL empty description, tuples, out-bind population, and ORA-00001 IntegrityError."""
    stub = _StubSyncOracleClient()
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult(
                [_oracle.OracleColumn("A", "NUMBER"), _oracle.OracleColumn("B", "NUMBER")],
                [(1, 2)],
                rowcount=1,
            ),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=0),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
        ]
    )
    dup_err = IntegrityError("ORA-00001: unique constraint violated")
    dup_err.vendor_code = 1
    stub.queued_results.append(dup_err)

    driver = SyncOracleDriver(client=stub)
    rows, names = driver.execute_with_description("SELECT 1 AS a, 2 AS b FROM dual")
    assert rows == [(1, 2)]
    assert names == ("a", "b")

    assert driver.execute("UPDATE items SET name = :1 WHERE id IN (1, 2)", ("updated",)) == 2
    assert driver.execute_with_description("CREATE TABLE temp_items (id NUMBER)") == ([], ())

    out_var = _oracle.OracleOutBindVar("NUMBER")
    assert driver.execute("BEGIN :out := 99; END;", {"out": out_var}) == 1
    assert out_var.getvalue() == 99
    assert driver._last_out_binds == {"out": 99}
    assert driver.out_binds == {"out": 99}

    with pytest.raises(IntegrityError, match="ORA-00001"):
        driver.execute("INSERT INTO items (id) VALUES (1)")
    driver.close()


def test_sync_oracle_driver_session_context_only_tracked_when_flagged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify track_session_context_sql runs only when cursor.touches_session_context is true."""
    stub = _StubSyncOracleClient()
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=0),
        ]
    )
    tracked_calls: list[tuple[str, Any]] = []
    original_track = OracleCore.track_session_context_sql

    def _spy_track(
        session_context: dict[tuple[str, str], str],
        sql: str,
        parameters: Any,
    ) -> None:
        tracked_calls.append((sql, parameters))
        original_track(session_context, sql, parameters)

    monkeypatch.setattr(OracleCore, "track_session_context_sql", staticmethod(_spy_track))

    driver = SyncOracleDriver(client=stub)
    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert driver.execute("UPDATE items SET n = 1") == 2
    assert tracked_calls == []

    driver.execute("BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;", {"value": "tenant-42"})
    assert len(tracked_calls) == 1
    assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"
    driver.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_lease_no_broker_runs_no_lease_calls(mode: Literal["sync", "async"]) -> None:
    """Verify ten statements with broker=None never invoke lease attachment or release."""
    stub_cls: Any = {"sync": _StubSyncOracleClient, "async": _StubAsyncOracleClient}[mode]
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
    raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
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
    raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_lease_unpooled_lifecycle_refusal_and_gc(mode: Literal["sync", "async"]) -> None:
    """Verify single-client lease connect/close, refused acquire, and GC drop release."""
    broker_cls: Any = {"sync": RecordingBroker, "async": AsyncRecordingBroker}[mode]
    stub_cls: Any = {"sync": _StubSyncOracleClient, "async": _StubAsyncOracleClient}[mode]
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


def test_async_oracle_driver_execute_dml_many_out_bind_and_errors() -> None:
    """Verify async DML rowcount, execute_many, out-bind population, and ORA-00001 IntegrityError."""

    async def _run() -> None:
        stub = _StubAsyncOracleClient()
        stub.queued_results.extend(
            [
                _oracle.OracleQueryResult(
                    [_oracle.OracleColumn("A", "NUMBER"), _oracle.OracleColumn("B", "NUMBER")],
                    [(1, 2)],
                    rowcount=1,
                ),
                _oracle.OracleQueryResult([], [], rowcount=2),
                _oracle.OracleQueryResult([], [], rowcount=0),
                _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            ]
        )
        dup_err = IntegrityError("ORA-00001: unique constraint violated")
        dup_err.vendor_code = 1
        stub.queued_results.append(dup_err)

        driver = AsyncOracleDriver(client=stub)
        rows, names = await driver.execute_with_description("SELECT 1 AS a, 2 AS b FROM dual")
        assert rows == [(1, 2)]
        assert names == ("a", "b")

        assert await driver.execute("UPDATE items SET name = :1 WHERE id IN (1, 2)", ("updated",)) == 2
        assert await driver.execute_with_description("CREATE TABLE temp_items (id NUMBER)") == ([], ())

        out_var = _oracle.OracleOutBindVar("NUMBER")
        assert await driver.execute("BEGIN :out := 99; END;", {"out": out_var}) == 1
        assert out_var.getvalue() == 99
        assert driver.out_binds == {"out": 99}

        assert await driver.execute_many("INSERT INTO items (id) VALUES (:1)", [(1,), (2,), (3,)]) == 3

        with pytest.raises(IntegrityError, match="ORA-00001"):
            await driver.execute("INSERT INTO items (id) VALUES (1)")
        await driver.close()

    asyncio.run(_run())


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
        raw_pool = _StubAsyncOraclePool(min_size=0, max_size=2)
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
                await asyncio.sleep(60)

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
    ("select_one", "SELECT 1 AS a FROM dual", "fetch_dicts", {"a": 1}),
    ("select_one_or_none", "SELECT 1 AS a FROM dual", "fetch_dicts", {"a": 1}),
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


@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
def test_sync_oracle_driver_single_call_single_client(
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify each SyncOracleDriver query method makes one native single-call without cursor()."""
    stub = _StubSyncOracleClient()
    stub.queued_results.append(_make_single_call_result(method_name))
    driver = SyncOracleDriver(client=stub)

    result = getattr(driver, method_name)(sql)

    assert result == expected_result
    single_entries = [kind for kind, _ in stub.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
    assert single_entries == [expected_native]
    assert stub.cursor_calls == []
    driver.close()


@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
def test_sync_oracle_driver_single_call_pooled_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify pooled SyncOracleDriver without a broker dispatches directly to native pool single-call methods."""
    raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
    raw_pool.single_call_results.append(_make_single_call_result(method_name))
    pool = SyncOraclePool(native_pool=raw_pool)
    driver = SyncOracleDriver(pool=pool)

    python_acquires: list[str] = []

    def _forbid_acquire(*args: Any, **kwargs: Any) -> Any:
        python_acquires.append("acquire")
        raise AssertionError("direct pool route must not acquire from Python")

    monkeypatch.setattr(pool, "acquire", _forbid_acquire)
    monkeypatch.setattr(pool, "acquire_from_pool", _forbid_acquire)
    monkeypatch.setattr(driver, "_acquire_pool_client", _forbid_acquire)

    result = getattr(driver, method_name)(sql)

    assert result == expected_result
    assert [entry[0] for entry in raw_pool.single_calls] == [expected_native]
    assert python_acquires == []
    assert pool.borrowed_size == 0
    driver.close()
    pool.close()


def test_sync_oracle_driver_single_call_pinned_transaction_route() -> None:
    """Verify statements inside begin()/rollback() run on the pinned client without pool single-calls."""
    raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
    pool = SyncOraclePool(native_pool=raw_pool)
    driver = SyncOracleDriver(pool=pool)

    driver.begin()
    pinned = cast("_StubSyncOracleClient", driver.client)
    pinned.queued_results.extend(
        [
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=3, lastrowid="AAARowId"),
        ]
    )

    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    assert driver.execute("UPDATE items SET n = 1") == 2
    assert driver.execute_dml("UPDATE items SET n = 2") == (3, "AAARowId")
    driver.rollback()

    single_entries = [kind for kind, _ in pinned.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
    assert single_entries == ["fetch_dicts", "execute_dml", "execute_dml"]
    assert pinned.cursor_calls == []
    assert raw_pool.single_calls == []
    assert pool.borrowed_size == 0
    driver.close()
    pool.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("route", ["single", "pooled", "pinned"])
async def test_oracle_driver_query_methods_skip_checkout_generators(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    route: str,
) -> None:
    """Verify none of the eight sync or async query methods enter checkout_cursor or _checkout_client."""
    stub_cls: Any = {"sync": _StubSyncOracleClient, "async": _StubAsyncOracleClient}[mode]
    raw_pool_cls: Any = {"sync": _StubSyncOraclePool, "async": _StubAsyncOraclePool}[mode]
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


def test_sync_oracle_driver_typed_select_value_type_dml_and_out_binds_reset() -> None:
    """Verify schema_type hydration via fetch_rows, value_type coercion, NotFoundError, and out_binds reset."""
    stub = _StubSyncOracleClient()
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult(
                [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
                [(1, "Ada")],
                rowcount=1,
            ),
            _oracle.OracleQueryResult([_oracle.OracleColumn("V", "VARCHAR2")], [("42",)], rowcount=1),
            _oracle.OracleQueryResult([_oracle.OracleColumn("V", "NUMBER")], [], rowcount=0),
            _oracle.OracleQueryResult([], [], rowcount=2),
            _oracle.OracleQueryResult([], [], rowcount=1, lastrowid="AAARowId"),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 77}),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(7,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 55}),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(8,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 33}),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(9,)], rowcount=1),
        ]
    )
    driver = SyncOracleDriver(client=stub)

    hydrated = driver.select("SELECT employee_id, first_name FROM employees", schema_type=_EmployeeRow)
    assert hydrated == [_EmployeeRow(employee_id=1, first_name="Ada")]
    assert [k for k, _ in stub.calls if k in _SINGLE_CALL_NATIVE_METHODS] == ["fetch_rows"]
    assert stub.cursor_calls == []

    assert driver.select_value("SELECT '42' AS v FROM dual", value_type=int) == 42
    with pytest.raises(NotFoundError):
        driver.select_value("SELECT 1 AS v FROM dual WHERE 1 = 0")

    assert driver.execute_dml("UPDATE items SET n = 1") == (2, None)
    assert driver.execute_dml("INSERT INTO items (n) VALUES (1)") == (1, "AAARowId")

    out_var = _oracle.OracleOutBindVar("NUMBER")
    assert driver.execute("BEGIN :out := 99; END;", {"out": out_var}) == 1
    assert out_var.getvalue() == 99
    out_binds = driver.out_binds
    assert out_binds == {"out": 99}

    assert driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
    out_binds = driver.out_binds
    assert out_binds is None

    assert driver.execute("BEGIN :out := 77; END;", {"out": out_var}) == 1
    out_binds = driver.out_binds
    assert out_binds == {"out": 77}
    assert driver.select_value("SELECT 7 AS a FROM dual") == 7
    out_binds = driver.out_binds
    assert out_binds is None

    assert driver.execute("BEGIN :out := 55; END;", {"out": out_var}) == 1
    out_binds = driver.out_binds
    assert out_binds == {"out": 55}
    assert driver.execute_tuples("SELECT 8 AS a FROM dual") == [(8,)]
    out_binds = driver.out_binds
    assert out_binds is None

    assert driver.execute("BEGIN :out := 33; END;", {"out": out_var}) == 1
    out_binds = driver.out_binds
    assert out_binds == {"out": 33}
    assert driver.execute_with_description("SELECT 9 AS a FROM dual") == ([(9,)], ("a",))
    out_binds = driver.out_binds
    assert out_binds is None
    driver.close()


@pytest.mark.parametrize("use_pool", [False, True])
def test_sync_oracle_driver_pending_session_attrs_then_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    use_pool: bool,
) -> None:
    """Verify pending session attributes apply once on first statement, then later statements take the direct route."""
    cfg = OracleConfig(client_identifier="user-7")
    if use_pool:
        raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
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

    stub = _StubSyncOracleClient()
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
    raw_pool = _StubSyncOraclePool(min_size=0, max_size=2)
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


class _CountingAsyncOracleClient(_StubAsyncOracleClient):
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
    ) -> Any:
        """Return a counted awaitable delegating to `_StubAsyncOracleClient.fetch_rows`."""
        return CountingAwaitable(
            super().fetch_rows(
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
        """Return a counted awaitable delegating to `_StubAsyncOracleClient.fetch_dicts`."""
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
        """Return a counted awaitable delegating to `_StubAsyncOracleClient.fetch_value`."""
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
        """Return a counted awaitable delegating to `_StubAsyncOracleClient.execute_dml`."""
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


class _CountingAsyncOraclePool(_StubAsyncOraclePool):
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
    ) -> Any:
        """Return a counted awaitable delegating to `_StubAsyncOraclePool.fetch_rows`."""
        return CountingAwaitable(
            super().fetch_rows(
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
        """Return a counted awaitable delegating to `_StubAsyncOraclePool.fetch_dicts`."""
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
        """Return a counted awaitable delegating to `_StubAsyncOraclePool.fetch_value`."""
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
        """Return a counted awaitable delegating to `_StubAsyncOraclePool.execute_dml`."""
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
def test_async_oracle_driver_single_call_single_client(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify each AsyncOracleDriver query method awaits one native single-call on a single client."""

    async def _run() -> None:
        stub = _CountingAsyncOracleClient()
        stub.queued_results.append(_make_single_call_result(method_name))
        driver = AsyncOracleDriver(client=stub)

        checked_calls: list[str] = []

        async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
            checked_calls.append("checked")
            raise AssertionError("direct single-client route must not enter _single_call_checked")

        monkeypatch.setattr(driver, "_single_call_checked", _spy_checked)

        result = await getattr(driver, method_name)(sql)

        assert result == expected_result
        single_entries = [kind for kind, _ in stub.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
        assert single_entries == [expected_native]
        assert stub.cursor_calls == []
        assert stub.await_counter == [1]
        assert checked_calls == []
        await driver.close()

    asyncio.run(_run())


@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
def test_async_oracle_driver_single_call_pooled_direct_route(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify pooled AsyncOracleDriver without a broker awaits one native pool single-call with no helper coroutine."""

    async def _run() -> None:
        raw_pool = _CountingAsyncOraclePool(min_size=0, max_size=2)
        raw_pool.single_call_results.append(_make_single_call_result(method_name))
        pool = AsyncOraclePool(native_pool=raw_pool)
        driver = AsyncOracleDriver(pool=pool)

        python_acquires: list[str] = []
        checked_calls: list[str] = []

        async def _forbid_acquire(*args: Any, **kwargs: Any) -> Any:
            python_acquires.append("acquire")
            raise AssertionError("direct pool route must not acquire from Python")

        async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
            checked_calls.append("checked")
            raise AssertionError("direct pool route must not enter _single_call_checked")

        monkeypatch.setattr(pool, "acquire", _forbid_acquire)
        monkeypatch.setattr(pool, "acquire_from_pool", _forbid_acquire)
        monkeypatch.setattr(driver, "_acquire_pool_client", _forbid_acquire)
        monkeypatch.setattr(driver, "_single_call_checked", _spy_checked)

        result = await getattr(driver, method_name)(sql)

        assert result == expected_result
        assert [entry[0] for entry in raw_pool.single_calls] == [expected_native]
        assert raw_pool.await_counter == [1]
        assert python_acquires == []
        assert checked_calls == []
        assert pool.borrowed_size == 0
        await driver.close()
        await pool.close()

    asyncio.run(_run())


@pytest.mark.parametrize(("method_name", "sql", "expected_native", "expected_result"), _SYNC_SINGLE_CALL_CASES)
def test_async_oracle_driver_single_call_pinned_each_method(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    sql: str,
    expected_native: str,
    expected_result: Any,
) -> None:
    """Verify each AsyncOracleDriver query method awaits one native single-call on a pinned transaction client."""

    async def _run() -> None:
        raw_pool = _CountingAsyncOraclePool(min_size=0, max_size=2)
        counting_client = _CountingAsyncOracleClient()
        raw_pool._idle.append(counting_client)
        pool = AsyncOraclePool(native_pool=raw_pool)
        driver = AsyncOracleDriver(pool=pool)

        await driver.begin()
        assert cast("Any", driver.client) is counting_client
        counting_client.queued_results.append(_make_single_call_result(method_name))

        checked_calls: list[str] = []

        async def _spy_checked(*args: Any, **kwargs: Any) -> Any:
            checked_calls.append("checked")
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
        assert checked_calls == []
        assert pool.borrowed_size == 0
        await driver.close()
        await pool.close()

    asyncio.run(_run())


def test_async_oracle_driver_single_call_pinned_transaction_route() -> None:
    """Verify statements inside begin()/rollback() run on the pinned client without pool single-calls."""

    async def _run() -> None:
        raw_pool = _CountingAsyncOraclePool(min_size=0, max_size=2)
        counting_client = _CountingAsyncOracleClient()
        raw_pool._idle.append(counting_client)
        pool = AsyncOraclePool(native_pool=raw_pool)
        driver = AsyncOracleDriver(pool=pool)

        await driver.begin()
        pinned = cast("_CountingAsyncOracleClient", driver.client)
        pinned.queued_results.extend(
            [
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
                _oracle.OracleQueryResult([], [], rowcount=2),
                _oracle.OracleQueryResult([], [], rowcount=3, lastrowid="AAARowId"),
            ]
        )

        assert await driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        assert await driver.execute("UPDATE items SET n = 1") == 2
        assert await driver.execute_dml("UPDATE items SET n = 2") == (3, "AAARowId")
        await driver.rollback()

        single_entries = [kind for kind, _ in pinned.calls if kind in _SINGLE_CALL_NATIVE_METHODS]
        assert single_entries == ["fetch_dicts", "execute_dml", "execute_dml"]
        assert pinned.cursor_calls == []
        assert pinned.await_counter == [3]
        assert raw_pool.single_calls == []
        assert pool.borrowed_size == 0
        await driver.close()
        await pool.close()

    asyncio.run(_run())


def test_async_oracle_driver_typed_select_value_type_returning_and_out_binds_reset() -> None:
    """Verify async schema_type hydration, value_type, NotFoundError, exec_returning, and out_binds reset."""

    async def _run() -> None:
        stub = _StubAsyncOracleClient()
        stub.queued_results.extend(
            [
                _oracle.OracleQueryResult(
                    [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
                    [(1, "Ada")],
                    rowcount=1,
                ),
                _oracle.OracleQueryResult([_oracle.OracleColumn("V", "VARCHAR2")], [("42",)], rowcount=1),
                _oracle.OracleQueryResult([_oracle.OracleColumn("V", "NUMBER")], [], rowcount=0),
                _oracle.OracleQueryResult([], [], rowcount=2),
                _oracle.OracleQueryResult([], [], rowcount=1, lastrowid="AAARowId"),
                _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1),
                _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 77}),
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(7,)], rowcount=1),
                _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 55}),
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(8,)], rowcount=1),
                _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 33}),
                _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(9,)], rowcount=1),
                _oracle.OracleQueryResult(
                    [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
                    [],
                    rowcount=1,
                    out_binds={"employee_id": 7, "first_name": "Grace"},
                ),
                _oracle.OracleQueryResult(
                    [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
                    [],
                    rowcount=1,
                    out_binds={"employee_id": 8, "first_name": "Linus"},
                ),
            ]
        )
        driver = AsyncOracleDriver(client=stub)

        hydrated = await driver.select("SELECT employee_id, first_name FROM employees", schema_type=_EmployeeRow)
        assert hydrated == [_EmployeeRow(employee_id=1, first_name="Ada")]
        assert [k for k, _ in stub.calls if k in _SINGLE_CALL_NATIVE_METHODS] == ["fetch_rows"]
        assert stub.cursor_calls == []

        assert await driver.select_value("SELECT '42' AS v FROM dual", value_type=int) == 42
        with pytest.raises(NotFoundError):
            await driver.select_value("SELECT 1 AS v FROM dual WHERE 1 = 0")

        assert await driver.execute_dml("UPDATE items SET n = 1") == (2, None)
        assert await driver.execute_dml("INSERT INTO items (n) VALUES (1)") == (1, "AAARowId")

        out_var = _oracle.OracleOutBindVar("NUMBER")
        assert await driver.execute("BEGIN :out := 99; END;", {"out": out_var}) == 1
        assert out_var.getvalue() == 99
        out_binds = driver.out_binds
        assert out_binds == {"out": 99}

        assert await driver.select("SELECT 1 AS a FROM dual") == [{"a": 1}]
        out_binds = driver.out_binds
        assert out_binds is None

        assert await driver.execute("BEGIN :out := 77; END;", {"out": out_var}) == 1
        out_binds = driver.out_binds
        assert out_binds == {"out": 77}
        assert await driver.select_value("SELECT 7 AS a FROM dual") == 7
        out_binds = driver.out_binds
        assert out_binds is None

        assert await driver.execute("BEGIN :out := 55; END;", {"out": out_var}) == 1
        out_binds = driver.out_binds
        assert out_binds == {"out": 55}
        assert await driver.execute_tuples("SELECT 8 AS a FROM dual") == [(8,)]
        out_binds = driver.out_binds
        assert out_binds is None

        assert await driver.execute("BEGIN :out := 33; END;", {"out": out_var}) == 1
        out_binds = driver.out_binds
        assert out_binds == {"out": 33}
        assert await driver.execute_with_description("SELECT 9 AS a FROM dual") == ([(9,)], ("a",))
        out_binds = driver.out_binds
        assert out_binds is None

        returning_sql = (
            "INSERT INTO employees (first_name) VALUES (:first_name) "
            "RETURNING employee_id, first_name INTO :employee_id, :first_name"
        )
        assert await driver.exec_returning(returning_sql, {"first_name": "Grace"}) == [
            {"employee_id": 7, "first_name": "Grace"}
        ]
        assert await driver.exec_returning(
            returning_sql,
            {"first_name": "Linus"},
            schema_type=_EmployeeRow,
        ) == [_EmployeeRow(employee_id=8, first_name="Linus")]
        await driver.close()

    asyncio.run(_run())


def test_async_oracle_driver_session_context_tracking_and_plain_dml(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify async execute tracks DBMS_SESSION.SET_IDENTIFIER and skips tracking on plain DML."""

    async def _run() -> None:
        stub = _StubAsyncOracleClient()
        driver = AsyncOracleDriver(client=stub)

        await driver.execute(
            "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;",
            {"value": "tenant-42"},
        )
        assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"

        track_calls: list[str] = []
        original_track = OracleCore.track_session_context_sql

        def _spy_track(session_context: dict[tuple[str, str], str], sql: str, params: Any) -> None:
            track_calls.append(sql)
            original_track(session_context, sql, params)

        monkeypatch.setattr(OracleCore, "track_session_context_sql", staticmethod(_spy_track))
        assert await driver.execute("UPDATE items SET n = 1") == 1
        assert track_calls == []
        await driver.close()

    asyncio.run(_run())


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
        raw_pool = _StubAsyncOraclePool(min_size=0, max_size=2)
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
            await asyncio.sleep(60)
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


@pytest.mark.anyio
@pytest.mark.parametrize("source_kind", ["table", "reader", "stream_capsule", "arrow_cursor"])
async def test_oracle_load_from_arrow_routes_c_data_interface_directly(source_kind: str) -> None:
    """Verify sync and async Oracle load_from_arrow pass Arrow C Data Interface sources straight to native client."""
    base_table = pa.table(
        {
            "id": pa.array([1, 2], type=pa.int64()),
            "label": pa.array(["a", "b"], type=pa.string()),
        }
    )

    def _make_source() -> Any:
        if source_kind == "table":
            return base_table
        if source_kind == "reader":
            return pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
        if source_kind == "stream_capsule":
            return base_table.__arrow_c_stream__()
        return ArrowCursor.from_rows([(1, "a"), (2, "b")], columns=("id", "label"))

    sync_stub = _StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as sync_driver:
        loaded = sync_driver.load_from_arrow("items", _make_source(), columns=("id", "label"), direct_path=True)
        assert loaded == 2
        assert not any(call[0] == "execute_many" for call in sync_stub.calls)
        arrow_calls = [payload for name, payload in sync_stub.calls if name == "load_from_arrow"]
        assert len(arrow_calls) == 1
        assert arrow_calls[0]["table_name"] == "items"
        assert arrow_calls[0]["columns"] == ["id", "label"]
        assert arrow_calls[0]["direct_path"] is True

    async_stub = _StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        loaded = await async_driver.load_from_arrow("items", _make_source(), columns=("id", "label"), direct_path=False)
        assert loaded == 2
        assert not any(call[0] == "execute_many" for call in async_stub.calls)
        arrow_calls = [payload for name, payload in async_stub.calls if name == "load_from_arrow"]
        assert len(arrow_calls) == 1
        assert arrow_calls[0]["table_name"] == "items"
        assert arrow_calls[0]["columns"] == ["id", "label"]
        assert arrow_calls[0]["direct_path"] is False


@pytest.mark.anyio
async def test_oracle_session_callback_variants_and_sqlspec_hooks() -> None:
    """Verify 1-arg, 2-arg, sync/async, and PL/SQL `session_callback` plus SQLSpec `on_connection_create`."""
    events: list[tuple[str, Any]] = []

    class _SyncConn:
        def __init__(self) -> None:
            self.executed: list[str] = []

        def execute(self, sql: str, params: Any = None) -> int:
            _ = params
            self.executed.append(sql)
            return 0

        def cursor(self) -> Any:
            return self

        def callproc(self, name: str, params: Any = None) -> list[Any]:
            self.executed.append(f"CALLPROC {name} {params!r}")
            return []

        def close(self) -> None:
            return None

    sync_conn: Any = _SyncConn()
    SyncOraclePool.invoke_session_callback(lambda conn: events.append(("1arg", conn)), sync_conn, "tag-a")
    SyncOraclePool.invoke_session_callback(
        lambda conn, tag: events.append(("2arg", (conn, tag))),
        sync_conn,
        "tag-b",
    )
    SyncOraclePool.invoke_session_callback("app.session_pkg.init_ctx", sync_conn, "tag-c")
    assert events[0] == ("1arg", sync_conn)
    assert events[1] == ("2arg", (sync_conn, "tag-b"))
    assert any("app.session_pkg.init_ctx" in stmt for stmt in sync_conn.executed)

    async def _async_cb(conn: Any, tag: str | None) -> None:
        events.append(("async_2arg", (conn, tag)))

    with pytest.raises(ImproperConfigurationError):
        SyncOraclePool.invoke_session_callback(_async_cb, sync_conn, "tag-x")

    await AsyncOraclePool.invoke_session_callback(_async_cb, sync_conn, "tag-d")
    assert events[-1] == ("async_2arg", (sync_conn, "tag-d"))

    hook_calls: list[Any] = []
    cb_calls: list[Any] = []
    sync_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        connection_instance=sync_conn,
        session_callback=cb_calls.append,
        driver_features={"on_connection_create": hook_calls.append},
    )
    with sync_cfg.provide_connection() as first_conn:
        assert cast("object", first_conn) is cast("object", sync_conn)
    with sync_cfg.provide_connection() as second_conn:
        assert cast("object", second_conn) is cast("object", sync_conn)
    assert len(hook_calls) == 1
    assert len(cb_calls) == 1

    async_hook_calls: list[Any] = []
    async_cb_calls: list[Any] = []
    async_cfg = OracleAsyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        connection_instance=sync_conn,
        session_callback=async_cb_calls.append,
        driver_features={"on_connection_create": async_hook_calls.append},
    )
    async with async_cfg.provide_connection() as first_aconn:
        assert cast("object", first_aconn) is cast("object", sync_conn)
    async with async_cfg.provide_connection() as second_aconn:
        assert cast("object", second_aconn) is cast("object", sync_conn)
    assert len(async_hook_calls) == 1
    assert len(async_cb_calls) == 1


def test_oracle_driver_and_pool_base_mro_and_shared_limits() -> None:
    """Verify sync and async Oracle pools report matching limits and stats."""
    cfg = OracleConfig(host="db.internal", service_name="FREEPDB1", pool_min_size=1, pool_max_size=4)
    sync_pool = SyncOraclePool(cfg, native_pool=_StubSyncOraclePool(min_size=1, max_size=4))
    async_pool = AsyncOraclePool(cfg, native_pool=_StubAsyncOraclePool(min_size=1, max_size=4))
    assert (sync_pool.min_size, sync_pool.max_size, sync_pool.size) == (
        async_pool.min_size,
        async_pool.max_size,
        async_pool.size,
    )
    assert sync_pool.stats() == async_pool.stats()


@pytest.mark.anyio
async def test_oracle_pool_checkout_session_callbacks_and_driver_close() -> None:
    """Verify pool checkout session callbacks and driver close work directly on typed fakes."""
    sync_events: list[str | None] = []

    def _sync_cb(conn: Any, tag: str | None) -> None:
        _ = conn
        sync_events.append(tag)

    sync_cfg = OracleConfig(session_callback=_sync_cb)
    with SyncOraclePool(sync_cfg, native_pool=_StubSyncOraclePool(min_size=0, max_size=2)) as sync_pool:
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

    sync_stub = _StubSyncOracleClient()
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
    async with AsyncOraclePool(async_cfg, native_pool=_StubAsyncOraclePool(min_size=0, max_size=2)) as async_pool:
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

    async_stub = _StubAsyncOracleClient()
    async_drv = AsyncOracleDriver(async_cfg, client=async_stub)
    await async_drv.connect()
    assert async_events == ["alpha", "beta", None]
    await async_drv.close()
    assert async_drv.closed is True
    assert async_stub.closed is True


def test_oracle_core_build_session_and_clear_context_set_identifier_default() -> None:
    """Verify default USERENV namespace builds DBMS_SESSION.SET_IDENTIFIER and CLEAR_IDENTIFIER."""
    cfg = OracleConfig()
    assert cfg.context_namespace == "USERENV"
    assert cfg.context_package_proc is None
    assert cfg.context_clear_proc is None

    set_sql, set_params = OracleCore.build_session_context_sql("acme-42")
    assert set_sql == "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;"
    assert set_params == {"value": "acme-42"}

    clear_sql, clear_params = OracleCore.build_clear_context_sql()
    assert clear_sql == "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;"
    assert clear_params == {}


def test_oracle_core_build_session_and_clear_context_trusted_package() -> None:
    """Verify trusted context package procedures and custom namespaces build parameterized PL/SQL blocks."""
    scope_cfg = TenantScopeConfig(setting_name="app.tenant_id")
    set_sql, set_params = OracleCore.build_session_context_sql(
        "acme-42",
        scope_cfg,
        namespace="VERTEBRA_CTX",
        context_package_proc="APP_SEC.CTX_PKG.SET_ATTR",
    )
    assert set_sql == "BEGIN APP_SEC.CTX_PKG.SET_ATTR(:namespace, :attribute, :value); END;"
    assert set_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id", "value": "acme-42"}

    clear_sql, clear_params = OracleCore.build_clear_context_sql(
        scope_cfg,
        namespace="VERTEBRA_CTX",
        context_clear_proc="APP_SEC.CTX_PKG.CLEAR_ATTR",
    )
    assert clear_sql == "BEGIN APP_SEC.CTX_PKG.CLEAR_ATTR(:namespace, :attribute); END;"
    assert clear_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id"}

    direct_sql, direct_params = OracleCore.build_session_context_sql(
        "acme-42",
        scope_cfg,
        namespace="VERTEBRA_CTX",
    )
    assert direct_sql == "BEGIN DBMS_SESSION.SET_CONTEXT(:namespace, :attribute, :value); END;"
    assert direct_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id", "value": "acme-42"}

    direct_clear_sql, direct_clear_params = OracleCore.build_clear_context_sql(
        scope_cfg,
        namespace="VERTEBRA_CTX",
    )
    assert direct_clear_sql == "BEGIN DBMS_SESSION.CLEAR_CONTEXT(:namespace, NULL, :attribute); END;"
    assert direct_clear_params == {"namespace": "VERTEBRA_CTX", "attribute": "tenant_id"}


@pytest.mark.parametrize(
    "bad_proc",
    [
        "PKG.PROC; DROP USER system",
        "PKG.PROC()",
        "PKG.PROC -- comment",
        "123PKG.PROC",
    ],
)
def test_oracle_core_rejects_malicious_context_package_proc(bad_proc: str) -> None:
    """Verify PL/SQL injection in context_package_proc or context_clear_proc raises ValueError."""
    with pytest.raises(ValueError, match="Invalid"):
        OracleCore.build_session_context_sql("acme-42", context_package_proc=bad_proc)
    with pytest.raises(ValueError, match="Invalid"):
        OracleCore.build_clear_context_sql(context_clear_proc=bad_proc)


@pytest.mark.anyio
async def test_tenant_connection_scope_resets_on_rollback_and_evicts_on_reset_error() -> None:
    """Verify SyncTenantConnectionScope and AsyncTenantConnectionScope reset on rollback and evict on reset failure."""
    sync_ok = _SyncDriverDouble(fail_reset=False)
    with pytest.raises(RuntimeError, match="rolled back body"), SyncTenantConnectionScope(sync_ok, "tenant-a"):
        raise RuntimeError("rolled back body")
    assert sync_ok.evicted is False
    assert [e[0] for e in sync_ok.events] == ["enter", "exit"]
    assert sync_ok.events[1][1] == ("BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;", {})

    sync_bad = _SyncDriverDouble(fail_reset=True)
    with pytest.raises(OperationalError, match="ORA-03113"), SyncTenantConnectionScope(sync_bad, "tenant-a"):
        pass
    assert sync_bad.evicted is True
    assert [e[0] for e in sync_bad.events] == ["enter", "exit", "evict"]

    async_ok = _AsyncDriverDouble(fail_reset=False)
    with pytest.raises(RuntimeError, match="async body failure"):
        async with AsyncTenantConnectionScope(async_ok, "tenant-a"):
            raise RuntimeError("async body failure")
    assert async_ok.evicted is False
    assert [e[0] for e in async_ok.events] == ["enter", "exit"]

    async_bad = _AsyncDriverDouble(fail_reset=True)
    with pytest.raises(OperationalError, match="ORA-03113"):
        async with AsyncTenantConnectionScope(async_bad, "tenant-a"):
            pass
    assert async_bad.evicted is True
    assert [e[0] for e in async_bad.events] == ["enter", "exit", "evict"]


@pytest.mark.anyio
async def test_sqlspec_oracle_drivers_declare_named_colon_and_compile_stack() -> None:
    """Verify OracleSyncDriver and OracleAsyncDriver declare NAMED_COLON and execute_stack uses pipeline()."""
    assert OracleSyncDriver._execution_parameter_style == ParameterStyle.NAMED_COLON
    assert OracleAsyncDriver._execution_parameter_style == ParameterStyle.NAMED_COLON

    cols = [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("LABEL", "VARCHAR2")]
    sync_stub = _StubSyncOracleClient()
    sync_stub.queued_pipeline.append(
        [
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult(cols, [(7, "seven")], rowcount=1)),
        ]
    )
    with SyncOracleDriver(client=sync_stub) as native_sync:
        sync_adapter = OracleSyncDriver(native_sync)
        stmt = sync_adapter.prepare_statement("SELECT id, label FROM items WHERE id = ?", (7,))
        compiled_sql, compiled_params = stmt.compile()
        assert "?" not in compiled_sql
        assert ":" in compiled_sql
        assert compiled_params

        stack = (
            StatementStack()
            .push_execute("INSERT INTO items (id, label) VALUES (?, ?)", 7, "seven")
            .push_execute("SELECT id, label FROM items WHERE id = ?", 7)
        )
        stack_results = sync_adapter.execute_stack(stack)
        assert len(stack_results) == 2
        assert stack_results[0].rows_affected == 1
        assert stack_results[1].result is not None
        assert stack_results[1].result.data == [{"id": 7, "label": "seven"}]

    async_stub = _StubAsyncOracleClient()
    async_stub.queued_pipeline.append(
        [
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
            _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult(cols, [(9, "nine")], rowcount=1)),
        ]
    )
    async with AsyncOracleDriver(client=async_stub) as native_async:
        async_adapter = OracleAsyncDriver(native_async)
        astack = (
            StatementStack()
            .push_execute("INSERT INTO items (id, label) VALUES (?, ?)", 9, "nine")
            .push_execute("SELECT id, label FROM items WHERE id = ?", 9)
        )
        astack_results = await async_adapter.execute_stack(astack)
        assert len(astack_results) == 2
        assert astack_results[0].rows_affected == 1
        assert astack_results[1].result is not None
        assert astack_results[1].result.data == [{"id": 9, "label": "nine"}]


@pytest.mark.anyio
async def test_sqlspec_oracle_apply_tenant_predicate_and_driver_scope_dispatches() -> None:
    """Verify apply_tenant_predicate and driver tenant scope hooks issue SET_IDENTIFIER or trusted PL/SQL."""
    sync_stub = _StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as sync_default:
        sync_adapter_default = OracleSyncDriver(sync_default)
        pred_sql = sync_adapter_default.apply_tenant_predicate(TenantPredicate(tenant_value="t-99"))
        assert pred_sql == "tenant_id = :tenant_id"
        default_execs = [payload for kind, payload in sync_stub.calls if kind == "execute"]
        assert default_execs[0]["sql"] == "BEGIN DBMS_SESSION.SET_IDENTIFIER(:value); END;"
        assert default_execs[0]["params"] == {"value": "t-99"}

        with SyncTenantConnectionScope(sync_default, "scoped-sync"):
            assert sync_default._session_context[("USERENV", "tenant_id")] == "scoped-sync"
        assert ("USERENV", "tenant_id") not in sync_default._session_context
        default_execs = [payload for kind, payload in sync_stub.calls if kind == "execute"]
        assert default_execs[2]["sql"] == "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;"

    trusted_cfg = OracleConfig(
        context_namespace="APP_CTX",
        context_package_proc="SEC_PKG.SET_CTX",
        context_clear_proc="SEC_PKG.CLEAR_CTX",
    )
    trusted_sync_stub = _StubSyncOracleClient()
    with SyncOracleDriver(trusted_cfg, client=trusted_sync_stub) as sync_trusted:
        sync_adapter_trusted = OracleSyncDriver(sync_trusted)
        assert (
            sync_adapter_trusted.apply_tenant_predicate(TenantPredicate(tenant_value="t-tr"))
            == "tenant_id = :tenant_id"
        )
        trusted_execs = [payload for kind, payload in trusted_sync_stub.calls if kind == "execute"]
        assert trusted_execs[0]["sql"] == "BEGIN SEC_PKG.SET_CTX(:namespace, :attribute, :value); END;"
        with SyncTenantConnectionScope(sync_trusted, "scoped-trusted"):
            assert sync_trusted._session_context[("APP_CTX", "tenant_id")] == "scoped-trusted"
        trusted_execs = [payload for kind, payload in trusted_sync_stub.calls if kind == "execute"]
        assert trusted_execs[2]["sql"] == "BEGIN SEC_PKG.CLEAR_CTX(:namespace, :attribute); END;"

    trusted_async_stub = _StubAsyncOracleClient()
    async with AsyncOracleDriver(trusted_cfg, client=trusted_async_stub) as async_trusted:
        async_adapter_trusted = OracleAsyncDriver(async_trusted)
        apred = await async_adapter_trusted.apply_tenant_predicate(TenantPredicate(tenant_value="async-tr"))
        assert apred == "tenant_id = :tenant_id"
        async with AsyncTenantConnectionScope(async_trusted, "async-scoped"):
            assert async_trusted._session_context[("APP_CTX", "tenant_id")] == "async-scoped"
        assert ("APP_CTX", "tenant_id") not in async_trusted._session_context
        async_execs = [payload for kind, payload in trusted_async_stub.calls if kind == "execute"]
        assert async_execs[2]["sql"] == "BEGIN SEC_PKG.CLEAR_CTX(:namespace, :attribute); END;"


def test_oracle_tns_descriptor_and_wallet_extraction(tmp_path: "Path") -> None:
    """Verify Oracle TNS connect descriptor formatting, tnsnames.ora parsing, and in-memory Wallet zip loading."""
    desc = OracleConnectDescriptor(
        host="adb.us-ashburn-1.oraclecloud.com",
        port=1522,
        service_name="g12345_mydb_high.adb.oraclecloud.com",
        security_cert_dn="CN=adb.us-ashburn-1.oraclecloud.com",
        retry_count=3,
        retry_delay=2,
        transport_connect_timeout=5,
        protocol="TCPS",
    )
    tns_str = desc.to_tns_descriptor()
    assert "(PROTOCOL=TCPS)" in tns_str
    assert "(HOST=adb.us-ashburn-1.oraclecloud.com)" in tns_str
    assert "(PORT=1522)" in tns_str
    assert "(SERVICE_NAME=g12345_mydb_high.adb.oraclecloud.com)" in tns_str
    assert '(SSL_SERVER_CERT_DN="CN=adb.us-ashburn-1.oraclecloud.com")' in tns_str

    tnsnames_content = f"""
    mydb_high = {tns_str}
    mydb_low = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=10.0.0.5)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=low_svc)))
    """
    parsed = parse_tnsnames_ora(tnsnames_content)
    assert "MYDB_HIGH" in parsed
    assert "MYDB_LOW" in parsed

    resolved_high = resolve_tns_alias(tnsnames_content, "mydb_high")
    assert resolved_high is not None
    assert resolved_high.host == "adb.us-ashburn-1.oraclecloud.com"
    assert resolved_high.port == 1522
    assert resolved_high.protocol == "TCPS"
    assert resolved_high.security_cert_dn == "CN=adb.us-ashburn-1.oraclecloud.com"

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w") as zf:
        zf.writestr("tnsnames.ora", tnsnames_content)
        zf.writestr("sqlnet.ora", "WALLET_LOCATION = (SOURCE = (METHOD = file))")
        zf.writestr("ewallet.pem", b"-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----")
        zf.writestr("cwallet.sso", b"SSO_BINARY_BYTES")

    wallet_zip_bytes = zip_buf.getvalue()
    wallet = OracleWallet.from_zip_bytes(wallet_zip_bytes)
    assert b"BEGIN CERTIFICATE" in wallet.ewallet_pem
    assert wallet.cwallet_sso == b"SSO_BINARY_BYTES"
    wallet_desc = wallet.resolve_alias("mydb_low")
    assert wallet_desc is not None
    assert wallet_desc.host == "10.0.0.5"
    assert wallet_desc.service_name == "low_svc"

    zip_file = tmp_path / "Wallet_mydb.zip"
    zip_file.write_bytes(wallet_zip_bytes)
    ora_cfg = OracleConfig(wallet_path=str(zip_file), tns_alias="mydb_high", user="admin", password="pw")
    assert ora_cfg.connect_descriptor().host == "adb.us-ashburn-1.oraclecloud.com"

    with pytest.raises(ImproperConfigurationError):
        OracleWallet.from_zip_bytes(b"not-a-zip")


def test_oracle_26ai_vector_oson_and_ttc_piggyback_codecs() -> None:
    """Verify Oracle 26ai VECTOR (FLOAT32/FLOAT64/INT8/BINARY), OSON, TNS packets, and TTC session piggybacking."""
    vec_f32 = [0.25, -0.5, 1.0, 3.5]
    enc_f32 = OracleCore.encode_vector_f32(vec_f32)
    assert OracleCore.decode_vector_f32(enc_f32) == pytest.approx(vec_f32)

    vec_f64 = [1.125, -2.5, 42.0]
    enc_f64 = OracleCore.encode_vector_f64(vec_f64)
    assert OracleCore.decode_vector_f64(enc_f64) == pytest.approx(vec_f64)

    vec_i8 = [-128, -1, 0, 1, 127]
    enc_i8 = OracleCore.encode_vector_i8(vec_i8)
    assert OracleCore.decode_vector_i8(enc_i8) == vec_i8

    vec_bin = bytes([0b1010_0101, 0b1111_0000])
    enc_bin = OracleCore.encode_vector_binary(vec_bin)
    assert OracleCore.decode_vector_binary(enc_bin) == vec_bin

    with pytest.raises(VertebraError):
        OracleCore.decode_vector_f32(b"\x00\x01\x02\x00\x00\x00\x00\x01\x00\x00\x00\x00")

    payload_obj = {"doc_id": 101, "title": "Oracle 26ai Duality View", "tags": ["json", "oson"]}
    oson_bytes = OracleCore.encode_oson(payload_obj)
    assert oson_bytes[:3] == OSON_MAGIC
    assert OracleCore.decode_oson(oson_bytes) == payload_obj

    with pytest.raises(VertebraError):
        OracleCore.decode_oson(b"invalid")

    tns_desc = "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=localhost)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=FREEPDB1)))"
    connect_pkt = OracleCore.encode_tns_connect_packet(tns_desc)
    pkt_type, flags, pkt_body = OracleCore.decode_tns_packet(connect_pkt)
    assert pkt_type == 1
    assert flags == 0
    assert pkt_body == tns_desc.encode("utf-8")

    data_pkt = OracleCore.encode_tns_data_packet(0x0040, b"TTC_QUERY")
    d_type, d_flags, d_body = OracleCore.decode_tns_packet(data_pkt)
    assert d_type == 6
    assert d_flags == 0x0040
    assert d_body == b"TTC_QUERY"

    ttc_frame = OracleCore.encode_ttc_session_attrs(
        client_identifier="user-42",
        module="vertebra-api",
        action="GET /orders",
        ecid="00af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    )
    assert ttc_frame[:3] == b"\x11\x6e\x04"
    decoded_attrs = OracleCore.decode_ttc_session_attrs(ttc_frame)
    assert decoded_attrs["client_identifier"] == "user-42"
    assert decoded_attrs["module"] == "vertebra-api"
    assert decoded_attrs["action"] == "GET /orders"
    assert decoded_attrs["ecid"] == "00af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


@pytest.mark.anyio
async def test_oracle_embedding_pushdown_batches_via_utl_to_embeddings() -> None:
    """OracleEmbeddingPushdown batches multi-text calls into a single DBMS_VECTOR.UTL_TO_EMBEDDINGS query."""

    class BatchOraclePort:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def select(self, sql: str, parameters: dict[str, Any]) -> list[dict[str, Any]]:
            self.calls.append((sql, dict(parameters)))
            return [
                {"embedding": OracleCore.encode_vector_f32([3.0, 4.0, 0.0, 0.0])},
                {"embedding": OracleCore.encode_vector_f32([0.0, 5.0, 12.0, 0.0])},
                {"embedding": OracleCore.encode_vector_f32([8.0, 0.0, 15.0, 0.0])},
            ]

        def execute(self, sql: str, parameters: dict[str, Any]) -> None:
            self.calls.append((sql, dict(parameters)))

    port = BatchOraclePort()
    pushdown = OracleEmbeddingPushdown(port, provider="local", dimensions=4, normalize=True)
    batch = await pushdown.embed_batch(["doc-1", "doc-2", "doc-3"])
    assert batch.count == 3
    assert len(port.calls) == 1
    sql, params = port.calls[0]
    assert "DBMS_VECTOR.UTL_TO_EMBEDDINGS" in sql
    assert "doc-1" in params["texts"]
    assert batch[0].to_list() == pytest.approx([0.6, 0.8, 0.0, 0.0])
    assert batch[1].to_list() == pytest.approx([0.0, 5.0 / 13.0, 12.0 / 13.0, 0.0])
    assert batch[2].to_list() == pytest.approx([8.0 / 17.0, 0.0, 15.0 / 17.0, 0.0])


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_pool", [False, True])
async def test_oracle_session_callback_runs_before_query_set_session_attrs(
    mode: Literal["sync", "async"],
    use_pool: bool,
) -> None:
    """Verify config session attrs flush before session_callback and query set_session_attrs overrides apply after."""
    callback_snapshots: list[tuple[dict[str, str | None] | None, dict[str, str | None]]] = []

    def _sync_cb(conn: Any, tag: str | None) -> None:
        _ = tag
        staged = dict(conn.pending_session_attrs) if conn.pending_session_attrs is not None else None
        conn.execute("BEGIN init_ctx(); END;")
        callback_snapshots.append((staged, dict(conn.active_session_attrs)))

    async def _async_cb(conn: Any, tag: str | None) -> None:
        _ = tag
        staged = dict(conn.pending_session_attrs) if conn.pending_session_attrs is not None else None
        await conn.execute("BEGIN init_ctx(); END;")
        callback_snapshots.append((staged, dict(conn.active_session_attrs)))

    cfg = OracleConfig(
        client_identifier="cfg-cid",
        module="cfg-mod",
        action="cfg-act",
        ecid="cfg-ecid",
        session_callback=_sync_cb if mode == "sync" else _async_cb,
    )

    pool: SyncOraclePool | AsyncOraclePool | None = None
    client: _StubSyncOracleClient | _StubAsyncOracleClient
    driver: SyncOracleDriver | AsyncOracleDriver

    if use_pool:
        if mode == "sync":
            raw_sync = _StubSyncOraclePool(min_size=0, max_size=2)
            pool = SyncOraclePool(cfg, native_pool=raw_sync)
            driver = SyncOracleDriver(cfg, pool=pool)
            raw_pool: _StubSyncOraclePool | _StubAsyncOraclePool = raw_sync
        else:
            raw_async = _StubAsyncOraclePool(min_size=0, max_size=2)
            pool = AsyncOraclePool(cfg, native_pool=raw_async)
            driver = AsyncOracleDriver(cfg, pool=pool)
            raw_pool = raw_async
    else:
        if mode == "sync":
            client = _StubSyncOracleClient()
            driver = SyncOracleDriver(cfg, client=client)
        else:
            client = _StubAsyncOracleClient()
            driver = AsyncOracleDriver(cfg, client=client)

    driver.set_session_attrs(module="query-mod", action="query-act")
    if not use_pool:
        await settle(mode, cast("Any", driver).connect())

    target_client = client if not use_pool else None
    if target_client is not None:
        target_client.queued_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1)
        )
    else:
        assert pool is not None
        assert len(raw_pool.created_clients) == 0

    if use_pool:
        assert await settle(mode, driver.execute("UPDATE items SET n = 1")) == 1
        target_client = raw_pool.created_clients[0]
    else:
        assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == [{"a": 1}]

    assert len(callback_snapshots) == 1
    cb_pending, cb_active = callback_snapshots[0]
    assert cb_pending == {
        "client_identifier": "cfg-cid",
        "module": "cfg-mod",
        "action": "cfg-act",
        "ecid": "cfg-ecid",
    }
    assert cb_active == {
        "client_identifier": "cfg-cid",
        "module": "cfg-mod",
        "action": "cfg-act",
        "ecid": "cfg-ecid",
    }
    assert target_client is not None
    assert target_client.active_session_attrs == {
        "client_identifier": "cfg-cid",
        "module": "query-mod",
        "action": "query-act",
        "ecid": "cfg-ecid",
    }
    await settle(mode, driver.close())
    if pool is not None:
        await settle(mode, pool.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("method_name", ["select", "execute_tuples", "execute_with_description", "select_value"])
async def test_oracle_driver_out_binds_preserved_when_supplied_and_reset_when_none(
    mode: Literal["sync", "async"],
    method_name: str,
) -> None:
    """Verify query methods capture fresh out_binds when supplied and reset to None when absent."""
    stub: _StubSyncOracleClient | _StubAsyncOracleClient = (
        _StubSyncOracleClient() if mode == "sync" else _StubAsyncOracleClient()
    )
    stub.queued_results.extend(
        [
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 99}),
            _oracle.OracleQueryResult(
                [_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1, out_binds={"out": 123}
            ),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(2,)], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1, out_binds={"out": 77}),
            _oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(3,)], rowcount=1),
        ]
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(client=stub) if mode == "sync" else AsyncOracleDriver(client=stub)
    )

    out_var = _oracle.OracleOutBindVar("NUMBER")
    assert await settle(mode, driver.execute("BEGIN :out := 99; END;", {"out": out_var})) == 1
    assert driver.out_binds == {"out": 99}

    call = getattr(driver, method_name)
    await settle(mode, call("SELECT 1 AS a FROM dual", out_binds={"out": "NUMBER"}))
    captured: Any = driver.out_binds
    assert captured == {"out": 123}

    await settle(mode, call("SELECT 2 AS a FROM dual", out_binds={"out": "NUMBER"}))
    cleared: Any = driver.out_binds
    assert cleared is None

    assert await settle(mode, driver.execute("BEGIN :out := 77; END;", {"out": out_var})) == 1
    refreshed: Any = driver.out_binds
    assert refreshed == {"out": 77}

    await settle(mode, call("SELECT 3 AS a FROM dual"))
    final_out_binds: Any = driver.out_binds
    assert final_out_binds is None
    await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("rollback_fails", [False, True])
async def test_oracle_driver_close_rolls_back_uncommitted_pooled_transaction(
    monkeypatch: pytest.MonkeyPatch,
    mode: Literal["sync", "async"],
    rollback_fails: bool,
) -> None:
    """Verify driver.close() rolls back pinned uncommitted pooled transactions before releasing to the pool."""
    raw_pool: _StubSyncOraclePool | _StubAsyncOraclePool = (
        _StubSyncOraclePool(min_size=0, max_size=2) if mode == "sync" else _StubAsyncOraclePool(min_size=0, max_size=2)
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


class _SessionlessSyncClient(_StubSyncOracleClient):
    """Sync stub client recording sessionless transaction, TXN_PRIORITY, and suspend_on_success calls."""

    def __init__(self, *, fail_execute: bool = False) -> None:
        super().__init__()
        self.sessionless_calls: list[tuple[str, Any]] = []
        self.txn_priorities: list[str] = []
        self.rollback_calls: int = 0
        self.fail_execute = fail_execute

    def rollback(self) -> None:
        self.rollback_calls += 1
        super().rollback()

    def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self._ensure_open()
        resolved = transaction_id if transaction_id is not None else b"generated-txid-16"
        self.in_transaction = True
        self.sessionless_calls.append(("begin", (resolved, timeout, defer_round_trip)))
        return resolved

    def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        self._ensure_open()
        self.in_transaction = True
        self.sessionless_calls.append(("resume", (transaction_id, timeout, defer_round_trip)))
        return transaction_id

    def suspend_sessionless_transaction(self) -> None:
        self._ensure_open()
        self.in_transaction = False
        self.sessionless_calls.append(("suspend", None))

    def set_transaction_priority(self, priority: str) -> None:
        self._ensure_open()
        self.txn_priorities.append(priority)
        self.calls.append(("set_transaction_priority", priority))

    def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        suspend_on_success: bool = False,
    ) -> _oracle.OracleQueryResult:
        if self.fail_execute:
            raise OperationalError("ORA-00942: table or view does not exist")
        self.calls.append(
            (
                "execute",
                {
                    "sql": sql,
                    "params": params,
                    "out_binds": out_binds,
                    "fetch_decimals": fetch_decimals,
                    "enable_lowercase_column_names": enable_lowercase_column_names,
                    "suspend_on_success": suspend_on_success,
                },
            )
        )
        if suspend_on_success:
            self.in_transaction = False
        return self._pop_result(enable_lowercase_column_names)


class _SessionlessAsyncClient(_StubAsyncOracleClient):
    """Async stub client recording sessionless transaction, TXN_PRIORITY, and suspend_on_success calls."""

    def __init__(self, *, fail_execute: bool = False) -> None:
        super().__init__()
        self._sync = _SessionlessSyncClient(fail_execute=fail_execute)

    @property
    def sessionless_calls(self) -> list[tuple[str, Any]]:
        """Recorded sessionless operations on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).sessionless_calls

    @property
    def txn_priorities(self) -> list[str]:
        """Recorded transaction priority changes on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).txn_priorities

    @property
    def rollback_calls(self) -> int:
        """Number of rollback calls observed on the underlying sync stub."""
        return cast("_SessionlessSyncClient", self._sync).rollback_calls

    async def rollback(self) -> None:
        self._sync.rollback()

    async def begin_sessionless_transaction(
        self,
        transaction_id: bytes | None = None,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return cast("_SessionlessSyncClient", self._sync).begin_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def resume_sessionless_transaction(
        self,
        transaction_id: bytes,
        *,
        timeout: int = 60,
        defer_round_trip: bool = True,
    ) -> bytes:
        return cast("_SessionlessSyncClient", self._sync).resume_sessionless_transaction(
            transaction_id, timeout=timeout, defer_round_trip=defer_round_trip
        )

    async def suspend_sessionless_transaction(self) -> None:
        cast("_SessionlessSyncClient", self._sync).suspend_sessionless_transaction()

    async def set_transaction_priority(self, priority: str) -> None:
        cast("_SessionlessSyncClient", self._sync).set_transaction_priority(priority)

    async def execute(
        self,
        sql: str,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        out_binds: Any = None,
        fetch_decimals: bool = False,
        enable_lowercase_column_names: bool | None = None,
        suspend_on_success: bool = False,
    ) -> _oracle.OracleQueryResult:
        return cast("_SessionlessSyncClient", self._sync).execute(
            sql,
            params,
            out_binds=out_binds,
            fetch_decimals=fetch_decimals,
            enable_lowercase_column_names=enable_lowercase_column_names,
            suspend_on_success=suspend_on_success,
        )


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_native_client_sessionless_and_priority_validation(mode: Literal["sync", "async"]) -> None:
    """Verify native SyncOracleClient/AsyncOracleClient sessionless validation and deferred state."""
    closed_port = _reserve_closed_local_port()
    client: Any = (
        _oracle.SyncOracleClient(host="127.0.0.1", port=closed_port, service_name="FREEPDB1", user="hr", password="pw")
        if mode == "sync"
        else _oracle.AsyncOracleClient(
            host="127.0.0.1", port=closed_port, service_name="FREEPDB1", user="hr", password="pw"
        )
    )
    assert "suspend_on_success" in inspect.signature(client.execute).parameters

    try:
        generated = await settle(mode, client.begin_sessionless_transaction(defer_round_trip=True))
        assert isinstance(generated, bytes)
        assert len(generated) == 16
        assert bool(client.in_transaction) is True

        await settle(mode, client.suspend_sessionless_transaction())
        assert bool(client.in_transaction) is False

        resumed = await settle(
            mode,
            client.resume_sessionless_transaction("tx-resume-1", timeout=0, defer_round_trip=True),
        )
        assert resumed == b"tx-resume-1"
        assert bool(client.in_transaction) is True

        await settle(mode, client.set_transaction_priority("medium"))
        with pytest.raises(ConnectionFailure):
            await settle(mode, client.commit())
        with pytest.raises(ConnectionFailure):
            await settle(mode, client.rollback())
        await settle(mode, client.suspend_sessionless_transaction())
        assert bool(client.in_transaction) is False

        await settle(mode, client.begin_sessionless_transaction(b"tx-noop-commit", defer_round_trip=True))
        await settle(mode, client.commit())
        assert bool(client.in_transaction) is False

        for bad_txid in ("", b"", "x" * 65):
            with pytest.raises(InterfaceError, match="transaction_id"):
                await settle(mode, client.begin_sessionless_transaction(bad_txid))
            with pytest.raises(InterfaceError, match="transaction_id"):
                await settle(mode, client.resume_sessionless_transaction(bad_txid))

        with pytest.raises(InterfaceError, match="timeout"):
            await settle(mode, client.begin_sessionless_transaction(b"tx-ok", timeout=0))
        with pytest.raises(InterfaceError, match="timeout"):
            await settle(mode, client.resume_sessionless_transaction(b"tx-ok", timeout=-1))
        with pytest.raises(InterfaceError, match="priority"):
            await settle(mode, client.set_transaction_priority("URGENT"))
    finally:
        await settle(mode, client.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_sessionless_lifecycle_priority_and_pool_release_without_rollback(
    mode: Literal["sync", "async"],
) -> None:
    """Verify pooled Sync/AsyncOracleDriver sessionless begin/resume/suspend, TXN_PRIORITY, and suspend_on_success."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.extend(
        [
            _oracle.OracleQueryResult([], [], rowcount=3),
            _oracle.OracleQueryResult([], [], rowcount=2),
        ]
    )
    raw_pool: _StubSyncOraclePool | _StubAsyncOraclePool = (
        _StubSyncOraclePool(min_size=0, max_size=2) if mode == "sync" else _StubAsyncOraclePool(min_size=0, max_size=2)
    )
    raw_pool._idle.append(cast("Any", stub_client))
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    assert "suspend_on_success" in inspect.signature(driver.execute).parameters

    await settle(mode, driver.set_transaction_priority("low"))
    txid = await settle(mode, driver.begin_sessionless_transaction("tx-pooled-1", timeout=45, defer_round_trip=True))
    assert txid == b"tx-pooled-1"
    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1
    assert stub_client.txn_priorities == ["LOW"]

    await settle(mode, driver.suspend_sessionless_transaction())
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1
    assert stub_client.rollback_calls == 0

    resumed_id = await settle(mode, driver.resume_sessionless_transaction(txid, timeout=15, defer_round_trip=False))
    assert resumed_id == b"tx-pooled-1"
    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1

    affected = await settle(mode, driver.execute("UPDATE items SET n = n + 1", suspend_on_success=True))
    assert affected == 3
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1
    assert stub_client.rollback_calls == 0
    assert stub_client.sessionless_calls == [
        ("begin", (b"tx-pooled-1", 45, True)),
        ("suspend", None),
        ("resume", (b"tx-pooled-1", 15, False)),
    ]
    assert (
        "execute",
        {
            "sql": "UPDATE items SET n = n + 1",
            "params": None,
            "out_binds": None,
            "fetch_decimals": False,
            "enable_lowercase_column_names": True,
            "suspend_on_success": True,
        },
    ) in stub_client.calls

    with pytest.raises(InterfaceError, match="priority"):
        await settle(mode, driver.set_transaction_priority("URGENT"))

    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_unpooled_sessionless_and_priority_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify unpooled Sync/AsyncOracleDriver sessionless lifecycle, priority, and suspend_on_success."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.append(_oracle.OracleQueryResult([], [], rowcount=4))
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(client=stub_client) if mode == "sync" else AsyncOracleDriver(client=stub_client)
    )

    await settle(mode, driver.set_transaction_priority("HIGH"))
    assert stub_client.txn_priorities == ["HIGH"]

    txid = await settle(mode, driver.begin_sessionless_transaction())
    assert txid == b"generated-txid-16"
    assert bool(driver.in_transaction) is True

    affected = await settle(mode, driver.execute("DELETE FROM items WHERE id = 1", suspend_on_success=True))
    assert affected == 4
    assert bool(driver.in_transaction) is False

    await settle(mode, driver.resume_sessionless_transaction(txid))
    assert bool(driver.in_transaction) is True
    await settle(mode, driver.suspend_sessionless_transaction())
    assert bool(driver.in_transaction) is False
    assert stub_client.rollback_calls == 0

    await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_suspend_on_success_preserves_pinned_lease_on_error(
    mode: Literal["sync", "async"],
) -> None:
    """Verify failed execute(..., suspend_on_success=True) keeps the sessionless transaction pinned for rollback."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient(fail_execute=True) if mode == "sync" else _SessionlessAsyncClient(fail_execute=True)
    )
    raw_pool: _StubSyncOraclePool | _StubAsyncOraclePool = (
        _StubSyncOraclePool(min_size=0, max_size=1) if mode == "sync" else _StubAsyncOraclePool(min_size=0, max_size=1)
    )
    raw_pool._idle.append(cast("Any", stub_client))
    pool: SyncOraclePool | AsyncOraclePool = (
        SyncOraclePool(native_pool=raw_pool) if mode == "sync" else AsyncOraclePool(native_pool=raw_pool)
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(pool=pool) if mode == "sync" else AsyncOracleDriver(pool=pool)
    )

    await settle(mode, driver.begin_sessionless_transaction(b"tx-fail-1"))
    with pytest.raises(OperationalError, match="ORA-00942"):
        await settle(mode, driver.execute("UPDATE missing_tbl SET n = 1", suspend_on_success=True))

    assert bool(driver.in_transaction) is True
    assert pool.borrowed_size == 1
    assert stub_client.rollback_calls == 0

    await settle(mode, driver.rollback())
    assert bool(driver.in_transaction) is False
    assert pool.borrowed_size == 0
    assert stub_client.rollback_calls == 1

    await settle(mode, driver.close())
    await settle(mode, pool.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_suspend_on_success_tracks_session_context(
    mode: Literal["sync", "async"],
) -> None:
    """Verify execute_dml(..., suspend_on_success=True) updates session context tracking."""
    stub_client: _SessionlessSyncClient | _SessionlessAsyncClient = (
        _SessionlessSyncClient() if mode == "sync" else _SessionlessAsyncClient()
    )
    stub_client.queued_results.extend(
        [
            _oracle.OracleQueryResult([], [], rowcount=1),
            _oracle.OracleQueryResult([], [], rowcount=1),
        ]
    )
    driver: SyncOracleDriver | AsyncOracleDriver = (
        SyncOracleDriver(client=stub_client) if mode == "sync" else AsyncOracleDriver(client=stub_client)
    )

    await settle(mode, driver.begin_sessionless_transaction(b"tx-ctx-1"))
    await settle(
        mode,
        driver.execute(
            "BEGIN DBMS_SESSION.SET_IDENTIFIER(:identifier); END;",
            {"identifier": "tenant-42"},
            suspend_on_success=True,
        ),
    )
    assert driver._session_context[("USERENV", "CLIENT_IDENTIFIER")] == "tenant-42"

    await settle(mode, driver.begin_sessionless_transaction(b"tx-ctx-2"))
    await settle(
        mode,
        driver.execute(
            "BEGIN DBMS_SESSION.CLEAR_IDENTIFIER; END;",
            suspend_on_success=True,
        ),
    )
    assert ("USERENV", "CLIENT_IDENTIFIER") not in driver._session_context
    await settle(mode, driver.close())
