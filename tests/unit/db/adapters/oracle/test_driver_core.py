"""Unit tests for Oracle client lifecycle, Arrow/SHM, TNS/wallet, and 26ai vector/OSON codecs."""

import asyncio
import contextvars
import gc
import inspect
import io
import sys
import weakref
import zipfile
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

import pyarrow as pa
import pytest

from tests._support import settle
from tests._support.sql_adapters.oracle import (
    EmployeeRow,
    StubAsyncOracleClient,
    StubAsyncOraclePool,
    StubSyncOracleClient,
    StubSyncOraclePool,
    reserve_closed_local_port,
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
from vertebra.db.adapters.oracle import _native as _oracle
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
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    QueryCancelledError,
)
from vertebra.typing import (
    ImproperConfigurationError,
    VertebraError,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path


_SINGLE_CALL_NATIVE_METHODS: frozenset[str] = frozenset({"fetch_rows", "fetch_dicts", "fetch_value", "execute_dml"})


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

    with pytest.raises(InterfaceError, match=match_substr):
        _oracle.SyncOracleClient(**bad_kwargs)
    with pytest.raises(InterfaceError, match=match_substr):
        _oracle.AsyncOracleClient(**bad_kwargs)


def test_sync_oracle_client_fail_loud_connect_local_state_and_post_close() -> None:
    """Verify SyncOracleClient fails loud on unreachable ports and preserves local state invariants."""
    closed_port = reserve_closed_local_port()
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


async def test_async_oracle_client_drainer_fail_loud_connect_and_lifecycle() -> None:
    """Verify AsyncOracleClient completion drainer, fail-loud connect(), and post-close checks."""
    closed_port = reserve_closed_local_port()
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


async def test_oracle_execute_many_batches_and_empty_short_circuit() -> None:
    """Verify execute_many dispatches a single batch call and short-circuits empty inputs."""
    batch = [(1, "a"), (2, "b"), (3, "c")]
    sync_stub = StubSyncOracleClient()
    sync_driver = SyncOracleDriver(client=sync_stub)
    assert sync_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", []) == 0
    assert sync_stub.calls == []
    assert sync_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", batch) == 3
    assert len(sync_stub.calls) == 1
    assert sync_stub.calls[0][0] == "execute_many"
    assert sync_stub.calls[0][1]["params_seq"] == [[1, "a"], [2, "b"], [3, "c"]]
    sync_driver.close()

    async_stub = StubAsyncOracleClient()
    async_driver = AsyncOracleDriver(client=async_stub)
    assert await async_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", []) == 0
    assert async_stub.calls == []
    assert await async_driver.execute_many("INSERT INTO items (id, name) VALUES (:1, :2)", batch) == 3
    assert len(async_stub.calls) == 1
    assert async_stub.calls[0][0] == "execute_many"
    await async_driver.close()


async def test_oracle_lowercase_column_names_toggle() -> None:
    """Verify enable_lowercase_column_names=True (default) vs False across description, dicts, and structs."""
    query = "SELECT 1 AS EMPLOYEE_ID, 'Ada' AS FIRST_NAME FROM DUAL"
    raw_res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("EMPLOYEE_ID", "NUMBER"), _oracle.OracleColumn("FIRST_NAME", "VARCHAR2")],
        [(1, "Ada")],
        rowcount=1,
    )

    lower_stub = StubSyncOracleClient()
    lower_stub.queued_results.extend([raw_res, raw_res, raw_res])
    lower_driver = SyncOracleDriver(
        OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=True)),
        client=lower_stub,
    )
    rows, cols = lower_driver.execute_with_description(query)
    assert cols == ("employee_id", "first_name")
    assert rows == [(1, "Ada")]
    assert lower_driver.select(query) == [{"employee_id": 1, "first_name": "Ada"}]
    assert lower_driver.select(query, schema_type=EmployeeRow) == [EmployeeRow(employee_id=1, first_name="Ada")]
    lower_driver.close()

    upper_stub = StubSyncOracleClient()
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

    async_stub = StubAsyncOracleClient()
    async_stub.queued_results.extend([raw_res, raw_res])
    async_upper = AsyncOracleDriver(
        OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=False)),
        client=async_stub,
    )
    _, acols_u = await async_upper.execute_with_description(query)
    assert acols_u == ("EMPLOYEE_ID", "FIRST_NAME")
    assert await async_upper.select(query) == [{"EMPLOYEE_ID": 1, "FIRST_NAME": "Ada"}]
    await async_upper.close()


async def test_oracle_arrow59_inline_and_shm_escalation() -> None:
    """Verify inline vs VTBARROW SHM escalation across SyncOracleDriver and AsyncOracleDriver."""
    query = "SELECT LEVEL AS ID, 'item_' AS NAME FROM DUAL CONNECT BY LEVEL <= 5"
    sample_rows = [(idx, f"item_{idx}") for idx in range(1, 6)]
    sample_cols = ("ID", "NAME")

    sync_stub = StubSyncOracleClient()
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

    async_stub = StubAsyncOracleClient()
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


async def test_oracle_stream_arrow_batches_sync_and_async() -> None:
    """Verify stream_arrow_batches yields chunked ArrowCursor batches with matching IPC streams."""
    query = "SELECT LEVEL AS ID, 'item' AS NAME FROM DUAL CONNECT BY LEVEL <= 5"
    res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("NAME", "VARCHAR2")],
        [(idx, "item") for idx in range(1, 6)],
        rowcount=5,
    )

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_results.append(res)
    sync_driver = SyncOracleDriver(client=sync_stub)
    sync_batches = list(sync_driver.stream_arrow_batches(query, batch_size=2))
    assert [len(b) for b in sync_batches] == [2, 2, 1]
    assert sum(len(b.buffer_view()) for b in sync_batches) > 0
    sync_driver.close()

    async_stub = StubAsyncOracleClient()
    async_stub.queued_results.append(res)
    async_driver = AsyncOracleDriver(client=async_stub)
    async_lengths: list[int] = []
    async for batch in async_driver.stream_arrow_batches(query, batch_size=2):
        with batch:
            async_lengths.append(len(batch))
            assert len(batch.buffer_view()) > 0
    assert async_lengths == [2, 2, 1]
    await async_driver.close()


async def test_oracle_load_from_arrow_direct_path_and_identifier_validation() -> None:
    """Verify load_from_arrow APPEND_VALUES hint precedence, empty short-circuit, and identifier validation."""
    table = pa.Table.from_pydict({"id": [1, 2], "name": ["a", "b"]})
    empty_table = pa.Table.from_pydict({"id": [], "name": []})

    sync_stub = StubSyncOracleClient()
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

    async_stub = StubAsyncOracleClient()
    async_driver = AsyncOracleDriver(client=async_stub)
    assert await async_driver.load_from_arrow("items", empty_table) == 0
    assert await async_driver.load_from_arrow("items", table, direct_path=True) == 2
    assert async_stub.calls[0][1]["sql"] == "INSERT /*+ APPEND_VALUES */ INTO items (id, name) VALUES (:1, :2)"
    with pytest.raises((ValueError, ProgrammingError)):
        await async_driver.load_from_arrow("bad;table", table)
    await async_driver.close()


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


def test_oracle_driver_defers_native_extension_import() -> None:
    """Verify importing vertebra.db.adapters.oracle.driver does not eagerly import vertebra.db.adapters.oracle._native."""
    saved = {
        name: sys.modules.pop(name)
        for name in list(sys.modules)
        if name in {"vertebra.db.adapters.oracle._native", "vertebra.db.adapters.oracle.driver"}
    }
    try:
        drv_mod = ensure_module("vertebra.db.adapters.oracle.driver")
        assert "vertebra.db.adapters.oracle._native" not in sys.modules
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
    stub = StubSyncOracleClient()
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


def test_async_oracle_driver_execute_dml_many_out_bind_and_errors() -> None:
    """Verify async DML rowcount, execute_many, out-bind population, and ORA-00001 IntegrityError."""

    async def _run() -> None:
        stub = StubAsyncOracleClient()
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


def test_sync_oracle_driver_typed_select_value_type_dml_and_out_binds_reset() -> None:
    """Verify schema_type hydration via fetch_rows, value_type coercion, NotFoundError, and out_binds reset."""
    stub = StubSyncOracleClient()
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

    hydrated = driver.select("SELECT employee_id, first_name FROM employees", schema_type=EmployeeRow)
    assert hydrated == [EmployeeRow(employee_id=1, first_name="Ada")]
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


def test_async_oracle_driver_typed_select_value_type_returning_and_out_binds_reset() -> None:
    """Verify async schema_type hydration, value_type, NotFoundError, exec_returning, and out_binds reset."""

    async def _run() -> None:
        stub = StubAsyncOracleClient()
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

        hydrated = await driver.select("SELECT employee_id, first_name FROM employees", schema_type=EmployeeRow)
        assert hydrated == [EmployeeRow(employee_id=1, first_name="Ada")]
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
            schema_type=EmployeeRow,
        ) == [EmployeeRow(employee_id=8, first_name="Linus")]
        await driver.close()

    asyncio.run(_run())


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

    sync_stub = StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as sync_driver:
        loaded = sync_driver.load_from_arrow("items", _make_source(), columns=("id", "label"), direct_path=True)
        assert loaded == 2
        assert not any(call[0] == "execute_many" for call in sync_stub.calls)
        arrow_calls = [payload for name, payload in sync_stub.calls if name == "load_from_arrow"]
        assert len(arrow_calls) == 1
        assert arrow_calls[0]["table_name"] == "items"
        assert arrow_calls[0]["columns"] == ["id", "label"]
        assert arrow_calls[0]["direct_path"] is True

    async_stub = StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        loaded = await async_driver.load_from_arrow("items", _make_source(), columns=("id", "label"), direct_path=False)
        assert loaded == 2
        assert not any(call[0] == "execute_many" for call in async_stub.calls)
        arrow_calls = [payload for name, payload in async_stub.calls if name == "load_from_arrow"]
        assert len(arrow_calls) == 1
        assert arrow_calls[0]["table_name"] == "items"
        assert arrow_calls[0]["columns"] == ["id", "label"]
        assert arrow_calls[0]["direct_path"] is False


def test_oracle_driver_and_pool_base_mro_and_shared_limits() -> None:
    """Verify sync and async Oracle pools report matching limits and stats."""
    cfg = OracleConfig(host="db.internal", service_name="FREEPDB1", pool_min_size=1, pool_max_size=4)
    sync_pool = SyncOraclePool(cfg, native_pool=StubSyncOraclePool(min_size=1, max_size=4))
    async_pool = AsyncOraclePool(cfg, native_pool=StubAsyncOraclePool(min_size=1, max_size=4))
    assert (sync_pool.min_size, sync_pool.max_size, sync_pool.size) == (
        async_pool.min_size,
        async_pool.max_size,
        async_pool.size,
    )
    assert sync_pool.stats() == async_pool.stats()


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


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("method_name", ["select", "execute_tuples", "execute_with_description", "select_value"])
async def test_oracle_driver_out_binds_preserved_when_supplied_and_reset_when_none(
    mode: Literal["sync", "async"],
    method_name: str,
) -> None:
    """Verify query methods capture fresh out_binds when supplied and reset to None when absent."""
    stub: StubSyncOracleClient | StubAsyncOracleClient = (
        StubSyncOracleClient() if mode == "sync" else StubAsyncOracleClient()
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


def _oracle_closed_port_client(mode: Literal["sync", "async"], *, connect_timeout: float = 0.5) -> Any:
    """Create a sync or async native Oracle client targeting a closed loopback port."""
    client_cls: Any = _oracle.SyncOracleClient if mode == "sync" else _oracle.AsyncOracleClient
    return client_cls(
        host="127.0.0.1",
        port=reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=connect_timeout,
    )


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("vector_return_format", ["list", "vector_view", "bytes"])
async def test_oracle_cursor_creation_options_and_validation(
    mode: Literal["sync", "async"],
    vector_return_format: str,
) -> None:
    """Verify sync and async OracleClient.cursor() zero-I/O options, vector_return_format, and session flag."""
    client = _oracle_closed_port_client(mode)
    cursor_cls: type[Any] = _oracle.SyncOracleCursor if mode == "sync" else _oracle.AsyncOracleCursor
    try:
        with pytest.raises(InterfaceError, match="vector_return_format"):
            client.cursor(vector_return_format="x")

        cur = client.cursor(
            enable_uuid_binary=True,
            fetch_decimals=True,
            vector_return_format=vector_return_format,
            enable_lowercase_column_names=False,
            lazy_begin=False,
        )
        assert isinstance(cur, cursor_cls)
        assert cur.touches_session_context is False
        cur.arraysize = 16
        assert cur.arraysize == 16
        await settle(mode, cur.close())
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cursor_bind_validation_and_session_flag(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async OracleCursor bind InterfaceError mapping, failure clearing, and session flag tracking."""
    client = _oracle_closed_port_client(mode)
    try:
        cur = client.cursor()
        assert await settle(mode, cur.executemany("BEGIN DBMS_SESSION.SET_IDENTIFIER(:1); END;", [])) is cur
        assert cur.rowcount == 0
        assert cur.description is None
        touches_ctx = cur.touches_session_context
        assert touches_ctx is True

        assert await settle(mode, cur.executemany("INSERT INTO t (id) VALUES (:1)", [])) is cur
        assert cur.rowcount == 0
        touches_ctx = cur.touches_session_context
        assert touches_ctx is False

        invalid_params: list[Any] = ["not-a-seq", b"bytes", 42, {123: "v"}]
        for bad_params in invalid_params:
            with pytest.raises(InterfaceError):
                await settle(mode, cur.execute("SELECT :1 FROM dual", bad_params))
            assert cur.description is None
            assert cur.rowcount == -1
            assert cur.lastrowid is None
            assert cur.touches_session_context is False

        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(mode, cur.execute("SELECT 1 AS a, 'x' AS b FROM dual"))
        assert cur.description is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None
        assert cur.touches_session_context is False
        await settle(mode, cur.close())
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_cursor_lazy_begin_and_lease_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async OracleClient lazy_begin transaction opening and LeaseGuard attach/release/drop."""
    client_cls: Any = _oracle.SyncOracleClient if mode == "sync" else _oracle.AsyncOracleClient
    client = _oracle_closed_port_client(mode)
    try:
        default_cur = client.cursor()
        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(mode, default_cur.execute("INSERT INTO t VALUES (1)"))
        in_tx = client.in_transaction
        assert in_tx is False

        tx_cur = client.cursor(lazy_begin=True)
        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(mode, tx_cur.execute("INSERT INTO t VALUES (1)"))
        in_tx = client.in_transaction
        assert in_tx is True

        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(mode, tx_cur.execute("INSERT INTO t VALUES (2)"))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.rollback())
        in_tx = client.in_transaction
        assert in_tx is False

        calls: list[str] = []
        client.attach_lease(lambda: calls.append("first"))
        client.release_lease()
        client.release_lease()
        assert calls == ["first"]

        client.attach_lease(lambda: calls.append("second"))
        client.attach_lease(lambda: calls.append("third"))
        assert calls == ["first", "second"]

        await settle(mode, client.close())
        assert calls == ["first", "second", "third"]

        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, tx_cur.execute("INSERT INTO t VALUES (3)"))
        assert tx_cur.description is None
        assert tx_cur.rowcount == -1
    finally:
        await settle(mode, client.close())

    drop_calls: list[int] = []
    ephemeral = client_cls(
        host="127.0.0.1",
        port=reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )
    ephemeral.attach_lease(lambda: drop_calls.append(1))
    del ephemeral
    gc.collect()
    assert drop_calls == [1]


def test_oracle_out_bind_var_and_surface() -> None:
    """Verify OracleOutBindVar constructor, attributes, getvalue/setvalue, and converter behavior."""
    var = _oracle.OracleOutBindVar("NUMBER", arraysize=0, outconverter=str)
    assert type(var).__module__ == "vertebra.db.adapters.oracle._native"
    assert var.type_code == "NUMBER"
    assert var.size == 0
    assert var.arraysize == 1
    assert var.outconverter is str
    assert var.values == [None]
    assert var.getvalue(0) is None

    same_list = var.values
    var.setvalue(2, 5)
    assert var.values is same_list
    assert var.values == [None, None, 5]
    assert var.getvalue(2) == "5"
    assert var.getvalue(0) is None
    with pytest.raises(IndexError):
        var.getvalue(9)

    var.type_code = "VARCHAR2"
    var.size = 64
    var.arraysize = 3
    var.outconverter = None
    var.values = ["a", "b", "c"]
    assert var.type_code == "VARCHAR2"
    assert var.size == 64
    assert var.arraysize == 3
    assert var.outconverter is None
    assert var.getvalue(1) == "b"


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_out_bind_cursor_var_and_size_noops(mode: Literal["sync", "async"]) -> None:
    """Verify SyncOracleCursor and AsyncOracleCursor var(), setinputsizes(), setoutputsize(), and out_binds."""
    client = _oracle_closed_port_client(mode)
    try:
        cur = client.cursor()
        assert cur.out_binds is None
        if mode == "sync":
            cur_any: Any = cur
            with pytest.raises(AttributeError):
                cur_any.out_binds = {}
            var = cur.var(int)
            assert var.size == 0
            assert var.arraysize == 1
            assert var.values == [None]
            cur.setinputsizes(10, 20)
            cur.setoutputsize(100)
            cur.setoutputsize(100, 1)
        else:
            var = cur.var(int, size=8, arraysize=2, outconverter=str)
            assert var.size == 8
            assert var.arraysize == 2
            assert var.values == [None, None]
            cur.setinputsizes(10)
            cur.setoutputsize(200, 2)
        assert isinstance(var, _oracle.OracleOutBindVar)

        await settle(mode, cur.close())
        with pytest.raises(InterfaceError, match="closed"):
            cur.var(int)
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("param_shape", ["named", "positional", "duck_typed"])
async def test_oracle_out_bind_executemany_rejected(mode: Literal["sync", "async"], param_shape: str) -> None:
    """Verify executemany rejects out-bind variables with NotSupportedError on sync and async cursors."""

    class _DuckOutVar:
        def __init__(self) -> None:
            self.type_code = "NUMBER"

        def setvalue(self, pos: int, value: Any) -> None:
            self._last = (pos, value)

    client = _oracle_closed_port_client(mode)
    try:
        cur = client.cursor()
        var_obj: Any = _DuckOutVar() if param_shape == "duck_typed" else cur.var("NUMBER")
        batch: list[Any] = [{"out": var_obj}] if param_shape == "named" else [(1, var_obj)]
        with pytest.raises(NotSupportedError):
            await settle(mode, cur.executemany("INSERT INTO t (a) VALUES (:1)", batch))
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "params_factory", "out_binds"),
    [
        ("BEGIN :out := :a + 1; END;", lambda cur: {"a": 41, "out": cur.var("NUMBER")}, None),
        ("BEGIN :2 := :1 + 1; END;", lambda cur: [41, cur.var("NUMBER")], None),
        (
            "INSERT INTO t (name) VALUES (:name) RETURNING id INTO :id",
            lambda cur: {"name": "x", "id": cur.var("NUMBER")},
            None,
        ),
        ("BEGIN :out := 1; END;", lambda cur: {"out": cur.var("STRING")}, {"out": "NUMBER"}),
        ("BEGIN :out := 1; END;", lambda cur: {"OUT": cur.var("NUMBER")}, None),
        ("SELECT 1 FROM dual", lambda _cur: (), None),
    ],
)
async def test_oracle_out_bind_execute_accepts_vars_and_keyword_hints(
    mode: Literal["sync", "async"],
    sql: str,
    params_factory: Any,
    out_binds: dict[str, str] | list[str] | None,
) -> None:
    """Verify SyncOracleCursor and AsyncOracleCursor execute accept out-bind vars and keyword-only out_binds."""
    client = _oracle_closed_port_client(mode)
    try:
        cur = client.cursor()
        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(mode, cur.execute(sql, params_factory(cur), out_binds=out_binds))
        assert cur.out_binds is None
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_out_bind_execute_keyword_only_and_validation(mode: Literal["sync", "async"]) -> None:
    """Verify execute rejects positional out_binds with TypeError and string out_binds with InterfaceError."""
    client = _oracle_closed_port_client(mode)
    try:
        cur = client.cursor()
        exec_fn: Any = cur.execute
        with pytest.raises(TypeError):
            await settle(mode, exec_fn("SELECT 1 FROM dual", (), ["NUMBER"]))
        with pytest.raises(InterfaceError, match="out_binds"):
            await settle(mode, cur.execute("SELECT 1 FROM dual", (), out_binds="NUMBER"))
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("lowercase", "expected_rows"),
    [
        (True, [{"a": 1}]),
        (False, [{"A": 1}]),
    ],
)
async def test_oracle_driver_cursor_select_and_casing(
    mode: Literal["sync", "async"],
    lowercase: bool,
    expected_rows: list[dict[str, Any]],
) -> None:
    """Verify OracleDriver.select routes through single-call fetch_dicts with cached _cursor_options."""
    stub_cls: Any = StubSyncOracleClient if mode == "sync" else StubAsyncOracleClient
    driver_cls: Any = SyncOracleDriver if mode == "sync" else AsyncOracleDriver
    stub = stub_cls()
    stub.queued_results.append(_oracle.OracleQueryResult([_oracle.OracleColumn("A", "NUMBER")], [(1,)], rowcount=1))
    cfg = OracleConfig(
        driver_features=OracleDriverFeatures(
            enable_lowercase_column_names=lowercase,
            enable_uuid_binary=False,
            fetch_decimals=True,
            vector_return_format="array",
        )
    )
    driver = driver_cls(cfg, client=stub)
    opts = driver._cursor_options()
    assert driver._cursor_options() is opts
    assert opts == {
        "enable_uuid_binary": False,
        "fetch_decimals": True,
        "vector_return_format": "array",
        "enable_lowercase_column_names": lowercase,
    }
    assert await settle(mode, driver.select("SELECT 1 AS a FROM dual")) == expected_rows
    assert stub.cursor_calls == []
    fetch_calls = [payload for kind, payload in stub.calls if kind == "fetch_dicts"]
    assert len(fetch_calls) == 1
    assert fetch_calls[0]["enable_lowercase_column_names"] is lowercase
    assert fetch_calls[0]["fetch_decimals"] is True
    await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("lazy_begin", [False, True])
async def test_oracle_driver_cursor_and_checkout_cursor_contracts(
    mode: Literal["sync", "async"],
    lazy_begin: bool,
) -> None:
    """Verify cursor() on pooled/unpooled/tx drivers and checkout_cursor() lifecycle."""

    @asynccontextmanager
    async def _sync_cm(cm: Any) -> "AsyncIterator[Any]":
        with cm as value:
            yield value

    stub_cls: Any = StubSyncOracleClient if mode == "sync" else StubAsyncOracleClient
    raw_pool_cls: Any = StubSyncOraclePool if mode == "sync" else StubAsyncOraclePool
    pool_cls: Any = SyncOraclePool if mode == "sync" else AsyncOraclePool
    driver_cls: Any = SyncOracleDriver if mode == "sync" else AsyncOracleDriver

    single_stub = stub_cls()
    single_driver = driver_cls(client=single_stub)
    single_cur = single_driver.cursor(lazy_begin=lazy_begin)
    assert single_stub.cursor_calls[-1]["lazy_begin"] is lazy_begin
    await settle(mode, single_cur.close())
    await settle(mode, single_driver.close())

    pool = pool_cls(native_pool=raw_pool_cls(min_size=0, max_size=2))
    pooled_driver = driver_cls(pool=pool)
    with pytest.raises(
        InterfaceError,
        match=r"cursor\(\) needs an open transaction on a pooled Oracle driver; use checkout_cursor\(\)",
    ):
        pooled_driver.cursor(lazy_begin=lazy_begin)

    checkout_cm = (
        pooled_driver.checkout_cursor(lazy_begin=lazy_begin)
        if mode == "async"
        else _sync_cm(pooled_driver.checkout_cursor(lazy_begin=lazy_begin))
    )
    async with checkout_cm as cur:
        stub_cur: Any = cur
        backing_client = stub_cur._sync._client if mode == "async" else stub_cur._client
        backing_client.queued_results.append(
            _oracle.OracleQueryResult([_oracle.OracleColumn("VAL", "NUMBER")], [(1,)], rowcount=1)
        )
        await settle(mode, cur.execute("SELECT 1 FROM dual"))
        assert await settle(mode, cur.fetchall()) == [(1,)]
        assert stub_cur.lazy_begin is lazy_begin
        assert pool.borrowed_size == 1
    assert stub_cur.closed is True
    assert pool.borrowed_size == 0
    assert pool.idle_size == 1

    await settle(mode, pooled_driver.begin())
    try:
        tx_cur: Any = pooled_driver.cursor(lazy_begin=lazy_begin)
        if mode == "async":
            assert tx_cur._sync._client is cast("StubAsyncOracleClient", pooled_driver.client)._sync
        else:
            assert tx_cur._client is cast("Any", pooled_driver.client)
        assert tx_cur.lazy_begin is lazy_begin
        await settle(mode, tx_cur.close())
    finally:
        await settle(mode, pooled_driver.rollback())
    assert pool.borrowed_size == 0
    await settle(mode, pooled_driver.close())
    await settle(mode, pool.close())


def test_oracle_native_objects_support_weakref_and_cursor_rowfactory_validation() -> None:
    """Native Oracle clients, pools, and cursors support weak references and validate `rowfactory`."""
    refs: weakref.WeakSet[Any] = weakref.WeakSet()
    sync_client = _oracle.SyncOracleClient(host="nonexistent.invalid", service_name="FREEPDB1")
    async_client = _oracle.AsyncOracleClient(host="nonexistent.invalid", service_name="FREEPDB1")
    sync_pool = _oracle.SyncOraclePool(host="nonexistent.invalid", service_name="FREEPDB1", min_size=0, max_size=1)
    async_pool = _oracle.AsyncOraclePool(host="nonexistent.invalid", service_name="FREEPDB1", min_size=0, max_size=1)
    sync_cursor = sync_client.cursor()
    async_cursor = async_client.cursor()

    refs.add(sync_client)
    refs.add(async_client)
    refs.add(sync_pool)
    refs.add(async_pool)
    refs.add(sync_cursor)
    refs.add(async_cursor)
    assert len(refs) == 6
    assert weakref.ref(sync_client)() is sync_client
    assert weakref.ref(async_cursor)() is async_cursor

    assert sync_cursor.rowfactory is None
    assert async_cursor.rowfactory is None

    def _factory(*cols: Any) -> dict[str, Any]:
        return {"cols": cols}

    sync_cursor.rowfactory = _factory
    async_cursor.rowfactory = _factory
    assert sync_cursor.rowfactory is _factory
    assert async_cursor.rowfactory is _factory
    sync_cursor.rowfactory = None
    async_cursor.rowfactory = None
    assert sync_cursor.rowfactory is None
    assert async_cursor.rowfactory is None

    with pytest.raises(TypeError):
        sync_cursor.rowfactory = cast("Any", 42)
    with pytest.raises(TypeError):
        async_cursor.rowfactory = cast("Any", "not-callable")

    with pytest.raises((InterfaceError, ProgrammingError, ValueError)):
        sync_cursor.callproc("bad; DROP TABLE x")
    with pytest.raises((InterfaceError, ProgrammingError, ValueError)):
        sync_cursor.callfunc("bad; DROP TABLE x", int)
    with pytest.raises(ProgrammingError, match="NOT_A_TYPE"):
        sync_cursor.callfunc("pkg.fn", "NOT_A_TYPE")
    with pytest.raises(TypeError, match="return_type"):
        sync_cursor.callfunc("pkg.fn", cast("Any", object()))

    sync_cursor.close()
    sync_client.close()
    sync_pool.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_native_cursor_execute_suspend_on_success_signature_and_validation(
    mode: Literal["sync", "async"],
) -> None:
    """Verify native sync/async OracleCursor.execute exposes suspend_on_success, rejects queries, and forwards DML."""
    client = _oracle_closed_port_client(mode, connect_timeout=0.25)
    try:
        client_sig = inspect.signature(client.execute).parameters
        assert "suspend_on_success" in client_sig
        assert client_sig["suspend_on_success"].kind is inspect.Parameter.KEYWORD_ONLY
        assert client_sig["suspend_on_success"].default is False

        cur = client.cursor()
        cursor_sig = inspect.signature(cur.execute).parameters
        assert "suspend_on_success" in cursor_sig
        assert cursor_sig["suspend_on_success"].kind is inspect.Parameter.KEYWORD_ONLY
        assert cursor_sig["suspend_on_success"].default is False

        for bad_sql in (
            "SELECT 1 FROM dual",
            "/* lead */ WITH cte AS (SELECT 1 FROM dual) SELECT * FROM cte",
            "   ",
        ):
            with pytest.raises(InterfaceError, match="suspend_on_success"):
                await settle(mode, cur.execute(bad_sql, suspend_on_success=True))

        with pytest.raises(InterfaceError, match="suspend_on_success"):
            await settle(
                mode,
                cur.execute(
                    "SELECT 1 FROM dual",
                    out_binds={"out": "NUMBER"},
                    suspend_on_success=True,
                ),
            )

        assert cur.rowcount == -1
        assert cur.description is None

        with pytest.raises((ConnectionFailure, OperationalError)):
            await settle(
                mode,
                cur.execute("INSERT INTO t (id) VALUES (:1)", [1], suspend_on_success=True),
            )
    finally:
        await settle(mode, cur.close())
        await settle(mode, client.close())


def test_oracledb_crate_ttc_pipeline_capability_probe() -> None:
    """Verify ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED and QueryCancelledError availability."""
    assert _oracle.ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED is False
    assert issubclass(QueryCancelledError, OperationalError)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_contextvar_does_not_grow_across_drivers(mode: Literal["sync", "async"]) -> None:
    """Creating, mutating, and closing many Oracle drivers keeps contextvars HAMT size constant."""
    driver_cls: Any = SyncOracleDriver if mode == "sync" else AsyncOracleDriver
    stub_cls: Any = StubSyncOracleClient if mode == "sync" else StubAsyncOracleClient

    warmup = driver_cls(client=stub_cls())
    assert warmup._current_request_state() is warmup._default_request_state
    assert warmup._session_context == {}
    assert driver_cls._request_state_var.get() is None
    warmup._set_session_context_entry(("USERENV", "CLIENT_IDENTIFIER"), "warmup")
    await settle(mode, warmup.close())
    baseline_len = len(contextvars.copy_context())
    assert driver_cls._request_state_var.get() is None

    for idx in range(1000):
        driver = driver_cls(client=stub_cls())
        driver._set_session_context_entry(("USERENV", "CLIENT_IDENTIFIER"), f"t-{idx}")
        driver._last_out_binds = {"out": idx}
        await settle(mode, driver.close())

    assert len(contextvars.copy_context()) == baseline_len
    assert driver_cls._request_state_var.get() is None

    unclosed = driver_cls(client=stub_cls())
    unclosed._set_session_context_entry(("USERENV", "CLIENT_IDENTIFIER"), "gc-me")
    del unclosed
    gc.collect()
    sweeper = driver_cls(client=stub_cls())
    sweeper._set_session_context_entry(("USERENV", "CLIENT_IDENTIFIER"), "sweep")
    assert len(driver_cls._request_state_var.get() or {}) == 1
    await settle(mode, sweeper.close())
    assert driver_cls._request_state_var.get() is None


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("force_shm", "expected_force_shm"),
    [
        (None, True),
        (False, False),
    ],
)
async def test_oracle_select_to_arrow_threshold_zero_uses_native_force_shm(
    mode: Literal["sync", "async"],
    force_shm: bool | None,
    expected_force_shm: bool,
) -> None:
    """`select_to_arrow(..., threshold_rows=0)` takes the native `query_arrow` path with `force_shm=True` when unset."""
    stub: Any = StubSyncOracleClient() if mode == "sync" else StubAsyncOracleClient()
    stub.queued_arrow.append(([(1, "alpha")], ("ID", "NAME")))
    driver_cls: Any = SyncOracleDriver if mode == "sync" else AsyncOracleDriver
    driver = driver_cls(client=stub)
    try:
        with await settle(
            mode,
            driver.select_to_arrow("SELECT 1 AS ID, 'alpha' AS NAME FROM DUAL", threshold_rows=0, force_shm=force_shm),
        ) as cur:
            assert cur.used_shm is expected_force_shm
            assert len(cur) == 1
        arrow_calls = [payload for kind, payload in stub.calls if kind == "query_arrow"]
        assert len(arrow_calls) == 1
        assert arrow_calls[0]["force_shm"] is expected_force_shm
    finally:
        await settle(mode, driver.close())


class _DescriptorColumn:
    """Lightweight column descriptor carrying `char_length` for offline `describe()` unit tests."""

    __slots__ = ("char_length", "db_size", "name", "nullable", "oracle_type", "precision", "scale", "type_code")

    def __init__(
        self,
        name: str,
        oracle_type: str,
        *,
        type_code: int = 1,
        db_size: int | None = None,
        char_length: int | None = None,
        precision: int | None = None,
        scale: int | None = None,
        nullable: bool = True,
    ) -> None:
        self.name = name
        self.oracle_type = oracle_type
        self.type_code = type_code
        self.db_size = db_size
        self.char_length = char_length
        self.precision = precision
        self.scale = scale
        self.nullable = nullable


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_driver_describe_standalone_and_pooled(mode: Literal["sync", "async"]) -> None:
    """Verify `describe()` forwards casing defaults/overrides, preserves `char_length`, and manages pooled leases."""
    sample_cols = (
        _DescriptorColumn("id", "NUMBER", type_code=2, precision=10, scale=2, nullable=False),
        _DescriptorColumn("name", "VARCHAR2", type_code=1, db_size=40, char_length=40, nullable=True),
    )

    standalone_stub: Any = StubSyncOracleClient() if mode == "sync" else StubAsyncOracleClient()
    standalone_stub.queued_describe.extend([sample_cols, sample_cols])
    driver_cls: Any = SyncOracleDriver if mode == "sync" else AsyncOracleDriver
    standalone_cfg = OracleConfig(driver_features=OracleDriverFeatures(enable_lowercase_column_names=False))
    standalone_driver = driver_cls(standalone_cfg, client=standalone_stub)
    try:
        cols_default = await settle(mode, standalone_driver.describe("SELECT id, name FROM items WHERE id = :1"))
        assert len(cols_default) == 2
        assert cols_default[0].precision == 10
        assert cols_default[0].scale == 2
        assert cols_default[0].nullable is False
        assert cols_default[0].char_length is None
        assert cols_default[1].char_length == 40
        assert standalone_stub.calls[0] == (
            "describe",
            {
                "sql": "SELECT id, name FROM items WHERE id = :1",
                "enable_lowercase_column_names": False,
            },
        )

        cols_override = await settle(
            mode,
            standalone_driver.describe("SELECT id, name FROM items", enable_lowercase_column_names=True),
        )
        assert len(cols_override) == 2
        assert standalone_stub.calls[1] == (
            "describe",
            {
                "sql": "SELECT id, name FROM items",
                "enable_lowercase_column_names": True,
            },
        )
    finally:
        await settle(mode, standalone_driver.close())

    pooled_stub: Any = StubSyncOracleClient() if mode == "sync" else StubAsyncOracleClient()
    pooled_stub.queued_describe.extend([sample_cols, sample_cols])
    raw_pool: Any = (
        StubSyncOraclePool(min_size=0, max_size=2) if mode == "sync" else StubAsyncOraclePool(min_size=0, max_size=2)
    )
    raw_pool._idle.append(pooled_stub)
    pool_cls: Any = SyncOraclePool if mode == "sync" else AsyncOraclePool
    pool = pool_cls(native_pool=raw_pool)
    pooled_driver = driver_cls(pool=pool)
    try:
        described = await settle(mode, pooled_driver.describe("SELECT id, name FROM items"))
        assert len(described) == 2
        assert described[1].char_length == 40
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1

        if mode == "sync":
            with pooled_driver.transaction():
                assert pool.borrowed_size == 1
                tx_described = pooled_driver.describe("SELECT id, name FROM items")
                assert len(tx_described) == 2
                assert tx_described[1].char_length == 40
                assert pool.borrowed_size == 1
        else:
            async with pooled_driver.transaction():
                assert pool.borrowed_size == 1
                tx_described = await pooled_driver.describe("SELECT id, name FROM items")
                assert len(tx_described) == 2
                assert tx_described[1].char_length == 40
                assert pool.borrowed_size == 1
        assert pool.borrowed_size == 0
        assert pool.idle_size == 1

        fatal_err = OperationalError("ORA-03113: end-of-file on communication channel")
        fatal_err.vendor_code = 3113
        fatal_err.sqlstate = "08006"
        pooled_stub.queued_describe.append(fatal_err)
        with pytest.raises(OperationalError, match="ORA-03113"):
            await settle(mode, pooled_driver.describe("SELECT id, name FROM items"))
        assert pooled_stub.closed is True
        assert pool.borrowed_size == 0
        assert pool.idle_size == 0
        assert pool.size == 0
    finally:
        await settle(mode, pooled_driver.close())
        await settle(mode, pool.close())
