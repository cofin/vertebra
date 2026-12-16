"""Unit tests for Oracle native sync and async cursors, out binds, and checkout contracts."""

import gc
import inspect
import weakref
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest

import vertebra._oracle as _oracle
from tests.unit.db._doubles import settle
from tests.unit.db.adapters.oracle._doubles import (
    _reserve_closed_local_port,
    _StubAsyncOracleClient,
    _StubAsyncOraclePool,
    _StubSyncOracleClient,
    _StubSyncOraclePool,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePool,
    SyncOracleDriver,
    SyncOraclePool,
)
from vertebra.db.adapters.oracle.config import (
    OracleConfig,
    OracleDriverFeatures,
)
from vertebra.db.driver import (
    ConnectionFailure,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.mark.parametrize("vector_return_format", ["list", "vector_view", "bytes"])
def test_sync_cursor_creation_options_and_validation(vector_return_format: str) -> None:
    """Verify SyncOracleClient.cursor() zero-I/O creation, options, fetch controls, and context manager."""
    client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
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
        assert isinstance(cur, _oracle.SyncOracleCursor)
        assert cur.description is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None
        assert cur.arraysize == 1
        assert cur.touches_session_context is False

        cur.arraysize = 16
        assert cur.arraysize == 16
        for bad_size in (0, -1, -100):
            with pytest.raises(ProgrammingError, match="arraysize"):
                cur.arraysize = bad_size

        assert cur.fetchone() is None
        assert cur.fetchmany(0) == []
        assert cur.fetchmany() == []
        assert cur.fetchall() == []
        with pytest.raises(ProgrammingError, match="non-negative"):
            cur.fetchmany(-1)

        with cur as entered:
            assert entered is cur
        with pytest.raises(InterfaceError, match="closed"):
            cur.fetchone()
    finally:
        client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager_closes_and_propagates_exceptions(raise_exc: bool) -> None:
    """Verify AsyncOracleCursor async context manager yields self, closes on exit, and propagates exceptions."""
    client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    try:
        cur = client.cursor()
        assert isinstance(cur, _oracle.AsyncOracleCursor)
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with cur as entered:
                    assert entered is cur
                    raise RuntimeError("boom")
        else:
            async with cur as entered:
                assert entered is cur

        with pytest.raises(InterfaceError, match="closed"):
            await cur.fetchone()
        assert await cur.__aexit__(None, None, None) is False
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_closed_bind_validation_and_session_flag(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async OracleCursor closed errors, bind InterfaceError mapping, and session flag tracking."""
    client_cls: Any = {"sync": _oracle.SyncOracleClient, "async": _oracle.AsyncOracleClient}[mode]
    client = client_cls(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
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
        await settle(mode, cur.close())
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, cur.execute("SELECT 1 FROM dual"))
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, cur.executemany("INSERT INTO t VALUES (:1)", [(1,)]))
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, cur.fetchone())
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, cur.fetchmany(1))
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, cur.fetchall())
    finally:
        await settle(mode, client.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_lazy_begin_and_lease_lifecycle(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async OracleClient lazy_begin transaction opening and LeaseGuard attach/release/drop."""
    client_cls: Any = {"sync": _oracle.SyncOracleClient, "async": _oracle.AsyncOracleClient}[mode]
    client = client_cls(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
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
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
    )
    ephemeral.attach_lease(lambda: drop_calls.append(1))
    del ephemeral
    gc.collect()
    assert drop_calls == [1]


@pytest.mark.anyio
@pytest.mark.parametrize("vector_return_format", ["list", "vector_view", "bytes"])
async def test_async_cursor_creation_options_and_validation(vector_return_format: str) -> None:
    """Verify AsyncOracleClient.cursor() zero-I/O creation, options, and fetch controls."""
    client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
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
        assert isinstance(cur, _oracle.AsyncOracleCursor)
        assert cur.description is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None
        assert cur.arraysize == 1
        assert cur.touches_session_context is False

        cur.arraysize = 8
        assert cur.arraysize == 8
        for bad_size in (0, -2):
            with pytest.raises(ProgrammingError, match="arraysize"):
                cur.arraysize = bad_size

        assert await cur.fetchone() is None
        assert await cur.fetchmany(0) == []
        assert await cur.fetchmany() == []
        assert await cur.fetchall() == []
        with pytest.raises(ProgrammingError, match="non-negative"):
            await cur.fetchmany(-1)

        await cur.close()
        await cur.close()
        with pytest.raises(InterfaceError, match="closed"):
            await cur.fetchone()
    finally:
        await client.close()


def test_cursor_out_bind_var_and_surface() -> None:
    """Verify OracleOutBindVar constructor, attributes, getvalue/setvalue, and converter behavior."""
    var = _oracle.OracleOutBindVar("NUMBER", arraysize=0, outconverter=str)
    assert type(var).__module__ == "vertebra._oracle"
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


@pytest.mark.anyio
async def test_cursor_out_bind_cursor_var_and_size_noops() -> None:
    """Verify SyncOracleCursor and AsyncOracleCursor var(), setinputsizes(), setoutputsize(), and out_binds."""
    sync_client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    async_client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    try:
        sync_cur = sync_client.cursor()
        assert sync_cur.out_binds is None
        sync_cur_any: Any = sync_cur
        with pytest.raises(AttributeError):
            sync_cur_any.out_binds = {}
        sync_var = sync_cur.var(int)
        assert isinstance(sync_var, _oracle.OracleOutBindVar)
        assert sync_var.values == [None]
        assert sync_var.arraysize == 1
        assert sync_var.size == 0
        sync_cur.setinputsizes(10, 20)
        sync_cur.setoutputsize(100)
        sync_cur.setoutputsize(100, 1)

        sync_cur.close()
        with pytest.raises(InterfaceError, match="closed"):
            sync_cur.var(int)

        async_cur = async_client.cursor()
        assert async_cur.out_binds is None
        async_var = async_cur.var(int, size=8, arraysize=2, outconverter=str)
        assert isinstance(async_var, _oracle.OracleOutBindVar)
        assert async_var.size == 8
        assert async_var.arraysize == 2
        assert async_var.values == [None, None]
        async_cur.setinputsizes(10)
        async_cur.setoutputsize(200, 2)

        await async_cur.close()
        with pytest.raises(InterfaceError, match="closed"):
            async_cur.var(int)
    finally:
        sync_client.close()
        await async_client.close()


@pytest.mark.parametrize("param_shape", ["named", "positional", "duck_typed"])
@pytest.mark.anyio
async def test_cursor_out_bind_executemany_rejected(param_shape: str) -> None:
    """Verify executemany rejects out-bind variables with NotSupportedError on sync and async cursors."""

    class _DuckOutVar:
        def __init__(self) -> None:
            self.type_code = "NUMBER"

        def setvalue(self, pos: int, value: Any) -> None:
            self._last = (pos, value)

    sync_client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    async_client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    try:
        sync_cur = sync_client.cursor()
        async_cur = async_client.cursor()
        var_obj: Any = _DuckOutVar() if param_shape == "duck_typed" else sync_cur.var("NUMBER")
        batch: list[Any] = [{"out": var_obj}] if param_shape == "named" else [(1, var_obj)]

        with pytest.raises(NotSupportedError):
            sync_cur.executemany("INSERT INTO t (a) VALUES (:1)", batch)
        with pytest.raises(NotSupportedError):
            await async_cur.executemany("INSERT INTO t (a) VALUES (:1)", batch)
    finally:
        sync_client.close()
        await async_client.close()


@pytest.mark.parametrize(
    ("sql", "params_factory", "out_binds"),
    [
        (
            "BEGIN :out := :a + 1; END;",
            lambda cur: {"a": 41, "out": cur.var("NUMBER")},
            None,
        ),
        (
            "BEGIN :2 := :1 + 1; END;",
            lambda cur: [41, cur.var("NUMBER")],
            None,
        ),
        (
            "INSERT INTO t (name) VALUES (:name) RETURNING id INTO :id",
            lambda cur: {"name": "x", "id": cur.var("NUMBER")},
            None,
        ),
        (
            "BEGIN :out := 1; END;",
            lambda cur: {"out": cur.var("STRING")},
            {"out": "NUMBER"},
        ),
        (
            "BEGIN :out := 1; END;",
            lambda cur: {"OUT": cur.var("NUMBER")},
            None,
        ),
        (
            "SELECT 1 FROM dual",
            lambda _cur: (),
            None,
        ),
    ],
)
@pytest.mark.anyio
async def test_cursor_out_bind_execute_accepts_vars_and_keyword_hints(
    sql: str,
    params_factory: Any,
    out_binds: dict[str, str] | list[str] | None,
) -> None:
    """Verify SyncOracleCursor and AsyncOracleCursor execute accept out-bind vars and keyword-only out_binds."""
    sync_client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    async_client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    try:
        sync_cur = sync_client.cursor()
        with pytest.raises((ConnectionFailure, OperationalError)):
            sync_cur.execute(sql, params_factory(sync_cur), out_binds=out_binds)
        assert sync_cur.out_binds is None

        async_cur = async_client.cursor()
        with pytest.raises((ConnectionFailure, OperationalError)):
            await async_cur.execute(sql, params_factory(async_cur), out_binds=out_binds)
        assert async_cur.out_binds is None
    finally:
        sync_client.close()
        await async_client.close()


@pytest.mark.anyio
async def test_cursor_out_bind_execute_keyword_only_and_validation() -> None:
    """Verify execute rejects positional out_binds with TypeError and string out_binds with InterfaceError."""
    sync_client = _oracle.SyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    async_client = _oracle.AsyncOracleClient(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.5,
    )
    try:
        sync_cur = sync_client.cursor()
        sync_exec: Any = sync_cur.execute
        with pytest.raises(TypeError):
            sync_exec("SELECT 1 FROM dual", (), ["NUMBER"])
        with pytest.raises(InterfaceError, match="out_binds"):
            sync_cur.execute("SELECT 1 FROM dual", (), out_binds="NUMBER")

        async_cur = async_client.cursor()
        async_exec: Any = async_cur.execute
        with pytest.raises(TypeError):
            await async_exec("SELECT 1 FROM dual", (), ["NUMBER"])
        with pytest.raises(InterfaceError, match="out_binds"):
            await async_cur.execute("SELECT 1 FROM dual", (), out_binds="NUMBER")
    finally:
        sync_client.close()
        await async_client.close()


@pytest.mark.anyio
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
    stub_cls: Any = {"sync": _StubSyncOracleClient, "async": _StubAsyncOracleClient}[mode]
    driver_cls: Any = {"sync": SyncOracleDriver, "async": AsyncOracleDriver}[mode]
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


@pytest.mark.anyio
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

    stub_cls: Any = {"sync": _StubSyncOracleClient, "async": _StubAsyncOracleClient}[mode]
    raw_pool_cls: Any = {"sync": _StubSyncOraclePool, "async": _StubAsyncOraclePool}[mode]
    pool_cls: Any = {"sync": SyncOraclePool, "async": AsyncOraclePool}[mode]
    driver_cls: Any = {"sync": SyncOracleDriver, "async": AsyncOracleDriver}[mode]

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
            assert tx_cur._sync._client is cast("_StubAsyncOracleClient", pooled_driver.client)._sync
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_native_cursor_execute_suspend_on_success_signature_and_validation(
    mode: Literal["sync", "async"],
) -> None:
    """Verify native sync/async OracleCursor.execute exposes suspend_on_success, rejects queries, and forwards DML."""
    client_cls: Any = {"sync": _oracle.SyncOracleClient, "async": _oracle.AsyncOracleClient}[mode]
    client = client_cls(
        host="127.0.0.1",
        port=_reserve_closed_local_port(),
        service_name="FREEPDB1",
        user="hr",
        password="test-token-placeholder",
        connect_timeout=0.25,
    )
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
