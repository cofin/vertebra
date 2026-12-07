"""Unit tests for Vertebra SQLSpec cached statement executor dispatch."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal, cast

import pytest
from sqlspec.driver import (
    AsyncCachedStatementExecutor,
    SyncCachedStatementExecutor,
)
from sqlspec.exceptions import (
    OperationalError,
    OperationCancelledError,
    SQLParsingError,
    UniqueViolationError,
)
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime

from tests.unit.db._doubles import settle
from tests.unit.extensions.sqlspec._doubles import (
    EMBEDDED_NATIVE_DRIVERS,
    CountingDriver,
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    SampleAsyncAdapter,
    SampleSyncAdapter,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import (
    InterfaceError,
    ProgrammingError,
    QueryCancelledError,
)
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.driver import ThreadOffloadAsyncDatabaseDriver
from vertebra.extensions.sqlspec._driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery.driver import BigQueryAsyncDriver, BigQuerySyncDriver
from vertebra.extensions.sqlspec.adapters.duckdb.driver import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteAsyncDriver, SQLiteSyncDriver

if TYPE_CHECKING:
    pass


class _SingleCallSyncCursor(RecordingSyncCursor):
    """Sync cursor double propagating configured errors, rowcount, and lastrowid."""

    _driver: _SingleCallSyncNative

    def __init__(self, driver: _SingleCallSyncNative) -> None:
        super().__init__(driver)

    def execute(self, sql: str, parameters: Any = None) -> _SingleCallSyncCursor:
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        super().execute(sql, parameters)
        self.lastrowid = self._driver.lastrowid
        if self.description is None:
            self.rowcount = self._driver.rowcount
        return self


class _SingleCallSyncClient:
    """Sync client double recording single-call fetch_rows and execute_dml invocations."""

    def __init__(self, driver: _SingleCallSyncNative) -> None:
        self._driver = driver

    def fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        self._driver.calls.append(("fetch_rows", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        cols = self._driver._columns or (list(self._driver._rows[0].keys()) if self._driver._rows else [])
        tuple_rows = [tuple(r.get(c) for c in cols) for r in self._driver._rows]
        return tuple_rows, tuple(cols)

    def execute_dml(self, sql: str, params: Any = ()) -> tuple[int, int | None]:
        self._driver.calls.append(("client_execute_dml", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        return self._driver.rowcount, self._driver.lastrowid


class _SingleCallSyncNative(RecordingSyncNativeDriver):
    """Sync native driver double supporting single-call methods and optional bound client methods."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        rowcount: int = 1,
        lastrowid: int | None = 7,
        with_client: bool = False,
        fail_with: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self.fail_with = fail_with
        if with_client:
            self._client = _SingleCallSyncClient(self)
            self._fetch_rows = self._client.fetch_rows
            self._run_dml = self._client.execute_dml

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        if self.fail_with is not None:
            raise self.fail_with
        return super().execute_with_description(sql, parameters, **kwargs)

    def execute_dml(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        _ = kwargs
        self.calls.append(("execute_dml", sql, parameters))
        if self.fail_with is not None:
            raise self.fail_with
        return self.rowcount, self.lastrowid

    def cursor(self, *, lazy_begin: bool = False) -> _SingleCallSyncCursor:
        _ = lazy_begin
        self.calls.append(("cursor", "", None))
        return _SingleCallSyncCursor(self)


class _SingleCallAsyncCursor(RecordingAsyncCursor):
    """Async cursor double propagating configured errors, rowcount, and lastrowid."""

    _driver: _SingleCallAsyncNative

    def __init__(self, driver: _SingleCallAsyncNative) -> None:
        super().__init__(driver)

    async def execute(self, sql: str, parameters: Any = None) -> _SingleCallAsyncCursor:
        self._driver.awaited += 1
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        await super().execute(sql, parameters)
        self.lastrowid = self._driver.lastrowid
        if self.description is None:
            self.rowcount = self._driver.rowcount
        return self


class _SingleCallAsyncClient:
    """Async client double recording single-call fetch_rows and execute_dml invocations."""

    def __init__(self, driver: _SingleCallAsyncNative) -> None:
        self._driver = driver

    async def fetch_rows(self, sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        self._driver.awaited += 1
        self._driver.calls.append(("fetch_rows", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        cols = self._driver._columns or (list(self._driver._rows[0].keys()) if self._driver._rows else [])
        tuple_rows = [tuple(r.get(c) for c in cols) for r in self._driver._rows]
        return tuple_rows, tuple(cols)

    async def execute_dml(self, sql: str, params: Any = ()) -> tuple[int, int | None]:
        self._driver.awaited += 1
        self._driver.calls.append(("client_execute_dml", sql, params))
        if self._driver.fail_with is not None:
            raise self._driver.fail_with
        return self._driver.rowcount, self._driver.lastrowid


class _SingleCallAsyncNative(RecordingAsyncNativeDriver):
    """Async native driver double supporting single-call methods and optional bound client methods."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        rowcount: int = 1,
        lastrowid: int | None = 7,
        with_client: bool = False,
        fail_with: BaseException | None = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.rowcount = rowcount
        self.lastrowid = lastrowid
        self.fail_with = fail_with
        self.awaited: int = 0
        if with_client:
            self._client = _SingleCallAsyncClient(self)
            self._fetch_rows = self._client.fetch_rows
            self._run_dml = self._client.execute_dml

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        self.awaited += 1
        if self.fail_with is not None:
            raise self.fail_with
        return await super().execute_with_description(sql, parameters, **kwargs)

    async def execute_dml(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        _ = kwargs
        self.awaited += 1
        self.calls.append(("execute_dml", sql, parameters))
        if self.fail_with is not None:
            raise self.fail_with
        return self.rowcount, self.lastrowid

    def cursor(self, *, lazy_begin: bool = False) -> _SingleCallAsyncCursor:
        _ = lazy_begin
        self.calls.append(("cursor", "", None))
        return _SingleCallAsyncCursor(self)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_native_cache_hit_opens_no_cursor(mode: Literal["sync", "async"]) -> None:
    """A cached sync or async SQLSpec query calls the bound client directly without opening a cursor."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, "sqlite")]
    native = native_cls(cfg)
    counting = CountingDriver(native, mode)
    adapter = adapter_cls(counting)
    try:
        assert counting.forwarded_names.count("_fetch_rows") == 1
        assert counting.forwarded_names.count("_run_dml") == 1

        first = await settle(mode, adapter.execute("SELECT ? AS a", 10))
        assert first.all() == [{"a": 10}]

        cursor_calls_before = counting.cursor_calls
        execute_calls_before = counting.cursor_counts.get("execute", 0)
        counting.forwarded_names.clear()

        second = await settle(mode, adapter.execute("SELECT ? AS a", 25))
        assert second.all() == [{"a": 25}]
        assert counting.cursor_calls == cursor_calls_before
        assert counting.cursor_counts.get("execute", 0) == execute_calls_before
        assert counting.forwarded_names == []
    finally:
        await settle(mode, native.close())


_SINGLE_CALL_NATIVE_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": _SingleCallSyncNative,
    "async": _SingleCallAsyncNative,
}


_BASE_DRIVER_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": BaseSyncDriver,
    "async": BaseAsyncDriver,
}


_SAMPLE_ADAPTER_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SampleSyncAdapter,
    "async": SampleAsyncAdapter,
}


_RECORDING_NATIVE_BY_MODE: dict[Literal["sync", "async"], type[Any]] = {
    "sync": RecordingSyncNativeDriver,
    "async": RecordingAsyncNativeDriver,
}


_CACHE_HIT_ADAPTERS = [
    pytest.param(
        {"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver},
        True,
        True,
        True,
        "fetch_rows",
        "client_execute_dml",
        id="sqlite",
    ),
    pytest.param(
        {"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver},
        True,
        True,
        True,
        "fetch_rows",
        "client_execute_dml",
        id="duckdb",
    ),
    pytest.param(
        {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="postgres",
    ),
    pytest.param(
        {"sync": MySQLSyncDriver, "async": MySQLAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="mysql",
    ),
    pytest.param(
        {"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver},
        True,
        True,
        False,
        "execute_with_description",
        "execute_dml",
        id="mssql",
    ),
    pytest.param(
        {"sync": OracleSyncDriver, "async": OracleAsyncDriver},
        False,
        False,
        False,
        "",
        "",
        id="oracle",
    ),
    pytest.param(
        {"sync": SpannerSyncDriver, "async": SpannerAsyncDriver},
        False,
        True,
        False,
        "",
        "",
        id="spanner",
    ),
    pytest.param(
        {"sync": BigQuerySyncDriver, "async": BigQueryAsyncDriver},
        False,
        True,
        False,
        "",
        "",
        id="bigquery",
    ),
]


_REGISTERED_CACHE_HIT_ADAPTERS = [
    pytest.param(
        {"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver},
        True,
        "fetch_rows",
        "client_execute_dml",
        id="sqlite",
    ),
    pytest.param(
        {"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver},
        True,
        "fetch_rows",
        "client_execute_dml",
        id="duckdb",
    ),
    pytest.param(
        {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="postgres",
    ),
    pytest.param(
        {"sync": MySQLSyncDriver, "async": MySQLAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="mysql",
    ),
    pytest.param(
        {"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver},
        False,
        "execute_with_description",
        "execute_dml",
        id="mssql",
    ),
]


_CACHE_HIT_MAPPED_ERRORS = [
    pytest.param(
        lambda: NativeIntegrityError("UNIQUE constraint failed: t.id"),
        UniqueViolationError,
        id="integrity",
    ),
    pytest.param(
        lambda: ProgrammingError("syntax error"),
        SQLParsingError,
        id="programming",
    ),
    pytest.param(
        lambda: NativeOperationalError("database is locked"),
        OperationalError,
        id="operational",
    ),
    pytest.param(
        lambda: InterfaceError("closed"),
        OperationalError,
        id="interface",
    ),
    pytest.param(
        lambda: QueryCancelledError("stopped"),
        OperationCancelledError,
        id="cancelled",
    ),
]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "base_hooks_unchanged", "registered", "with_client", "fetch_call", "dml_call"),
    _CACHE_HIT_ADAPTERS,
)
async def test_cache_hit_executor_registration_follows_hook_overrides(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    base_hooks_unchanged: bool,
    registered: bool,
    with_client: bool,
    fetch_call: str,
    dml_call: str,
) -> None:
    """Cache-hit executor accepts base driver owner only when base hooks match and runs one call."""
    _ = dml_call
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)
    if registered:
        await settle(mode, adapter.execute("SELECT 1 AS a"))
        native.calls.clear()
        if mode == "async":
            native.awaited = 0
        cached_res = await settle(mode, adapter.execute("SELECT 1 AS a"))
        assert cached_res.all() == [{"a": 1}]
        if fetch_call:
            assert len(native.calls) == 1
            assert native.calls[0][0] == fetch_call
            if mode == "async":
                assert native.awaited == 1

    probe_calls = 0

    def _sync_probe_fetch(sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        nonlocal probe_calls
        _ = (sql, params)
        probe_calls += 1
        return [(99,)], ("a",)

    def _sync_probe_dml(sql: str, params: Any = ()) -> tuple[int, int | None]:
        _ = (sql, params)
        return 1, None

    async def _async_probe_fetch(sql: str, params: Any = ()) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        nonlocal probe_calls
        _ = (sql, params)
        probe_calls += 1
        return [(99,)], ("a",)

    async def _async_probe_dml(sql: str, params: Any = ()) -> tuple[int, int | None]:
        _ = (sql, params)
        return 1, None

    probe_fetch: Any = _sync_probe_fetch if mode == "sync" else _async_probe_fetch
    probe_dml: Any = _sync_probe_dml if mode == "sync" else _async_probe_dml
    base_driver_cls = _BASE_DRIVER_BY_MODE[mode]
    accepted = adapter.set_cached_statement_executor(
        base_driver_cls._run_cached_statement,
        state=(probe_fetch, probe_dml, adapter._map_exception),
        owner=base_driver_cls,
    )
    assert accepted is base_hooks_unchanged
    if registered:
        after_probe = await settle(mode, adapter.execute("SELECT 1 AS a"))
        if base_hooks_unchanged:
            assert probe_calls == 1
            assert after_probe.all() == [{"a": 99}]
        else:
            assert probe_calls == 0
            assert after_probe.all() == [{"a": 1}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("sql", "kind"),
    [
        pytest.param("SELECT 1 AS a", "fetch", id="select"),
        pytest.param("UPDATE t SET a = 2", "dml", id="update"),
    ],
)
async def test_cache_hit_makes_one_driver_call(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    sql: str,
    kind: str,
) -> None:
    """A cached statement makes exactly one single-call driver invocation with no cursor opened."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)

    await settle(mode, adapter.execute(sql))
    native.calls.clear()
    if mode == "async":
        native.awaited = 0
    await settle(mode, adapter.execute(sql))

    expected_call = fetch_call if kind == "fetch" else dml_call
    cached = adapter._stmt_cache.get(sql)
    assert cached is not None
    assert len(native.calls) == 1
    assert native.calls[0][0] == expected_call
    assert native.calls[0][1] == cached.compiled_sql
    if mode == "async":
        assert native.awaited == 1
    assert all(entry[0] != "cursor" for entry in native.calls)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
async def test_cache_miss_runs_through_cursor(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
) -> None:
    """The first execution of a statement misses the cache and runs through a native cursor."""
    _ = (fetch_call, dml_call)
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], with_client=with_client)
    adapter = adapter_classes[mode](native)

    result = await settle(mode, adapter.execute("SELECT 1 AS a"))

    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute" in call_names
    assert result.all() == [{"a": 1}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("case_name", "sql", "rows", "columns", "rowcount", "lastrowid"),
    [
        pytest.param("select", "SELECT 1 AS a", [{"a": 1}], ["a"], 1, 7, id="select"),
        pytest.param("empty_select", "SELECT 1 AS a", [], ["a"], 0, None, id="empty-select"),
        pytest.param("insert", "INSERT INTO t (a) VALUES (1)", [], [], 1, 7, id="insert"),
        pytest.param("update", "UPDATE t SET a = 2", [], [], 3, 7, id="update"),
        pytest.param("update_no_match", "UPDATE t SET a = 2", [], [], 0, 7, id="update-no-match"),
    ],
)
async def test_cache_hit_result_matches_method_path(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    case_name: str,
    sql: str,
    rows: list[dict[str, Any]],
    columns: list[str],
    rowcount: int,
    lastrowid: int | None,
) -> None:
    """Cached execution results match the method path across SELECT and DML shapes."""
    _ = (fetch_call, dml_call)
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(
        rows=rows,
        columns=columns,
        rowcount=rowcount,
        lastrowid=lastrowid,
        with_client=with_client,
    )
    method_native = native_cls(
        rows=rows,
        columns=columns,
        rowcount=rowcount,
        lastrowid=lastrowid,
        with_client=with_client,
    )
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_result = await settle(mode, exec_adapter.execute(sql))
    method_result = await settle(mode, method_adapter.execute(sql))

    assert exec_result.all() == method_result.all()
    assert exec_result.column_names == method_result.column_names
    assert exec_result.rows_affected == method_result.rows_affected
    assert exec_result.last_inserted_id == method_result.last_inserted_id

    if case_name == "select":
        assert exec_result.all() == [{"a": 1}]
    elif case_name == "empty_select":
        assert exec_result.all() == []
        assert exec_result.column_names == ["a"]
    elif case_name == "insert":
        assert exec_result.rows_affected == 1
        assert exec_result.last_inserted_id == 7
    elif case_name == "update":
        assert exec_result.rows_affected == 3
        assert exec_result.last_inserted_id is None
    elif case_name == "update_no_match":
        assert exec_result.rows_affected == 0
        assert exec_result.last_inserted_id is None


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call"),
    [
        pytest.param({"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver}, True, "fetch_rows", id="sqlite"),
        pytest.param({"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver}, True, "fetch_rows", id="duckdb"),
        pytest.param(
            {"sync": PostgresSyncDriver, "async": PostgresAsyncDriver},
            False,
            "execute_with_description",
            id="postgres",
        ),
    ],
)
async def test_cache_hit_returning_clause_builds_row_result(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
) -> None:
    """INSERT ... RETURNING routes through the fetch callable and matches the method path."""
    sql = "INSERT INTO t (a) VALUES (1) RETURNING a"
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    method_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_native.calls.clear()
    if mode == "async":
        exec_native.awaited = 0

    exec_result = await settle(mode, exec_adapter.execute(sql))
    method_result = await settle(mode, method_adapter.execute(sql))

    assert len(exec_native.calls) == 1
    assert exec_native.calls[0][0] == fetch_call
    if mode == "async":
        assert exec_native.awaited == 1
    assert exec_result.all() == [{"a": 1}]
    assert exec_result.all() == method_result.all()
    assert exec_result.column_names == method_result.column_names
    assert exec_result.rows_affected == method_result.rows_affected


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("adapter_classes", "with_client", "fetch_call", "dml_call"),
    _REGISTERED_CACHE_HIT_ADAPTERS,
)
@pytest.mark.parametrize(
    ("exc_factory", "mapped"),
    [
        pytest.param(lambda: NativeIntegrityError("UNIQUE constraint failed: t.id"), True, id="integrity"),
        pytest.param(lambda: ProgrammingError("syntax error"), True, id="programming"),
        pytest.param(lambda: NativeOperationalError("database is locked"), True, id="operational"),
        pytest.param(lambda: InterfaceError("closed"), True, id="interface"),
        pytest.param(lambda: QueryCancelledError("stopped"), True, id="cancelled"),
        pytest.param(lambda: ValueError("boom"), False, id="unmapped"),
    ],
)
async def test_cache_hit_errors_match_method_path(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    fetch_call: str,
    dml_call: str,
    exc_factory: Any,
    mapped: bool,
) -> None:
    """Errors raised on the cache-hit executor match the method path class and preserve __cause__."""
    _ = (fetch_call, dml_call)
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls = adapter_classes[mode]
    exec_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    method_native = native_cls(rows=[{"a": 1}], columns=["a"], with_client=with_client)
    exec_adapter = adapter_cls(exec_native)
    method_adapter = adapter_cls(method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute("SELECT 1 AS a"))
    await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    exec_error = exc_factory()
    method_error = exc_factory()
    exec_native.fail_with = exec_error
    method_native.fail_with = method_error

    with pytest.raises(Exception) as exec_info:
        await settle(mode, exec_adapter.execute("SELECT 1 AS a"))
    with pytest.raises(Exception) as method_info:
        await settle(mode, method_adapter.execute("SELECT 1 AS a"))

    assert type(exec_info.value) is type(method_info.value)
    if mapped:
        assert exec_info.value.__cause__ is exec_error
    else:
        assert exec_info.value is exec_error


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("exc_factory", "expected_cls"), _CACHE_HIT_MAPPED_ERRORS)
async def test_cache_hit_error_classes_on_base_adapter(
    mode: Literal["sync", "async"],
    exc_factory: Any,
    expected_cls: type[Exception],
) -> None:
    """BaseSyncDriver and BaseAsyncDriver cache-hit executors map native errors to expected SQLSpec exception classes."""
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _SAMPLE_ADAPTER_BY_MODE[mode](native)

    await settle(mode, adapter.execute("SELECT 1 AS a"))
    native_error = exc_factory()
    native.fail_with = native_error

    with pytest.raises(expected_cls) as exc_info:
        await settle(mode, adapter.execute("SELECT 1 AS a"))
    assert exc_info.value.__cause__ is native_error


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cache_hit_with_active_observability_uses_observed_path(mode: Literal["sync", "async"]) -> None:
    """Active statement observers route cached statements through the observed cursor path."""
    events: list[Any] = []
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"])
    adapter = _SAMPLE_ADAPTER_BY_MODE[mode](
        native,
        observability=ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,))),
    )

    await settle(mode, adapter.execute("SELECT 1 AS a"))
    native.calls.clear()
    await settle(mode, adapter.execute("SELECT 1 AS a"))

    call_names = [entry[0] for entry in native.calls]
    assert "cursor" in call_names
    assert "execute_with_description" not in call_names
    assert len(events) == 2


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_cache_hit_on_real_embedded_engines(mode: Literal["sync", "async"], engine: str) -> None:
    """Real SQLite and DuckDB drivers execute cached DML, SELECT, duplicate-key, and closed-client paths."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, engine)]
    native = native_cls(cfg)
    exec_adapter = adapter_cls(native)
    method_adapter = adapter_cls(native)
    method_adapter.set_cached_statement_executor(None)

    try:
        await settle(mode, exec_adapter.execute("CREATE TABLE cache_hit_items (id INTEGER PRIMARY KEY, name TEXT)"))

        first_insert = await settle(
            mode,
            exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (1, "alpha")),
        )
        assert first_insert.rows_affected == 1

        second_insert = await settle(
            mode,
            exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (2, "beta")),
        )
        assert second_insert.rows_affected == 1
        if engine == "sqlite":
            assert second_insert.last_inserted_id == 2
            method_first = await settle(
                mode,
                method_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (3, "gamma")),
            )
            method_second = await settle(
                mode,
                method_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (4, "delta")),
            )
            assert method_first.last_inserted_id == 3
            assert method_second.last_inserted_id == 4

        first_select = await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
        second_select = await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
        expected_rows = (
            [
                {"id": 1, "name": "alpha"},
                {"id": 2, "name": "beta"},
                {"id": 3, "name": "gamma"},
                {"id": 4, "name": "delta"},
            ]
            if engine == "sqlite"
            else [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
        )
        assert first_select.all() == expected_rows
        assert second_select.all() == expected_rows

        with pytest.raises(UniqueViolationError) as dup_info:
            await settle(mode, exec_adapter.execute("INSERT INTO cache_hit_items (id, name) VALUES (?, ?)", (1, "dup")))
        assert type(dup_info.value.__cause__) is NativeIntegrityError

        await settle(mode, method_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
    finally:
        await settle(mode, native.close())

    with pytest.raises(Exception) as exec_closed:
        await settle(mode, exec_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))
    with pytest.raises(Exception) as method_closed:
        await settle(mode, method_adapter.execute("SELECT id, name FROM cache_hit_items ORDER BY id"))

    assert type(exec_closed.value.__cause__) is InterfaceError
    assert type(exec_closed.value) is type(method_closed.value)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_base_execute_dml_runs_one_cursor_statement(mode: Literal["sync", "async"]) -> None:
    """Sync and async DatabaseDriver.execute_dml execute once on a cursor, normalize empty params, and close the cursor."""
    recording_cls: Any = _RECORDING_NATIVE_BY_MODE[mode]
    native = recording_cls()
    result = await settle(mode, native.execute_dml("UPDATE t SET a = 2"))
    assert result == (1, None)
    assert native.calls == [("execute", "UPDATE t SET a = 2", ())]

    def _capturing_init(self: Any) -> None:
        recording_cls.__init__(self)
        self.last_cursor = None

    def _capturing_cursor(self: Any, *, lazy_begin: bool = False) -> RecordingSyncCursor | RecordingAsyncCursor:
        cursor = recording_cls.cursor(self, lazy_begin=lazy_begin)
        self.last_cursor = cursor
        return cast("RecordingSyncCursor | RecordingAsyncCursor", cursor)

    capturing_cls = type(
        "_CapturingCursorNative",
        (recording_cls,),
        {"__init__": _capturing_init, "cursor": _capturing_cursor},
    )
    capturing = capturing_cls()
    assert await settle(mode, capturing.execute_dml("UPDATE t SET a = 2")) == (1, None)
    assert capturing.last_cursor is not None
    assert capturing.last_cursor.closed is True


@pytest.mark.anyio
async def test_thread_offload_execute_dml_delegates_to_sync_driver() -> None:
    """ThreadOffloadAsyncDatabaseDriver.execute_dml runs the paired sync driver's execute_dml on a worker thread."""
    sync_native = RecordingSyncNativeDriver()
    driver = ThreadOffloadAsyncDatabaseDriver(SQLiteConfig(path=":memory:"), sync_native)
    result = await driver.execute_dml("UPDATE t SET a = 2")
    assert result == (1, None)
    assert sync_native.calls == [("execute", "UPDATE t SET a = 2", ())]


def test_cached_statement_executors_conform_to_sqlspec_protocols() -> None:
    """Static and runtime check that BaseSyncDriver and BaseAsyncDriver executors match sqlspec 0.73.0 protocols."""
    sync_exec: SyncCachedStatementExecutor = BaseSyncDriver._run_cached_statement
    async_exec: AsyncCachedStatementExecutor = BaseAsyncDriver._run_cached_statement
    assert callable(sync_exec)
    assert callable(async_exec)


_WATCHED_CACHE_HIT_HOOKS = (
    "with_cursor",
    "collect_rows",
    "resolve_rowcount",
    "resolve_last_inserted_id",
    "handle_database_exceptions",
    "build_cached_select_result",
    "_execute_cache_hit",
    "_execute_cache_hit_with_cursor",
)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("hook_name", _WATCHED_CACHE_HIT_HOOKS)
@pytest.mark.parametrize(
    ("adapter_classes", "with_client"),
    [
        pytest.param({"sync": PostgresSyncDriver, "async": PostgresAsyncDriver}, False, id="postgres"),
        pytest.param({"sync": MySQLSyncDriver, "async": MySQLAsyncDriver}, False, id="mysql"),
        pytest.param({"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver}, False, id="mssql"),
        pytest.param({"sync": SQLiteSyncDriver, "async": SQLiteAsyncDriver}, True, id="sqlite"),
        pytest.param({"sync": DuckDBSyncDriver, "async": DuckDBAsyncDriver}, True, id="duckdb"),
        pytest.param({"sync": BigQuerySyncDriver, "async": BigQueryAsyncDriver}, False, id="bigquery"),
        pytest.param({"sync": SpannerSyncDriver, "async": SpannerAsyncDriver}, False, id="spanner"),
    ],
)
async def test_subclass_overriding_watched_hook_declines_executor(
    mode: Literal["sync", "async"],
    adapter_classes: dict[Literal["sync", "async"], type[Any]],
    with_client: bool,
    hook_name: str,
) -> None:
    """An adapter subclass overriding any watched cache-hit hook invokes it once on a cached execute."""
    adapter_cls = adapter_classes[mode]
    override_calls = 0

    def _override(self: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal override_calls
        override_calls += 1
        return getattr(adapter_cls, hook_name)(self, *args, **kwargs)

    sub_cls = type(f"Sub_{adapter_cls.__name__}_{hook_name}", (adapter_cls,), {hook_name: _override})
    adapter = sub_cls(
        _SINGLE_CALL_NATIVE_BY_MODE[mode](rows=[{"a": 1}], columns=["a"], rowcount=1, with_client=with_client)
    )
    sql = (
        "INSERT INTO items (a) VALUES (1)"
        if hook_name in {"resolve_rowcount", "resolve_last_inserted_id"}
        else "SELECT 1 AS a"
    )
    await settle(mode, adapter.execute(sql))
    override_calls = 0
    await settle(mode, adapter.execute(sql))
    assert override_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_subclass_resolve_last_inserted_id_controls_cached_insert(mode: Literal["sync", "async"]) -> None:
    """Overriding resolve_last_inserted_id declines the executor and applies custom IDs on cached INSERT."""
    base_cls: Any = {
        "sync": SQLiteSyncDriver,
        "async": SQLiteAsyncDriver,
    }[mode]
    expected_id = f"custom-{mode}-id"

    def _resolve_last_inserted_id(self: Any, cursor: Any) -> int | str | None:
        _ = (self, cursor)
        return expected_id

    custom_driver_cls = type(
        "_CustomLastIdDriver",
        (base_cls,),
        {"resolve_last_inserted_id": _resolve_last_inserted_id},
    )
    native = _SINGLE_CALL_NATIVE_BY_MODE[mode](rowcount=1, lastrowid=99, with_client=True)
    driver = custom_driver_cls(native)
    sql = "INSERT INTO items (name) VALUES (1)"
    await settle(mode, driver.execute(sql))
    cached_res = await settle(mode, driver.execute(sql))
    assert cached_res.rows_affected == 1
    assert cached_res.last_inserted_id == expected_id


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("raw_rowcount", "raw_lastrowid", "expected_rc", "expected_id"),
    [
        pytest.param(True, 7, 0, None, id="bool-rowcount"),
        pytest.param(False, 7, 0, None, id="false-rowcount"),
        pytest.param(-1, 7, 0, None, id="negative-rowcount"),
        pytest.param(0, 7, 0, None, id="zero-rowcount"),
        pytest.param(1, True, 1, None, id="bool-lastrowid"),
        pytest.param(1, object(), 1, None, id="object-lastrowid"),
        pytest.param(1, 42, 1, 42, id="int-lastrowid"),
        pytest.param(1, "rowid-1", 1, "rowid-1", id="str-lastrowid"),
    ],
)
async def test_cache_hit_normalizes_rowcount_and_lastrowid(
    mode: Literal["sync", "async"],
    raw_rowcount: Any,
    raw_lastrowid: Any,
    expected_rc: int,
    expected_id: int | str | None,
) -> None:
    """Reject bool and invalid sentinels across resolve_rowcount, executor, and method cache-hit paths."""
    sql = "INSERT INTO t (a) VALUES (1)"
    native_cls = _SINGLE_CALL_NATIVE_BY_MODE[mode]
    adapter_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": PostgresSyncDriver,
        "async": PostgresAsyncDriver,
    }
    exec_native = native_cls(rowcount=raw_rowcount, lastrowid=raw_lastrowid)
    method_native = native_cls(rowcount=raw_rowcount, lastrowid=raw_lastrowid)
    exec_adapter = adapter_cls[mode](exec_native)
    method_adapter = adapter_cls[mode](method_native)
    method_adapter.set_cached_statement_executor(None)

    await settle(mode, exec_adapter.execute(sql))
    await settle(mode, method_adapter.execute(sql))
    exec_res = await settle(mode, exec_adapter.execute(sql))
    method_res = await settle(mode, method_adapter.execute(sql))

    assert exec_res.rows_affected == expected_rc
    assert method_res.rows_affected == expected_rc
    assert exec_res.last_inserted_id == expected_id
    assert method_res.last_inserted_id == expected_id
