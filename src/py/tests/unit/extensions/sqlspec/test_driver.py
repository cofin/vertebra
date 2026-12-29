"""Unit tests for Vertebra SQLSpec base drivers, dispatch, projections, and Arrow helpers."""

import subprocess
import sys
import threading
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from copy import copy
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, TypedDict, cast

import msgspec
import pyarrow as pa
import pydantic
import pytest
from sqlspec import SQLResult
from sqlspec.core import (
    SQL,
    DriverParameterProfile,
    ParameterStyle,
    StatementStack,
)
from sqlspec.driver import (
    AsyncDriverAdapterBase,
    ExecutionResult,
    SyncDriverAdapterBase,
)
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    MultipleResultsFoundError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    UniqueViolationError,
)
from sqlspec.exceptions import ImproperConfigurationError as SQLSpecConfigurationError
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime, StatementEvent

from tests._support import enter_context, settle
from tests._support.sql import (
    EMBEDDED_NATIVE_DRIVERS,
    CountingDriver,
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    SampleAsyncAdapter,
    SampleSyncAdapter,
)
from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    NotSupportedError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    RawJsonResponse,
    RawMsgPackResponse,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
)
from vertebra._vertebra import DataError as NativeDataError
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import InterfaceError as NativeInterfaceError
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.db import dbapi
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.di import DIContext, DIRegistry
from vertebra.extensions.sqlspec import statement as statement_mod
from vertebra.extensions.sqlspec import storage
from vertebra.extensions.sqlspec.adapters.bigquery.driver import BigQueryAsyncDriver, BigQuerySyncDriver
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteSyncDriver
from vertebra.extensions.sqlspec.driver import (
    BaseAsyncDriver,
    BaseSyncDriver,
    LazyStoreAttr,
    _arrow_cursor_to_pyarrow,
    _DriverAsyncRowSource,
    _DriverSyncRowSource,
    native_statement_config,
)
from vertebra.extensions.sqlspec.driver._helpers import _fn_accepts_param_cached, callable_accepts_param
from vertebra.extensions.sqlspec.native import _ActiveSessionHandle, _resolve_binding
from vertebra.utils.module_loader import import_module


def test_base_drivers_inherit_template_dispatch_and_with_cursor_cache_contract() -> None:
    """BaseSyncDriver inherits upstream execute/select and yields a closed-on-exit native cursor in with_cursor."""
    sync_native = RecordingSyncNativeDriver(rows=[], columns=["id", "name"])
    sync_adapter = SampleSyncAdapter(sync_native)
    assert isinstance(sync_adapter, SyncDriverAdapterBase)
    with sync_adapter.with_cursor(sync_native) as cursor:
        assert isinstance(cursor, RecordingSyncCursor)
        closed_in_ctx = cursor.closed
        assert closed_in_ctx is False
    assert cursor.closed is True

    empty_res = sync_adapter.execute("SELECT id, name FROM users WHERE id = ?", 99)
    assert empty_res.all() == []
    assert empty_res.column_names == ["id", "name"]
    assert empty_res.num_rows == 0


async def test_base_async_driver_preserves_zero_row_columns_and_cursor_contract() -> None:
    """BaseAsyncDriver preserves zero-row ordered column names via native cursor description."""
    async_native = RecordingAsyncNativeDriver(rows=[], columns=["alpha", "beta"])
    async_adapter = SampleAsyncAdapter(async_native)
    assert isinstance(async_adapter, AsyncDriverAdapterBase)
    async with async_adapter.with_cursor(async_native) as cursor:
        assert isinstance(cursor, RecordingAsyncCursor)
        closed_in_ctx = cursor.closed
        assert closed_in_ctx is False
    assert cursor.closed is True

    empty_res = await async_adapter.execute("SELECT alpha, beta FROM items WHERE 1 = 0")
    assert empty_res.all() == []
    assert empty_res.column_names == ["alpha", "beta"]
    assert empty_res.num_rows == 0


@pytest.mark.parametrize(
    ("exc_factory", "expected_type"),
    [
        (lambda: NativeIntegrityError("UNIQUE constraint failed"), UniqueViolationError),
        (lambda: NativeIntegrityError("FOREIGN KEY constraint failed"), ForeignKeyViolationError),
        (lambda: NativeIntegrityError("CHECK constraint failed"), CheckViolationError),
        (lambda: NativeIntegrityError("NOT NULL constraint failed"), NotNullViolationError),
        (lambda: NativeDataError("invalid value"), DataError),
        (lambda: ConnectionFailure("connection refused"), DatabaseConnectionError),
        (lambda: PoolExhaustedError("acquire timed out"), ConnectionTimeoutError),
        (lambda: QueryCancelledError("query cancelled by caller"), OperationCancelledError),
        (lambda: SerializationFailure("deadlock detected"), DeadlockError),
        (lambda: SpannerAbortedError("Aborted: transaction aborted"), SerializationConflictError),
        (lambda: GoogleCloudAuthError("PermissionDenied"), PermissionDeniedError),
        (lambda: GoogleCloudError("InvalidArgument invalid parameter"), OperationalError),
        (lambda: BigQueryError("Permission denied on dataset"), PermissionDeniedError),
        (lambda: BigQueryRowError("invalid row payload"), DataError),
        (lambda: NativeNotFoundError("table not found"), DataError),
        (lambda: NotSupportedError("feature unsupported"), DialectNotSupportedError),
        (lambda: ProgrammingError("syntax error near FROM"), SQLParsingError),
        (lambda: SpannerError("Unavailable transient error"), OperationalError),
        (lambda: NativeOperationalError("statement timeout expired"), OperationalError),
    ],
)
async def test_deferred_exception_handlers_map_native_and_gcp_errors(
    exc_factory: Any,
    expected_type: type[Exception],
) -> None:
    """Driver handle_database_exceptions maps Vertebra native and GCP errors onto SQLSpec exceptions."""
    sync_adapter = SampleSyncAdapter(RecordingSyncNativeDriver())
    with sync_adapter.handle_database_exceptions() as sync_handler:
        raise exc_factory()
    assert isinstance(sync_handler.pending_exception, expected_type)

    async_adapter = SampleAsyncAdapter(RecordingAsyncNativeDriver())
    async with async_adapter.handle_database_exceptions() as async_handler:
        raise exc_factory()
    assert isinstance(async_handler.pending_exception, expected_type)


@pytest.mark.parametrize(
    ("adapter_name", "dialect", "parameter_style"),
    [
        ("postgres", "postgres", ParameterStyle.NUMERIC),
        ("oracle", "oracle", ParameterStyle.NAMED_COLON),
        ("sqlite", "sqlite", ParameterStyle.QMARK),
        ("spanner", "spanner", ParameterStyle.NAMED_AT),
    ],
)
def test_isolated_adapter_native_statement_config_returns_fresh_instances(
    adapter_name: str,
    dialect: str,
    parameter_style: ParameterStyle,
) -> None:
    """Each adapter uses the shared builder and owns its mutable configuration."""
    core = import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.core")
    assert core.native_statement_config is native_statement_config
    first = core.native_statement_config(dialect, parameter_style, enable_caching=False)
    second = core.native_statement_config(dialect, parameter_style, enable_caching=False)
    first.enable_caching = True
    assert first.parameter_config is not second.parameter_config
    assert first.dialect == dialect
    assert first.parameter_config.default_execution_parameter_style == parameter_style
    assert second.enable_caching is False


@pytest.mark.parametrize("adapter_name", ["postgres", "oracle", "spanner"])
@pytest.mark.parametrize(
    ("exc_factory", "expected_type"),
    [
        (lambda: NativeIntegrityError("UNIQUE constraint failed"), UniqueViolationError),
        (lambda: NativeIntegrityError("FOREIGN KEY constraint failed"), ForeignKeyViolationError),
        (lambda: NativeIntegrityError("CHECK constraint failed"), CheckViolationError),
        (lambda: NativeIntegrityError("NOT NULL constraint failed"), NotNullViolationError),
        (lambda: NativeIntegrityError("generic integrity error"), IntegrityError),
        (lambda: SerializationFailure("deadlock detected"), DeadlockError),
        (lambda: SerializationFailure("could not serialize access"), SerializationConflictError),
        (lambda: QueryCancelledError("query cancelled"), OperationCancelledError),
        (lambda: PoolExhaustedError("connection timed out"), ConnectionTimeoutError),
        (lambda: ConnectionFailure("connection refused"), DatabaseConnectionError),
        (lambda: NativeDataError("numeric overflow"), DataError),
        (lambda: NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (lambda: ProgrammingError("syntax error"), SQLParsingError),
        (lambda: NativeOperationalError("unexpected backend failure"), OperationalError),
        (lambda: DatabaseError("generic database error"), OperationalError),
    ],
)
def test_isolated_adapter_map_native_database_exception_specificity(
    adapter_name: str,
    exc_factory: Any,
    expected_type: type[Exception],
) -> None:
    """Isolated postgres, oracle, and spanner map_native_database_exception map native errors in specificity order."""
    core_mod = import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.core")
    mapped = core_mod.map_native_database_exception(exc_factory())
    assert isinstance(mapped, expected_type)
    assert core_mod.map_native_database_exception(ValueError("unrelated")) is None
    assert core_mod.map_native_database_exception(OperationalError("already mapped")) is None


def test_spanner_core_isolated_helpers_handle_spanner_errors_and_dialects() -> None:
    """Spanner core helpers build fresh dialect StatementConfigs and map Spanner/GoogleCloud exceptions."""
    spanner_core = import_module("vertebra.extensions.sqlspec.adapters.spanner.core")

    googlesql_cfg = spanner_core.default_statement_config("googlesql")
    spangres_cfg = spanner_core.default_statement_config("spangres")
    assert googlesql_cfg.dialect == "spanner"
    assert googlesql_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.NAMED_AT
    assert spangres_cfg.dialect == "spangres"
    assert spangres_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.NUMERIC

    assert isinstance(
        spanner_core.map_native_database_exception(SpannerAbortedError("tx aborted")), SerializationConflictError
    )
    assert isinstance(
        spanner_core.map_native_database_exception(SpannerError("Resource already exists")), UniqueViolationError
    )
    assert isinstance(
        spanner_core.map_native_database_exception(SpannerError("Unavailable transient error")), OperationalError
    )
    assert isinstance(spanner_core.map_native_database_exception(GoogleCloudAuthError("denied")), PermissionDeniedError)


def test_base_driver_lazy_store_attr_defers_import() -> None:
    """LazyStoreAttr defers Litestar store module import until first attribute access."""
    target_mod = "vertebra.extensions.sqlspec.adapters.mysql.litestar"
    previous_module = sys.modules.pop(target_mod, None)

    class _LazyConfigHolder:
        litestar_store_class = LazyStoreAttr(target_mod, "MySQLLitestarStore")

    try:
        assert target_mod not in sys.modules
        resolved = _LazyConfigHolder.litestar_store_class
        assert resolved.__name__ == "MySQLLitestarStore"
        assert target_mod in sys.modules
    finally:
        if previous_module is not None:
            sys.modules[target_mod] = previous_module
        else:
            sys.modules.pop(target_mod, None)


async def test_select_to_storage_streams_chunks_sync_and_async(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """BaseSyncDriver and BaseAsyncDriver stream query results to storage via _select_for_storage."""
    rows = [{"id": 1, "name": "alpha"}, {"id": 2, "name": "beta"}]
    cols = ["id", "name"]
    native: Any = (
        RecordingSyncNativeDriver(rows=rows, columns=cols)
        if mode == "sync"
        else RecordingAsyncNativeDriver(rows=rows, columns=cols)
    )
    adapter: Any = SampleSyncAdapter(native) if mode == "sync" else SampleAsyncAdapter(native)
    dest = tmp_path / f"{mode}_export.parquet"
    job = await settle(mode, adapter.select_to_storage("SELECT id, name FROM items", dest, format_hint="parquet"))
    assert dest.exists()
    assert job.telemetry.get("rows_processed") == 2


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (None, None),
        ("", None),
        (True, None),
        (False, None),
        (0, 0),
        (42, 42),
        ("AAARowId", "AAARowId"),
        (3.14, None),
    ],
)
def test_normalize_last_inserted_id_matches_sqlspec_contract(
    raw_value: object,
    expected: int | str | None,
) -> None:
    """Verify `_normalize_last_inserted_id` rejects `bool`, empty string, and non-scalar identifiers."""
    assert BaseSyncDriver._normalize_last_inserted_id(raw_value) == expected


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_native_with_cursor_yields_closed_on_exit_native_cursor(
    mode: Literal["sync", "async"],
    engine: str,
) -> None:
    """with_cursor yields a native cursor distinct from connection and closes it on block exit."""
    assert dbapi.InterfaceError is NativeInterfaceError
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, engine)]
    native = native_cls(cfg)
    adapter = adapter_cls(native)
    try:
        async with enter_context(mode, adapter.with_cursor(adapter.connection)) as cursor:
            assert cursor is not adapter.connection
        with pytest.raises(dbapi.InterfaceError):
            await settle(mode, cursor.fetchall())
    finally:
        await settle(mode, native.close())


async def test_native_dispatch_reads_description_rowcount_and_lastrowid(mode: Literal["sync", "async"]) -> None:
    """Native sync and async dispatch populate rows_affected, RETURNING data, and zero-row column_names."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, "sqlite")]
    native = native_cls(cfg)
    adapter = adapter_cls(native)
    try:
        await settle(
            mode, adapter.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL)")
        )
        ins = await settle(mode, adapter.execute("INSERT INTO items (name) VALUES (?)", "alpha"))
        assert ins.rows_affected == 1

        ret = await settle(mode, adapter.execute("INSERT INTO items (name) VALUES (?) RETURNING id", "beta"))
        assert ret.all() == [{"id": 2}]

        empty = await settle(mode, adapter.execute("SELECT id, name FROM items WHERE id = ?", 999))
        assert empty.all() == []
        assert empty.column_names == ["id", "name"]
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_native_execute_many_reports_engine_rowcount(
    mode: Literal["sync", "async"],
    engine: str,
) -> None:
    """Native sync and async execute_many report affected row counts and skip native calls on empty batches."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, engine)]
    native = native_cls(cfg)
    counting = CountingDriver(native, mode)
    adapter = adapter_cls(counting)
    try:
        await settle(mode, adapter.execute("CREATE TABLE batch_items (id INTEGER, name TEXT)"))
        res = await settle(
            mode,
            adapter.execute_many(
                "INSERT INTO batch_items (id, name) VALUES (?, ?)",
                [(1, "a"), (2, "b"), (3, "c")],
            ),
        )
        assert res.rows_affected == 3

        many_calls_before = counting.cursor_counts.get("executemany", 0)
        empty_res = await settle(mode, adapter.execute_many("INSERT INTO batch_items (id, name) VALUES (?, ?)", []))
        assert empty_res.rows_affected == 0
        assert counting.cursor_counts.get("executemany", 0) == many_calls_before
    finally:
        await settle(mode, native.close())


async def test_native_cursor_errors_map_to_sqlspec_exceptions(mode: Literal["sync", "async"]) -> None:
    """Native sync and async cursor errors map to sqlspec.exceptions preserving the native exception as __cause__."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, "sqlite")]
    native = native_cls(cfg)
    adapter = adapter_cls(native)
    try:
        await settle(mode, adapter.execute("CREATE TABLE uniq_items (id INTEGER PRIMARY KEY)"))
        await settle(mode, adapter.execute("INSERT INTO uniq_items (id) VALUES (?)", 1))

        with pytest.raises(UniqueViolationError) as dup_info:
            await settle(mode, adapter.execute("INSERT INTO uniq_items (id) VALUES (?)", 1))
        assert type(dup_info.value.__cause__) is NativeIntegrityError

        with pytest.raises(SQLParsingError):
            await settle(mode, adapter.execute("SELECT * FROM missing_table_xyz"))
    finally:
        await settle(mode, native.close())


async def test_native_driver_reuses_one_exception_handler(mode: Literal["sync", "async"]) -> None:
    """Every BaseSyncDriver and BaseAsyncDriver reuses one exception handler clearing pending errors across calls."""
    native_cls, cfg, adapter_cls = EMBEDDED_NATIVE_DRIVERS[(mode, "sqlite")]
    sample_adapter_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": SampleSyncAdapter,
        "async": SampleAsyncAdapter,
    }
    recording_native_cls: dict[Literal["sync", "async"], type[Any]] = {
        "sync": RecordingSyncNativeDriver,
        "async": RecordingAsyncNativeDriver,
    }
    native = native_cls(cfg)
    adapter = adapter_cls(native)
    try:
        assert adapter.handle_database_exceptions() is adapter.handle_database_exceptions()
        with pytest.raises(SQLParsingError):
            await settle(mode, adapter.execute("SELECT * FROM nonexistent_table_abc"))
        ok = await settle(mode, adapter.execute("SELECT 1 AS v"))
        assert ok.all() == [{"v": 1}]
    finally:
        await settle(mode, native.close())

    sample = sample_adapter_cls[mode](recording_native_cls[mode]())
    assert sample.handle_database_exceptions() is sample.handle_database_exceptions()


@pytest.mark.parametrize(
    ("exc_factory", "expected_type"),
    [
        (lambda dbapi: dbapi.IntegrityError("UNIQUE constraint failed"), UniqueViolationError),
        (lambda dbapi: dbapi.DataError("invalid value"), DataError),
        (lambda dbapi: dbapi.NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (lambda dbapi: dbapi.OperationalError("database is locked"), OperationalError),
        (lambda dbapi: dbapi.ProgrammingError("syntax error"), SQLParsingError),
        (lambda dbapi: dbapi.InterfaceError("closed"), OperationalError),
        (lambda _dbapi: QueryCancelledError("stopped"), OperationCancelledError),
    ],
)
def test_map_native_database_exception_matches_cursor_error_classes(
    exc_factory: Any,
    expected_type: type[Exception],
) -> None:
    """_map_native_database_exception maps DB-API native cursor errors and QueryCancelledError to SQLSpec types."""
    mapped = BaseSyncDriver._map_native_database_exception(exc_factory(dbapi))
    assert isinstance(mapped, expected_type)


def test_sqlite_select_stream_yields_expected_chunks() -> None:
    """select_stream on SQLite with chunk_size=2 over five rows yields chunks of two, two, and one."""
    native = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    adapter = SQLiteSyncDriver(native)
    try:
        adapter.execute("CREATE TABLE stream_items (id INTEGER PRIMARY KEY, name TEXT)")
        adapter.execute_many(
            "INSERT INTO stream_items (id, name) VALUES (?, ?)",
            [(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")],
        )
        batches = list(adapter.stream_arrow_batches("SELECT id, name FROM stream_items ORDER BY id", batch_size=2))
        assert [batch.num_rows for batch in batches] == [2, 2, 1]

        with adapter.select_stream("SELECT id, name FROM stream_items ORDER BY id", chunk_size=2) as stream:
            rows = list(stream)
        assert [row["id"] for row in rows] == [1, 2, 3, 4, 5]
    finally:
        native.close()


@pytest.mark.parametrize(
    "driver_classes",
    [
        pytest.param({"sync": PostgresSyncDriver, "async": PostgresAsyncDriver}, id="postgres"),
        pytest.param({"sync": MySQLSyncDriver, "async": MySQLAsyncDriver}, id="mysql"),
        pytest.param({"sync": MSSQLSyncDriver, "async": MSSQLAsyncDriver}, id="mssql"),
        pytest.param({"sync": OracleSyncDriver, "async": OracleAsyncDriver}, id="oracle"),
        pytest.param({"sync": BigQuerySyncDriver, "async": BigQueryAsyncDriver}, id="bigquery"),
        pytest.param({"sync": SpannerSyncDriver, "async": SpannerAsyncDriver}, id="spanner"),
    ],
)
@pytest.mark.parametrize(
    ("raw_rowcount", "expected_rowcount"),
    [
        (True, 0),
        (False, 0),
        (-1, 0),
        (None, 0),
        (3, 3),
    ],
)
async def test_dispatch_execute_many_normalizes_bool_and_negative_rowcount(
    mode: Literal["sync", "async"],
    driver_classes: dict[Literal["sync", "async"], type[Any]],
    raw_rowcount: Any,
    expected_rowcount: int,
) -> None:
    """Verify sync and async dispatch_execute_many normalize bool, None, and negative rowcounts to 0."""

    class _DummySyncCursor:
        def __init__(self, count: Any) -> None:
            self.rowcount = count
            self.description = None
            self.lastrowid = None

        def executemany(self, _sql: str, _params: Any) -> None:
            return None

    class _DummyAsyncCursor:
        def __init__(self, count: Any) -> None:
            self.rowcount = count
            self.description = None
            self.lastrowid = None

        async def executemany(self, _sql: str, _params: Any) -> None:
            return None

    class _DummyConn:
        in_transaction = False

        def dialect(self) -> str:
            return "sqlite"

    cursor_cls = _DummySyncCursor if mode == "sync" else _DummyAsyncCursor
    adapter = driver_classes[mode](_DummyConn())
    cursor = cursor_cls(raw_rowcount)
    stmt = SQL("INSERT INTO items (x) VALUES (?)", [[1], [2]], is_many=True)
    result = await settle(mode, adapter.dispatch_execute_many(cursor, stmt))
    assert result.rowcount_override == expected_rowcount


def test_sqlspec_core_and_events_do_not_require_litestar() -> None:
    """Verify non-Litestar SQLSpec modules, Oracle/Postgres configs, and event stores import without Litestar."""
    script = """
import importlib
import sys

sys.modules["litestar"] = None

modules = [
    "vertebra.extensions.sqlspec",
    "vertebra.extensions.sqlspec.plugin",
    "vertebra.extensions.sqlspec.provider",
    "vertebra.extensions.sqlspec.proxy",
    "vertebra.extensions.sqlspec.storage",
    "vertebra.extensions.sqlspec.driver",
    "vertebra.extensions.sqlspec.reconcile",
]
adapters = (
    "bigquery",
    "databricks",
    "datafusion",
    "db2",
    "duckdb",
    "mssql",
    "mysql",
    "oracle",
    "postgres",
    "spanner",
    "sqlite",
    "sybase",
)
merged_dd = {"db2", "duckdb", "mssql", "mysql", "postgres", "sqlite"}
for adapter in adapters:
    suffixes = ("", ".config", ".driver", ".core", ".events", ".reconcile")
    if adapter not in merged_dd:
        suffixes = (*suffixes, ".data_dictionary")
    for suffix in suffixes:
        modules.append(f"vertebra.extensions.sqlspec.adapters.{adapter}{suffix}")

for mod_name in modules:
    importlib.import_module(mod_name)

import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.extensions.sqlspec.plugin as plugin_mod
from vertebra.extensions.sqlspec.adapters.oracle.config import OracleSyncConfig
from vertebra.extensions.sqlspec.adapters.oracle.events import OracleEventQueueStore
from vertebra.extensions.sqlspec.adapters.postgres.config import PostgresSyncConfig
from vertebra.extensions.sqlspec.adapters.postgres.events import PostgresEventQueueStore
from vertebra.extensions.sqlspec.adapters.sqlite.config import SQLiteSyncConfig
from vertebra.typing import ImproperConfigurationError, MissingDependencyError

oracle_idx = OracleEventQueueStore(
    OracleSyncConfig(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
).get_companion_indexes()
assert len(oracle_idx) == 1 and oracle_idx[0].table and oracle_idx[0].ddl

pg_idx = PostgresEventQueueStore(
    PostgresSyncConfig(dsn="postgresql://localhost:5432/app", share_pool=False)
).get_companion_indexes()
assert len(pg_idx) == 1 and pg_idx[0].table and pg_idx[0].ddl

assert sqlspec_ext.SQLSpecPlugin is plugin_mod.SQLSpecPlugin
native_plugin = plugin_mod.create_sqlspec_plugin(
    SQLiteSyncConfig(path=":memory:", share_pool=False),
    framework="vertebra",
)
assert isinstance(native_plugin, sqlspec_ext.SQLSpecPlugin)

try:
    plugin_mod.create_sqlspec_plugin()
except ImproperConfigurationError:
    pass
else:
    raise AssertionError("Expected ImproperConfigurationError for an empty default-framework call")

try:
    plugin_mod.create_sqlspec_plugin(framework="flask")
except ValueError as exc:
    assert "Unsupported framework host" in str(exc), str(exc)
else:
    raise AssertionError("Expected ValueError for unsupported framework='flask'")

probes = (
    (lambda: SQLiteSyncConfig.litestar_store_class, "litestar", "litestar"),
    (lambda: OracleSyncConfig.litestar_store_class, "litestar", "litestar"),
    (lambda: PostgresSyncConfig.litestar_store_class, "litestar", "litestar"),
    (lambda: plugin_mod.create_sqlspec_plugin(framework="litestar"), "litestar", "litestar"),
)
for probe, expected_install, expected_pkg in probes:
    try:
        probe()
    except MissingDependencyError as exc:
        assert exc.install_package == expected_install, (exc.install_package, expected_install)
        assert expected_pkg in str(exc), str(exc)
    else:
        raise AssertionError(f"Expected MissingDependencyError for {expected_install}")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr or proc.stdout


async def test_sqlspec_bases_reuse_one_exception_handler(mode: Literal["sync", "async"]) -> None:
    """Verify BaseSyncDriver and BaseAsyncDriver reuse a single exception handler instance across calls."""
    pytest.importorskip("sqlspec")
    native: SyncSQLiteDriver | AsyncSQLiteDriver
    driver: BaseSyncDriver | BaseAsyncDriver
    if mode == "sync":
        native = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
        driver = BaseSyncDriver(native)
    else:
        native = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
        driver = BaseAsyncDriver(native)
    try:
        assert driver.handle_database_exceptions() is driver.handle_database_exceptions()
    finally:
        await settle(mode, native.close())


@pytest.mark.parametrize("override_style", [None, ParameterStyle.NUMERIC])
async def test_base_drivers_resolve_direct_statement_config_and_folded_helpers(
    mode: Literal["sync", "async"],
    override_style: ParameterStyle | None,
) -> None:
    """Sync and async base drivers resolve direct statement_config for default and explicit overrides."""
    default_cfg = BaseSyncDriver._build_statement_config("sqlite", ParameterStyle.QMARK)
    explicit_cfg = (
        BaseSyncDriver._build_statement_config("postgres", override_style) if override_style is not None else None
    )
    expected_sql = "SELECT $1" if override_style is ParameterStyle.NUMERIC else "SELECT ?"
    expected_cfg = explicit_cfg if explicit_cfg is not None else default_cfg

    native: Any = (
        RecordingSyncNativeDriver(rows=[{"v": 7}], columns=["v"])
        if mode == "sync"
        else RecordingAsyncNativeDriver(rows=[{"v": 7}], columns=["v"])
    )
    driver: Any = (
        BaseSyncDriver(native, statement_config=default_cfg)
        if mode == "sync"
        else BaseAsyncDriver(native, statement_config=default_cfg)
    )
    prepared = driver.prepare_statement(
        "SELECT :val",
        ({"val": 7},),
        statement_config=explicit_cfg or driver.statement_config,
    )
    assert prepared.statement_config == expected_cfg
    await settle(mode, driver.execute("SELECT :val", {"val": 7}, statement_config=explicit_cfg))
    assert native.calls[-1][1:] == (expected_sql, (7,))

    def _with_batch(sql: str, params: Any = None, *, batch_size: int = 10) -> Any:
        return (sql, params, batch_size)

    def _without_batch(sql: str, params: Any = None) -> Any:
        return (sql, params)

    assert BaseSyncDriver._arrow_call_options(_with_batch, 64) == {"batch_size": 64}
    assert BaseSyncDriver._arrow_call_options(_without_batch, 64) == {}
    assert BaseSyncDriver._arrow_call_options(_with_batch, None) == {}


class _HydratedStruct(msgspec.Struct, frozen=True, gc=False):
    """Frozen msgspec Struct with optional default field for driver hydration tests."""

    id: int
    name: str
    tag: str = "default"


class _HydratedPydanticModel(pydantic.BaseModel):
    """Pydantic model for driver hydration tests."""

    id: int
    name: str
    tag: str = "default"


@dataclass(frozen=True)
class _HydratedDataclass:
    """Dataclass for driver hydration tests."""

    id: int
    name: str
    tag: str = "default"


class _HydratedTypedDict(TypedDict, total=False):
    """TypedDict for driver hydration tests."""

    id: int
    name: str
    tag: str


@pytest.mark.parametrize(
    ("schema_type", "rows", "expected"),
    [
        (
            _HydratedStruct,
            [{"name": "alpha", "id": 1, "tag": "t1"}, {"id": 2, "name": "beta"}],
            [
                _HydratedStruct(id=1, name="alpha", tag="t1"),
                _HydratedStruct(id=2, name="beta", tag="default"),
            ],
        ),
        (
            _HydratedStruct,
            [{"id": 1, "name": "alpha"}, {"tag": "t2", "name": "beta", "id": 2}],
            [
                _HydratedStruct(id=1, name="alpha", tag="default"),
                _HydratedStruct(id=2, name="beta", tag="t2"),
            ],
        ),
        (
            _HydratedPydanticModel,
            [{"name": "alpha", "id": 1, "tag": "t1"}, {"id": 2, "name": "beta"}],
            [
                _HydratedPydanticModel(id=1, name="alpha", tag="t1"),
                _HydratedPydanticModel(id=2, name="beta", tag="default"),
            ],
        ),
        (
            _HydratedDataclass,
            [{"name": "alpha", "id": 1, "tag": "t1"}, {"id": 2, "name": "beta"}],
            [
                _HydratedDataclass(id=1, name="alpha", tag="t1"),
                _HydratedDataclass(id=2, name="beta", tag="default"),
            ],
        ),
        (
            _HydratedTypedDict,
            [{"id": 1, "name": "alpha", "tag": "t1"}, {"id": 2, "name": "beta"}],
            [
                {"id": 1, "name": "alpha", "tag": "t1"},
                {"id": 2, "name": "beta"},
            ],
        ),
        (
            _HydratedStruct,
            [
                MappingProxyType({"id": 1, "name": "alpha", "tag": "t1"}),
                MappingProxyType({"id": 2, "name": "beta", "tag": "t2"}),
            ],
            [
                _HydratedStruct(id=1, name="alpha", tag="t1"),
                _HydratedStruct(id=2, name="beta", tag="t2"),
            ],
        ),
    ],
    ids=[
        "struct-permuted-and-default",
        "struct-heterogeneous-omitted-first",
        "pydantic-model-with-default",
        "dataclass-with-default",
        "typed-dict-msgspec-convert",
        "non-dict-mapping-proxy",
    ],
)
def test_hydrate_rows_schema_direct_vectorcall_and_typed_dict(
    schema_type: type[Any],
    rows: list[Any],
    expected: list[Any],
) -> None:
    """BaseSyncDriver._hydrate_rows_schema hydrates dicts, mappings, and TypedDict without tuple rebuilds."""
    result = BaseSyncDriver._hydrate_rows_schema(rows, schema_type)
    assert result == expected
    if schema_type is not _HydratedTypedDict:
        assert all(isinstance(item, schema_type) for item in result)


def test_hydrate_rows_schema_passthrough_and_already_hydrated() -> None:
    """BaseSyncDriver._hydrate_rows_schema short-circuits empty, dict, None, and pre-hydrated rows."""
    assert BaseSyncDriver._hydrate_rows_schema([], _HydratedStruct) == []
    raw = [{"id": 1, "name": "alpha"}]
    assert BaseSyncDriver._hydrate_rows_schema(raw, None) is raw
    assert BaseSyncDriver._hydrate_rows_schema(raw, dict) is raw
    hydrated = [_HydratedStruct(id=1, name="alpha")]
    assert BaseSyncDriver._hydrate_rows_schema(hydrated, _HydratedStruct) is hydrated


class _Projection(msgspec.Struct, kw_only=True):
    id: int
    count: int = 1
    label: str


@pytest.mark.parametrize(("mode", "engine"), EMBEDDED_NATIVE_DRIVERS)
async def test_native_projections(mode: Literal["sync", "async"], engine: str) -> None:
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, engine]
    driver = adapter(native(config))
    try:
        sql = "SELECT 'first' AS label, 7 AS id"
        json = await settle(mode, driver.execute(sql, return_format="json_bytes", response_status=201))
        assert isinstance(json, RawJsonResponse)
        assert json.status == 201
        rows = [{"label": "first", "id": 7}]
        assert msgspec.json.decode(json.buffer_view()) == rows
        packed = await settle(mode, driver.execute(sql, return_format="msgpack_bytes"))
        assert isinstance(packed, RawMsgPackResponse)
        assert msgspec.msgpack.decode(packed.buffer_view()) == rows
        first = _Projection(label="first", id=7)
        assert await settle(mode, driver.select(sql, schema_type=_Projection)) == [first]
        assert await settle(mode, driver.select_one(sql, schema_type=_Projection)) == first
        empty = f"{sql} WHERE 1=0"
        assert await settle(mode, driver.select_one_or_none(empty, schema_type=_Projection)) is None
        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_one(empty, schema_type=_Projection))
        for select in (driver.select_one, driver.select_one_or_none):
            with pytest.raises(MultipleResultsFoundError):
                await settle(mode, select(f"{sql} UNION ALL {sql}", schema_type=_Projection))
        await settle(mode, driver.execute("CREATE TABLE docs(data JSON)"))
        await settle(mode, driver.execute("""INSERT INTO docs VALUES ('{"ok":true}')"""))
        query = "SELECT data FROM docs"
        raw = await settle(mode, driver.execute(query, json_decode_mode="raw"))
        assert isinstance(raw.one()["data"], msgspec.Raw)
        assert bytes(raw.one()["data"]) == b'{"ok":true}'
        scalar = await settle(mode, driver.select_raw_json_value(query, response_status=202))
        assert scalar.status == 202
        assert bytes(scalar.buffer_view()) == b'{"ok":true}'
        null = await settle(mode, driver.select_raw_json_value("SELECT NULL"))
        assert bytes(null.buffer_view()) == b"null"
        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_raw_json_value(f"{query} WHERE 1=0"))
        for invalid in ({"return_format": "str"}, {"json_decode_mode": "bytes"}):
            with pytest.raises(ValueError):
                await settle(mode, driver.execute("DELETE FROM docs", **invalid))
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM docs")) == 1
    finally:
        await settle(mode, driver.close())


async def test_projection_status_binds(mode: Literal["sync", "async"]) -> None:
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    driver = adapter(native(config))
    try:
        for value in ("pending", None):
            result = await settle(mode, driver.execute("SELECT :response_status AS v", response_status=value))
            assert result.one() == {"v": value}
        response = await settle(mode, driver.execute("SELECT :status AS v", status="ok", return_format="json_bytes"))
        assert msgspec.json.decode(response.buffer_view()) == [{"v": "ok"}]
        assert await settle(mode, driver.select("SELECT :status AS v", status="ok")) == [{"v": "ok"}]
        created = await settle(mode, driver.execute("CREATE TABLE sample(id INTEGER)", return_format="json_bytes"))
        assert bytes(created.buffer_view()) == b"[]"
    finally:
        await settle(mode, driver.close())


async def test_projection_fallback(mode: Literal["sync", "async"]) -> None:
    native, adapter = (
        (RecordingSyncNativeDriver, SampleSyncAdapter)
        if mode == "sync"
        else (RecordingAsyncNativeDriver, SampleAsyncAdapter)
    )
    rows = [{"label": "first", "id": 7}]
    driver: Any = adapter(native(rows, ["label", "id"]))
    sql = "SELECT label, id FROM things"
    with pytest.raises(ValueError, match="status"):
        await settle(mode, driver.select_raw_json_value(sql, response_status=600))
    assert not driver.connection.calls
    with pytest.raises(ValueError, match="one column"):
        await settle(mode, driver.select_raw_json_value(sql))
    many: Any = adapter(native([{"data": "[1]"}, {"data": "[2]"}], ["data"]))
    with pytest.raises(MultipleResultsFoundError):
        await settle(mode, many.select_raw_json_value("SELECT data FROM things"))
    json = await settle(mode, driver.execute(sql, return_format="json_bytes", response_status=201))
    assert json.status == 201
    assert msgspec.json.decode(json.buffer_view()) == rows
    packed = await settle(mode, driver.execute(sql, return_format="msgpack_bytes"))
    assert msgspec.msgpack.decode(packed.buffer_view()) == rows
    assert await settle(mode, driver.select(sql, schema_type=_Projection)) == [_Projection(label="first", id=7)]
    assert await settle(mode, driver.select_one(sql, schema_type=_Projection)) == _Projection(label="first", id=7)
    driver = adapter(native([{"data": "[1]"}], ["data"]))
    raw = await settle(mode, driver.select_one("SELECT data FROM things", json_decode_mode="raw"))
    assert isinstance(raw["data"], msgspec.Raw)
    response = await settle(mode, driver.select_raw_json_value("SELECT data FROM things"))
    assert bytes(response.buffer_view()) == b"[1]"


@pytest.mark.parametrize("driver_cls", [SampleSyncAdapter, SampleAsyncAdapter])
def test_storage_pipeline_lifetime(driver_cls: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    driver = driver_cls(None)
    monkeypatch.setattr(storage, "_OBJECT_STORE_REGISTRY", None)
    with ThreadPoolExecutor(max_workers=8) as pool:
        pipelines = list(pool.map(lambda _: driver._storage_pipeline(), range(32)))
    first = pipelines[0]
    assert all(p is first for p in pipelines)
    registry = storage.get_object_store_registry()
    registry.register_alias("bucket", "memory://one")
    before = first._backend("alias://bucket/test", None)[0]
    registry.unregister_alias("bucket")
    registry.register_alias("bucket", "memory://two")
    assert first._backend("alias://bucket/test", None)[0] is not before
    monkeypatch.setattr(storage, "_OBJECT_STORE_REGISTRY", None)
    assert driver._storage_pipeline() is not first


async def test_released_session_cannot_project(mode: Literal["sync", "async"]) -> None:
    factory = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    config = factory(path=":memory:", share_pool=False)
    try:
        async with enter_context(mode, cast("Any", config.provide_session())) as session:
            await settle(mode, session.execute("CREATE TABLE docs(id INTEGER)"))
        async with enter_context(mode, cast("Any", config.provide_session())) as current:
            for options in (
                {"return_format": "json_bytes"},
                {"return_format": "msgpack_bytes"},
                {"json_decode_mode": "raw"},
            ):
                with pytest.raises(SQLSpecConfigurationError, match="closed"):
                    await settle(mode, session.execute("INSERT INTO docs VALUES (1) RETURNING id", **options))
            with pytest.raises(SQLSpecConfigurationError, match="closed"):
                await settle(mode, session.select_raw_json_value("SELECT 'null'"))
            with pytest.raises(SQLSpecConfigurationError, match="closed"):
                await settle(mode, session.select("SELECT 1 AS id, 'test' AS label", schema_type=_Projection))
            assert await settle(mode, current.select_value("SELECT COUNT(*) FROM docs")) == 0
    finally:
        await settle(mode, config.close())


async def test_observed_projection_keeps_json_and_text_distinct(mode: Literal["sync", "async"]) -> None:
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime)
    try:
        await settle(mode, driver.execute("CREATE TABLE docs(payload JSON, label TEXT)"))
        await settle(mode, driver.execute("INSERT INTO docs VALUES ('[1]', '[2]')"))
        events.clear()
        sql = "SELECT payload, label FROM docs"
        for fmt, decoder in (("json_bytes", msgspec.json.decode), ("msgpack_bytes", msgspec.msgpack.decode)):
            wire = await settle(mode, driver.execute(sql, return_format=fmt))
            assert decoder(wire.buffer_view()) == [{"payload": [1], "label": "[2]"}]
        raw = await settle(mode, driver.select_one(sql, json_decode_mode="raw"))
        assert bytes(raw["payload"]) == b"[1]"
        assert raw["label"] == "[2]"
        assert len(events) == 3
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("observed", [False, True])
async def test_sqlite_json_numeric_affinity(mode: Literal["sync", "async"], observed: bool) -> None:
    """SQLite may store valid JSON numbers as native integers or reals."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime) if observed else adapter(native(config))
    try:
        await settle(mode, driver.execute("CREATE TABLE docs(payload JSON, counter INTEGER)"))
        await settle(mode, driver.execute("INSERT INTO docs VALUES ('123', 1), ('2.5', 2)"))
        for key, expected in ((1, b"123"), (2, b"2.5")):
            response = await settle(
                mode, driver.select_raw_json_value("SELECT payload FROM docs WHERE counter = ?", key)
            )
            assert bytes(response.buffer_view()) == expected
            row = await settle(
                mode, driver.select_one("SELECT * FROM docs WHERE counter = ?", key, json_decode_mode="raw")
            )
            assert isinstance(row["payload"], msgspec.Raw)
            assert bytes(row["payload"]) == expected
            assert row["counter"] == key
    finally:
        await settle(mode, driver.close())


async def test_observed_duckdb_wire_matches_native_encoding(mode: Literal["sync", "async"]) -> None:
    """Statement observers see row counts without changing any DuckDB cell representation."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "duckdb"]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    connection = native(config)
    driver = adapter(connection, observability=runtime)
    try:
        sql = (
            "SELECT INTERVAL '1 year' AS period, 18446744073709551616::HUGEINT AS n, "
            "TIMESTAMP '2024-03-01 10:11:12' AS stamp FROM range(2)"
        )
        prepared = SQL(sql, statement_config=driver.statement_config)
        for fmt, fetch in (
            ("json_bytes", connection.fetch_json_bytes),
            ("msgpack_bytes", connection.fetch_msgpack_bytes),
        ):
            expected = await settle(mode, fetch(sql))
            for query in (sql, prepared):
                response = await settle(mode, driver.execute(query, return_format=fmt, response_status=202))
                assert response.status == 202
                assert bytes(response.buffer_view()) == bytes(expected.buffer_view())
        scalar = await settle(mode, driver.select_raw_json_value("SELECT INTERVAL '1 year'", response_status=201))
        assert scalar.status == 201
        assert msgspec.json.decode(scalar.buffer_view()) == {"months": 12, "days": 0, "nanos": 0}
        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_raw_json_value("SELECT 1 WHERE false"))
        assert [event.rows_affected for event in events] == [2, 2, 2, 2, 1, 0]
        assert prepared.statement_config is driver.statement_config
        for count in (16, 65536):
            await settle(mode, driver.execute(f"SELECT 1 AS n FROM range({count})", return_format="msgpack_bytes"))
            assert events[-1].rows_affected == count
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(("mode", "engine"), EMBEDDED_NATIVE_DRIVERS)
@pytest.mark.parametrize("parse", [True, False])
async def test_observed_json_rejects_nonfinite_numbers(
    mode: Literal["sync", "async"], engine: str, parse: bool
) -> None:
    """Encoding failures reach the statement observer and the caller."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, engine]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime)
    try:
        statement_config = driver.statement_config.replace(enable_parsing=parse)
        with pytest.raises(ValueError, match="Non-finite"):
            await settle(
                mode, driver.execute("SELECT 1e999", statement_config=statement_config, return_format="json_bytes")
            )
        with pytest.raises(ValueError, match="Non-finite"):
            await settle(mode, driver.select_raw_json_value("SELECT 1e999", statement_config=statement_config))
        assert [event.rows_affected for event in events] == [None, None]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(("mode", "engine"), EMBEDDED_NATIVE_DRIVERS)
async def test_observed_projection_keeps_statement_coercions(mode: Literal["sync", "async"], engine: str) -> None:
    class Wrapped:
        pass

    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, engine]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime)
    try:
        parameters = copy(driver.statement_config.parameter_config)
        parameters.type_coercion_map[Wrapped] = lambda _: 53
        custom = driver.statement_config.replace(parameter_config=parameters)
        query = SQL("SELECT ? AS val", Wrapped(), statement_config=custom)
        response = await settle(mode, driver.execute(query, return_format="json_bytes"))
        assert msgspec.json.decode(response.buffer_view()) == [{"val": 53}]
        assert query.statement_config is custom
        assert [event.rows_affected for event in events] == [1]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(("mode", "engine"), EMBEDDED_NATIVE_DRIVERS)
@pytest.mark.parametrize("parse", [True, False])
async def test_observed_wire_reports_write_count(mode: Literal["sync", "async"], engine: str, parse: bool) -> None:
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, engine]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER)"))
        events.clear()
        statement_config = driver.statement_config.replace(enable_parsing=parse)
        for fmt, decode in (("json_bytes", msgspec.json.decode), ("msgpack_bytes", msgspec.msgpack.decode)):
            response = await settle(
                mode,
                driver.execute(
                    "INSERT INTO items VALUES (1), (2)", statement_config=statement_config, return_format=fmt
                ),
            )
            assert decode(response.buffer_view()) == []
        assert [event.rows_affected for event in events] == [2, 2]
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 4
    finally:
        await settle(mode, driver.close())


async def test_observed_wire_respects_lazy_transactions(mode: Literal["sync", "async"]) -> None:
    """A projected write runs inside SQLSpec’s transaction and can be rolled back."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))
    driver = adapter(native(config), observability=runtime)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER)"))
        driver._auto_begin_on_write = True
        response = await settle(
            mode, driver.execute("INSERT INTO items VALUES (?) RETURNING id", 7, return_format="json_bytes")
        )
        assert msgspec.json.decode(response.buffer_view()) == [{"id": 7}]
        await settle(mode, driver.rollback())
        assert await settle(mode, driver.select_value("SELECT COUNT(*) FROM items")) == 0
    finally:
        await settle(mode, driver.close())

    assert [event.operation for event in events] == ["DDL", "INSERT", "SELECT"]


async def test_observed_wire_respects_custom_results(mode: Literal["sync", "async"]) -> None:
    """A subclass can replace the selected data on every call."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, "sqlite"]
    events: list[StatementEvent] = []
    runtime = ObservabilityRuntime(ObservabilityConfig(statement_observers=(events.append,)))

    def build_result(self: BaseSyncDriver | BaseAsyncDriver, statement: SQL, execution: ExecutionResult) -> SQLResult:
        result: SQLResult = adapter.build_statement_result(self, statement, execution._replace(selected_data=[(42,)]))
        return result

    custom = type("Custom", (adapter,), {"build_statement_result": build_result})(native(config), observability=runtime)
    try:
        for _ in range(2):
            response = await settle(mode, custom.execute("SELECT 1 AS n", return_format="msgpack_bytes"))
            assert msgspec.msgpack.decode(response.buffer_view()) == [{"n": 42}]
        assert [event.rows_affected for event in events] == [1, 1]
    finally:
        await settle(mode, custom.close())


@pytest.mark.parametrize(("mode", "engine"), EMBEDDED_NATIVE_DRIVERS)
async def test_nested_integer_limits_in_msgpack_projection(mode: Literal["sync", "async"], engine: str) -> None:
    """Nested JSON integers must fit MessagePack without floating-point rounding."""
    native, config, adapter = EMBEDDED_NATIVE_DRIVERS[mode, engine]
    driver = adapter(native(config))
    low, high = -(1 << 63), (1 << 64) - 1
    try:
        await settle(mode, driver.execute("CREATE TABLE docs(id INTEGER, payload JSON)"))
        for key, value in enumerate((low, high, low - 1, high + 1)):
            payload = f'{{"nested":[{value}]}}'
            await settle(mode, driver.execute("INSERT INTO docs VALUES (?, ?)", key, payload))
        sql = "SELECT payload FROM docs WHERE id = ?"
        for key, value in enumerate((low, high)):
            response = await settle(mode, driver.execute(sql, key, return_format="msgpack_bytes"))
            rows = msgspec.msgpack.decode(response.buffer_view())
            assert rows == [{"payload": {"nested": [value]}}]
            assert isinstance(rows[0]["payload"]["nested"][0], int)
        for key in (2, 3):
            with pytest.raises(ValueError, match="JSON integer is out of range for MessagePack"):
                await settle(mode, driver.execute(sql, key, return_format="msgpack_bytes"))
    finally:
        await settle(mode, driver.close())


async def test_driver_savepoints_close_idempotent_collect_rows_and_execute_stack_validation(
    mode: Literal["sync", "async"],
) -> None:
    """Drivers delegate native savepoints, guard double close, handle None cursor descriptions, and validate stacks."""
    calls: list[tuple[str, str]] = []

    class _SavepointNative:
        def __init__(self) -> None:
            self.close_count = 0

        def create_savepoint(self, name: str) -> Any:
            calls.append(("create", name))
            if mode == "async":

                async def _fn() -> None:
                    return None

                return _fn()
            return None

        def release_savepoint(self, name: str) -> Any:
            calls.append(("release", name))
            if mode == "async":

                async def _fn() -> None:
                    return None

                return _fn()
            return None

        def rollback_to_savepoint(self, name: str) -> Any:
            calls.append(("rollback", name))
            if mode == "async":

                async def _fn() -> None:
                    return None

                return _fn()
            return None

        def close(self) -> Any:
            self.close_count += 1
            if mode == "async":

                async def _fn() -> None:
                    return None

                return _fn()
            return None

    class _NullDescCursor:
        description = None

    native = _SavepointNative()
    driver: Any = SampleSyncAdapter(native) if mode == "sync" else SampleAsyncAdapter(native)

    await settle(mode, driver.create_savepoint("sp_one"))
    await settle(mode, driver.rollback_to_savepoint("sp_one"))
    await settle(mode, driver.release_savepoint("sp_one"))
    assert calls == [("create", "sp_one"), ("rollback", "sp_one"), ("release", "sp_one")]

    assert driver.collect_rows(_NullDescCursor(), []) == ([], [], 0)

    with pytest.raises(TypeError, match="StatementStack"):
        await settle(mode, driver.execute_stack(cast("Any", "not-a-stack")))
    with pytest.raises(ValueError, match="empty StatementStack"):
        await settle(mode, driver.execute_stack(StatementStack()))

    await settle(mode, driver.close())
    await settle(mode, driver.close())
    assert native.close_count == 1


async def test_driver_stream_arrow_batches_and_row_sources(mode: Literal["sync", "async"]) -> None:
    """stream_arrow_batches falls back to select_to_arrow and row sources handle unstarted, list, and iterable batches."""
    sample_table = pa.table({"x": [1, 2]})

    class _ArrowRes:
        def __init__(self, data: Any) -> None:
            self.data = data

    class _SyncFallbackDriver(SampleSyncAdapter):
        def __init__(self, payload: Any) -> None:
            super().__init__(object())
            self._payload = payload

        def select_to_arrow(self, *args: Any, **kwargs: Any) -> Any:
            return _ArrowRes(self._payload)

    class _AsyncFallbackDriver(SampleAsyncAdapter):
        def __init__(self, payload: Any) -> None:
            super().__init__(object())
            self._payload = payload

        async def select_to_arrow(self, *args: Any, **kwargs: Any) -> Any:
            return _ArrowRes(self._payload)

    if mode == "sync":
        table_batches = list(_SyncFallbackDriver(sample_table).stream_arrow_batches("SELECT 1", batch_size=1))
        assert len(table_batches) == 2
        assert all(isinstance(batch, pa.RecordBatch) for batch in table_batches)
        raw_batches = list(_SyncFallbackDriver([{"x": 1}]).stream_arrow_batches("SELECT 1", batch_size=1))
        assert raw_batches == [[{"x": 1}]]
    else:
        table_batches = [
            batch async for batch in _AsyncFallbackDriver(sample_table).stream_arrow_batches("SELECT 1", batch_size=1)
        ]
        assert len(table_batches) == 2
        assert all(isinstance(batch, pa.RecordBatch) for batch in table_batches)
        raw_batches = [
            batch async for batch in _AsyncFallbackDriver([{"x": 1}]).stream_arrow_batches("SELECT 1", batch_size=1)
        ]
        assert raw_batches == [[{"x": 1}]]

    class _ListAndTupleDriver:
        def stream_arrow_batches(self, sql: str, params: Any, *, batch_size: int) -> Any:
            if mode == "sync":

                def _gen() -> Iterator[Any]:
                    yield [{"id": 1}]
                    yield ({"id": 2},)

                return _gen()

            async def _agen() -> AsyncIterator[Any]:
                yield [{"id": 1}]
                yield ({"id": 2},)

            return _agen()

    if mode == "sync":
        sync_src = _DriverSyncRowSource(_ListAndTupleDriver(), "SELECT 1", None, 2)
        assert sync_src.fetch_chunk() == []
        sync_src.start()
        assert sync_src.fetch_chunk() == [{"id": 1}]
        assert sync_src.fetch_chunk() == [{"id": 2}]
        assert sync_src.fetch_chunk() == []
        sync_src.close()
    else:
        async_src = _DriverAsyncRowSource(_ListAndTupleDriver(), "SELECT 1", None, 2)
        assert await async_src.fetch_chunk() == []
        await async_src.start()
        assert await async_src.fetch_chunk() == [{"id": 1}]
        assert await async_src.fetch_chunk() == [{"id": 2}]
        assert await async_src.fetch_chunk() == []
        await async_src.close()


def test_driver_exception_mapping_and_arrow_helpers() -> None:
    """Native exception mapping and Arrow coercion helpers cover all fallback branches."""

    class _CodedGcpError(GoogleCloudError):
        code: Any

        def __init__(self, message: str, code: str) -> None:
            super().__init__(message)
            self.code = code

    assert BaseSyncDriver._map_native_database_exception(OperationalError("already mapped")) is None
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(NativeIntegrityError("generic integrity error")),
        IntegrityError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(NativeOperationalError("connection refused")),
        DatabaseConnectionError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(_CodedGcpError("row conflict", "ALREADY_EXISTS")),
        UniqueViolationError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(_CodedGcpError("rpc slow", "DEADLINE_EXCEEDED")),
        QueryTimeoutError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(_CodedGcpError("iam reject", "PERMISSION_DENIED")),
        PermissionDeniedError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(_CodedGcpError("tx retry", "ABORTED")),
        SerializationConflictError,
    )
    assert isinstance(
        BaseSyncDriver._map_native_database_exception(_CodedGcpError("rpc stopped", "CANCELLED")),
        OperationCancelledError,
    )
    assert BaseSyncDriver._map_native_database_exception(RuntimeError("unexpected")) is None

    table = pa.table({"id": [1, 2, 3]})
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    coerced, count = BaseSyncDriver._coerce_arrow_payload(
        reader, return_format="unknown_format", batch_size=None, arrow_schema=None
    )
    assert isinstance(coerced, pa.Table)
    assert count == 3
    assert BaseSyncDriver._table_row_count([1, 2]) == 2
    assert BaseSyncDriver._table_row_count(object()) == 0

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    ipc_bytes: bytes = bytes(sink.getvalue().to_pybytes())

    class _IpcCursor:
        def to_arrow_ipc(self) -> bytes:
            return ipc_bytes

    ipc_table, ipc_rows = _arrow_cursor_to_pyarrow(_IpcCursor(), "table")
    assert isinstance(ipc_table, pa.Table)
    assert ipc_rows == 3

    pylist_reader, pylist_rows = _arrow_cursor_to_pyarrow([{"id": 1}, {"id": 2}], "reader")
    assert isinstance(pylist_reader, pa.RecordBatchReader)
    assert pylist_rows == 2

    batches_out, batches_rows = _arrow_cursor_to_pyarrow(table, "batches")
    assert len(batches_out) == 1
    assert batches_rows == 3

    batch_out, batch_rows = _arrow_cursor_to_pyarrow(table, "batch")
    assert isinstance(batch_out, pa.RecordBatch)
    assert batch_rows == 3

    empty_table = pa.table({"id": pa.array([], type=pa.int64())})
    empty_batch, empty_rows = _arrow_cursor_to_pyarrow(empty_table, "batch")
    assert isinstance(empty_batch, pa.Table)
    assert empty_batch.num_rows == 0
    assert empty_rows == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_commit_forwards_regardless_of_in_transaction_and_active_session_handle(
    mode: Literal["sync", "async"],
) -> None:
    """commit() forwards to the connection when in_transaction is False, True, or absent."""
    commit_calls: list[str] = []

    class _ConnFlag:
        def __init__(self, label: str, in_tx: Any) -> None:
            self._label = label
            if in_tx is not None:
                self.in_transaction = in_tx

        def commit(self) -> Any:
            commit_calls.append(self._label)
            if mode == "async":

                async def _done() -> None:
                    return None

                return _done()
            return None

    driver_cls = BaseSyncDriver if mode == "sync" else BaseAsyncDriver
    await settle(mode, driver_cls(_ConnFlag("false", False)).commit())
    await settle(mode, driver_cls(_ConnFlag("true", True)).commit())
    await settle(mode, driver_cls(_ConnFlag("absent", None)).commit())
    assert commit_calls == ["false", "true", "absent"]

    handle_commits: list[bool] = []

    class _StubSession:
        def commit(self) -> Any:
            handle_commits.append(True)
            if mode == "async":

                async def _done() -> None:
                    return None

                return _done()
            return None

        def rollback(self) -> Any:
            return None

    cfg: Any = (
        SQLiteSyncConfig(path=":memory:", share_pool=False)
        if mode == "sync"
        else SQLiteAsyncConfig(path=":memory:", share_pool=False)
    )
    binding = _resolve_binding(cfg)

    def _sync_exit(*_args: Any) -> None:
        return None

    async def _async_exit(*_args: Any) -> None:
        return None

    handle = _ActiveSessionHandle(
        binding,
        _StubSession(),
        _sync_exit if mode == "sync" else _async_exit,
        transactional=True,
    )
    scope = DIContext(DIRegistry("driver-test", ()))
    if mode == "sync":
        handle.close(scope, None)
    else:
        await handle.aclose(scope, None)
    assert handle_commits == [True]


def test_callable_accepts_param_var_keyword_and_on_error() -> None:
    """BaseSyncDriver._callable_accepts_param honors allow_var_keyword and on_error."""

    def _plain(a: int) -> int:
        return a

    def _with_kwargs(a: int, **kwargs: Any) -> Any:
        return (a, kwargs)

    assert BaseSyncDriver._callable_accepts_param(_plain, "a") is True
    assert BaseSyncDriver._callable_accepts_param(_plain, "missing") is False
    assert BaseSyncDriver._callable_accepts_param(_with_kwargs, "missing") is False
    assert BaseSyncDriver._callable_accepts_param(_with_kwargs, "missing", allow_var_keyword=True) is True
    assert BaseSyncDriver._callable_accepts_param(cast("Any", 123), "x", on_error=False) is False
    assert BaseSyncDriver._callable_accepts_param(cast("Any", 123), "x", on_error=True) is True


def test_callable_accepts_param_rejects_positional_only_and_shares_pyo3_cache_entry() -> None:
    """callable_accepts_param rejects positional-only params and caches bound PyO3 methods by descriptor."""

    def _pos_only(first: int, /, second: int = 0) -> int:
        return first + second

    assert callable_accepts_param(_pos_only, "first") is False
    assert callable_accepts_param(_pos_only, "second") is True

    sqlite_native = pytest.importorskip("vertebra.db.adapters.sqlite._native")
    _fn_accepts_param_cached.cache_clear()
    client_one = sqlite_native.SyncSQLiteClient(":memory:")
    client_two = sqlite_native.SyncSQLiteClient(":memory:")
    try:
        refs_one = sys.getrefcount(client_one)
        assert callable_accepts_param(client_one.fetch_rows, "list_names") is True
        assert sys.getrefcount(client_one) == refs_one
        after_first = _fn_accepts_param_cached.cache_info()
        assert after_first.currsize == 1
        assert after_first.misses == 1

        refs_two = sys.getrefcount(client_two)
        assert callable_accepts_param(client_two.fetch_rows, "list_names") is True
        assert sys.getrefcount(client_two) == refs_two
        after_second = _fn_accepts_param_cached.cache_info()
        assert after_second.currsize == 1
        assert after_second.hits == after_first.hits + 1
    finally:
        client_one.close()
        client_two.close()


def test_statement_config_cache_concurrent_returns_isolated_configs() -> None:
    """Verify build_cached_statement_config and native_statement_config return isolated configs under contention."""
    profile = DriverParameterProfile(
        name="test_concurrent_sqlite",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
    )
    workers = 8
    barrier = threading.Barrier(workers, timeout=5.0)

    def _build_pair(_idx: int) -> tuple[Any, Any]:
        barrier.wait(timeout=5.0)
        from_profile = statement_mod.build_cached_statement_config("sqlite", profile)
        from_native = statement_mod.native_statement_config("sqlite", ParameterStyle.QMARK)
        return from_profile, from_native

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(_build_pair, range(workers), timeout=5.0))

    profile_cfgs = [pair[0] for pair in results]
    native_cfgs = [pair[1] for pair in results]
    assert len({id(cfg) for cfg in profile_cfgs}) == workers
    assert len({id(cfg) for cfg in native_cfgs}) == workers
    assert all(cfg.dialect == "sqlite" for cfg in profile_cfgs)
    assert all(cfg.dialect == "sqlite" for cfg in native_cfgs)


async def test_execute_many_cached_bypass_when_declared_parameters_or_casts_exist(
    mode: Literal["sync", "async"],
) -> None:
    """Cached execute_many falls back when declared parameters or parameter casts require full binding."""
    cached_with_casts = type(
        "_Cached",
        (),
        {
            "compiled_sql": "INSERT INTO t VALUES ($1::jsonb)",
            "operation_type": "INSERT",
            "declared_parameters": (),
            "processed_state": type("_State", (), {"parameter_casts": {1: "JSONB"}})(),
        },
    )()
    cached_with_declared = type(
        "_CachedDecl",
        (),
        {
            "compiled_sql": "INSERT INTO t VALUES ($1)",
            "operation_type": "INSERT",
            "declared_parameters": (("payload", "jsonb"),),
            "processed_state": type("_State", (), {"parameter_casts": {}})(),
        },
    )()
    conn = RecordingAsyncNativeDriver() if mode == "async" else RecordingSyncNativeDriver()
    state = (
        conn.execute_with_description,
        conn.execute_dml,
        lambda _exc: None,
        False,
        conn.execute_many,
        conn,
    )
    stmt_cfg = native_statement_config("postgres", ParameterStyle.NUMERIC)
    for cached in (cached_with_casts, cached_with_declared):
        if mode == "async":
            res = await BaseAsyncDriver._run_cached_execute_many(
                conn, cached.compiled_sql, [([],)], cast("Any", cached), stmt_cfg, cast("Any", state)
            )
        else:
            res = BaseSyncDriver._run_cached_execute_many(
                conn, cached.compiled_sql, [([],)], cast("Any", cached), stmt_cfg, cast("Any", state)
            )
        assert res is None
