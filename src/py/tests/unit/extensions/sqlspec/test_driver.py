"""Unit tests for Vertebra SQLSpec base drivers, adapter configs, and session contexts."""

import asyncio
import gc
import importlib
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator, Mapping
from copy import copy
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, Literal, TypedDict, assert_type, cast

import msgspec
import pydantic
import pytest
from sqlspec import SQLResult
from sqlspec.core import SQL, ParameterStyle, ParameterStyleConfig, StatementConfig, StatementStack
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
    ExecuteOnlyAsyncConn,
    ExecuteOnlySyncConn,
    RecordingAsyncCursor,
    RecordingAsyncNativeDriver,
    RecordingSyncCursor,
    RecordingSyncNativeDriver,
    ResettableAsyncNative,
    ResettableSyncNative,
    RollbackOnlyAsyncConn,
    RollbackOnlySyncConn,
    SampleAsyncAdapter,
    SampleSyncAdapter,
    TrackingStream,
    TxRecordingAsyncNative,
    TxRecordingSyncNative,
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
from vertebra.db import ARROW_SHM_THRESHOLD_ROWS, dbapi
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
)
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mysql import AsyncMySQLDriver, SyncMySQLDriver
from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.db.adapters.oracle import (
    OracleConfig,
)
from vertebra.db.adapters.postgres import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlspec.adapters import DuckDBAsyncConfig, DuckDBSyncConfig
from vertebra.extensions.sqlspec.adapters.bigquery._typing import (
    BigQueryAsyncConnectionContext,
    BigQueryAsyncSessionContext,
    BigQuerySyncConnectionContext,
    BigQuerySyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.bigquery.driver import BigQueryAsyncDriver, BigQuerySyncDriver
from vertebra.extensions.sqlspec.adapters.duckdb._typing import (
    DuckDBAsyncConnectionContext,
    DuckDBAsyncSessionContext,
    DuckDBSyncConnectionContext,
    DuckDBSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    MSSQLAsyncConfig,
    MSSQLAsyncConnectionContext,
    MSSQLAsyncSessionContext,
    MSSQLSyncConfig,
    MSSQLSyncConnectionContext,
    MSSQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
from vertebra.extensions.sqlspec.adapters.mysql import (
    MySQLAsyncConfig,
    MySQLAsyncConnectionContext,
    MySQLAsyncSessionContext,
    MySQLSyncConfig,
    MySQLSyncConnectionContext,
    MySQLSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncConnectionContext,
    OracleAsyncSessionContext,
    OracleSyncConfig,
    OracleSyncConnectionContext,
    OracleSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.postgres import (
    PostgresAsyncConfig,
    PostgresAsyncConnectionContext,
    PostgresAsyncSessionContext,
    PostgresSyncConfig,
    PostgresSyncConnectionContext,
    PostgresSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.postgres.driver import PostgresAsyncDriver, PostgresSyncDriver
from vertebra.extensions.sqlspec.adapters.spanner._typing import (
    SpannerAsyncConnectionContext,
    SpannerSyncConnectionContext,
)
from vertebra.extensions.sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncConnectionContext,
    SQLiteAsyncSessionContext,
    SQLiteSyncConfig,
    SQLiteSyncConnectionContext,
    SQLiteSyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteSyncDriver
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    BaseAsyncDriver,
    BaseSyncDriver,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterLifecycleMixin,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
    _arrow_cursor_to_pyarrow,
    _build_companion_index,
    _DriverAsyncRowSource,
    _DriverSyncRowSource,
    _FallbackCompanionIndex,
    native_statement_config,
)
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    module_available,
    reset_dependency_cache,
)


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


def test_non_mutating_statement_config_merge() -> None:
    """_merge_statement_config never mutates its base StatementConfig."""
    base = StatementConfig(
        dialect="sqlite",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
        ),
    )
    updated = BaseSyncDriver._merge_statement_config(base, dialect="mysql", enable_caching=False)
    assert base.dialect == "sqlite"
    assert updated.dialect == "mysql"
    assert updated.enable_caching is False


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


async def test_shared_pool_refcounted_close_defers_until_final_release(tmp_path: Any) -> None:
    """Shared-pool adapter close() holds native driver open until final refcount release."""
    sync_native = RecordingSyncNativeDriver()
    SyncAdapterConfig._retain_shared_native_driver(sync_native)
    SyncAdapterConfig._retain_shared_native_driver(sync_native)
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 2

    adapter_one = SampleSyncAdapter(sync_native, shared_pool=True)
    adapter_two = SampleSyncAdapter(sync_native, shared_pool=True)
    adapter_one.close()
    closed_after_first = sync_native.closed
    assert closed_after_first is False
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 1

    adapter_two.close()
    assert sync_native.closed is True
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 0

    cfg = SQLiteConfig(path=str(tmp_path / "shared_pool_test.db"))
    a1, owner1 = AsyncAdapterConfig._acquire_shared_native_driver(
        cfg,
        RecordingAsyncNativeDriver,
        share_pool=True,
        broker=DatabaseRegistry.default_broker(),
        is_async=True,
    )
    a2, owner2 = AsyncAdapterConfig._acquire_shared_native_driver(
        cfg,
        RecordingAsyncNativeDriver,
        share_pool=True,
        broker=DatabaseRegistry.default_broker(),
        is_async=True,
    )
    try:
        assert a1 is a2
        assert owner1 is True
        assert owner2 is True
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 2

        await AsyncAdapterConfig._release_shared_native_driver_async(a1)
        a1_closed_before = a1._closed
        assert a1_closed_before is False
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 1

        await AsyncAdapterConfig._release_shared_native_driver_async(a2)
        assert a1._closed is True
        assert AsyncAdapterConfig._shared_native_refcount(a1) == 0
    finally:
        with DatabaseRegistry.default()._lock:
            DatabaseRegistry.default()._shared_async_drivers.clear()
    assert SyncAdapterConfig._shared_native_refcount(sync_native) == 0


class _CustomBuildSyncConfig(SyncAdapterConfig[dict[str, Any], Any, Any, SampleSyncAdapter]):
    """SyncAdapterConfig subclass exercising build_connection_config hook."""

    dialect: ClassVar[str] = "sqlite"
    is_async: ClassVar[bool] = False
    connection_type: ClassVar[type[Any]] = TxRecordingSyncNative
    _config_cls: ClassVar[type[Any]] = dict
    _driver_cls: ClassVar[type[Any]] = TxRecordingSyncNative
    driver_type: ClassVar[type[Any]] = SampleSyncAdapter

    def build_connection_config(
        self,
        config: dict[str, Any] | str | None,
        connection_config: dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        merged = dict(connection_config or {})
        merged.update(kwargs)
        if isinstance(config, str):
            merged["resolved_dsn"] = config
        elif isinstance(config, Mapping):
            merged.update(config)
        merged["built_via_hook"] = True
        return merged


class _CustomBuildAsyncConfig(AsyncAdapterConfig[dict[str, Any], Any, Any, SampleAsyncAdapter]):
    """AsyncAdapterConfig subclass exercising build_connection_config and async provide_pool."""

    dialect: ClassVar[str] = "sqlite"
    is_async: ClassVar[bool] = True
    connection_type: ClassVar[type[Any]] = TxRecordingAsyncNative
    _config_cls: ClassVar[type[Any]] = dict
    _driver_cls: ClassVar[type[Any]] = TxRecordingAsyncNative
    driver_type: ClassVar[type[Any]] = SampleAsyncAdapter

    def build_connection_config(
        self,
        config: dict[str, Any] | str | None,
        connection_config: dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> dict[str, Any]:
        merged = dict(connection_config or {})
        merged.update(kwargs)
        if isinstance(config, str):
            merged["resolved_dsn"] = config
        elif isinstance(config, Mapping):
            merged.update(config)
        merged["built_via_hook"] = True
        return merged


async def test_adapter_config_build_hook_derive_pool_session_rollback_and_async_pool() -> None:
    """Adapter configs invoke build_connection_config, derive dsn/url pools cleanly, roll back on error, and await provide_pool."""
    sync_cfg = _CustomBuildSyncConfig("sqlite:///custom.db", share_pool=False, pool_tag="primary")
    assert sync_cfg.driver_config["built_via_hook"] is True
    assert sync_cfg.driver_config["resolved_dsn"] == "sqlite:///custom.db"
    assert sync_cfg.driver_config["pool_tag"] == "primary"

    async_cfg = _CustomBuildAsyncConfig("sqlite:///async_custom.db", share_pool=False, pool_tag="replica")
    assert async_cfg.driver_config["built_via_hook"] is True
    assert async_cfg.driver_config["resolved_dsn"] == "sqlite:///async_custom.db"
    assert async_cfg.driver_config["pool_tag"] == "replica"

    sync_pool = sync_cfg.provide_pool()
    assert isinstance(sync_pool, TxRecordingSyncNative)
    async_pool = await async_cfg.provide_pool()
    assert isinstance(async_pool, TxRecordingAsyncNative)

    with pytest.raises(RuntimeError, match="sync boom"), sync_cfg.provide_session() as sync_session:
        sync_session.begin()
        assert sync_session.connection.in_transaction is True
        raise RuntimeError("sync boom")
    assert sync_pool.in_transaction is False
    assert sync_pool.rollbacks == 1

    with pytest.raises(RuntimeError, match="async boom"):
        async with async_cfg.provide_session() as async_session:
            await async_session.begin()
            assert async_session.connection.in_transaction is True
            raise RuntimeError("async boom")
    assert async_pool.in_transaction is False
    assert async_pool.rollbacks == 1

    pg_sync = PostgresSyncConfig(
        url="postgresql://alice:secret@db.internal:5432/analytics",
        share_pool=False,
        max_size=12,
    )
    assert pg_sync.driver_config.max_size == 12
    assert "analytics" in pg_sync.driver_config.dsn
    pg_sync_derived = pg_sync.derive_pool(
        url="postgresql://alice:secret@replica.internal:5432/analytics_ro",
        max_size=24,
    )
    assert pg_sync_derived.driver_config.max_size == 24
    assert "replica.internal" in pg_sync_derived.driver_config.dsn
    assert pg_sync.driver_config.max_size == 12

    pg_async = PostgresAsyncConfig(
        dsn="postgresql://bob:pw@db.internal:5432/core",
        share_pool=False,
    )
    pg_async_derived = pg_async.derive_pool(max_size=16, application_name="worker-2")
    assert pg_async_derived.driver_config.max_size == 16
    assert pg_async_derived.driver_config.application_name == "worker-2"

    ora_sync = OracleSyncConfig(
        url="oracle://scott:tiger@ora.internal:1521/FREEPDB1",
        share_pool=False,
    )
    assert ora_sync.driver_config.host == "ora.internal"
    ora_sync_derived = ora_sync.derive_pool(
        url="oracle://scott:tiger@ora-ro.internal:1521/FREEPDB2",
    )
    assert ora_sync_derived.driver_config.host == "ora-ro.internal"
    assert ora_sync_derived.driver_config.service_name == "FREEPDB2"

    ora_async = OracleAsyncConfig(
        dsn="oracle://scott:tiger@ora.internal:1521/FREEPDB1",
        share_pool=False,
    )
    ora_async_derived = ora_async.derive_pool(module="batch-worker")
    assert ora_async_derived.driver_config.module == "batch-worker"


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
    core = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.core")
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
    core_mod = importlib.import_module(f"vertebra.extensions.sqlspec.adapters.{adapter_name}.core")
    mapped = core_mod.map_native_database_exception(exc_factory())
    assert isinstance(mapped, expected_type)
    assert core_mod.map_native_database_exception(ValueError("unrelated")) is None
    assert core_mod.map_native_database_exception(OperationalError("already mapped")) is None


def test_spanner_core_isolated_helpers_handle_spanner_errors_and_dialects() -> None:
    """Spanner core helpers build fresh dialect StatementConfigs and map Spanner/GoogleCloud exceptions."""
    spanner_core = importlib.import_module("vertebra.extensions.sqlspec.adapters.spanner.core")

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


class _ResetSyncConfig(_CustomBuildSyncConfig):
    connection_type: ClassVar[type[Any]] = ResettableSyncNative
    _driver_cls: ClassVar[type[Any]] = ResettableSyncNative


class _ResetAsyncConfig(_CustomBuildAsyncConfig):
    connection_type: ClassVar[type[Any]] = ResettableAsyncNative
    _driver_cls: ClassVar[type[Any]] = ResettableAsyncNative


async def test_concurrent_provide_session_distinct_drivers_exit_cleanup_and_arg_forwarding() -> None:
    """Simultaneous sessions yield distinct drivers, close streams, reset on release, mark closed, and forward args."""
    sync_cfg = _ResetSyncConfig(
        "sqlite:///concurrent.db",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    stream_sync = TrackingStream()
    with sync_cfg.provide_session() as d1, sync_cfg.provide_session() as d2:
        assert d1 is not d2
        d1._register_open_stream(stream_sync)
        d1.begin()
        assert d1.connection.in_transaction is True
    sync_conn = sync_cfg.connection_instance
    assert sync_conn is not None
    assert stream_sync.closed_errors == [False]
    assert d1.connection is not sync_conn
    assert d2.connection is not sync_conn
    assert sync_conn.in_transaction is False
    assert sync_conn.rollbacks == 1
    assert sync_conn.reset_calls == 2
    sync_cfg.close()

    async_cfg = _ResetAsyncConfig(
        "sqlite:///concurrent_async.db",
        share_pool=False,
        driver_features={"reset_session_on_release": True},
    )
    stream_async = TrackingStream()
    async with async_cfg.provide_session() as a1, async_cfg.provide_session() as a2:
        assert a1 is not a2
        a1._register_open_stream(stream_async)
        await a1.begin()
        assert a1.connection.in_transaction is True
    async_conn = async_cfg.connection_instance
    assert async_conn is not None
    assert stream_async.closed_errors == [False]
    assert a1.connection is not async_conn
    assert a2.connection is not async_conn
    assert async_conn.in_transaction is False
    assert async_conn.rollbacks == 1
    assert async_conn.reset_calls == 2
    await async_cfg.close()

    recorded: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    class _ArgSpySessionContext:
        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            recorded.append(("session", args, {"config": config, **kwargs}))

        def __enter__(self) -> str:
            return "spy-driver"

        def __exit__(self, *_: Any) -> None:
            return None

    class _ArgSpyConnectionContext:
        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            recorded.append(("connection", args, {"config": config, **kwargs}))

        def __enter__(self) -> str:
            return "spy-conn"

        def __exit__(self, *_: Any) -> None:
            return None

    class _ArgSpyConfig(_CustomBuildSyncConfig):
        _session_context_class: ClassVar[type[Any]] = _ArgSpySessionContext
        _connection_context_class: ClassVar[type[Any]] = _ArgSpyConnectionContext

    spy_cfg = _ArgSpyConfig("sqlite:///spy.db", share_pool=False)
    with spy_cfg.provide_session("read-only", timeout=15) as session_val:
        assert str(session_val) == "spy-driver"
    with spy_cfg.provide_connection("direct", isolation="SERIALIZABLE") as conn_val:
        assert conn_val == "spy-conn"

    assert recorded[0][0] == "session"
    assert recorded[0][1] == ("read-only",)
    assert recorded[0][2]["timeout"] == 15
    assert recorded[1][0] == "connection"
    assert recorded[1][1] == ("direct",)
    assert recorded[1][2]["isolation"] == "SERIALIZABLE"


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


async def test_replicas_route_read_sessions_and_connections_sync_and_async(mode: Literal["sync", "async"]) -> None:
    """SyncAdapterConfig and AsyncAdapterConfig configure replicas and route read sessions cleanly."""
    cfg_cls: Any = _CustomBuildSyncConfig if mode == "sync" else _CustomBuildAsyncConfig
    adapter_cls: type[Any] = SampleSyncAdapter if mode == "sync" else SampleAsyncAdapter
    primary_dsn = f"sqlite:///{mode}_primary.db"
    replica_dsn = f"sqlite:///{mode}_replica.db"
    cfg = cfg_cls(primary_dsn, share_pool=False, replicas=[replica_dsn])
    assert cfg.has_replicas is True
    assert cfg.is_replica is False
    replica = cfg.replica_groups["default"].specs[0].config
    assert replica.is_replica is True
    assert replica.driver_config["resolved_dsn"] == replica_dsn

    async with enter_context(mode, cfg.provide_replica_session()) as replica_driver:
        assert isinstance(replica_driver, adapter_cls)
        assert replica_driver.connection.config["resolved_dsn"] == replica_dsn
    async with enter_context(mode, cfg.provide_replica_connection()) as replica_conn:
        assert replica_conn.config["resolved_dsn"] == replica_dsn
    routing = cfg.provide_routing_session()
    await settle(mode, routing.select("SELECT 1"))
    await settle(mode, routing.execute("INSERT INTO items VALUES (1)"))
    assert replica.connection_instance is not None
    assert cfg.connection_instance is not None
    assert replica.connection_instance.calls[-1][0] == "execute"
    assert "SELECT 1" in replica.connection_instance.calls[-1][1]
    assert cfg.connection_instance.calls[-1][0] == "execute"
    assert "INSERT INTO items" in cfg.connection_instance.calls[-1][1]
    await settle(mode, cfg.close_pool())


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
    ("config_cls", "base_url", "replica_url", "native_cls"),
    [
        pytest.param(
            PostgresSyncConfig,
            "postgresql://user@primary.internal:5432/app",
            "postgresql://user@replica.internal:5432/app",
            PostgreSQLConfig,
            id="postgres-sync",
        ),
        pytest.param(
            PostgresAsyncConfig,
            "postgresql://user@primary.internal:5432/app",
            "postgresql://user@replica.internal:5432/app",
            PostgreSQLConfig,
            id="postgres-async",
        ),
        pytest.param(
            MySQLSyncConfig,
            "mysql://root@primary.internal:3306/app",
            "mysql://root@replica.internal:3306/app",
            MySQLConfig,
            id="mysql-sync",
        ),
        pytest.param(
            MySQLAsyncConfig,
            "mysql://root@primary.internal:3306/app",
            "mysql://root@replica.internal:3306/app",
            MySQLConfig,
            id="mysql-async",
        ),
        pytest.param(
            MSSQLSyncConfig,
            "mssql://sa@primary.internal:1433/app",
            "mssql://sa@replica.internal:1433/app",
            MSSQLConfig,
            id="mssql-sync",
        ),
        pytest.param(
            MSSQLAsyncConfig,
            "mssql://sa@primary.internal:1433/app",
            "mssql://sa@replica.internal:1433/app",
            MSSQLConfig,
            id="mssql-async",
        ),
    ],
)
def test_sqlspec_adapter_configs_forward_and_preserve_connector_retry_features(
    config_cls: type[Any],
    base_url: str,
    replica_url: str,
    native_cls: type[Any],
) -> None:
    """Verify connector_retry_* driver_features forward to driver_config, validate eagerly, and survive derive_pool."""
    cfg = config_cls(
        base_url,
        share_pool=False,
        cloud_sql_instance="my-proj:us-central1:my-db",
        driver_features={
            "connector_retry_count": 5,
            "connector_retry_delay": 0.25,
            "connector_retry_max_delay": 3.0,
        },
    )
    assert cfg.driver_config.connector_retry_count == 5
    assert cfg.driver_config.connector_retry_delay == 0.25
    assert cfg.driver_config.connector_retry_max_delay == 3.0
    dialer_cfg = cfg.driver_config.to_cloud_dialer_config()
    assert dialer_cfg is not None
    assert dialer_cfg.connector_retry_count == 5
    assert dialer_cfg.connector_retry_delay == 0.25
    assert dialer_cfg.connector_retry_max_delay == 3.0

    derived_same = cfg.derive_pool(url=replica_url)
    assert derived_same.driver_config.connector_retry_count == 5
    assert derived_same.driver_config.connector_retry_delay == 0.25
    assert derived_same.driver_config.connector_retry_max_delay == 3.0

    derived_override = cfg.derive_pool(
        url=replica_url,
        driver_features_overrides={"connector_retry_count": 1, "connector_retry_delay": 0.1},
    )
    assert derived_override.driver_config.connector_retry_count == 1
    assert derived_override.driver_config.connector_retry_delay == 0.1
    assert derived_override.driver_config.connector_retry_max_delay == 3.0

    seed_native = native_cls(
        dsn=base_url,
        connector_retry_count=2,
        connector_retry_delay=0.2,
        connector_retry_max_delay=20.0,
    )
    wrapped = config_cls(
        seed_native,
        share_pool=False,
        driver_features={"connector_retry_delay": 10.0},
    )
    assert wrapped.driver_config.connector_retry_count == 2
    assert wrapped.driver_config.connector_retry_delay == 10.0
    assert wrapped.driver_config.connector_retry_max_delay == 20.0

    conn_seeded = config_cls(
        connection_config={"dsn": base_url, "connector_retry_count": 2},
        share_pool=False,
    )
    overridden = conn_seeded.derive_pool(
        url=replica_url,
        driver_features_overrides={"connector_retry_count": 7},
    )
    assert overridden.driver_config.connector_retry_count == 7


@pytest.mark.parametrize(
    ("config_cls", "base_url"),
    [
        (PostgresSyncConfig, "postgresql://user@localhost:5432/app"),
        (PostgresAsyncConfig, "postgresql://user@localhost:5432/app"),
        (MySQLSyncConfig, "mysql://root@localhost:3306/app"),
        (MySQLAsyncConfig, "mysql://root@localhost:3306/app"),
        (MSSQLSyncConfig, "mssql://sa@127.0.0.1:1433/app"),
        (MSSQLAsyncConfig, "mssql://sa@127.0.0.1:1433/app"),
    ],
)
@pytest.mark.parametrize(
    ("bad_features", "match"),
    [
        ({"connector_retry_count": True}, "non-negative integer"),
        ({"connector_retry_count": -1}, "non-negative integer"),
        ({"connector_retry_delay": float("nan")}, "connector_retry_delay"),
        ({"connector_retry_max_delay": float("inf")}, "connector_retry_max_delay"),
        ({"connector_retry_delay": 2.0, "connector_retry_max_delay": 1.0}, "greater than or equal"),
    ],
)
def test_sqlspec_adapter_configs_reject_invalid_connector_retry_features(
    config_cls: type[Any],
    base_url: str,
    bad_features: dict[str, Any],
    match: str,
) -> None:
    """Verify invalid connector_retry_* driver_features raise ImproperConfigurationError eagerly."""
    with pytest.raises(ImproperConfigurationError, match=match):
        config_cls(base_url, share_pool=False, driver_features=bad_features)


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
for adapter in adapters:
    for suffix in ("", ".config", ".driver", ".core", ".data_dictionary", ".events", ".reconcile", "._typing"):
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


async def test_adapter_config_create_connection_is_decoupled_from_provide_pool(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """`create_connection()` returns a fresh standalone driver without mutating `connection_instance` or `_SHARED_POOL_REFS`."""
    db_file = tmp_path / f"decoupled_{mode}.sqlite"
    cfg_cls: Any = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg = cfg_cls(database=str(db_file), share_pool=True)
    conn_a = await settle(mode, cfg.create_connection())
    conn_b = await settle(mode, cfg.create_connection())
    try:
        assert conn_a is not conn_b
        assert cfg.connection_instance is None
        assert _AdapterLifecycleMixin._shared_native_refcount(conn_a) == 0
        assert _AdapterLifecycleMixin._shared_native_refcount(conn_b) == 0
    finally:
        await settle(mode, conn_a.close())
        await settle(mode, conn_b.close())


async def test_adapter_config_shared_pool_gc_finalizer_and_detach(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """GC finalizers release unclosed `share_pool=True` references and detach cleanly on explicit `close_pool()`."""
    db_file = tmp_path / f"gc_{mode}.sqlite"
    cfg_cls: Any = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg_1: Any = cfg_cls(database=str(db_file), share_pool=True)
    cfg_2: Any = cfg_cls(database=str(db_file), share_pool=True)
    shared = await settle(mode, cfg_1.provide_pool())
    assert await settle(mode, cfg_2.provide_pool()) is shared
    assert _AdapterLifecycleMixin._shared_native_refcount(shared) == 2

    del cfg_1
    gc.collect()
    if mode == "async":
        await asyncio.sleep(0)
    assert _AdapterLifecycleMixin._shared_native_refcount(shared) == 1

    await settle(mode, cfg_2.close_pool())
    assert _AdapterLifecycleMixin._shared_native_refcount(shared) == 0
    del cfg_2
    gc.collect()
    if mode == "async":
        await asyncio.sleep(0)
    assert _AdapterLifecycleMixin._shared_native_refcount(shared) == 0


class _WeakReferenceableConn:
    """Connection double that supports weak references."""


class _SlottedConn:
    """Connection double that cannot be weakly referenced."""

    __slots__ = ()


def test_initialized_connections_forgets_collected_connections_and_keeps_unreferenceable_ones() -> None:
    """A collected connection leaves the tracker; one without weak-reference support stays until `clear()`."""
    tracker = InitializedConnections()
    live = _WeakReferenceableConn()
    slotted = _SlottedConn()
    collected = _WeakReferenceableConn()
    tracker.add(live)
    tracker.add(slotted)
    tracker.add(collected)
    assert [conn in tracker for conn in (live, slotted, collected)] == [True, True, True]

    del collected
    gc.collect()

    assert len(tracker) == 2
    assert _WeakReferenceableConn() not in tracker
    assert [conn in tracker for conn in (live, slotted)] == [True, True]

    tracker.clear()

    assert len(tracker) == 0
    assert live not in tracker


def test_custom_adapter_config_connection_without_begin_returns_none() -> None:
    """A custom `SyncAdapterConfig` whose `connection_type` omits `begin` leaves `begin()` as a no-op."""

    class _NoTxConnection:
        def __init__(self, config: Any = None, *, broker: Any = None) -> None:
            self.config = config
            self.broker = broker

    class _CustomNoTxConfig(SyncAdapterConfig[dict[str, Any], _NoTxConnection, _NoTxConnection, SampleSyncAdapter]):
        dialect: ClassVar[str] = "sqlite"
        is_async: ClassVar[bool] = False
        connection_type: ClassVar[type[Any]] = _NoTxConnection
        _config_cls: ClassVar[type[Any]] = dict
        _driver_cls: ClassVar[type[Any]] = _NoTxConnection
        driver_type: ClassVar[type[Any]] = SampleSyncAdapter

    cfg = _CustomNoTxConfig({}, share_pool=False)
    with cfg.provide_session() as drv:
        untyped_drv: Any = drv
        assert untyped_drv.begin() is None
        assert untyped_drv.commit() is None
        assert untyped_drv.rollback() is None


async def test_mysql_and_mssql_merged_cleanup_helpers_cover_rollback_fallback_reset_and_unopened() -> None:
    """Merged MySQL and MSSQL rollback/reset helpers preserve native rollback, SQL fallback, reset, and unopened skip."""
    mysql_sync_rb = RollbackOnlySyncConn()
    mysql_sync_rb.begin()
    mysql_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_sync_rb,
    )
    with pytest.raises(RuntimeError, match="boom"), MySQLSyncConnectionContext(mysql_sync_cfg):
        raise RuntimeError("boom")
    assert mysql_sync_rb.rollbacks == 1

    mssql_sync_rb = RollbackOnlySyncConn()
    mssql_sync_rb.begin()
    mssql_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_sync_rb,
    )
    with pytest.raises(RuntimeError, match="boom"), MSSQLSyncConnectionContext(mssql_sync_cfg):
        raise RuntimeError("boom")
    assert mssql_sync_rb.rollbacks == 1

    mysql_async_rb = RollbackOnlyAsyncConn()
    await mysql_async_rb.begin()
    mysql_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_async_rb,
    )
    with pytest.raises(RuntimeError, match="boom"):
        async with MySQLAsyncConnectionContext(mysql_async_cfg):
            raise RuntimeError("boom")
    assert mysql_async_rb.rollbacks == 1

    mssql_async_rb = RollbackOnlyAsyncConn()
    await mssql_async_rb.begin()
    mssql_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_async_rb,
    )
    with pytest.raises(RuntimeError, match="boom"):
        async with MSSQLAsyncConnectionContext(mssql_async_cfg):
            raise RuntimeError("boom")
    assert mssql_async_rb.rollbacks == 1

    mysql_exec_sync = ExecuteOnlySyncConn(client=object())
    mysql_exec_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_exec_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"), MySQLSyncConnectionContext(mysql_exec_sync_cfg):
        raise ValueError("fail")
    assert mysql_exec_sync.executed == ["ROLLBACK", "RESET CONNECTION"]

    mssql_exec_sync = ExecuteOnlySyncConn(client=object())
    mssql_exec_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_exec_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"), MSSQLSyncConnectionContext(mssql_exec_sync_cfg):
        raise ValueError("fail")
    assert mssql_exec_sync.executed == ["ROLLBACK TRANSACTION", "EXEC sp_reset_connection"]

    mysql_exec_async = ExecuteOnlyAsyncConn(client=object())
    mysql_exec_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_exec_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"):
        async with MySQLAsyncConnectionContext(mysql_exec_async_cfg):
            raise ValueError("fail")
    assert mysql_exec_async.executed == ["ROLLBACK", "RESET CONNECTION"]

    mssql_exec_async = ExecuteOnlyAsyncConn(client=object())
    mssql_exec_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_exec_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="fail"):
        async with MSSQLAsyncConnectionContext(mssql_exec_async_cfg):
            raise ValueError("fail")
    assert mssql_exec_async.executed == ["ROLLBACK TRANSACTION", "EXEC sp_reset_connection"]

    mysql_unopened_sync = ExecuteOnlySyncConn(client=None)
    mysql_unopened_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_unopened_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="unopened"), MySQLSyncConnectionContext(mysql_unopened_cfg):
        raise ValueError("unopened")
    assert mysql_unopened_sync.executed == []

    mssql_closed_sync = ExecuteOnlySyncConn(client=object(), closed=True)
    mssql_closed_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_closed_sync,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="closed"), MSSQLSyncConnectionContext(mssql_closed_cfg):
        raise ValueError("closed")
    assert mssql_closed_sync.executed == []

    mysql_unopened_async = ExecuteOnlyAsyncConn(client=None)
    mysql_unopened_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=mysql_unopened_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="unopened"):
        async with MySQLAsyncConnectionContext(mysql_unopened_async_cfg):
            raise ValueError("unopened")
    assert mysql_unopened_async.executed == []

    mssql_closed_async = ExecuteOnlyAsyncConn(client=object(), closed=True)
    mssql_closed_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=mssql_closed_async,
        reset_session_on_release=True,
    )
    with pytest.raises(ValueError, match="closed"):
        async with MSSQLAsyncConnectionContext(mssql_closed_async_cfg):
            raise ValueError("closed")
    assert mssql_closed_async.executed == []


async def test_generic_connection_and_session_contexts_infer_concrete_types_without_boilerplate() -> None:
    """Generic context bases infer concrete driver types while subclasses define no pass-through init or enter."""
    context_subclasses: tuple[type[Any], ...] = (
        BigQuerySyncConnectionContext,
        BigQueryAsyncConnectionContext,
        BigQuerySyncSessionContext,
        BigQueryAsyncSessionContext,
        DuckDBSyncConnectionContext,
        DuckDBAsyncConnectionContext,
        DuckDBSyncSessionContext,
        DuckDBAsyncSessionContext,
        MSSQLSyncConnectionContext,
        MSSQLAsyncConnectionContext,
        MSSQLSyncSessionContext,
        MSSQLAsyncSessionContext,
        MySQLSyncConnectionContext,
        MySQLAsyncConnectionContext,
        MySQLSyncSessionContext,
        MySQLAsyncSessionContext,
        OracleSyncConnectionContext,
        OracleAsyncConnectionContext,
        OracleSyncSessionContext,
        OracleAsyncSessionContext,
        PostgresSyncConnectionContext,
        PostgresAsyncConnectionContext,
        PostgresSyncSessionContext,
        PostgresAsyncSessionContext,
        SpannerSyncConnectionContext,
        SpannerAsyncConnectionContext,
        SQLiteSyncConnectionContext,
        SQLiteAsyncConnectionContext,
        SQLiteSyncSessionContext,
        SQLiteAsyncSessionContext,
    )
    for cls in context_subclasses:
        assert "__init__" not in cls.__dict__
        assert "__enter__" not in cls.__dict__
        assert "__aenter__" not in cls.__dict__

    sync_mysql = SyncMySQLDriver(MySQLConfig(dsn="mysql://user:pw@127.0.0.1:3306/appdb"))
    mysql_sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=sync_mysql,
    )
    with MySQLSyncConnectionContext(mysql_sync_cfg) as entered_mysql_conn:
        assert_type(entered_mysql_conn, SyncMySQLDriver)
        assert entered_mysql_conn is sync_mysql
    with MySQLSyncSessionContext(mysql_sync_cfg) as entered_mysql_session:
        assert_type(entered_mysql_session, MySQLSyncDriver)
        assert isinstance(entered_mysql_session, MySQLSyncDriver)

    async_mysql = AsyncMySQLDriver(MySQLConfig(dsn="mysql://user:pw@127.0.0.1:3306/appdb"))
    mysql_async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=async_mysql,
    )
    async with MySQLAsyncConnectionContext(mysql_async_cfg) as entered_async_mysql_conn:
        assert_type(entered_async_mysql_conn, AsyncMySQLDriver)
        assert entered_async_mysql_conn is async_mysql
    async with MySQLAsyncSessionContext(mysql_async_cfg) as entered_async_mysql_session:
        assert_type(entered_async_mysql_session, MySQLAsyncDriver)
        assert isinstance(entered_async_mysql_session, MySQLAsyncDriver)

    sync_mssql = SyncMSSQLDriver(
        MSSQLConfig(dsn="mssql://sa:pw@127.0.0.1:1433/appdb"),
        client=cast("Any", RecordingSyncNativeDriver()),
    )
    mssql_sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=sync_mssql,
    )
    with MSSQLSyncConnectionContext(mssql_sync_cfg) as entered_mssql_conn:
        assert_type(entered_mssql_conn, SyncMSSQLDriver)
        assert entered_mssql_conn is sync_mssql
    with MSSQLSyncSessionContext(mssql_sync_cfg) as entered_mssql_session:
        assert_type(entered_mssql_session, MSSQLSyncDriver)
        assert isinstance(entered_mssql_session, MSSQLSyncDriver)

    async_mssql = AsyncMSSQLDriver(
        MSSQLConfig(dsn="mssql://sa:pw@127.0.0.1:1433/appdb"),
        client=cast("Any", RecordingAsyncNativeDriver()),
    )
    mssql_async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=async_mssql,
    )
    async with MSSQLAsyncConnectionContext(mssql_async_cfg) as entered_async_mssql_conn:
        assert_type(entered_async_mssql_conn, AsyncMSSQLDriver)
        assert entered_async_mssql_conn is async_mssql
    async with MSSQLAsyncSessionContext(mssql_async_cfg) as entered_async_mssql_session:
        assert_type(entered_async_mssql_session, MSSQLAsyncDriver)
        assert isinstance(entered_async_mssql_session, MSSQLAsyncDriver)


async def test_sqlite_and_adapter_contexts_surface_rollback_reset_and_release_failures() -> None:
    """SQLite and base adapter contexts surface rollback, reset, and release failures with engine labels."""

    class _SyncConnDouble:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset
            self.rollbacks = 0
            self.resets = 0

        def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError("sync rollback failed")
            self.in_transaction = False

        def reset_session(self) -> None:
            self.resets += 1
            if self._fail_reset:
                raise RuntimeError("sync reset failed")

    class _AsyncConnDouble:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset
            self.rollbacks = 0
            self.resets = 0

        async def rollback(self) -> None:
            self.rollbacks += 1
            if self._fail_rollback:
                raise RuntimeError("async rollback failed")
            self.in_transaction = False

        async def reset_session(self) -> None:
            self.resets += 1
            if self._fail_reset:
                raise RuntimeError("async reset failed")

    class _SyncPoolDouble:
        def __init__(self, conn: _SyncConnDouble, *, fail_release: bool = False) -> None:
            self._conn = conn
            self._fail_release = fail_release
            self.released = 0

        def acquire(self) -> _SyncConnDouble:
            return self._conn

        def release(self, conn: _SyncConnDouble) -> None:
            _ = conn
            self.released += 1
            if self._fail_release:
                raise RuntimeError("sync pool release failed")

    class _AsyncPoolDouble:
        def __init__(self, conn: _AsyncConnDouble, *, fail_release: bool = False) -> None:
            self._conn = conn
            self._fail_release = fail_release
            self.released = 0

        async def acquire(self) -> _AsyncConnDouble:
            return self._conn

        async def release(self, conn: _AsyncConnDouble) -> None:
            _ = conn
            self.released += 1
            if self._fail_release:
                raise RuntimeError("async pool release failed")

    class _MinimalSyncConfig:
        def __init__(self, pool: Any, *, reset_on_release: bool = True) -> None:
            self._pool = pool
            self.connection_instance = None
            self.share_pool = False
            self.driver_features = {"reset_session_on_release": reset_on_release}

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            return self._pool

    class _MinimalAsyncConfig:
        def __init__(self, pool: Any, *, reset_on_release: bool = True) -> None:
            self._pool = pool
            self.connection_instance = None
            self.share_pool = False
            self.driver_features = {"reset_session_on_release": reset_on_release}

        def _create_tenant_lease(self) -> None:
            return None

        async def provide_pool(self) -> Any:
            return self._pool

    def _sqlite_sync_cfg(conn: Any) -> SQLiteSyncConfig:
        cfg = SQLiteSyncConfig(
            connection_config={"database": ":memory:"},
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )
        cfg.connection_instance = conn
        return cfg

    def _sqlite_async_cfg(conn: Any) -> SQLiteAsyncConfig:
        cfg = SQLiteAsyncConfig(
            connection_config={"database": ":memory:"},
            share_pool=False,
            driver_features={"reset_session_on_release": True},
        )
        cfg.connection_instance = conn
        return cfg

    sqlite_clean_sync = _SyncConnDouble(fail_rollback=False)
    with SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_clean_sync)) as conn:
        assert cast("Any", conn) is sqlite_clean_sync
    assert sqlite_clean_sync.rollbacks == 1
    assert sqlite_clean_sync.resets == 1

    sqlite_fail_sync = _SyncConnDouble(fail_rollback=True)
    with (
        pytest.raises(RuntimeError, match="sync rollback failed") as sync_rb_exc,
        SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_fail_sync)),
    ):
        pass
    assert any("SQLite connection rollback failed" in note for note in (sync_rb_exc.value.__notes__ or []))

    sqlite_both_sync = _SyncConnDouble(fail_rollback=True)
    with (
        pytest.raises(ValueError, match="sqlite body boom") as sync_both_exc,
        SQLiteSyncConnectionContext(_sqlite_sync_cfg(sqlite_both_sync)),
    ):
        raise ValueError("sqlite body boom")
    assert any(
        "SQLite connection rollback failed" in note and "sync rollback failed" in note
        for note in (sync_both_exc.value.__notes__ or [])
    )

    sqlite_clean_async = _AsyncConnDouble(fail_rollback=False)
    async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_clean_async)) as aconn:
        assert cast("Any", aconn) is sqlite_clean_async
    assert sqlite_clean_async.rollbacks == 1
    assert sqlite_clean_async.resets == 1

    sqlite_fail_async = _AsyncConnDouble(fail_rollback=True)
    with pytest.raises(RuntimeError, match="async rollback failed") as async_rb_exc:
        async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_fail_async)):
            pass
    assert any("SQLite async connection rollback failed" in note for note in (async_rb_exc.value.__notes__ or []))

    sqlite_both_async = _AsyncConnDouble(fail_rollback=True)
    with pytest.raises(ValueError, match="async sqlite body boom") as async_both_exc:
        async with SQLiteAsyncConnectionContext(_sqlite_async_cfg(sqlite_both_async)):
            raise ValueError("async sqlite body boom")
    assert any(
        "SQLite async connection rollback failed" in note and "async rollback failed" in note
        for note in (async_both_exc.value.__notes__ or [])
    )

    sync_pool = _SyncPoolDouble(_SyncConnDouble(fail_reset=True), fail_release=True)
    with (
        pytest.raises(RuntimeError, match="sync reset failed") as sync_reset_exc,
        _AdapterSyncConnectionContext(_MinimalSyncConfig(sync_pool)),
    ):
        pass
    sync_reset_notes = sync_reset_exc.value.__notes__ or []
    assert any("Adapter session reset failed" in note for note in sync_reset_notes)
    assert any("Adapter pool connection release failed" in note for note in sync_reset_notes)
    assert sync_pool.released == 1

    async_pool = _AsyncPoolDouble(_AsyncConnDouble(fail_reset=True), fail_release=True)
    with pytest.raises(RuntimeError, match="async reset failed") as async_reset_exc:
        async with _AdapterAsyncConnectionContext(_MinimalAsyncConfig(async_pool)):
            pass
    async_reset_notes = async_reset_exc.value.__notes__ or []
    assert any("Adapter async session reset failed" in note for note in async_reset_notes)
    assert any("Adapter async pool connection release failed" in note for note in async_reset_notes)
    assert async_pool.released == 1


_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


@pytest.mark.parametrize(
    ("sync_cfg_cls", "async_cfg_cls", "async_drv_cls"),
    [
        (PostgresSyncConfig, PostgresAsyncConfig, AsyncPostgreSQLDriver),
        (MySQLSyncConfig, MySQLAsyncConfig, AsyncMySQLDriver),
        (SQLiteSyncConfig, SQLiteAsyncConfig, AsyncSQLiteDriver),
        (MSSQLSyncConfig, MSSQLAsyncConfig, AsyncMSSQLDriver),
        pytest.param(
            DuckDBSyncConfig,
            DuckDBAsyncConfig,
            AsyncDuckDBDriver,
            marks=pytest.mark.skipif(
                not module_available("vertebra.db.adapters.duckdb._native"), reason=_DUCKDB_SKIP_REASON
            ),
        ),
    ],
)
async def test_sqlspec_adapter_config_flags_and_async_driver_close(
    sync_cfg_cls: type[Any],
    async_cfg_cls: type[Any],
    async_drv_cls: type[Any],
) -> None:
    """Verify Sync and Async SQLSpec adapter flags and async driver teardown."""
    scfg = sync_cfg_cls()
    assert scfg.is_async is False
    assert scfg.arrow_threshold_rows == ARROW_SHM_THRESHOLD_ROWS
    acfg = async_cfg_cls()
    assert acfg.is_async is True
    async_drv = async_drv_cls()
    await async_drv.close()


async def test_sqlspec_adapters_and_async_drivers() -> None:
    """Verify DatabaseRegistry resolution and SQLite/DuckDB SQLSpec session round trips."""
    reg = DatabaseRegistry()
    assert isinstance(reg.parse_url("postgres://localhost/db"), PostgreSQLConfig)
    assert isinstance(reg.parse_url("mysql://localhost/db"), MySQLConfig)
    assert isinstance(reg.parse_url("sqlite:///:memory:"), SQLiteConfig)
    assert isinstance(reg.parse_url("oracle://localhost:1521/FREEPDB1"), OracleConfig)
    assert isinstance(reg.parse_url("mssql://localhost:1433/master"), MSSQLConfig)
    assert isinstance(reg.parse_url("duckdb:///:memory:"), DuckDBConfig)

    sqlite_sync = SQLiteSyncConfig(path=":memory:")
    with sqlite_sync.provide_session() as session:
        session.execute("CREATE TABLE t_sync (k INTEGER PRIMARY KEY, v TEXT)")
        session.execute("INSERT INTO t_sync (k, v) VALUES (?, ?)", (1, "one"))
        assert session.select_one("SELECT k, v FROM t_sync WHERE k = ?", (1,)) == {"k": 1, "v": "one"}
        assert session.select_value("SELECT v FROM t_sync WHERE k = ?", (1,)) == "one"
    sqlite_sync.close()

    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    duck_async = DuckDBAsyncConfig(path=":memory:")
    async with duck_async.provide_session() as asession:
        await asession.execute("CREATE TABLE t_async (k INTEGER, v TEXT)")
        await asession.execute("INSERT INTO t_async VALUES (42, 'answer')")
        assert await asession.select_value("SELECT v FROM t_async WHERE k = 42") == "answer"
        arrow_res = await asession.select_to_arrow("SELECT k, v FROM t_async", threshold_rows=1)
        assert arrow_res.data.to_pylist() == [{"k": 42, "v": "answer"}]
    await duck_async.close()


@pytest.mark.parametrize("engine", ["oracle", "mssql"])
async def test_enterprise_async_sqlspec_session_raises_missing_dependency(
    engine: Literal["oracle", "mssql"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oracle and MSSQL async SQLSpec configs raise MissingDependencyError when the native module is absent."""
    module_name, extra, async_config_cls = {
        "oracle": ("vertebra.db.adapters.oracle._native", "oracle", OracleAsyncConfig),
        "mssql": ("vertebra.db.adapters.mssql._native", "mssql", MSSQLAsyncConfig),
    }[engine]
    monkeypatch.setitem(sys.modules, module_name, None)
    reset_dependency_cache(module_name)
    try:
        cfg: Any = async_config_cls()
        assert cfg.is_async is True
        with pytest.raises(MissingDependencyError, match=rf"vertebra-core\[{extra}\]"):
            async with cfg.provide_session():
                pass
    finally:
        reset_dependency_cache(module_name)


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
    from concurrent.futures import ThreadPoolExecutor

    from vertebra.extensions.sqlspec import storage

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


async def test_connection_context_tenant_lease_acquire_release_and_errors(mode: Literal["sync", "async"]) -> None:
    """Connection contexts acquire/release tenant leases and surface acquire/release errors."""
    events: list[str] = []

    class _TenantLease:
        def __init__(self, *, fail_acquire: bool = False, fail_release: bool = False) -> None:
            self._fail_acquire = fail_acquire
            self._fail_release = fail_release

        def acquire(self) -> Any:
            events.append("acquire")
            if self._fail_acquire:
                raise RuntimeError("lease acquire failed")
            if mode == "async":

                async def _acq() -> object:
                    return object()

                return _acq()
            return object()

        def release(self, **kwargs: Any) -> Any:
            events.append(f"release:{kwargs['exc_type'] is not None}")
            if self._fail_release:
                if mode == "async":

                    async def _fail() -> None:
                        raise RuntimeError("lease release failed")

                    return _fail()
                raise RuntimeError("lease release failed")
            if mode == "async":

                async def _ok() -> None:
                    return None

                return _ok()
            return None

    class _LeaseConfig:
        connection_instance: Any = None
        share_pool: bool = False
        driver_features: dict[str, Any] = {}

        def __init__(self, lease: _TenantLease) -> None:
            self._lease = lease
            self._initialized_conns = InitializedConnections()

        def _create_tenant_lease(self) -> _TenantLease:
            return self._lease

    ctx_cls: Any = _AdapterSyncConnectionContext if mode == "sync" else _AdapterAsyncConnectionContext

    ok_ctx = ctx_cls(_LeaseConfig(_TenantLease()))
    async with enter_context(mode, ok_ctx) as conn:
        assert conn is not None
    assert events == ["acquire", "release:False"]

    fail_acq_ctx = ctx_cls(_LeaseConfig(_TenantLease(fail_acquire=True)))
    with pytest.raises(RuntimeError, match="lease acquire failed"):
        async with enter_context(mode, fail_acq_ctx):
            pass
    assert fail_acq_ctx._tenant_lease is None

    fail_rel_ctx = ctx_cls(_LeaseConfig(_TenantLease(fail_release=True)))
    with pytest.raises(RuntimeError, match="lease release failed"):
        async with enter_context(mode, fail_rel_ctx):
            pass


async def test_connection_context_pool_lease_and_exit_error(mode: Literal["sync", "async"]) -> None:
    """Connection contexts support pools exposing lease() and propagate context exit failures."""
    released: list[bool] = []

    class _LeaseCM:
        def __init__(self, *, fail_exit: bool = False) -> None:
            self._fail_exit = fail_exit

        def __enter__(self) -> str:
            return "leased-conn"

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            released.append(exc_type is not None)
            if self._fail_exit:
                raise RuntimeError("ctx exit failed")

        async def __aenter__(self) -> str:
            return "leased-conn"

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            released.append(exc_type is not None)
            if self._fail_exit:
                raise RuntimeError("ctx exit failed")

    class _LeasePool:
        def __init__(self, *, fail_exit: bool = False) -> None:
            self._fail_exit = fail_exit

        def lease(self) -> _LeaseCM:
            return _LeaseCM(fail_exit=self._fail_exit)

    class _PoolConfig:
        connection_instance: Any = None
        share_pool: bool = True
        driver_features: dict[str, Any] = {}

        def __init__(self, pool: _LeasePool) -> None:
            self._pool = pool
            self._initialized_conns = InitializedConnections()

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            if mode == "async":

                async def _provide() -> _LeasePool:
                    return self._pool

                return _provide()
            return self._pool

    ctx_cls: Any = _AdapterSyncConnectionContext if mode == "sync" else _AdapterAsyncConnectionContext

    async with enter_context(mode, ctx_cls(_PoolConfig(_LeasePool()))) as conn:
        assert conn == "leased-conn"
    assert released == [False]

    with pytest.raises(RuntimeError, match="ctx exit failed"):
        async with enter_context(mode, ctx_cls(_PoolConfig(_LeasePool(fail_exit=True)))):
            pass


async def test_connection_context_on_acquire_replacement_and_callable_in_transaction(
    mode: Literal["sync", "async"],
) -> None:
    """on_connection_create can replace the connection and callable in_transaction triggers rollback."""
    rolled_back: list[bool] = []

    class _CallableTxConn:
        def in_transaction(self) -> bool:
            return True

        def rollback(self) -> Any:
            rolled_back.append(True)
            if mode == "async":

                async def _rb() -> None:
                    return None

                return _rb()
            return None

    replacement = _CallableTxConn()

    def _sync_hook(_conn: Any) -> _CallableTxConn:
        return replacement

    async def _async_hook(_conn: Any) -> _CallableTxConn:
        return replacement

    class _HookConfig:
        connection_instance: Any = None
        share_pool: bool = False

        def __init__(self) -> None:
            self.driver_features: dict[str, Any] = {
                "on_connection_create": _sync_hook if mode == "sync" else _async_hook
            }
            self._initialized_conns = InitializedConnections()

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            raw = object()
            if mode == "async":

                async def _provide() -> object:
                    return raw

                return _provide()
            return raw

    ctx_cls: Any = _AdapterSyncConnectionContext if mode == "sync" else _AdapterAsyncConnectionContext
    with pytest.raises(ValueError, match="body boom"):
        async with enter_context(mode, ctx_cls(_HookConfig())) as conn:
            assert conn is replacement
            raise ValueError("body boom")
    assert rolled_back == [True]


async def test_connection_context_enter_failure_cleanup_unshared_and_close_errors(
    mode: Literal["sync", "async"],
) -> None:
    """Enter failure closes unshared connections, clears connection_instance, and attaches cleanup notes."""
    closed: list[str] = []

    class _UnsharedConn:
        in_transaction: bool = True

        def __init__(self, *, fail_rollback: bool = False, fail_close: bool = False) -> None:
            self._fail_rollback = fail_rollback
            self._fail_close = fail_close

        def rollback(self) -> Any:
            if self._fail_rollback:
                if mode == "async":

                    async def _rb_fail() -> None:
                        raise RuntimeError("rollback boom")

                    return _rb_fail()
                raise RuntimeError("rollback boom")
            if mode == "async":

                async def _rb_ok() -> None:
                    return None

                return _rb_ok()
            return None

        def close(self) -> Any:
            closed.append("closed")
            if self._fail_close:
                if mode == "async":

                    async def _close_fail() -> None:
                        raise RuntimeError("close boom")

                    return _close_fail()
                raise RuntimeError("close boom")
            if mode == "async":

                async def _close_ok() -> None:
                    return None

                return _close_ok()
            return None

    def _failing_hook(_conn: Any) -> Any:
        raise ValueError("hook boom")

    class _UnsharedConfig:
        share_pool: bool = False

        def __init__(self, conn: _UnsharedConn) -> None:
            self._conn = conn
            self.connection_instance: Any = None
            self.driver_features: dict[str, Any] = {"on_connection_create": _failing_hook}
            self._initialized_conns = InitializedConnections()

        def _create_tenant_lease(self) -> None:
            return None

        def provide_pool(self) -> Any:
            self.connection_instance = self._conn
            if mode == "async":

                async def _provide() -> _UnsharedConn:
                    return self._conn

                return _provide()
            return self._conn

    ctx_cls: Any = _AdapterSyncConnectionContext if mode == "sync" else _AdapterAsyncConnectionContext

    cfg_ok = _UnsharedConfig(_UnsharedConn())
    with pytest.raises(ValueError, match="hook boom"):
        async with enter_context(mode, ctx_cls(cfg_ok)):
            pass
    assert closed == ["closed"]
    assert cfg_ok.connection_instance is None

    cfg_err = _UnsharedConfig(_UnsharedConn(fail_rollback=True, fail_close=True))
    with pytest.raises(ValueError, match="hook boom") as exc_info:
        async with enter_context(mode, ctx_cls(cfg_err)):
            pass
    notes = getattr(exc_info.value, "__notes__", [])
    assert any("close failed" in note for note in notes)
    assert cfg_err.connection_instance is None


async def test_session_context_enter_cleanup_stream_close_and_conn_exit_errors(
    mode: Literal["sync", "async"],
) -> None:
    """Session contexts attach enter-cleanup notes and propagate stream-close and connection-exit errors."""

    class _FailingConnCtx:
        _tenant_lease: Any = None
        _conn_ctx: Any = None
        _acquired_pool: Any = None

        def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
            self._config = config

        def __enter__(self) -> object:
            return object()

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            if self._config.fail_conn_exit:
                raise RuntimeError("conn exit boom")

        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            if self._config.fail_conn_exit:
                raise RuntimeError("conn exit boom")

    class _DummyDriver:
        in_transaction: bool = False

        def __init__(
            self,
            conn: Any,
            *,
            fail_streams: bool = False,
            fail_mark_closed: bool = False,
            **kwargs: Any,
        ) -> None:
            self.connection = conn
            self._fail_streams = fail_streams
            self._fail_mark_closed = fail_mark_closed
            self.closed = False

        def _close_open_streams(self, *, error: bool = False) -> Any:
            if self._fail_streams:
                if mode == "async":

                    async def _fail() -> None:
                        raise RuntimeError("stream close boom")

                    return _fail()
                raise RuntimeError("stream close boom")
            return None

        def _mark_closed(self) -> None:
            self.closed = True
            if self._fail_mark_closed:
                raise RuntimeError("mark closed boom")

    class _SessionConfig:
        statement_config: Any = None
        driver_features: dict[str, Any] = {}
        share_pool: bool = False
        _pool_is_shared: bool = False

        def __init__(
            self,
            *,
            fail_prepare: bool = False,
            fail_streams: bool = False,
            fail_conn_exit: bool = False,
            fail_mark_closed: bool = False,
        ) -> None:
            self.fail_prepare = fail_prepare
            self.fail_streams = fail_streams
            self.fail_conn_exit = fail_conn_exit
            self.fail_mark_closed = fail_mark_closed

        def driver_type(self, conn: Any, **kwargs: Any) -> _DummyDriver:
            return _DummyDriver(
                conn,
                fail_streams=self.fail_streams,
                fail_mark_closed=self.fail_mark_closed,
                **kwargs,
            )

        def _prepare_driver(self, driver: _DummyDriver) -> _DummyDriver:
            if self.fail_prepare:
                raise ValueError("prepare boom")
            return driver

    class _SyncTestSessionCtx(_AdapterSyncSessionContext[Any]):
        _connection_context_type = cast("type[_AdapterSyncConnectionContext[Any]]", _FailingConnCtx)

    class _AsyncTestSessionCtx(_AdapterAsyncSessionContext[Any]):
        _connection_context_type = cast("type[_AdapterAsyncConnectionContext[Any]]", _FailingConnCtx)

    session_ctx_cls: Any = _SyncTestSessionCtx if mode == "sync" else _AsyncTestSessionCtx

    with pytest.raises(ValueError, match="prepare boom") as exc_info:
        async with enter_context(
            mode,
            session_ctx_cls(_SessionConfig(fail_prepare=True, fail_conn_exit=True, fail_mark_closed=True)),
        ):
            pass
    assert any("enter cleanup failed" in note for note in getattr(exc_info.value, "__notes__", []))

    with pytest.raises(RuntimeError, match="stream close boom"):
        async with enter_context(mode, session_ctx_cls(_SessionConfig(fail_streams=True))):
            pass

    with pytest.raises(RuntimeError, match="conn exit boom"):
        async with enter_context(mode, session_ctx_cls(_SessionConfig(fail_conn_exit=True))):
            pass


def test_resolve_native_driver_config_url_broker_and_missing_cls() -> None:
    """_resolve_adapter_driver_config handles build_connection_config, from_url, dsn fallback, broker, and TypeError."""

    class _BrokerStruct(msgspec.Struct):
        dsn: str = ""
        pool_size: int = 4
        broker: str | None = None

        @classmethod
        def from_url(cls, url: str) -> "_BrokerStruct":
            return cls(dsn=f"parsed:{url}")

    class _DsnOnlyStruct(msgspec.Struct):
        dsn: str = ""
        broker: str | None = None

    class _BuildAdapter:
        _config_cls = _BrokerStruct

        @staticmethod
        def build_connection_config(url: str | None, _unused: Any, extra: dict[str, Any]) -> _BrokerStruct:
            return _BrokerStruct(dsn=url or str(extra.get("dsn", "")), **extra)

    resolved_url = _AdapterLifecycleMixin._resolve_adapter_driver_config(
        _BuildAdapter(),
        "postgres://db/app",
        connection_config=None,
        broker="broker-a",
        kwargs={"pool_size": 8},
    )
    assert resolved_url == _BrokerStruct(dsn="postgres://db/app", pool_size=8, broker="broker-a")

    resolved_no_url = _AdapterLifecycleMixin._resolve_adapter_driver_config(
        _BuildAdapter(),
        None,
        connection_config={"dsn": "postgres://db/other"},
        broker="broker-b",
        kwargs={},
    )
    assert resolved_no_url == _BrokerStruct(dsn="postgres://db/other", broker="broker-b")

    class _FromUrlAdapter:
        _config_cls = _BrokerStruct

    resolved_str = _AdapterLifecycleMixin._resolve_adapter_driver_config(
        _FromUrlAdapter(),
        "sqlite:///tmp/a.db",
        connection_config=None,
        broker="broker-c",
        kwargs={},
    )
    assert resolved_str == _BrokerStruct(dsn="sqlite:///tmp/a.db", broker="broker-c")

    resolved_from_url = _AdapterLifecycleMixin._resolve_adapter_driver_config(
        _FromUrlAdapter(),
        None,
        connection_config={"url": "postgres://host/db"},
        broker="broker-d",
        kwargs={"pool_size": 12},
    )
    assert resolved_from_url == _BrokerStruct(dsn="parsed:postgres://host/db", pool_size=12, broker="broker-d")

    class _DsnOnlyAdapter:
        _config_cls = _DsnOnlyStruct

    resolved_dsn = _AdapterLifecycleMixin._resolve_adapter_driver_config(
        _DsnOnlyAdapter(),
        None,
        connection_config={"url": "postgres://host/dsn-only"},
        broker=None,
        kwargs={},
    )
    assert resolved_dsn == _DsnOnlyStruct(dsn="postgres://host/dsn-only")

    class _MissingConfigAdapter:
        pass

    with pytest.raises(TypeError, match="must define _config_cls or build_connection_config"):
        _AdapterLifecycleMixin._resolve_adapter_driver_config(
            _MissingConfigAdapter(),
            None,
            connection_config=None,
            broker=None,
            kwargs={},
        )


def test_derive_adapter_pool_feature_overrides_broker_and_dsn_fallback() -> None:
    """_derive_adapter_pool merges driver_features_overrides, propagates broker, and preserves dsn/url on non-structs."""

    class _BrokerCfg(msgspec.Struct):
        dsn: str = "sqlite:///:memory:"
        broker: str | None = None

    class _StructAdapter:
        def __init__(
            self,
            driver_config: Any = None,
            *,
            connection_config: dict[str, Any] | None = None,
            bind_key: str = "default",
            broker: Any = None,
            share_pool: bool = False,
            arrow_threshold_rows: int = 1000,
            statement_config: Any = None,
            migration_config: Any = None,
            driver_features: dict[str, Any] | None = None,
            extension_config: dict[str, Any] | None = None,
            observability_config: Any = None,
            **extra: Any,
        ) -> None:
            self.driver_config = driver_config
            self.connection_config = dict(connection_config or {})
            self.bind_key = bind_key
            self.broker = broker
            self.share_pool = share_pool
            self.arrow_threshold_rows = arrow_threshold_rows
            self.statement_config = statement_config
            self.migration_config = migration_config
            self.driver_features = dict(driver_features or {})
            self.extension_config = dict(extension_config or {})
            self.observability_config = observability_config
            self.extra = extra

    base = _StructAdapter(_BrokerCfg(), driver_features={"existing": True})
    derived = _AdapterLifecycleMixin._derive_adapter_pool(
        base,
        {
            "broker": "new-broker",
            "driver_features_overrides": {"added": 1},
        },
    )
    assert derived.driver_config == _BrokerCfg(dsn="sqlite:///:memory:", broker="new-broker")
    assert derived.driver_features == {"existing": True, "added": 1}

    class _DsnHolder:
        __struct_fields__ = ("dsn",)
        dsn = "postgres://fallback/db"

    class _UrlHolder:
        __struct_fields__ = ("url",)
        url = "https://fallback/db"

    derived_dsn = _AdapterLifecycleMixin._derive_adapter_pool(_StructAdapter(_DsnHolder()), {})
    assert derived_dsn.extra["dsn"] == "postgres://fallback/db"

    derived_url = _AdapterLifecycleMixin._derive_adapter_pool(_StructAdapter(_UrlHolder()), {})
    assert derived_url.extra["url"] == "https://fallback/db"


async def test_async_adapter_config_acquire_pool_sync_and_companion_index(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """AsyncAdapterConfig._acquire_pool_sync caches shared pools with finalizers and _build_companion_index falls back."""
    db_path = str(tmp_path / "shared_pool.db")
    cfg = SQLiteAsyncConfig(SQLiteConfig(db_path), share_pool=True)
    try:
        pool_a = cfg._acquire_pool_sync()
        pool_b = cfg._acquire_pool_sync()
        assert pool_a is pool_b
        assert cfg._pool_finalizer is not None
        cfg.connection_instance = None
        pool_c = cfg._acquire_pool_sync()
        assert pool_c is not None
        if pool_c is not pool_a:
            await pool_a.close()
    finally:
        await cfg.close_pool()

    monkeypatch.setitem(sys.modules, "sqlspec.extensions.litestar.store", None)
    idx = _build_companion_index(name="idx_sessions", table="sessions", schema="public", ddl="CREATE INDEX ...")
    assert isinstance(idx, _FallbackCompanionIndex)
    assert idx.name == "idx_sessions"
    assert idx.table == "sessions"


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
    import pyarrow as pa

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
    """Native exception mapping, StatementConfig merge, and Arrow coercion helpers cover all fallback branches."""
    import pyarrow as pa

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

    base_cfg = StatementConfig(dialect="sqlite")
    override_cfg = StatementConfig(dialect="postgres")
    assert BaseSyncDriver._merge_statement_config(base_cfg, override_cfg) is override_cfg
    assert BaseSyncDriver._merge_statement_config(base_cfg) is base_cfg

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
async def test_fused_provide_session_and_custom_context_fallback(mode: Literal["sync", "async"]) -> None:
    """Standard session contexts fuse connection acquisition; custom __enter__ overrides fall back cleanly."""
    cfg_cls = SQLiteSyncConfig if mode == "sync" else SQLiteAsyncConfig
    cfg: Any = cfg_cls(path=":memory:", share_pool=False)
    try:
        session_cm = cfg.provide_session()
        async with enter_context(mode, session_cm) as session:
            assert session_cm._fused is True
            assert session_cm._conn_ctx is None
            assert await settle(mode, session.select_value("SELECT 1")) == 1
    finally:
        await settle(mode, cfg.close())

    entered_custom = False
    if mode == "sync":

        class _CustomSyncConnCtx(_AdapterSyncConnectionContext[Any]):
            def __enter__(self) -> Any:
                nonlocal entered_custom
                entered_custom = True
                return super().__enter__()

        class _CustomSyncSessionCtx(_AdapterSyncSessionContext[Any]):
            _connection_context_type = _CustomSyncConnCtx

        custom_cfg: Any = SQLiteSyncConfig(path=":memory:", share_pool=False)
        custom_cm: Any = _CustomSyncSessionCtx(custom_cfg)
    else:

        class _CustomAsyncConnCtx(_AdapterAsyncConnectionContext[Any]):
            async def __aenter__(self) -> Any:
                nonlocal entered_custom
                entered_custom = True
                return await super().__aenter__()

        class _CustomAsyncSessionCtx(_AdapterAsyncSessionContext[Any]):
            _connection_context_type = _CustomAsyncConnCtx

        custom_cfg = SQLiteAsyncConfig(path=":memory:", share_pool=False)
        custom_cm = _CustomAsyncSessionCtx(custom_cfg)

    try:
        async with enter_context(mode, custom_cm) as session:
            assert custom_cm._fused is False
            assert custom_cm._conn_ctx is not None
            assert entered_custom is True
            assert await settle(mode, session.select_value("SELECT 2")) == 2
    finally:
        await settle(mode, custom_cfg.close())


def test_initialized_connections_lock_free_concurrent_and_recycled_ids() -> None:
    """Lock-free InitializedConnections handles concurrent adds and rejects recycled object addresses."""
    from concurrent.futures import ThreadPoolExecutor

    class _WeakConn:
        pass

    tracker = InitializedConnections()
    conns = [_WeakConn() for _ in range(64)]

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(tracker.add, conns))

    assert len(tracker) == 64
    assert all(conn in tracker for conn in conns)

    ephemeral = _WeakConn()
    tracker.add(ephemeral)
    assert ephemeral in tracker
    del ephemeral
    gc.collect()
    assert len(tracker) == 64


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_no_tx_commit_short_circuit_and_active_session_handle(mode: Literal["sync", "async"]) -> None:
    """commit() skips FFI strictly when in_transaction is False and still runs when True or absent."""
    from vertebra.extensions.sqlspec.native import _ActiveSessionHandle, _resolve_binding
    from vertebra.framework.di import DIContext, DIRegistry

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
    assert commit_calls == ["true", "absent"]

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
    scope = DIContext(DIRegistry())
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
