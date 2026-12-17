"""Engine-parametrized contract tests for Vertebra SQLSpec adapters."""

import subprocess
import sys
from dataclasses import dataclass, field
from importlib import import_module
from typing import TYPE_CHECKING, Any

import pytest
from sqlspec.core import ParameterStyle
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    MigrationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)
from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.adapters import resolve_adapter_name, resolve_extension_store_class

from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    GoogleCloudAuthError,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
)
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path
    from types import ModuleType


class _DummyConnection:
    """Minimal connection double for reconciler context validation."""


class _StubCodeError(Exception):
    """Test error carrying optional DB-API ``errno`` and ``sqlstate`` attributes."""

    def __init__(self, message: str, *, errno: int | None = None, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.errno = errno
        self.sqlstate = sqlstate


class _HttpStatusError(Exception):
    """Test error carrying an HTTP ``status_code`` attribute for BigQuery mapping."""

    def __init__(self, message: str, *, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


class _CodedSpannerError(SpannerError):
    """Test subclass enabling explicit gRPC ``code`` attachment on ``SpannerError``."""


def _make_spanner_error(message: str, code: int | None = None) -> SpannerError:
    """Create a ``SpannerError`` with an optional gRPC numeric status code."""
    if code is None:
        return SpannerError(message)
    exc = _CodedSpannerError(message)
    exc.code = code
    return exc


def _sqlite_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return SQLite native error translation cases."""
    return (
        (RuntimeError("UNIQUE constraint failed: users.email"), UniqueViolationError),
        (RuntimeError("FOREIGN KEY constraint failed"), ForeignKeyViolationError),
        (RuntimeError("NOT NULL constraint failed: users.name"), NotNullViolationError),
        (RuntimeError("CHECK constraint failed: pos"), CheckViolationError),
        (RuntimeError("database is locked (SQLITE_BUSY)"), OperationalError),
        (RuntimeError("SQLITE_INTERRUPT"), OperationCancelledError),
        (RuntimeError("no such table: missing"), SQLParsingError),
    )


def _mysql_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return MySQL native error translation cases."""
    return (
        (_StubCodeError("Duplicate entry", errno=1062), UniqueViolationError),
        (_StubCodeError("Cannot add child row", errno=1452), ForeignKeyViolationError),
        (_StubCodeError("Column cannot be null", errno=1048), NotNullViolationError),
        (_StubCodeError("Check constraint violated", errno=3819), CheckViolationError),
        (_StubCodeError("Deadlock found", errno=1213), DeadlockError),
        (_StubCodeError("Lock wait timeout exceeded", errno=1205), QueryTimeoutError),
        (_StubCodeError("Lost connection", errno=2013), ConnectionTimeoutError),
        (_StubCodeError("Access denied", errno=1045), PermissionDeniedError),
    )


def _mssql_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return MSSQL native error translation cases."""
    return (
        (_StubCodeError("Violation of PRIMARY KEY", errno=2627), UniqueViolationError),
        (_StubCodeError("FOREIGN KEY constraint conflict", errno=547), ForeignKeyViolationError),
        (_StubCodeError("CHECK constraint conflict", errno=547), CheckViolationError),
        (_StubCodeError("Cannot insert NULL", errno=515), NotNullViolationError),
        (_StubCodeError("Snapshot isolation conflict", errno=3960), SerializationConflictError),
        (_StubCodeError("Deadlock victim", errno=1205), DeadlockError),
        (_StubCodeError("Login failed", errno=18456), PermissionDeniedError),
        (_StubCodeError("Timeout", sqlstate="HYT00"), QueryTimeoutError),
        (_StubCodeError("Link failure", sqlstate="08S01"), DatabaseConnectionError),
    )


def _duckdb_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return DuckDB native error translation cases."""
    return (
        (RuntimeError("Constraint Error: Duplicate key violates primary key constraint"), UniqueViolationError),
        (RuntimeError("Catalog Error: Table items does not exist!"), NotFoundError),
        (RuntimeError("Binder Error: Referenced column missing"), SQLParsingError),
        (RuntimeError("TransactionContext Error: Conflict on commit"), SerializationConflictError),
        (RuntimeError("Conversion Error: Could not convert string to INT32"), DataError),
        (RuntimeError("InterruptException: Interrupted"), OperationCancelledError),
    )


def _postgres_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return PostgreSQL native error translation cases."""
    return (
        (_StubCodeError("duplicate key value violates unique constraint", sqlstate="23505"), UniqueViolationError),
        (
            _StubCodeError("insert or update violates foreign key constraint", sqlstate="23503"),
            ForeignKeyViolationError,
        ),
        (_StubCodeError("null value in column violates not-null constraint", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("new row violates check constraint", sqlstate="23514"), CheckViolationError),
        (_StubCodeError("deadlock detected", sqlstate="40P01"), DeadlockError),
        (_StubCodeError("could not serialize access", sqlstate="40001"), SerializationConflictError),
        (_StubCodeError("relation does not exist", sqlstate="42P01"), SQLParsingError),
    )


def _oracle_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Oracle native error translation cases."""
    return (
        (RuntimeError("ORA-00001: unique constraint violated"), UniqueViolationError),
        (RuntimeError("ORA-02291: integrity constraint violated - parent key not found"), ForeignKeyViolationError),
        (RuntimeError("ORA-01400: cannot insert NULL"), NotNullViolationError),
        (RuntimeError("ORA-02290: check constraint violated"), CheckViolationError),
        (RuntimeError("ORA-00060: deadlock detected while waiting for resource"), DeadlockError),
        (RuntimeError("ORA-08177: can't serialize access for this transaction"), SerializationConflictError),
        (RuntimeError("ORA-00942: table or view does not exist"), SQLParsingError),
    )


def _bigquery_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return BigQuery native and HTTP status error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (GoogleCloudAuthError("missing adc"), PermissionDeniedError),
        (BigQueryRowError("bad row"), DataError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("timeout", status_code=408), ConnectionTimeoutError),
        (_HttpStatusError("gateway timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("syntax error", status_code=400), SQLParsingError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (BigQueryError("network connect refused"), DatabaseConnectionError),
    )


def _spanner_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Spanner gRPC and native error translation cases."""
    return (
        (SQLSpecError("already-sqlspec"), None),
        (SpannerAbortedError("transaction aborted"), SerializationConflictError),
        (_make_spanner_error("aborted by lock", 10), SerializationConflictError),
        (_make_spanner_error("already exists row", 6), UniqueViolationError),
        (_make_spanner_error("failed precondition", 9), IntegrityError),
        (_make_spanner_error("row not found", 5), DataError),
        (_make_spanner_error("permission denied", 7), PermissionDeniedError),
        (_make_spanner_error("unauthenticated token", 16), PermissionDeniedError),
        (_make_spanner_error("deadline exceeded", 4), QueryTimeoutError),
        (_make_spanner_error("client cancelled", 1), OperationCancelledError),
        (_make_spanner_error("service unavailable", 14), DatabaseConnectionError),
        (_make_spanner_error("unimplemented feature", 12), DialectNotSupportedError),
        (_make_spanner_error("syntax error near FROM", 3), SQLParsingError),
        (_make_spanner_error("invalid argument type", 3), DataError),
        (_make_spanner_error("unknown internal error"), OperationalError),
    )


def _db2_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return IBM Db2 SQLSTATE, SQLCODE, and native error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (_StubCodeError("duplicate key", sqlstate="23505"), UniqueViolationError),
        (_StubCodeError("foreign key violation", sqlstate="23503"), ForeignKeyViolationError),
        (_StubCodeError("null value", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("check constraint", sqlstate="23513"), CheckViolationError),
        (RuntimeError("SQL0911N reason code 2"), DeadlockError),
        (RuntimeError("SQL0911N reason code 68"), QueryTimeoutError),
        (RuntimeError("SQL0204N undefined object"), NotFoundError),
        (ValueError("plain"), None),
    )


def _sybase_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return SAP ASE / Sybase error number and native error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (_StubCodeError("duplicate index row", errno=2601), UniqueViolationError),
        (_StubCodeError("foreign key conflict", errno=547), ForeignKeyViolationError),
        (_StubCodeError("CHECK constraint conflict", errno=547), CheckViolationError),
        (_StubCodeError("column does not allow nulls", errno=233), NotNullViolationError),
        (_StubCodeError("deadlock victim", errno=1205), DeadlockError),
        (_StubCodeError("lock timeout", errno=1222), QueryTimeoutError),
        (_StubCodeError("table not found", errno=208), NotFoundError),
        (_StubCodeError("login failed", errno=4002), PermissionDeniedError),
        (ValueError("plain"), None),
    )


def _databricks_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Databricks error class, HTTP status, and native error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("PARSE_SYNTAX_ERROR near FROM"), SQLParsingError),
        (RuntimeError("TABLE_OR_VIEW_NOT_FOUND missing_tbl"), NotFoundError),
        (RuntimeError("CONCURRENT_APPEND on delta table"), SerializationConflictError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("gateway timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("syntax error", status_code=400), SQLParsingError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (ValueError("plain"), None),
    )


def _datafusion_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Apache DataFusion native and message error translation cases."""
    return (
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("Table 'missing' does not exist"), NotFoundError),
        (RuntimeError("SQL parser error: expected identifier"), SQLParsingError),
        (RuntimeError("Arrow error: cannot cast utf8 to int64"), DataError),
        (RuntimeError("table already exists"), UniqueViolationError),
        (ValueError("plain"), None),
    )


@dataclass(frozen=True, slots=True)
class ADKStoreContract:
    """Declarative ADK store class names resolved through sync and async configs."""

    sync_session: str
    async_session: str
    sync_memory: str
    async_memory: str
    sync_artifact: str
    async_artifact: str
    extra_sync_config: str | None = None
    extra_async_config: str | None = None


@dataclass(frozen=True, slots=True)
class ReconcileVariantExpectation:
    """Declarative expectations for one events/Litestar store reconcile hook variant."""

    config_class: str | None = None
    extension_config: "Mapping[str, Any]" = field(default_factory=dict)
    expected_events_schema: str | None = None
    expected_events_table: str | None = None
    expected_litestar_schema: str | None = None
    expected_litestar_table: str | None = None
    events_create_substrings: tuple[str, ...] = ()
    litestar_create_substrings: tuple[str, ...] = ()
    events_drop_substrings: tuple[str, ...] = ("DROP TABLE IF EXISTS",)
    litestar_drop_substrings: tuple[str, ...] = ("DROP TABLE IF EXISTS",)
    expected_drop_count: int | None = None
    ordered_drop_index_first: bool = False
    expected_events_drops: tuple[str, ...] = ()
    expected_litestar_drops: tuple[str, ...] = ()
    events_companion_statement_substrings: tuple[str, ...] | None = ()
    events_companion_index_count: int | None = None
    events_companion_ddl_substrings: tuple[str, ...] = ()
    events_companion_ddl_forbidden: tuple[str, ...] = ()
    litestar_companion_index_count: int = 1
    litestar_companion_name: str | None = None
    litestar_companion_ddl_substrings: tuple[str, ...] = ()
    litestar_companion_ddl_forbidden: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class AdapterContractCase:
    """Declarative per-engine contract specification shared across SQLSpec adapter tests."""

    engine: str
    prefix: str
    adapter_name: str
    dialect: str
    wrong_adapter_engine: str
    sync_config_kwargs: "Mapping[str, Any]"
    async_config_kwargs: "Mapping[str, Any]"
    exception_cases_factory: "Callable[[], tuple[tuple[BaseException, type[Exception] | None], ...]]"
    adk_stores: ADKStoreContract
    reconcile_variants: tuple[ReconcileVariantExpectation, ...]
    reconcile_module_hooks: tuple[str, ...] = ("reconcile", "downgrade", "down")
    events_reconcile_hooks: tuple[str, ...] = (
        "get_schema_targets",
        "companion_index_statement",
        "downgrade_drops",
    )
    litestar_reconcile_hooks: tuple[str, ...] = (
        "get_schema_targets",
        "get_companion_indexes",
        "downgrade_drops",
    )
    extra_lazy_exports: tuple[tuple[str, str], ...] = ()
    optional_package_override: str | None = None

    @property
    def module_path(self) -> str:
        """Return the adapter package import path."""
        return f"vertebra.extensions.sqlspec.adapters.{self.engine}"

    @property
    def optional_package(self) -> str:
        """Return the optional native driver extension module name for this engine."""
        return self.optional_package_override or f"vertebra._{self.engine}"

    @property
    def migration_spec(self) -> str:
        """Return the ``add_extension_migrations`` target specification string."""
        return f"vertebra.extensions.sqlspec:adapters/{self.engine}"

    @property
    def lazy_exports(self) -> tuple[tuple[str, str], ...]:
        """Return standard and engine-specific ``(symbol_name, submodule)`` lazy export pairs."""
        prefix = self.prefix
        standard = (
            (f"{prefix}SyncConfig", "config"),
            (f"{prefix}AsyncConfig", "config"),
            (f"{prefix}SyncDriver", "driver"),
            (f"{prefix}AsyncDriver", "driver"),
            (f"{prefix}SyncDataDictionary", "data_dictionary"),
            (f"{prefix}AsyncDataDictionary", "data_dictionary"),
            (f"{prefix}SyncConnectionContext", "_typing"),
            (f"{prefix}AsyncConnectionContext", "_typing"),
            (f"{prefix}SyncSessionContext", "_typing"),
            (f"{prefix}AsyncSessionContext", "_typing"),
            (f"{prefix}ConnectionParams", "_typing"),
            (f"{prefix}PoolParams", "_typing"),
            (f"{prefix}DriverFeatures", "_typing"),
            (f"{prefix}SyncADKStore", "adk"),
            (f"{prefix}AsyncADKStore", "adk"),
            (f"{prefix}SyncADKMemoryStore", "adk"),
            (f"{prefix}AsyncADKMemoryStore", "adk"),
            (f"{prefix}SyncADKArtifactStore", "adk"),
            (f"{prefix}AsyncADKArtifactStore", "adk"),
            (f"{prefix}EventQueueStore", "events"),
            (f"{prefix}LitestarStore", "litestar"),
        )
        return standard + self.extra_lazy_exports

    def ensure_available(self) -> None:
        """Skip with a dependency reason when the engine's optional wheel is absent."""
        pytest.importorskip(
            self.optional_package,
            reason=f"optional extension {self.optional_package!r} is required for {self.engine} adapter contracts",
        )

    def load_symbol(self, submodule: str, name: str) -> Any:
        """Import and return ``name`` from ``<module_path>.<submodule>``."""
        return getattr(import_module(f"{self.module_path}.{submodule}"), name)

    def make_sync_config(self, config_class: str | None = None, **overrides: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", config_class or f"{self.prefix}SyncConfig")
        return config_cls(**{**self.sync_config_kwargs, **overrides})

    def make_async_config(self, config_class: str | None = None, **overrides: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", config_class or f"{self.prefix}AsyncConfig")
        return config_cls(**{**self.async_config_kwargs, **overrides})

    def make_sync_driver(self, connection: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}SyncDriver")
        return driver_cls(connection)

    def make_async_driver(self, connection: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}AsyncDriver")
        return driver_cls(connection)

    def load_reconcile_module(self) -> "ModuleType":
        """Import and return the engine's ``reconcile`` module."""
        return import_module(f"{self.module_path}.reconcile")

    def load_exception_mapper(self) -> "Callable[[BaseException], Exception | None]":
        """Import and return the engine's native exception mapper."""
        mapper: Callable[[BaseException], Exception | None] = self.load_symbol(
            "core",
            f"map_{self.engine}_exception",
        )
        return mapper


def _postgres_or_oracle_reconcile_variants(
    *,
    events_ddl_substrings: tuple[str, ...],
    litestar_ddl_substrings: tuple[str, ...],
    ddl_forbidden: tuple[str, ...] = (),
) -> tuple[ReconcileVariantExpectation, ...]:
    """Build bare and schema-qualified reconcile expectations shared by Postgres and Oracle."""
    return (
        ReconcileVariantExpectation(
            extension_config={
                "events": {"queue_table": "sqlspec_event_queue"},
                "litestar": {"session_table": "litestar_session"},
            },
            expected_events_schema=None,
            expected_events_table="sqlspec_event_queue",
            expected_litestar_schema=None,
            expected_litestar_table="litestar_session",
            expected_drop_count=2,
            ordered_drop_index_first=True,
            events_drop_substrings=("DROP INDEX", "DROP TABLE"),
            litestar_drop_substrings=("DROP INDEX", "DROP TABLE"),
            events_companion_index_count=1,
            events_companion_ddl_substrings=events_ddl_substrings,
            events_companion_ddl_forbidden=ddl_forbidden,
            litestar_companion_index_count=1,
            litestar_companion_ddl_substrings=litestar_ddl_substrings,
            litestar_companion_ddl_forbidden=ddl_forbidden,
        ),
        ReconcileVariantExpectation(
            extension_config={
                "events": {"queue_table": "app_schema.event_q"},
                "litestar": {"session_table": "app_schema.sess_tbl"},
            },
            expected_events_schema="app_schema",
            expected_events_table="event_q",
            expected_litestar_schema="app_schema",
            expected_litestar_table="sess_tbl",
            expected_drop_count=2,
            ordered_drop_index_first=True,
            events_drop_substrings=("DROP INDEX", "DROP TABLE"),
            litestar_drop_substrings=("DROP INDEX", "DROP TABLE"),
            events_companion_index_count=1,
            events_companion_ddl_substrings=events_ddl_substrings,
            events_companion_ddl_forbidden=ddl_forbidden,
            litestar_companion_index_count=1,
            litestar_companion_ddl_substrings=litestar_ddl_substrings,
            litestar_companion_ddl_forbidden=ddl_forbidden,
        ),
    )


ENGINE_CASES: dict[str, AdapterContractCase] = {
    "sqlite": AdapterContractCase(
        engine="sqlite",
        prefix="SQLite",
        adapter_name="vertebra_sqlite",
        dialect="sqlite",
        wrong_adapter_engine="mysql",
        sync_config_kwargs={"database": ":memory:"},
        async_config_kwargs={"database": ":memory:"},
        exception_cases_factory=_sqlite_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="SQLiteSyncADKStore",
            async_session="SQLiteAsyncADKStore",
            sync_memory="SQLiteSyncADKMemoryStore",
            async_memory="SQLiteAsyncADKMemoryStore",
            sync_artifact="SQLiteSyncADKArtifactStore",
            async_artifact="SQLiteAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                litestar_companion_ddl_substrings=("WHERE expires_at IS NOT NULL",),
            ),
        ),
    ),
    "mysql": AdapterContractCase(
        engine="mysql",
        prefix="MySQL",
        adapter_name="vertebra_mysql",
        dialect="mysql",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "mysql://user:pw@127.0.0.1:3306/appdb"},
        async_config_kwargs={"url": "mysql://user:pw@127.0.0.1:3306/appdb"},
        exception_cases_factory=_mysql_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="MySQLSyncADKStore",
            async_session="MySQLAsyncADKStore",
            sync_memory="MySQLSyncADKMemoryStore",
            async_memory="MySQLAsyncADKMemoryStore",
            sync_artifact="MySQLSyncADKArtifactStore",
            async_artifact="MySQLAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"table_options": "ROW_FORMAT=DYNAMIC", "index_options": "USING BTREE"},
                    "events": {"queue_table": "app.vtb_events", "table_options": "ENGINE=InnoDB"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                events_create_substrings=("ENGINE=InnoDB",),
                events_companion_statement_substrings=(
                    "ALTER TABLE app.vtb_events ADD INDEX idx_app_vtb_events_channel_status",
                ),
                litestar_companion_ddl_substrings=(
                    "CREATE INDEX idx_litestar_session_expires_at ON litestar_session (expires_at) USING BTREE",
                ),
            ),
        ),
    ),
    "mssql": AdapterContractCase(
        engine="mssql",
        prefix="MSSQL",
        adapter_name="vertebra_mssql",
        dialect="tsql",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "mssql://sa:Passw0rd@127.0.0.1:1433/appdb"},
        async_config_kwargs={"url": "mssql://sa:Passw0rd@127.0.0.1:1433/appdb"},
        exception_cases_factory=_mssql_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="MSSQLSyncADKStore",
            async_session="MSSQLAsyncADKStore",
            sync_memory="MSSQLSyncADKMemoryStore",
            async_memory="MSSQLAsyncADKMemoryStore",
            sync_artifact="MSSQLSyncADKArtifactStore",
            async_artifact="MSSQLAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                expected_litestar_schema="app",
                expected_litestar_table="vtb_sessions",
                events_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                litestar_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                events_companion_statement_substrings=(
                    "IF NOT EXISTS (SELECT 1 FROM sys.indexes",
                    "CREATE INDEX idx_app_vtb_events_channel_status",
                ),
                litestar_companion_name="IX_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=(
                    "IF NOT EXISTS (SELECT 1 FROM sys.indexes",
                    "WHERE expires_at IS NOT NULL",
                ),
            ),
        ),
    ),
    "duckdb": AdapterContractCase(
        engine="duckdb",
        prefix="DuckDB",
        adapter_name="vertebra_duckdb",
        dialect="duckdb",
        wrong_adapter_engine="mysql",
        sync_config_kwargs={"database": ":memory:contract_sync"},
        async_config_kwargs={"database": ":memory:contract_async"},
        exception_cases_factory=_duckdb_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="DuckDBSyncADKStore",
            async_session="DuckDBAsyncADKStore",
            sync_memory="DuckDBSyncADKMemoryStore",
            async_memory="DuckDBAsyncADKMemoryStore",
            sync_artifact="DuckDBSyncADKArtifactStore",
            async_artifact="DuckDBAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                litestar_companion_name="idx_litestar_session_expires_at",
            ),
        ),
    ),
    "postgres": AdapterContractCase(
        engine="postgres",
        prefix="Postgres",
        adapter_name="vertebra_postgres",
        dialect="postgres",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"dsn": "postgresql://user:pw@127.0.0.1:5432/appdb"},
        async_config_kwargs={"dsn": "postgresql://user:pw@127.0.0.1:5432/appdb"},
        exception_cases_factory=_postgres_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="PostgresSyncADKStore",
            async_session="PostgresAsyncADKStore",
            sync_memory="PostgresSyncADKMemoryStore",
            async_memory="PostgresAsyncADKMemoryStore",
            sync_artifact="PostgresSyncADKArtifactStore",
            async_artifact="PostgresAsyncADKArtifactStore",
        ),
        events_reconcile_hooks=(
            "get_schema_targets",
            "get_companion_indexes",
            "companion_index_statement",
            "downgrade_drops",
        ),
        reconcile_variants=_postgres_or_oracle_reconcile_variants(
            events_ddl_substrings=("WHERE status = 'pending'",),
            litestar_ddl_substrings=("WHERE expires_at IS NOT NULL",),
        ),
    ),
    "oracle": AdapterContractCase(
        engine="oracle",
        prefix="Oracle",
        adapter_name="vertebra_oracle",
        dialect="oracle",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"dsn": "oracle://user:pw@127.0.0.1:1521/FREEPDB1"},
        async_config_kwargs={"dsn": "oracle://user:pw@127.0.0.1:1521/FREEPDB1"},
        exception_cases_factory=_oracle_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="OracleSyncADKStore",
            async_session="OracleAsyncADKStore",
            sync_memory="OracleSyncADKMemoryStore",
            async_memory="OracleAsyncADKMemoryStore",
            sync_artifact="OracleSyncADKArtifactStore",
            async_artifact="OracleAsyncADKArtifactStore",
        ),
        events_reconcile_hooks=(
            "get_schema_targets",
            "get_companion_indexes",
            "companion_index_statement",
            "downgrade_drops",
        ),
        reconcile_variants=_postgres_or_oracle_reconcile_variants(
            events_ddl_substrings=("SQLCODE NOT IN (-955, -1408)",),
            litestar_ddl_substrings=("SQLCODE NOT IN (-955, -1408)",),
            ddl_forbidden=("IF NOT EXISTS",),
        ),
    ),
    "bigquery": AdapterContractCase(
        engine="bigquery",
        prefix="BigQuery",
        adapter_name="vertebra_bigquery",
        dialect="bigquery",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"project_id": "proj-test", "dataset_id": "ds_test"},
        async_config_kwargs={"project_id": "proj-async", "dataset_id": "ds_async"},
        exception_cases_factory=_bigquery_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="BigQuerySyncADKStore",
            async_session="BigQueryAsyncADKStore",
            sync_memory="BigQuerySyncADKMemoryStore",
            async_memory="BigQueryAsyncADKMemoryStore",
            sync_artifact="BigQuerySyncADKArtifactStore",
            async_artifact="BigQueryAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "vtb_sessions", "partition_expiration_days": 7},
                    "events": {"queue_table": "vtb_events", "require_partition_filter": True},
                },
                expected_events_schema="ds_test",
                expected_litestar_schema="ds_test",
                events_create_substrings=(
                    "CREATE TABLE IF NOT EXISTS `proj-test`.`ds_test`.",
                    "CLUSTER BY ",
                    "PARTITION BY DATE(",
                ),
                litestar_create_substrings=(
                    "CREATE TABLE IF NOT EXISTS `proj-test`.`ds_test`.",
                    "CLUSTER BY ",
                    "PARTITION BY DATE(",
                ),
                expected_drop_count=1,
                events_drop_substrings=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.",),
                litestar_drop_substrings=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.",),
                events_companion_statement_substrings=None,
                litestar_companion_index_count=0,
            ),
        ),
        extra_lazy_exports=(("BigQueryConnection", "core"),),
    ),
    "spanner": AdapterContractCase(
        engine="spanner",
        prefix="Spanner",
        adapter_name="vertebra_spanner",
        dialect="spanner",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"project_id": "proj-spanner", "instance_id": "inst-spanner", "database_id": "db-spanner"},
        async_config_kwargs={"project_id": "proj-async", "instance_id": "inst-async", "database_id": "db-async"},
        exception_cases_factory=_spanner_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="SpannerSyncADKStore",
            async_session="SpannerAsyncADKStore",
            sync_memory="SpannerSyncADKMemoryStore",
            async_memory="SpannerAsyncADKMemoryStore",
            sync_artifact="SpannerSyncADKArtifactStore",
            async_artifact="SpannerAsyncADKArtifactStore",
            extra_sync_config="SpangresSyncConfig",
            extra_async_config="SpangresAsyncConfig",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "vtb_sessions"},
                    "events": {"queue_table": "vtb_events"},
                },
                expected_events_table="vtb_events",
                expected_litestar_table="vtb_sessions",
                events_create_substrings=("ROW DELETION POLICY",),
                litestar_create_substrings=("ROW DELETION POLICY",),
                expected_drop_count=2,
                ordered_drop_index_first=True,
                expected_events_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
                    "DROP TABLE IF EXISTS vtb_events",
                ),
                expected_litestar_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
                    "DROP TABLE IF EXISTS vtb_sessions",
                ),
                events_companion_statement_substrings=("STORING (",),
                litestar_companion_name="idx_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("CREATE NULL_FILTERED INDEX IF NOT EXISTS",),
            ),
            ReconcileVariantExpectation(
                config_class="SpangresSyncConfig",
                extension_config={
                    "litestar": {"session_table": "vtb_sessions"},
                    "events": {"queue_table": "vtb_events"},
                },
                expected_events_table="vtb_events",
                expected_litestar_table="vtb_sessions",
                events_create_substrings=("TTL INTERVAL",),
                litestar_create_substrings=("TTL INTERVAL",),
                expected_drop_count=2,
                ordered_drop_index_first=True,
                expected_events_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
                    "DROP TABLE IF EXISTS vtb_events",
                ),
                expected_litestar_drops=(
                    "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
                    "DROP TABLE IF EXISTS vtb_sessions",
                ),
                events_companion_statement_substrings=("INCLUDE (",),
                litestar_companion_name="idx_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("WHERE expires_at IS NOT NULL",),
            ),
        ),
        extra_lazy_exports=(
            ("SpangresSyncConfig", "config"),
            ("SpangresAsyncConfig", "config"),
            ("SpannerConnection", "core"),
            ("SpannerConnectionBatch", "core"),
        ),
    ),
    "db2": AdapterContractCase(
        engine="db2",
        prefix="DB2",
        adapter_name="vertebra_db2",
        dialect="db2",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "db2://db2inst1:pw@127.0.0.1:50000/appdb"},
        async_config_kwargs={"url": "db2://db2inst1:pw@127.0.0.1:50000/appdb"},
        exception_cases_factory=_db2_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="DB2SyncADKStore",
            async_session="DB2AsyncADKStore",
            sync_memory="DB2SyncADKMemoryStore",
            async_memory="DB2AsyncADKMemoryStore",
            sync_artifact="DB2SyncADKArtifactStore",
            async_artifact="DB2AsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="APP",
                expected_events_table="VTB_EVENTS",
                expected_litestar_schema="APP",
                expected_litestar_table="VTB_SESSIONS",
                events_drop_substrings=("BEGIN", "DROP TABLE"),
                litestar_drop_substrings=("BEGIN", "DROP TABLE"),
                litestar_companion_name="IX_VTB_SESSIONS_EXP",
                litestar_companion_ddl_substrings=("CREATE INDEX IX_VTB_SESSIONS_EXP",),
            ),
        ),
    ),
    "sybase": AdapterContractCase(
        engine="sybase",
        prefix="Sybase",
        adapter_name="vertebra_sybase",
        dialect="sybase",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={"url": "sybase://sa:pw@127.0.0.1:5000/appdb"},
        async_config_kwargs={"url": "sybase://sa:pw@127.0.0.1:5000/appdb"},
        exception_cases_factory=_sybase_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="SybaseSyncADKStore",
            async_session="SybaseAsyncADKStore",
            sync_memory="SybaseSyncADKMemoryStore",
            async_memory="SybaseAsyncADKMemoryStore",
            sync_artifact="SybaseSyncADKArtifactStore",
            async_artifact="SybaseAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                extension_config={
                    "litestar": {"session_table": "app.vtb_sessions"},
                    "events": {"queue_table": "app.vtb_events"},
                },
                expected_events_schema="app",
                expected_events_table="vtb_events",
                expected_litestar_schema="app",
                expected_litestar_table="vtb_sessions",
                events_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                litestar_drop_substrings=("IF OBJECT_ID", "DROP TABLE"),
                events_companion_statement_substrings=("dbo.sysindexes",),
                litestar_companion_name="IX_vtb_sessions_expires_at",
                litestar_companion_ddl_substrings=("dbo.sysindexes", "CREATE INDEX IX_vtb_sessions_expires_at"),
                litestar_companion_ddl_forbidden=("WHERE expires_at IS NOT NULL",),
            ),
        ),
    ),
    "databricks": AdapterContractCase(
        engine="databricks",
        prefix="Databricks",
        adapter_name="vertebra_databricks",
        dialect="databricks",
        wrong_adapter_engine="sqlite",
        sync_config_kwargs={
            "host": "adb-1.azuredatabricks.net",
            "http_path": "/sql/1.0/warehouses/abc123",
            "token": "dapi-test",
        },
        async_config_kwargs={
            "host": "adb-1.azuredatabricks.net",
            "http_path": "/sql/1.0/warehouses/abc123",
            "token": "dapi-test",
        },
        exception_cases_factory=_databricks_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="DatabricksSyncADKStore",
            async_session="DatabricksAsyncADKStore",
            sync_memory="DatabricksSyncADKMemoryStore",
            async_memory="DatabricksAsyncADKMemoryStore",
            sync_artifact="DatabricksSyncADKArtifactStore",
            async_artifact="DatabricksAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                expected_drop_count=1,
                events_companion_statement_substrings=None,
                events_companion_index_count=0,
                litestar_companion_index_count=0,
            ),
        ),
    ),
    "datafusion": AdapterContractCase(
        engine="datafusion",
        prefix="DataFusion",
        adapter_name="vertebra_datafusion",
        dialect="datafusion",
        wrong_adapter_engine="sqlite",
        optional_package_override="datafusion",
        sync_config_kwargs={},
        async_config_kwargs={},
        exception_cases_factory=_datafusion_exception_cases,
        adk_stores=ADKStoreContract(
            sync_session="DataFusionSyncADKStore",
            async_session="DataFusionAsyncADKStore",
            sync_memory="DataFusionSyncADKMemoryStore",
            async_memory="DataFusionAsyncADKMemoryStore",
            sync_artifact="DataFusionSyncADKArtifactStore",
            async_artifact="DataFusionAsyncADKArtifactStore",
        ),
        reconcile_variants=(
            ReconcileVariantExpectation(
                expected_drop_count=1,
                events_companion_statement_substrings=None,
                events_companion_index_count=0,
                litestar_companion_index_count=0,
            ),
        ),
    ),
}

ENGINES: tuple[str, ...] = tuple(ENGINE_CASES)


def _get_case(engine: str) -> AdapterContractCase:
    """Resolve an engine contract case after ensuring its optional wheel is installed."""
    case = ENGINE_CASES[engine]
    case.ensure_available()
    return case


@pytest.mark.parametrize(
    ("engine", "dialect", "style"),
    [
        ("mysql", "mysql", ParameterStyle.QMARK),
        ("mssql", "tsql", ParameterStyle.QMARK),
        ("bigquery", "bigquery", ParameterStyle.NAMED_AT),
        ("db2", "db2", ParameterStyle.QMARK),
        ("sybase", "sybase", ParameterStyle.QMARK),
        ("databricks", "databricks", ParameterStyle.QMARK),
        ("datafusion", "postgres", ParameterStyle.NUMERIC),
    ],
)
def test_adapter_statement_config_isolates_codecs(engine: str, dialect: str, style: ParameterStyle) -> None:
    """A driver can customize its codecs without mutating the next driver's defaults."""
    core = import_module(f"vertebra.extensions.sqlspec.adapters.{engine}.core")
    first = core.default_statement_config()
    assert first.dialect == dialect
    assert first.parameter_config.default_execution_parameter_style == style
    assert first.parameter_config.json_serializer is encode_json
    assert first.parameter_config.json_deserializer is decode_json
    custom = core.build_statement_config(json_serializer=repr, json_deserializer=str)
    assert custom.parameter_config.json_serializer is repr
    assert custom.parameter_config.json_deserializer is str
    first.parameter_config.type_coercion_map[bytes] = repr
    first.parameter_config.json_serializer = str
    second = core.default_statement_config()
    assert bytes not in second.parameter_config.type_coercion_map
    assert second.parameter_config.json_serializer is encode_json
    if engine == "bigquery":
        assert core.BIGQUERY_STATEMENT_CONFIG.parameter_config.json_serializer is encode_json
        assert second.parameter_config.allow_mixed_parameter_styles
        assert not second.parameter_config.strict_named_parameters


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_registration_and_lazy_exports(engine: str) -> None:
    """Verify PEP 562 lazy exports, adapter registration, dialect, and core extension store wiring."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    for symbol, submodule in case.lazy_exports:
        defining_mod = import_module(f"{case.module_path}.{submodule}")
        assert getattr(pkg, symbol) is getattr(defining_mod, symbol)
    with pytest.raises(AttributeError):
        _ = pkg.NonExistentAdapterSymbol

    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    for cfg in (case.make_sync_config(), case.make_async_config()):
        assert resolve_adapter_name(cfg) == case.adapter_name
        assert cfg.dialect == case.dialect
        assert (
            resolve_extension_store_class(
                cfg,
                extension="events",
                store_attr="events_store_class",
                store_suffix="EventQueueStore",
            )
            is events_cls
        )
        assert (
            resolve_extension_store_class(
                cfg,
                extension="litestar",
                store_attr="litestar_store_class",
                store_suffix="Store",
            )
            is litestar_cls
        )


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_adk_store_resolution(engine: str) -> None:
    """Verify sync and async configs resolve ADK session, memory, and artifact store classes."""
    case = _get_case(engine)
    stores = case.adk_stores
    expected_sync = (
        case.load_symbol("adk", stores.sync_session),
        case.load_symbol("adk", stores.sync_memory),
        case.load_symbol("adk", stores.sync_artifact),
    )
    expected_async = (
        case.load_symbol("adk", stores.async_session),
        case.load_symbol("adk", stores.async_memory),
        case.load_symbol("adk", stores.async_artifact),
    )

    config_pairs: list[tuple[Any, tuple[type[Any], type[Any], type[Any]]]] = [
        (case.make_sync_config(), expected_sync),
        (case.make_async_config(), expected_async),
    ]
    if stores.extra_sync_config is not None:
        config_pairs.append((case.make_sync_config(config_class=stores.extra_sync_config), expected_sync))
    if stores.extra_async_config is not None:
        config_pairs.append((case.make_async_config(config_class=stores.extra_async_config), expected_async))

    for cfg, (session_cls, memory_cls, artifact_cls) in config_pairs:
        assert (
            resolve_extension_store_class(
                cfg,
                extension="adk",
                store_attr="adk_store_class",
                store_suffix="ADKStore",
            )
            is session_cls
        )
        assert (
            resolve_extension_store_class(
                cfg,
                extension="adk",
                store_attr="adk_memory_store_class",
                store_suffix="ADKMemoryStore",
            )
            is memory_cls
        )
        assert (
            resolve_extension_store_class(
                cfg,
                extension="adk",
                store_attr="adk_artifact_store_class",
                store_suffix="ADKArtifactStore",
            )
            is artifact_cls
        )


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_reconcile_hooks(engine: str) -> None:
    """Verify events and Litestar store reconcile hooks, companion indexes, drops, and lazy ADK isolation."""
    case = _get_case(engine)
    reconcile_mod = case.load_reconcile_module()
    for hook_name in case.reconcile_module_hooks:
        assert callable(getattr(reconcile_mod, hook_name))
    assert reconcile_mod.down is reconcile_mod.downgrade

    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    for variant in case.reconcile_variants:
        cfg_overrides: dict[str, Any] = {}
        if variant.extension_config:
            cfg_overrides["extension_config"] = dict(variant.extension_config)
        cfg = case.make_sync_config(config_class=variant.config_class, **cfg_overrides)

        events_store = events_cls(cfg)
        for hook_name in case.events_reconcile_hooks:
            assert callable(getattr(events_store, hook_name))
        events_targets = events_store.get_schema_targets()
        assert len(events_targets) == 1
        events_target = events_targets[0]
        if variant.expected_events_table is not None:
            assert events_target.table_name == variant.expected_events_table
            assert events_target.schema == variant.expected_events_schema
        elif variant.expected_events_schema is not None:
            assert events_target.schema == variant.expected_events_schema
        if variant.events_create_substrings:
            assert isinstance(events_target.create_statement, str)
            for snippet in variant.events_create_substrings:
                assert snippet in events_target.create_statement

        events_drops = events_store.downgrade_drops()
        assert all(isinstance(item, DropStatement) for item in events_drops)
        if variant.expected_drop_count is not None:
            assert len(events_drops) == variant.expected_drop_count
        if variant.expected_events_drops:
            assert [item.statement for item in events_drops] == list(variant.expected_events_drops)
        else:
            for snippet in variant.events_drop_substrings:
                assert any(snippet in item.statement for item in events_drops)
        if variant.ordered_drop_index_first:
            assert "DROP INDEX" in events_drops[0].statement
            assert "DROP TABLE" in events_drops[1].statement

        if variant.events_companion_statement_substrings is None:
            assert events_store.companion_index_statement() is None
        elif variant.events_companion_statement_substrings:
            companion_stmt = events_store.companion_index_statement()
            assert companion_stmt is not None
            for snippet in variant.events_companion_statement_substrings:
                assert snippet in companion_stmt
        if variant.events_companion_index_count is not None:
            events_companions = events_store.get_companion_indexes()
            assert len(events_companions) == variant.events_companion_index_count
            if events_companions:
                assert isinstance(events_companions[0], CompanionIndex)
                if variant.expected_events_table is not None:
                    assert events_companions[0].table == variant.expected_events_table
                    assert events_companions[0].schema == variant.expected_events_schema
                for snippet in variant.events_companion_ddl_substrings:
                    assert snippet in events_companions[0].ddl
                for forbidden in variant.events_companion_ddl_forbidden:
                    assert forbidden not in events_companions[0].ddl

        litestar_store = litestar_cls(cfg)
        for hook_name in case.litestar_reconcile_hooks:
            assert callable(getattr(litestar_store, hook_name))
        litestar_targets = litestar_store.get_schema_targets()
        assert len(litestar_targets) == 1
        litestar_target = litestar_targets[0]
        if variant.expected_litestar_table is not None:
            assert litestar_target.table_name == variant.expected_litestar_table
            assert litestar_target.schema == variant.expected_litestar_schema
        elif variant.expected_litestar_schema is not None:
            assert litestar_target.schema == variant.expected_litestar_schema
        if variant.litestar_create_substrings:
            assert isinstance(litestar_target.create_statement, str)
            for snippet in variant.litestar_create_substrings:
                assert snippet in litestar_target.create_statement

        litestar_drops = litestar_store.downgrade_drops()
        assert all(isinstance(item, DropStatement) for item in litestar_drops)
        if variant.expected_drop_count is not None:
            assert len(litestar_drops) == variant.expected_drop_count
        if variant.expected_litestar_drops:
            assert [item.statement for item in litestar_drops] == list(variant.expected_litestar_drops)
        else:
            for snippet in variant.litestar_drop_substrings:
                assert any(snippet in item.statement for item in litestar_drops)
        if variant.ordered_drop_index_first:
            assert "DROP INDEX" in litestar_drops[0].statement
            assert "DROP TABLE" in litestar_drops[1].statement

        litestar_companions = litestar_store.get_companion_indexes()
        assert len(litestar_companions) == variant.litestar_companion_index_count
        if litestar_companions:
            companion = litestar_companions[0]
            assert isinstance(companion, CompanionIndex)
            if variant.litestar_companion_name is not None:
                assert companion.name == variant.litestar_companion_name
            if variant.expected_litestar_table is not None:
                assert companion.table == variant.expected_litestar_table
                assert companion.schema == variant.expected_litestar_schema
            for snippet in variant.litestar_companion_ddl_substrings:
                assert snippet in companion.ddl
            for forbidden in variant.litestar_companion_ddl_forbidden:
                assert forbidden not in companion.ddl

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                f"import {case.module_path}.reconcile; "
                "assert 'google.adk' not in sys.modules; "
                f"assert '{case.module_path}.adk' not in sys.modules"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_migrations_discovery(engine: str, tmp_path: "Path") -> None:
    """Verify ``add_extension_migrations`` discovery and reconciler ``MigrationContext`` error contracts."""
    case = _get_case(engine)
    migrations_dir = tmp_path / f"{engine}_migrations"
    migrations_dir.mkdir()
    migration_config = {"script_location": str(migrations_dir)}

    sync_cfg = case.make_sync_config(migration_config=migration_config)
    async_cfg = case.make_async_config(migration_config=migration_config)
    for cfg, expected_runner in (
        (sync_cfg, SyncMigrationRunner),
        (async_cfg, AsyncMigrationRunner),
    ):
        for extension_name in ("litestar", "events", "adk"):
            cfg.add_extension_migrations(
                extension_name,
                case.migration_spec,
                migration_mode="reconcile",
            )
        commands = cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events", "adk"]
        assert all(desc.module_path.name == "reconcile.py" for desc in commands.extension_reconcilers)
        assert isinstance(commands.runner, expected_runner)

    reconcile_mod = case.load_reconcile_module()
    sync_driver = case.make_sync_driver(_DummyConnection())
    async_driver = case.make_async_driver(_DummyConnection())
    wrong_case = _get_case(case.wrong_adapter_engine)
    wrong_cfg = wrong_case.make_sync_config()

    for bad_ctx in (
        MigrationContext(config=None, driver=sync_driver),
        MigrationContext(config=sync_cfg, driver=None),
        MigrationContext(config=sync_cfg, driver=sync_driver, extension_config={"migration_mode": "invalid"}),
        MigrationContext(config=async_cfg, driver=sync_driver),
        MigrationContext(config=sync_cfg, driver=async_driver),
        MigrationContext(config=wrong_cfg, driver=sync_driver),
    ):
        with pytest.raises(MigrationError):
            reconcile_mod.reconcile(bad_ctx)
        with pytest.raises(MigrationError):
            reconcile_mod.downgrade(bad_ctx)


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_exception_mapping(engine: str) -> None:
    """Verify deterministic native driver error translation onto the SQLSpec exception hierarchy."""
    case = _get_case(engine)
    mapper = case.load_exception_mapper()
    for exc, expected_cls in case.exception_cases_factory():
        mapped = mapper(exc)
        if expected_cls is None:
            assert mapped is None, f"{engine}: expected None for {exc!r}, got {mapped!r}"
        else:
            assert isinstance(mapped, expected_cls), (
                f"{engine}: expected {expected_cls.__name__} for {exc!r}, got {mapped!r}"
            )


@pytest.mark.anyio
@pytest.mark.parametrize("engine", ["postgres", "oracle", "sqlite", "duckdb", "bigquery", "spanner"])
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_adapter_connection_and_spanner_session_strict_cleanup_never_swallows_errors(
    engine: str,
    is_async_mode: bool,
) -> None:
    """Postgres, Oracle, SQLite, DuckDB, BigQuery, and Spanner surface rollback/reset failures and chain body errors."""
    case = _get_case(engine)
    config_cls = case.load_symbol("config", f"{case.prefix}{'Async' if is_async_mode else 'Sync'}Config")
    label_map = {
        "postgres": "PostgreSQL",
        "oracle": "Oracle",
        "sqlite": "SQLite",
        "duckdb": "DuckDB",
        "bigquery": "BigQuery",
        "spanner": "Spanner",
    }
    expected_label = label_map[engine]

    class _SyncFailingCleanupConn:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = False
            self.is_connected = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset

        def begin(self) -> None:
            self.in_transaction = True

        def rollback(self) -> None:
            if self._fail_rollback:
                raise RuntimeError(f"{engine} sync conn rollback boom")
            self.in_transaction = False

        def reset_session(self) -> None:
            if self._fail_reset:
                raise RuntimeError(f"{engine} sync conn reset boom")

        def close(self) -> None:
            return None

    class _AsyncFailingCleanupConn:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self.in_transaction = False
            self.is_connected = True
            self._fail_rollback = fail_rollback
            self._fail_reset = fail_reset

        async def begin(self) -> None:
            self.in_transaction = True

        async def rollback(self) -> None:
            if self._fail_rollback:
                raise RuntimeError(f"{engine} async conn rollback boom")
            self.in_transaction = False

        async def reset_session(self) -> None:
            if self._fail_reset:
                raise RuntimeError(f"{engine} async conn reset boom")

        async def close(self) -> None:
            return None

    def _make_config(conn: Any) -> Any:
        if engine == "postgres":
            return config_cls(
                {"dsn": "postgresql://localhost:5432/app"},
                connection_instance=conn,
                share_pool=False,
                driver_features={"reset_session_on_release": True},
            )
        if engine == "oracle":
            return config_cls(
                {
                    "host": "ora.internal",
                    "port": 1521,
                    "service_name": "FREEPDB1",
                    "user": "app_user",
                    "password": "test-token-placeholder",
                },
                connection_instance=conn,
                share_pool=False,
                driver_features={"reset_session_on_release": True},
            )
        if engine == "sqlite":
            sqlite_cfg = config_cls(
                database=":memory:",
                share_pool=False,
                reset_session_on_release=True,
            )
            sqlite_cfg.connection_instance = conn
            return sqlite_cfg
        if engine == "duckdb":
            return config_cls(
                database=f":memory:duck_strict_{'async' if is_async_mode else 'sync'}",
                connection_instance=conn,
                share_pool=False,
                reset_session_on_release=True,
            )
        if engine == "bigquery":
            return config_cls(
                project_id="proj-bq",
                dataset_id="ds_bq",
                connection_instance=conn,
                share_pool=False,
                reset_session_on_release=True,
            )
        return config_cls(
            project_id="proj-sp",
            instance_id="inst-sp",
            database_id="db-sp",
            connection_instance=conn,
            share_pool=False,
            reset_session_on_release=True,
        )

    if not is_async_mode:
        rb_conn = _SyncFailingCleanupConn(fail_rollback=True)
        with (
            pytest.raises(RuntimeError, match=f"{engine} sync conn rollback boom") as rb_info,
            _make_config(rb_conn).provide_connection() as leased,
        ):
            leased.begin()
        assert any(expected_label in note for note in (rb_info.value.__notes__ or []))

        reset_conn = _SyncFailingCleanupConn(fail_reset=True)
        with (
            pytest.raises(RuntimeError, match=f"{engine} sync conn reset boom") as reset_info,
            _make_config(reset_conn).provide_connection(),
        ):
            pass
        assert any(expected_label in note for note in (reset_info.value.__notes__ or []))

        body_conn = _SyncFailingCleanupConn(fail_rollback=True, fail_reset=True)
        with (
            pytest.raises(ValueError, match="body boom") as body_info,
            _make_config(body_conn).provide_connection() as leased,
        ):
            leased.begin()
            raise ValueError("body boom")
        body_notes = body_info.value.__notes__ or []
        assert any(expected_label in note and "rollback boom" in note for note in body_notes)
        assert any(expected_label in note and "reset boom" in note for note in body_notes)

        if engine == "spanner":
            sp_sess_conn = _SyncFailingCleanupConn(fail_rollback=True)
            with (
                pytest.raises(RuntimeError, match="spanner sync conn rollback boom") as sp_info,
                _make_config(sp_sess_conn).provide_session() as sp_drv,
            ):
                sp_drv.begin()
            assert any("Spanner" in note for note in (sp_info.value.__notes__ or []))

            sp_tx_conn = _SyncFailingCleanupConn(fail_rollback=True)
            with (
                pytest.raises(ValueError, match="spanner tx body boom") as sp_body_info,
                _make_config(sp_tx_conn).provide_session(transaction=True),
            ):
                raise ValueError("spanner tx body boom")
            assert any("Spanner" in note and "rollback boom" in note for note in (sp_body_info.value.__notes__ or []))
        return

    async_rb_conn = _AsyncFailingCleanupConn(fail_rollback=True)
    with pytest.raises(RuntimeError, match=f"{engine} async conn rollback boom") as async_rb_info:
        async with _make_config(async_rb_conn).provide_connection() as async_leased:
            await async_leased.begin()
    assert any(expected_label in note for note in (async_rb_info.value.__notes__ or []))

    async_reset_conn = _AsyncFailingCleanupConn(fail_reset=True)
    with pytest.raises(RuntimeError, match=f"{engine} async conn reset boom") as async_reset_info:
        async with _make_config(async_reset_conn).provide_connection():
            pass
    assert any(expected_label in note for note in (async_reset_info.value.__notes__ or []))

    async_body_conn = _AsyncFailingCleanupConn(fail_rollback=True, fail_reset=True)
    with pytest.raises(ValueError, match="async body boom") as async_body_info:
        async with _make_config(async_body_conn).provide_connection() as async_leased:
            await async_leased.begin()
            raise ValueError("async body boom")
    async_body_notes = async_body_info.value.__notes__ or []
    assert any(expected_label in note and "rollback boom" in note for note in async_body_notes)
    assert any(expected_label in note and "reset boom" in note for note in async_body_notes)

    if engine == "spanner":
        sp_async_conn = _AsyncFailingCleanupConn(fail_rollback=True)
        with pytest.raises(RuntimeError, match="spanner async conn rollback boom") as sp_async_info:
            async with _make_config(sp_async_conn).provide_session() as sp_async_drv:
                await sp_async_drv.begin()
        assert any("Spanner" in note for note in (sp_async_info.value.__notes__ or []))

        sp_async_tx_conn = _AsyncFailingCleanupConn(fail_rollback=True)
        with pytest.raises(ValueError, match="spanner async tx body boom") as sp_async_body_info:
            async with _make_config(sp_async_tx_conn).provide_session(transaction=True):
                raise ValueError("spanner async tx body boom")
        assert any("Spanner" in note and "rollback boom" in note for note in (sp_async_body_info.value.__notes__ or []))


@pytest.mark.parametrize(
    ("engine", "canonical_name"),
    [
        ("bigquery", "BigQueryConnection"),
        ("spanner", "SpannerConnection"),
    ],
)
def test_gcp_adapter_signature_namespace_and_zero_shim_aliases(
    engine: str,
    canonical_name: str,
) -> None:
    """Verify GCP adapter configs expose canonical connection names in signature namespaces without shim aliases."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    core_mod = import_module(f"{case.module_path}.core")
    adapters_pkg = import_module("vertebra.extensions.sqlspec.adapters")
    retired_name = f"{canonical_name}Shim"

    conn_cls = getattr(core_mod, canonical_name)
    assert getattr(pkg, canonical_name) is conn_cls
    assert getattr(adapters_pkg, canonical_name) is conn_cls
    assert not hasattr(core_mod, retired_name)
    assert not hasattr(pkg, retired_name)
    assert not hasattr(adapters_pkg, retired_name)

    for cfg in (case.make_sync_config(), case.make_async_config()):
        namespace = cfg.get_signature_namespace()
        assert namespace[canonical_name] is conn_cls
        assert retired_name not in namespace


@pytest.mark.parametrize(
    ("module_path", "canonical_name", "retired_prefix", "suffix"),
    [
        ("vertebra.extensions.sqlspec.driver.contexts", "_DriverSyncCursorContext", "_Native", "SyncCursorContext"),
        ("vertebra.extensions.sqlspec.driver.contexts", "_DriverAsyncCursorContext", "_Native", "AsyncCursorContext"),
        ("vertebra.extensions.sqlspec.driver.base", "_DriverSyncRowSource", "_Vertebra", "SyncRowSource"),
        ("vertebra.extensions.sqlspec.driver.base", "_DriverAsyncRowSource", "_Vertebra", "AsyncRowSource"),
    ],
)
def test_driver_internal_cursor_and_row_source_names_have_zero_aliases(
    module_path: str,
    canonical_name: str,
    retired_prefix: str,
    suffix: str,
) -> None:
    """Verify renamed SQLSpec driver cursor-context and row-source internals expose canonical names only."""
    driver_pkg = import_module("vertebra.extensions.sqlspec.driver")
    defining_mod = import_module(module_path)
    retired_name = f"{retired_prefix}{suffix}"

    canonical_cls = getattr(defining_mod, canonical_name)
    assert getattr(driver_pkg, canonical_name) is canonical_cls
    assert not hasattr(defining_mod, retired_name)
    assert not hasattr(driver_pkg, retired_name)
