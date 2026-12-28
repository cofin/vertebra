"""Engine-parametrized contract tests for Vertebra SQLSpec adapters."""

import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

import msgspec
import pytest
from sqlspec.core import ParameterStyle
from sqlspec.core._pipeline import StatementPipelineRegistry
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
    TransactionError,
    UniqueViolationError,
)
from sqlspec.extensions.litestar.store import CompanionIndex
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.adapters import resolve_adapter_name, resolve_extension_store_class

from tests._support import enter_context, settle
from tests._support.sql import (
    FakeCursorWithRowId,
    RecordingAsyncConn,
    RecordingSyncConn,
)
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
    SyncGcpTokenCache,
)
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra.db.rls import TenantPredicate
from vertebra.extensions.sqlspec.driver._helpers import map_native_database_exception as shared_mapper
from vertebra.extensions.sqlspec.driver.base import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.driver.config import AsyncAdapterConfig, SyncAdapterConfig
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.module_loader import import_module
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from types import ModuleType


class _DummyConnection:
    """Minimal connection double for reconciler context validation."""


class _StubCodeError(Exception):
    """Test error carrying optional DB-API ``errno``, ``sqlstate``, ``sqlcode``, ``status_code``, and ``error_class``."""

    def __init__(self, message: str, **attrs: Any) -> None:
        super().__init__(message)
        for key, value in attrs.items():
            if value is not None:
                setattr(self, key, value)


class _HttpStatusError(_StubCodeError):
    """Test error carrying an HTTP ``status_code`` attribute for BigQuery mapping."""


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
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (_StubCodeError("duplicate key", sqlstate="23505"), UniqueViolationError),
        (RuntimeError("SQL0803N One or more values are not valid SQLSTATE=23505"), UniqueViolationError),
        (_StubCodeError("foreign key violation", sqlstate="23503"), ForeignKeyViolationError),
        (_StubCodeError("fk530", sqlcode=-530), ForeignKeyViolationError),
        (_StubCodeError("fk531", sqlcode=-531), ForeignKeyViolationError),
        (_StubCodeError("fk532", sqlcode=-532), ForeignKeyViolationError),
        (_StubCodeError("null value", sqlstate="23502"), NotNullViolationError),
        (_StubCodeError("null407", sqlcode=-407), NotNullViolationError),
        (_StubCodeError("check constraint", sqlstate="23513"), CheckViolationError),
        (_StubCodeError("chk2", sqlstate="23514"), CheckViolationError),
        (_StubCodeError("chk545", sqlcode=-545), CheckViolationError),
        (RuntimeError('SQL0911N rolled back because of a deadlock. Reason code "2". SQLSTATE=40001'), DeadlockError),
        (RuntimeError('SQL0911N rolled back because of timeout. Reason code "68". SQLSTATE=40001'), QueryTimeoutError),
        (_StubCodeError("serialization", sqlstate="40001"), SerializationConflictError),
        (_StubCodeError("deadlock_40p01", sqlstate="40P01"), DeadlockError),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "2".'),
            DeadlockError,
        ),
        (
            RuntimeError('SQL0913N Unsuccessful execution caused by deadlock or timeout. Reason code "68".'),
            QueryTimeoutError,
        ),
        (_StubCodeError("lock913", sqlcode=-913), SerializationConflictError),
        (RuntimeError("SQL30081N A communication error has been detected."), DatabaseConnectionError),
        (_StubCodeError("comm", sqlcode=-30081), DatabaseConnectionError),
        (RuntimeError("SQL30082N Security processing failed with reason 24."), PermissionDeniedError),
        (_StubCodeError("sec", sqlcode=-30082), PermissionDeniedError),
        (_StubCodeError("timeout", sqlstate="57014"), QueryTimeoutError),
        (_StubCodeError("interrupt", sqlcode=-952), QueryTimeoutError),
        (_StubCodeError("missing", sqlstate="42704"), NotFoundError),
        (RuntimeError("SQL0204N undefined object"), NotFoundError),
        (_StubCodeError("syntax", sqlstate="42601"), SQLParsingError),
        (_StubCodeError("conn", sqlstate="08001"), DatabaseConnectionError),
        (_StubCodeError("auth", sqlstate="28000"), PermissionDeniedError),
        (_StubCodeError("trunc", sqlstate="22001"), DataError),
        (_StubCodeError("resource", sqlstate="57011"), OperationalError),
        (ValueError("plain"), None),
    )


def _sybase_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return SAP ASE / Sybase error number and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (NativeNotFoundError("missing"), NotFoundError),
        (_StubCodeError("duplicate index row", errno=2601), UniqueViolationError),
        (RuntimeError("Msg 2601, Level 14: Attempt to insert duplicate key row in VARCHAR(102)"), UniqueViolationError),
        (RuntimeError("(2627, 'Unique constraint violation on VARCHAR(102)')"), UniqueViolationError),
        (RuntimeError("Msg 546: Foreign key constraint failed"), ForeignKeyViolationError),
        (_StubCodeError("foreign key conflict", errno=547), ForeignKeyViolationError),
        (_StubCodeError("CHECK constraint conflict", errno=547), CheckViolationError),
        (RuntimeError("Msg 548: Check constraint failed"), CheckViolationError),
        (_StubCodeError("column does not allow nulls", errno=233), NotNullViolationError),
        (RuntimeError("Msg 515: Attempt to insert NULL value"), NotNullViolationError),
        (_StubCodeError("deadlock victim", errno=1205), DeadlockError),
        (_StubCodeError("lock timeout", errno=1222), QueryTimeoutError),
        (RuntimeError("Msg 12205: Could not acquire a lock"), QueryTimeoutError),
        (RuntimeError("(-2, 'Timeout expired')"), QueryTimeoutError),
        (RuntimeError("Msg 3906: Attempt to begin transaction in database failed"), TransactionError),
        (RuntimeError("Msg 207: Invalid column name 'x'"), NotFoundError),
        (_StubCodeError("table not found", errno=208), NotFoundError),
        (RuntimeError("Msg 102: Incorrect syntax near 'FROM'"), SQLParsingError),
        (RuntimeError("Msg 105: Unclosed quote"), SQLParsingError),
        (RuntimeError("Msg 156: Incorrect syntax near the keyword"), SQLParsingError),
        (RuntimeError("Msg 11021: Parsing error"), SQLParsingError),
        (_StubCodeError("login failed", errno=4002), PermissionDeniedError),
        (RuntimeError("Msg 18456: Login failed for user"), PermissionDeniedError),
        (RuntimeError("Msg 4060: Cannot open database"), DatabaseConnectionError),
        (RuntimeError("Msg 20002: Adaptive Server connection failed"), DatabaseConnectionError),
        (RuntimeError("Msg 20009: Unable to connect"), DatabaseConnectionError),
        (RuntimeError("Msg 1105: Can't allocate space"), OperationalError),
        (RuntimeError("Msg 2762: Command not allowed in multi-statement transaction"), OperationalError),
        (ValueError("plain"), None),
    )


def _databricks_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Databricks error class, HTTP status, and native error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("PARSE_SYNTAX_ERROR near FROM"), SQLParsingError),
        (RuntimeError("TABLE_OR_VIEW_NOT_FOUND missing_tbl"), NotFoundError),
        (RuntimeError("CONCURRENT_APPEND on delta table"), SerializationConflictError),
        (_HttpStatusError("auth", status_code=401), PermissionDeniedError),
        (_HttpStatusError("forbidden", status_code=403), PermissionDeniedError),
        (_HttpStatusError("missing", status_code=404), NotFoundError),
        (_HttpStatusError("req timeout", status_code=408), QueryTimeoutError),
        (_HttpStatusError("gateway timeout", status_code=504), QueryTimeoutError),
        (_HttpStatusError("conflict", status_code=409), IntegrityError),
        (_HttpStatusError("rate limited", status_code=429), OperationalError),
        (_HttpStatusError("syntax error", status_code=400), SQLParsingError),
        (_HttpStatusError("mismatched input 'FROM'", status_code=400), SQLParsingError),
        (_HttpStatusError("unexpected token ';'", status_code=400), SQLParsingError),
        (_HttpStatusError("Databricks SQL error: invalid cast", status_code=400), DataError),
        (_HttpStatusError("bad input", status_code=400), DataError),
        (_StubCodeError("bad", error_class="PARSE_SYNTAX_ERROR"), SQLParsingError),
        (_StubCodeError("missing", error_class="TABLE_OR_VIEW_NOT_FOUND"), NotFoundError),
        (_StubCodeError("missing", error_class="SCHEMA_NOT_FOUND"), NotFoundError),
        (_StubCodeError("denied", error_class="PERMISSION_DENIED"), PermissionDeniedError),
        (_StubCodeError("delta", error_class="DELTA_CONCURRENT_APPEND"), SerializationConflictError),
        (_StubCodeError("check", error_class="CHECK_CONSTRAINT_VIOLATION"), CheckViolationError),
        (_StubCodeError("null", error_class="NOT_NULL_CONSTRAINT_VIOLATION"), NotNullViolationError),
        (_StubCodeError("expired", error_class="SESSION_EXPIRED"), DatabaseConnectionError),
        (_StubCodeError("slow", error_class="TIMED_OUT"), QueryTimeoutError),
        (ValueError("plain"), None),
    )


def _datafusion_exception_cases() -> tuple[tuple[BaseException, type[Exception] | None], ...]:
    """Return Apache DataFusion native and message error translation cases."""
    return (
        (SQLSpecError("already mapped"), None),
        (NotSupportedError("unsupported feature"), DialectNotSupportedError),
        (QueryCancelledError("query cancelled"), OperationCancelledError),
        (SerializationFailure("serialization conflict"), SerializationConflictError),
        (ConnectionFailure("connection lost"), DatabaseConnectionError),
        (RuntimeError("Table 'missing' does not exist"), NotFoundError),
        (RuntimeError("Error during planning: table 'datafusion.public.missing' not found"), NotFoundError),
        (RuntimeError("Schema 'custom' does not exist"), NotFoundError),
        (RuntimeError("SQL parser error: expected identifier"), SQLParsingError),
        (RuntimeError("Schema error: No field named foo"), SQLParsingError),
        (RuntimeError("Arrow error: cannot cast utf8 to int64"), DataError),
        (RuntimeError("table already exists"), UniqueViolationError),
        (RuntimeError("This feature is not implemented: ROLLUP"), DialectNotSupportedError),
        (RuntimeError("Execution cancelled by user"), OperationCancelledError),
        (ValueError("plain"), None),
    )


class ReconcileVariantExpectation(msgspec.Struct, frozen=True):
    """Declarative expectations for one events/Litestar store reconcile hook variant."""

    config_class: str | None = None
    extension_config: "Mapping[str, Any]" = msgspec.field(default_factory=dict)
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


class EventStoreContractExpectation(msgspec.Struct, frozen=True):
    """Declarative expectations for per-engine EventQueueStore and LitestarStore DDL and validation."""

    extension_config: "Mapping[str, Any]" = msgspec.field(default_factory=dict)
    column_types: tuple[str, str, str] | None = None
    string_type_checks: tuple[tuple[int, str], ...] = ()
    integer_type: str | None = None
    timestamp_default: str | None = None
    expected_create_count: int | None = None
    create_substrings: tuple[str, ...] = ()
    create_forbidden: tuple[str, ...] = ()
    expected_drop_statements: tuple[str, ...] = ()
    drop_substrings: tuple[str, ...] = ()
    drop_forbidden: tuple[str, ...] = ()
    index_existence_target: tuple[str | None, str] | None = None
    litestar_table_ddl_substrings: tuple[str, ...] = ()
    litestar_table_ddl_forbidden: tuple[str, ...] = ()
    litestar_drop_statements: tuple[str, ...] = ()
    litestar_invalid_table_names: tuple[tuple[str, type[Exception]], ...] = ()


class AdapterContractCase(msgspec.Struct, frozen=True):
    """Declarative per-engine contract specification shared across SQLSpec adapter tests."""

    engine: str
    prefix: str
    adapter_name: str
    dialect: str
    wrong_adapter_engine: str
    sync_config_kwargs: "Mapping[str, Any]"
    async_config_kwargs: "Mapping[str, Any]"
    exception_cases_factory: "Callable[[], tuple[tuple[BaseException, type[Exception] | None], ...]]"
    reconcile_variants: tuple[ReconcileVariantExpectation, ...]
    statement_config_dialect: str | None = None
    statement_config_style: ParameterStyle = ParameterStyle.QMARK
    statement_config_factory: str = "default_statement_config"
    has_build_statement_config: bool = True
    extra_statement_config_dialects: tuple[tuple[str, ParameterStyle], ...] = ()
    driver_profile_name: str | None = None
    event_store_expectation: EventStoreContractExpectation | None = None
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
        return self.optional_package_override or f"vertebra.db.adapters.{self.engine}._native"

    @property
    def migration_spec(self) -> str:
        """Return the ``add_extension_migrations`` target specification string."""
        return f"vertebra.extensions.sqlspec:adapters/{self.engine}"

    @property
    def lazy_exports(self) -> tuple[tuple[str, str], ...]:
        """Return standard and engine-specific ``(symbol_name, submodule)`` lazy export pairs."""
        prefix = self.prefix
        dd_mod = (
            "driver" if self.engine in {"db2", "duckdb", "mssql", "mysql", "postgres", "sqlite"} else "data_dictionary"
        )
        standard = (
            (f"{prefix}SyncConfig", "config"),
            (f"{prefix}AsyncConfig", "config"),
            (f"{prefix}SyncDriver", "driver"),
            (f"{prefix}AsyncDriver", "driver"),
            (f"{prefix}SyncDataDictionary", dd_mod),
            (f"{prefix}AsyncDataDictionary", dd_mod),
            (f"{prefix}SyncConnectionContext", "config"),
            (f"{prefix}AsyncConnectionContext", "config"),
            (f"{prefix}SyncSessionContext", "config"),
            (f"{prefix}AsyncSessionContext", "config"),
            (f"{prefix}ConnectionParams", "config"),
            (f"{prefix}PoolParams", "config"),
            (f"{prefix}DriverFeatures", "config"),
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
        return cast("ModuleType", import_module(f"{self.module_path}.reconcile"))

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
        statement_config_style=ParameterStyle.QMARK,
        has_build_statement_config=False,
        driver_profile_name="vertebra_sqlite",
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
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_mysql",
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
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_mssql",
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
        statement_config_style=ParameterStyle.QMARK,
        has_build_statement_config=False,
        driver_profile_name="DuckDB",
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
        statement_config_style=ParameterStyle.NUMERIC,
        statement_config_factory="build_postgres_statement_config",
        has_build_statement_config=False,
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
        statement_config_style=ParameterStyle.NAMED_COLON,
        statement_config_factory="build_oracle_statement_config",
        has_build_statement_config=False,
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
        statement_config_style=ParameterStyle.NAMED_AT,
        driver_profile_name="BigQuery",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={"events": {"queue_table": "vertebra_event_queue"}},
            create_substrings=("PARTITION BY DATE(available_at)", "CLUSTER BY"),
            expected_drop_statements=("DROP TABLE IF EXISTS `proj-test`.`ds_test`.`vertebra_event_queue`",),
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
        statement_config_style=ParameterStyle.NAMED_AT,
        has_build_statement_config=False,
        extra_statement_config_dialects=(
            ("googlesql", ParameterStyle.NAMED_AT),
            ("spangres", ParameterStyle.NUMERIC),
        ),
        event_store_expectation=EventStoreContractExpectation(
            create_substrings=("ROW DELETION POLICY",),
            litestar_table_ddl_substrings=("ROW DELETION POLICY",),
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
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_db2",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "app.vtb_events"},
                "litestar": {"session_table": "app.vtb_sessions"},
            },
            column_types=("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP"),
            string_type_checks=((64, "VARCHAR(64)"),),
            integer_type="INTEGER",
            timestamp_default="CURRENT TIMESTAMP",
            expected_create_count=2,
            create_substrings=(
                "42710",
                '"APP"."VTB_EVENTS"',
                "event_id VARCHAR(64) NOT NULL PRIMARY KEY",
                "VARCHAR(2048)",
                "CURRENT TIMESTAMP",
            ),
            create_forbidden=("IF NOT EXISTS",),
            drop_substrings=("BEGIN", "DROP TABLE", "42704"),
            drop_forbidden=("DROP TABLE IF EXISTS",),
            index_existence_target=("APP", "VTB_EVENTS"),
            litestar_table_ddl_substrings=("BLOB(10M) NOT NULL", "DEFAULT CURRENT TIMESTAMP"),
            litestar_invalid_table_names=(
                ("", ValueError),
                ("   ", ValueError),
                (" lead", ValueError),
                ("a.b.c", ValueError),
                ("bad-name", ValueError),
                ('"unterminated', ValueError),
                ("a." + "x" * 200, ValueError),
            ),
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
                litestar_companion_ddl_substrings=('CREATE INDEX "APP"."IX_VTB_SESSIONS_EXP"',),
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
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_sybase",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "app.custom_events"},
                "litestar": {"session_table": "app.vtb_sessions"},
            },
            column_types=("TEXT", "TEXT", "BIGDATETIME"),
            string_type_checks=((64, "VARCHAR(64)"), (4000, "TEXT")),
            integer_type="INT",
            timestamp_default="GETUTCDATE()",
            expected_create_count=2,
            create_substrings=(
                "IF OBJECT_ID('[app].[custom_events]') IS NULL EXECUTE(",
                "DEFAULT ''pending'' NOT NULL",
                "DEFAULT GETUTCDATE() NOT NULL",
                "metadata_json TEXT NULL",
                "dbo.sysindexes",
                "EXECUTE(",
            ),
            expected_drop_statements=(
                "IF OBJECT_ID('[app].[custom_events]') IS NOT NULL DROP TABLE [app].[custom_events]",
            ),
            drop_forbidden=("DROP TABLE IF EXISTS",),
            litestar_drop_statements=(
                "IF OBJECT_ID('[app].[vtb_sessions]') IS NOT NULL DROP TABLE [app].[vtb_sessions]",
            ),
            litestar_invalid_table_names=(
                ("a.b.c", ValueError),
                ("   ", ValueError),
            ),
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
        statement_config_style=ParameterStyle.QMARK,
        driver_profile_name="vertebra_databricks",
        event_store_expectation=EventStoreContractExpectation(
            column_types=("STRING", "STRING", "TIMESTAMP"),
            string_type_checks=((64, "STRING"),),
            integer_type="INT",
            timestamp_default="CURRENT_TIMESTAMP()",
            expected_create_count=1,
            create_substrings=(
                "attempts INT NOT NULL DEFAULT 0",
                "acknowledged_at TIMESTAMP",
                "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')",
            ),
            create_forbidden=("CREATE INDEX",),
            litestar_invalid_table_names=(
                ("a.b.c.d", ImproperConfigurationError),
                ("bad; DROP TABLE x", ValueError),
                ("123bad", ValueError),
                ("a" * 64, ValueError),
                ("main.123bad.tbl", ValueError),
                ("tbl\x00x", ValueError),
            ),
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
        statement_config_dialect="postgres",
        statement_config_style=ParameterStyle.NUMERIC,
        driver_profile_name="vertebra_datafusion",
        event_store_expectation=EventStoreContractExpectation(
            extension_config={
                "events": {"queue_table": "public.df_events"},
                "litestar": {"session_table": "df_sessions"},
            },
            expected_create_count=1,
            create_substrings=("CREATE TABLE IF NOT EXISTS", "VARCHAR", "TIMESTAMP"),
            create_forbidden=("CREATE INDEX",),
            expected_drop_statements=("DROP TABLE IF EXISTS public.df_events",),
            litestar_table_ddl_forbidden=("CREATE INDEX",),
            litestar_drop_statements=('DROP TABLE IF EXISTS "df_sessions"',),
            litestar_invalid_table_names=(
                ("", ValueError),
                (" lead", ValueError),
                ("a.b.c", ValueError),
                ("bad-name!", ValueError),
                ("a" * 200, ValueError),
            ),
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


@pytest.mark.parametrize("engine", ENGINES)
def test_adapter_statement_config_isolates_codecs(engine: str) -> None:
    """All 12 adapters isolate default statement_config codecs and expose expected driver profiles."""
    case = _get_case(engine)
    core = import_module(f"{case.module_path}.core")
    factory = getattr(core, case.statement_config_factory)
    expected_dialect = case.statement_config_dialect or case.dialect
    first = factory()
    assert first.dialect == expected_dialect
    assert first.parameter_config.default_execution_parameter_style == case.statement_config_style
    assert first.parameter_config.json_serializer is encode_json
    assert first.parameter_config.json_deserializer is decode_json
    if case.has_build_statement_config:
        custom = core.build_statement_config(json_serializer=repr, json_deserializer=str)
        assert custom.parameter_config.json_serializer is repr
        assert custom.parameter_config.json_deserializer is str
    first.parameter_config.type_coercion_map[bytes] = repr
    second = factory()
    assert first.parameter_config is not second.parameter_config
    assert bytes not in second.parameter_config.type_coercion_map
    assert second.parameter_config.json_serializer is encode_json
    assert second.parameter_config.json_deserializer is decode_json
    if engine == "bigquery":
        assert core.BIGQUERY_STATEMENT_CONFIG.parameter_config.json_serializer is encode_json
        assert second.parameter_config.allow_mixed_parameter_styles
        assert not second.parameter_config.strict_named_parameters
    for extra_dialect, extra_style in case.extra_statement_config_dialects:
        dialect_first = factory(extra_dialect)
        assert dialect_first.parameter_config.default_execution_parameter_style == extra_style
        dialect_first.parameter_config.type_coercion_map[bytes] = repr
        dialect_second = factory(extra_dialect)
        assert dialect_first.parameter_config is not dialect_second.parameter_config
        assert bytes not in dialect_second.parameter_config.type_coercion_map
        assert dialect_second.parameter_config.json_serializer is encode_json
        assert dialect_second.parameter_config.json_deserializer is decode_json
    if case.driver_profile_name is not None:
        raw_profile = core.driver_profile
        profile = raw_profile() if callable(raw_profile) else raw_profile
        assert profile.name == case.driver_profile_name
        assert profile.default_style == case.statement_config_style


@pytest.mark.parametrize(
    "engine",
    [eng for eng, spec in ENGINE_CASES.items() if spec.event_store_expectation is not None],
)
def test_adapter_event_and_litestar_store_contracts(engine: str) -> None:
    """Verify declarative EventQueueStore and LitestarStore DDL, drops, and table name validation."""
    case = _get_case(engine)
    expect = case.event_store_expectation
    assert expect is not None
    cfg_overrides: dict[str, Any] = {}
    if expect.extension_config:
        cfg_overrides["extension_config"] = dict(expect.extension_config)
    cfg = case.make_sync_config(**cfg_overrides)
    try:
        events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
        litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")
        events_store = events_cls(cfg)
        litestar_store = litestar_cls(cfg)

        assert events_store.adapter_name == case.adapter_name
        if hasattr(events_store, "dialect"):
            assert events_store.dialect == case.dialect
        assert litestar_store.adapter_name == case.adapter_name
        if expect.column_types is not None:
            assert events_store._column_types() == expect.column_types
        for size, expected_type in expect.string_type_checks:
            assert events_store._string_type(size) == expected_type
        if expect.integer_type is not None:
            assert events_store._integer_type() == expect.integer_type
        if expect.timestamp_default is not None:
            assert events_store._timestamp_default() == expect.timestamp_default
        if expect.index_existence_target is not None:
            assert events_store._index_existence_target() == expect.index_existence_target

        create_stmts = events_store.create_statements()
        if expect.expected_create_count is not None:
            assert len(create_stmts) == expect.expected_create_count
        joined_create = "\n".join(create_stmts)
        for snippet in expect.create_substrings:
            assert snippet in joined_create
        for forbidden in expect.create_forbidden:
            assert forbidden not in joined_create

        drop_stmts = [item.statement for item in events_store.downgrade_drops()]
        if expect.expected_drop_statements:
            assert drop_stmts == list(expect.expected_drop_statements)
        joined_drops = "\n".join(drop_stmts)
        for snippet in expect.drop_substrings:
            assert snippet in joined_drops
        for forbidden in expect.drop_forbidden:
            assert forbidden not in joined_drops

        litestar_ddl = (
            litestar_store._table_ddl()
            if hasattr(litestar_store, "_table_ddl")
            else litestar_store.create_statements()[0]
        )
        for snippet in expect.litestar_table_ddl_substrings:
            assert snippet in litestar_ddl
        for forbidden in expect.litestar_table_ddl_forbidden:
            assert forbidden not in litestar_ddl
        if expect.litestar_drop_statements:
            assert [item.statement for item in litestar_store.downgrade_drops()] == list(
                expect.litestar_drop_statements
            )

        for bad_name, expected_exc in expect.litestar_invalid_table_names:
            with pytest.raises(expected_exc):
                litestar_cls._ensure_table_name(bad_name)
    finally:
        if hasattr(cfg, "close"):
            cfg.close()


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
def test_adapter_reconcile_hooks(engine: str) -> None:
    """Verify events and Litestar store reconcile hooks, companion indexes, drops, and lazy Litestar isolation."""
    case = _get_case(engine)
    reconcile_mod = case.load_reconcile_module()
    for hook_name in case.reconcile_module_hooks:
        assert callable(getattr(reconcile_mod, hook_name))
    assert reconcile_mod.down is reconcile_mod.downgrade

    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    def _check_store(
        store: Any,
        hooks: tuple[str, ...],
        expected_table: str | None,
        expected_schema: str | None,
        create_substrings: tuple[str, ...],
        expected_drops: tuple[str, ...],
        drop_substrings: tuple[str, ...],
        companion_count: int | None,
        companion_name: str | None,
        companion_ddl_substrings: tuple[str, ...],
        companion_ddl_forbidden: tuple[str, ...],
        variant: ReconcileVariantExpectation,
    ) -> None:
        for hook_name in hooks:
            assert callable(getattr(store, hook_name))
        targets = store.get_schema_targets()
        assert len(targets) == 1
        target = targets[0]
        if expected_table is not None:
            assert target.table_name == expected_table and target.schema == expected_schema
        elif expected_schema is not None:
            assert target.schema == expected_schema
        if create_substrings:
            assert isinstance(target.create_statement, str)
            for snippet in create_substrings:
                assert snippet in target.create_statement
        drops = store.downgrade_drops()
        assert all(isinstance(item, DropStatement) for item in drops)
        if variant.expected_drop_count is not None:
            assert len(drops) == variant.expected_drop_count
        if expected_drops:
            assert [item.statement for item in drops] == list(expected_drops)
        else:
            for snippet in drop_substrings:
                assert any(snippet in item.statement for item in drops)
        if variant.ordered_drop_index_first:
            assert "DROP INDEX" in drops[0].statement and "DROP TABLE" in drops[1].statement
        if companion_count is not None:
            companions = store.get_companion_indexes()
            assert len(companions) == companion_count
            if companions:
                companion = companions[0]
                assert isinstance(companion, CompanionIndex)
                if companion_name is not None:
                    assert companion.name == companion_name
                if expected_table is not None:
                    assert companion.table == expected_table and companion.schema == expected_schema
                for snippet in companion_ddl_substrings:
                    assert snippet in companion.ddl
                for forbidden in companion_ddl_forbidden:
                    assert forbidden not in companion.ddl

    for variant in case.reconcile_variants:
        cfg_overrides: dict[str, Any] = (
            {"extension_config": dict(variant.extension_config)} if variant.extension_config else {}
        )
        cfg = case.make_sync_config(config_class=variant.config_class, **cfg_overrides)

        events_store = events_cls(cfg)
        _check_store(
            events_store,
            case.events_reconcile_hooks,
            variant.expected_events_table,
            variant.expected_events_schema,
            variant.events_create_substrings,
            variant.expected_events_drops,
            variant.events_drop_substrings,
            variant.events_companion_index_count,
            None,
            variant.events_companion_ddl_substrings,
            variant.events_companion_ddl_forbidden,
            variant,
        )
        if variant.events_companion_statement_substrings is None:
            assert events_store.companion_index_statement() is None
        elif variant.events_companion_statement_substrings:
            companion_stmt = events_store.companion_index_statement()
            assert companion_stmt is not None
            for snippet in variant.events_companion_statement_substrings:
                assert snippet in companion_stmt

        _check_store(
            litestar_cls(cfg),
            case.litestar_reconcile_hooks,
            variant.expected_litestar_table,
            variant.expected_litestar_schema,
            variant.litestar_create_substrings,
            variant.expected_litestar_drops,
            variant.litestar_drop_substrings,
            variant.litestar_companion_index_count,
            variant.litestar_companion_name,
            variant.litestar_companion_ddl_substrings,
            variant.litestar_companion_ddl_forbidden,
            variant,
        )

    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                f"import {case.module_path}.reconcile; "
                "assert 'litestar' not in sys.modules; "
                f"assert '{case.module_path}.litestar' not in sys.modules"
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
        for extension_name in ("litestar", "events"):
            cfg.add_extension_migrations(
                extension_name,
                case.migration_spec,
                migration_mode="reconcile",
            )
        commands = cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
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


@pytest.mark.parametrize("engine", ["postgres", "oracle", "sqlite", "duckdb", "bigquery", "spanner"])
async def test_adapter_connection_and_spanner_session_strict_cleanup_never_swallows_errors(
    engine: str,
    mode: Literal["sync", "async"],
) -> None:
    """Postgres, Oracle, SQLite, DuckDB, BigQuery, and Spanner surface rollback/reset failures and chain body errors."""
    case = _get_case(engine)
    expected_label = {
        "postgres": "PostgreSQL",
        "oracle": "Oracle",
        "sqlite": "SQLite",
        "duckdb": "DuckDB",
        "bigquery": "BigQuery",
        "spanner": "Spanner",
    }[engine]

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
                raise RuntimeError(f"{engine} {mode} conn rollback boom")
            self.in_transaction = False

        def reset_session(self) -> None:
            if self._fail_reset:
                raise RuntimeError(f"{engine} {mode} conn reset boom")

        def close(self) -> None:
            return None

    class _AsyncFailingCleanupConn:
        def __init__(self, *, fail_rollback: bool = False, fail_reset: bool = False) -> None:
            self._inner = _SyncFailingCleanupConn(fail_rollback=fail_rollback, fail_reset=fail_reset)

        @property
        def in_transaction(self) -> bool:
            return self._inner.in_transaction

        @property
        def is_connected(self) -> bool:
            return self._inner.is_connected

        async def begin(self) -> None:
            self._inner.begin()

        async def rollback(self) -> None:
            self._inner.rollback()

        async def reset_session(self) -> None:
            self._inner.reset_session()

        async def close(self) -> None:
            return None

    conn_cls = _AsyncFailingCleanupConn if mode == "async" else _SyncFailingCleanupConn

    def _make_config(conn: Any) -> Any:
        overrides: dict[str, Any] = {"share_pool": False}
        if engine in {"postgres", "oracle"}:
            overrides["driver_features"] = {"reset_session_on_release": True}
            overrides["connection_instance"] = conn
        elif engine == "sqlite":
            overrides["reset_session_on_release"] = True
        else:
            overrides["reset_session_on_release"] = True
            overrides["connection_instance"] = conn
            if engine == "duckdb":
                overrides["database"] = f":memory:duck_strict_{mode}"
        cfg = case.make_async_config(**overrides) if mode == "async" else case.make_sync_config(**overrides)
        if engine == "sqlite":
            cfg.connection_instance = conn
        return cfg

    with pytest.raises(RuntimeError, match=f"{engine} {mode} conn rollback boom") as rb_info:
        async with enter_context(mode, _make_config(conn_cls(fail_rollback=True)).provide_connection()) as leased:
            await settle(mode, leased.begin())
    assert any(expected_label in note for note in (rb_info.value.__notes__ or []))

    with pytest.raises(RuntimeError, match=f"{engine} {mode} conn reset boom") as reset_info:
        async with enter_context(mode, _make_config(conn_cls(fail_reset=True)).provide_connection()):
            pass
    assert any(expected_label in note for note in (reset_info.value.__notes__ or []))

    with pytest.raises(ValueError, match="body boom") as body_info:
        async with enter_context(
            mode, _make_config(conn_cls(fail_rollback=True, fail_reset=True)).provide_connection()
        ) as leased:
            await settle(mode, leased.begin())
            raise ValueError("body boom")
    body_notes = body_info.value.__notes__ or []
    assert any(expected_label in note and "rollback boom" in note for note in body_notes)
    assert any(expected_label in note and "reset boom" in note for note in body_notes)

    if engine == "spanner":
        with pytest.raises(RuntimeError, match=f"spanner {mode} conn rollback boom") as sp_info:
            async with enter_context(mode, _make_config(conn_cls(fail_rollback=True)).provide_session()) as sp_drv:
                await settle(mode, sp_drv.begin())
        assert any("Spanner" in note for note in (sp_info.value.__notes__ or []))

        with pytest.raises(ValueError, match="spanner tx body boom") as sp_body_info:
            async with enter_context(
                mode, _make_config(conn_cls(fail_rollback=True)).provide_session(transaction=True)
            ):
                raise ValueError("spanner tx body boom")
        assert any("Spanner" in note and "rollback boom" in note for note in (sp_body_info.value.__notes__ or []))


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


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
@pytest.mark.parametrize("kind", ["sync-driver", "async-driver", "sync-config", "async-config"])
def test_gcp_configured_tenant_predicate_rejected_before_constructor_effects(
    engine: str,
    kind: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unsupported tenant isolation fails before base, core, resolver, or native constructor effects."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Constructor performed a side effect before rejecting tenant isolation")

    class ForbiddenCore:
        def __getattribute__(self, name: str) -> Any:
            forbidden(name)

    for base in (BaseSyncDriver, BaseAsyncDriver, SyncAdapterConfig, AsyncAdapterConfig):
        monkeypatch.setattr(base, "__init__", forbidden)

    sync_driver_cls = getattr(pkg, f"{case.prefix}SyncDriver")
    async_driver_cls = getattr(pkg, f"{case.prefix}AsyncDriver")
    sync_cfg_cls = getattr(pkg, f"{case.prefix}SyncConfig")
    async_cfg_cls = getattr(pkg, f"{case.prefix}AsyncConfig")
    if engine == "bigquery":
        cfg_mod = import_module("vertebra.extensions.sqlspec.adapters.bigquery.config")
        monkeypatch.setattr(cfg_mod, "_merge_connection_config", forbidden)
    else:
        monkeypatch.setattr(sync_cfg_cls, "resolve_spanner_config", forbidden)
        monkeypatch.setattr(async_cfg_cls, "resolve_spanner_config", forbidden)
    for ctor in (sync_driver_cls, async_driver_cls, sync_cfg_cls, async_cfg_cls):
        monkeypatch.setattr(ctor, "__setattr__", forbidden)

    predicate = TenantPredicate(table_alias="t", tenant_value="tenant")
    constructors: dict[str, Callable[[], Any]] = {
        "sync-driver": lambda: sync_driver_cls(ForbiddenCore(), tenant_predicate=predicate),
        "async-driver": lambda: async_driver_cls(ForbiddenCore(), tenant_predicate=predicate),
        "sync-config": lambda: sync_cfg_cls(tenant_predicate=predicate),
        "async-config": lambda: async_cfg_cls(tenant_predicate=predicate),
    }
    with pytest.raises(NotSupportedError):
        constructors[kind]()


@pytest.mark.parametrize(
    ("engine", "scope", "resolver_path", "cfg_path", "kwargs", "dsn"),
    [
        pytest.param(
            "bigquery",
            "https://www.googleapis.com/auth/bigquery",
            "vertebra.extensions.sqlspec.adapters.bigquery.config:resolve_bigquery_config",
            "vertebra.db.adapters.bigquery:BigQueryConfig",
            {"project_id": "proj-a", "dataset_id": "ds_a"},
            "bigquery://proj-a/ds_a",
            id="bigquery",
        ),
        pytest.param(
            "spanner",
            "https://www.googleapis.com/auth/spanner.data",
            "vertebra.extensions.sqlspec.adapters.spanner.config:resolve_spanner_config",
            "vertebra.db.adapters.spanner:SpannerConfig",
            {"project_id": "p", "instance_id": "i", "database_id": "d"},
            "spanner://p/i/d",
            id="spanner",
        ),
    ],
)
@pytest.mark.parametrize("source_kind", ["kwargs", "mapping", "dsn", "config", "sync_adapter", "async_adapter"])
def test_gcp_resolve_config_forwards_token_cache(
    engine: str,
    scope: str,
    resolver_path: str,
    cfg_path: str,
    kwargs: dict[str, str],
    dsn: str,
    source_kind: str,
) -> None:
    """Verify GCP config resolvers and SQLSpec adapter configs preserve shared GcpTokenCache instances."""
    res_mod, res_name = resolver_path.split(":")
    cfg_mod, cfg_name = cfg_path.split(":")
    resolver = getattr(import_module(res_mod), res_name)
    cfg_cls = getattr(import_module(cfg_mod), cfg_name)
    case = _get_case(engine)
    pkg = import_module(case.module_path)

    cache = SyncGcpTokenCache({"access_token": f"sqlspec-{engine}-tok"}, [scope], allow_ambient_adc=False)
    if source_kind == "kwargs":
        assert resolver(**kwargs, token_cache=cache).token_cache is cache
    elif source_kind == "mapping":
        assert resolver({**kwargs, "token_cache": cache}).token_cache is cache
    elif source_kind == "dsn":
        assert resolver(dsn, token_cache=cache).token_cache is cache
    elif source_kind == "config":
        assert resolver(cfg_cls(**kwargs), token_cache=cache).token_cache is cache
    elif source_kind == "sync_adapter":
        adapter_sync = getattr(pkg, f"{case.prefix}SyncConfig")(**kwargs, token_cache=cache)
        assert adapter_sync.driver_config.token_cache is cache
    else:
        adapter_async = getattr(pkg, f"{case.prefix}AsyncConfig")(**kwargs, token_cache=cache)
        assert adapter_async.driver_config.token_cache is cache


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
def test_gcp_resolve_last_inserted_id_returns_none(engine: str, mode: Literal["sync", "async"]) -> None:
    """BigQuery and Spanner SQLSpec drivers override resolve_last_inserted_id to return None."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    driver_cls = getattr(pkg, f"{case.prefix}{'Sync' if mode == 'sync' else 'Async'}Driver")
    driver = driver_cls(object())
    assert driver.resolve_last_inserted_id(FakeCursorWithRowId()) is None


@pytest.mark.parametrize("engine", ["sqlite", "mysql"])
@pytest.mark.parametrize("use_custom_serializer", [False, True], ids=["default_serializer", "custom_serializer"])
def test_adapter_driver_profile_and_statement_config_reuse_identity(engine: str, use_custom_serializer: bool) -> None:
    """Verify repeated `driver_profile()` and cached statement configs match and share pipeline keys."""
    core_mod = import_module(f"vertebra.extensions.sqlspec.adapters.{engine}.core")
    profile_fn = core_mod.driver_profile
    first_profile, second_profile = profile_fn(), profile_fn()
    assert first_profile.custom_type_coercions == second_profile.custom_type_coercions
    assert first_profile.custom_type_coercions[type(None)] is second_profile.custom_type_coercions[type(None)]
    assert first_profile.custom_type_coercions[type(None)](None) is None

    def _custom_serializer(value: Any) -> str:
        return str(encode_json(value))

    serializer = _custom_serializer if use_custom_serializer else None
    if engine == "mysql":
        first = core_mod.build_statement_config(json_serializer=serializer)
        second = core_mod.build_statement_config(json_serializer=serializer)
    else:
        first = build_cached_statement_config(engine, profile_fn, json_serializer=serializer)
        second = build_cached_statement_config(engine, profile_fn, json_serializer=serializer)
    first.freeze()
    second.freeze()
    assert first == second and hash(first) == hash(second)
    assert first.parameter_config.type_coercion_map[type(None)] is second.parameter_config.type_coercion_map[type(None)]
    assert first.parameter_config.type_coercion_map[type(None)](None) is None

    registry = StatementPipelineRegistry()
    first_proc, second_proc = registry.resolve_processor(first), registry.resolve_processor(second)
    assert first_proc is not None and first_proc is second_proc
    assert registry._fingerprint_config(first) == registry._fingerprint_config(second)
    assert len(registry._pipelines) == 1

    if engine == "sqlite" and not use_custom_serializer:
        default_first, default_second = core_mod.default_statement_config(), core_mod.default_statement_config()
        default_first.freeze()
        default_second.freeze()
        assert default_first == default_second and hash(default_first) == hash(default_second)
        assert registry.resolve_processor(default_first) is registry.resolve_processor(default_second)


@pytest.mark.parametrize(
    "probe",
    [
        pytest.param(
            "import sys; import vertebra.extensions.sqlspec.adapters.bigquery as bq; "
            "cfg = bq.BigQuerySyncConfig(project_id='p', dataset_id='d'); "
            "assert cfg.project_id == 'p' and 'pyarrow' not in sys.modules",
            id="bigquery",
        ),
        pytest.param(
            "import sys; import vertebra.extensions.sqlspec.adapters.spanner as sp; "
            "cfg = sp.SpannerSyncConfig(project_id='p', instance_id='i', database_id='d'); "
            "acfg = sp.SpannerAsyncConfig(project_id='p', instance_id='i', database_id='d'); "
            "assert cfg.dialect == 'spanner' and acfg.dialect == 'spanner' and 'pyarrow' not in sys.modules",
            id="spanner",
        ),
    ],
)
def test_adapter_cloud_config_import_does_not_eagerly_import_pyarrow(probe: str) -> None:
    """Verify BigQuery and Spanner config imports do not eagerly load ``pyarrow``."""
    proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize("engine", ["bigquery", "spanner"])
@pytest.mark.parametrize("method_name", ["select_to_arrow", "load_from_arrow"])
async def test_adapter_cloud_arrow_missing_pyarrow_raises_missing_dependency_error(
    engine: str,
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    """Verify BigQuery and Spanner Arrow methods raise ``MissingDependencyError`` naming ``arrow`` without ``pyarrow``."""
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    cfg_cls: Any = getattr(pkg, f"{case.prefix}{'Async' if mode == 'async' else 'Sync'}Config")
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    if engine == "bigquery":
        cfg = cfg_cls(project_id="proj-test", dataset_id="ds_test", connection_instance=conn)
    else:
        cfg = cfg_cls(
            project_id="proj-spanner", instance_id="inst-spanner", database_id="db-spanner", connection_instance=conn
        )
    async with enter_context(mode, cfg.provide_session()) as driver:
        with pytest.raises(MissingDependencyError, match="arrow"):
            if method_name == "select_to_arrow":
                await settle(mode, driver.select_to_arrow("SELECT 1"))
            else:
                await settle(mode, driver.load_from_arrow("items", b"arrow-bytes"))


@pytest.mark.parametrize("case", tuple(ENGINE_CASES.values()), ids=lambda c: c.engine)
def test_adapter_zero_replica_config_disables_read_routing_and_derive_pool_is_non_mutating(
    case: AdapterContractCase,
    mode: Literal["sync", "async"],
) -> None:
    """Verify zero-replica configs disable read routing and ``derive_pool`` clones without mutating parents."""
    pkg = import_module(case.module_path)
    cfg_cls: Any = getattr(pkg, f"{case.prefix}{'Async' if mode == 'async' else 'Sync'}Config")
    kwargs = dict(case.async_config_kwargs if mode == "async" else case.sync_config_kwargs)
    cfg = cfg_cls(**kwargs)
    assert cfg.supports_read_routing is False

    original_bind_key = cfg.bind_key
    original_conn_cfg = dict(cfg.connection_config)
    derived = cfg.derive_pool(bind_key=f"{case.engine}_derived")
    assert derived is not cfg
    assert derived.bind_key == f"{case.engine}_derived"
    assert derived.supports_read_routing is False
    assert cfg.bind_key == original_bind_key
    assert cfg.connection_config == original_conn_cfg


@pytest.mark.parametrize("engine", ["postgres", "oracle", "spanner"])
def test_adapter_core_reexports_shared_map_native_database_exception(engine: str) -> None:
    """Verify ``adapters/{postgres,oracle,spanner}/core.py`` re-export the shared ``driver._helpers`` mapper."""
    core_mod = import_module(f"vertebra.extensions.sqlspec.adapters.{engine}.core")
    assert core_mod.map_native_database_exception is shared_mapper
    assert "map_native_database_exception" in core_mod.__all__


_LAZY_EXPORT_PACKAGES: tuple[str, ...] = (
    "vertebra.extensions.sqlspec",
    "vertebra.extensions.sqlspec.adapters",
    "vertebra.extensions.sqlspec.adapters.bigquery",
    "vertebra.extensions.sqlspec.adapters.databricks",
    "vertebra.extensions.sqlspec.adapters.datafusion",
    "vertebra.extensions.sqlspec.adapters.db2",
    "vertebra.extensions.sqlspec.adapters.duckdb",
    "vertebra.extensions.sqlspec.adapters.mssql",
    "vertebra.extensions.sqlspec.adapters.mysql",
    "vertebra.extensions.sqlspec.adapters.oracle",
    "vertebra.extensions.sqlspec.adapters.postgres",
    "vertebra.extensions.sqlspec.adapters.spanner",
    "vertebra.extensions.sqlspec.adapters.sqlite",
    "vertebra.extensions.sqlspec.adapters.sybase",
)


@pytest.mark.parametrize("package_name", _LAZY_EXPORT_PACKAGES)
def test_grouped_lazy_exports_resolve_every_all_symbol(package_name: str) -> None:
    """Verify every ``__all__`` symbol across all 14 SQLSpec packages resolves cleanly."""
    module = import_module(package_name)
    exports = cast("tuple[str, ...]", module.__all__)
    assert len(exports) > 0
    for name in exports:
        value = getattr(module, name)
        assert value is not None, f"{package_name}.{name} resolved to None"
    dir_entries = set(dir(module))
    assert set(exports).issubset(dir_entries)
