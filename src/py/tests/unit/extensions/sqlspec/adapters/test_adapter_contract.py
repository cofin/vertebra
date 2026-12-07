"""Engine-parametrized contract tests for Vertebra SQLSpec adapters."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING, Any

import pytest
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
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import AsyncMigrationRunner, SyncMigrationRunner
from sqlspec.utils.adapters import resolve_adapter_name, resolve_extension_store_class

from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    GoogleCloudAuthError,
    NotSupportedError,
    SpannerAbortedError,
    SpannerError,
)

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


@dataclass(frozen=True, slots=True)
class AdapterContractCase:
    """Declarative per-engine contract specification shared across SQLSpec adapter tests."""

    engine: str
    prefix: str
    adapter_name: str
    dialect: str
    wrong_adapter_engine: str
    sync_config_kwargs: Mapping[str, Any]
    async_config_kwargs: Mapping[str, Any]
    exception_cases_factory: Callable[[], tuple[tuple[BaseException, type[Exception] | None], ...]]
    extra_lazy_exports: tuple[tuple[str, str], ...] = ()

    @property
    def module_path(self) -> str:
        """Return the adapter package import path."""
        return f"vertebra.extensions.sqlspec.adapters.{self.engine}"

    @property
    def optional_package(self) -> str:
        """Return the optional native driver extension module name for this engine."""
        return f"vertebra._{self.engine}"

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

    def make_sync_config(self, **overrides: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", f"{self.prefix}SyncConfig")
        return config_cls(**{**self.sync_config_kwargs, **overrides})

    def make_async_config(self, **overrides: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec config with optional overrides."""
        config_cls = self.load_symbol("config", f"{self.prefix}AsyncConfig")
        return config_cls(**{**self.async_config_kwargs, **overrides})

    def make_sync_driver(self, connection: Any) -> Any:
        """Instantiate the engine's synchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}SyncDriver")
        return driver_cls(connection)

    def make_async_driver(self, connection: Any) -> Any:
        """Instantiate the engine's asynchronous SQLSpec driver bound to ``connection``."""
        driver_cls = self.load_symbol("driver", f"{self.prefix}AsyncDriver")
        return driver_cls(connection)

    def load_reconcile_module(self) -> ModuleType:
        """Import and return the engine's ``reconcile`` module."""
        return import_module(f"{self.module_path}.reconcile")

    def load_exception_mapper(self) -> Callable[[BaseException], Exception | None]:
        """Import and return the engine's native exception mapper."""
        mapper: Callable[[BaseException], Exception | None] = self.load_symbol(
            "core",
            f"map_{self.engine}_exception",
        )
        return mapper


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
        extra_lazy_exports=(("BigQueryConnectionShim", "core"),),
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
        extra_lazy_exports=(
            ("SpangresSyncConfig", "config"),
            ("SpangresAsyncConfig", "config"),
            ("SpannerConnectionShim", "core"),
            ("SpannerConnectionBatch", "core"),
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
def test_adapter_registration_and_lazy_exports(engine: str) -> None:
    """Verify PEP 562 lazy exports, adapter registration, dialect, and core extension store wiring."""
    case = _get_case(engine)
    pkg = import_module(case.module_path)
    for symbol, submodule in case.lazy_exports:
        defining_mod = import_module(f"{case.module_path}.{submodule}")
        assert getattr(pkg, symbol) is getattr(defining_mod, symbol)
    with pytest.raises(AttributeError):
        _ = pkg.NonExistentAdapterSymbol

    sync_adk_cls = case.load_symbol("adk", f"{case.prefix}SyncADKStore")
    async_adk_cls = case.load_symbol("adk", f"{case.prefix}AsyncADKStore")
    events_cls = case.load_symbol("events", f"{case.prefix}EventQueueStore")
    litestar_cls = case.load_symbol("litestar", f"{case.prefix}LitestarStore")

    for cfg, expected_adk_cls in (
        (case.make_sync_config(), sync_adk_cls),
        (case.make_async_config(), async_adk_cls),
    ):
        assert resolve_adapter_name(cfg) == case.adapter_name
        assert cfg.dialect == case.dialect
        assert (
            resolve_extension_store_class(cfg, extension="adk", store_attr="adk_store_class", store_suffix="ADKStore")
            is expected_adk_cls
        )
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
def test_adapter_migrations_discovery(engine: str, tmp_path: Path) -> None:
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
