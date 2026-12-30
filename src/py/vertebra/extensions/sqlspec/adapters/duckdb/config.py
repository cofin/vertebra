"""DuckDB synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.duckdb.config import DuckDBSecretConfig
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.duckdb.core import build_connection_config, build_statement_config
from vertebra.extensions.sqlspec.adapters.duckdb.driver import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
)
from vertebra.extensions.sqlspec.driver.config import AdapterLifecycleMixin
from vertebra.extensions.sqlspec.driver.contexts import (
    AdapterAsyncConnectionContext,
    AdapterAsyncSessionContext,
    AdapterSyncConnectionContext,
    AdapterSyncSessionContext,
    is_unopened_native_driver,
    record_exit_exception,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.text import quote_identifier, validate_identifier

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncDuckDBDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncDuckDBDriver]
    _SyncSessionBase = AdapterSyncSessionContext[DuckDBSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[DuckDBAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "DuckDBAsyncConfig",
    "DuckDBAsyncConnectionContext",
    "DuckDBAsyncSessionContext",
    "DuckDBConnectionParams",
    "DuckDBDriverFeatures",
    "DuckDBPoolParams",
    "DuckDBSyncConfig",
    "DuckDBSyncConnectionContext",
    "DuckDBSyncSessionContext",
)

_logger = logging.getLogger(__name__)
_SYSTEM_DATABASES: frozenset[str] = frozenset({"memory", "system", "temp"})
_DUCKDB_DATABASES_SQL = "SELECT database_name FROM duckdb_databases() WHERE NOT internal"
_DUCKDB_CURRENT_DB_SQL = "SELECT current_database() AS db"
_DUCKDB_TEMP_MACROS_SQL = (
    "SELECT function_name, function_type FROM duckdb_functions() WHERE database_name = 'temp' AND NOT internal"
)
_DUCKDB_TEMP_OBJECT_QUERIES: tuple[tuple[str, str, str], ...] = (
    ("SELECT view_name FROM duckdb_views() WHERE temporary AND NOT internal", "view_name", "VIEW"),
    ("SELECT table_name FROM duckdb_tables() WHERE temporary", "table_name", "TABLE"),
    ("SELECT sequence_name FROM duckdb_sequences() WHERE temporary", "sequence_name", "SEQUENCE"),
)


class DuckDBConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `DuckDBSyncConfig` and `DuckDBAsyncConfig`."""

    database: NotRequired[str]
    """Target database name, catalog, or file path."""
    path: NotRequired[str]
    """Filesystem path to the local database file."""
    db: NotRequired[str]
    """Alternative database name alias."""
    file: NotRequired[str]
    """Database file path alias."""
    url: NotRequired[str]
    """DuckDB connection URL string."""
    dsn: NotRequired[str]
    """DuckDB connection DSN string."""
    memory_id: NotRequired[str]
    """Shared named in-memory DuckDB identifier."""
    read_only: NotRequired[bool]
    """Open the database connection in read-only mode."""
    config: NotRequired[dict[str, Any]]
    """Raw DuckDB configuration settings dictionary."""
    memory_limit: NotRequired[str | int]
    """DuckDB per-instance memory limit string or megabytes."""
    memory_limit_mb: NotRequired[int]
    """DuckDB per-instance memory limit in megabytes."""
    threads: NotRequired[int]
    """Worker thread count allocated to DuckDB execution."""
    temp_directory: NotRequired[str | None]
    """Spill directory path for DuckDB out-of-core execution."""
    parquet_metadata_cache: NotRequired[bool]
    """Enable in-memory Parquet metadata caching in DuckDB."""
    httpfs_connection_caching: NotRequired[bool]
    """Reuse HTTP/S3 keep-alive connections across DuckDB reads."""
    enable_http_metadata_cache: NotRequired[bool]
    """Enable HTTP metadata caching in DuckDB httpfs."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class DuckDBPoolParams(DuckDBConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending `DuckDBConnectionParams`."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    pool_min_size: NotRequired[int]
    """Alias for minimum warm pool connections."""
    pool_max_size: NotRequired[int]
    """Alias for maximum pool connections."""
    pool_recycle: NotRequired[int]
    """Maximum connection lifetime in seconds before recycling."""
    pool_recycle_seconds: NotRequired[int]
    """Alias for connection recycle lifetime in seconds."""
    health_check_interval: NotRequired[float]
    """Interval in seconds between idle connection health checks."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""


class DuckDBDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for DuckDB SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    extensions: NotRequired[Sequence[str | Mapping[str, Any]]]
    """DuckDB extensions to install or load on startup."""
    secrets: NotRequired[Sequence[DuckDBSecretConfig | Mapping[str, Any]]]
    """DuckDB CREATE SECRET definitions configured on startup."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    enable_numpy_arrays: NotRequired[bool]
    """Return numeric DuckDB vector columns as NumPy arrays."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""
    enable_uuid_conversion: NotRequired[bool]
    """Convert UUID strings/bytes into Python ``uuid.UUID`` objects."""
    enable_statement_profiling: NotRequired[bool]
    """Enable DuckDB per-query JSON profiling output."""
    extension_flags: NotRequired[dict[str, Any]]
    """Boolean feature toggles controlling extension behaviors."""


class DuckDBSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring DuckDB drivers/leases and running lifecycle hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DuckDB"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _check_closed_on_cleanup: ClassVar[bool] = True

    def _on_first_acquire(self, conn: Any) -> None:
        self._capture_baseline_databases_sync(conn, self._config)
        self._apply_duckdb_extensions_sync(conn, self._config)
        self._apply_duckdb_secrets_sync(conn, self._config)

    def _reset_conn(self, conn: Any) -> None:
        self._reset_duckdb_connection_sync(conn, self._config)

    @staticmethod
    def _apply_duckdb_extensions_sync(conn: Any, config: Any) -> None:
        """Load configured `driver_features['extensions']` synchronously when not already loaded."""
        extensions = config.driver_features.get("extensions")
        if not extensions or not callable(getattr(conn, "execute", None)):
            return
        for entry in extensions:
            if _extension_already_configured(conn, entry):
                continue
            load_sql, install_sql, required = _render_extension_statements(entry)
            if not load_sql:
                continue
            try:
                conn.execute(load_sql)
            except Exception:
                if install_sql == load_sql:
                    if required:
                        raise
                    continue
                try:
                    conn.execute(install_sql)
                except Exception:
                    if required:
                        raise

    @staticmethod
    def _resolve_sync_secret_values(secret: DuckDBSecretConfig) -> Mapping[str, Any] | None:
        if secret.value_provider is None:
            return None
        provided = secret.value_provider()
        if inspect.isawaitable(provided):
            msg = "Async secret value_provider cannot be invoked on a synchronous DuckDB connection"
            raise TypeError(msg)
        return provided

    @staticmethod
    def _apply_duckdb_secrets_sync(conn: Any, config: Any) -> None:
        """Provision `driver_features['secrets']` and refresh native dynamic secrets synchronously."""
        secrets = config.driver_features.get("secrets")
        if secrets and callable(getattr(conn, "execute", None)):
            for raw_secret in secrets:
                secret = DuckDBSecretConfig.from_mapping(raw_secret)
                if _secret_already_configured(conn, secret):
                    continue
                try:
                    dynamic_values = DuckDBSyncConnectionContext._resolve_sync_secret_values(secret)
                    conn.execute(secret.to_create_secret_sql(dynamic_values))
                except Exception:
                    if secret.required:
                        raise
        refresh_fn = getattr(conn, "refresh_secrets", None)
        if callable(refresh_fn) and getattr(conn, "_dynamic_secrets", None):
            refresh_fn(force=False)

    @staticmethod
    def _capture_baseline_databases_sync(conn: Any, config: Any) -> None:
        """Capture baseline attached DuckDB database names and default catalog on first connection init."""
        baselines = _baseline_registry_if_needed(conn, config)
        if baselines is None:
            return
        db_rows = conn.select(_DUCKDB_DATABASES_SQL)
        cur_rows = conn.select(_DUCKDB_CURRENT_DB_SQL)
        _store_baseline_databases(baselines, conn, db_rows, cur_rows)

    @staticmethod
    def _reset_duckdb_connection_sync(conn: Any, config: Any) -> None:
        """Drop temp objects, detach extra databases, and reset session settings synchronously."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            reset_fn()
            return
        execute_fn = getattr(conn, "execute", None)
        if not callable(execute_fn) or is_unopened_native_driver(conn, check_closed=True):
            return
        primary_exc: BaseException | None = None
        if callable(getattr(conn, "select", None)):
            try:
                for stmt in _collect_temp_macro_drops(conn.select(_DUCKDB_TEMP_MACROS_SQL)):
                    execute_fn(stmt)
            except BaseException as exc:
                _logger.debug("DuckDB temp macro cleanup failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "DuckDB temp macro cleanup failed")
            for query, key, keyword in _DUCKDB_TEMP_OBJECT_QUERIES:
                try:
                    for stmt in _collect_temp_object_drops(conn.select(query), key, keyword):
                        execute_fn(stmt)
                except BaseException as exc:
                    _logger.debug("DuckDB temp %s cleanup failed", keyword.lower(), exc_info=True)
                    primary_exc = record_exit_exception(
                        primary_exc, exc, f"DuckDB temp {keyword.lower()} cleanup failed"
                    )
            baselines: dict[int, tuple[frozenset[str], str]] | None = getattr(config, "_baseline_databases", None)
            baseline = baselines.get(id(conn)) if baselines is not None else None
            if baseline is not None:
                names, default_db = baseline
                if default_db:
                    try:
                        execute_fn(f"USE {quote_identifier(default_db)}")
                    except BaseException as exc:
                        _logger.debug("DuckDB default database restore failed", exc_info=True)
                        primary_exc = record_exit_exception(primary_exc, exc, "DuckDB default database restore failed")
                try:
                    for stmt in _collect_detach_statements(conn.select(_DUCKDB_DATABASES_SQL), names):
                        execute_fn(stmt)
                except BaseException as exc:
                    _logger.debug("DuckDB database detach failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "DuckDB database detach failed")
        for stmt in _baseline_reset_statements(config):
            try:
                execute_fn(stmt)
            except BaseException as exc:
                _logger.debug("DuckDB reset statement failed (%s)", stmt, exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, f"DuckDB reset statement failed ({stmt})")
        if primary_exc is not None:
            raise primary_exc


class DuckDBAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring DuckDB drivers/leases and running lifecycle hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DuckDB"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _check_closed_on_cleanup: ClassVar[bool] = True

    async def _on_first_acquire(self, conn: Any) -> None:
        await self._capture_baseline_databases_async(conn, self._config)
        await self._apply_duckdb_extensions_async(conn, self._config)
        await self._apply_duckdb_secrets_async(conn, self._config)

    async def _reset_conn(self, conn: Any) -> None:
        await self._reset_duckdb_connection_async(conn, self._config)

    @staticmethod
    async def _apply_duckdb_extensions_async(conn: Any, config: Any) -> None:
        """Load configured `driver_features['extensions']` asynchronously when not already loaded."""
        extensions = config.driver_features.get("extensions")
        if not extensions or not callable(getattr(conn, "execute", None)):
            return
        for entry in extensions:
            if _extension_already_configured(conn, entry):
                continue
            load_sql, install_sql, required = _render_extension_statements(entry)
            if not load_sql:
                continue
            try:
                res = conn.execute(load_sql)
                if inspect.isawaitable(res):
                    await res
            except Exception:
                if install_sql == load_sql:
                    if required:
                        raise
                    continue
                try:
                    res = conn.execute(install_sql)
                    if inspect.isawaitable(res):
                        await res
                except Exception:
                    if required:
                        raise

    @staticmethod
    async def _apply_duckdb_secrets_async(conn: Any, config: Any) -> None:
        """Provision `driver_features['secrets']` and refresh native dynamic secrets asynchronously."""
        secrets = config.driver_features.get("secrets")
        if secrets and callable(getattr(conn, "execute", None)):
            for raw_secret in secrets:
                secret = DuckDBSecretConfig.from_mapping(raw_secret)
                if _secret_already_configured(conn, secret):
                    continue
                dynamic_values: Mapping[str, Any] | None = None
                try:
                    if secret.value_provider is not None:
                        provided = secret.value_provider()
                        if inspect.isawaitable(provided):
                            provided = await provided
                        dynamic_values = provided
                    res = conn.execute(secret.to_create_secret_sql(dynamic_values))
                    if inspect.isawaitable(res):
                        await res
                except Exception:
                    if secret.required:
                        raise
        refresh_fn = getattr(conn, "refresh_secrets", None)
        if callable(refresh_fn) and getattr(conn, "_dynamic_secrets", None):
            refresh_res = refresh_fn(force=False)
            if inspect.isawaitable(refresh_res):
                await refresh_res

    @staticmethod
    async def _capture_baseline_databases_async(conn: Any, config: Any) -> None:
        """Asynchronously capture baseline attached DuckDB database names and default catalog."""
        baselines = _baseline_registry_if_needed(conn, config)
        if baselines is None:
            return
        db_rows = conn.select(_DUCKDB_DATABASES_SQL)
        if inspect.isawaitable(db_rows):
            db_rows = await db_rows
        cur_rows = conn.select(_DUCKDB_CURRENT_DB_SQL)
        if inspect.isawaitable(cur_rows):
            cur_rows = await cur_rows
        _store_baseline_databases(baselines, conn, db_rows, cur_rows)

    @staticmethod
    async def _reset_duckdb_connection_async(conn: Any, config: Any) -> None:
        """Drop temp objects, detach extra databases, and reset session settings asynchronously."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            res = reset_fn()
            if inspect.isawaitable(res):
                await shield_cleanup(res)
            return
        execute_fn = getattr(conn, "execute", None)
        if not callable(execute_fn) or is_unopened_native_driver(conn, check_closed=True):
            return
        primary_exc: BaseException | None = None
        if callable(getattr(conn, "select", None)):
            try:
                macro_rows = conn.select(_DUCKDB_TEMP_MACROS_SQL)
                if inspect.isawaitable(macro_rows):
                    macro_rows = await shield_cleanup(macro_rows)
                for stmt in _collect_temp_macro_drops(macro_rows):
                    drop_res = execute_fn(stmt)
                    if inspect.isawaitable(drop_res):
                        await shield_cleanup(drop_res)
            except BaseException as exc:
                _logger.debug("DuckDB async temp macro cleanup failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "DuckDB async temp macro cleanup failed")
            for query, key, keyword in _DUCKDB_TEMP_OBJECT_QUERIES:
                try:
                    rows = conn.select(query)
                    if inspect.isawaitable(rows):
                        rows = await shield_cleanup(rows)
                    for stmt in _collect_temp_object_drops(rows, key, keyword):
                        drop_res = execute_fn(stmt)
                        if inspect.isawaitable(drop_res):
                            await shield_cleanup(drop_res)
                except BaseException as exc:
                    _logger.debug("DuckDB async temp %s cleanup failed", keyword.lower(), exc_info=True)
                    primary_exc = record_exit_exception(
                        primary_exc, exc, f"DuckDB async temp {keyword.lower()} cleanup failed"
                    )
            baselines: dict[int, tuple[frozenset[str], str]] | None = getattr(config, "_baseline_databases", None)
            baseline = baselines.get(id(conn)) if baselines is not None else None
            if baseline is not None:
                names, default_db = baseline
                if default_db:
                    try:
                        use_res = execute_fn(f"USE {quote_identifier(default_db)}")
                        if inspect.isawaitable(use_res):
                            await shield_cleanup(use_res)
                    except BaseException as exc:
                        _logger.debug("DuckDB async default database restore failed", exc_info=True)
                        primary_exc = record_exit_exception(
                            primary_exc, exc, "DuckDB async default database restore failed"
                        )
                try:
                    db_rows = conn.select(_DUCKDB_DATABASES_SQL)
                    if inspect.isawaitable(db_rows):
                        db_rows = await shield_cleanup(db_rows)
                    for stmt in _collect_detach_statements(db_rows, names):
                        detach_res = execute_fn(stmt)
                        if inspect.isawaitable(detach_res):
                            await shield_cleanup(detach_res)
                except BaseException as exc:
                    _logger.debug("DuckDB async database detach failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "DuckDB async database detach failed")
        for stmt in _baseline_reset_statements(config):
            try:
                res = execute_fn(stmt)
                if inspect.isawaitable(res):
                    await shield_cleanup(res)
            except BaseException as exc:
                _logger.debug("DuckDB async reset statement failed (%s)", stmt, exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, f"DuckDB async reset statement failed ({stmt})")
        if primary_exc is not None:
            raise primary_exc


class DuckDBSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `DuckDBSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = DuckDBSyncConnectionContext
    _engine_label: ClassVar[str] = "DuckDB"


class DuckDBAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `DuckDBAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = DuckDBAsyncConnectionContext
    _engine_label: ClassVar[str] = "DuckDB"


class _DuckDBConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O DuckDB configuration, replica validation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_duckdb"
    dialect: ClassVar[str] = "duckdb"
    _config_cls: ClassVar[type[DuckDBConfig]] = DuckDBConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.events",
        "DuckDBEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.duckdb.litestar",
        "DuckDBLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DuckDBConnectionParams": DuckDBConnectionParams,
        "DuckDBDriverFeatures": DuckDBDriverFeatures,
        "DuckDBPoolParams": DuckDBPoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"min_size", "max_size", "pool_recycle", "share_pool"})
    _POOL_KEY_ALIASES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("min_size", "pool_min_size"),
        ("max_size", "pool_max_size"),
        ("pool_recycle", "pool_recycle_seconds"),
    )
    _DUCKDB_URL_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn")
    _REMOTE_PREFIXES: ClassVar[tuple[str, ...]] = ("md:", "motherduck:", "s3://", "gcs://", "http://", "https://")

    if TYPE_CHECKING:
        driver_config: DuckDBConfig
        _baseline_databases: dict[int, tuple[frozenset[str], str]]
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DuckDBConfig | DuckDBConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DuckDBConnectionParams | DuckDBPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DuckDBDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize DuckDB SQLSpec configuration preserving isolated `:memory:<name>` DBs."""
        effective_share_pool = share_pool
        if effective_share_pool is None and isinstance(config, DuckDBConfig):
            preview_conn = dict(connection_config) if isinstance(connection_config, Mapping) else {}
            preview_conn.update({k: v for k, v in kwargs.items() if k in self._POOL_ONLY_KEYS})
            if (
                "database" not in preview_conn
                and "path" not in preview_conn
                and not any(k in preview_conn for k in self._DUCKDB_URL_KEYS)
            ):
                resolved_target = config.resolved_path()
                effective_share_pool = self._resolve_share_pool(
                    None,
                    {**preview_conn, "database": resolved_target, "path": resolved_target},
                )
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features, _ = self._prepare_adapter_setup(
            config,
            build_fn=build_connection_config,
            share_pool=effective_share_pool,
            broker=broker,
            connection_config=connection_config,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
            allow_str_path=True,
        )
        if (
            "database" not in normalized_conn
            and "path" not in normalized_conn
            and not any(k in normalized_conn for k in self._DUCKDB_URL_KEYS)
        ):
            resolved_target = resolved_cfg.resolved_path()
            normalized_conn["database"] = resolved_target
            normalized_conn["path"] = str(resolved_cfg.path if resolved_cfg.path != ":memory:" else resolved_target)
        elif "database" in normalized_conn and "path" not in normalized_conn:
            normalized_conn["path"] = str(resolved_cfg.path)
        elif "path" in normalized_conn and "database" not in normalized_conn:
            normalized_conn["database"] = str(resolved_cfg.database)
        if "read_only" not in normalized_conn and resolved_cfg.read_only:
            normalized_conn["read_only"] = True

        resolved_stmt_cfg = statement_config
        if resolved_stmt_cfg is None and callable(features.get("json_serializer")):
            resolved_stmt_cfg = build_statement_config(json_serializer=features["json_serializer"])
        self._baseline_databases = {}
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=resolved_stmt_cfg,
            connection_config=normalized_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this DuckDB configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        driver_cfg = self.driver_config
        merged_conn: dict[str, Any] = {
            "database": driver_cfg.resolved_path(),
            "path": str(driver_cfg.path if driver_cfg.path != ":memory:" else driver_cfg.resolved_path()),
            "read_only": bool(driver_cfg.read_only),
            "memory_limit_mb": int(driver_cfg.memory_limit_mb),
            "threads": int(driver_cfg.threads),
            "parquet_metadata_cache": bool(driver_cfg.parquet_metadata_cache),
            "httpfs_connection_caching": bool(driver_cfg.httpfs_connection_caching),
            "enable_http_metadata_cache": bool(driver_cfg.enable_http_metadata_cache),
            "pool_min_size": int(driver_cfg.pool_min_size),
            "pool_max_size": int(driver_cfg.pool_max_size),
            "statement_cache_size": int(driver_cfg.statement_cache_size),
        }
        if driver_cfg.temp_directory is not None:
            merged_conn["temp_directory"] = driver_cfg.temp_directory
        if driver_cfg.config:
            merged_conn["config"] = dict(driver_cfg.config)
        if driver_cfg.extensions:
            merged_conn["extensions"] = driver_cfg.extensions
        if driver_cfg.secrets:
            merged_conn["secrets"] = driver_cfg.secrets
        if driver_cfg.init_statements:
            merged_conn["init_statements"] = driver_cfg.init_statements

        merged_conn.update(self.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        extra_updates: dict[str, Any] = dict(conn_overrides) if isinstance(conn_overrides, Mapping) else {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features:
                merged_features[key] = value
            else:
                extra_updates[key] = value

        if any(alias in extra_updates for alias in self._DUCKDB_URL_KEYS):
            for alias in (*self._DUCKDB_URL_KEYS, "database", "path", "db", "file", "memory_id"):
                merged_conn.pop(alias, None)
        elif any(key in extra_updates for key in ("database", "path", "db", "file", "memory_id")):
            for alias in self._DUCKDB_URL_KEYS:
                merged_conn.pop(alias, None)
            if "database" in extra_updates and "path" not in extra_updates:
                merged_conn["path"] = str(extra_updates["database"])
            elif "path" in extra_updates and "database" not in extra_updates:
                merged_conn["database"] = str(extra_updates["path"])

        merged_conn.update(extra_updates)
        is_replica = bool(overrides.get("is_replica", False))
        if is_replica:
            self._validate_replica_config(self.connection_config, merged_conn, primary_driver_cfg=driver_cfg)

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
                is_replica=is_replica,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return DuckDB adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _on_pool_close(self) -> None:
        """Clear tracked DuckDB connection initialization and baseline database state."""
        self._initialized_conns.clear()
        self._baseline_databases.clear()

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build DuckDB replica overrides rejecting invalid `:memory:` loops and preserving read-only access."""
        if isinstance(spec_input, bool):
            msg = "DuckDB replicas require a separate snapshot path or remote database"
            raise ImproperConfigurationError(msg)

        primary_cfg = getattr(self, "driver_config", None)
        if isinstance(spec_input, str):
            endpoint = spec_input.strip()
            if not endpoint:
                msg = "DuckDB replicas require a persistent snapshot or remote database"
                raise ImproperConfigurationError(msg)
            connection: dict[str, Any] = (
                {"url": endpoint, "read_only": True}
                if "://" in endpoint
                else {"database": endpoint, "path": endpoint, "read_only": True}
            )
            self._validate_replica_config(self.connection_config, connection, primary_driver_cfg=primary_cfg)
            return {"connection_config_overrides": connection}

        raw = dict(spec_input)
        if "connection_config_overrides" in raw or "driver_features_overrides" in raw:
            conn_overrides = dict(raw.get("connection_config_overrides", {}))
            merged_check = {**self.connection_config, **conn_overrides}
            if "read_only" not in conn_overrides and "read_only" not in raw:
                conn_overrides["read_only"] = True
                merged_check["read_only"] = True
                raw["connection_config_overrides"] = conn_overrides
            elif "read_only" in raw and "read_only" not in conn_overrides:
                conn_overrides["read_only"] = bool(raw["read_only"])
                merged_check["read_only"] = bool(raw["read_only"])
                raw["connection_config_overrides"] = conn_overrides
            self._validate_replica_config(self.connection_config, merged_check, primary_driver_cfg=primary_cfg)
            return raw

        meta = self._build_mapping_replica_overrides(raw)
        conn_updates = dict(meta.get("connection_config_overrides", {}))
        conn_updates.setdefault("read_only", True)
        if "database" in conn_updates and "path" not in conn_updates:
            conn_updates["path"] = str(conn_updates["database"])
        elif "path" in conn_updates and "database" not in conn_updates:
            conn_updates["database"] = str(conn_updates["path"])

        self._validate_replica_config(
            self.connection_config, {**self.connection_config, **conn_updates}, primary_driver_cfg=primary_cfg
        )
        meta["connection_config_overrides"] = conn_updates
        return meta

    @classmethod
    def _extract_target(cls, source: Mapping[str, Any]) -> str:
        """Resolve the effective DuckDB database target path or URI from a parameter mapping."""
        memory_id = source.get("memory_id")
        if isinstance(memory_id, str) and memory_id.strip():
            return f":memory:{memory_id.strip()}"
        for key in ("database", "db", "path", "file"):
            val = source.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        for alias in cls._DUCKDB_URL_KEYS:
            url_val = source.get(alias)
            if isinstance(url_val, str) and url_val.strip():
                raw = url_val.strip()
                if "://" in raw:
                    parsed = urlparse(raw)
                    if parsed.netloc == ":memory:" or (
                        not parsed.netloc and parsed.path in ("", "/", "/:memory:", ":memory:")
                    ):
                        return ":memory:"
                    if parsed.netloc:
                        return f"{parsed.netloc}{parsed.path}"
                    return parsed.path[1:] if parsed.path.startswith("//") else parsed.path.lstrip("/")
                return raw
        return ""

    @staticmethod
    def _is_in_memory_target(target: str) -> bool:
        """Return whether `target` names an in-memory DuckDB catalog."""
        cleaned = target.strip()
        return not cleaned or cleaned.startswith(":memory:") or cleaned == "memory"

    @classmethod
    def _validate_replica_config(
        cls,
        primary_config: Mapping[str, Any],
        replica_config: Mapping[str, Any],
        *,
        primary_driver_cfg: DuckDBConfig | None = None,
    ) -> None:
        """Reject in-memory replica loops and incompatible read-only access to the primary file."""
        target = cls._extract_target(replica_config)
        if cls._is_in_memory_target(target):
            msg = "DuckDB replicas require a persistent snapshot or remote database"
            raise ImproperConfigurationError(msg)

        primary_target = cls._extract_target(primary_config)
        if not primary_target and primary_driver_cfg is not None:
            primary_target = primary_driver_cfg.resolved_path()
        primary_read_only = bool(
            primary_config.get("read_only", primary_driver_cfg.read_only if primary_driver_cfg is not None else False)
        )
        if (
            target.startswith(cls._REMOTE_PREFIXES)
            or primary_target.startswith(cls._REMOTE_PREFIXES)
            or primary_read_only
        ):
            return
        if (
            not cls._is_in_memory_target(primary_target)
            and Path(target).expanduser().resolve() == Path(primary_target).expanduser().resolve()
        ):
            msg = "A DuckDB read replica cannot open the read-write primary file; use a separate snapshot"
            raise ImproperConfigurationError(msg)


class DuckDBSyncConfig(
    _DuckDBConfigMixin,
    SyncAdapterConfig[DuckDBConfig, SyncDuckDBDriver, SyncDuckDBDriver, DuckDBSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncDuckDBDriver`."""

    __slots__ = ("_baseline_databases", "_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDuckDBDriver
    _driver_cls: ClassVar[type[SyncDuckDBDriver]] = SyncDuckDBDriver
    driver_type: ClassVar[type[DuckDBSyncDriver]] = DuckDBSyncDriver
    _connection_context_class: ClassVar[type[Any]] = DuckDBSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DuckDBSyncSessionContext


class DuckDBAsyncConfig(
    _DuckDBConfigMixin,
    AsyncAdapterConfig[DuckDBConfig, AsyncDuckDBDriver, AsyncDuckDBDriver, DuckDBAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncDuckDBDriver`."""

    __slots__ = ("_baseline_databases", "_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDuckDBDriver
    _driver_cls: ClassVar[type[AsyncDuckDBDriver]] = AsyncDuckDBDriver
    driver_type: ClassVar[type[DuckDBAsyncDriver]] = DuckDBAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DuckDBAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DuckDBAsyncSessionContext


def _baseline_registry_if_needed(conn: Any, config: Any) -> dict[int, tuple[frozenset[str], str]] | None:
    baselines: dict[int, tuple[frozenset[str], str]] | None = getattr(config, "_baseline_databases", None)
    if (
        baselines is None
        or id(conn) in baselines
        or not callable(getattr(conn, "select", None))
        or is_unopened_native_driver(conn, check_closed=True)
    ):
        return None
    return baselines


def _store_baseline_databases(
    baselines: dict[int, tuple[frozenset[str], str]],
    conn: Any,
    db_rows: Sequence[Any],
    cur_rows: Sequence[Any],
) -> None:
    names = frozenset(
        str(row["database_name"])
        for row in db_rows
        if isinstance(row, Mapping) and isinstance(row.get("database_name"), str)
    )
    default_db = ""
    if cur_rows and isinstance(cur_rows[0], Mapping) and isinstance(cur_rows[0].get("db"), str):
        default_db = cur_rows[0]["db"]
    if names:
        baselines[id(conn)] = (names, default_db)


def _collect_temp_macro_drops(rows: Sequence[Any]) -> list[str]:
    statements: list[str] = []
    for row in rows:
        if isinstance(row, Mapping) and isinstance(row.get("function_name"), str):
            keyword = "MACRO TABLE" if row.get("function_type") == "table_macro" else "MACRO"
            statements.append(f"DROP {keyword} IF EXISTS temp.main.{quote_identifier(row['function_name'])}")
    return statements


def _collect_temp_object_drops(rows: Sequence[Any], key: str, keyword: str) -> list[str]:
    return [
        f"DROP {keyword} IF EXISTS temp.main.{quote_identifier(row[key])}"
        for row in rows
        if isinstance(row, Mapping) and isinstance(row.get(key), str) and row[key]
    ]


def _collect_detach_statements(db_rows: Sequence[Any], baseline_names: frozenset[str]) -> list[str]:
    statements: list[str] = []
    for row in db_rows:
        db_name = row.get("database_name") if isinstance(row, Mapping) else None
        if isinstance(db_name, str) and db_name not in baseline_names and db_name not in _SYSTEM_DATABASES:
            statements.append(f"DETACH DATABASE {quote_identifier(db_name)}")
    return statements


def _render_extension_statements(entry: str | Mapping[str, Any]) -> tuple[str, str, bool]:
    """Return `(load_sql, install_sql, required)` for a DuckDB extension specification."""
    if isinstance(entry, str):
        cleaned = entry.strip()
        parts = cleaned.split()
        if len(parts) >= 3 and parts[1].upper() == "FROM":
            name = quote_identifier(parts[0])
            repo = parts[2].replace("'", "''")
            return f"LOAD {name}", f"INSTALL {name} FROM '{repo}'; LOAD {name}", True
        name = quote_identifier(cleaned)
        return f"LOAD {name}", f"INSTALL {name}; LOAD {name}", True

    name_raw = str(entry.get("name", "")).strip()
    if not name_raw:
        return "", "", False
    name = quote_identifier(name_raw)
    required = bool(entry.get("required", True))
    install_parts = ["INSTALL", name]
    repo_raw = entry.get("repository_url") or entry.get("repository")
    if isinstance(repo_raw, str) and repo_raw.strip():
        escaped_repo = repo_raw.strip().replace("'", "''")
        install_parts.append(f"FROM '{escaped_repo}'")
    version = entry.get("version")
    if isinstance(version, str) and version.strip():
        escaped_version = version.strip().replace("'", "''")
        install_parts.append(f"VERSION '{escaped_version}'")
    force_install = bool(entry.get("force_install"))
    prefix = "FORCE " if force_install else ""
    install_sql = f"{prefix}{' '.join(install_parts)}; LOAD {name}"
    explicit_install = bool(entry.get("install") or repo_raw or version or force_install)
    load_sql = install_sql if explicit_install else f"LOAD {name}"
    return load_sql, install_sql, required


def _extension_already_configured(conn: Any, entry: str | Mapping[str, Any]) -> bool:
    """Return whether a native `DuckDBConfig` already bootstrapped `entry` at driver startup."""
    cfg = getattr(conn, "config", None)
    configured = getattr(cfg, "extensions", None)
    if not configured:
        return False
    if isinstance(entry, str):
        return entry.strip() in configured
    name = str(entry.get("name", "")).strip()
    return bool(name and name in configured)


def _secret_already_configured(conn: Any, secret: DuckDBSecretConfig) -> bool:
    """Return whether a static secret was already created at native driver startup."""
    if secret.value_provider is not None:
        return False
    cfg = getattr(conn, "config", None)
    if cfg is None or not hasattr(cfg, "normalized_secrets"):
        return False
    existing_names = {s.name.lower() for s in cfg.normalized_secrets() if s.value_provider is None}
    return secret.name.lower() in existing_names


def _baseline_reset_statements(config: Any) -> list[str]:
    """Return baseline `RESET search_path` and configured `SET` statements for DuckDB session reset."""
    statements = ["RESET search_path"]
    driver_cfg = getattr(config, "driver_config", None)
    if driver_cfg is None:
        return statements
    threads = getattr(driver_cfg, "threads", None)
    if isinstance(threads, int):
        statements.append(f"SET threads = {threads}")
    memory_limit_mb = getattr(driver_cfg, "memory_limit_mb", None)
    if isinstance(memory_limit_mb, int):
        statements.append(f"SET memory_limit = '{memory_limit_mb}MB'")
    raw_settings = getattr(driver_cfg, "config", None)
    if isinstance(raw_settings, Mapping):
        for key, val in raw_settings.items():
            clean_key = validate_identifier(str(key).strip(), "DuckDB config.key", allow_dots=False)
            escaped_val = str(val).replace("'", "''")
            statements.append(f"SET {clean_key} = '{escaped_val}'")
    return statements
