"""SQLite synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.sqlite.core import (
    apply_pragmas_async,
    apply_pragmas_sync,
    build_connection_config,
    render_pragmas,
)
from vertebra.extensions.sqlspec.adapters.sqlite.driver import SQLiteAsyncDriver, SQLiteSyncDriver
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

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncSQLiteDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncSQLiteDriver]
    _SyncSessionBase = AdapterSyncSessionContext[SQLiteSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[SQLiteAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "SQLiteAsyncConfig",
    "SQLiteAsyncConnectionContext",
    "SQLiteAsyncSessionContext",
    "SQLiteConnectionParams",
    "SQLiteDriverFeatures",
    "SQLitePoolParams",
    "SQLiteSyncConfig",
    "SQLiteSyncConnectionContext",
    "SQLiteSyncSessionContext",
)

_logger = logging.getLogger(__name__)
_TEMP_OBJECT_DROP_ORDER: tuple[str, ...] = ("view", "trigger", "index", "table")
_SQLITE_TEMP_OBJECTS_SQL = "SELECT type, name FROM temp.sqlite_master WHERE name NOT LIKE 'sqlite_%'"


class SQLiteConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `SQLiteSyncConfig` and `SQLiteAsyncConfig`."""

    database: NotRequired[str | PathLike[str]]
    """Target database name, catalog, or file path."""
    uri: NotRequired[bool]
    """Interpret the SQLite path as an RFC 3986 URI."""
    timeout: NotRequired[float]
    """Connection or lock acquisition timeout in seconds."""
    detect_types: NotRequired[int]
    """SQLite declared/column type parsing flags."""
    isolation_level: NotRequired[Literal["DEFERRED", "IMMEDIATE", "EXCLUSIVE"] | None]
    """SQLite transaction isolation level."""
    check_same_thread: NotRequired[bool]
    """Enforce single-thread connection affinity checks."""
    cached_statements: NotRequired[int]
    """Maximum prepared statements retained per SQLite connection."""
    path: NotRequired[str | PathLike[str]]
    """Filesystem path to the local database file."""
    url: NotRequired[str]
    """SQLite connection URL string."""
    dsn: NotRequired[str]
    """SQLite connection DSN string."""
    query_only: NotRequired[bool]
    """Issue ``PRAGMA query_only = ON`` on connection checkout."""
    enable_optimizations: NotRequired[bool]
    """Apply performance tuning PRAGMAs on SQLite startup."""
    enable_foreign_keys: NotRequired[bool]
    """Issue ``PRAGMA foreign_keys = ON`` on SQLite connections."""
    wal_mode: NotRequired[bool]
    """Configure SQLite WAL journal mode on connection checkout."""
    synchronous: NotRequired[str]
    """SQLite ``PRAGMA synchronous`` durability mode."""
    mmap_size: NotRequired[int]
    """SQLite memory-mapped I/O window size in bytes."""
    busy_timeout_ms: NotRequired[int]
    """SQLite lock busy timeout in milliseconds."""
    max_readers: NotRequired[int]
    """Maximum concurrent SQLite reader leases permitted."""
    foreign_keys: NotRequired[bool]
    """Default SQLite foreign key enforcement toggle."""
    enable_jsonb: NotRequired[bool]
    """Enable SQLite JSONB binary serialization helpers."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class SQLitePoolParams(SQLiteConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending `SQLiteConnectionParams`."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    pool_recycle: NotRequired[int]
    """Maximum connection lifetime in seconds before recycling."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""


class SQLiteDriverFeatures(TypedDict, total=False):
    """Typed feature flags, callbacks, and PRAGMA settings for SQLite SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    enable_custom_adapters: NotRequired[bool]
    """Register custom SQLite value adapters."""
    custom_functions: NotRequired[Sequence[Any]]
    """User-defined scalar SQL functions to register in SQLite."""
    collations: NotRequired[Sequence[Any]]
    """Custom collation callables to register in SQLite."""
    aggregates: NotRequired[Sequence[Any]]
    """User-defined aggregate classes to register in SQLite."""
    window_functions: NotRequired[Sequence[Any]]
    """User-defined window function classes to register in SQLite."""
    pragmas: NotRequired[Mapping[str, str | int | bool]]
    """Explicit SQLite PRAGMA key-value overrides."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    default_transaction_mode: NotRequired[Literal["DEFERRED", "IMMEDIATE", "EXCLUSIVE"]]
    """Default SQLite ``BEGIN`` transaction mode."""


class SQLiteSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native SQLite drivers/leases and applying PRAGMAs."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "SQLite"

    def _on_first_acquire(self, conn: Any) -> None:
        statements = _build_connection_pragmas(self._config)
        if statements and callable(getattr(conn, "execute", None)):
            apply_pragmas_sync(conn, statements)

    def _reset_conn(self, conn: Any) -> None:
        self._reset_sqlite_connection_sync(conn, self._config)

    @staticmethod
    def _reset_sqlite_connection_sync(conn: Any, config: Any) -> None:
        """Drop temp objects, detach extra DBs, optimize, and restore PRAGMAs synchronously."""
        primary_exc: BaseException | None = None
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            try:
                reset_fn()
            except BaseException as exc:
                _logger.debug("SQLite session reset hook failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "SQLite session reset hook failed")
        if callable(getattr(conn, "execute", None)) and not is_unopened_native_driver(conn, check_closed=True):
            if callable(getattr(conn, "select", None)):
                try:
                    for stmt in _collect_detach_statements(conn.select("PRAGMA database_list")):
                        conn.execute(stmt)
                except BaseException as exc:
                    _logger.debug("SQLite database detach failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "SQLite database detach failed")
                try:
                    temp_rows = conn.select(_SQLITE_TEMP_OBJECTS_SQL)
                    for stmt in _collect_temp_drop_statements(temp_rows):
                        conn.execute(stmt)
                except BaseException as exc:
                    _logger.debug("SQLite temp object cleanup failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "SQLite temp object cleanup failed")
            try:
                conn.execute("PRAGMA optimize")
            except BaseException as exc:
                _logger.debug("SQLite PRAGMA optimize failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "SQLite PRAGMA optimize failed")
            for stmt in _build_baseline_reset_pragmas(config):
                try:
                    conn.execute(stmt)
                except BaseException as exc:
                    _logger.debug("SQLite reset PRAGMA failed (%s)", stmt, exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, f"SQLite reset PRAGMA failed ({stmt})")
        if primary_exc is not None:
            raise primary_exc


class SQLiteAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native SQLite drivers/leases and applying PRAGMAs."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "SQLite"

    async def _on_first_acquire(self, conn: Any) -> None:
        statements = _build_connection_pragmas(self._config)
        if statements and callable(getattr(conn, "execute", None)):
            await apply_pragmas_async(conn, statements)

    async def _reset_conn(self, conn: Any) -> None:
        await self._reset_sqlite_connection_async(conn, self._config)

    @staticmethod
    async def _reset_sqlite_connection_async(conn: Any, config: Any) -> None:
        """Asynchronously drop temp objects, detach extra DBs, optimize, and restore PRAGMAs."""
        primary_exc: BaseException | None = None
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            try:
                res = reset_fn()
                if inspect.isawaitable(res):
                    await shield_cleanup(res)
            except BaseException as exc:
                _logger.debug("SQLite async session reset hook failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "SQLite async session reset hook failed")
        if callable(getattr(conn, "execute", None)) and not is_unopened_native_driver(conn, check_closed=True):
            if callable(getattr(conn, "select", None)):
                try:
                    db_rows = conn.select("PRAGMA database_list")
                    if inspect.isawaitable(db_rows):
                        db_rows = await shield_cleanup(db_rows)
                    for stmt in _collect_detach_statements(db_rows):
                        exec_res = conn.execute(stmt)
                        if inspect.isawaitable(exec_res):
                            await shield_cleanup(exec_res)
                except BaseException as exc:
                    _logger.debug("SQLite async database detach failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "SQLite async database detach failed")
                try:
                    temp_rows = conn.select(_SQLITE_TEMP_OBJECTS_SQL)
                    if inspect.isawaitable(temp_rows):
                        temp_rows = await shield_cleanup(temp_rows)
                    for stmt in _collect_temp_drop_statements(temp_rows):
                        exec_res = conn.execute(stmt)
                        if inspect.isawaitable(exec_res):
                            await shield_cleanup(exec_res)
                except BaseException as exc:
                    _logger.debug("SQLite async temp object cleanup failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, "SQLite async temp object cleanup failed")
            try:
                opt_res = conn.execute("PRAGMA optimize")
                if inspect.isawaitable(opt_res):
                    await shield_cleanup(opt_res)
            except BaseException as exc:
                _logger.debug("SQLite async PRAGMA optimize failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "SQLite async PRAGMA optimize failed")
            for stmt in _build_baseline_reset_pragmas(config):
                try:
                    stmt_res = conn.execute(stmt)
                    if inspect.isawaitable(stmt_res):
                        await shield_cleanup(stmt_res)
                except BaseException as exc:
                    _logger.debug("SQLite async reset PRAGMA failed (%s)", stmt, exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, exc, f"SQLite async reset PRAGMA failed ({stmt})")
        if primary_exc is not None:
            raise primary_exc


class SQLiteSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `SQLiteSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = SQLiteSyncConnectionContext
    _engine_label: ClassVar[str] = "SQLite"


class SQLiteAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `SQLiteAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = SQLiteAsyncConnectionContext
    _engine_label: ClassVar[str] = "SQLite"


class _SQLiteConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O SQLite configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_sqlite"
    dialect: ClassVar[str] = "sqlite"
    _config_cls: ClassVar[type[SQLiteConfig]] = SQLiteConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sqlite.events",
        "SQLiteEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sqlite.litestar",
        "SQLiteLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "SQLiteConnectionParams": SQLiteConnectionParams,
        "SQLiteDriverFeatures": SQLiteDriverFeatures,
        "SQLitePoolParams": SQLitePoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"min_size", "max_size", "pool_recycle", "share_pool"})
    _EXTRA_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset({"default_transaction_mode"})
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ("query_only",)
    _VALID_TRANSACTION_MODES: ClassVar[frozenset[str]] = frozenset({"DEFERRED", "IMMEDIATE", "EXCLUSIVE"})

    if TYPE_CHECKING:
        driver_config: SQLiteConfig
        _initialized_conns: InitializedConnections
        _is_read_only: bool
        _serialize_writes: bool
        _user_connection_hook: Any

    def __init__(
        self,
        config: SQLiteConfig | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: SQLiteConnectionParams | SQLitePoolParams | dict[str, Any] | None = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: SQLiteDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SQLite SQLSpec configuration supporting URLs, replicas, and session reset."""
        effective_share_pool = share_pool
        if effective_share_pool is None and isinstance(config, SQLiteConfig):
            preview_conn = dict(connection_config) if isinstance(connection_config, Mapping) else {}
            preview_conn.update({k: v for k, v in kwargs.items() if k in self._POOL_ONLY_KEYS})
            if (
                "database" not in preview_conn
                and "path" not in preview_conn
                and not any(k in preview_conn for k in self._URL_ALIAS_KEYS)
            ):
                effective_share_pool = self._resolve_share_pool(
                    None,
                    {**preview_conn, "database": str(config.database or config.path), "path": str(config.path)},
                )
        normalized_input = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        normalized_kwargs = dict(kwargs)
        for source in (normalized_input, normalized_kwargs):
            url_val = source.get("url")
            if isinstance(url_val, str) and url_val.startswith("file:"):
                source.pop("url", None)
                source["database"] = url_val
                source["uri"] = True
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features, _ = self._prepare_adapter_setup(
            config,
            build_fn=build_connection_config,
            share_pool=effective_share_pool,
            broker=broker,
            connection_config=normalized_input,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=normalized_kwargs,
        )
        if (
            "database" not in normalized_conn
            and "path" not in normalized_conn
            and not any(k in normalized_conn for k in self._URL_ALIAS_KEYS)
        ):
            normalized_conn["database"] = str(resolved_cfg.database or resolved_cfg.path)
            normalized_conn["path"] = str(resolved_cfg.path)
        elif "database" in normalized_conn and "path" not in normalized_conn:
            normalized_conn["path"] = str(resolved_cfg.path)
        elif "path" in normalized_conn and "database" not in normalized_conn:
            normalized_conn["database"] = str(resolved_cfg.database or resolved_cfg.path)

        is_read_only = self._is_read_only_sqlite(resolved_cfg, normalized_conn)
        tx_mode = features.get("default_transaction_mode")
        if tx_mode is not None:
            normalized_mode = str(tx_mode).upper()
            if normalized_mode not in self._VALID_TRANSACTION_MODES:
                msg = f"Invalid SQLite default_transaction_mode: {tx_mode!r}"
                raise ImproperConfigurationError(msg)
            if is_read_only and normalized_mode != "DEFERRED":
                msg = "Read-only SQLite connections require DEFERRED transaction mode"
                raise ImproperConfigurationError(msg)
            features["default_transaction_mode"] = normalized_mode
        elif is_read_only:
            features["default_transaction_mode"] = "DEFERRED"

        self._is_read_only = is_read_only
        self._serialize_writes = False
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=normalized_conn,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this SQLite configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        driver_cfg = self.driver_config
        merged_conn: dict[str, Any] = {
            "wal_mode": bool(driver_cfg.wal_mode),
            "synchronous": str(driver_cfg.synchronous),
            "mmap_size": int(driver_cfg.mmap_size),
            "busy_timeout_ms": int(driver_cfg.busy_timeout_ms),
            "max_readers": int(driver_cfg.max_readers),
            "foreign_keys": bool(driver_cfg.foreign_keys),
            "enable_jsonb": bool(driver_cfg.enable_jsonb),
        }
        merged_conn.update(self.connection_config)
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        conn_overrides = overrides.get("connection_config_overrides")
        if isinstance(conn_overrides, Mapping):
            if any(alias in conn_overrides for alias in self._URL_ALIAS_KEYS):
                for alias in (*self._URL_ALIAS_KEYS, "database", "path"):
                    merged_conn.pop(alias, None)
            if "database" in conn_overrides and "path" not in conn_overrides:
                merged_conn["path"] = str(conn_overrides["database"])
            elif "path" in conn_overrides and "database" not in conn_overrides:
                merged_conn["database"] = conn_overrides["path"]
            merged_conn.update(conn_overrides)

        if any(
            key in self._URL_ALIAS_KEYS and key not in self._DERIVE_META_KEYS and key not in self.driver_features
            for key in overrides
        ):
            for alias in (*self._URL_ALIAS_KEYS, "database", "path"):
                merged_conn.pop(alias, None)

        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features or key == "default_transaction_mode":
                merged_features[key] = value
            else:
                if key == "database" and "path" not in overrides:
                    merged_conn["path"] = str(value)
                elif key == "path" and "database" not in overrides:
                    merged_conn["database"] = value
                merged_conn[key] = value

        if self._is_read_only_sqlite(None, merged_conn) and "default_transaction_mode" not in merged_features:
            merged_features["default_transaction_mode"] = "DEFERRED"

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return SQLite adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build SQLite replica overrides from `replicas=True`, URIs, or explicit dictionaries."""
        if isinstance(spec_input, bool):
            if not spec_input:
                msg = f"{type(self).__name__} requires replicas=True or explicit replica endpoints"
                raise ImproperConfigurationError(msg)
            base_db = str(
                self.connection_config.get("database")
                or self.connection_config.get("path")
                or getattr(self.driver_config, "database", "")
                or getattr(self.driver_config, "path", "")
            )
            ro_uri = self._build_readonly_sqlite_uri(base_db)
            self._serialize_writes = True
            return {
                "connection_config_overrides": {"database": ro_uri, "path": ro_uri, "uri": True, "query_only": True},
                "driver_features_overrides": {"default_transaction_mode": "DEFERRED"},
            }
        if isinstance(spec_input, str):
            if any(isinstance(self.connection_config.get(k), str) for k in ("url", "dsn")):
                return {"connection_config_overrides": {"url": spec_input}}
            return {"connection_config_overrides": {"database": spec_input, "path": spec_input}}
        return dict(spec_input)

    @staticmethod
    def _has_readonly_uri(value: Any) -> bool:
        """Return whether `value` encodes a SQLite URI with `mode=ro`."""
        if not isinstance(value, str) or "mode=" not in value:
            return False
        query = dict(parse_qsl(urlsplit(value).query))
        return query.get("mode") == "ro"

    @classmethod
    def _is_read_only_sqlite(cls, config: SQLiteConfig | None, conn_cfg: Mapping[str, Any]) -> bool:
        """Return whether SQLite config or connection parameters enforce read-only access."""
        if bool(conn_cfg.get("query_only")):
            return True
        for key in ("url", "dsn", "database", "path"):
            if cls._has_readonly_uri(conn_cfg.get(key)):
                return True
        if config is not None:
            return cls._has_readonly_uri(str(config.path)) or cls._has_readonly_uri(str(config.database or ""))
        return False

    @staticmethod
    def _build_readonly_sqlite_uri(database: str) -> str:
        """Build a read-only `file:...?mode=ro` URI for a file-backed SQLite database."""
        uri = urlsplit(database) if database.startswith("file:") else None
        query = dict(parse_qsl(uri.query)) if uri is not None else {}
        if (
            not database
            or database == ":memory:"
            or (uri is not None and uri.path == ":memory:")
            or query.get("mode") == "memory"
        ):
            msg = "SQLite read replicas require a file-backed database"
            raise ImproperConfigurationError(msg)
        if uri is None:
            uri = urlsplit(Path(database).resolve().as_uri())
        query["mode"] = "ro"
        return urlunsplit((uri.scheme, uri.netloc, uri.path, urlencode(query), uri.fragment))


class SQLiteSyncConfig(
    _SQLiteConfigMixin,
    SyncAdapterConfig[SQLiteConfig, SyncSQLiteDriver, SyncSQLiteDriver, SQLiteSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncSQLiteDriver`."""

    __slots__ = ("_initialized_conns", "_is_read_only", "_serialize_writes", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncSQLiteDriver
    _driver_cls: ClassVar[type[SyncSQLiteDriver]] = SyncSQLiteDriver
    driver_type: ClassVar[type[SQLiteSyncDriver]] = SQLiteSyncDriver
    _connection_context_class: ClassVar[type[Any]] = SQLiteSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SQLiteSyncSessionContext


class SQLiteAsyncConfig(
    _SQLiteConfigMixin,
    AsyncAdapterConfig[SQLiteConfig, AsyncSQLiteDriver, AsyncSQLiteDriver, SQLiteAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncSQLiteDriver`."""

    __slots__ = ("_initialized_conns", "_is_read_only", "_serialize_writes", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncSQLiteDriver
    _driver_cls: ClassVar[type[AsyncSQLiteDriver]] = AsyncSQLiteDriver
    driver_type: ClassVar[type[SQLiteAsyncDriver]] = SQLiteAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = SQLiteAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SQLiteAsyncSessionContext


def _collect_detach_statements(db_rows: Sequence[Any]) -> list[str]:
    statements: list[str] = []
    for row in db_rows:
        db_name = row.get("name") if isinstance(row, Mapping) else None
        if isinstance(db_name, str) and db_name not in {"main", "temp"}:
            escaped = db_name.replace('"', '""')
            statements.append(f'DETACH DATABASE "{escaped}"')
    return statements


def _collect_temp_drop_statements(temp_rows: Sequence[Any]) -> list[str]:
    statements: list[str] = []
    for obj_type in _TEMP_OBJECT_DROP_ORDER:
        for row in temp_rows:
            if not isinstance(row, Mapping) or str(row.get("type", "")).lower() != obj_type:
                continue
            obj_name = row.get("name")
            if isinstance(obj_name, str) and obj_name:
                escaped = obj_name.replace('"', '""')
                statements.append(f'DROP {obj_type.upper()} IF EXISTS temp."{escaped}"')
    return statements


def _build_connection_pragmas(config: Any) -> list[str]:
    """Build ordered SQLite connection PRAGMA statements from config state and `driver_features`."""
    statements: list[str] = []
    if getattr(config, "_is_read_only", False):
        statements.append("PRAGMA query_only = ON")
    pragmas = config.driver_features.get("pragmas")
    if isinstance(pragmas, Mapping) and pragmas:
        for name, val in render_pragmas(pragmas):
            statements.append(f"PRAGMA {name} = {val}")
    return statements


def _build_baseline_reset_pragmas(config: Any) -> list[str]:
    """Build baseline session PRAGMA statements restored during `reset_session_on_release`."""
    driver_cfg = getattr(config, "driver_config", None)
    foreign_keys = bool(getattr(driver_cfg, "foreign_keys", True))
    busy_timeout_ms = int(getattr(driver_cfg, "busy_timeout_ms", 5000))
    query_only = bool(getattr(config, "_is_read_only", False))
    statements = [
        f"PRAGMA foreign_keys = {'ON' if foreign_keys else 'OFF'}",
        f"PRAGMA busy_timeout = {busy_timeout_ms}",
        f"PRAGMA query_only = {'ON' if query_only else 'OFF'}",
    ]
    pragmas = config.driver_features.get("pragmas")
    if isinstance(pragmas, Mapping) and pragmas:
        for name, val in render_pragmas(pragmas):
            statements.append(f"PRAGMA {name} = {val}")
    return statements
