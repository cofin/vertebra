"""Cloud Spanner and Spangres SQLSpec adapter configuration, typed schemas, and lifecycle contexts."""

import asyncio
import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from types import TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import urlsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.spanner import (
    AsyncSpannerDriver,
    SpannerConfig,
    StalenessBound,
    SyncSpannerDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.driver import NotSupportedError
from vertebra.extensions.sqlspec.adapters.spanner.core import (
    ADAPTER_NAME,
    SpannerConnection,
    default_statement_config,
    normalize_spanner_dialect,
    resolve_spanner_config,
    resolve_storage_backend,
    sqlspec_dialect_name,
)
from vertebra.extensions.sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    callable_accepts_param,
)
from vertebra.extensions.sqlspec.driver.config import AdapterLifecycleMixin
from vertebra.extensions.sqlspec.driver.contexts import (
    AdapterAsyncConnectionContext,
    AdapterSyncConnectionContext,
    record_exit_exception,
)
from vertebra.extensions.sqlspec.driver.helpers import extract_url_alias
from vertebra.extensions.sqlspec.storage import SQLSpecObjectStoreBackend
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup

if TYPE_CHECKING:
    from uuid import UUID

    _SyncConnectionBase = AdapterSyncConnectionContext[SyncSpannerDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncSpannerDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext

__all__ = (
    "SpangresAsyncConfig",
    "SpangresSyncConfig",
    "SpannerAsyncConfig",
    "SpannerAsyncConnectionContext",
    "SpannerAsyncSessionContext",
    "SpannerConnectionParams",
    "SpannerDriverFeatures",
    "SpannerPoolParams",
    "SpannerSyncConfig",
    "SpannerSyncConnectionContext",
    "SpannerSyncSessionContext",
)

_logger = logging.getLogger(__name__)


class SpannerConnectionParams(TypedDict):
    """Typed connection parameters accepted by ``SpannerSyncConfig`` and ``SpannerAsyncConfig``."""

    instance_id: NotRequired[str]
    """Cloud Spanner instance identifier."""
    database_id: NotRequired[str]
    """Cloud Spanner database identifier."""
    project: NotRequired[str]
    """Google Cloud project identifier."""
    project_id: NotRequired[str]
    """Google Cloud project identifier alias."""
    credentials_path: NotRequired[str | None]
    """Path to service account JSON credentials file."""
    emulator_host: NotRequired[str | None]
    """Host and port of local Cloud Spanner emulator."""
    dialect: NotRequired[str]
    """Cloud Spanner SQL dialect (``GOOGLE_STANDARD_SQL`` or ``POSTGRESQL``)."""
    staleness: "NotRequired[StalenessBound | Mapping[str, Any] | None]"
    """Read timestamp or staleness bound for snapshot reads."""
    dsn: NotRequired[str]
    """Spanner connection DSN string."""
    url: NotRequired[str]
    """Spanner connection URL string."""
    database_role: NotRequired[str | None]
    """Fine-grained Cloud Spanner database role name."""
    endpoint: NotRequired[str | None]
    """Custom Cloud Spanner gRPC API endpoint."""
    admin_endpoint: NotRequired[str | None]
    """Custom Cloud Spanner admin API endpoint."""
    pool_size: NotRequired[int]
    """Target number of pooled sessions or connections."""
    route_to_leader_enabled: NotRequired[bool]
    """Route read-write and read operations toward region leaders."""
    max_commit_delay_ms: NotRequired[int | None]
    """Spanner server-side commit batching delay target in milliseconds."""
    data_boost_enabled: NotRequired[bool]
    """Execute partitioned reads through Spanner Data Boost compute."""
    max_partitions: NotRequired[int]
    """Maximum read partitions requested for partitioned scans."""
    service_account_key: NotRequired[str | dict[str, Any] | None]
    """Service account JSON key path or parsed mapping."""
    quota_project_id: NotRequired[str | None]
    """Billing and quota attribution Google Cloud project ID."""
    impersonate_service_account: NotRequired[str | None]
    """Target service account email for IAM impersonation."""
    use_gcloud_cli: NotRequired[bool]
    """Allow fallback to active ``gcloud`` CLI credentials."""
    scopes: NotRequired[Sequence[str]]
    """OAuth2 scope URIs requested for cloud credentials."""
    access_token: NotRequired[str | None]
    """Static or dynamic bearer access token credential."""
    use_shm_cache: NotRequired[bool]
    """Enable shared-memory Arrow result caching."""
    statement_cache_capacity: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    ca_pem: NotRequired[bytes | None]
    """Custom PEM-encoded CA trust bundle bytes."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class SpannerPoolParams(SpannerConnectionParams):
    """Typed pool and session-lease parameters extending ``SpannerConnectionParams``."""

    min_sessions: NotRequired[int]
    """Minimum warm Spanner sessions maintained in the pool."""
    max_sessions: NotRequired[int]
    """Maximum Spanner sessions permitted in the pool."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""
    connection_instance: NotRequired[Any]
    """Pre-constructed driver or pool instance override."""


class SpannerDriverFeatures(TypedDict):
    """Typed feature flags and callbacks supported by Cloud Spanner SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"] | str]
    """Event channel backend implementation identifier."""
    storage_backend: NotRequired[Any]
    """Default object storage backend handle for external exports."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    enable_sqlcommenter: NotRequired[bool]
    """Append SQLCommenter observability metadata comments to queries."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    connection_instance: NotRequired[Any]
    """Pre-constructed driver or pool instance override."""
    default_staleness: "NotRequired[StalenessBound | Mapping[str, Any] | None]"
    """Default staleness bound applied to read-only transactions."""
    enable_uuid_conversion: NotRequired[bool]
    """Convert UUID strings/bytes into Python ``uuid.UUID`` objects."""
    enable_batch_write_api: NotRequired[bool]
    """Enable Spanner BatchWrite RPC support for mutation batches."""
    lazy_begin: NotRequired[bool]
    """Defer Spanner ``ReadWrite`` transaction ``BeginTransaction`` until first statement execution."""


class SpannerSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Spanner drivers or tenant leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Spanner"

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        return raw_conn.driver if isinstance(raw_conn, SpannerConnection) else raw_conn

    def _on_acquire(self, conn: Any) -> Any:
        connect_fn = getattr(conn, "connect", None) if conn is not None else None
        if callable(connect_fn) and _needs_connect(conn):
            connect_fn()
        return super()._on_acquire(conn)

    def _rollback_conn(self, conn: Any) -> None:
        _rollback_connection_sync(conn)

    def _reset_conn(self, conn: Any) -> None:
        if conn is None:
            return
        try:
            reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
            if callable(reset_fn):
                reset_fn()
        finally:
            _clear_conn_tx_state(conn)


class SpannerAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Spanner drivers or tenant leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Spanner"

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        adapt_fn = getattr(self._config, "_adapt_async_connection", None)
        return adapt_fn(raw_conn) if callable(adapt_fn) else raw_conn

    async def _on_acquire(self, conn: Any) -> Any:
        connect_fn = getattr(conn, "connect", None) if conn is not None else None
        if callable(connect_fn) and _needs_connect(conn):
            res = connect_fn()
            if inspect.isawaitable(res):
                await res
        return await super()._on_acquire(conn)

    async def _rollback_conn(self, conn: Any) -> None:
        await _rollback_connection_async(conn)

    async def _reset_conn(self, conn: Any) -> None:
        if conn is None:
            return
        try:
            reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
            if callable(reset_fn):
                res = reset_fn()
                if inspect.isawaitable(res):
                    await shield_cleanup(res)
        finally:
            _clear_conn_tx_state(conn)


class _SpannerSessionContextBase:
    """Shared state initialization and driver construction for sync/async Spanner session contexts."""

    __slots__ = (
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_driver",
        "_kwargs",
        "_lazy_begin",
        "_read_only",
        "_snapshot_ctx",
        "_staleness",
        "_statement_config",
        "_transaction",
    )

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        transaction: bool = False,
        staleness: "StalenessBound | None" = None,
        read_only: bool | None = None,
        lazy_begin: bool = False,
        **kwargs: Any,
    ) -> None:
        self._config, self._args, self._statement_config = config, args, statement_config
        self._transaction, self._staleness, self._read_only = bool(transaction), staleness, read_only
        self._lazy_begin, self._kwargs = bool(lazy_begin), kwargs
        self._conn_ctx: Any = None
        self._connection: Any = None
        self._snapshot_ctx: Any = None
        self._driver: Any = None

    def _enter_options(self) -> tuple["StatementConfig", dict[str, Any], Any, Any]:
        stmt_cfg = self._statement_config if self._statement_config is not None else self._config.statement_config
        features = dict(self._config.driver_features)
        storage = self._config.resolve_storage_backend()
        eff_staleness = self._staleness if self._staleness is not None else features.get("default_staleness")
        return stmt_cfg, features, storage, eff_staleness

    def _build_prepared_driver(
        self,
        stmt_cfg: "StatementConfig",
        features: dict[str, Any],
        storage: Any,
        *,
        read_only: bool,
        in_transaction: bool,
        staleness: Any,
        active_snapshot: Any,
        lazy_begin: bool,
    ) -> Any:
        driver = self._config.driver_type(
            self._connection,
            statement_config=stmt_cfg,
            driver_features=features,
            observability=self._config.observability_config,
            shared_pool=bool(self._config._pool_is_shared),
            tenant_predicate=self._config.tenant_predicate,
            tenant_id=self._config.tenant_id,
            read_only=read_only,
            in_transaction=in_transaction,
            staleness=staleness,
            active_snapshot=active_snapshot,
            storage_backend=storage,
            lazy_begin=lazy_begin,
        )
        self._driver = self._config._prepare_driver(driver)
        return self._driver

    def _resolve_session_mode(self, eff_staleness: Any) -> tuple[bool, bool, Any, bool]:
        """Compute ``(read_only, in_transaction, staleness, lazy_begin)`` flags before opening resources."""
        if not self._transaction:
            use_snapshot = bool(self._read_only) if self._read_only is not None else (eff_staleness is not None)
            return (True, False, eff_staleness, False) if use_snapshot else (False, False, None, False)
        return False, True, None, self._lazy_begin or bool(self._config.driver_features.get("lazy_begin", False))

    def _should_rollback_exit(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        conn_ctx: Any,
    ) -> bool:
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        return exc_type is not None or primary_exc is not None or self._is_pooled_state(conn_ctx) or reset_on_release

    def _is_pooled_state(self, conn_ctx: Any) -> bool:
        return bool(
            self._config.share_pool
            or (
                conn_ctx is not None
                and (
                    conn_ctx._tenant_lease is not None
                    or conn_ctx._conn_ctx is not None
                    or conn_ctx._acquired_pool is not None
                )
            )
        )

    def _finalize_close(self, driver: Any) -> None:
        self._snapshot_ctx = self._connection = self._conn_ctx = self._driver = None
        if driver is not None:
            mark_closed_fn = getattr(driver, "_mark_closed", None)
            if callable(mark_closed_fn):
                mark_closed_fn()


class SpannerSyncSessionContext(_SpannerSessionContextBase):
    """Synchronous session context manager handling Spanner snapshots, transactions, and fresh driver lifecycle."""

    __slots__ = ()

    def __enter__(self) -> "SpannerSyncDriver":
        """Enter snapshot, write transaction, or autocommit mode and construct a fresh ``SpannerSyncDriver``."""
        self._conn_ctx = SpannerSyncConnectionContext(self._config, *self._args, **self._kwargs)
        self._connection = self._conn_ctx.__enter__()
        try:
            stmt_cfg, features, storage, eff_staleness = self._enter_options()
            read_only_flag, in_tx_flag, eff_staleness, eff_lazy = self._resolve_session_mode(eff_staleness)
            active_snapshot: Any = None
            if read_only_flag and callable(snapshot_fn := getattr(self._connection, "snapshot", None)):
                snap_ctx: Any = cast("Any", snapshot_fn)(eff_staleness, multi_use=True)
                if hasattr(snap_ctx, "__enter__"):
                    self._snapshot_ctx = snap_ctx
                    active_snapshot = snap_ctx.__enter__()
                else:
                    active_snapshot = snap_ctx
            elif in_tx_flag and callable(begin_fn := getattr(self._connection, "begin", None)):
                if eff_lazy and callable_accepts_param(begin_fn, "lazy_begin", allow_var_keyword=True):
                    begin_fn(lazy_begin=True)
                else:
                    begin_fn()
            return cast(
                "SpannerSyncDriver",
                self._build_prepared_driver(
                    stmt_cfg,
                    features,
                    storage,
                    read_only=read_only_flag,
                    in_transaction=in_tx_flag,
                    staleness=eff_staleness,
                    active_snapshot=active_snapshot,
                    lazy_begin=eff_lazy,
                ),
            )
        except BaseException as exc:
            _suppress_exit_sync(self, exc, "Spanner session enter cleanup failed")
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close streams, commit or roll back active transactions, clear state, release lease, and mark closed."""
        driver, conn_ctx, conn, snap_ctx = self._driver, self._conn_ctx, self._connection, self._snapshot_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            close_streams_fn = getattr(driver, "_close_open_streams", None) if driver is not None else None
            if callable(close_streams_fn):
                try:
                    close_streams_fn(error=exc_type is not None)
                except BaseException as close_exc:
                    _logger.debug("Spanner stream close failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, close_exc, "Spanner stream close failed")
            if driver is not None and driver.in_transaction:
                if self._transaction:
                    is_err = exc_type is not None or primary_exc is not None
                    try:
                        if is_err:
                            _rollback_connection_sync(conn, force=True)
                        elif callable(commit_fn := getattr(conn, "commit", None)):
                            commit_fn()
                    except BaseException as tx_exc:
                        _logger.debug("Spanner transaction exit failed", exc_info=True)
                        label = "Spanner transaction rollback failed" if is_err else "Spanner transaction commit failed"
                        primary_exc = record_exit_exception(primary_exc, tx_exc, label)
                    finally:
                        _clear_driver_tx_state(driver)
                elif self._should_rollback_exit(exc_type, primary_exc, conn_ctx):
                    try:
                        driver.rollback()
                    except BaseException as rb_exc:
                        _logger.debug("Spanner session rollback failed", exc_info=True)
                        primary_exc = record_exit_exception(primary_exc, rb_exc, "Spanner session rollback failed")
                    finally:
                        _clear_driver_tx_state(driver)
            if snap_ctx is not None:
                try:
                    snap_ctx.__exit__(*_exit_triplet(primary_exc, exc_type, exc_val, exc_tb))
                except BaseException as snap_exc:
                    _logger.debug("Spanner snapshot close failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, snap_exc, "Spanner snapshot close failed")
            if conn_ctx is not None:
                try:
                    suppressed = conn_ctx.__exit__(*_exit_triplet(primary_exc, exc_type, exc_val, exc_tb))
                except BaseException as rel_exc:
                    _logger.debug("Spanner connection context exit failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, rel_exc, "Spanner connection context exit failed")
        finally:
            self._finalize_close(driver)
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class SpannerAsyncSessionContext(_SpannerSessionContextBase):
    """Asynchronous session context manager handling Spanner snapshots, transactions, and fresh driver lifecycle."""

    __slots__ = ()

    async def __aenter__(self) -> "SpannerAsyncDriver":
        """Enter snapshot, write transaction, or autocommit mode and construct a fresh ``SpannerAsyncDriver``."""
        self._conn_ctx = SpannerAsyncConnectionContext(self._config, *self._args, **self._kwargs)
        self._connection = await self._conn_ctx.__aenter__()
        try:
            stmt_cfg, features, storage, eff_staleness = self._enter_options()
            read_only_flag, in_tx_flag, eff_staleness, eff_lazy = self._resolve_session_mode(eff_staleness)
            active_snapshot: Any = None
            if read_only_flag and callable(snapshot_fn := getattr(self._connection, "snapshot", None)):
                snap_ctx: Any = cast("Any", snapshot_fn)(eff_staleness, multi_use=True)
                if hasattr(snap_ctx, "__aenter__"):
                    self._snapshot_ctx = snap_ctx
                    active_snapshot = await snap_ctx.__aenter__()
                else:
                    active_snapshot = snap_ctx
            elif in_tx_flag and callable(begin_fn := getattr(self._connection, "begin", None)):
                if eff_lazy and callable_accepts_param(begin_fn, "lazy_begin", allow_var_keyword=True):
                    await cast("Any", begin_fn)(lazy_begin=True)
                else:
                    await cast("Any", begin_fn)()
            return cast(
                "SpannerAsyncDriver",
                self._build_prepared_driver(
                    stmt_cfg,
                    features,
                    storage,
                    read_only=read_only_flag,
                    in_transaction=in_tx_flag,
                    staleness=eff_staleness,
                    active_snapshot=active_snapshot,
                    lazy_begin=eff_lazy,
                ),
            )
        except BaseException as exc:
            await _suppress_exit_async(self, exc, "Spanner async session enter cleanup failed")
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close streams, commit or roll back active transactions, clear state, release lease, and mark closed."""
        driver, conn_ctx, conn, snap_ctx = self._driver, self._conn_ctx, self._connection, self._snapshot_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            close_streams_fn = getattr(driver, "_close_open_streams", None) if driver is not None else None
            if callable(close_streams_fn):
                try:
                    res = close_streams_fn(error=exc_type is not None)
                    if inspect.isawaitable(res):
                        await res
                except BaseException as close_exc:
                    _logger.debug("Spanner async stream close failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, close_exc, "Spanner async stream close failed")
            if driver is not None and driver.in_transaction:
                if self._transaction:
                    is_err = exc_type is not None or primary_exc is not None
                    try:
                        if is_err:
                            await _rollback_connection_async(conn, force=True)
                        elif callable(commit_fn := getattr(conn, "commit", None)):
                            cm_res = commit_fn()
                            if inspect.isawaitable(cm_res):
                                await cm_res
                    except BaseException as tx_exc:
                        _logger.debug("Spanner async transaction exit failed", exc_info=True)
                        label = (
                            "Spanner async transaction rollback failed"
                            if is_err
                            else "Spanner async transaction commit failed"
                        )
                        primary_exc = record_exit_exception(primary_exc, tx_exc, label)
                    finally:
                        _clear_driver_tx_state(driver)
                elif self._should_rollback_exit(exc_type, primary_exc, conn_ctx):
                    try:
                        await shield_cleanup(driver.rollback())
                    except BaseException as rb_exc:
                        _logger.debug("Spanner async session rollback failed", exc_info=True)
                        primary_exc = record_exit_exception(
                            primary_exc, rb_exc, "Spanner async session rollback failed"
                        )
                    finally:
                        _clear_driver_tx_state(driver)
            if snap_ctx is not None:
                try:
                    await shield_cleanup(snap_ctx.__aexit__(*_exit_triplet(primary_exc, exc_type, exc_val, exc_tb)))
                except BaseException as snap_exc:
                    _logger.debug("Spanner async snapshot close failed", exc_info=True)
                    primary_exc = record_exit_exception(primary_exc, snap_exc, "Spanner async snapshot close failed")
            if conn_ctx is not None:
                try:
                    suppressed = await conn_ctx.__aexit__(*_exit_triplet(primary_exc, exc_type, exc_val, exc_tb))
                except BaseException as rel_exc:
                    _logger.debug("Spanner async connection context exit failed", exc_info=True)
                    primary_exc = record_exit_exception(
                        primary_exc, rel_exc, "Spanner async connection context exit failed"
                    )
        finally:
            self._finalize_close(driver)
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _ConfigDialectDescriptor:
    """Slot-compatible descriptor exposing class-level default dialect and per-instance overrides."""

    __slots__ = ("_default",)

    def __init__(self, default: str) -> None:
        self._default = default

    def __get__(self, instance: Any, owner: type[Any] | None = None) -> str:
        if instance is None:
            return self._default
        value = getattr(instance, "_dialect_value", None)
        return str(value) if value is not None else self._default

    def __set__(self, instance: Any, value: str) -> None:
        instance._dialect_value = str(value)


class _SpannerConfigMixin[DriverT: (SpannerSyncDriver, SpannerAsyncDriver)](AdapterLifecycleMixin):
    """Shared no-I/O Cloud Spanner configuration, initialization steps, and pool derivation helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = ADAPTER_NAME
    dialect: ClassVar[str] = cast("str", _ConfigDialectDescriptor("spanner"))
    _config_cls: ClassVar[type[SpannerConfig]] = SpannerConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.spanner.events",
        "SpannerEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.spanner.litestar",
        "SpannerLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "SpannerConnection": SpannerConnection,
        "SpannerConnectionParams": SpannerConnectionParams,
        "SpannerDriverFeatures": SpannerDriverFeatures,
        "SpannerPoolParams": SpannerPoolParams,
    }
    _SPANNER_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "default_staleness",
            "enable_batch_write_api",
            "enable_events",
            "enable_sqlcommenter",
            "enable_uuid_conversion",
            "events_backend",
            "json_deserializer",
            "json_serializer",
            "lazy_begin",
            "on_connection_create",
            "reset_session_on_release",
            "statement_cache_size",
            "storage_backend",
        }
    )
    _SPANNER_STRUCT_FIELDS: ClassVar[frozenset[str]] = frozenset(SpannerConfig.__struct_fields__)

    if TYPE_CHECKING:
        driver_config: SpannerConfig
        enable_sqlcommenter: bool
        statement_cache_size: int
        storage_backend: SQLSpecObjectStoreBackend | str | None
        tenant_id: Any
        tenant_predicate: Any
        _dialect_value: str
        _initialized_conns: InitializedConnections
        _resolved_config: SpannerConfig
        _spanner_dialect: Literal["googlesql", "spangres"]
        _user_connection_hook: Any

    def __init__(
        self,
        config: SpannerConfig | SpannerConnectionParams | Mapping[str, Any] | str | None = None,
        *,
        dsn: str | None = None,
        project_id: str | None = None,
        instance_id: str | None = None,
        database_id: str | None = None,
        database_role: str | None = None,
        dialect: str = "googlesql",
        endpoint: str | None = None,
        admin_endpoint: str | None = None,
        pool_size: int = 4,
        route_to_leader_enabled: bool = True,
        max_commit_delay_ms: int | None = None,
        data_boost_enabled: bool = True,
        max_partitions: int = 4,
        credentials_path: str | None = None,
        service_account_key: str | dict[str, Any] | None = None,
        quota_project_id: str | None = None,
        impersonate_service_account: str | None = None,
        use_gcloud_cli: bool = False,
        scopes: Sequence[str] | None = None,
        access_token: str | None = None,
        use_shm_cache: bool = True,
        statement_cache_capacity: int = 512,
        ca_pem: bytes | None = None,
        storage_backend: SQLSpecObjectStoreBackend | str | None = None,
        connection_instance: Any = None,
        statement_cache_size: int = 256,
        enable_sqlcommenter: bool = False,
        tenant_predicate: Any = None,
        tenant_id: Any = None,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: SpannerConnectionParams | SpannerPoolParams | dict[str, Any] | None = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: SpannerDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Cloud Spanner SQLSpec adapter configuration."""
        params = dict(locals())
        params.pop("self", None)
        self._initialize_from_params(params)

    @property
    def spanner_dialect(self) -> Literal["googlesql", "spangres"]:
        """Return the underlying Vertebra Spanner dialect literal (``googlesql`` or ``spangres``)."""
        return self._spanner_dialect

    def resolve_spanner_config(self) -> SpannerConfig:
        """Return the canonical ``SpannerConfig`` for this SQLSpec configuration."""
        return self._resolved_config

    def resolve_storage_backend(self) -> SQLSpecObjectStoreBackend | None:
        """Resolve the configured ``SQLSpecObjectStoreBackend`` instance, if any."""
        return resolve_storage_backend(self.storage_backend)

    def create_driver(self) -> DriverT:
        """Create a standalone Spanner SQLSpec driver over the resolved core driver."""
        adapter: Any = self
        return cast(
            "DriverT",
            self.driver_type(
                self._resolve_core_driver(),
                statement_config=adapter.statement_config,
                driver_features=dict(self.driver_features),
                observability=adapter.observability_config,
                shared_pool=bool(adapter.share_pool),
                tenant_predicate=self.tenant_predicate,
                tenant_id=self.tenant_id,
                storage_backend=self.resolve_storage_backend(),
            ),
        )

    def provide_driver(self, broker: Any = None, statement_cache: Any = None) -> DriverT:
        """Return a configured Spanner SQLSpec driver instance."""
        return self.create_driver()

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this Spanner configuration with non-mutating replica or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        merged_conn = self._seed_derived_connection_config()
        if isinstance(override_conn := overrides.get("connection_config"), Mapping):
            merged_conn.update(override_conn)
        extra_updates: dict[str, Any] = (
            dict(conn_ov) if isinstance(conn_ov := overrides.get("connection_config_overrides"), Mapping) else {}
        )
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self._SPANNER_FEATURE_KEYS or key in self.driver_features:
                merged_features[key] = value
            else:
                extra_updates[key] = value
        if "project" in extra_updates and "project_id" not in extra_updates:
            extra_updates["project_id"] = extra_updates["project"]
        if "emulator_host" in extra_updates and "endpoint" not in extra_updates:
            extra_updates["endpoint"] = extra_updates["emulator_host"]
        if extract_url_alias(extra_updates, ("dsn", "url")) is not None:
            for key in ("project", "project_id", "instance_id", "database_id", "dsn", "url"):
                merged_conn.pop(key, None)
        elif any(k in extra_updates for k in ("project", "project_id", "instance_id", "database_id")):
            merged_conn.pop("dsn", None)
            merged_conn.pop("url", None)
        merged_conn.update(extra_updates)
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
        """Return Spanner adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _init_core_slots(self) -> None:
        """Initialize mode-specific cached native Spanner core driver slots."""

    def _resolve_core_driver(self) -> Any:
        """Return the underlying synchronous or asynchronous native Spanner driver."""
        raise NotImplementedError

    def _initialize_from_params(self, params: dict[str, Any]) -> None:
        """Validate tenant constraints, resolve Spanner options, and initialize base adapter state."""
        self._reject_tenant_settings(params["tenant_predicate"], params["tenant_id"], params["driver_features"])
        raw_conn, merged_features, resolved_instance, resolved_broker, resolved_share_pool, user_hook = (
            self._resolve_init_options(
                params["config"],
                connection_config=params["connection_config"],
                driver_features=params["driver_features"],
                storage_backend=params["storage_backend"],
                connection_instance=params["connection_instance"],
                statement_cache_size=params["statement_cache_size"],
                enable_sqlcommenter=params["enable_sqlcommenter"],
                broker=params["broker"],
                share_pool=params["share_pool"],
                reset_session_on_release=params["reset_session_on_release"],
                kwargs=params["kwargs"],
            )
        )
        spanner_kwargs = {key: params[key] for key in self._SPANNER_STRUCT_FIELDS if key != "broker" and key in params}
        resolved_cfg, conn_meta = self._resolve_spanner_config_and_meta(
            params["config"],
            raw_conn,
            params["connection_config"],
            resolved_broker=resolved_broker,
            spanner_kwargs=spanner_kwargs,
        )
        self._spanner_dialect = normalize_spanner_dialect(resolved_cfg.dialect)
        if resolved_instance is not None and self._spanner_dialect == "googlesql":
            for candidate in (
                getattr(getattr(resolved_instance, "config", None), "dialect", None),
                getattr(resolved_instance, "spanner_dialect", None),
                getattr(resolved_instance, "dialect", None),
            ):
                if candidate and normalize_spanner_dialect(candidate) == "spangres":
                    self._spanner_dialect = "spangres"
                    break
        self._dialect_value = sqlspec_dialect_name(self._spanner_dialect)
        self._resolved_config = resolved_cfg
        self.storage_backend = merged_features.get("storage_backend", params["storage_backend"])
        self.statement_cache_size = int(merged_features.get("statement_cache_size", params["statement_cache_size"]))
        self.enable_sqlcommenter = bool(merged_features.get("enable_sqlcommenter", params["enable_sqlcommenter"]))
        self.tenant_predicate = params["tenant_predicate"]
        self.tenant_id = params["tenant_id"]
        self._init_core_slots()
        provided_stmt_cfg = params["statement_config"]
        effective_stmt_cfg = (
            default_statement_config(self._spanner_dialect)
            if provided_stmt_cfg is None
            or normalize_spanner_dialect(provided_stmt_cfg.dialect) != self._spanner_dialect
            else provided_stmt_cfg
        )
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=params["bind_key"],
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=params["arrow_threshold_rows"],
            statement_config=effective_stmt_cfg,
            connection_config=conn_meta,
            connection_instance=resolved_instance,
            migration_config=params["migration_config"],
            driver_features=merged_features,
            extension_config=params["extension_config"],
            observability_config=params["observability_config"],
            replicas=params["replicas"],
            is_replica=params["is_replica"],
            user_hook=user_hook,
        )

    def _seed_derived_connection_config(self) -> dict[str, Any]:
        """Snapshot base `SpannerConfig` struct fields and connection metadata for `derive_pool`."""
        driver_cfg = self.driver_config
        merged_conn = {
            f: val
            for f in self._SPANNER_STRUCT_FIELDS
            if f != "broker" and (val := getattr(driver_cfg, f, None)) is not None
        }
        merged_conn.update(self.connection_config)
        return merged_conn

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Spanner replica ``derive_pool`` overrides from DSN URIs, database IDs, or mappings."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a Spanner DSN URI, endpoint URL, or database ID into replica override kwargs."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "Spanner replica specification must not be empty"
            raise ImproperConfigurationError(msg)
        scheme = urlsplit(cleaned).scheme.lower()
        if scheme in {"spanner", "spangres"}:
            return {"connection_config_overrides": {"dsn": cleaned}}
        if scheme in {"http", "https"}:
            return {"connection_config_overrides": {"endpoint": cleaned}}
        return {"connection_config_overrides": {"database_id": cleaned}}

    @classmethod
    def _resolve_init_options(
        cls,
        config: SpannerConfig | SpannerConnectionParams | Mapping[str, Any] | str | None,
        *,
        connection_config: SpannerConnectionParams | SpannerPoolParams | Mapping[str, Any] | None,
        driver_features: SpannerDriverFeatures | Mapping[str, Any] | None,
        storage_backend: SQLSpecObjectStoreBackend | str | None,
        connection_instance: Any,
        statement_cache_size: int,
        enable_sqlcommenter: bool,
        broker: Any,
        share_pool: bool | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any], Any, Any, bool, Any]:
        """Normalize raw connection kwargs, feature flags, connection instance, and broker."""
        raw_conn = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            for key, value in config.items():
                raw_conn.setdefault(key, value)
        extra_kw = dict(kwargs)
        if "reset_session_on_release" in extra_kw and reset_session_on_release is None:
            reset_session_on_release = bool(extra_kw.pop("reset_session_on_release"))
        else:
            extra_kw.pop("reset_session_on_release", None)
        for key, value in extra_kw.items():
            raw_conn.setdefault(key, value)
        pool_conn_instance = raw_conn.pop("connection_instance", None)
        pool_share = raw_conn.pop("share_pool", None)
        resolved_share_pool = (
            bool(share_pool) if share_pool is not None else bool(pool_share) if pool_share is not None else True
        )
        staleness_default = raw_conn.pop("staleness", None)
        raw_conn.pop("extra", None)
        merged_features = cls._filter_driver_features(
            driver_features,
            storage_backend=storage_backend,
            statement_cache_size=statement_cache_size,
            enable_sqlcommenter=enable_sqlcommenter,
            reset_session_on_release=reset_session_on_release,
        )
        if staleness_default is not None and "default_staleness" not in merged_features:
            merged_features["default_staleness"] = staleness_default
        features_conn_instance = merged_features.pop("connection_instance", None)
        user_hook = merged_features.pop("on_connection_create", None)
        resolved_instance = (
            connection_instance
            if connection_instance is not None
            else pool_conn_instance
            if pool_conn_instance is not None
            else features_conn_instance
        )
        resolved_broker = cls._resolve_adapter_broker(
            config if isinstance(config, SpannerConfig) else None,
            broker=broker,
            share_pool=resolved_share_pool,
        )
        return raw_conn, merged_features, resolved_instance, resolved_broker, resolved_share_pool, user_hook

    @classmethod
    def _resolve_spanner_config_and_meta(
        cls,
        config: SpannerConfig | SpannerConnectionParams | Mapping[str, Any] | str | None,
        raw_conn: Mapping[str, Any],
        connection_config: SpannerConnectionParams | SpannerPoolParams | Mapping[str, Any] | None,
        *,
        resolved_broker: Any,
        spanner_kwargs: Mapping[str, Any],
    ) -> tuple[SpannerConfig, dict[str, Any]]:
        """Resolve canonical `SpannerConfig` and populate `connection_config` metadata."""
        normalized_conn = cls._normalize_spanner_conn_dict(raw_conn)
        struct_map = {k: v for k, v in normalized_conn.items() if k in cls._SPANNER_STRUCT_FIELDS}
        config_input: SpannerConfig | Mapping[str, Any] | str | None = (
            config
            if isinstance(config, (SpannerConfig, str))
            else struct_map
            if (isinstance(config, Mapping) or struct_map)
            else None
        )
        resolved_cfg = resolve_spanner_config(config_input, broker=resolved_broker, **spanner_kwargs)
        conn_meta = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            for key, value in config.items():
                conn_meta.setdefault(key, value)
        for field_name in ("project_id", "instance_id", "database_id", "endpoint"):
            val = getattr(resolved_cfg, field_name, None)
            if val:
                conn_meta.setdefault(field_name, val)
        return resolved_cfg, conn_meta

    @staticmethod
    def _normalize_spanner_conn_dict(raw_conn: Mapping[str, Any]) -> dict[str, Any]:
        """Map Spanner connection aliases onto `SpannerConfig` struct field names."""
        normalized = dict(raw_conn)
        for alias, target in (("project", "project_id"), ("emulator_host", "endpoint"), ("url", "dsn")):
            val = normalized.pop(alias, None)
            if val is not None and target not in normalized:
                normalized[target] = val
        max_sessions, min_sessions = normalized.pop("max_sessions", None), normalized.pop("min_sessions", None)
        if "pool_size" not in normalized:
            limit = max_sessions if max_sessions is not None else min_sessions
            if limit is not None:
                normalized["pool_size"] = max(1, int(limit))
        return normalized

    @staticmethod
    def _filter_driver_features(
        driver_features: Mapping[str, Any] | None,
        *,
        storage_backend: SQLSpecObjectStoreBackend | str | None,
        statement_cache_size: int,
        enable_sqlcommenter: bool,
        reset_session_on_release: bool | None = None,
    ) -> dict[str, Any]:
        """Apply explicit Spanner feature defaults onto a copy of `driver_features`."""
        features = dict(driver_features or {})
        if storage_backend is not None and "storage_backend" not in features:
            features["storage_backend"] = storage_backend
        features.setdefault("statement_cache_size", statement_cache_size)
        if enable_sqlcommenter:
            features.setdefault("enable_sqlcommenter", True)
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)
        return features

    @staticmethod
    def _reject_tenant_settings(
        tenant_predicate: Any, tenant_id: Any, driver_features: Mapping[str, Any] | None
    ) -> None:
        """Raise `NotSupportedError` when tenant session enforcement is requested for Spanner."""
        if (
            tenant_predicate is not None
            or tenant_id is not None
            or (
                driver_features
                and (
                    driver_features.get("tenant_predicate") is not None or driver_features.get("tenant_id") is not None
                )
            )
        ):
            raise NotSupportedError("Tenant session enforcement is unsupported for Cloud Spanner")


class SpannerSyncConfig(
    _SpannerConfigMixin[SpannerSyncDriver],
    SyncAdapterConfig[SpannerConfig, SpannerConnection, SyncSpannerDriver, SpannerSyncDriver],
):
    """Synchronous SQLSpec adapter configuration for Cloud Spanner GoogleSQL and Spangres."""

    __slots__ = (
        "_cached_core",
        "_dialect_value",
        "_initialized_conns",
        "_resolved_config",
        "_spanner_dialect",
        "_user_connection_hook",
        "enable_sqlcommenter",
        "statement_cache_size",
        "storage_backend",
        "tenant_id",
        "tenant_predicate",
    )

    connection_type: ClassVar[type[Any]] = SyncSpannerDriver
    _driver_cls: ClassVar[type[SyncSpannerDriver]] = SyncSpannerDriver
    driver_type: ClassVar[type[SpannerSyncDriver]] = SpannerSyncDriver
    _connection_context_class: ClassVar[type[Any]] = SpannerSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SpannerSyncSessionContext

    if TYPE_CHECKING:
        _cached_core: SyncSpannerDriver | None

    def create_connection(self) -> Any:
        """Return a ``SpannerConnection`` over the synchronous core driver."""
        core = self._resolve_core_driver()
        return SpannerConnection(core) if isinstance(core, SyncSpannerDriver) else core

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: "str | UUID | Any | None" = None,
        bypass_tenant: bool = False,
        transaction: bool = False,
        staleness: StalenessBound | None = None,
        read_only: bool | None = None,
        lazy_begin: bool = False,
        **kwargs: Any,
    ) -> AbstractContextManager[SpannerSyncDriver]:
        """Yield an isolated ``SpannerSyncDriver`` for autocommit, ReadOnly snapshot, or ReadWrite transaction."""
        self._reject_tenant_settings(kwargs.get("tenant_predicate"), kwargs.get("tenant_id"), None)
        return super().provide_session(
            *args,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            transaction=transaction,
            staleness=staleness,
            read_only=read_only,
            lazy_begin=lazy_begin,
            **kwargs,
        )

    def close(self) -> None:
        """Close the cached synchronous Spanner core driver and adapter pool."""
        if self._cached_core is not None:
            if callable(close_fn := getattr(self._cached_core, "close", None)):
                close_fn()
            self._cached_core = None
        super().close()

    def _init_core_slots(self) -> None:
        self._cached_core = None

    def _resolve_core_driver(self) -> Any:
        conn: object = self.connection_instance
        if conn is not None:
            return conn.driver if isinstance(conn, SpannerConnection) else conn
        if self._cached_core is None:
            self._cached_core = SyncSpannerDriver(self.resolve_spanner_config())
        return self._cached_core


class SpannerAsyncConfig(
    _SpannerConfigMixin[SpannerAsyncDriver],
    AsyncAdapterConfig[SpannerConfig, SpannerConnection, AsyncSpannerDriver, SpannerAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration for Cloud Spanner GoogleSQL and Spangres."""

    __slots__ = (
        "_cached_core",
        "_cached_sync_core",
        "_dialect_value",
        "_initialized_conns",
        "_resolved_config",
        "_spanner_dialect",
        "_user_connection_hook",
        "enable_sqlcommenter",
        "statement_cache_size",
        "storage_backend",
        "tenant_id",
        "tenant_predicate",
    )

    connection_type: ClassVar[type[Any]] = AsyncSpannerDriver
    _driver_cls: ClassVar[type[AsyncSpannerDriver]] = AsyncSpannerDriver
    driver_type: ClassVar[type[SpannerAsyncDriver]] = SpannerAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = SpannerAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SpannerAsyncSessionContext

    if TYPE_CHECKING:
        _cached_core: AsyncSpannerDriver | None
        _cached_sync_core: SyncSpannerDriver | None

    def create_connection(self) -> Any:
        """Return a ``SpannerConnection`` for synchronous SQLSpec tooling."""
        core = self._resolve_sync_core_driver()
        return SpannerConnection(core) if isinstance(core, SyncSpannerDriver) else core

    def provide_session(
        self,
        *args: Any,
        statement_config: StatementConfig | None = None,
        tenant: "str | UUID | Any | None" = None,
        bypass_tenant: bool = False,
        transaction: bool = False,
        staleness: StalenessBound | None = None,
        read_only: bool | None = None,
        lazy_begin: bool = False,
        **kwargs: Any,
    ) -> AbstractAsyncContextManager[SpannerAsyncDriver]:
        """Yield an isolated ``SpannerAsyncDriver`` for autocommit, ReadOnly snapshot, or ReadWrite transaction."""
        self._reject_tenant_settings(kwargs.get("tenant_predicate"), kwargs.get("tenant_id"), None)
        return super().provide_session(
            *args,
            statement_config=statement_config,
            tenant=tenant,
            bypass_tenant=bypass_tenant,
            transaction=transaction,
            staleness=staleness,
            read_only=read_only,
            lazy_begin=lazy_begin,
            **kwargs,
        )

    async def close(self) -> None:
        """Close cached asynchronous and synchronous Spanner core drivers and adapter pool."""
        if self._cached_core is not None:
            if callable(close_fn := getattr(self._cached_core, "close", None)):
                res = close_fn()
                if inspect.isawaitable(res):
                    await res
            self._cached_core = None
        if self._cached_sync_core is not None:
            if callable(sync_close_fn := getattr(self._cached_sync_core, "close", None)):
                await asyncio.to_thread(sync_close_fn)
            self._cached_sync_core = None
        await super().close()

    def _init_core_slots(self) -> None:
        self._cached_core = None
        self._cached_sync_core = None

    def _adapt_async_connection(self, conn: Any) -> Any:
        if isinstance(conn, (SyncSpannerDriver, SpannerConnection)):
            raise ImproperConfigurationError(
                f"{type(self).__name__} requires an AsyncSpannerDriver or native async connection; "
                f"got {type(conn).__name__}"
            )
        return conn

    def _resolve_core_driver(self) -> Any:
        if self.connection_instance is not None:
            return self._adapt_async_connection(self.connection_instance)
        if self._cached_core is None:
            self._cached_core = AsyncSpannerDriver(self.resolve_spanner_config())
        return self._cached_core

    def _resolve_sync_core_driver(self) -> Any:
        conn: object = self.connection_instance
        if isinstance(conn, SyncSpannerDriver):
            return conn
        if isinstance(conn, SpannerConnection):
            return conn.driver
        if self._cached_sync_core is None:
            self._cached_sync_core = SyncSpannerDriver(self.resolve_spanner_config())
        return self._cached_sync_core


class SpangresSyncConfig(SpannerSyncConfig):
    """Synchronous SQLSpec adapter configuration defaulting to Spanner PostgreSQL (``spangres``)."""

    __slots__ = ()
    dialect: ClassVar[str] = cast("str", _ConfigDialectDescriptor("spangres"))

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("dialect", "spangres")
        super().__init__(*args, **kwargs)
        self._dialect_value = "spangres"


class SpangresAsyncConfig(SpannerAsyncConfig):
    """Asynchronous SQLSpec adapter configuration defaulting to Spanner PostgreSQL (``spangres``)."""

    __slots__ = ()
    dialect: ClassVar[str] = cast("str", _ConfigDialectDescriptor("spangres"))

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        kwargs.setdefault("dialect", "spangres")
        super().__init__(*args, **kwargs)
        self._dialect_value = "spangres"


def _needs_connect(conn: Any) -> bool:
    is_connected = getattr(conn, "is_connected", None)
    if is_connected is not None:
        return not bool(is_connected)
    return bool(getattr(conn, "closed", False)) or (hasattr(conn, "_client") and getattr(conn, "_client", None) is None)


def _has_active_tx(conn: Any) -> bool:
    return bool(getattr(conn, "in_transaction", False) or getattr(conn, "active_transaction", None) is not None)


def _rollback_connection_sync(conn: Any, *, force: bool = False) -> None:
    if conn is not None and (force or _has_active_tx(conn)) and callable(fn := getattr(conn, "rollback", None)):
        fn()


async def _rollback_connection_async(conn: Any, *, force: bool = False) -> None:
    if conn is not None and (force or _has_active_tx(conn)) and callable(fn := getattr(conn, "rollback", None)):
        res = fn()
        if inspect.isawaitable(res):
            await shield_cleanup(res)


def _clear_conn_tx_state(conn: Any) -> None:
    if hasattr(conn, "_active_transaction"):
        conn._active_transaction = None
    if hasattr(conn, "_in_transaction"):
        conn._in_transaction = False


def _exit_triplet(
    primary_exc: BaseException | None,
    exc_type: type[BaseException] | None,
    exc_val: BaseException | None,
    exc_tb: TracebackType | None,
) -> tuple[type[BaseException] | None, BaseException | None, TracebackType | None]:
    return (
        (type(primary_exc), primary_exc, primary_exc.__traceback__)
        if primary_exc is not None
        else (exc_type, exc_val, exc_tb)
    )


def _clear_driver_tx_state(driver: Any) -> None:
    for attr in ("_in_transaction", "_session_managed_tx", "_lazy_begin"):
        if hasattr(driver, attr):
            setattr(driver, attr, False)


def _suppress_exit_sync(ctx: Any, exc: BaseException, label: str) -> None:
    try:
        ctx.__exit__(type(exc), exc, exc.__traceback__)
    except BaseException as cleanup_exc:
        _logger.debug(label, exc_info=True)
        if cleanup_exc is not exc:
            exc.add_note(f"{label}: {cleanup_exc!r}")


async def _suppress_exit_async(ctx: Any, exc: BaseException, label: str) -> None:
    try:
        await ctx.__aexit__(type(exc), exc, exc.__traceback__)
    except BaseException as cleanup_exc:
        _logger.debug(label, exc_info=True)
        if cleanup_exc is not exc:
            exc.add_note(f"{label}: {cleanup_exc!r}")
