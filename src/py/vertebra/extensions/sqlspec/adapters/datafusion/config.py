"""Apache DataFusion synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast

from sqlspec.core import StatementConfig

from vertebra.db.adapters.datafusion.config import DataFusionConfig, DataFusionMode, TableRegistration
from vertebra.db.adapters.datafusion.driver import DataFusionEngine
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    build_connection_config,
    build_statement_config,
    coerce_table_registrations,
    enable_information_schema,
)
from vertebra.extensions.sqlspec.adapters.datafusion.driver import DataFusionAsyncDriver, DataFusionSyncDriver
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
)
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import run_sync

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[DataFusionEngine]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[DataFusionEngine]
    _SyncSessionBase = AdapterSyncSessionContext[Any]
    _AsyncSessionBase = AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "DataFusionAsyncConfig",
    "DataFusionAsyncConnectionContext",
    "DataFusionAsyncSessionContext",
    "DataFusionConnectionParams",
    "DataFusionDriverFeatures",
    "DataFusionPoolParams",
    "DataFusionSyncConfig",
    "DataFusionSyncConnectionContext",
    "DataFusionSyncSessionContext",
)


class DataFusionConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `DataFusionSyncConfig` and `DataFusionAsyncConfig`."""

    dsn: NotRequired[str]
    """DataFusion connection DSN string."""
    url: NotRequired[str]
    """DataFusion `datafusion://` connection URL string."""
    mode: NotRequired[DataFusionMode]
    """Execution topology (`in_process`)."""
    target_partitions: NotRequired[int]
    """Target query execution parallelism across CPU partitions."""
    memory_limit_mb: NotRequired[int]
    """Per-context DataFusion execution memory pool cap in megabytes."""
    tables: NotRequired[
        Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, str | TableRegistration | Mapping[str, Any]]
    ]
    """File or remote table sources registered on engine creation."""
    arrow_tables: NotRequired[Mapping[str, Any]]
    """In-memory PyArrow tables registered on engine creation."""
    object_stores: NotRequired[Mapping[str, SyncObjectStore]]
    """Object-store backends bound to URI prefixes for remote table reads."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class DataFusionPoolParams(DataFusionConnectionParams, total=False):
    """Typed pool parameters extending `DataFusionConnectionParams`."""

    min_size: NotRequired[int]
    """Accepted for interface parity; ignored by embedded DataFusion."""
    max_size: NotRequired[int]
    """Accepted for interface parity; ignored by embedded DataFusion."""
    share_pool: NotRequired[bool]
    """Accepted for interface parity; embedded DataFusion engines are unpooled."""


class DataFusionDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for DataFusion SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established DataFusion engine."""
    reset_session_on_release: NotRequired[bool]
    """Accepted for interface parity with pooled adapters."""
    tables: NotRequired[
        Sequence[TableRegistration | Mapping[str, Any]] | Mapping[str, str | TableRegistration | Mapping[str, Any]]
    ]
    """File or remote table sources registered on engine creation."""
    arrow_tables: NotRequired[Mapping[str, Any]]
    """In-memory PyArrow tables registered on engine creation."""
    object_stores: NotRequired[Mapping[str, SyncObjectStore]]
    """Object-store backends bound to URI prefixes for remote table reads."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""


class DataFusionSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager yielding a configured `DataFusionEngine`."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager yielding a configured `DataFusionEngine`."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `DataFusionSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = DataFusionSyncConnectionContext
    _engine_label: ClassVar[str] = "DataFusion"


class DataFusionAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `DataFusionAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = DataFusionAsyncConnectionContext
    _engine_label: ClassVar[str] = "DataFusion"


class _DataFusionConfigMixin(AdapterLifecycleMixin):
    """Shared DataFusion configuration, source registration, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_datafusion"
    dialect: ClassVar[str] = "datafusion"
    _config_cls: ClassVar[type[DataFusionConfig]] = DataFusionConfig
    supports_transactions: ClassVar[bool] = False
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.events",
        "DataFusionEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.litestar",
        "DataFusionLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DataFusionConnectionParams": DataFusionConnectionParams,
        "DataFusionDriverFeatures": DataFusionDriverFeatures,
        "DataFusionPoolParams": DataFusionPoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"min_size", "max_size", "share_pool"})
    _EXTRA_DEFAULT_FEATURES: ClassVar[Mapping[str, Any]] = {"autocommit": True}
    _REGISTRATION_KEYS: ClassVar[frozenset[str]] = frozenset({"tables", "arrow_tables", "object_stores"})
    _DATAFUSION_URL_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn")
    _URL_RESET_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn", "mode", "target_partitions", "memory_limit_mb")

    if TYPE_CHECKING:
        driver_config: DataFusionConfig
        _tables: tuple[TableRegistration, ...]
        _arrow_tables: dict[str, Any]
        _object_stores: dict[str, SyncObjectStore]
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DataFusionConfig | DataFusionConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DataFusionConnectionParams | DataFusionPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DataFusionDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize DataFusion SQLSpec configuration with optional table, Arrow, and store registrations."""
        if replicas is True or (replicas is not None and bool(replicas)):
            msg = "DataFusion does not support read replicas"
            raise ImproperConfigurationError(msg)

        reg_source: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            reg_source.update(config)
        reg_kwargs = dict(kwargs)
        feat_map = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        self._tables = coerce_table_registrations(_pop_registration_option(reg_kwargs, reg_source, feat_map, "tables"))
        self._arrow_tables = _normalize_mapping_option(
            "arrow_tables", _pop_registration_option(reg_kwargs, reg_source, feat_map, "arrow_tables")
        )
        self._object_stores = cast(
            "dict[str, SyncObjectStore]",
            _normalize_mapping_option(
                "object_stores", _pop_registration_option(reg_kwargs, reg_source, feat_map, "object_stores")
            ),
        )
        resolved_cfg, _, _, normalized_conn, features, _ = self._prepare_adapter_setup(
            config,
            build_fn=build_connection_config,
            share_pool=False,
            broker=None,
            connection_config=reg_source,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=reg_kwargs,
            force_unpooled=True,
            extra_build_exclude=self._REGISTRATION_KEYS,
        )
        resolved_stmt_cfg = statement_config
        json_ser = features.get("json_serializer")
        json_deser = features.get("json_deserializer")
        if resolved_stmt_cfg is None and (callable(json_ser) or callable(json_deser)):
            resolved_stmt_cfg = build_statement_config(
                json_serializer=cast("Any", json_ser) if callable(json_ser) else None,
                json_deserializer=cast("Any", json_deser) if callable(json_deser) else None,
            )
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=bind_key,
            broker=None,
            share_pool=False,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=resolved_stmt_cfg,
            connection_config=normalized_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=None,
            is_replica=is_replica,
        )

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this DataFusion configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        driver_cfg = self.driver_config
        merged_conn: dict[str, Any] = {
            "mode": driver_cfg.mode,
            "target_partitions": int(driver_cfg.target_partitions),
            "memory_limit_mb": int(driver_cfg.memory_limit_mb),
        }
        if self._tables:
            merged_conn["tables"] = self._tables
        if self._arrow_tables:
            merged_conn["arrow_tables"] = dict(self._arrow_tables)
        if self._object_stores:
            merged_conn["object_stores"] = dict(self._object_stores)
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
        if any(
            alias in extra_updates
            and extra_updates[alias] is not None
            and (not isinstance(extra_updates[alias], str) or bool(extra_updates[alias].strip()))
            for alias in self._DATAFUSION_URL_KEYS
        ):
            for key in self._URL_RESET_KEYS:
                if key not in extra_updates:
                    merged_conn.pop(key, None)

        merged_conn.update(extra_updates)

        return cast(
            "Self",
            self._clone_derived_adapter(
                self,
                overrides,
                connection_config=merged_conn,
                driver_features=merged_features,
                is_replica=bool(overrides.get("is_replica", False)),
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return DataFusion adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _detach_pool_finalizer(self) -> None:
        adapter: Any = self
        stale_fin = adapter._pool_finalizer
        adapter._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        adapter._pool_is_shared = False

    def _build_datafusion_engine(self) -> DataFusionEngine:
        """Construct a configured `DataFusionEngine`, enable `information_schema`, and register sources."""
        engine = DataFusionEngine(self.driver_config)
        enable_information_schema(engine)
        for prefix, store in self._object_stores.items():
            engine.register_object_store(prefix, store)
        for name, arrow_table in self._arrow_tables.items():
            engine.register_arrow_table(name, arrow_table)
        for registration in self._tables:
            engine.register_table(registration)
        return engine

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Reject read-replica configuration because embedded DataFusion has no replica topology."""
        msg = "DataFusion does not support read replicas"
        raise ImproperConfigurationError(msg)


class DataFusionSyncConfig(
    _DataFusionConfigMixin,
    SyncAdapterConfig[DataFusionConfig, DataFusionEngine, DataFusionEngine, DataFusionSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `DataFusionEngine`."""

    __slots__ = ("_arrow_tables", "_initialized_conns", "_object_stores", "_tables", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = DataFusionEngine
    _driver_cls: ClassVar[type[DataFusionEngine]] = DataFusionEngine
    driver_type: ClassVar[type[DataFusionSyncDriver]] = DataFusionSyncDriver
    _connection_context_class: ClassVar[type[Any]] = DataFusionSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DataFusionSyncSessionContext

    def create_connection(self) -> DataFusionEngine:
        """Construct and return a fresh configured `DataFusionEngine`."""
        return self._build_datafusion_engine()

    def _create_pool(self) -> DataFusionEngine:
        """Instantiate an unpooled `DataFusionEngine` configured with information schema and sources."""
        self._detach_pool_finalizer()
        return self._build_datafusion_engine()


class DataFusionAsyncConfig(
    _DataFusionConfigMixin,
    AsyncAdapterConfig[DataFusionConfig, DataFusionEngine, DataFusionEngine, DataFusionAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `DataFusionEngine`."""

    __slots__ = ("_arrow_tables", "_initialized_conns", "_object_stores", "_tables", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = DataFusionEngine
    _driver_cls: ClassVar[type[DataFusionEngine]] = DataFusionEngine
    driver_type: ClassVar[type[DataFusionAsyncDriver]] = DataFusionAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DataFusionAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DataFusionAsyncSessionContext

    async def create_connection(self) -> DataFusionEngine:
        """Construct and return a fresh configured `DataFusionEngine`."""
        return await run_sync(self._build_datafusion_engine)

    def _acquire_pool_sync(self) -> DataFusionEngine:
        """Acquire and cache the configured `DataFusionEngine` synchronously."""
        if self.connection_instance is not None:
            return self.connection_instance
        self._detach_pool_finalizer()
        engine = self._build_datafusion_engine()
        self.connection_instance = engine
        return engine

    async def _create_pool(self) -> DataFusionEngine:
        """Instantiate an unpooled `DataFusionEngine` configured with information schema and sources."""
        self._detach_pool_finalizer()
        return await run_sync(self._build_datafusion_engine)


def _pop_registration_option(
    filtered_kwargs: dict[str, Any],
    raw_conn: dict[str, Any],
    features: Mapping[str, Any],
    key: str,
) -> Any:
    raw = filtered_kwargs.pop(key, None)
    conn_val = raw_conn.pop(key, None)
    if raw is not None:
        return raw
    return conn_val if conn_val is not None else features.get(key)


def _normalize_mapping_option(name: str, value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        msg = f"DataFusion {name!r} must be a mapping, got {type(value).__name__}"
        raise ImproperConfigurationError(msg)
    return {str(k): v for k, v in value.items()}
