"""Apache DataFusion synchronous and asynchronous SQLSpec adapter configurations."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast

import anyio.to_thread
from sqlspec.core import StatementConfig

from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.adapters.datafusion.driver import DataFusionEngine
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.datafusion._typing import (
    DataFusionAsyncConnectionContext,
    DataFusionAsyncSessionContext,
    DataFusionConnectionParams,
    DataFusionDriverFeatures,
    DataFusionPoolParams,
    DataFusionSyncConnectionContext,
    DataFusionSyncSessionContext,
)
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
    _AdapterLifecycleMixin,
)
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "DataFusionAsyncConfig",
    "DataFusionSyncConfig",
)


class _DataFusionConfigMixin(_AdapterLifecycleMixin):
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

        (
            resolved_cfg,
            normalized_conn,
            features,
            resolved_stmt_cfg,
            tables,
            arrow_tables,
            object_stores,
        ) = self._prepare_setup(
            config,
            connection_config=connection_config,
            driver_features=driver_features,
            statement_config=statement_config,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
        )
        self._tables = tables
        self._arrow_tables = arrow_tables
        self._object_stores = object_stores
        self._initialized_conns = InitializedConnections()
        self._user_connection_hook = features.pop("on_connection_create", None)
        cast("Any", super()).__init__(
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
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook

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

    @classmethod
    def _prepare_setup(
        cls,
        config: DataFusionConfig | DataFusionConnectionParams | str | None,
        *,
        connection_config: DataFusionConnectionParams | DataFusionPoolParams | Mapping[str, Any] | None,
        driver_features: DataFusionDriverFeatures | Mapping[str, Any] | None,
        statement_config: StatementConfig | None,
        reset_session_on_release: bool | None,
        kwargs: Mapping[str, Any],
    ) -> tuple[
        DataFusionConfig,
        dict[str, Any],
        dict[str, Any],
        StatementConfig | None,
        tuple[TableRegistration, ...],
        dict[str, Any],
        dict[str, SyncObjectStore],
    ]:
        """Normalize DataFusion connection settings, source registrations, features, and statement config."""
        raw_conn: dict[str, Any] = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        if isinstance(config, Mapping):
            raw_conn.update(config)
        elif isinstance(config, str) and config.strip():
            raw_conn.setdefault("url", config.strip())

        features: dict[str, Any] = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        features.setdefault("autocommit", True)
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)

        filtered_kwargs: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key == "reset_session_on_release":
                features.setdefault("reset_session_on_release", bool(value))
            elif key in cls._POOL_ONLY_KEYS:
                raw_conn[key] = value
            else:
                filtered_kwargs[key] = value
                raw_conn[key] = value

        raw_tables = filtered_kwargs.pop("tables", None)
        if raw_tables is None:
            raw_tables = raw_conn.pop("tables", None)
        else:
            raw_conn.pop("tables", None)
        if raw_tables is None:
            raw_tables = features.get("tables")
        tables = coerce_table_registrations(raw_tables)

        raw_arrow_tables = filtered_kwargs.pop("arrow_tables", None)
        if raw_arrow_tables is None:
            raw_arrow_tables = raw_conn.pop("arrow_tables", None)
        else:
            raw_conn.pop("arrow_tables", None)
        if raw_arrow_tables is None:
            raw_arrow_tables = features.get("arrow_tables")
        arrow_tables = _normalize_mapping_option("arrow_tables", raw_arrow_tables)

        raw_object_stores = filtered_kwargs.pop("object_stores", None)
        if raw_object_stores is None:
            raw_object_stores = raw_conn.pop("object_stores", None)
        else:
            raw_conn.pop("object_stores", None)
        if raw_object_stores is None:
            raw_object_stores = features.get("object_stores")
        object_stores = cast(
            "dict[str, SyncObjectStore]", _normalize_mapping_option("object_stores", raw_object_stores)
        )

        build_conn = {
            k: v for k, v in raw_conn.items() if k not in cls._POOL_ONLY_KEYS and k not in cls._REGISTRATION_KEYS
        }
        build_overrides = {
            k: v for k, v in filtered_kwargs.items() if k not in cls._POOL_ONLY_KEYS and k not in cls._REGISTRATION_KEYS
        }

        explicit_cfg = config if isinstance(config, DataFusionConfig) else None
        resolved_cfg, _ = cls._resolve_engine_config(
            explicit_cfg,
            build_fn=build_connection_config,
            share_pool=False,
            broker=None,
            connection_config=build_conn,
            driver_features=features,
            kwargs=build_overrides,
        )

        resolved_stmt_cfg = statement_config
        json_ser = features.get("json_serializer")
        json_deser = features.get("json_deserializer")
        if resolved_stmt_cfg is None and (callable(json_ser) or callable(json_deser)):
            resolved_stmt_cfg = build_statement_config(
                json_serializer=cast("Any", json_ser) if callable(json_ser) else None,
                json_deserializer=cast("Any", json_deser) if callable(json_deser) else None,
            )

        return resolved_cfg, raw_conn, features, resolved_stmt_cfg, tables, arrow_tables, object_stores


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
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionSyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionSyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionSyncADKArtifactStore",
        package="google-adk",
    )

    def create_connection(self) -> DataFusionEngine:
        """Construct and return a fresh configured `DataFusionEngine`."""
        return self._build_datafusion_engine()

    def _create_pool(self) -> DataFusionEngine:
        """Instantiate an unpooled `DataFusionEngine` configured with information schema and sources."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        self._pool_is_shared = False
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
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionAsyncADKArtifactStore",
        package="google-adk",
    )

    async def create_connection(self) -> DataFusionEngine:
        """Construct and return a fresh configured `DataFusionEngine`."""
        return await anyio.to_thread.run_sync(self._build_datafusion_engine)

    def _acquire_pool_sync(self) -> DataFusionEngine:
        """Acquire and cache the configured `DataFusionEngine` synchronously."""
        if self.connection_instance is not None:
            return self.connection_instance
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        engine = self._build_datafusion_engine()
        self._pool_is_shared = False
        self.connection_instance = engine
        return engine

    async def _create_pool(self) -> DataFusionEngine:
        """Instantiate an unpooled `DataFusionEngine` configured with information schema and sources."""
        stale_fin = self._pool_finalizer
        self._pool_finalizer = None
        if stale_fin is not None:
            stale_fin.detach()
        self._pool_is_shared = False
        return await anyio.to_thread.run_sync(self._build_datafusion_engine)


def _normalize_mapping_option(name: str, value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        msg = f"DataFusion {name!r} must be a mapping, got {type(value).__name__}"
        raise ImproperConfigurationError(msg)
    return {str(k): v for k, v in value.items()}
