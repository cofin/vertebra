"""BigQuery synchronous and asynchronous SQLSpec adapter configuration classes."""

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast
from urllib.parse import unquote, urlsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    SyncBigQueryDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.driver import NotSupportedError
from vertebra.extensions.sqlspec.adapters.bigquery._typing import (
    BigQueryAsyncConnectionContext,
    BigQueryAsyncSessionContext,
    BigQueryConnectionParams,
    BigQueryDriverFeatures,
    BigQueryPoolParams,
    BigQuerySyncConnectionContext,
    BigQuerySyncSessionContext,
)
from vertebra.extensions.sqlspec.adapters.bigquery.core import (
    BIGQUERY_DEFAULT_SCOPES,
    BigQueryConnection,
    default_statement_config,
    resolve_bigquery_config,
)
from vertebra.extensions.sqlspec.adapters.bigquery.driver import (
    BigQueryAsyncDriver,
    BigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.driver import (
    AsyncAdapterConfig,
    InitializedConnections,
    LazyStoreAttr,
    SyncAdapterConfig,
    _AdapterLifecycleMixin,
)
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "BigQueryAsyncConfig",
    "BigQuerySyncConfig",
)


class _BigQueryConfigMixin(_AdapterLifecycleMixin):
    """Shared no-I/O BigQuery configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_bigquery"
    dialect: ClassVar[str] = "bigquery"
    _config_cls: ClassVar[type[BigQueryConfig]] = BigQueryConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.events",
        "BigQueryEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.litestar",
        "BigQueryLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "BigQueryConnection": BigQueryConnection,
        "BigQueryConnectionParams": BigQueryConnectionParams,
        "BigQueryDriverFeatures": BigQueryDriverFeatures,
        "BigQueryPoolParams": BigQueryPoolParams,
    }
    _BIGQUERY_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "enable_native_storage",
            "job_retry_deadline",
            "json_deserializer",
            "json_serializer",
            "native_export_connection",
            "on_connection_create",
            "reset_session_on_release",
            "session_enabled",
            "storage_backend",
            "tenant_session_key",
        }
    )
    _INHERITED_DRIVER_ATTRS: ClassVar[tuple[str, ...]] = (
        "credentials_path",
        "maximum_bytes_billed",
        "rest_endpoint",
        "storage_endpoint",
        "job_timeout_ms",
        "priority",
        "labels",
        "quota_project_id",
        "access_token",
        "token_cache",
        "use_gcloud_cli",
        "pool_size",
        "statement_cache_capacity",
        "use_shm_cache",
        "arrow_compression",
        "max_read_streams",
        "ca_pem",
    )

    if TYPE_CHECKING:
        driver_config: BigQueryConfig
        _connection_shim: BigQueryConnection | None
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: BigQueryConfig | BigQueryConnectionParams | Mapping[str, Any] | str | None = None,
        *,
        dsn: str | None = None,
        project_id: str | None = None,
        dataset_id: str | None = None,
        location: str = "US",
        credentials_path: str | None = None,
        scopes: Sequence[str] = BIGQUERY_DEFAULT_SCOPES,
        session_enabled: bool | None = None,
        maximum_bytes_billed: int | None = None,
        rest_endpoint: str | None = None,
        storage_endpoint: str | None = None,
        token_cache: Any = None,
        connection_instance: Any = None,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: BigQueryConnectionParams | BigQueryPoolParams | dict[str, Any] | None = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: BigQueryDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        tenant_predicate: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize BigQuery SQLSpec adapter configuration."""
        self._reject_tenant_predicate(tenant_predicate)
        resolved_cfg, merged_conn_cfg, features, resolved_instance, resolved_share_pool, user_hook = (
            self._prepare_setup(
                config,
                connection_config,
                driver_features,
                dsn=dsn,
                project_id=project_id,
                dataset_id=dataset_id,
                location=location,
                credentials_path=credentials_path,
                scopes=scopes,
                session_enabled=session_enabled,
                maximum_bytes_billed=maximum_bytes_billed,
                rest_endpoint=rest_endpoint,
                storage_endpoint=storage_endpoint,
                token_cache=token_cache,
                connection_instance=connection_instance,
                share_pool=share_pool,
                reset_session_on_release=reset_session_on_release,
                kwargs=kwargs,
            )
        )
        self._init_shim_state()
        self._connection_shim = None
        self._initialized_conns = InitializedConnections()
        self._user_connection_hook = user_hook
        cast("Any", super()).__init__(
            resolved_cfg,
            bind_key=bind_key,
            broker=broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config or default_statement_config(),
            connection_config=merged_conn_cfg,
            connection_instance=resolved_instance,
            migration_config=migration_config,
            driver_features=features,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )
        if self._user_connection_hook is not None:
            self.driver_features["on_connection_create"] = self._user_connection_hook

    @property
    def project_id(self) -> str | None:
        """Return configured BigQuery project ID."""
        val = getattr(self.driver_config, "project_id", None)
        return str(val) if val else None

    @property
    def dataset_id(self) -> str | None:
        """Return configured BigQuery dataset ID."""
        val = getattr(self.driver_config, "dataset_id", None)
        return str(val) if val else None

    def derive_pool(self, **overrides: Any) -> Self:
        """Clone this BigQuery configuration with non-mutating replica or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        merged_conn = self._seed_derived_connection_config()
        override_conn = overrides.get("connection_config")
        if isinstance(override_conn, Mapping):
            merged_conn.update(override_conn)

        extra_updates: dict[str, Any] = {}
        conn_overrides = overrides.get("connection_config_overrides")
        if isinstance(conn_overrides, Mapping):
            extra_updates.update(conn_overrides)
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self._BIGQUERY_FEATURE_KEYS or key in self.driver_features:
                merged_features[key] = value
            else:
                extra_updates[key] = value

        if "project" in extra_updates and "project_id" not in extra_updates:
            extra_updates["project_id"] = extra_updates["project"]
        elif "project_id" in extra_updates and "project" not in extra_updates:
            extra_updates["project"] = extra_updates["project_id"]
        if "dataset" in extra_updates and "dataset_id" not in extra_updates:
            extra_updates["dataset_id"] = extra_updates["dataset"]

        has_dsn_override = any(
            isinstance(extra_updates.get(k), str) and extra_updates[k].strip() for k in ("dsn", "url")
        )
        if has_dsn_override:
            for key in ("project", "project_id", "dataset", "dataset_id", "dsn", "url"):
                merged_conn.pop(key, None)
        elif any(k in extra_updates for k in ("project", "project_id", "dataset", "dataset_id")):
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
        """Return BigQuery adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _init_shim_state(self) -> None:
        """Initialize mode-specific connection shim driver slots."""

    def _seed_derived_connection_config(self) -> dict[str, Any]:
        """Snapshot base BigQuery driver and connection settings for `derive_pool`."""
        driver_cfg = self.driver_config
        merged_conn: dict[str, Any] = {
            "project_id": str(getattr(driver_cfg, "project_id", "") or ""),
            "location": str(getattr(driver_cfg, "location", "US") or "US"),
            "scopes": tuple(getattr(driver_cfg, "scopes", BIGQUERY_DEFAULT_SCOPES)),
        }
        dataset_val = getattr(driver_cfg, "dataset_id", None)
        if dataset_val is not None:
            merged_conn["dataset_id"] = dataset_val
        for attr in self._INHERITED_DRIVER_ATTRS:
            val = getattr(driver_cfg, attr, None)
            if val is not None:
                merged_conn[attr] = val
        merged_conn.update(self.connection_config)
        return merged_conn

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build BigQuery replica `derive_pool` overrides from DSN URIs, project IDs, or mappings."""
        if isinstance(spec_input, bool):
            msg = f"{type(self).__name__} requires explicit replica project or connection configuration"
            raise ImproperConfigurationError(msg)
        if isinstance(spec_input, str):
            endpoint = spec_input.strip()
            if not endpoint:
                msg = "BigQuery replica specification must not be empty"
                raise ImproperConfigurationError(msg)
            parsed = urlsplit(endpoint)
            if parsed.scheme.lower() in {"bigquery", "bq"}:
                conn_overrides: dict[str, Any] = {"project_id": parsed.netloc, "project": parsed.netloc}
                dataset = unquote(parsed.path.lstrip("/"))
                if dataset:
                    conn_overrides["dataset_id"] = dataset
                return {"connection_config_overrides": conn_overrides}
            return {"connection_config_overrides": {"project_id": endpoint, "project": endpoint}}
        return self._build_mapping_replica_overrides(spec_input)

    @staticmethod
    def _reject_tenant_predicate(tenant_predicate: Any) -> None:
        """Raise `NotSupportedError` when a tenant predicate is supplied to BigQuery."""
        if tenant_predicate is not None:
            msg = "BigQuery does not support tenant_predicate scoping"
            raise NotSupportedError(msg)

    @classmethod
    def _prepare_setup(
        cls,
        config: BigQueryConfig | BigQueryConnectionParams | Mapping[str, Any] | str | None,
        connection_config: BigQueryConnectionParams | BigQueryPoolParams | Mapping[str, Any] | None,
        driver_features: BigQueryDriverFeatures | Mapping[str, Any] | None,
        *,
        dsn: str | None,
        project_id: str | None,
        dataset_id: str | None,
        location: str,
        credentials_path: str | None,
        scopes: Sequence[str] | None,
        session_enabled: bool | None,
        maximum_bytes_billed: int | None,
        rest_endpoint: str | None,
        storage_endpoint: str | None,
        token_cache: Any,
        connection_instance: Any,
        share_pool: bool | None,
        reset_session_on_release: bool | None,
        kwargs: dict[str, Any],
    ) -> tuple[BigQueryConfig, dict[str, Any], dict[str, Any], Any, bool, Any]:
        """Normalize BigQuery config, pool options, `driver_features`, and `connection_instance`."""
        raw_conn = dict(connection_config) if isinstance(connection_config, Mapping) else {}
        pool_conn_instance = raw_conn.pop("connection_instance", None)
        pool_share = raw_conn.pop("share_pool", None)
        resolved_share_pool = (
            bool(share_pool) if share_pool is not None else bool(pool_share) if pool_share is not None else True
        )

        features = dict(driver_features) if isinstance(driver_features, Mapping) else {}
        if reset_session_on_release is not None:
            features["reset_session_on_release"] = bool(reset_session_on_release)
        elif "reset_session_on_release" in kwargs:
            features.setdefault("reset_session_on_release", bool(kwargs.pop("reset_session_on_release")))
        if "storage_backend" in kwargs:
            features.setdefault("storage_backend", kwargs.pop("storage_backend"))
        config_mapping = config if isinstance(config, Mapping) else None
        if session_enabled is not None:
            resolved_session_enabled = bool(session_enabled)
        elif "session_enabled" in raw_conn:
            resolved_session_enabled = bool(raw_conn["session_enabled"])
        elif config_mapping is not None and "session_enabled" in config_mapping:
            resolved_session_enabled = bool(config_mapping["session_enabled"])
        elif "session_enabled" in features:
            resolved_session_enabled = bool(features["session_enabled"])
        else:
            resolved_session_enabled = False
        features["session_enabled"] = resolved_session_enabled
        if "tenant_session_key" in kwargs:
            tenant_key = kwargs.pop("tenant_session_key")
            if tenant_key is not None:
                features["tenant_session_key"] = tenant_key
        elif "tenant_session_key" not in features:
            for mapping in (raw_conn, config_mapping):
                if mapping is not None:
                    mapped_tenant_key = mapping.get("tenant_session_key")
                    if mapped_tenant_key is not None:
                        features["tenant_session_key"] = mapped_tenant_key
                        break
        features_conn_instance = features.pop("connection_instance", None)
        user_hook = features.pop("on_connection_create", None)
        resolved_instance = (
            connection_instance
            if connection_instance is not None
            else pool_conn_instance
            if pool_conn_instance is not None
            else features_conn_instance
        )

        resolved_cfg, merged_conn_cfg = _merge_connection_config(
            config,
            raw_conn,
            dsn=dsn,
            project_id=project_id,
            dataset_id=dataset_id,
            location=location,
            credentials_path=credentials_path,
            scopes=scopes,
            session_enabled=resolved_session_enabled,
            maximum_bytes_billed=maximum_bytes_billed,
            rest_endpoint=rest_endpoint,
            storage_endpoint=storage_endpoint,
            token_cache=token_cache,
        )
        return resolved_cfg, merged_conn_cfg, features, resolved_instance, resolved_share_pool, user_hook


class BigQuerySyncConfig(
    _BigQueryConfigMixin,
    SyncAdapterConfig[BigQueryConfig, BigQueryConnection, SyncBigQueryDriver, BigQuerySyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncBigQueryDriver``."""

    __slots__ = ("_connection_shim", "_initialized_conns", "_shim_driver", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncBigQueryDriver
    _driver_cls: ClassVar[type[SyncBigQueryDriver]] = SyncBigQueryDriver
    driver_type: ClassVar[type[BigQuerySyncDriver]] = BigQuerySyncDriver
    _connection_context_class: ClassVar[type[Any]] = BigQuerySyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = BigQuerySyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQuerySyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQuerySyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQuerySyncADKArtifactStore",
        package="google-adk",
    )

    if TYPE_CHECKING:
        _shim_driver: Any

    def create_connection(self) -> BigQueryConnection:
        """Create or reuse a ``BigQueryConnection`` over a connected ``SyncBigQueryDriver``."""
        if self._connection_shim is not None:
            return self._connection_shim
        native = (
            self.connection_instance if self.connection_instance is not None else SyncBigQueryDriver(self.driver_config)
        )
        connect_fn = getattr(native, "connect", None)
        if callable(connect_fn) and not getattr(native, "is_connected", False):
            connect_fn()
        self._shim_driver = native
        self._connection_shim = BigQueryConnection(native)
        return self._connection_shim

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractContextManager[Any]:
        """Yield a synchronous native BigQuery driver context forwarding positional and keyword options."""
        return super().provide_connection(*args, **kwargs)

    def close(self) -> None:
        """Close cached connection shims and underlying driver resources."""
        if self._shim_driver is not None:
            close_fn = getattr(self._shim_driver, "close", None)
            if callable(close_fn) and self._shim_driver is not self.connection_instance:
                close_fn()
            self._shim_driver = None
        self._connection_shim = None
        super().close()

    def _init_shim_state(self) -> None:
        """Initialize the synchronous BigQuery shim driver slot."""
        self._shim_driver = None


class BigQueryAsyncConfig(
    _BigQueryConfigMixin,
    AsyncAdapterConfig[BigQueryConfig, BigQueryConnection, AsyncBigQueryDriver, BigQueryAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncBigQueryDriver``."""

    __slots__ = ("_connection_shim", "_initialized_conns", "_shim_sync_driver", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncBigQueryDriver
    _driver_cls: ClassVar[type[AsyncBigQueryDriver]] = AsyncBigQueryDriver
    driver_type: ClassVar[type[BigQueryAsyncDriver]] = BigQueryAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = BigQueryAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = BigQueryAsyncSessionContext
    adk_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQueryAsyncADKStore",
        package="google-adk",
    )
    adk_memory_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQueryAsyncADKMemoryStore",
        package="google-adk",
    )
    adk_artifact_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.bigquery.adk",
        "BigQueryAsyncADKArtifactStore",
        package="google-adk",
    )

    if TYPE_CHECKING:
        _shim_sync_driver: SyncBigQueryDriver | None

    async def create_connection(self) -> BigQueryConnection:
        """Create and cache a single ``SyncBigQueryDriver`` shim across repeated connection requests."""
        if self._connection_shim is not None and self._shim_sync_driver is not None:
            return self._connection_shim
        sync_driver = SyncBigQueryDriver(self.driver_config)
        sync_driver.connect()
        self._shim_sync_driver = sync_driver
        self._connection_shim = BigQueryConnection(sync_driver)
        return self._connection_shim

    def provide_connection(self, *args: Any, **kwargs: Any) -> AbstractAsyncContextManager[Any]:
        """Yield an asynchronous native BigQuery driver context forwarding positional and keyword options."""
        return super().provide_connection(*args, **kwargs)

    async def close(self) -> None:
        """Close the cached sync shim driver and async adapter pool cleanly."""
        if self._shim_sync_driver is not None:
            self._shim_sync_driver.close()
            self._shim_sync_driver = None
        self._connection_shim = None
        await super().close()

    def _init_shim_state(self) -> None:
        """Initialize the asynchronous BigQuery sync-shim driver slot."""
        self._shim_sync_driver = None


def _merge_connection_config(
    config: BigQueryConfig | BigQueryConnectionParams | Mapping[str, Any] | str | None,
    connection_config: BigQueryConnectionParams | BigQueryPoolParams | Mapping[str, Any] | None,
    *,
    dsn: str | None,
    project_id: str | None,
    dataset_id: str | None,
    location: str,
    credentials_path: str | None,
    scopes: Sequence[str] | None,
    session_enabled: bool,
    maximum_bytes_billed: int | None,
    rest_endpoint: str | None,
    storage_endpoint: str | None,
    token_cache: Any = None,
) -> tuple[BigQueryConfig, dict[str, Any]]:
    """Resolve `BigQueryConfig` and normalize metadata keys for `connection_config`."""
    resolved = resolve_bigquery_config(
        config if config is not None else connection_config,
        dsn=dsn,
        project_id=project_id,
        dataset_id=dataset_id,
        location=location,
        credentials_path=credentials_path,
        scopes=scopes,
        session_enabled=session_enabled,
        maximum_bytes_billed=maximum_bytes_billed,
        rest_endpoint=rest_endpoint,
        storage_endpoint=storage_endpoint,
        token_cache=token_cache,
    )
    cfg_dict = dict(connection_config) if connection_config else {}
    if isinstance(config, Mapping):
        for key, value in config.items():
            cfg_dict.setdefault(key, value)
    if resolved.project_id:
        cfg_dict.setdefault("project_id", resolved.project_id)
        cfg_dict.setdefault("project", resolved.project_id)
    if resolved.dataset_id:
        cfg_dict.setdefault("dataset_id", resolved.dataset_id)
    if session_enabled:
        cfg_dict.setdefault("session_enabled", True)
    cfg_dict.setdefault("location", resolved.location)
    return resolved, cfg_dict
