"""BigQuery synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, NotRequired, Self, TypedDict, cast
from urllib.parse import unquote, urlsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.bigquery import (
    AsyncBigQueryDriver,
    BigQueryConfig,
    SyncBigQueryDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.db.driver import NotSupportedError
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
)
from vertebra.extensions.sqlspec.driver.config import AdapterLifecycleMixin
from vertebra.extensions.sqlspec.driver.contexts import (
    AdapterAsyncConnectionContext,
    AdapterAsyncSessionContext,
    AdapterSyncConnectionContext,
    AdapterSyncSessionContext,
)
from vertebra.extensions.sqlspec.driver.helpers import extract_url_alias
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncBigQueryDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncBigQueryDriver]
    _SyncSessionBase = AdapterSyncSessionContext[BigQuerySyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[BigQueryAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "BigQueryAsyncConfig",
    "BigQueryAsyncConnectionContext",
    "BigQueryAsyncSessionContext",
    "BigQueryConnectionParams",
    "BigQueryDriverFeatures",
    "BigQueryPoolParams",
    "BigQuerySyncConfig",
    "BigQuerySyncConnectionContext",
    "BigQuerySyncSessionContext",
)


class BigQueryConnectionParams(TypedDict):
    """Typed connection parameters accepted by `BigQuerySyncConfig` and `BigQueryAsyncConfig`."""

    project: NotRequired[str]
    """Google Cloud project identifier."""
    project_id: NotRequired[str]
    """Google Cloud project identifier alias."""
    dataset_id: NotRequired[str]
    """Default BigQuery dataset identifier alias."""
    dataset: NotRequired[str]
    """Default BigQuery dataset identifier."""
    dsn: NotRequired[str]
    """BigQuery connection DSN string."""
    url: NotRequired[str]
    """BigQuery connection URL string."""
    location: NotRequired[str]
    """Default geographic processing location or region."""
    credentials_path: NotRequired[str | None]
    """Path to service account JSON credentials file."""
    scopes: NotRequired[Sequence[str]]
    """OAuth2 scope URIs requested for cloud credentials."""
    rest_endpoint: NotRequired[str | None]
    """Custom BigQuery REST API endpoint URL override."""
    storage_endpoint: NotRequired[str | None]
    """Custom BigQuery Storage Read/Write API endpoint URL."""
    maximum_bytes_billed: NotRequired[int | None]
    """Maximum bytes billed per BigQuery query job."""
    session_enabled: NotRequired[bool]
    """Enable stateful multi-statement BigQuery sessions."""
    job_timeout_ms: NotRequired[int | None]
    """BigQuery query job execution timeout in milliseconds."""
    priority: NotRequired[str]
    """BigQuery query job priority (``INTERACTIVE`` or ``BATCH``)."""
    labels: NotRequired[Mapping[str, str]]
    """Key-value billing and audit labels attached to query jobs."""
    quota_project_id: NotRequired[str | None]
    """Billing and quota attribution Google Cloud project ID."""
    access_token: NotRequired[str | None]
    """Static or dynamic bearer access token credential."""
    token_cache: NotRequired[Any]
    """Shared GCP OAuth2 token cache reused across BigQuery REST and Storage RPCs."""
    use_gcloud_cli: NotRequired[bool]
    """Allow fallback to active ``gcloud`` CLI credentials."""
    pool_size: NotRequired[int]
    """Target number of pooled sessions or connections."""
    statement_cache_capacity: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    use_shm_cache: NotRequired[bool]
    """Enable shared-memory Arrow result caching."""
    arrow_compression: NotRequired[str]
    """Arrow IPC stream compression codec (``lz4`` or ``zstd``)."""
    max_read_streams: NotRequired[int]
    """Maximum parallel BigQuery Storage Read API streams."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class BigQueryPoolParams(BigQueryConnectionParams):
    """Typed pool and connection-instance parameters extending `BigQueryConnectionParams`."""

    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""
    connection_instance: NotRequired[Any]
    """Pre-constructed driver or pool instance override."""


class BigQueryDriverFeatures(TypedDict):
    """Typed feature flags and callbacks supported by BigQuery SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    enable_native_storage: NotRequired[bool]
    """Enable Storage Read/Write API acceleration paths."""
    native_export_connection: NotRequired[str | None]
    """Connection or bucket URI for BigQuery export stages."""
    job_retry_deadline: NotRequired[float]
    """Maximum retry deadline in seconds for transient job errors."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    storage_backend: NotRequired[Any]
    """Default object storage backend handle for external exports."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    connection_instance: NotRequired[Any]
    """Pre-constructed driver or pool instance override."""
    session_enabled: NotRequired[bool]
    """Enable BigQuery multi-statement session mode for SQLSpec drivers."""
    tenant_session_key: NotRequired[str]
    """Session variable identifier used to propagate SQLSpec ``tenant_id`` values."""


class BigQuerySyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native BigQuery drivers or tenant leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "BigQuery"

    def _on_acquire(self, conn: Any) -> Any:
        self._ensure_connected_sync(conn)
        return super()._on_acquire(conn)

    def _reset_conn(self, conn: Any) -> None:
        self._reset_session_sync(conn)

    @staticmethod
    def _ensure_connected_sync(conn: Any) -> None:
        """Connect a synchronous BigQuery native driver if not yet connected."""
        if conn is None:
            return
        connect_fn = getattr(conn, "connect", None)
        if callable(connect_fn) and _needs_connect(conn):
            connect_fn()

    @staticmethod
    def _reset_session_sync(conn: Any) -> None:
        """Reset active BigQuery session state; no-op on stateless REST connections without a session."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            reset_fn()
            return
        session_id = getattr(conn, "session_id", None) or getattr(conn, "_session_id", None)
        if not session_id:
            return
        try:
            if getattr(conn, "_client", None) is not None and callable(getattr(conn, "execute", None)):
                conn.execute("CALL BQ.ABORT_SESSION(@session_id)", {"session_id": str(session_id)})
        finally:
            _clear_bq_session_state(conn)


class BigQueryAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native BigQuery drivers or tenant leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "BigQuery"

    async def _on_acquire(self, conn: Any) -> Any:
        await self._ensure_connected_async(conn)
        return await super()._on_acquire(conn)

    async def _reset_conn(self, conn: Any) -> None:
        await self._reset_session_async(conn)

    @staticmethod
    async def _ensure_connected_async(conn: Any) -> None:
        """Connect an asynchronous BigQuery native driver if not yet connected."""
        if conn is None:
            return
        connect_fn = getattr(conn, "connect", None)
        if callable(connect_fn) and _needs_connect(conn):
            res = connect_fn()
            if inspect.isawaitable(res):
                await res

    @staticmethod
    async def _reset_session_async(conn: Any) -> None:
        """Asynchronously reset active BigQuery session state; no-op on stateless REST connections."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            res = reset_fn()
            if inspect.isawaitable(res):
                await shield_cleanup(res)
            return
        session_id = getattr(conn, "session_id", None) or getattr(conn, "_session_id", None)
        if not session_id:
            return
        try:
            if getattr(conn, "_client", None) is not None and callable(getattr(conn, "execute", None)):
                res = conn.execute("CALL BQ.ABORT_SESSION(@session_id)", {"session_id": str(session_id)})
                if inspect.isawaitable(res):
                    await shield_cleanup(res)
        finally:
            _clear_bq_session_state(conn)


class BigQuerySyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `BigQuerySyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = BigQuerySyncConnectionContext
    _engine_label: ClassVar[str] = "BigQuery"


class BigQueryAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `BigQueryAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = BigQueryAsyncConnectionContext
    _engine_label: ClassVar[str] = "BigQuery"


class _BigQueryConfigMixin(AdapterLifecycleMixin):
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
        self._init_adapter_mixin(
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
            user_hook=user_hook,
        )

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

        if extract_url_alias(extra_updates, ("dsn", "url")) is not None:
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
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a BigQuery DSN URI or project ID into replica override kwargs."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "BigQuery replica specification must not be empty"
            raise ImproperConfigurationError(msg)
        parsed = urlsplit(cleaned)
        if parsed.scheme.lower() in {"bigquery", "bq"}:
            conn_overrides: dict[str, Any] = {"project_id": parsed.netloc, "project": parsed.netloc}
            dataset = unquote(parsed.path.lstrip("/"))
            if dataset:
                conn_overrides["dataset_id"] = dataset
            return {"connection_config_overrides": conn_overrides}
        return {"connection_config_overrides": {"project_id": cleaned, "project": cleaned}}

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


def _clear_bq_session_state(conn: Any) -> None:
    if hasattr(conn, "_session_id"):
        conn._session_id = None
    if hasattr(conn, "_in_transaction"):
        conn._in_transaction = False


def _needs_connect(conn: Any) -> bool:
    """Return whether a native BigQuery driver or shim requires connection initialization."""
    is_connected = getattr(conn, "is_connected", None)
    if is_connected is not None:
        return not bool(is_connected)
    if getattr(conn, "closed", False):
        return True
    return hasattr(conn, "_client") and getattr(conn, "_client", None) is None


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
