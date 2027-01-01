"""Databricks SQL synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qs, urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.databricks import (
    AsyncDatabricksDriver,
    DatabricksConfig,
    SyncDatabricksDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.databricks.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.databricks.driver import (
    DatabricksAsyncDriver,
    DatabricksSyncDriver,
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
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncDatabricksDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncDatabricksDriver]
    _SyncSessionBase = AdapterSyncSessionContext[Any]
    _AsyncSessionBase = AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "DatabricksAsyncConfig",
    "DatabricksAsyncConnectionContext",
    "DatabricksAsyncSessionContext",
    "DatabricksConnectionParams",
    "DatabricksDriverFeatures",
    "DatabricksPoolParams",
    "DatabricksSyncConfig",
    "DatabricksSyncConnectionContext",
    "DatabricksSyncSessionContext",
)


class DatabricksConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `DatabricksSyncConfig` and `DatabricksAsyncConfig`."""

    dsn: NotRequired[str]
    """Databricks connection DSN string."""
    url: NotRequired[str]
    """Databricks ``databricks://`` connection URL string."""
    host: NotRequired[str]
    """Databricks workspace hostname or base URL."""
    server_hostname: NotRequired[str]
    """Alias for ``host`` matching the official Databricks SQL connector."""
    http_path: NotRequired[str]
    """SQL warehouse or cluster HTTP path."""
    warehouse_id: NotRequired[str | None]
    """Optional SQL warehouse identifier used when ``http_path`` is omitted."""
    catalog: NotRequired[str | None]
    """Optional default Unity Catalog name."""
    schema: NotRequired[str | None]
    """Optional default schema name."""
    token: NotRequired[str | None]
    """Optional explicit Databricks personal access token."""
    access_token: NotRequired[str | None]
    """Alias for ``token`` matching the official Databricks SQL connector."""
    client_id: NotRequired[str | None]
    """Optional OAuth 2.0 service principal client identifier."""
    client_secret: NotRequired[str | None]
    """Optional OAuth 2.0 service principal client secret."""
    oauth_scope: NotRequired[str]
    """OAuth 2.0 scope requested from ``/oidc/v1/token``."""
    config_file: NotRequired[str | Path | None]
    """Optional path to a ``.databrickscfg`` INI configuration file."""
    config_profile: NotRequired[str | None]
    """Optional profile name within ``.databrickscfg``."""
    cli_provider: NotRequired[str | None]
    """Optional explicit CLI token provider (``"databricks"``, ``"az"``, or ``"gcloud"``)."""
    auth_type: NotRequired[str]
    """Authentication resolution mode."""
    token_provider: NotRequired[Any]
    """Optional custom token callback or ``DatabricksTokenProvider`` instance."""
    credentials_provider: NotRequired[Any]
    """Alias for ``token_provider``."""
    protocol: NotRequired[Literal["auto", "rest", "thrift"]]
    """Wire protocol selection (``"auto"``, ``"rest"``, or ``"thrift"``)."""
    disposition: NotRequired[Literal["external_links", "inline"]]
    """Statement Execution REST v2.0 result disposition."""
    wait_timeout_secs: NotRequired[int]
    """REST v2.0 ``wait_timeout`` in seconds (``0`` or ``5..=50``)."""
    query_timeout_ms: NotRequired[int | None]
    """Optional client-side query timeout in milliseconds."""
    cli_timeout_s: NotRequired[float]
    """Subprocess timeout in seconds for CLI token commands."""
    oauth_timeout_s: NotRequired[float]
    """HTTP timeout in seconds for OAuth M2M token exchange."""
    ca_pem: NotRequired[bytes | None]
    """Optional PEM root CA bundle trusted by outbound HTTPS clients."""
    client_cert_pem: NotRequired[bytes | str | None]
    """Optional mTLS client leaf certificate in PEM format."""
    client_key_pem: NotRequired[bytes | str | None]
    """Optional mTLS client private key in PEM format."""
    tls_profile: NotRequired[str]
    """TLS profile (``compatible`` or ``strict``)."""
    user_agent: NotRequired[str | None]
    """Optional ``User-Agent`` product string attached to Databricks HTTP requests."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class DatabricksPoolParams(DatabricksConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending `DatabricksConnectionParams`."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    acquire_timeout: NotRequired[float | None]
    """Optional shared-memory broker lease acquire timeout in seconds."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""


class DatabricksDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for Databricks SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    storage_backend: NotRequired[Any]
    """Object storage backend or URI for staging."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""


class DatabricksSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Databricks drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Databricks"


class DatabricksAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Databricks drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Databricks"


class DatabricksSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `DatabricksSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = DatabricksSyncConnectionContext
    _engine_label: ClassVar[str] = "Databricks"


class DatabricksAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `DatabricksAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = DatabricksAsyncConnectionContext
    _engine_label: ClassVar[str] = "Databricks"


class _DatabricksConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O Databricks configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_databricks"
    dialect: ClassVar[str] = "databricks"
    _config_cls: ClassVar[type[DatabricksConfig]] = DatabricksConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.databricks.events",
        "DatabricksEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.databricks.litestar",
        "DatabricksLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DatabricksConnectionParams": DatabricksConnectionParams,
        "DatabricksDriverFeatures": DatabricksDriverFeatures,
        "DatabricksPoolParams": DatabricksPoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ("driver",)
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "connection_string",
            "conninfo",
            "dsn",
            "host",
            "http_path",
            "server_hostname",
            "url",
            "warehouse_id",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "catalog",
        "schema",
        "token",
        "client_id",
        "client_secret",
        "oauth_scope",
        "config_file",
        "config_profile",
        "cli_provider",
        "auth_type",
        "token_provider",
        "protocol",
        "disposition",
        "ca_pem",
        "client_cert_pem",
        "client_key_pem",
        "tls_profile",
        "user_agent",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = _INHERITED_ENDPOINT_FIELDS
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = (
        "protocol",
        "disposition",
        "auth_type",
        "cli_provider",
        "config_profile",
        "tls_profile",
    )
    _INHERITED_ALIAS_GUARDS: ClassVar[Mapping[str, tuple[str, ...]]] = {
        "token": ("access_token",),
        "token_provider": ("credentials_provider",),
    }

    if TYPE_CHECKING:
        driver_config: DatabricksConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DatabricksConfig | DatabricksConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DatabricksConnectionParams | DatabricksPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DatabricksDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Databricks SQLSpec configuration supporting URLs, param dicts, and replicas."""
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features, _ = self._prepare_adapter_setup(
            config,
            build_fn=build_connection_config,
            share_pool=share_pool,
            broker=broker,
            connection_config=connection_config,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
        )
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=bind_key,
            broker=resolved_broker,
            share_pool=resolved_share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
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
        """Clone this Databricks configuration with non-mutating connection or feature overrides."""
        return cast("Self", self._derive_url_pool(overrides))

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return Databricks adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _apply_inherited_endpoint_fields(
        self,
        merged_conn: dict[str, Any],
        extra_conn_updates: Mapping[str, Any],
        base_cfg: Any,
        fallback_endpoint_fields: tuple[str, ...] | None,
    ) -> None:
        """Populate unset host, path/warehouse, auth, catalog, and protocol fields from ``base_cfg``."""
        if (
            "host" not in extra_conn_updates
            and "server_hostname" not in extra_conn_updates
            and "host" not in merged_conn
            and "server_hostname" not in merged_conn
            and base_cfg.host
        ):
            merged_conn["host"] = base_cfg.host
        if "warehouse_id" in extra_conn_updates and "http_path" not in extra_conn_updates:
            merged_conn.pop("http_path", None)
        elif "http_path" in extra_conn_updates and "warehouse_id" not in extra_conn_updates:
            merged_conn.pop("warehouse_id", None)
        elif (
            "http_path" not in extra_conn_updates
            and "warehouse_id" not in extra_conn_updates
            and "http_path" not in merged_conn
            and "warehouse_id" not in merged_conn
        ):
            if base_cfg.http_path:
                merged_conn["http_path"] = base_cfg.http_path
            elif base_cfg.warehouse_id:
                merged_conn["warehouse_id"] = base_cfg.warehouse_id
        super()._apply_inherited_endpoint_fields(merged_conn, extra_conn_updates, base_cfg, fallback_endpoint_fields)

    def _url_supplied_fields(self, url: str) -> set[str]:
        """Return Databricks config fields explicitly supplied by a replica or override URL."""
        raw_scheme, sep, rest = url.partition("://")
        parsed = urlparse(f"{raw_scheme.replace('_', '-')}://{rest}" if sep and "_" in raw_scheme else url)
        supplied: set[str] = set()
        if parsed.password is not None or parsed.username is not None:
            supplied.add("token")
        path_parts = [seg for seg in parsed.path.split("/") if seg]
        if path_parts:
            supplied.add("catalog")
        if len(path_parts) > 1:
            supplied.add("schema")
        query_params = parse_qs(parsed.query, keep_blank_values=False)
        if "catalog" in query_params:
            supplied.add("catalog")
        if "schema" in query_params:
            supplied.add("schema")
        for key in self._URL_QUERY_INHERITED_KEYS:
            if key in query_params:
                supplied.add(key)
        return supplied

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Databricks replica overrides from ``databricks://`` URLs or explicit dictionaries."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a ``databricks://`` replica URL into connection override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "Databricks replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if not cleaned.startswith("databricks://"):
            msg = "Databricks replica endpoint must use a databricks:// URL"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}


class DatabricksSyncConfig(
    _DatabricksConfigMixin,
    SyncAdapterConfig[DatabricksConfig, SyncDatabricksDriver, SyncDatabricksDriver, DatabricksSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncDatabricksDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDatabricksDriver
    _driver_cls: ClassVar[type[SyncDatabricksDriver]] = SyncDatabricksDriver
    driver_type: ClassVar[type[DatabricksSyncDriver]] = DatabricksSyncDriver
    _connection_context_class: ClassVar[type[Any]] = DatabricksSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DatabricksSyncSessionContext


class DatabricksAsyncConfig(
    _DatabricksConfigMixin,
    AsyncAdapterConfig[DatabricksConfig, AsyncDatabricksDriver, AsyncDatabricksDriver, DatabricksAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncDatabricksDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDatabricksDriver
    _driver_cls: ClassVar[type[AsyncDatabricksDriver]] = AsyncDatabricksDriver
    driver_type: ClassVar[type[DatabricksAsyncDriver]] = DatabricksAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DatabricksAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DatabricksAsyncSessionContext
