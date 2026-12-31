"""SQL Server (MSSQL) synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast

from sqlspec.core import StatementConfig

from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.mssql.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver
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
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncMSSQLDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncMSSQLDriver]
    _SyncSessionBase = AdapterSyncSessionContext[MSSQLSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[MSSQLAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "MSSQLAsyncConfig",
    "MSSQLAsyncConnectionContext",
    "MSSQLAsyncSessionContext",
    "MSSQLConnectionParams",
    "MSSQLDriverFeatures",
    "MSSQLPoolParams",
    "MSSQLSyncConfig",
    "MSSQLSyncConnectionContext",
    "MSSQLSyncSessionContext",
)


class MSSQLConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `MSSQLSyncConfig` and `MSSQLAsyncConfig`."""

    dsn: NotRequired[str]
    """MSSQL connection DSN string."""
    url: NotRequired[str]
    """MSSQL connection URL string."""
    connection_string: NotRequired[str]
    """Alternative MSSQL connection string alias."""
    driver: NotRequired[str]
    """Driver backend identifier."""
    host: NotRequired[str]
    """Database server hostname or address sequence."""
    server: NotRequired[str]
    """Database server host or instance name."""
    address: NotRequired[str]
    """Network address override for server connection."""
    addr: NotRequired[str]
    """Short alias for server network address."""
    port: NotRequired[int]
    """Database server TCP port or port sequence."""
    database: NotRequired[str]
    """Target database name, catalog, or file path."""
    db: NotRequired[str]
    """Alternative database name alias."""
    user: NotRequired[str]
    """Authenticating database username."""
    uid: NotRequired[str]
    """ODBC/TDS username alias."""
    username: NotRequired[str]
    """Alternative database username alias."""
    password: NotRequired[str]
    """Password credential for database authentication."""
    pwd: NotRequired[str]
    """Alternative password credential alias."""
    encrypt: NotRequired[bool | str]
    """Enable transport encryption on the TDS connection."""
    encryption: NotRequired[str]
    """Transport encryption mode string."""
    trust_server_certificate: NotRequired[bool | str]
    """Accept server TLS certificates without CA verification."""
    trust: NotRequired[bool | str]
    """Alias for ``trust_server_certificate``."""
    tls_profile: NotRequired[str]
    """TLS profile (`compatible` or `strict`); `strict` needs ``encryption="strict"``."""
    ca_pem: NotRequired[bytes | str | None]
    """Custom root CA certificate bundle in PEM format (`bytes` or UTF-8 `str`)."""
    server_name: NotRequired[str | None]
    """TLS SNI server name override."""
    hostname_in_certificate: NotRequired[str]
    """Expected hostname inside server TLS certificate."""
    hostnameincertificate: NotRequired[str]
    """Case-insensitive alias for ``hostname_in_certificate``."""
    application_name: NotRequired[str]
    """Client application identifier reported on connect."""
    appname: NotRequired[str]
    """Short alias for ``application_name``."""
    application_intent: NotRequired[str]
    """Read-write or read-only workload routing intent."""
    applicationintent: NotRequired[str]
    """Case-insensitive alias for ``application_intent``."""
    read_only_intent: NotRequired[bool]
    """Route connection attempts toward read-only replicas."""
    timeout: NotRequired[float | int]
    """Connection or lock acquisition timeout in seconds."""
    connect_timeout: NotRequired[float | int]
    """TCP connect timeout in seconds."""
    login_timeout: NotRequired[float | int]
    """Authentication handshake timeout in seconds."""
    connection_timeout: NotRequired[float | int]
    """Connection acquisition timeout in seconds."""
    connect_timeout_ms: NotRequired[int]
    """Connection establishment timeout in milliseconds."""
    command_timeout: NotRequired[float | int]
    """Default statement execution timeout in seconds."""
    query_timeout_ms: NotRequired[int]
    """Default query execution timeout in milliseconds."""
    cloud_sql_instance: NotRequired[str | None]
    """Cloud SQL instance connection name (``project:region:instance``)."""
    cloudsql_ip_type: NotRequired[str]
    """Preferred IP type alias for Cloud SQL Dialer connections."""
    cloudsql_auth_type: NotRequired[str]
    """Authentication mode for Cloud SQL Dialer connections."""
    cloudsql_proxy_addr: NotRequired[str | None]
    """Override address for Cloud SQL proxy endpoint."""
    token_provider: NotRequired[Any]
    """Callable or provider supplying OAuth/Entra access tokens."""
    aad_token: NotRequired[str | None]
    """Static Microsoft Entra ID bearer token for TDS `FEDAUTH` authentication."""
    tenant_id: NotRequired[str | None]
    """Microsoft Entra ID tenant identifier (GUID or domain)."""
    client_id: NotRequired[str | None]
    """Microsoft Entra ID application or user-assigned managed identity client ID."""
    client_secret: NotRequired[str | None]
    """Microsoft Entra ID client secret for service principal authentication."""
    federated_token_file: NotRequired[str | None]
    """Path to projected OIDC token file for Azure Workload Identity."""
    authority_host: NotRequired[str | None]
    """Azure Entra authority host URL override."""
    scope: NotRequired[str | None]
    """OAuth scope override for Azure Entra token acquisition."""
    token_endpoint: NotRequired[str | None]
    """Explicit OAuth2 token endpoint URL override."""
    imds_endpoint: NotRequired[str | None]
    """Azure Instance Metadata Service (IMDS) token endpoint URL override."""
    authentication: NotRequired[str | None]
    """ODBC/TDS authentication mode string (non-ROPC Entra modes or ``SqlPassword``)."""
    fedauth: NotRequired[str | None]
    """TDS ``FEDAUTH`` authentication mode string."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class MSSQLPoolParams(MSSQLConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending `MSSQLConnectionParams`."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    pool_min_size: NotRequired[int]
    """Alias for minimum warm pool connections."""
    pool_max_size: NotRequired[int]
    """Alias for maximum pool connections."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per connection."""


class MSSQLDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for SQL Server SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    cloud_sql_instance: NotRequired[str]
    """Cloud SQL instance connection name (``project:region:instance``)."""
    cloudsql_ip_type: NotRequired[str]
    """Preferred IP type alias for Cloud SQL Dialer connections."""
    cloudsql_auth_type: NotRequired[str]
    """Authentication mode for Cloud SQL Dialer connections."""
    enable_iam_auth: NotRequired[bool]
    """Authenticate database connections with cloud IAM tokens."""
    connector_retry_count: NotRequired[int]
    """Maximum retry attempts on transient Cloud SQL dialer errors (defaults to ``3``; ``0`` disables retries)."""
    connector_retry_delay: NotRequired[float]
    """Initial backoff delay in seconds before jittered exponential dialer retries (defaults to ``0.5``)."""
    connector_retry_max_delay: NotRequired[float]
    """Upper bound in seconds on exponential backoff between dialer retry attempts (defaults to ``5.0``)."""
    tenant_strategy: NotRequired[Any]
    """Multi-tenant schema or row isolation strategy."""


class MSSQLSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native MSSQL drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "MSSQL"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK TRANSACTION"
    _reset_sql: ClassVar[str | None] = "EXEC sp_reset_connection"
    _check_closed_on_cleanup: ClassVar[bool] = True


class MSSQLAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native MSSQL drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "MSSQL"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK TRANSACTION"
    _reset_sql: ClassVar[str | None] = "EXEC sp_reset_connection"
    _check_closed_on_cleanup: ClassVar[bool] = True


class MSSQLSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `MSSQLSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = MSSQLSyncConnectionContext
    _engine_label: ClassVar[str] = "MSSQL"


class MSSQLAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `MSSQLAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = MSSQLAsyncConnectionContext
    _engine_label: ClassVar[str] = "MSSQL"


class _MSSQLConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O SQL Server configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mssql"
    dialect: ClassVar[str] = "tsql"
    _config_cls: ClassVar[type[MSSQLConfig]] = MSSQLConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.events",
        "MSSQLEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mssql.litestar",
        "MSSQLLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "MSSQLConnectionParams": MSSQLConnectionParams,
        "MSSQLDriverFeatures": MSSQLDriverFeatures,
        "MSSQLPoolParams": MSSQLPoolParams,
    }
    _DEFAULT_DSN: ClassVar[str] = "mssql://127.0.0.1:1433/master"
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ("driver",)
    _POOL_KEY_ALIASES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("min_size", "pool_min_size"),
        ("max_size", "pool_max_size"),
    )
    _ODBC_ENABLED: ClassVar[bool] = True
    _RETRY_FEATURES_OVERRIDE_CONNECTION: ClassVar[bool] = True
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "addr",
            "address",
            "application_intent",
            "application_name",
            "applicationintent",
            "appname",
            "database",
            "db",
            "encrypt",
            "encryption",
            "host",
            "hostname_in_certificate",
            "hostnameincertificate",
            "password",
            "port",
            "pwd",
            "read_only_intent",
            "server",
            "server_name",
            "trust",
            "trust_server_certificate",
            "uid",
            "user",
            "username",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "host",
        "port",
        "user",
        "password",
        "database",
        "encryption",
        "trust_server_certificate",
        "tls_profile",
        "server_name",
        "read_only_intent",
        "application_name",
        "connect_timeout_ms",
        "query_timeout_ms",
        "cloud_sql_instance",
        "cloudsql_ip_type",
        "cloudsql_auth_type",
        "cloudsql_proxy_addr",
        "connector_retry_count",
        "connector_retry_delay",
        "connector_retry_max_delay",
        "token_provider",
    )

    if TYPE_CHECKING:
        driver_config: MSSQLConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: MSSQLConfig | MSSQLConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: MSSQLConnectionParams | MSSQLPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: MSSQLDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SQL Server SQLSpec configuration supporting URLs, ODBC strings, and replicas."""
        resolved_cfg, resolved_broker, resolved_share_pool, normalized_conn, features, _ = self._prepare_adapter_setup(
            config,
            build_fn=build_connection_config,
            share_pool=share_pool,
            broker=broker,
            connection_config=connection_config,
            driver_features=driver_features,
            reset_session_on_release=reset_session_on_release,
            kwargs=kwargs,
            use_retry_resolver=True,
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
        """Clone this SQL Server configuration with non-mutating connection or feature overrides."""
        return cast(
            "Self",
            self._derive_url_pool(
                overrides,
                always_inherit_endpoint=False,
                reconcile_retry=True,
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return SQL Server adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build SQL Server replica overrides from endpoint URLs, ODBC strings, or explicit dictionaries."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse an MSSQL replica URL, host shorthand, or ODBC string into override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "MSSQL replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if self._is_odbc_connection_string(cleaned):
            return {"connection_config_overrides": {"connection_string": cleaned}}
        if "://" not in cleaned:
            cleaned = f"mssql://{cleaned}"
        if not cleaned.startswith(("mssql://", "sqlserver://")):
            msg = "MSSQL replica endpoint must use mssql://, sqlserver://, or an ODBC connection string"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}


class MSSQLSyncConfig(
    _MSSQLConfigMixin,
    SyncAdapterConfig[MSSQLConfig, SyncMSSQLDriver, SyncMSSQLDriver, MSSQLSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncMSSQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncMSSQLDriver
    _driver_cls: ClassVar[type[SyncMSSQLDriver]] = SyncMSSQLDriver
    driver_type: ClassVar[type[MSSQLSyncDriver]] = MSSQLSyncDriver
    _connection_context_class: ClassVar[type[Any]] = MSSQLSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MSSQLSyncSessionContext


class MSSQLAsyncConfig(
    _MSSQLConfigMixin,
    AsyncAdapterConfig[MSSQLConfig, AsyncMSSQLDriver, AsyncMSSQLDriver, MSSQLAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncMSSQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncMSSQLDriver
    _driver_cls: ClassVar[type[AsyncMSSQLDriver]] = AsyncMSSQLDriver
    driver_type: ClassVar[type[MSSQLAsyncDriver]] = MSSQLAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = MSSQLAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MSSQLAsyncSessionContext
