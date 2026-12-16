"""SQL Server (MSSQL) SQLSpec adapter typed schemas and per-session/connection lifecycle contexts."""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict

from vertebra.extensions.sqlspec.driver import (
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
    _reset_connection_async,
    _reset_connection_sync,
    _rollback_connection_async,
    _rollback_connection_sync,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.mssql import AsyncMSSQLDriver, SyncMSSQLDriver
    from vertebra.extensions.sqlspec.adapters.mssql.driver import MSSQLAsyncDriver, MSSQLSyncDriver

    _SyncConnectionBase = _AdapterSyncConnectionContext[SyncMSSQLDriver]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[AsyncMSSQLDriver]
    _SyncSessionBase = _AdapterSyncSessionContext[MSSQLSyncDriver]
    _AsyncSessionBase = _AdapterAsyncSessionContext[MSSQLAsyncDriver]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "MSSQLAsyncConnectionContext",
    "MSSQLAsyncSessionContext",
    "MSSQLConnectionParams",
    "MSSQLDriverFeatures",
    "MSSQLPoolParams",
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

    def _rollback_conn(self, conn: Any) -> None:
        _rollback_connection_sync(conn, rollback_sql="ROLLBACK TRANSACTION", check_closed=True)

    def _reset_conn(self, conn: Any) -> None:
        _reset_connection_sync(conn, "EXEC sp_reset_connection", check_closed=True)


class MSSQLAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native MSSQL drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "MSSQL"

    async def _rollback_conn(self, conn: Any) -> None:
        await _rollback_connection_async(conn, rollback_sql="ROLLBACK TRANSACTION", check_closed=True)

    async def _reset_conn(self, conn: Any) -> None:
        await _reset_connection_async(conn, "EXEC sp_reset_connection", check_closed=True)


class MSSQLSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `MSSQLSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = MSSQLSyncConnectionContext
    _engine_label: ClassVar[str] = "MSSQL"


class MSSQLAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `MSSQLAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = MSSQLAsyncConnectionContext
    _engine_label: ClassVar[str] = "MSSQL"
