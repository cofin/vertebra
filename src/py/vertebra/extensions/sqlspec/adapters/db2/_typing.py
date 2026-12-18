"""IBM Db2 LUW SQLSpec adapter typed schemas and per-session/connection lifecycle contexts."""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict

from vertebra.extensions.sqlspec.adapters.db2.core import quote_db2_identifier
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
    from vertebra.db.adapters.db2 import AsyncDB2Driver, SyncDB2Driver

    _SyncConnectionBase = _AdapterSyncConnectionContext[SyncDB2Driver]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[AsyncDB2Driver]
    _SyncSessionBase = _AdapterSyncSessionContext[Any]
    _AsyncSessionBase = _AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "DB2AsyncConnectionContext",
    "DB2AsyncSessionContext",
    "DB2ConnectionParams",
    "DB2DriverFeatures",
    "DB2PoolParams",
    "DB2SyncConnectionContext",
    "DB2SyncSessionContext",
)


def _reset_schema_sql(config: Any) -> str:
    """Build the Db2 ``SET CURRENT SCHEMA`` statement for session release cleanup."""
    driver_config = getattr(config, "driver_config", None)
    schema = getattr(driver_config, "current_schema", None)
    if isinstance(schema, str) and schema.strip():
        return f"SET CURRENT SCHEMA = {quote_db2_identifier(schema)}"
    return "SET CURRENT SCHEMA = USER"


class DB2ConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by ``DB2SyncConfig`` and ``DB2AsyncConfig``."""

    dsn: NotRequired[str]
    """Db2 connection URI (``db2://`` or ``db2s://``)."""
    url: NotRequired[str]
    """Db2 connection URL string."""
    connection_string: NotRequired[str]
    """Semicolon-delimited ODBC connection string."""
    host: NotRequired[str]
    """Db2 DRDA endpoint hostname or IP address."""
    hostname: NotRequired[str]
    """ODBC/alias hostname for the Db2 server."""
    port: NotRequired[int]
    """Explicit TCP port; defaults to ``50001`` with TLS and ``50000`` without."""
    database: NotRequired[str]
    """Target Db2 database name."""
    user: NotRequired[str]
    """Authenticating Db2 username."""
    uid: NotRequired[str]
    """ODBC username alias."""
    password: NotRequired[str]
    """Password credential for Db2 authentication."""
    pwd: NotRequired[str]
    """ODBC password alias."""
    application_name: NotRequired[str]
    """Client application identifier reported over DRDA."""
    current_schema: NotRequired[str | None]
    """Optional initial ``CURRENT SCHEMA`` applied after connect."""
    security: NotRequired[str | None]
    """IBM security mode (``none``, ``ssl``, ``kerberos``, or ``kerberos+ssl``)."""
    secmec: NotRequired[str]
    """DRDA security mechanism (``auto``, ``usridpwd``, ``usrencpwd``, ``eusridpwd``)."""
    tls_enabled: NotRequired[bool]
    """Enable TLS transport explicitly."""
    tls_profile: NotRequired[str]
    """TLS profile name (``compatible``)."""
    trust_server_certificate: NotRequired[bool]
    """Must remain ``False``; Db2 TLS enforces certificate verification."""
    ca_pem: NotRequired[bytes | str | None]
    """Custom PEM root CA certificate bundle."""
    server_name: NotRequired[str | None]
    """Unsupported SNI override; must remain ``None``."""
    krb_token: NotRequired[bytes | None]
    """Static Kerberos/GSSAPI token bytes."""
    krb_principal: NotRequired[str | None]
    """Kerberos service principal name."""
    token_provider: NotRequired[Callable[[], bytes] | None]
    """Synchronous callable returning fresh GSSAPI token bytes on each connect."""
    connect_timeout_ms: NotRequired[int]
    """TCP and DRDA handshake timeout in milliseconds."""
    connect_timeout: NotRequired[float | int]
    """Connection timeout alias in seconds."""
    query_timeout_ms: NotRequired[int]
    """Per-statement execution timeout in milliseconds."""
    fetch_batch_size: NotRequired[int]
    """Default row batch size for streaming Arrow results."""
    lob_chunk_size: NotRequired[int]
    """Chunk size in bytes for progressive LOB streaming."""
    enable_lowercase_column_names: NotRequired[bool]
    """Lowercase unquoted result column names."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class DB2PoolParams(DB2ConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending ``DB2ConnectionParams``."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    pool_min_size: NotRequired[int]
    """Alias for minimum warm pool connections."""
    pool_max_size: NotRequired[int]
    """Alias for maximum pool connections."""
    acquire_timeout: NotRequired[float]
    """Timeout in seconds for acquiring a pooled session or broker lease."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per session."""


class DB2DriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for IBM Db2 SQLSpec adapters."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    on_connection_create: NotRequired[Callable[[Any], Any]]
    """Hook invoked with each newly established connection."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""


class DB2SyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Db2 drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DB2"

    def _rollback_conn(self, conn: Any) -> None:
        _rollback_connection_sync(conn, rollback_sql="ROLLBACK", check_closed=True)

    def _reset_conn(self, conn: Any) -> None:
        _reset_connection_sync(conn, _reset_schema_sql(self._config), check_closed=True)


class DB2AsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Db2 drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DB2"

    async def _rollback_conn(self, conn: Any) -> None:
        await _rollback_connection_async(conn, rollback_sql="ROLLBACK", check_closed=True)

    async def _reset_conn(self, conn: Any) -> None:
        await _reset_connection_async(conn, _reset_schema_sql(self._config), check_closed=True)


class DB2SyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh ``DB2SyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = DB2SyncConnectionContext
    _engine_label: ClassVar[str] = "DB2"


class DB2AsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh ``DB2AsyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = DB2AsyncConnectionContext
    _engine_label: ClassVar[str] = "DB2"
