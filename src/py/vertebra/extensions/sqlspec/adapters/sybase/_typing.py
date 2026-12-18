"""SAP ASE / Sybase (TDS 5.0) SQLSpec adapter typed schemas and lifecycle contexts."""

import inspect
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
    from vertebra.db.adapters.sybase import AsyncSybaseDriver, SyncSybaseDriver

    _SyncConnectionBase = _AdapterSyncConnectionContext[SyncSybaseDriver]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[AsyncSybaseDriver]
    _SyncSessionBase = _AdapterSyncSessionContext[Any]
    _AsyncSessionBase = _AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "SybaseAsyncConnectionContext",
    "SybaseAsyncSessionContext",
    "SybaseConnectionParams",
    "SybaseDriverFeatures",
    "SybasePoolParams",
    "SybaseSyncConnectionContext",
    "SybaseSyncSessionContext",
)


class SybaseConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by ``SybaseSyncConfig`` and ``SybaseAsyncConfig``."""

    dsn: NotRequired[str]
    """Sybase ASE connection DSN string."""
    url: NotRequired[str]
    """Sybase ASE connection URL string."""
    connection_string: NotRequired[str]
    """Alternative Sybase ASE connection string alias."""
    host: NotRequired[str]
    """Sybase ASE server hostname or IP address."""
    server: NotRequired[str]
    """Sybase ASE server hostname alias."""
    address: NotRequired[str]
    """Network address alias for Sybase ASE server."""
    port: NotRequired[int]
    """Sybase ASE TDS TCP port."""
    database: NotRequired[str]
    """Target Sybase ASE database catalog name."""
    db: NotRequired[str]
    """Short alias for target database catalog name."""
    user: NotRequired[str]
    """Authenticating Sybase ASE login username."""
    uid: NotRequired[str]
    """Short alias for authenticating username."""
    password: NotRequired[str]
    """Password credential for Sybase ASE authentication."""
    pwd: NotRequired[str]
    """Short alias for password credential."""
    application_name: NotRequired[str]
    """Client application name reported in the TDS 5.0 login record."""
    charset: NotRequired[str]
    """Client character set requested during TDS 5.0 login."""
    packet_size: NotRequired[int]
    """TDS 5.0 packet size in bytes (multiple of 512)."""
    tls_mode: NotRequired[str]
    """TLS negotiation mode (``disable``, ``prefer``, ``require``, ``verify-ca``, or ``verify-full``)."""
    tls_profile: NotRequired[str]
    """TLS profile (``compatible`` or ``strict``)."""
    password_encryption: NotRequired[str]
    """TDS 5.0 password encryption policy (``auto``, ``required``, or ``disabled``)."""
    ca_pem: NotRequired[bytes | None]
    """Optional custom root CA certificate bundle in PEM format."""
    client_cert_pem: NotRequired[bytes | None]
    """Optional mTLS client leaf certificate in PEM format."""
    client_key_pem: NotRequired[bytes | None]
    """Optional mTLS client private key in PEM format."""
    server_name: NotRequired[str | None]
    """Optional TLS SNI server name override."""
    connect_timeout_ms: NotRequired[int]
    """TCP and TDS 5.0 handshake timeout in milliseconds."""
    connect_timeout: NotRequired[float | int]
    """TCP and TDS 5.0 handshake timeout in seconds."""
    query_timeout_ms: NotRequired[int]
    """Per-statement execution timeout in milliseconds."""
    enable_lowercase_column_names: NotRequired[bool]
    """Lowercase result column names returned by queries."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class SybasePoolParams(SybaseConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending ``SybaseConnectionParams``."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""
    statement_cache_size: NotRequired[int]
    """Alias for maximum cached prepared statements per session."""
    statement_cache_capacity: NotRequired[int]
    """Maximum cached prepared statements per session."""


class SybaseDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for Sybase SQLSpec adapters."""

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


class SybaseSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Sybase drivers and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Sybase"

    def _on_first_acquire(self, conn: Any) -> None:
        if hasattr(conn, "_client") and conn._client is None and not getattr(conn, "_closed", False):
            connect_fn = getattr(conn, "connect", None)
            if callable(connect_fn):
                connect_fn()

    def _rollback_conn(self, conn: Any) -> None:
        _rollback_connection_sync(conn, rollback_sql="ROLLBACK TRANSACTION", check_closed=True)

    def _reset_conn(self, conn: Any) -> None:
        _reset_connection_sync(conn, "SET ROWCOUNT 0", check_closed=True)


class SybaseAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Sybase drivers and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Sybase"

    async def _on_first_acquire(self, conn: Any) -> None:
        if hasattr(conn, "_client") and conn._client is None and not getattr(conn, "_closed", False):
            connect_fn = getattr(conn, "connect", None)
            if callable(connect_fn):
                res = connect_fn()
                if inspect.isawaitable(res):
                    await res

    async def _rollback_conn(self, conn: Any) -> None:
        await _rollback_connection_async(conn, rollback_sql="ROLLBACK TRANSACTION", check_closed=True)

    async def _reset_conn(self, conn: Any) -> None:
        await _reset_connection_async(conn, "SET ROWCOUNT 0", check_closed=True)


class SybaseSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh ``SybaseSyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = SybaseSyncConnectionContext
    _engine_label: ClassVar[str] = "Sybase"


class SybaseAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh ``SybaseAsyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = SybaseAsyncConnectionContext
    _engine_label: ClassVar[str] = "Sybase"
