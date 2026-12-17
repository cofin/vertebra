"""Databricks SQL SQLSpec adapter typed schemas and per-session/connection lifecycle contexts."""

import inspect
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict

from anyio import CancelScope

from vertebra.extensions.sqlspec.driver import (
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
)

if TYPE_CHECKING:
    from vertebra.db.adapters.databricks import AsyncDatabricksDriver, SyncDatabricksDriver

    _SyncConnectionBase = _AdapterSyncConnectionContext[SyncDatabricksDriver]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[AsyncDatabricksDriver]
    _SyncSessionBase = _AdapterSyncSessionContext[Any]
    _AsyncSessionBase = _AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "DatabricksAsyncConnectionContext",
    "DatabricksAsyncSessionContext",
    "DatabricksConnectionParams",
    "DatabricksDriverFeatures",
    "DatabricksPoolParams",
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
    """Object storage backend or URI for staging and artifacts."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[Literal["poll_queue"]]
    """Event channel backend implementation identifier."""


class DatabricksSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Databricks drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Databricks"

    def _rollback_conn(self, conn: Any) -> None:
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()


class DatabricksAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Databricks drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Databricks"

    async def _rollback_conn(self, conn: Any) -> None:
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            with CancelScope(shield=True):
                res = rollback_fn()
                if inspect.isawaitable(res):
                    await res


class DatabricksSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `DatabricksSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = DatabricksSyncConnectionContext
    _engine_label: ClassVar[str] = "Databricks"


class DatabricksAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `DatabricksAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = DatabricksAsyncConnectionContext
    _engine_label: ClassVar[str] = "Databricks"
