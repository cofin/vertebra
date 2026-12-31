"""SAP ASE / Sybase synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qsl, urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.sybase import AsyncSybaseDriver, SybaseConfig, SyncSybaseDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.sybase.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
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
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncSybaseDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncSybaseDriver]
    _SyncSessionBase = AdapterSyncSessionContext[Any]
    _AsyncSessionBase = AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "SybaseAsyncConfig",
    "SybaseAsyncConnectionContext",
    "SybaseAsyncSessionContext",
    "SybaseConnectionParams",
    "SybaseDriverFeatures",
    "SybasePoolParams",
    "SybaseSyncConfig",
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
    _connect_on_acquire: ClassVar[bool] = True
    _rollback_sql: ClassVar[str | None] = "ROLLBACK TRANSACTION"
    _reset_sql: ClassVar[str | None] = "SET ROWCOUNT 0"
    _check_closed_on_cleanup: ClassVar[bool] = True


class SybaseAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Sybase drivers and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Sybase"
    _connect_on_acquire: ClassVar[bool] = True
    _rollback_sql: ClassVar[str | None] = "ROLLBACK TRANSACTION"
    _reset_sql: ClassVar[str | None] = "SET ROWCOUNT 0"
    _check_closed_on_cleanup: ClassVar[bool] = True


class SybaseSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh ``SybaseSyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = SybaseSyncConnectionContext
    _engine_label: ClassVar[str] = "Sybase"


class SybaseAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh ``SybaseAsyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = SybaseAsyncConnectionContext
    _engine_label: ClassVar[str] = "Sybase"


class _SybaseConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O SAP ASE / Sybase configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_sybase"
    dialect: ClassVar[str] = "sybase"
    _config_cls: ClassVar[type[SybaseConfig]] = SybaseConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sybase.events",
        "SybaseEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.sybase.litestar",
        "SybaseLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "SybaseConnectionParams": SybaseConnectionParams,
        "SybaseDriverFeatures": SybaseDriverFeatures,
        "SybasePoolParams": SybasePoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "address",
            "connection_string",
            "conninfo",
            "database",
            "db",
            "dsn",
            "host",
            "port",
            "server",
            "url",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "host",
        "port",
        "database",
        "user",
        "password",
        "application_name",
        "charset",
        "packet_size",
        "tls_mode",
        "tls_profile",
        "password_encryption",
        "ca_pem",
        "client_cert_pem",
        "client_key_pem",
        "server_name",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = (
        "user",
        "password",
        "application_name",
        "charset",
        "packet_size",
        "tls_mode",
        "tls_profile",
        "password_encryption",
        "ca_pem",
        "client_cert_pem",
        "client_key_pem",
        "server_name",
    )
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = (
        "application_name",
        "charset",
        "packet_size",
        "tls_profile",
        "password_encryption",
        "server_name",
    )
    _INHERITED_ALIAS_GUARDS: ClassVar[Mapping[str, tuple[str, ...]]] = {
        "host": ("server", "address"),
        "database": ("db",),
        "user": ("uid",),
        "password": ("pwd",),
    }

    if TYPE_CHECKING:
        driver_config: SybaseConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: SybaseConfig | SybaseConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: SybaseConnectionParams | SybasePoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: SybaseDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize SAP ASE / Sybase SQLSpec configuration supporting URLs, mappings, and replicas."""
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
        """Clone this Sybase configuration with non-mutating connection or feature overrides."""
        return cast("Self", self._derive_url_pool(overrides))

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return Sybase adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _should_inherit_url_field(self, field_key: str, base_val: Any, override_url: str) -> bool:
        """Skip inheriting `tls_mode` `'disable'` or `'prefer'` onto TLS `sybases://` override URLs."""
        return not (
            field_key == "tls_mode"
            and override_url.lower().startswith("sybases://")
            and str(base_val).strip().lower() in {"disable", "prefer"}
        )

    def _url_supplied_fields(self, url: str) -> set[str]:
        """Return Sybase config fields explicitly supplied by a replica or override URL."""
        parsed = urlparse(url)
        supplied: set[str] = set()
        if parsed.username is not None:
            supplied.update(("user", "password"))
        elif parsed.password is not None:
            supplied.add("password")
        query_keys = {key for key, _ in parse_qsl(parsed.query, keep_blank_values=True)}
        if "tls_mode" in query_keys or "sslmode" in query_keys:
            supplied.add("tls_mode")
        for key in self._URL_QUERY_INHERITED_KEYS:
            if key in query_keys:
                supplied.add(key)
        return supplied

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Sybase replica overrides from endpoint URLs, host shorthand, or explicit mappings."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a Sybase replica URL or ``host:port/database`` shorthand into override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "Sybase replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" not in cleaned:
            cleaned = f"sybase://{cleaned}"
        if not cleaned.startswith(("sybase://", "sybases://")):
            msg = "Sybase replica endpoint must use sybase:// or sybases://"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}


class SybaseSyncConfig(
    _SybaseConfigMixin,
    SyncAdapterConfig[SybaseConfig, SyncSybaseDriver, SyncSybaseDriver, SybaseSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncSybaseDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncSybaseDriver
    _driver_cls: ClassVar[type[SyncSybaseDriver]] = SyncSybaseDriver
    driver_type: ClassVar[type[SybaseSyncDriver]] = SybaseSyncDriver
    _connection_context_class: ClassVar[type[Any]] = SybaseSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SybaseSyncSessionContext


class SybaseAsyncConfig(
    _SybaseConfigMixin,
    AsyncAdapterConfig[SybaseConfig, AsyncSybaseDriver, AsyncSybaseDriver, SybaseAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncSybaseDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncSybaseDriver
    _driver_cls: ClassVar[type[AsyncSybaseDriver]] = AsyncSybaseDriver
    driver_type: ClassVar[type[SybaseAsyncDriver]] = SybaseAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = SybaseAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SybaseAsyncSessionContext
