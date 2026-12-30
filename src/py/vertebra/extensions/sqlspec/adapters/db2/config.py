"""IBM Db2 LUW synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast

from sqlspec.core import StatementConfig

from vertebra.db.adapters.db2 import AsyncDB2Driver, DB2Config, SyncDB2Driver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.db2.core import build_connection_config, quote_db2_identifier
from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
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
    reset_connection_async,
    reset_connection_sync,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncDB2Driver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncDB2Driver]
    _SyncSessionBase = AdapterSyncSessionContext[Any]
    _AsyncSessionBase = AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "DB2AsyncConfig",
    "DB2AsyncConnectionContext",
    "DB2AsyncSessionContext",
    "DB2ConnectionParams",
    "DB2DriverFeatures",
    "DB2PoolParams",
    "DB2SyncConfig",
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
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _check_closed_on_cleanup: ClassVar[bool] = True

    def _reset_conn(self, conn: Any) -> None:
        reset_connection_sync(conn, _reset_schema_sql(self._config), check_closed=True)


class DB2AsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Db2 drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "DB2"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _check_closed_on_cleanup: ClassVar[bool] = True

    async def _reset_conn(self, conn: Any) -> None:
        await reset_connection_async(conn, _reset_schema_sql(self._config), check_closed=True)


class DB2SyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh ``DB2SyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = DB2SyncConnectionContext
    _engine_label: ClassVar[str] = "DB2"


class DB2AsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh ``DB2AsyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = DB2AsyncConnectionContext
    _engine_label: ClassVar[str] = "DB2"


class _DB2ConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O IBM Db2 configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_db2"
    dialect: ClassVar[str] = "db2"
    _config_cls: ClassVar[type[DB2Config]] = DB2Config
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.events",
        "DB2EventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.db2.litestar",
        "DB2LitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "DB2ConnectionParams": DB2ConnectionParams,
        "DB2DriverFeatures": DB2DriverFeatures,
        "DB2PoolParams": DB2PoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ("driver",)
    _POOL_KEY_ALIASES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("min_size", "pool_min_size"),
        ("max_size", "pool_max_size"),
    )
    _ODBC_ENABLED: ClassVar[bool] = True
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "connection_string",
            "conninfo",
            "database",
            "dsn",
            "host",
            "hostname",
            "port",
            "url",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "user",
        "password",
        "application_name",
        "current_schema",
        "security",
        "secmec",
        "tls_enabled",
        "tls_profile",
        "trust_server_certificate",
        "ca_pem",
        "server_name",
        "krb_token",
        "krb_principal",
        "token_provider",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = (
        "application_name",
        "current_schema",
        "security",
        "secmec",
        "tls_profile",
        "ca_pem",
        "krb_token",
        "krb_principal",
        "token_provider",
    )

    if TYPE_CHECKING:
        driver_config: DB2Config
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: DB2Config | DB2ConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: DB2ConnectionParams | DB2PoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: DB2DriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize IBM Db2 SQLSpec configuration supporting URLs, ODBC strings, and replicas."""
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
        """Clone this IBM Db2 configuration with non-mutating connection or feature overrides."""
        return cast(
            "Self",
            self._derive_url_pool(
                overrides,
                fallback_endpoint_fields=("host", "port", "database", *self._INHERITED_ENDPOINT_FIELDS),
            ),
        )

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return IBM Db2 adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _should_inherit_url_field(self, field_key: str, base_val: Any, override_url: str) -> bool:
        """Skip inheriting `security='none'` onto TLS `db2s://` override URLs."""
        return not (
            field_key == "security"
            and override_url.lower().startswith("db2s://")
            and str(base_val).strip().lower() == "none"
        )

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build IBM Db2 replica overrides from endpoint URLs, ODBC strings, or explicit dictionaries."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a Db2 replica URL, host shorthand, or ODBC string into override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "DB2 replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if self._is_odbc_connection_string(cleaned):
            return {"connection_config_overrides": {"connection_string": cleaned}}
        if "://" not in cleaned:
            cleaned = f"db2://{cleaned}"
        if not cleaned.lower().startswith(("db2://", "db2s://")):
            msg = "DB2 replica endpoint must use db2://, db2s://, or an ODBC connection string"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}


class DB2SyncConfig(
    _DB2ConfigMixin,
    SyncAdapterConfig[DB2Config, SyncDB2Driver, SyncDB2Driver, DB2SyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncDB2Driver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncDB2Driver
    _driver_cls: ClassVar[type[SyncDB2Driver]] = SyncDB2Driver
    driver_type: ClassVar[type[DB2SyncDriver]] = DB2SyncDriver
    _connection_context_class: ClassVar[type[Any]] = DB2SyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DB2SyncSessionContext


class DB2AsyncConfig(
    _DB2ConfigMixin,
    AsyncAdapterConfig[DB2Config, AsyncDB2Driver, AsyncDB2Driver, DB2AsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncDB2Driver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncDB2Driver
    _driver_cls: ClassVar[type[AsyncDB2Driver]] = AsyncDB2Driver
    driver_type: ClassVar[type[DB2AsyncDriver]] = DB2AsyncDriver
    _connection_context_class: ClassVar[type[Any]] = DB2AsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = DB2AsyncSessionContext
