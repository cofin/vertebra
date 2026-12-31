"""MySQL and MariaDB synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qs, urlsplit

from sqlspec.core import StatementConfig

from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.mysql.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.mysql.driver import MySQLAsyncDriver, MySQLSyncDriver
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

if TYPE_CHECKING:
    from vertebra.db.cloud import DatabaseTokenProvider

    _SyncConnectionBase = AdapterSyncConnectionContext[SyncMySQLDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncMySQLDriver]
    _SyncSessionBase = AdapterSyncSessionContext[MySQLSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[MySQLAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "MySQLAsyncConfig",
    "MySQLAsyncConnectionContext",
    "MySQLAsyncSessionContext",
    "MySQLConnectionParams",
    "MySQLDriverFeatures",
    "MySQLPoolParams",
    "MySQLSyncConfig",
    "MySQLSyncConnectionContext",
    "MySQLSyncSessionContext",
)

_UNSET: Any = object()


class MySQLConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by `MySQLSyncConfig` and `MySQLAsyncConfig`."""

    dsn: NotRequired[str]
    """MySQL connection DSN string."""
    url: NotRequired[str]
    """MySQL connection URL string."""
    connection_string: NotRequired[str]
    """Alternative MySQL connection string alias."""
    host: NotRequired[str]
    """Database server hostname or address sequence."""
    port: NotRequired[int]
    """Database server TCP port or port sequence."""
    user: NotRequired[str]
    """Authenticating database username."""
    password: NotRequired[str]
    """Password credential for database authentication."""
    database: NotRequired[str]
    """Target database name, catalog, or file path."""
    unix_socket: NotRequired[str | None]
    """Local Unix domain socket path for transport."""
    charset: NotRequired[str]
    """Wire character set encoding name."""
    ssl: NotRequired[Any]
    """TLS/SSL configuration mapping or flag."""
    ssl_mode: NotRequired[str]
    """TLS verification mode."""
    ssl_ca: NotRequired[str | None]
    """Path or PEM bundle for TLS certificate authority validation."""
    ssl_cert: NotRequired[str | None]
    """Client TLS certificate path or PEM payload."""
    ssl_key: NotRequired[str | None]
    """Client TLS private key path or PEM payload."""
    tls_profile: NotRequired[str]
    """TLS profile; only `compatible` is available for MySQL and MariaDB connections."""
    connect_timeout: NotRequired[float]
    """TCP connect timeout in seconds."""
    read_timeout: NotRequired[float]
    """Socket read timeout in seconds."""
    write_timeout: NotRequired[float]
    """Socket write timeout in seconds."""
    autocommit: NotRequired[bool]
    """Enable autocommit mode on new connections."""
    init_command: NotRequired[str | None]
    """Initial SQL statement executed on connection startup."""
    cloud_sql_instance: NotRequired[str | None]
    """Cloud SQL instance connection name (``project:region:instance``)."""
    cloud_sql_ip_type: NotRequired[str]
    """Preferred IP type for Cloud SQL Dialer connections."""
    enable_iam_auth: NotRequired[bool]
    """Authenticate database connections with cloud IAM tokens."""
    token_provider: "NotRequired[DatabaseTokenProvider | None]"
    """Cloud database token provider supplying dynamic IAM passwords."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class MySQLPoolParams(MySQLConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending `MySQLConnectionParams`."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    pool_recycle: NotRequired[int]
    """Maximum connection lifetime in seconds before recycling."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""


class MySQLDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for MySQL/MariaDB SQLSpec adapters."""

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
    use_pure_python_driver: NotRequired[bool]
    """Fallback toggle disabling pure-Rust acceleration."""
    cloud_sql_instance: NotRequired[str]
    """Cloud SQL instance connection name (``project:region:instance``)."""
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


class MySQLSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native MySQL drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "MySQL"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _reset_sql: ClassVar[str | None] = "RESET CONNECTION"


class MySQLAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native MySQL drivers/leases and running hooks."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "MySQL"
    _rollback_sql: ClassVar[str | None] = "ROLLBACK"
    _reset_sql: ClassVar[str | None] = "RESET CONNECTION"


class MySQLSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh `MySQLSyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = MySQLSyncConnectionContext
    _engine_label: ClassVar[str] = "MySQL"


class MySQLAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh `MySQLAsyncDriver` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = MySQLAsyncConnectionContext
    _engine_label: ClassVar[str] = "MySQL"


class _MySQLConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O MySQL configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_mysql"
    dialect: ClassVar[str] = "mysql"
    _config_cls: ClassVar[type[MySQLConfig]] = MySQLConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.events",
        "MySQLEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.mysql.litestar",
        "MySQLLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "MySQLConnectionParams": MySQLConnectionParams,
        "MySQLDriverFeatures": MySQLDriverFeatures,
        "MySQLPoolParams": MySQLPoolParams,
    }
    _DEFAULT_DSN: ClassVar[str] = "mysql://localhost:3306/vertebra"
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"pool_recycle", "share_pool"})
    _RAW_CONN_POOL_KEYS: ClassVar[frozenset[str]] = frozenset({"min_size", "max_size"})
    _EXTRA_FEATURE_KEYS: ClassVar[frozenset[str]] = frozenset({"use_pure_python_driver"})
    _URL_ALIAS_FIELDS: ClassVar[tuple[str, ...]] = ("connection_string", "conninfo")
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {"host", "port", "user", "password", "database", "unix_socket", "charset", "ssl_mode"}
    )

    if TYPE_CHECKING:
        driver_config: MySQLConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: MySQLConfig | MySQLConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: MySQLConnectionParams | MySQLPoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: MySQLDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        token_provider: "DatabaseTokenProvider | None" = _UNSET,
        ssl_ca: str | None = _UNSET,
        **kwargs: Any,
    ) -> None:
        """Initialize MySQL SQLSpec configuration supporting URLs, replicas, and session reset."""
        if token_provider is not _UNSET:
            kwargs["token_provider"] = token_provider
        if ssl_ca is not _UNSET:
            kwargs["ssl_ca"] = ssl_ca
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
        if "use_pure_python_driver" in features:
            features["use_pure_python_driver"] = bool(features["use_pure_python_driver"])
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
        """Clone this MySQL configuration with non-mutating connection or feature overrides."""
        merged_features = self._merge_derived_features(self, overrides)
        feature_overrides = overrides.get("driver_features_overrides")

        merged_conn: dict[str, Any] = dict(self.connection_config)
        override_conn = overrides.get("connection_config")
        conn_overrides = overrides.get("connection_config_overrides")
        extra_conn_updates: dict[str, Any] = {}
        for key, value in overrides.items():
            if key in self._DERIVE_META_KEYS:
                continue
            if key in self.driver_features or key == "use_pure_python_driver":
                merged_features[key] = value
            else:
                extra_conn_updates[key] = value

        explicit_conn: dict[str, Any] = {}
        if isinstance(override_conn, Mapping):
            explicit_conn.update(override_conn)
        if isinstance(conn_overrides, Mapping):
            explicit_conn.update(conn_overrides)
        explicit_conn.update(extra_conn_updates)

        override_url = extract_url_alias(explicit_conn, self._URL_ALIAS_KEYS)
        url_sets_ssl_ca = False
        if override_url is not None:
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for endpoint_key in self._ENDPOINT_KEYS:
                if endpoint_key not in explicit_conn:
                    merged_conn.pop(endpoint_key, None)
            override_query = parse_qs(urlsplit(override_url).query)
            url_sets_ssl_ca = any(ca_key in override_query for ca_key in ("ssl_ca", "ssl-ca", "sslca"))
        elif any(k in self._ENDPOINT_KEYS for k in explicit_conn):
            for alias in self._URL_ALIAS_KEYS:
                merged_conn.pop(alias, None)
            for field_key, field_value in self._inherited_endpoint_fields(self.driver_config).items():
                if field_key not in merged_conn and field_key not in explicit_conn:
                    merged_conn[field_key] = field_value
        elif not any(k in merged_conn for k in self._URL_ALIAS_KEYS) and not any(
            k in merged_conn for k in self._ENDPOINT_KEYS
        ):
            if self.driver_config.dsn != self._DEFAULT_DSN:
                merged_conn["dsn"] = self.driver_config.dsn
            else:
                for field_key, field_value in self._inherited_endpoint_fields(self.driver_config).items():
                    merged_conn.setdefault(field_key, field_value)

        if "ssl_ca" not in explicit_conn:
            if url_sets_ssl_ca:
                merged_conn.pop("ssl_ca", None)
            elif self.driver_config.ssl_ca is not None:
                merged_conn["ssl_ca"] = self.driver_config.ssl_ca
        if "token_provider" not in explicit_conn and self.driver_config.token_provider is not None:
            merged_conn["token_provider"] = self.driver_config.token_provider
        merged_conn.update(explicit_conn)
        self._reconcile_derived_retry_keys(
            self,
            merged_conn,
            explicit_conn=explicit_conn,
            merged_features=merged_features,
            feature_overrides=feature_overrides,
        )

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
        """Return MySQL adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build MySQL replica overrides from endpoint URLs, host shorthand, or explicit dictionaries."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a MySQL/MariaDB replica endpoint URL or host shorthand into override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "MySQL replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if "://" not in cleaned:
            cleaned = f"mysql://{cleaned}"
        if not cleaned.startswith(("mysql://", "mariadb://")):
            msg = "MySQL replica endpoint must use mysql:// or mariadb://"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}

    @staticmethod
    def _inherited_endpoint_fields(driver_config: MySQLConfig) -> dict[str, Any]:
        """Return the endpoint fields a derived pool inherits from its parent `MySQLConfig`.

        Only an SSL mode the caller set explicitly is inherited. An unset mode is left out so the derived
        `MySQLConfig` resolves its own default for the new target and token provider.
        """
        parsed = driver_config._parse_dsn_fields()
        inherited = {
            field_key: parsed[field_key]
            for field_key in ("host", "port", "user", "password", "database", "charset", "unix_socket")
            if parsed.get(field_key) is not None
        }
        explicit_ssl_mode = driver_config.explicit_ssl_mode
        if explicit_ssl_mode is not None:
            inherited["ssl_mode"] = explicit_ssl_mode
        return inherited


class MySQLSyncConfig(
    _MySQLConfigMixin,
    SyncAdapterConfig[MySQLConfig, SyncMySQLDriver, SyncMySQLDriver, MySQLSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra `SyncMySQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncMySQLDriver
    _driver_cls: ClassVar[type[SyncMySQLDriver]] = SyncMySQLDriver
    driver_type: ClassVar[type[MySQLSyncDriver]] = MySQLSyncDriver
    _connection_context_class: ClassVar[type[Any]] = MySQLSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MySQLSyncSessionContext


class MySQLAsyncConfig(
    _MySQLConfigMixin,
    AsyncAdapterConfig[MySQLConfig, AsyncMySQLDriver, AsyncMySQLDriver, MySQLAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra `AsyncMySQLDriver`."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncMySQLDriver
    _driver_cls: ClassVar[type[AsyncMySQLDriver]] = AsyncMySQLDriver
    driver_type: ClassVar[type[MySQLAsyncDriver]] = MySQLAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = MySQLAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = MySQLAsyncSessionContext
