"""Snowflake SQL synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, Self, TypedDict, cast
from urllib.parse import parse_qs, urlparse

from sqlspec.core import StatementConfig

from vertebra.db.adapters.snowflake import (
    AsyncSnowflakeDriver,
    SnowflakeConfig,
    SyncSnowflakeDriver,
)
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.snowflake.core import build_connection_config
from vertebra.extensions.sqlspec.adapters.snowflake.driver import (
    SnowflakeAsyncDriver,
    SnowflakeSyncDriver,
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
    _SyncConnectionBase = AdapterSyncConnectionContext[SyncSnowflakeDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncSnowflakeDriver]
    _SyncSessionBase = AdapterSyncSessionContext[Any]
    _AsyncSessionBase = AdapterAsyncSessionContext[Any]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "SnowflakeAsyncConfig",
    "SnowflakeAsyncConnectionContext",
    "SnowflakeAsyncSessionContext",
    "SnowflakeConnectionParams",
    "SnowflakeDriverFeatures",
    "SnowflakePoolParams",
    "SnowflakeSyncConfig",
    "SnowflakeSyncConnectionContext",
    "SnowflakeSyncSessionContext",
)


class SnowflakeConnectionParams(TypedDict, total=False):
    """Typed connection parameters accepted by ``SnowflakeSyncConfig`` and ``SnowflakeAsyncConfig``."""

    dsn: NotRequired[str]
    """Snowflake connection DSN string."""
    url: NotRequired[str]
    """Snowflake ``snowflake://`` connection URL string."""
    account: NotRequired[str]
    """Snowflake account identifier."""
    user: NotRequired[str | None]
    """Optional Snowflake login username."""
    username: NotRequired[str | None]
    """Alias for ``user``."""
    password: NotRequired[str | None]
    """Optional Snowflake login password."""
    passcode: NotRequired[str | None]
    """Optional MFA TOTP passcode."""
    authenticator: NotRequired[str | None]
    """Optional Snowflake authenticator mode."""
    private_key_pem: NotRequired[bytes | str | None]
    """Optional PKCS#8 private key PEM bytes or text."""
    private_key: NotRequired[bytes | str | None]
    """Alias for ``private_key_pem``."""
    private_key_passphrase: NotRequired[str | None]
    """Optional passphrase decrypting an encrypted PKCS#8 private key."""
    private_key_path: NotRequired[str | Path | None]
    """Optional path to a PKCS#8 private key PEM file."""
    private_key_file: NotRequired[str | Path | None]
    """Alias for ``private_key_path``."""
    token: NotRequired[str | None]
    """Optional explicit Snowflake PAT or OAuth bearer token."""
    token_type: NotRequired[str]
    """Token authentication mode."""
    token_provider: NotRequired[Any]
    """Optional custom token callback or ``SnowflakeTokenProvider`` instance."""
    oauth_token_url: NotRequired[str | None]
    """Optional OAuth 2.0 token endpoint URL."""
    oauth_client_id: NotRequired[str | None]
    """Optional OAuth 2.0 client identifier."""
    oauth_client_secret: NotRequired[str | None]
    """Optional OAuth 2.0 client secret."""
    oauth_scope: NotRequired[str | None]
    """Optional OAuth 2.0 scope."""
    oauth_timeout_s: NotRequired[float]
    """HTTP timeout in seconds for OAuth token exchange."""
    warehouse: NotRequired[str | None]
    """Optional default virtual warehouse."""
    role: NotRequired[str | None]
    """Optional default Snowflake role."""
    database: NotRequired[str | None]
    """Optional default Snowflake database."""
    schema: NotRequired[str | None]
    """Optional default Snowflake schema."""
    host: NotRequired[str | None]
    """Optional PrivateLink or loopback endpoint host override."""
    wait_timeout_secs: NotRequired[int]
    """Server-side statement wait timeout in seconds."""
    query_timeout_ms: NotRequired[int | None]
    """Optional client-side query timeout in milliseconds."""
    ca_pem: NotRequired[bytes | None]
    """Optional PEM root CA bundle trusted by outbound HTTPS clients."""
    tls_profile: NotRequired[str]
    """TLS profile (``compatible`` or ``strict``)."""
    user_agent: NotRequired[str | None]
    """Optional ``User-Agent`` product string."""
    session_parameters: NotRequired[Mapping[str, Any] | None]
    """Optional Snowflake session parameter mapping."""
    max_decompressed_chunk_bytes: NotRequired[int | None]
    """Optional maximum byte size for decompressed partition chunks."""
    prefetch_concurrency: NotRequired[int | None]
    """Optional partition prefetch concurrency limit."""
    extra: NotRequired[dict[str, Any]]
    """Additional backend-specific keyword parameters."""


class SnowflakePoolParams(SnowflakeConnectionParams, total=False):
    """Typed pool and registry-broker parameters extending ``SnowflakeConnectionParams``."""

    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    acquire_timeout: NotRequired[float | None]
    """Optional shared-memory broker lease acquire timeout in seconds."""
    share_pool: NotRequired[bool]
    """Share connection leases through the Vertebra SHM registry broker."""


class SnowflakeDriverFeatures(TypedDict, total=False):
    """Typed feature flags and lifecycle callbacks for Snowflake SQLSpec adapters."""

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


class SnowflakeSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring native Snowflake drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Snowflake"


class SnowflakeAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring native Snowflake drivers/leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Snowflake"


class SnowflakeSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager building a fresh ``SnowflakeSyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = SnowflakeSyncConnectionContext
    _engine_label: ClassVar[str] = "Snowflake"


class SnowflakeAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager building a fresh ``SnowflakeAsyncDriver`` per session entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = SnowflakeAsyncConnectionContext
    _engine_label: ClassVar[str] = "Snowflake"


class _SnowflakeConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O Snowflake configuration, replica derivation, and signature namespace helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_snowflake"
    dialect: ClassVar[str] = "snowflake"
    _config_cls: ClassVar[type[SnowflakeConfig]] = SnowflakeConfig
    events_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.snowflake.events",
        "SnowflakeEventQueueStore",
    )
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.snowflake.litestar",
        "SnowflakeLitestarStore",
        package="litestar",
    )
    _SIGNATURE_NAMESPACE_TYPES: ClassVar[dict[str, Any]] = {
        "SnowflakeConnectionParams": SnowflakeConnectionParams,
        "SnowflakeDriverFeatures": SnowflakeDriverFeatures,
        "SnowflakePoolParams": SnowflakePoolParams,
    }
    _POOL_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size"})
    _STRIP_SETUP_KEYS: ClassVar[tuple[str, ...]] = ("driver",)
    _ENDPOINT_KEYS: ClassVar[frozenset[str]] = frozenset(
        {
            "account",
            "connection_string",
            "conninfo",
            "dsn",
            "host",
            "url",
        }
    )
    _INHERITED_ENDPOINT_FIELDS: ClassVar[tuple[str, ...]] = (
        "user",
        "password",
        "passcode",
        "authenticator",
        "private_key_pem",
        "private_key_passphrase",
        "private_key_path",
        "token",
        "token_type",
        "token_provider",
        "oauth_token_url",
        "oauth_client_id",
        "oauth_client_secret",
        "oauth_scope",
        "warehouse",
        "role",
        "database",
        "schema",
        "ca_pem",
        "tls_profile",
        "user_agent",
        "session_parameters",
    )
    _URL_INHERITED_FIELDS: ClassVar[tuple[str, ...]] = _INHERITED_ENDPOINT_FIELDS
    _URL_QUERY_INHERITED_KEYS: ClassVar[tuple[str, ...]] = (
        "warehouse",
        "role",
        "database",
        "schema",
        "authenticator",
        "passcode",
        "private_key_path",
        "token",
        "token_type",
        "tls_profile",
        "user_agent",
    )
    _INHERITED_ALIAS_GUARDS: ClassVar[Mapping[str, tuple[str, ...]]] = {
        "user": ("username",),
        "private_key_pem": ("private_key",),
        "private_key_path": ("private_key_file",),
    }

    if TYPE_CHECKING:
        driver_config: SnowflakeConfig
        _initialized_conns: InitializedConnections
        _user_connection_hook: Any

    def __init__(
        self,
        config: SnowflakeConfig | SnowflakeConnectionParams | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool | None = None,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: StatementConfig | None = None,
        connection_config: SnowflakeConnectionParams | SnowflakePoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: SnowflakeDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        reset_session_on_release: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize Snowflake SQLSpec configuration supporting URLs, param dicts, and replicas."""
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
        """Clone this Snowflake configuration with non-mutating connection or feature overrides."""
        return cast("Self", self._derive_url_pool(overrides))

    def get_signature_namespace(self) -> dict[str, Any]:
        """Return Snowflake adapter types registered in Litestar's DI signature namespace."""
        namespace = cast("dict[str, Any]", cast("Any", super()).get_signature_namespace())
        return self._update_signature_namespace(namespace, self._SIGNATURE_NAMESPACE_TYPES)

    def _apply_inherited_endpoint_fields(
        self,
        merged_conn: dict[str, Any],
        extra_conn_updates: Mapping[str, Any],
        base_cfg: Any,
        fallback_endpoint_fields: tuple[str, ...] | None,
    ) -> None:
        """Populate unset account, host, auth, warehouse, role, database, and schema fields from ``base_cfg``."""
        if "account" not in extra_conn_updates and "account" not in merged_conn and base_cfg.account:
            merged_conn["account"] = base_cfg.account
        if "account" in extra_conn_updates and "host" not in extra_conn_updates:
            merged_conn.pop("host", None)
        elif "host" not in extra_conn_updates and "host" not in merged_conn and base_cfg.host:
            merged_conn["host"] = base_cfg.host
        super()._apply_inherited_endpoint_fields(merged_conn, extra_conn_updates, base_cfg, fallback_endpoint_fields)

    def _url_supplied_fields(self, url: str) -> set[str]:
        """Return Snowflake config fields explicitly supplied by a replica or override URL."""
        raw_scheme, sep, rest = url.partition("://")
        parsed = urlparse(f"{raw_scheme.replace('_', '-')}://{rest}" if sep and "_" in raw_scheme else url)
        supplied: set[str] = set()
        if parsed.username is not None:
            supplied.add("user")
        if parsed.password is not None:
            supplied.add("password")
        path_parts = [seg for seg in parsed.path.split("/") if seg]
        if path_parts:
            supplied.add("database")
        if len(path_parts) > 1:
            supplied.add("schema")
        query_params = parse_qs(parsed.query, keep_blank_values=False)
        for key in self._URL_QUERY_INHERITED_KEYS:
            if key in query_params:
                supplied.add(key)
        return supplied

    def _build_replica_spec_overrides(self, spec_input: str | bool | Mapping[str, Any]) -> dict[str, Any]:
        """Build Snowflake replica overrides from ``snowflake://`` URLs or explicit dictionaries."""
        return self._build_replica_overrides(spec_input)

    def _parse_replica_endpoint(self, endpoint: str) -> dict[str, Any]:
        """Parse a ``snowflake://`` replica URL into connection override parameters."""
        cleaned = endpoint.strip()
        if not cleaned:
            msg = "Snowflake replica endpoint must not be empty"
            raise ImproperConfigurationError(msg)
        if not cleaned.startswith("snowflake://"):
            msg = "Snowflake replica endpoint must use a snowflake:// URL"
            raise ImproperConfigurationError(msg)
        return {"connection_config_overrides": {"url": cleaned}}


class SnowflakeSyncConfig(
    _SnowflakeConfigMixin,
    SyncAdapterConfig[SnowflakeConfig, SyncSnowflakeDriver, SyncSnowflakeDriver, SnowflakeSyncDriver],
):
    """Synchronous SQLSpec adapter configuration backed by Vertebra ``SyncSnowflakeDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = SyncSnowflakeDriver
    _driver_cls: ClassVar[type[SyncSnowflakeDriver]] = SyncSnowflakeDriver
    driver_type: ClassVar[type[SnowflakeSyncDriver]] = SnowflakeSyncDriver
    _connection_context_class: ClassVar[type[Any]] = SnowflakeSyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SnowflakeSyncSessionContext


class SnowflakeAsyncConfig(
    _SnowflakeConfigMixin,
    AsyncAdapterConfig[SnowflakeConfig, AsyncSnowflakeDriver, AsyncSnowflakeDriver, SnowflakeAsyncDriver],
):
    """Asynchronous SQLSpec adapter configuration backed by Vertebra ``AsyncSnowflakeDriver``."""

    __slots__ = ("_initialized_conns", "_user_connection_hook")

    connection_type: ClassVar[type[Any]] = AsyncSnowflakeDriver
    _driver_cls: ClassVar[type[AsyncSnowflakeDriver]] = AsyncSnowflakeDriver
    driver_type: ClassVar[type[SnowflakeAsyncDriver]] = SnowflakeAsyncDriver
    _connection_context_class: ClassVar[type[Any]] = SnowflakeAsyncConnectionContext
    _session_context_class: ClassVar[type[Any]] = SnowflakeAsyncSessionContext
