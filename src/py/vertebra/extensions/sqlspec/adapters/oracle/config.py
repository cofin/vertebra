"""Oracle synchronous and asynchronous SQLSpec adapter configuration, schemas, and contexts."""

import contextlib
import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast

import msgspec

from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePool,
    OracleConfig,
    SyncOracleDriver,
    SyncOraclePool,
)
from vertebra.db.adapters.oracle.config import OracleDRCPConfig
from vertebra.db.adapters.oracle.config import OracleDriverFeatures as NativeOracleDriverFeatures
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    OracleSessionContextConfig,
    OracleVersionCache,
    apply_oracle_session_attrs,
    apply_oracle_transaction_priority,
    build_oracle_checkout_operations,
    build_oracle_release_operations,
    normalize_oracle_transaction_priority,
)
from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
from vertebra.extensions.sqlspec.adapters.oracle.events import (
    OracleAsyncEventsBackend,
    OracleEventQueueStore,
    OracleSyncEventsBackend,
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
    record_exit_exception,
)
from vertebra.extensions.sqlspec.driver.helpers import extract_url_alias
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.concurrency import shield_cleanup

if TYPE_CHECKING:
    from sqlspec.core import StatementConfig

    _SyncConnectionBase = AdapterSyncConnectionContext[SyncOracleDriver]
    _AsyncConnectionBase = AdapterAsyncConnectionContext[AsyncOracleDriver]
    _SyncSessionBase = AdapterSyncSessionContext[OracleSyncDriver]
    _AsyncSessionBase = AdapterAsyncSessionContext[OracleAsyncDriver]
else:
    _SyncConnectionBase = AdapterSyncConnectionContext
    _AsyncConnectionBase = AdapterAsyncConnectionContext
    _SyncSessionBase = AdapterSyncSessionContext
    _AsyncSessionBase = AdapterAsyncSessionContext

__all__ = (
    "OracleAccessToken",
    "OracleAppContext",
    "OracleAsyncConfig",
    "OracleAsyncConnectionContext",
    "OracleAsyncSessionContext",
    "OracleConnectionParams",
    "OracleDriverFeatures",
    "OracleEventsBackend",
    "OraclePoolParams",
    "OracleProtocol",
    "OracleServerType",
    "OracleSyncConfig",
    "OracleSyncConnectionContext",
    "OracleSyncSessionContext",
    "OracleTransactionPriority",
    "OracleVectorReturnFormat",
)

_logger = logging.getLogger(__name__)

type OracleAccessToken = str | tuple[str, str] | Callable[..., str | tuple[str, str]]
type OracleAppContext = tuple[str, str, str]
type OracleProtocol = Literal["tcp", "tcps"]
type OracleServerType = Literal["dedicated", "shared", "pooled"]
type OracleVectorReturnFormat = Literal["array", "list", "numpy"]
type OracleEventsBackend = Literal["aq", "poll_queue", "txeventq"]
type OracleTransactionPriority = Literal["DEFAULT", "LOW", "MEDIUM", "HIGH"]


class OracleConnectionParams(TypedDict):
    """Typed Oracle connection parameters aligned with `sqlspec.adapters.oracledb.config`."""

    dsn: NotRequired[str]
    """Oracle connection DSN string."""
    url: NotRequired[str]
    """Oracle connection URL string."""
    connection_string: NotRequired[str]
    """Alternative Oracle connection string alias."""
    user: NotRequired[str]
    """Authenticating database username."""
    password: NotRequired[str]
    """Password credential for database authentication."""
    wallet_password: NotRequired[str]
    """Oracle wallet decryption password."""
    access_token: NotRequired[OracleAccessToken]
    """Static or dynamic bearer access token credential."""
    host: NotRequired[str]
    """Database server hostname or address sequence."""
    port: NotRequired[int]
    """Database server TCP port or port sequence."""
    protocol: NotRequired[OracleProtocol]
    """Oracle Net transport protocol (``tcp`` or ``tcps``)."""
    service_name: NotRequired[str]
    """Oracle database service name."""
    sid: NotRequired[str]
    """Legacy Oracle System Identifier (SID)."""
    server_type: NotRequired[OracleServerType]
    """Oracle server handler type (``dedicated``, ``shared``, or ``pooled``)."""
    cclass: NotRequired[str]
    """Oracle DRCP connection class identifier."""
    purity: NotRequired[Any]
    """Oracle DRCP session purity mode."""
    externalauth: NotRequired[bool]
    """Enable external OS/wallet/Kerberos Oracle authentication."""
    wallet_location: NotRequired[str]
    """Filesystem directory containing Oracle ewallet/cwallet."""
    wallet_path: NotRequired[str]
    """Alias for Oracle wallet directory path."""
    config_dir: NotRequired[str]
    """Directory containing ``tnsnames.ora`` and ``sqlnet.ora``."""
    tcp_connect_timeout: NotRequired[float]
    """Oracle TCP connect timeout in seconds."""
    retry_count: NotRequired[int]
    """Oracle transparent connect retry count."""
    retry_delay: NotRequired[int]
    """Delay in seconds between connect retries."""
    ssl_server_dn_match: NotRequired[bool]
    """Verify server certificate distinguished name against descriptor."""
    ssl_server_cert_dn: NotRequired[str]
    """Expected server certificate distinguished name."""
    tls_profile: NotRequired[str]
    """TLS profile; only `compatible` is available for Oracle connections."""
    stmtcachesize: NotRequired[int]
    """Oracle client statement cache size."""
    edition: NotRequired[str]
    """Oracle Edition-Based Redefinition edition name."""
    tag: NotRequired[str]
    """DRCP/pool connection session tag."""
    matchanytag: NotRequired[bool]
    """Allow pool checkout of connections with any matching tag."""
    appcontext: NotRequired[Sequence[OracleAppContext] | Mapping[str, Mapping[str, str]]]
    """Oracle application context triples applied at checkout."""
    transaction_priority: NotRequired[OracleTransactionPriority]
    """Oracle 23ai/26ai transaction priority level."""
    extra_auth_params: NotRequired[dict[str, Any]]
    """Extra provider parameters for IAM/token Oracle plugins."""
    on_connect_callback: NotRequired[Callable[..., Any]]
    """Callback invoked when Oracle establishes a physical session."""
    topology: NotRequired[Any]
    """Oracle Global Data Services or RAC topology hints."""
    wallet_zip: NotRequired[str | Path | bytes]
    """Path or raw bytes of compressed Oracle wallet archive."""
    tns_alias: NotRequired[str]
    """TNS alias entry resolved via ``tnsnames.ora``."""
    tns_admin: NotRequired[str]
    """Directory containing ``tnsnames.ora``, ``sqlnet.ora``, and wallet files."""
    auth_mode: NotRequired[Literal["password", "token", "external"]]
    """Authentication mode; ``external`` selects wallet (SEPS) credentials."""
    connection_tag: NotRequired[str]
    """DRCP session tag requested at checkout."""
    statement_cache_size: NotRequired[int]
    """Maximum cached prepared statements per connection."""
    prefetchrows: NotRequired[int]
    """Rows prefetched with each query execution round trip."""
    arraysize: NotRequired[int]
    """Rows fetched per subsequent fetch round trip."""


class OraclePoolParams(OracleConnectionParams):
    """Typed Oracle connection and pool parameters aligned with `sqlspec.adapters.oracledb.config`."""

    min: NotRequired[int]
    """Minimum warm Oracle pool sessions."""
    max: NotRequired[int]
    """Maximum Oracle pool sessions."""
    min_size: NotRequired[int]
    """Minimum warm connections retained in the pool."""
    max_size: NotRequired[int]
    """Maximum concurrent connections allowed in the pool."""
    homogeneous: NotRequired[bool]
    """Require identical credentials across all pooled Oracle sessions."""
    timeout: NotRequired[int]
    """Connection or lock acquisition timeout in seconds."""
    wait_timeout: NotRequired[int]
    """Maximum wait time in milliseconds to borrow a pooled session."""
    max_lifetime_session: NotRequired[int]
    """Maximum pooled Oracle session lifetime in seconds."""
    session_callback: NotRequired[Callable[..., Any] | str]
    """Session initialization callback name or callable."""
    ping_interval: NotRequired[int]
    """Idle time in seconds before liveness ping on checkout."""
    ping_timeout: NotRequired[int]
    """Timeout in milliseconds for Oracle checkout liveness ping."""


class OracleDriverFeatures(TypedDict):
    """Typed feature flags controlling Oracle codecs, hooks, session reset, and 26ai workflows."""

    json_serializer: NotRequired[Callable[[Any], str]]
    """Custom JSON serializer callable for parameter encoding."""
    json_deserializer: NotRequired[Callable[[str], Any]]
    """Custom JSON deserializer callable for result decoding."""
    retry_on_standby_lag: NotRequired[bool]
    """Retry read queries briefly on Oracle standby replication lag."""
    plugins: NotRequired[Sequence[str]]
    """Oracle authentication plugin module names."""
    params_hooks: NotRequired[Sequence[Callable[[Any], None]]]
    """Parameter transformation hooks invoked before connect."""
    enable_auto_state_tagging: NotRequired[bool]
    """Automatically tag session state changes for DRCP affinity."""
    enable_numpy_vectors: NotRequired[bool]
    """Convert Oracle ``VECTOR`` results into NumPy arrays."""
    enable_lowercase_column_names: NotRequired[bool]
    """Lowercase returned Oracle column identifiers automatically."""
    enable_uuid_binary: NotRequired[bool]
    """Bind and decode ``RAW(16)`` columns as Python UUIDs."""
    vector_return_format: NotRequired[OracleVectorReturnFormat]
    """Return format for Oracle vector columns."""
    oracle_varchar2_byte_limit: NotRequired[int]
    """Maximum VARCHAR2 byte threshold before LOB promotion."""
    oracle_raw_byte_limit: NotRequired[int]
    """Maximum RAW byte threshold before BLOB promotion."""
    arraysize: NotRequired[int]
    """Oracle fetch row batch size per round-trip."""
    prefetchrows: NotRequired[int]
    """Oracle driver prefetch row buffer count."""
    fetch_lobs: NotRequired[bool]
    """Materialize LOB locators automatically instead of streaming."""
    fetch_decimals: NotRequired[bool]
    """Return NUMBER columns as ``decimal.Decimal`` instances."""
    on_connection_create: NotRequired[Callable[..., Any]]
    """Hook invoked with each newly established connection."""
    enable_events: NotRequired[bool]
    """Enable SQLSpec event channel storage and dispatch."""
    events_backend: NotRequired[OracleEventsBackend]
    """Event channel backend implementation identifier."""
    enable_direct_path_load: NotRequired[bool]
    """Enable high-throughput direct-path bulk ingestion."""
    tenant_strategy: NotRequired[Any]
    """Multi-tenant schema or row isolation strategy."""
    session_context_hook: NotRequired[OracleSessionContextConfig | Mapping[str, Any] | Callable[[Any], Any]]
    """Session context configuration or callback applied at checkout."""
    reset_session_on_release: NotRequired[bool]
    """Reset session state automatically when returning a connection."""
    sharding_key_variable: NotRequired[str]
    """Session variable name supplying Oracle sharding key."""
    super_sharding_key_variable: NotRequired[str]
    """Session variable name supplying Oracle super-sharding key."""
    shard_resolver: NotRequired[Any]
    """Callable deriving Oracle sharding keys per operation."""
    use_tenant_id_as_sharding_key: NotRequired[bool]
    """Derive Oracle sharding key from active tenant ID."""
    enable_otel_trace_context: NotRequired[bool]
    """Propagate W3C traceparent via Oracle client identifier/action."""
    enable_session_tracing: NotRequired[bool]
    """Emit Oracle SQL trace tags for active sessions."""
    dbms_cloud_credential: NotRequired[str | None]
    """Oracle Cloud DBMS_CLOUD credential object name."""
    stack_native_disabled: NotRequired[bool]
    """Disable native Rust transport optimizations for compatibility fallback."""


class _OracleConnectionContextMixin:
    """Shared lifecycle predicates for synchronous and asynchronous Oracle connection contexts."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Oracle"
    _run_on_connection_create: ClassVar[bool] = True

    if TYPE_CHECKING:
        _config: Any
        _kwargs: dict[str, Any]

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        return (
            exc_type is not None
            or reset_on_release
            or self._config.driver_features.get("session_context_hook") is not None
        )

    def _should_reset(self, reset_on_release: bool) -> bool:
        return reset_on_release or self._config.driver_features.get("session_context_hook") is not None

    def _requested_first_tag(self) -> Any:
        return (
            self._kwargs.get("tag")
            or self._kwargs.get("connection_tag")
            or self._config.driver_config.drcp.connection_tag
        )


class OracleSyncConnectionContext(_OracleConnectionContextMixin, _SyncConnectionBase):
    """Synchronous connection context manager acquiring, configuring, and releasing Oracle leases."""

    __slots__ = ()

    def _on_first_acquire(self, conn: Any) -> None:
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and not getattr(conn, "_session_callback_ran", False):
            SyncOraclePool.invoke_session_callback(session_cb, conn, self._requested_first_tag())

    def _on_acquire(self, conn: Any) -> Any:
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        was_initialized = initialized is not None and conn in initialized
        conn = super()._on_acquire(conn)
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and was_initialized:
            requested_tag = self._kwargs.get("tag") or self._kwargs.get("connection_tag")
            if requested_tag is not None and getattr(conn, "connection_tag", None) != requested_tag:
                SyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)
        self._apply_checkout_sync(conn, self._config, self._kwargs)
        return conn

    def _reset_conn(self, conn: Any) -> None:
        self._apply_release_sync(conn, self._config)

    @staticmethod
    def _exec_sync(conn: Any, sql: str, params: dict[str, str] | None) -> None:
        """Execute a synchronous checkout or release SQL block against a native connection."""
        execute_fn = getattr(conn, "execute", None)
        if not callable(execute_fn):
            return
        if params is not None:
            execute_fn(sql, params)
        else:
            execute_fn(sql)

    @staticmethod
    def _apply_checkout_sync(conn: Any, config: "OracleSyncConfig", kwargs: Mapping[str, Any]) -> None:
        """Apply `session_context_hook` and configured transaction priority on synchronous checkout."""
        priority = kwargs.get("transaction_priority")
        if priority is None:
            priority = config.connection_config.get("transaction_priority")
        if priority is not None:
            apply_oracle_transaction_priority(conn, priority)
        hook = config.driver_features.get("session_context_hook")
        if hook is None:
            return
        if callable(hook):
            hook(conn)
            return
        attrs, sql_ops = build_oracle_checkout_operations(hook)
        apply_oracle_session_attrs(conn, attrs)
        for sql, params in sql_ops:
            OracleSyncConnectionContext._exec_sync(conn, sql, params)

    @staticmethod
    def _apply_release_sync(conn: Any, config: "OracleSyncConfig") -> None:
        """Clear Oracle session context and run `DBMS_SESSION.RESET_PACKAGE` on synchronous release."""
        hook = config.driver_features.get("session_context_hook")
        reset_on_release = bool(config.driver_features.get("reset_session_on_release"))
        if not reset_on_release and hook is None:
            return
        clear_attr, sql_ops = build_oracle_release_operations(hook, reset_session_on_release=reset_on_release)
        if clear_attr:
            with contextlib.suppress(AttributeError):
                conn.client_identifier = None
        primary_exc: BaseException | None = None
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if reset_on_release and callable(reset_fn):
            try:
                reset_fn()
            except BaseException as exc:
                _logger.debug("Oracle session reset failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "Oracle session reset failed")
        for sql, params in sql_ops:
            try:
                OracleSyncConnectionContext._exec_sync(conn, sql, params)
            except BaseException as exc:
                _logger.debug("Oracle release operation failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "Oracle release operation failed")
        if primary_exc is not None:
            raise primary_exc


class OracleAsyncConnectionContext(_OracleConnectionContextMixin, _AsyncConnectionBase):
    """Asynchronous connection context manager acquiring, configuring, and releasing Oracle leases."""

    __slots__ = ()

    async def _on_first_acquire(self, conn: Any) -> None:
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and not getattr(conn, "_session_callback_ran", False):
            await AsyncOraclePool.invoke_session_callback(session_cb, conn, self._requested_first_tag())

    async def _on_acquire(self, conn: Any) -> Any:
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        was_initialized = initialized is not None and conn in initialized
        conn = await super()._on_acquire(conn)
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and was_initialized:
            requested_tag = self._kwargs.get("tag") or self._kwargs.get("connection_tag")
            if requested_tag is not None and getattr(conn, "connection_tag", None) != requested_tag:
                await AsyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)
        await self._apply_checkout_async(conn, self._config, self._kwargs)
        return conn

    async def _reset_conn(self, conn: Any) -> None:
        await self._apply_release_async(conn, self._config)

    @staticmethod
    async def _exec_async(conn: Any, sql: str, params: dict[str, str] | None) -> None:
        """Execute an asynchronous checkout or release SQL block against a native connection."""
        execute_fn = getattr(conn, "execute", None)
        if not callable(execute_fn):
            return
        res = execute_fn(sql, params) if params is not None else execute_fn(sql)
        if inspect.isawaitable(res):
            await res

    @staticmethod
    async def _apply_checkout_async(conn: Any, config: "OracleAsyncConfig", kwargs: Mapping[str, Any]) -> None:
        """Apply `session_context_hook` and configured transaction priority on asynchronous checkout."""
        priority = kwargs.get("transaction_priority")
        if priority is None:
            priority = config.connection_config.get("transaction_priority")
        if priority is not None:
            apply_oracle_transaction_priority(conn, priority)
        hook = config.driver_features.get("session_context_hook")
        if hook is None:
            return
        if callable(hook):
            res = hook(conn)
            if inspect.isawaitable(res):
                await res
            return
        attrs, sql_ops = build_oracle_checkout_operations(hook)
        apply_oracle_session_attrs(conn, attrs)
        for sql, params in sql_ops:
            await OracleAsyncConnectionContext._exec_async(conn, sql, params)

    @staticmethod
    async def _apply_release_async(conn: Any, config: "OracleAsyncConfig") -> None:
        """Clear Oracle session context and run `DBMS_SESSION.RESET_PACKAGE` on asynchronous release."""
        hook = config.driver_features.get("session_context_hook")
        reset_on_release = bool(config.driver_features.get("reset_session_on_release"))
        if not reset_on_release and hook is None:
            return
        clear_attr, sql_ops = build_oracle_release_operations(hook, reset_session_on_release=reset_on_release)
        if clear_attr:
            with contextlib.suppress(AttributeError):
                conn.client_identifier = None
        primary_exc: BaseException | None = None
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if reset_on_release and callable(reset_fn):
            try:
                res = reset_fn()
                if inspect.isawaitable(res):
                    await shield_cleanup(res)
            except BaseException as exc:
                _logger.debug("Oracle async session reset failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "Oracle async session reset failed")
        for sql, params in sql_ops:
            try:
                await shield_cleanup(OracleAsyncConnectionContext._exec_async(conn, sql, params))
            except BaseException as exc:
                _logger.debug("Oracle async release operation failed", exc_info=True)
                primary_exc = record_exit_exception(primary_exc, exc, "Oracle async release operation failed")
        if primary_exc is not None:
            raise primary_exc


class _OracleSessionContextMixin:
    """Shared transaction and rollback predicates for sync/async Oracle session contexts."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Oracle"

    if TYPE_CHECKING:
        _config: Any

    def _driver_in_transaction(self, driver: Any) -> bool:
        return (
            bool(cast("Any", super())._driver_in_transaction(driver))
            or getattr(driver, "sessionless_transaction_id", None) is not None
        )

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        return (
            bool(cast("Any", super())._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release))
            or self._config.driver_features.get("session_context_hook") is not None
        )


class OracleSyncSessionContext(_OracleSessionContextMixin, _SyncSessionBase):
    """Synchronous session context manager yielding a fresh `OracleSyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterSyncConnectionContext[Any]]] = OracleSyncConnectionContext


class OracleAsyncSessionContext(_OracleSessionContextMixin, _AsyncSessionBase):
    """Asynchronous session context manager yielding a fresh `OracleAsyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[AdapterAsyncConnectionContext[Any]]] = OracleAsyncConnectionContext


class _OracleConfigMixin(AdapterLifecycleMixin):
    """Shared no-I/O Oracle configuration, parameter validation, and alias normalization helpers."""

    if not TYPE_CHECKING:
        __slots__ = ()

    adapter_name: ClassVar[str | None] = "vertebra_oracle"
    dialect: ClassVar[str] = "oracle"
    supports_transactional_ddl: ClassVar[bool] = False
    _config_cls: ClassVar[type[OracleConfig]] = OracleConfig
    events_store_class: ClassVar[type[Any] | None] = OracleEventQueueStore
    litestar_store_class: ClassVar[Any] = LazyStoreAttr(
        "vertebra.extensions.sqlspec.adapters.oracle.litestar",
        "OracleLitestarStore",
        package="litestar",
    )
    _ORACLE_URL_ALIAS_KEYS: ClassVar[tuple[str, ...]] = ("url", "dsn", "connection_string")
    _ORACLE_CONFIG_FIELDS: ClassVar[frozenset[str]] = frozenset(OracleConfig.__struct_fields__)
    _ORACLE_THICK_MODE_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset(
        {"handle", "lib_dir", "thick_mode", "thick_mode_dsn_passthrough"}
    )
    _ORACLE_VALID_SERVER_TYPES: ClassVar[frozenset[str]] = frozenset({"dedicated", "shared", "pooled"})
    _ORACLE_CHECKOUT_ONLY_KEYS: ClassVar[frozenset[str]] = frozenset(
        {"appcontext", "matchanytag", "ping_timeout", "server_type"}
    )

    if TYPE_CHECKING:
        driver_config: OracleConfig
        pool_config: dict[str, Any]
        _initialized_conns: InitializedConnections
        _oracle_version_cache: OracleVersionCache
        _user_connection_hook: Any

    def __init__(
        self,
        config: OracleConnectionParams | OracleConfig | str | None = None,
        *,
        bind_key: str = "default",
        broker: Any = None,
        share_pool: bool = True,
        arrow_threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        statement_config: "StatementConfig | None" = None,
        connection_config: OraclePoolParams | OracleConnectionParams | dict[str, Any] | None = None,
        pool_config: OraclePoolParams | dict[str, Any] | None = None,
        connection_instance: Any = None,
        migration_config: dict[str, Any] | None = None,
        driver_features: OracleDriverFeatures | dict[str, Any] | None = None,
        extension_config: dict[str, Any] | None = None,
        observability_config: Any | None = None,
        replicas: Any | None = None,
        is_replica: bool = False,
        **kwargs: Any,
    ) -> None:
        """Initialize Oracle SQLSpec adapter configuration."""
        resolved_cfg, merged_conn, pool_cfg, features_dict = self._resolve_init_inputs(
            config,
            connection_config,
            pool_config,
            driver_features,
            broker,
            share_pool,
            kwargs,
        )
        self.pool_config = pool_cfg
        self._oracle_version_cache = OracleVersionCache()
        self._init_adapter_mixin(
            resolved_cfg,
            bind_key=bind_key,
            broker=broker,
            share_pool=share_pool,
            arrow_threshold_rows=arrow_threshold_rows,
            statement_config=statement_config,
            connection_config=merged_conn,
            connection_instance=connection_instance,
            migration_config=migration_config,
            driver_features=features_dict,
            extension_config=extension_config,
            observability_config=observability_config,
            replicas=replicas,
            is_replica=is_replica,
        )

    def build_connection_config(
        self,
        config: OracleConnectionParams | OracleConfig | str | None,
        connection_config: OraclePoolParams | dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> OracleConfig:
        """Build `OracleConfig` supporting `url`/`dsn`/`connection_string` aliases and typed params."""
        return self._build_connection_config(config, connection_config, kwargs)

    @classmethod
    def _extract_url(cls, connection_config: Mapping[str, Any], kwargs: Mapping[str, Any]) -> str | None:
        """Resolve Oracle URL/DSN aliases cleanly from `connection_config` or kwargs."""
        return extract_url_alias(kwargs, cls._ORACLE_URL_ALIAS_KEYS) or extract_url_alias(
            connection_config, cls._ORACLE_URL_ALIAS_KEYS
        )

    @classmethod
    def _validate_and_strip_checkout_params(cls, merged: dict[str, Any]) -> None:
        """Validate Oracle checkout options and reject thick-mode-only parameters."""
        if "transaction_priority" in merged:
            normalize_oracle_transaction_priority(merged.pop("transaction_priority"))
        if "server_type" in merged:
            server_type = str(merged.pop("server_type")).strip().lower()
            if server_type not in cls._ORACLE_VALID_SERVER_TYPES:
                raise ImproperConfigurationError(
                    f"Invalid Oracle server_type {server_type!r}; expected one of 'dedicated', 'shared', or 'pooled'."
                )
        if "ping_timeout" in merged:
            ping_timeout = merged.pop("ping_timeout")
            if ping_timeout is not None and (
                isinstance(ping_timeout, bool) or not isinstance(ping_timeout, (int, float)) or ping_timeout < 0
            ):
                raise ImproperConfigurationError(
                    f"Oracle ping_timeout must be a non-negative number; got {ping_timeout!r}."
                )
        for checkout_key in cls._ORACLE_CHECKOUT_ONLY_KEYS:
            merged.pop(checkout_key, None)

    @staticmethod
    def _apply_param_aliases(merged: dict[str, Any]) -> None:
        """Map Oracle pool, wallet, auth, and callback aliases onto canonical `OracleConfig` fields."""
        for aliases, target, as_int in (
            (("min_size", "min"), "pool_min_size", True),
            (("max_size", "max"), "pool_max_size", True),
            (("stmtcachesize",), "statement_cache_size", True),
            (("wallet_location",), "wallet_path", False),
            (("config_dir",), "tns_admin", False),
            (("on_connect_callback",), "session_callback", False),
        ):
            for alias in aliases:
                val = merged.pop(alias, None)
                if val is not None and target not in merged:
                    merged[target] = int(val) if as_int else val
        extra_auth = merged.pop("extra_auth_params", None)
        if "token_auth_options" not in merged and isinstance(extra_auth, Mapping):
            merged["token_auth_options"] = {str(k): str(v) for k, v in extra_auth.items()}

    @classmethod
    def _normalize_params(
        cls,
        merged: dict[str, Any],
        *,
        explicit_url: str | None = None,
        base_features: NativeOracleDriverFeatures | None = None,
    ) -> tuple[str | None, dict[str, Any]]:
        """Translate `OracleConnectionParams` and `OraclePoolParams` into `OracleConfig` kwargs."""
        thick_keys = sorted(k for k in merged if k in cls._ORACLE_THICK_MODE_ONLY_KEYS)
        if thick_keys:
            joined = ", ".join(thick_keys)
            raise ImproperConfigurationError(
                f"Unsupported thick-mode Oracle parameter(s): {joined}. "
                "Vertebra uses a pure-Rust Thin Oracle driver and does not support Oracle Instant Client thick mode."
            )
        url = explicit_url if explicit_url is not None else cls._extract_url(merged, {})
        for alias in cls._ORACLE_URL_ALIAS_KEYS:
            merged.pop(alias, None)
        cls._validate_and_strip_checkout_params(merged)
        cls._apply_param_aliases(merged)
        cclass = merged.pop("cclass", None)
        purity = merged.pop("purity", None)
        tag = merged.pop("tag", None)
        connection_tag = merged.pop("connection_tag", None)
        effective_tag = connection_tag if connection_tag is not None else tag
        if (cclass is not None or purity is not None or effective_tag is not None) and "drcp" not in merged:
            merged["drcp"] = OracleDRCPConfig(
                cclass=cclass,
                purity=str(purity) if purity is not None else "SELF",
                connection_tag=effective_tag,
            )
        prefetchrows = merged.pop("prefetchrows", None)
        arraysize = merged.pop("arraysize", None)
        if prefetchrows is not None or arraysize is not None:
            current_features = merged.get("driver_features")
            if not isinstance(current_features, NativeOracleDriverFeatures):
                current_features = base_features if base_features is not None else NativeOracleDriverFeatures()
            updates: dict[str, Any] = {}
            if prefetchrows is not None:
                updates["prefetchrows"] = int(prefetchrows)
            if arraysize is not None:
                updates["arraysize"] = int(arraysize)
            merged["driver_features"] = msgspec.structs.replace(current_features, **updates)
        unknown = sorted(k for k in merged if k not in cls._ORACLE_CONFIG_FIELDS)
        if unknown:
            joined = ", ".join(unknown)
            raise ImproperConfigurationError(f"Unsupported Oracle configuration parameter(s): {joined}.")
        return url, dict(merged)

    @classmethod
    def _build_connection_config(
        cls,
        config: OracleConnectionParams | OracleConfig | str | None,
        connection_config: OraclePoolParams | dict[str, Any] | None,
        kwargs: dict[str, Any],
    ) -> OracleConfig:
        """Build native `OracleConfig` from explicit config, URL/DSN, or typed parameter mappings."""
        if isinstance(config, OracleConfig):
            if not connection_config and not kwargs:
                return config
            override_map: dict[str, Any] = dict(connection_config or {})
            override_map.update(kwargs)
            url, updates = cls._normalize_params(override_map, base_features=config.driver_features)
            if url is not None:
                updates["dsn"] = url
            return msgspec.structs.replace(config, **updates) if updates else config
        merged: dict[str, Any] = dict(connection_config or {})
        if isinstance(config, Mapping):
            merged.update(config)
        merged.update(kwargs)
        explicit_url = config if isinstance(config, str) else None
        url, normalized = cls._normalize_params(merged, explicit_url=explicit_url)
        if url is not None:
            base = OracleConfig.from_url(url)
            return msgspec.structs.replace(base, **normalized) if normalized else base
        return OracleConfig(**normalized) if normalized else OracleConfig()

    @classmethod
    def _resolve_init_inputs(
        cls,
        config: OracleConnectionParams | OracleConfig | str | None,
        connection_config: OraclePoolParams | OracleConnectionParams | dict[str, Any] | None,
        pool_config: OraclePoolParams | dict[str, Any] | None,
        driver_features: OracleDriverFeatures | dict[str, Any] | None,
        broker: Any,
        share_pool: bool,
        kwargs: dict[str, Any],
    ) -> tuple[OracleConfig, dict[str, Any], dict[str, Any], dict[str, Any] | None]:
        """Normalize config, pool options, broker resolution, and driver features for Oracle initialization."""
        pool_cfg = dict(pool_config) if pool_config is not None else {}
        merged_conn: dict[str, Any] = {}
        if isinstance(connection_config, Mapping):
            merged_conn.update(connection_config)
        if pool_cfg:
            merged_conn.update(pool_cfg)
        if isinstance(config, Mapping):
            merged_conn.update(config)
        remaining_kwargs = dict(kwargs)
        features_dict = dict(driver_features) if driver_features is not None else None
        if "reset_session_on_release" in remaining_kwargs:
            reset_val = bool(remaining_kwargs.pop("reset_session_on_release"))
            if features_dict is None:
                features_dict = {"reset_session_on_release": reset_val}
            else:
                features_dict.setdefault("reset_session_on_release", reset_val)
        merged_conn.update(remaining_kwargs)
        if "transaction_priority" in merged_conn:
            merged_conn["transaction_priority"] = normalize_oracle_transaction_priority(
                merged_conn["transaction_priority"]
            )
        if isinstance(config, OracleConfig):
            override_params: dict[str, Any] = {}
            if isinstance(connection_config, Mapping):
                override_params.update(connection_config)
            if pool_cfg:
                override_params.update(pool_cfg)
            override_params.update(remaining_kwargs)
            resolved_cfg = cls._build_connection_config(config, None, override_params) if override_params else config
            return resolved_cfg, merged_conn, pool_cfg, features_dict
        resolved_broker = cls._resolve_adapter_broker(None, broker=broker, share_pool=share_pool)
        build_kwargs = dict(merged_conn)
        if resolved_broker is not None and "broker" not in build_kwargs:
            build_kwargs["broker"] = resolved_broker
        resolved_cfg = cls._build_connection_config(config if isinstance(config, str) else None, None, build_kwargs)
        return resolved_cfg, merged_conn, pool_cfg, features_dict


class OracleSyncConfig(
    _OracleConfigMixin,
    SyncAdapterConfig[OracleConfig, SyncOracleDriver, SyncOraclePool | SyncOracleDriver, OracleSyncDriver],
):
    """Synchronous Oracle SQLSpec adapter configuration over `SyncOracleDriver`."""

    __slots__ = ("_initialized_conns", "_oracle_version_cache", "_user_connection_hook", "pool_config")

    _driver_cls: ClassVar[type[SyncOracleDriver]] = SyncOracleDriver
    connection_type: ClassVar[type[SyncOracleDriver]] = SyncOracleDriver
    driver_type: ClassVar[type[OracleSyncDriver]] = OracleSyncDriver
    _connection_context_class: ClassVar[type[OracleSyncConnectionContext]] = OracleSyncConnectionContext
    _session_context_class: ClassVar[type[OracleSyncSessionContext]] = OracleSyncSessionContext
    events_backend_class: ClassVar[type[OracleSyncEventsBackend]] = OracleSyncEventsBackend


class OracleAsyncConfig(
    _OracleConfigMixin,
    AsyncAdapterConfig[OracleConfig, AsyncOracleDriver, AsyncOraclePool | AsyncOracleDriver, OracleAsyncDriver],
):
    """Asynchronous Oracle SQLSpec adapter configuration over `AsyncOracleDriver`."""

    __slots__ = ("_initialized_conns", "_oracle_version_cache", "_user_connection_hook", "pool_config")

    _driver_cls: ClassVar[type[AsyncOracleDriver]] = AsyncOracleDriver
    connection_type: ClassVar[type[AsyncOracleDriver]] = AsyncOracleDriver
    driver_type: ClassVar[type[OracleAsyncDriver]] = OracleAsyncDriver
    _connection_context_class: ClassVar[type[OracleAsyncConnectionContext]] = OracleAsyncConnectionContext
    _session_context_class: ClassVar[type[OracleAsyncSessionContext]] = OracleAsyncSessionContext
    events_backend_class: ClassVar[type[OracleAsyncEventsBackend]] = OracleAsyncEventsBackend
