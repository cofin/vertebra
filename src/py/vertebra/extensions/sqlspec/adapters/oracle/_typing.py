"""Oracle SQLSpec adapter TypedDict schemas and session/connection/sessionless context managers."""

from __future__ import annotations

import contextlib
import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NotRequired, TypedDict, cast

from anyio import CancelScope

from vertebra.db.adapters.oracle._async import AsyncOraclePool
from vertebra.db.adapters.oracle._sync import SyncOraclePool
from vertebra.extensions.sqlspec._driver import (
    InitializedConnections,
    _AdapterAsyncConnectionContext,
    _AdapterAsyncSessionContext,
    _AdapterSyncConnectionContext,
    _AdapterSyncSessionContext,
    _record_exit_exception,
)
from vertebra.extensions.sqlspec.adapters.oracle.core import (
    OracleSessionContextConfig,
    apply_oracle_session_attrs,
    apply_oracle_transaction_priority,
    build_oracle_checkout_operations,
    build_oracle_release_operations,
    validate_sessionless_transaction_args,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from types import TracebackType

    from vertebra.db.adapters.oracle import AsyncOracleDriver, SyncOracleDriver
    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig
    from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver

    _SyncConnectionBase = _AdapterSyncConnectionContext[SyncOracleDriver]
    _AsyncConnectionBase = _AdapterAsyncConnectionContext[AsyncOracleDriver]
    _SyncSessionBase = _AdapterSyncSessionContext[OracleSyncDriver]
    _AsyncSessionBase = _AdapterAsyncSessionContext[OracleAsyncDriver]
else:
    _SyncConnectionBase = _AdapterSyncConnectionContext
    _AsyncConnectionBase = _AdapterAsyncConnectionContext
    _SyncSessionBase = _AdapterSyncSessionContext
    _AsyncSessionBase = _AdapterAsyncSessionContext

__all__ = (
    "OracleAccessToken",
    "OracleAppContext",
    "OracleAsyncConnectionContext",
    "OracleAsyncSessionContext",
    "OracleAsyncSessionlessTransactionContext",
    "OracleConnectionParams",
    "OracleDriverFeatures",
    "OracleEventsBackend",
    "OraclePoolParams",
    "OracleProtocol",
    "OracleServerType",
    "OracleSyncConnectionContext",
    "OracleSyncSessionContext",
    "OracleSyncSessionlessTransactionContext",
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


class OracleSyncConnectionContext(_SyncConnectionBase):
    """Synchronous connection context manager acquiring, configuring, and releasing Oracle leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Oracle"
    _run_on_connection_create: ClassVar[bool] = True

    def _on_first_acquire(self, conn: Any) -> None:
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and not getattr(conn, "_session_callback_ran", False):
            requested_tag = (
                self._kwargs.get("tag")
                or self._kwargs.get("connection_tag")
                or self._config.driver_config.drcp.connection_tag
            )
            SyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)

    def _on_acquire(self, conn: Any) -> Any:
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        was_initialized = initialized is not None and conn in initialized
        conn = super()._on_acquire(conn)
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and was_initialized:
            requested_tag = self._kwargs.get("tag") or self._kwargs.get("connection_tag")
            current_tag = getattr(conn, "connection_tag", None)
            if requested_tag is not None and current_tag != requested_tag:
                SyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)
        self._apply_checkout_sync(conn, self._config, self._kwargs)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        return (
            exc_type is not None
            or reset_on_release
            or self._config.driver_features.get("session_context_hook") is not None
        )

    def _should_reset(self, reset_on_release: bool) -> bool:
        return reset_on_release or self._config.driver_features.get("session_context_hook") is not None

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
    def _apply_checkout_sync(conn: Any, config: OracleSyncConfig, kwargs: Mapping[str, Any]) -> None:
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
    def _apply_release_sync(conn: Any, config: OracleSyncConfig) -> None:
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
                primary_exc = _record_exit_exception(primary_exc, exc, "Oracle session reset failed")
        for sql, params in sql_ops:
            try:
                OracleSyncConnectionContext._exec_sync(conn, sql, params)
            except BaseException as exc:
                _logger.debug("Oracle release operation failed", exc_info=True)
                primary_exc = _record_exit_exception(primary_exc, exc, "Oracle release operation failed")
        if primary_exc is not None:
            raise primary_exc


class OracleAsyncConnectionContext(_AsyncConnectionBase):
    """Asynchronous connection context manager acquiring, configuring, and releasing Oracle leases."""

    __slots__ = ()
    _engine_label: ClassVar[str] = "Oracle"
    _run_on_connection_create: ClassVar[bool] = True

    async def _on_first_acquire(self, conn: Any) -> None:
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and not getattr(conn, "_session_callback_ran", False):
            requested_tag = (
                self._kwargs.get("tag")
                or self._kwargs.get("connection_tag")
                or self._config.driver_config.drcp.connection_tag
            )
            await AsyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)

    async def _on_acquire(self, conn: Any) -> Any:
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        was_initialized = initialized is not None and conn in initialized
        conn = await super()._on_acquire(conn)
        session_cb = getattr(self._config.driver_config, "session_callback", None)
        if session_cb is not None and was_initialized:
            requested_tag = self._kwargs.get("tag") or self._kwargs.get("connection_tag")
            current_tag = getattr(conn, "connection_tag", None)
            if requested_tag is not None and current_tag != requested_tag:
                await AsyncOraclePool.invoke_session_callback(session_cb, conn, requested_tag)
        await self._apply_checkout_async(conn, self._config, self._kwargs)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        return (
            exc_type is not None
            or reset_on_release
            or self._config.driver_features.get("session_context_hook") is not None
        )

    def _should_reset(self, reset_on_release: bool) -> bool:
        return reset_on_release or self._config.driver_features.get("session_context_hook") is not None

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
    async def _apply_checkout_async(conn: Any, config: OracleAsyncConfig, kwargs: Mapping[str, Any]) -> None:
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
    async def _apply_release_async(conn: Any, config: OracleAsyncConfig) -> None:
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
                with CancelScope(shield=True):
                    res = reset_fn()
                    if inspect.isawaitable(res):
                        await res
            except BaseException as exc:
                _logger.debug("Oracle async session reset failed", exc_info=True)
                primary_exc = _record_exit_exception(primary_exc, exc, "Oracle async session reset failed")
        for sql, params in sql_ops:
            try:
                with CancelScope(shield=True):
                    await OracleAsyncConnectionContext._exec_async(conn, sql, params)
            except BaseException as exc:
                _logger.debug("Oracle async release operation failed", exc_info=True)
                primary_exc = _record_exit_exception(primary_exc, exc, "Oracle async release operation failed")
        if primary_exc is not None:
            raise primary_exc


class OracleSyncSessionContext(_SyncSessionBase):
    """Synchronous session context manager yielding a fresh `OracleSyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = OracleSyncConnectionContext
    _engine_label: ClassVar[str] = "Oracle"

    def _driver_in_transaction(self, driver: Any) -> bool:
        return super()._driver_in_transaction(driver) or getattr(driver, "sessionless_transaction_id", None) is not None

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        return (
            super()._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
            or self._config.driver_features.get("session_context_hook") is not None
        )


class OracleAsyncSessionContext(_AsyncSessionBase):
    """Asynchronous session context manager yielding a fresh `OracleAsyncDriver` per entry."""

    __slots__ = ()
    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = OracleAsyncConnectionContext
    _engine_label: ClassVar[str] = "Oracle"

    def _driver_in_transaction(self, driver: Any) -> bool:
        return super()._driver_in_transaction(driver) or getattr(driver, "sessionless_transaction_id", None) is not None

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        return (
            super()._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
            or self._config.driver_features.get("session_context_hook") is not None
        )


class OracleSyncSessionlessTransactionContext:
    """Begin or resume an Oracle 26ai sessionless transaction and suspend on clean exit."""

    __slots__ = ("_defer_round_trip", "_driver", "_resume", "_rollback_on_error", "_timeout", "_transaction_id")

    def __init__(
        self,
        driver: OracleSyncDriver,
        *,
        transaction_id: str | bytes | None = None,
        timeout: int = 60,
        defer_round_trip: bool = True,
        resume: bool = False,
        rollback_on_error: bool = True,
    ) -> None:
        """Validate sessionless transaction parameters and bind target driver."""
        raw_resume: object = resume
        raw_rollback: object = rollback_on_error
        if not isinstance(raw_resume, bool) or not isinstance(raw_rollback, bool):
            msg = "resume and rollback_on_error must be bool"
            raise ImproperConfigurationError(msg)
        self._transaction_id = validate_sessionless_transaction_args(
            transaction_id, timeout=timeout, is_resume=resume, defer_round_trip=defer_round_trip
        )
        self._driver = driver
        self._timeout = timeout
        self._defer_round_trip = defer_round_trip
        self._resume = resume
        self._rollback_on_error = rollback_on_error

    def __enter__(self) -> bytes:
        """Begin a new sessionless transaction or resume a suspended one."""
        if self._resume:
            return self._driver.resume_sessionless_transaction(
                cast("str | bytes", self._transaction_id),
                timeout=self._timeout,
                defer_round_trip=self._defer_round_trip,
            )
        return self._driver.begin_sessionless_transaction(
            self._transaction_id,
            timeout=self._timeout,
            defer_round_trip=self._defer_round_trip,
        )

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        """Suspend on clean exit or roll back / suspend when exiting with an error."""
        if self._driver.sessionless_transaction_id is None:
            return False
        if exc_type is None:
            self._driver.suspend_sessionless_transaction()
        else:
            try:
                if self._rollback_on_error:
                    self._driver.rollback()
                else:
                    self._driver.suspend_sessionless_transaction()
            except BaseException as cleanup_error:
                _logger.debug("Oracle sessionless transaction cleanup failed", exc_info=True)
                if exc_val is not None:
                    exc_val.add_note(f"Oracle sessionless transaction cleanup failed: {cleanup_error}")
        return False


class OracleAsyncSessionlessTransactionContext:
    """Asynchronously begin or resume an Oracle 26ai sessionless transaction and suspend on clean exit."""

    __slots__ = ("_defer_round_trip", "_driver", "_resume", "_rollback_on_error", "_timeout", "_transaction_id")

    def __init__(
        self,
        driver: OracleAsyncDriver,
        *,
        transaction_id: str | bytes | None = None,
        timeout: int = 60,
        defer_round_trip: bool = True,
        resume: bool = False,
        rollback_on_error: bool = True,
    ) -> None:
        """Validate sessionless transaction parameters and bind target async driver."""
        raw_resume: object = resume
        raw_rollback: object = rollback_on_error
        if not isinstance(raw_resume, bool) or not isinstance(raw_rollback, bool):
            msg = "resume and rollback_on_error must be bool"
            raise ImproperConfigurationError(msg)
        self._transaction_id = validate_sessionless_transaction_args(
            transaction_id, timeout=timeout, is_resume=resume, defer_round_trip=defer_round_trip
        )
        self._driver = driver
        self._timeout = timeout
        self._defer_round_trip = defer_round_trip
        self._resume = resume
        self._rollback_on_error = rollback_on_error

    async def __aenter__(self) -> bytes:
        """Asynchronously begin a new sessionless transaction or resume a suspended one."""
        if self._resume:
            return await self._driver.resume_sessionless_transaction(
                cast("str | bytes", self._transaction_id),
                timeout=self._timeout,
                defer_round_trip=self._defer_round_trip,
            )
        return await self._driver.begin_sessionless_transaction(
            self._transaction_id,
            timeout=self._timeout,
            defer_round_trip=self._defer_round_trip,
        )

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> Literal[False]:
        """Suspend on clean exit or roll back / suspend when exiting with an error."""
        if self._driver.sessionless_transaction_id is None:
            return False
        if exc_type is None:
            await self._driver.suspend_sessionless_transaction()
        else:
            try:
                if self._rollback_on_error:
                    await self._driver.rollback()
                else:
                    await self._driver.suspend_sessionless_transaction()
            except BaseException as cleanup_error:
                _logger.debug("Oracle sessionless transaction cleanup failed", exc_info=True)
                if exc_val is not None:
                    exc_val.add_note(f"Oracle sessionless transaction cleanup failed: {cleanup_error}")
        return False
