"""Connection, session, and cursor context managers for SQLSpec adapters."""

import inspect
import logging
import threading
import weakref
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.utils.concurrency import shield_cleanup

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.core import StatementConfig

__all__ = (
    "InitializedConnections",
    "_AdapterAsyncSessionContext",
    "_AdapterSyncSessionContext",
    "_DriverAsyncCursorContext",
    "_DriverSyncCursorContext",
    "_reset_connection_async",
    "_reset_connection_sync",
    "_rollback_connection_async",
    "_rollback_connection_sync",
)

_logger = logging.getLogger(__name__)


class InitializedConnections:
    """Track which pooled connections already ran their one-time setup hooks.

    Entries are keyed by object identity. A connection that supports weak references is dropped
    from the table when it is garbage collected, so a later object reusing the same address is
    not mistaken for an initialized connection. Connections that cannot be weakly referenced
    (slotted driver classes and arbitrary hook replacements) stay tracked until ``clear()``.
    """

    __slots__ = ("__weakref__", "_entries", "_lock")

    def __init__(self) -> None:
        self._entries: dict[int, weakref.ReferenceType[Any] | None] = {}
        self._lock = threading.Lock()

    def __contains__(self, conn: object) -> bool:
        """Return True when ``conn`` itself, not a recycled address, was added before."""
        entries = self._entries
        key = id(conn)
        if key not in entries:
            return False
        ref = entries[key]
        return ref is None or ref() is conn

    def __len__(self) -> int:
        """Return the number of tracked connections."""
        return len(self._entries)

    def add(self, conn: object) -> None:
        """Record ``conn`` as initialized using copy-on-write snapshot replacement."""
        key = id(conn)
        tracker_ref = weakref.ref(self)

        def discard(dead: weakref.ReferenceType[Any]) -> None:
            tracker = tracker_ref()
            if tracker is not None:
                tracker._discard(key, dead)

        try:
            ref: weakref.ReferenceType[Any] | None = weakref.ref(conn, discard)
        except TypeError:
            ref = None
        with self._lock:
            updated = dict(self._entries)
            updated[key] = ref
            self._entries = updated

    def clear(self) -> None:
        """Forget every tracked connection."""
        with self._lock:
            self._entries = {}

    def _discard(self, key: int, dead: weakref.ReferenceType[Any]) -> None:
        with self._lock:
            current = self._entries
            if current.get(key) is dead:
                updated = dict(current)
                del updated[key]
                self._entries = updated


class _AdapterSyncConnectionContext[ConnectionT]:
    """Default synchronous connection context manager for `SyncAdapterConfig`."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_kwargs",
        "_tenant_lease",
    )

    _engine_label: ClassVar[str] = "Adapter"
    _run_on_connection_create: ClassVar[bool] = True

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        """Store configuration and forwarded connection arguments."""
        self._config = config
        self._args = args
        self._kwargs = kwargs
        self._acquired_pool: Any = None
        self._conn_ctx: Any = None
        self._connection: Any = None
        self._created_unshared: bool = False
        self._tenant_lease: Any = None

    def __enter__(self) -> ConnectionT:
        """Acquire a native connection or tenant lease and run initialization hooks."""
        lease = self._config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = self._config.connection_instance is not None
            pool = self._config.provide_pool()
            get_conn = getattr(pool, "get_connection", None)
            lease_fn = getattr(pool, "lease", None)
            acquire_fn = getattr(pool, "acquire", None)
            release_fn = getattr(pool, "release", None)
            if callable(get_conn):
                conn_ctx: Any = get_conn()
                raw_conn = conn_ctx.__enter__()
                self._conn_ctx = conn_ctx
            elif callable(lease_fn):
                conn_ctx = lease_fn()
                raw_conn = conn_ctx.__enter__()
                self._conn_ctx = conn_ctx
            elif callable(acquire_fn) and callable(release_fn):
                self._acquired_pool = pool
                raw_conn = acquire_fn()
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not self._config.share_pool
        self._connection = self._unwrap_connection(raw_conn)
        try:
            self._connection = self._on_acquire(self._connection)
            return cast("ConnectionT", self._connection)
        except BaseException as exc:
            self._cleanup_enter_failure(exc)
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                try:
                    self._rollback_conn(conn)
                except BaseException as rb_exc:
                    _logger.debug("%s connection rollback failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rb_exc, f"{self._engine_label} connection rollback failed"
                    )
                if self._should_reset(reset_on_release):
                    try:
                        self._reset_conn(conn)
                    except BaseException as reset_exc:
                        _logger.debug("%s session reset failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, reset_exc, f"{self._engine_label} session reset failed"
                        )
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                try:
                    self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                except BaseException as rel_exc:
                    _logger.debug("%s tenant lease release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} tenant lease release failed"
                    )
            elif self._conn_ctx is not None:
                try:
                    suppressed = cast("bool | None", self._conn_ctx.__exit__(rel_type, rel_val, rel_tb))
                except BaseException as ctx_exc:
                    _logger.debug("%s connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, ctx_exc, f"{self._engine_label} connection release failed"
                    )
            elif self._acquired_pool is not None and conn is not None:
                try:
                    self._acquired_pool.release(conn)
                except BaseException as pool_exc:
                    _logger.debug("%s pool connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, pool_exc, f"{self._engine_label} pool connection release failed"
                    )
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""

    def _on_acquire(self, conn: Any) -> Any:
        """Run per-acquisition and one-time connection initialization hooks."""
        if not self._run_on_connection_create:
            return conn
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        if initialized is None or conn not in initialized:
            self._on_first_acquire(conn)
            hook = self._config.driver_features.get("on_connection_create")
            if callable(hook):
                replacement = hook(conn)
                if replacement is not None:
                    conn = replacement
            if initialized is not None:
                initialized.add(conn)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        """Return whether release rollback/reset cleanup should execute."""
        return exc_type is not None or reset_on_release

    def _should_reset(self, reset_on_release: bool) -> bool:
        """Return whether session reset should execute during release cleanup."""
        return reset_on_release

    def _rollback_conn(self, conn: Any) -> None:
        """Roll back any open transaction on `conn`."""
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def _reset_conn(self, conn: Any) -> None:
        """Reset session state on `conn` prior to returning it to the pool."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            reset_fn()

    def _cleanup_enter_failure(self, exc: BaseException) -> None:
        """Release any partially acquired connection when `__enter__` fails."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            self.__exit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            _logger.debug("%s connection enter cleanup failed", self._engine_label, exc_info=True)
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except BaseException as close_exc:
                    _logger.debug("%s connection close failed", self._engine_label, exc_info=True)
                    if close_exc is not exc:
                        exc.add_note(f"{self._engine_label} connection close failed: {close_exc!r}")
            if self._config.connection_instance is conn:
                self._config.connection_instance = None


class _AdapterSyncSessionContext[DriverT]:
    """Default synchronous session context manager creating a fresh driver per session entry."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_driver",
        "_fused",
        "_kwargs",
        "_raw_conn_ctx",
        "_statement_config",
        "_tenant_lease",
    )

    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = _AdapterSyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterSyncConnectionContext[Any] | None = None
        self._raw_conn_ctx: Any = None
        self._acquired_pool: Any = None
        self._tenant_lease: Any = None
        self._created_unshared: bool = False
        self._fused: bool = False
        self._connection: Any = None
        self._driver: Any = None

    def __enter__(self) -> DriverT:
        """Acquire a leased connection and instantiate a fresh prepared driver."""
        config = self._config
        conn_ctx_cls = self._connection_context_type
        if (
            conn_ctx_cls.__enter__ is _AdapterSyncConnectionContext.__enter__
            and conn_ctx_cls.__exit__ is _AdapterSyncConnectionContext.__exit__
        ):
            self._fused = True
            self._connection = self._enter_fused_connection(config, conn_ctx_cls)
        else:
            self._fused = False
            conn_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
            self._connection = conn_ctx.__enter__()
            self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else config.statement_config
            driver = config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=config.driver_features,
                shared_pool=config._pool_is_shared,
            )
            self._driver = driver
            self._driver = config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            try:
                self.__exit__(type(exc), exc, exc.__traceback__)
            except BaseException as cleanup_exc:
                _logger.debug("%s session enter cleanup failed", self._engine_label, exc_info=True)
                if cleanup_exc is not exc:
                    exc.add_note(f"{self._engine_label} session enter cleanup failed: {cleanup_exc!r}")
            raise

    def _enter_fused_connection(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterSyncConnectionContext[Any]],
    ) -> Any:
        """Acquire and initialize a connection directly without allocating a nested connection context."""
        lease = config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = config.connection_instance is not None
            pool = config.provide_pool()
            mode = _resolve_pool_mode(config, pool)
            if mode == 1:
                raw_ctx: Any = pool.get_connection()
                raw_conn = raw_ctx.__enter__()
                self._raw_conn_ctx = raw_ctx
            elif mode == 2:
                raw_ctx = pool.lease()
                raw_conn = raw_ctx.__enter__()
                self._raw_conn_ctx = raw_ctx
            elif mode == 3:
                self._acquired_pool = pool
                raw_conn = pool.acquire()
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not config.share_pool

        if conn_ctx_cls._unwrap_connection is not _AdapterSyncConnectionContext._unwrap_connection:
            conn = conn_ctx_cls(config, *self._args, **self._kwargs)._unwrap_connection(raw_conn)
        else:
            conn = raw_conn
        self._connection = conn
        try:
            if conn_ctx_cls._on_acquire is not _AdapterSyncConnectionContext._on_acquire:
                conn = conn_ctx_cls(config, *self._args, **self._kwargs)._on_acquire(conn)
            elif conn_ctx_cls._run_on_connection_create:
                initialized: InitializedConnections | None = getattr(config, "_initialized_conns", None)
                if initialized is None or conn not in initialized:
                    if conn_ctx_cls._on_first_acquire is not _AdapterSyncConnectionContext._on_first_acquire:
                        conn_ctx_cls(config, *self._args, **self._kwargs)._on_first_acquire(conn)
                    hook = _get_on_connection_create(config)
                    if callable(hook):
                        replacement = hook(conn)
                        if replacement is not None:
                            conn = replacement
                    if initialized is not None:
                        initialized.add(conn)
            self._connection = conn
        except BaseException as exc:
            self._cleanup_fused_enter_failure(config, conn_ctx_cls, exc)
            raise
        else:
            return conn

    def _cleanup_fused_enter_failure(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterSyncConnectionContext[Any]],
        exc: BaseException,
    ) -> None:
        """Release a partially acquired fused connection when enter hooks fail."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            self._exit_fused_connection(config, conn_ctx_cls, type(exc), exc, exc.__traceback__, exc)
        except BaseException as cleanup_exc:
            _logger.debug("%s connection enter cleanup failed", self._engine_label, exc_info=True)
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                try:
                    close_fn()
                except BaseException as close_exc:
                    _logger.debug("%s connection close failed", self._engine_label, exc_info=True)
                    if close_exc is not exc:
                        exc.add_note(f"{self._engine_label} connection close failed: {close_exc!r}")
            if config.connection_instance is conn:
                config.connection_instance = None

    def _exit_fused_connection(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterSyncConnectionContext[Any]],
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
        primary_exc: BaseException | None,
    ) -> tuple[BaseException | None, bool | None]:
        """Run connection cleanup and release for a fused session context."""
        conn = self._connection
        reset_on_release = _get_reset_on_release(config)
        suppressed: bool | None = None
        try:
            if conn is not None:
                if conn_ctx_cls._needs_cleanup is _AdapterSyncConnectionContext._needs_cleanup:
                    needs_cleanup = exc_type is not None or reset_on_release
                else:
                    needs_cleanup = conn_ctx_cls(config, *self._args, **self._kwargs)._needs_cleanup(
                        exc_type, reset_on_release
                    )
                if needs_cleanup:
                    temp_ctx: _AdapterSyncConnectionContext[Any] | None = None
                    try:
                        if conn_ctx_cls._rollback_conn is _AdapterSyncConnectionContext._rollback_conn:
                            _inline_rollback_sync(conn)
                        else:
                            temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                            temp_ctx._rollback_conn(conn)
                    except BaseException as rb_exc:
                        _logger.debug("%s connection rollback failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} connection rollback failed"
                        )
                    if conn_ctx_cls._should_reset is _AdapterSyncConnectionContext._should_reset:
                        should_reset = reset_on_release
                    else:
                        if temp_ctx is None:
                            temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                        should_reset = temp_ctx._should_reset(reset_on_release)
                    if should_reset:
                        try:
                            if conn_ctx_cls._reset_conn is _AdapterSyncConnectionContext._reset_conn:
                                _inline_reset_sync(conn)
                            else:
                                if temp_ctx is None:
                                    temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                                temp_ctx._reset_conn(conn)
                        except BaseException as reset_exc:
                            _logger.debug("%s session reset failed", self._engine_label, exc_info=True)
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} session reset failed"
                            )
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                try:
                    self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                except BaseException as rel_exc:
                    _logger.debug("%s tenant lease release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} tenant lease release failed"
                    )
            elif self._raw_conn_ctx is not None:
                try:
                    suppressed = cast("bool | None", self._raw_conn_ctx.__exit__(rel_type, rel_val, rel_tb))
                except BaseException as ctx_exc:
                    _logger.debug("%s connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, ctx_exc, f"{self._engine_label} connection release failed"
                    )
            elif self._acquired_pool is not None and conn is not None:
                try:
                    self._acquired_pool.release(conn)
                except BaseException as pool_exc:
                    _logger.debug("%s pool connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, pool_exc, f"{self._engine_label} pool connection release failed"
                    )
        finally:
            self._acquired_pool = None
            self._raw_conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        return primary_exc, suppressed

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        config = self._config
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None and getattr(driver, "_open_streams", _MISSING) is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    try:
                        close_streams_fn(error=exc_type is not None)
                    except BaseException as close_exc:
                        _logger.debug("%s stream close failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, close_exc, f"{self._engine_label} stream close failed"
                        )
            reset_on_release = _get_reset_on_release(config)
            if self._fused:
                pooled_state = bool(
                    config.share_pool
                    or self._tenant_lease is not None
                    or self._raw_conn_ctx is not None
                    or self._acquired_pool is not None
                )
            else:
                pooled_state = bool(
                    config.share_pool
                    or (
                        conn_ctx is not None
                        and (
                            conn_ctx._tenant_lease is not None
                            or conn_ctx._conn_ctx is not None
                            or conn_ctx._acquired_pool is not None
                        )
                    )
                )
            if (
                driver is not None
                and self._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
                and self._driver_in_transaction(driver)
            ):
                try:
                    driver.rollback()
                except BaseException as rb_exc:
                    _logger.debug("%s session rollback failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rb_exc, f"{self._engine_label} session rollback failed"
                    )
            if self._fused:
                rel_type = type(primary_exc) if primary_exc is not None else exc_type
                rel_val = primary_exc if primary_exc is not None else exc_val
                rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                primary_exc, suppressed = self._exit_fused_connection(
                    config, self._connection_context_type, rel_type, rel_val, rel_tb, primary_exc
                )
            elif conn_ctx is not None:
                rel_type = type(primary_exc) if primary_exc is not None else exc_type
                rel_val = primary_exc if primary_exc is not None else exc_val
                rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                try:
                    suppressed = conn_ctx.__exit__(rel_type, rel_val, rel_tb)
                except BaseException as rel_exc:
                    _logger.debug("%s connection context exit failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} connection context exit failed"
                    )
        finally:
            self._connection = None
            self._conn_ctx = None
            self._driver = None
            self._fused = False
            if driver is not None:
                mark_closed_fn = getattr(driver, "_mark_closed", None)
                if callable(mark_closed_fn):
                    mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed

    def _driver_in_transaction(self, driver: Any) -> bool:
        """Return whether `driver` currently holds an uncommitted transaction."""
        in_tx_fn = getattr(driver, "_connection_in_transaction", None)
        return bool(in_tx_fn()) if callable(in_tx_fn) else bool(getattr(driver, "in_transaction", False))

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        """Return whether uncommitted driver transactions should roll back on session exit."""
        return exc_type is not None or primary_exc is not None or pooled_state or reset_on_release


class _AdapterAsyncConnectionContext[ConnectionT]:
    """Default asynchronous connection context manager for `AsyncAdapterConfig`."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_kwargs",
        "_tenant_lease",
    )

    _engine_label: ClassVar[str] = "Adapter"
    _run_on_connection_create: ClassVar[bool] = True

    def __init__(self, config: Any, *args: Any, **kwargs: Any) -> None:
        """Store configuration and forwarded connection arguments."""
        self._config = config
        self._args = args
        self._kwargs = kwargs
        self._acquired_pool: Any = None
        self._conn_ctx: Any = None
        self._connection: Any = None
        self._created_unshared: bool = False
        self._tenant_lease: Any = None

    async def __aenter__(self) -> ConnectionT:
        """Asynchronously acquire a native connection or tenant lease and run initialization hooks."""
        lease = self._config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = await lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = self._config.connection_instance is not None
            pool = await self._config.provide_pool()
            get_conn = getattr(pool, "get_connection", None)
            lease_fn = getattr(pool, "lease", None)
            acquire_fn = getattr(pool, "acquire", None)
            release_fn = getattr(pool, "release", None)
            if callable(get_conn):
                conn_ctx: Any = get_conn()
                raw_conn = await conn_ctx.__aenter__()
                self._conn_ctx = conn_ctx
            elif callable(lease_fn):
                conn_ctx = lease_fn()
                raw_conn = await conn_ctx.__aenter__()
                self._conn_ctx = conn_ctx
            elif callable(acquire_fn) and callable(release_fn):
                self._acquired_pool = pool
                conn_res = acquire_fn()
                raw_conn = await conn_res if inspect.isawaitable(conn_res) else conn_res
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not self._config.share_pool
        self._connection = self._unwrap_connection(raw_conn)
        try:
            self._connection = await self._on_acquire(self._connection)
            return cast("ConnectionT", self._connection)
        except BaseException as exc:
            await self._cleanup_aenter_failure(exc)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                try:
                    await self._rollback_conn(conn)
                except BaseException as rb_exc:
                    _logger.debug("%s async connection rollback failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rb_exc, f"{self._engine_label} async connection rollback failed"
                    )
                if self._should_reset(reset_on_release):
                    try:
                        await self._reset_conn(conn)
                    except BaseException as reset_exc:
                        _logger.debug("%s async session reset failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, reset_exc, f"{self._engine_label} async session reset failed"
                        )
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                try:
                    await shield_cleanup(self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb))
                except BaseException as rel_exc:
                    _logger.debug("%s async tenant lease release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} async tenant lease release failed"
                    )
            elif self._conn_ctx is not None:
                try:
                    suppressed = cast(
                        "bool | None",
                        await shield_cleanup(self._conn_ctx.__aexit__(rel_type, rel_val, rel_tb)),
                    )
                except BaseException as ctx_exc:
                    _logger.debug("%s async connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, ctx_exc, f"{self._engine_label} async connection release failed"
                    )
            elif self._acquired_pool is not None and conn is not None:
                try:
                    rel_res = self._acquired_pool.release(conn)
                    if inspect.isawaitable(rel_res):
                        await shield_cleanup(rel_res)
                except BaseException as pool_exc:
                    _logger.debug("%s async pool connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, pool_exc, f"{self._engine_label} async pool connection release failed"
                    )
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    async def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""

    async def _on_acquire(self, conn: Any) -> Any:
        """Run per-acquisition and one-time connection initialization hooks."""
        if not self._run_on_connection_create:
            return conn
        initialized: InitializedConnections | None = getattr(self._config, "_initialized_conns", None)
        if initialized is None or conn not in initialized:
            await self._on_first_acquire(conn)
            hook = self._config.driver_features.get("on_connection_create")
            if callable(hook):
                hook_res: Any = hook(conn)
                if inspect.isawaitable(hook_res):
                    hook_res = await hook_res
                if hook_res is not None:
                    conn = hook_res
            if initialized is not None:
                initialized.add(conn)
        return conn

    def _needs_cleanup(self, exc_type: type[BaseException] | None, reset_on_release: bool) -> bool:
        """Return whether release rollback/reset cleanup should execute."""
        return exc_type is not None or reset_on_release

    def _should_reset(self, reset_on_release: bool) -> bool:
        """Return whether session reset should execute during release cleanup."""
        return reset_on_release

    async def _rollback_conn(self, conn: Any) -> None:
        """Roll back any open transaction on `conn` under cancellation shielding."""
        in_tx = getattr(conn, "in_transaction", False)
        if callable(in_tx):
            in_tx = in_tx()
        if not in_tx:
            return
        rollback_fn = getattr(conn, "rollback", None)
        if callable(rollback_fn):
            res = rollback_fn()
            if inspect.isawaitable(res):
                await shield_cleanup(res)

    async def _reset_conn(self, conn: Any) -> None:
        """Reset session state on `conn` under cancellation shielding."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            res = reset_fn()
            if inspect.isawaitable(res):
                await shield_cleanup(res)

    async def _cleanup_aenter_failure(self, exc: BaseException) -> None:
        """Release any partially acquired connection when `__aenter__` fails."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            await self.__aexit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            _logger.debug("%s async connection enter cleanup failed", self._engine_label, exc_info=True)
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} async connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                try:
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await shield_cleanup(res)
                except BaseException as close_exc:
                    _logger.debug("%s async connection close failed", self._engine_label, exc_info=True)
                    if close_exc is not exc:
                        exc.add_note(f"{self._engine_label} async connection close failed: {close_exc!r}")
            if self._config.connection_instance is conn:
                self._config.connection_instance = None


class _AdapterAsyncSessionContext[DriverT]:
    """Default asynchronous session context manager creating a fresh driver per session entry."""

    __slots__ = (
        "_acquired_pool",
        "_args",
        "_config",
        "_conn_ctx",
        "_connection",
        "_created_unshared",
        "_driver",
        "_fused",
        "_kwargs",
        "_raw_conn_ctx",
        "_statement_config",
        "_tenant_lease",
    )

    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = _AdapterAsyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: "StatementConfig | None" = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterAsyncConnectionContext[Any] | None = None
        self._raw_conn_ctx: Any = None
        self._acquired_pool: Any = None
        self._tenant_lease: Any = None
        self._created_unshared: bool = False
        self._fused: bool = False
        self._connection: Any = None
        self._driver: Any = None

    async def __aenter__(self) -> DriverT:
        """Asynchronously acquire a leased connection and instantiate a fresh prepared driver."""
        config = self._config
        conn_ctx_cls = self._connection_context_type
        if (
            conn_ctx_cls.__aenter__ is _AdapterAsyncConnectionContext.__aenter__
            and conn_ctx_cls.__aexit__ is _AdapterAsyncConnectionContext.__aexit__
        ):
            self._fused = True
            self._connection = await self._aenter_fused_connection(config, conn_ctx_cls)
        else:
            self._fused = False
            conn_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
            self._connection = await conn_ctx.__aenter__()
            self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else config.statement_config
            driver = config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=config.driver_features,
                shared_pool=config._pool_is_shared,
            )
            self._driver = driver
            self._driver = config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            try:
                await self.__aexit__(type(exc), exc, exc.__traceback__)
            except BaseException as cleanup_exc:
                _logger.debug("%s async session enter cleanup failed", self._engine_label, exc_info=True)
                if cleanup_exc is not exc:
                    exc.add_note(f"{self._engine_label} async session enter cleanup failed: {cleanup_exc!r}")
            raise

    async def _aenter_fused_connection(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterAsyncConnectionContext[Any]],
    ) -> Any:
        """Asynchronously acquire and initialize a connection without allocating a nested connection context."""
        lease = config._create_tenant_lease()
        if lease is not None:
            self._tenant_lease = lease
            try:
                raw_conn = await lease.acquire()
            except BaseException:
                self._tenant_lease = None
                raise
        else:
            had_instance = config.connection_instance is not None
            pool = await config.provide_pool()
            mode = _resolve_pool_mode(config, pool)
            if mode == 1:
                raw_ctx: Any = pool.get_connection()
                raw_conn = await raw_ctx.__aenter__()
                self._raw_conn_ctx = raw_ctx
            elif mode == 2:
                raw_ctx = pool.lease()
                raw_conn = await raw_ctx.__aenter__()
                self._raw_conn_ctx = raw_ctx
            elif mode == 3:
                self._acquired_pool = pool
                conn_res = pool.acquire()
                raw_conn = await conn_res if inspect.isawaitable(conn_res) else conn_res
            else:
                raw_conn = pool
                self._created_unshared = not had_instance and not config.share_pool

        if conn_ctx_cls._unwrap_connection is not _AdapterAsyncConnectionContext._unwrap_connection:
            conn = conn_ctx_cls(config, *self._args, **self._kwargs)._unwrap_connection(raw_conn)
        else:
            conn = raw_conn
        self._connection = conn
        try:
            if conn_ctx_cls._on_acquire is not _AdapterAsyncConnectionContext._on_acquire:
                conn = await conn_ctx_cls(config, *self._args, **self._kwargs)._on_acquire(conn)
            elif conn_ctx_cls._run_on_connection_create:
                initialized: InitializedConnections | None = getattr(config, "_initialized_conns", None)
                if initialized is None or conn not in initialized:
                    if conn_ctx_cls._on_first_acquire is not _AdapterAsyncConnectionContext._on_first_acquire:
                        await conn_ctx_cls(config, *self._args, **self._kwargs)._on_first_acquire(conn)
                    hook = _get_on_connection_create(config)
                    if callable(hook):
                        hook_res: Any = hook(conn)
                        if inspect.isawaitable(hook_res):
                            hook_res = await hook_res
                        if hook_res is not None:
                            conn = hook_res
                    if initialized is not None:
                        initialized.add(conn)
            self._connection = conn
        except BaseException as exc:
            await self._cleanup_fused_aenter_failure(config, conn_ctx_cls, exc)
            raise
        else:
            return conn

    async def _cleanup_fused_aenter_failure(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterAsyncConnectionContext[Any]],
        exc: BaseException,
    ) -> None:
        """Release a partially acquired fused async connection when enter hooks fail."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            await self._aexit_fused_connection(config, conn_ctx_cls, type(exc), exc, exc.__traceback__, exc)
        except BaseException as cleanup_exc:
            _logger.debug("%s async connection enter cleanup failed", self._engine_label, exc_info=True)
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} async connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                try:
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await shield_cleanup(res)
                except BaseException as close_exc:
                    _logger.debug("%s async connection close failed", self._engine_label, exc_info=True)
                    if close_exc is not exc:
                        exc.add_note(f"{self._engine_label} async connection close failed: {close_exc!r}")
            if config.connection_instance is conn:
                config.connection_instance = None

    async def _aexit_fused_connection(
        self,
        config: Any,
        conn_ctx_cls: type[_AdapterAsyncConnectionContext[Any]],
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
        primary_exc: BaseException | None,
    ) -> tuple[BaseException | None, bool | None]:
        """Run async connection cleanup and release for a fused session context."""
        conn = self._connection
        reset_on_release = _get_reset_on_release(config)
        suppressed: bool | None = None
        try:
            if conn is not None:
                if conn_ctx_cls._needs_cleanup is _AdapterAsyncConnectionContext._needs_cleanup:
                    needs_cleanup = exc_type is not None or reset_on_release
                else:
                    needs_cleanup = conn_ctx_cls(config, *self._args, **self._kwargs)._needs_cleanup(
                        exc_type, reset_on_release
                    )
                if needs_cleanup:
                    temp_ctx: _AdapterAsyncConnectionContext[Any] | None = None
                    try:
                        if conn_ctx_cls._rollback_conn is _AdapterAsyncConnectionContext._rollback_conn:
                            await _inline_rollback_async(conn)
                        else:
                            temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                            await temp_ctx._rollback_conn(conn)
                    except BaseException as rb_exc:
                        _logger.debug("%s async connection rollback failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} async connection rollback failed"
                        )
                    if conn_ctx_cls._should_reset is _AdapterAsyncConnectionContext._should_reset:
                        should_reset = reset_on_release
                    else:
                        if temp_ctx is None:
                            temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                        should_reset = temp_ctx._should_reset(reset_on_release)
                    if should_reset:
                        try:
                            if conn_ctx_cls._reset_conn is _AdapterAsyncConnectionContext._reset_conn:
                                await _inline_reset_async(conn)
                            else:
                                if temp_ctx is None:
                                    temp_ctx = conn_ctx_cls(config, *self._args, **self._kwargs)
                                await temp_ctx._reset_conn(conn)
                        except BaseException as reset_exc:
                            _logger.debug("%s async session reset failed", self._engine_label, exc_info=True)
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} async session reset failed"
                            )
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                try:
                    await shield_cleanup(self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb))
                except BaseException as rel_exc:
                    _logger.debug("%s async tenant lease release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} async tenant lease release failed"
                    )
            elif self._raw_conn_ctx is not None:
                try:
                    suppressed = cast(
                        "bool | None",
                        await shield_cleanup(self._raw_conn_ctx.__aexit__(rel_type, rel_val, rel_tb)),
                    )
                except BaseException as ctx_exc:
                    _logger.debug("%s async connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, ctx_exc, f"{self._engine_label} async connection release failed"
                    )
            elif self._acquired_pool is not None and conn is not None:
                try:
                    rel_res = self._acquired_pool.release(conn)
                    if inspect.isawaitable(rel_res):
                        await shield_cleanup(rel_res)
                except BaseException as pool_exc:
                    _logger.debug("%s async pool connection release failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, pool_exc, f"{self._engine_label} async pool connection release failed"
                    )
        finally:
            self._acquired_pool = None
            self._raw_conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        return primary_exc, suppressed

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        config = self._config
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None and getattr(driver, "_open_streams", _MISSING) is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    try:
                        res = close_streams_fn(error=exc_type is not None)
                        if inspect.isawaitable(res):
                            await res
                    except BaseException as close_exc:
                        _logger.debug("%s async stream close failed", self._engine_label, exc_info=True)
                        primary_exc = _record_exit_exception(
                            primary_exc, close_exc, f"{self._engine_label} async stream close failed"
                        )
            reset_on_release = _get_reset_on_release(config)
            if self._fused:
                pooled_state = bool(
                    config.share_pool
                    or self._tenant_lease is not None
                    or self._raw_conn_ctx is not None
                    or self._acquired_pool is not None
                )
            else:
                pooled_state = bool(
                    config.share_pool
                    or (
                        conn_ctx is not None
                        and (
                            conn_ctx._tenant_lease is not None
                            or conn_ctx._conn_ctx is not None
                            or conn_ctx._acquired_pool is not None
                        )
                    )
                )
            if (
                driver is not None
                and self._needs_tx_rollback(exc_type, primary_exc, pooled_state, reset_on_release)
                and self._driver_in_transaction(driver)
            ):
                try:
                    res = driver.rollback()
                    if inspect.isawaitable(res):
                        await shield_cleanup(res)
                except BaseException as rb_exc:
                    _logger.debug("%s async session rollback failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rb_exc, f"{self._engine_label} async session rollback failed"
                    )
            if self._fused:
                rel_type = type(primary_exc) if primary_exc is not None else exc_type
                rel_val = primary_exc if primary_exc is not None else exc_val
                rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                primary_exc, suppressed = await self._aexit_fused_connection(
                    config, self._connection_context_type, rel_type, rel_val, rel_tb, primary_exc
                )
            elif conn_ctx is not None:
                rel_type = type(primary_exc) if primary_exc is not None else exc_type
                rel_val = primary_exc if primary_exc is not None else exc_val
                rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                try:
                    suppressed = await conn_ctx.__aexit__(rel_type, rel_val, rel_tb)
                except BaseException as rel_exc:
                    _logger.debug("%s async connection context exit failed", self._engine_label, exc_info=True)
                    primary_exc = _record_exit_exception(
                        primary_exc, rel_exc, f"{self._engine_label} async connection context exit failed"
                    )
        finally:
            self._connection = None
            self._conn_ctx = None
            self._driver = None
            self._fused = False
            if driver is not None:
                mark_closed_fn = getattr(driver, "_mark_closed", None)
                if callable(mark_closed_fn):
                    mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed

    def _driver_in_transaction(self, driver: Any) -> bool:
        """Return whether `driver` currently holds an uncommitted transaction."""
        in_tx_fn = getattr(driver, "_connection_in_transaction", None)
        return bool(in_tx_fn()) if callable(in_tx_fn) else bool(getattr(driver, "in_transaction", False))

    def _needs_tx_rollback(
        self,
        exc_type: type[BaseException] | None,
        primary_exc: BaseException | None,
        pooled_state: bool,
        reset_on_release: bool,
    ) -> bool:
        """Return whether uncommitted driver transactions should roll back on session exit."""
        return exc_type is not None or primary_exc is not None or pooled_state or reset_on_release


class _DriverSyncCursorContext(AbstractContextManager[Any]):
    """Context manager opening one native cursor on a driver and closing it on exit."""

    __slots__ = ("_cursor", "_driver")

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._cursor: Any = None

    def __enter__(self) -> Any:
        self._cursor = self._driver.cursor()
        return self._cursor

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            cursor.close()


class _DriverAsyncCursorContext:
    """Async context manager opening one native async cursor on a driver and closing it on exit."""

    __slots__ = ("_cursor", "_driver")

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self._cursor: Any = None

    async def __aenter__(self) -> Any:
        self._cursor = self._driver.cursor()
        return self._cursor

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: "TracebackType | None",
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            await cursor.close()


_MISSING: Any = object()


def _resolve_pool_mode(config: Any, pool: Any) -> int:
    """Resolve pool acquisition mode using the config's cached dispatch helper when available."""
    resolver = getattr(config, "_resolve_pool_dispatch_mode", None)
    if callable(resolver):
        return cast("int", resolver(pool))
    if callable(getattr(pool, "get_connection", None)):
        return 1
    if callable(getattr(pool, "lease", None)):
        return 2
    if callable(getattr(pool, "acquire", None)) and callable(getattr(pool, "release", None)):
        return 3
    return 4


def _get_reset_on_release(config: Any) -> bool:
    """Return cached ``reset_session_on_release`` flag or read it from ``driver_features``."""
    cached = getattr(config, "_reset_session_on_release", _MISSING)
    if cached is not _MISSING:
        return bool(cached)
    return bool(config.driver_features.get("reset_session_on_release"))


def _get_on_connection_create(config: Any) -> Any:
    """Return cached ``on_connection_create`` hook or read it from ``driver_features``."""
    cached = getattr(config, "_on_connection_create", _MISSING)
    if cached is not _MISSING:
        return cached
    return config.driver_features.get("on_connection_create")


def _inline_rollback_sync(conn: Any) -> None:
    """Roll back any active synchronous transaction on ``conn``."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        rollback_fn()


def _inline_reset_sync(conn: Any) -> None:
    """Reset synchronous session state on ``conn``."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        reset_fn()


async def _inline_rollback_async(conn: Any) -> None:
    """Roll back any active asynchronous transaction on ``conn`` under cancellation shielding."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        res = rollback_fn()
        if inspect.isawaitable(res):
            await shield_cleanup(res)


async def _inline_reset_async(conn: Any) -> None:
    """Reset asynchronous session state on ``conn`` under cancellation shielding."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        res = reset_fn()
        if inspect.isawaitable(res):
            await shield_cleanup(res)


def _record_exit_exception(primary: BaseException | None, secondary: BaseException, label: str) -> BaseException:
    """Promote `secondary` or chain it onto `primary` via `add_note`."""
    if primary is None:
        secondary.add_note(label)
        return secondary
    primary.add_note(f"{label}: {secondary!r}")
    return primary


def _is_unopened_native_driver(conn: Any, *, check_closed: bool = False) -> bool:
    """Return whether `conn` is an unopened (or optionally closed) lazy native driver."""
    return getattr(conn, "_client", _MISSING) is None or (check_closed and bool(getattr(conn, "closed", False)))


def _rollback_connection_sync(
    conn: Any,
    *,
    rollback_sql: str = "ROLLBACK",
    check_closed: bool = False,
) -> None:
    """Roll back any active synchronous transaction on `conn`."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        rollback_fn()
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        execute_fn(rollback_sql)


def _reset_connection_sync(
    conn: Any,
    statement: str,
    *,
    check_closed: bool = False,
) -> None:
    """Reset session state synchronously via driver reset hook or `statement`."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        reset_fn()
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        execute_fn(statement)


async def _rollback_connection_async(
    conn: Any,
    *,
    rollback_sql: str = "ROLLBACK",
    check_closed: bool = False,
) -> None:
    """Roll back any active asynchronous transaction on `conn` under cancellation shielding."""
    in_tx = getattr(conn, "in_transaction", False)
    if callable(in_tx):
        in_tx = in_tx()
    if not in_tx:
        return
    rollback_fn = getattr(conn, "rollback", None)
    if callable(rollback_fn):
        res = rollback_fn()
        if inspect.isawaitable(res):
            await shield_cleanup(res)
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        res = execute_fn(rollback_sql)
        if inspect.isawaitable(res):
            await shield_cleanup(res)


async def _reset_connection_async(
    conn: Any,
    statement: str,
    *,
    check_closed: bool = False,
) -> None:
    """Reset session state asynchronously via driver reset hook or `statement` under cancellation shielding."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        res = reset_fn()
        if inspect.isawaitable(res):
            await shield_cleanup(res)
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        res = execute_fn(statement)
        if inspect.isawaitable(res):
            await shield_cleanup(res)
