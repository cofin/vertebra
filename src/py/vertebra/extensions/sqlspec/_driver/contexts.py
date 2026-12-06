"""Connection, session, and cursor context managers for SQLSpec adapters."""

from __future__ import annotations

import contextlib
import inspect
import threading
import weakref
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, ClassVar, cast

from anyio import CancelScope

if TYPE_CHECKING:
    from types import TracebackType

    from sqlspec.core import StatementConfig

__all__ = ("InitializedConnections",)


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
        self._lock = threading.RLock()

    def __contains__(self, conn: object) -> bool:
        """Return True when ``conn`` itself, not a recycled address, was added before."""
        key = id(conn)
        with self._lock:
            if key not in self._entries:
                return False
            ref = self._entries[key]
        return ref is None or ref() is conn

    def __len__(self) -> int:
        """Return the number of tracked connections."""
        with self._lock:
            return len(self._entries)

    def add(self, conn: object) -> None:
        """Record ``conn`` as initialized."""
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
            self._entries[key] = ref

    def clear(self) -> None:
        """Forget every tracked connection."""
        with self._lock:
            self._entries.clear()

    def _discard(self, key: int, dead: weakref.ReferenceType[Any]) -> None:
        with self._lock:
            if self._entries.get(key) is dead:
                del self._entries[key]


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
    _strict_cleanup: ClassVar[bool] = False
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

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""
        _ = conn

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
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                with contextlib.suppress(Exception):
                    close_fn()
            if self._config.connection_instance is conn:
                self._config.connection_instance = None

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
            if self._strict_cleanup:
                self._cleanup_enter_failure(exc)
            else:
                self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                if self._strict_cleanup:
                    try:
                        self._rollback_conn(conn)
                    except BaseException as rb_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} connection rollback failed"
                        )
                    if self._should_reset(reset_on_release):
                        try:
                            self._reset_conn(conn)
                        except BaseException as reset_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} session reset failed"
                            )
                else:
                    with contextlib.suppress(Exception):
                        self._rollback_conn(conn)
                    if self._should_reset(reset_on_release):
                        with contextlib.suppress(Exception):
                            self._reset_conn(conn)
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                if self._strict_cleanup:
                    try:
                        self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                    except BaseException as rel_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rel_exc, f"{self._engine_label} tenant lease release failed"
                        )
                else:
                    self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
            elif self._conn_ctx is not None:
                if self._strict_cleanup:
                    try:
                        suppressed = cast("bool | None", self._conn_ctx.__exit__(rel_type, rel_val, rel_tb))
                    except BaseException as ctx_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, ctx_exc, f"{self._engine_label} connection release failed"
                        )
                else:
                    suppressed = cast("bool | None", self._conn_ctx.__exit__(rel_type, rel_val, rel_tb))
            elif self._acquired_pool is not None and conn is not None:
                self._acquired_pool.release(conn)
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterSyncSessionContext[DriverT]:
    """Default synchronous session context manager creating a fresh driver per session entry."""

    __slots__ = ("_args", "_config", "_conn_ctx", "_connection", "_driver", "_kwargs", "_statement_config")

    _connection_context_type: ClassVar[type[_AdapterSyncConnectionContext[Any]]] = _AdapterSyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterSyncConnectionContext[Any] | None = None
        self._connection: Any = None
        self._driver: Any = None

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

    def __enter__(self) -> DriverT:
        """Acquire a leased connection and instantiate a fresh prepared driver."""
        conn_ctx = self._connection_context_type(self._config, *self._args, **self._kwargs)
        self._connection = conn_ctx.__enter__()
        self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else self._config.statement_config
            driver = self._config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=dict(self._config.driver_features),
                shared_pool=self._config._pool_is_shared,
            )
            self._driver = driver
            self._driver = self._config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            if self._strict_cleanup:
                try:
                    self.__exit__(type(exc), exc, exc.__traceback__)
                except BaseException as cleanup_exc:
                    if cleanup_exc is not exc:
                        exc.add_note(f"{self._engine_label} session enter cleanup failed: {cleanup_exc!r}")
            else:
                self.__exit__(type(exc), exc, exc.__traceback__)
            raise

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    if self._strict_cleanup:
                        try:
                            close_streams_fn(error=exc_type is not None)
                        except BaseException as close_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, close_exc, f"{self._engine_label} stream close failed"
                            )
                    else:
                        close_streams_fn(error=exc_type is not None)
        except BaseException as close_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(close_exc), close_exc, close_exc.__traceback__
                primary_exc = close_exc
            raise
        finally:
            try:
                reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
                pooled_state = bool(
                    self._config.share_pool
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
                    if self._strict_cleanup:
                        try:
                            driver.rollback()
                        except BaseException as rb_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rb_exc, f"{self._engine_label} session rollback failed"
                            )
                    else:
                        with contextlib.suppress(Exception):
                            driver.rollback()
                if conn_ctx is not None:
                    rel_type = type(primary_exc) if primary_exc is not None else exc_type
                    rel_val = primary_exc if primary_exc is not None else exc_val
                    rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                    if self._strict_cleanup:
                        try:
                            suppressed = conn_ctx.__exit__(rel_type, rel_val, rel_tb)
                        except BaseException as rel_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rel_exc, f"{self._engine_label} connection context exit failed"
                            )
                    else:
                        suppressed = conn_ctx.__exit__(rel_type, rel_val, rel_tb)
            finally:
                self._connection = None
                self._conn_ctx = None
                self._driver = None
                if driver is not None:
                    mark_closed_fn = getattr(driver, "_mark_closed", None)
                    if callable(mark_closed_fn):
                        mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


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
    _strict_cleanup: ClassVar[bool] = False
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

    def _unwrap_connection(self, raw_conn: Any) -> Any:
        """Adapt or unwrap the acquired connection before running hooks."""
        return raw_conn

    async def _on_first_acquire(self, conn: Any) -> None:
        """Run one-time per-connection setup before `on_connection_create`."""
        _ = conn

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
            with CancelScope(shield=True):
                res = rollback_fn()
                if inspect.isawaitable(res):
                    await res

    async def _reset_conn(self, conn: Any) -> None:
        """Reset session state on `conn` under cancellation shielding."""
        reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
        if callable(reset_fn):
            with CancelScope(shield=True):
                res = reset_fn()
                if inspect.isawaitable(res):
                    await res

    async def _cleanup_aenter_failure(self, exc: BaseException) -> None:
        """Release any partially acquired connection when `__aenter__` fails."""
        conn = self._connection
        created_unshared = self._created_unshared
        try:
            await self.__aexit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            if cleanup_exc is not exc:
                exc.add_note(f"{self._engine_label} async connection enter cleanup failed: {cleanup_exc!r}")
        if created_unshared and conn is not None:
            close_fn = getattr(conn, "close", None)
            if callable(close_fn):
                with CancelScope(shield=True), contextlib.suppress(Exception):
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await res
            if self._config.connection_instance is conn:
                self._config.connection_instance = None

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
            if self._strict_cleanup:
                await self._cleanup_aenter_failure(exc)
            else:
                await self.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Roll back open transactions, optionally reset session state, and release the lease."""
        conn = self._connection
        reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if conn is not None and self._needs_cleanup(exc_type, reset_on_release):
                if self._strict_cleanup:
                    try:
                        await self._rollback_conn(conn)
                    except BaseException as rb_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rb_exc, f"{self._engine_label} async connection rollback failed"
                        )
                    if self._should_reset(reset_on_release):
                        try:
                            await self._reset_conn(conn)
                        except BaseException as reset_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, reset_exc, f"{self._engine_label} async session reset failed"
                            )
                else:
                    with contextlib.suppress(Exception):
                        await self._rollback_conn(conn)
                    if self._should_reset(reset_on_release):
                        with contextlib.suppress(Exception):
                            await self._reset_conn(conn)
            rel_type = type(primary_exc) if primary_exc is not None else exc_type
            rel_val = primary_exc if primary_exc is not None else exc_val
            rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
            if self._tenant_lease is not None:
                if self._strict_cleanup:
                    try:
                        with CancelScope(shield=True):
                            await self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
                    except BaseException as rel_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, rel_exc, f"{self._engine_label} async tenant lease release failed"
                        )
                else:
                    await self._tenant_lease.release(exc_type=rel_type, exc_val=rel_val, exc_tb=rel_tb)
            elif self._conn_ctx is not None:
                if self._strict_cleanup:
                    try:
                        with CancelScope(shield=True):
                            suppressed = cast("bool | None", await self._conn_ctx.__aexit__(rel_type, rel_val, rel_tb))
                    except BaseException as ctx_exc:
                        primary_exc = _record_exit_exception(
                            primary_exc, ctx_exc, f"{self._engine_label} async connection release failed"
                        )
                else:
                    suppressed = cast("bool | None", await self._conn_ctx.__aexit__(rel_type, rel_val, rel_tb))
            elif self._acquired_pool is not None and conn is not None:
                rel_res = self._acquired_pool.release(conn)
                if inspect.isawaitable(rel_res):
                    await rel_res
        finally:
            self._acquired_pool = None
            self._connection = None
            self._conn_ctx = None
            self._created_unshared = False
            self._tenant_lease = None
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _AdapterAsyncSessionContext[DriverT]:
    """Default asynchronous session context manager creating a fresh driver per session entry."""

    __slots__ = ("_args", "_config", "_conn_ctx", "_connection", "_driver", "_kwargs", "_statement_config")

    _connection_context_type: ClassVar[type[_AdapterAsyncConnectionContext[Any]]] = _AdapterAsyncConnectionContext
    _engine_label: ClassVar[str] = "Adapter"
    _strict_cleanup: ClassVar[bool] = False

    def __init__(
        self,
        config: Any,
        *args: Any,
        statement_config: StatementConfig | None = None,
        **kwargs: Any,
    ) -> None:
        """Store configuration, optional statement override, and forwarded session arguments."""
        self._config = config
        self._args = args
        self._statement_config = statement_config
        self._kwargs = kwargs
        self._conn_ctx: _AdapterAsyncConnectionContext[Any] | None = None
        self._connection: Any = None
        self._driver: Any = None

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

    async def __aenter__(self) -> DriverT:
        """Asynchronously acquire a leased connection and instantiate a fresh prepared driver."""
        conn_ctx = self._connection_context_type(self._config, *self._args, **self._kwargs)
        self._connection = await conn_ctx.__aenter__()
        self._conn_ctx = conn_ctx
        try:
            stmt_cfg = self._statement_config if self._statement_config is not None else self._config.statement_config
            driver = self._config.driver_type(
                self._connection,
                statement_config=stmt_cfg,
                driver_features=dict(self._config.driver_features),
                shared_pool=self._config._pool_is_shared,
            )
            self._driver = driver
            self._driver = self._config._prepare_driver(driver)
            return cast("DriverT", self._driver)
        except BaseException as exc:
            if self._strict_cleanup:
                try:
                    await self.__aexit__(type(exc), exc, exc.__traceback__)
                except BaseException as cleanup_exc:
                    if cleanup_exc is not exc:
                        exc.add_note(f"{self._engine_label} async session enter cleanup failed: {cleanup_exc!r}")
            else:
                await self.__aexit__(type(exc), exc, exc.__traceback__)
            raise

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None:
        """Close open streams, roll back uncommitted work, release lease, and mark driver closed."""
        driver = self._driver
        conn_ctx = self._conn_ctx
        primary_exc: BaseException | None = exc_val
        suppressed: bool | None = None
        try:
            if driver is not None:
                close_streams_fn = getattr(driver, "_close_open_streams", None)
                if callable(close_streams_fn):
                    if self._strict_cleanup:
                        try:
                            res = close_streams_fn(error=exc_type is not None)
                            if inspect.isawaitable(res):
                                await res
                        except BaseException as close_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, close_exc, f"{self._engine_label} async stream close failed"
                            )
                    else:
                        res = close_streams_fn(error=exc_type is not None)
                        if inspect.isawaitable(res):
                            await res
        except BaseException as close_exc:
            if exc_type is None:
                exc_type, exc_val, exc_tb = type(close_exc), close_exc, close_exc.__traceback__
                primary_exc = close_exc
            raise
        finally:
            try:
                reset_on_release = bool(self._config.driver_features.get("reset_session_on_release"))
                pooled_state = bool(
                    self._config.share_pool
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
                    if self._strict_cleanup:
                        try:
                            with CancelScope(shield=True):
                                res = driver.rollback()
                                if inspect.isawaitable(res):
                                    await res
                        except BaseException as rb_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rb_exc, f"{self._engine_label} async session rollback failed"
                            )
                    else:
                        with CancelScope(shield=True), contextlib.suppress(Exception):
                            res = driver.rollback()
                            if inspect.isawaitable(res):
                                await res
                if conn_ctx is not None:
                    rel_type = type(primary_exc) if primary_exc is not None else exc_type
                    rel_val = primary_exc if primary_exc is not None else exc_val
                    rel_tb = primary_exc.__traceback__ if primary_exc is not None else exc_tb
                    if self._strict_cleanup:
                        try:
                            suppressed = await conn_ctx.__aexit__(rel_type, rel_val, rel_tb)
                        except BaseException as rel_exc:
                            primary_exc = _record_exit_exception(
                                primary_exc, rel_exc, f"{self._engine_label} async connection context exit failed"
                            )
                    else:
                        suppressed = await conn_ctx.__aexit__(rel_type, rel_val, rel_tb)
            finally:
                self._connection = None
                self._conn_ctx = None
                self._driver = None
                if driver is not None:
                    mark_closed_fn = getattr(driver, "_mark_closed", None)
                    if callable(mark_closed_fn):
                        mark_closed_fn()
        if primary_exc is not None and primary_exc is not exc_val:
            raise primary_exc
        return suppressed


class _NativeSyncCursorContext(AbstractContextManager[Any]):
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
        exc_tb: TracebackType | None,
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            cursor.close()


class _NativeAsyncCursorContext:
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
        exc_tb: TracebackType | None,
    ) -> None:
        cursor = self._cursor
        if cursor is not None:
            self._cursor = None
            await cursor.close()


_MISSING: Any = object()


def _record_exit_exception(primary: BaseException | None, secondary: BaseException, label: str) -> BaseException:
    """Promote `secondary` or chain it onto `primary` via `add_note`."""
    if primary is None:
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
        with CancelScope(shield=True):
            res = rollback_fn()
            if inspect.isawaitable(res):
                await res
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        with CancelScope(shield=True):
            res = execute_fn(rollback_sql)
            if inspect.isawaitable(res):
                await res


async def _reset_connection_async(
    conn: Any,
    statement: str,
    *,
    check_closed: bool = False,
) -> None:
    """Reset session state asynchronously via driver reset hook or `statement` under cancellation shielding."""
    reset_fn = getattr(conn, "reset_session", None) or getattr(conn, "reset", None)
    if callable(reset_fn):
        with CancelScope(shield=True):
            res = reset_fn()
            if inspect.isawaitable(res):
                await res
        return
    execute_fn = getattr(conn, "execute", None)
    if callable(execute_fn) and not _is_unopened_native_driver(conn, check_closed=check_closed):
        with CancelScope(shield=True):
            res = execute_fn(statement)
            if inspect.isawaitable(res):
                await res
