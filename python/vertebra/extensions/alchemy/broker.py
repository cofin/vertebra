"""SQLAlchemy session connection leasing broker and transport integration."""

import contextlib
import inspect
import threading
import types
import weakref
from collections.abc import AsyncGenerator, AsyncIterable, Awaitable, Callable, Generator
from typing import TYPE_CHECKING, Any, ClassVar, cast

from vertebra.db.driver import InterfaceError, cached_pid
from vertebra.extensions.broker import (
    AsyncBrokerTransport,
    AsyncConnectionLease,
    BrokerConfig,
    BrokerMetrics,
    ChannelMessage,
    StatementPlan,
    SyncBrokerTransport,
    SyncConnectionLease,
)
from vertebra.extensions.broker.transport import AsyncBrokerLeaseSource, SyncBrokerLeaseSource
from vertebra.utils.concurrency import run_sync
from vertebra.utils.module_loader import import_optional, lazy_exports
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from vertebra.extensions.broker.plugin import BrokerPlugin

type SessionBrokerTransport = (
    SyncBrokerTransport | AsyncBrokerTransport | SyncBrokerLeaseSource | AsyncBrokerLeaseSource
)

__all__ = (
    "AsyncBrokerLeaseSource",
    "AsyncBrokerTransport",
    "AsyncConnectionLease",
    "AsyncSessionBroker",
    "BrokerConfig",
    "BrokerMetrics",
    "BrokerPlugin",
    "ChannelMessage",
    "StatementPlan",
    "SyncBrokerLeaseSource",
    "SyncBrokerTransport",
    "SyncConnectionLease",
    "SyncSessionBroker",
)


class BaseSessionBroker:
    """Shared state and lease tracking for SQLAlchemy session brokers."""

    _DEFAULT_TRANSPORT_CLS: ClassVar[type[SyncBrokerTransport] | type[AsyncBrokerTransport]] = SyncBrokerTransport

    __slots__ = (
        "_active_leases",
        "_capacity",
        "_conn_leases",
        "_lease_stack",
        "_lock",
        "_transport_is_async",
        "bind_key",
        "transport",
    )

    def __init__(
        self,
        transport: SessionBrokerTransport | int | None = None,
        config: BrokerConfig | None = None,
        *,
        capacity: int = 10,
        bind_key: str = "sqlalchemy",
    ) -> None:
        if transport is None or (isinstance(transport, int) and not isinstance(transport, bool)):
            resolved_capacity = max(1, capacity if transport is None else transport)
            resolved_transport: SessionBrokerTransport = self._DEFAULT_TRANSPORT_CLS(
                config or BrokerConfig(pool_size=resolved_capacity, max_overflow=0)
            )
            transport_is_async = isinstance(resolved_transport, AsyncBrokerTransport)
        else:
            resolved_capacity = max(1, capacity)
            resolved_transport, transport_is_async = _validate_session_transport(transport)
        self.transport: SessionBrokerTransport = resolved_transport
        self._transport_is_async: bool = transport_is_async
        self.bind_key = bind_key
        self._capacity = resolved_capacity
        self._active_leases: dict[int | str, object] = {}
        self._conn_leases: dict[int, tuple[object, int | str, bool]] = {}
        self._lease_stack: list[int | str] = []
        self._lock = threading.RLock()

    @property
    def capacity(self) -> int:
        """Return maximum concurrent session capacity."""
        return self._capacity

    @property
    def in_use(self) -> int:
        """Return number of currently active session leases."""
        if isinstance(self.transport, (SyncBrokerTransport, AsyncBrokerTransport)):
            return self.transport.active_lease_count
        with self._lock:
            return len(self._active_leases)

    def attach_to_engine(self, engine: object) -> None:
        """Attach checkout, checkin, and invalidate listeners to a SQLAlchemy engine."""
        if (sa_event := import_optional("sqlalchemy.event")) is None:
            return
        target_engine = getattr(engine, "sync_engine", engine)
        if (pool := getattr(target_engine, "pool", None)) is not None:
            with contextlib.suppress(AttributeError, TypeError, ValueError):
                sa_event.listen(pool, "checkout", self.on_checkout)
                sa_event.listen(pool, "checkin", self.on_checkin)
                sa_event.listen(pool, "invalidate", self._on_invalidate)

    def on_checkout(
        self,
        dbapi_connection: object,
        connection_record: object = None,
        connection_proxy: object = None,
    ) -> None:
        """SQLAlchemy PoolEvents.checkout hook acquiring a lease."""
        _ = (connection_record, connection_proxy)
        conn_id = id(dbapi_connection)
        lease = self._acquire_transport_sync(pool_name=self.bind_key, worker_pid=cached_pid())
        key = self._lease_key(lease)
        conn_leases = self._conn_leases
        active_leases = self._active_leases
        lock = self._lock
        release_fn = self._release_sync_target

        def _drop_dead_conn(dead_ref: weakref.ReferenceType[object]) -> None:
            stale_lease: object = None
            with lock:
                existing = conn_leases.get(conn_id)
                if existing is not None and existing[0] is dead_ref:
                    conn_leases.pop(conn_id, None)
                    stale_lease = active_leases.pop(existing[1], None)
            if stale_lease is not None:
                with contextlib.suppress(Exception):
                    release_fn(stale_lease)

        try:
            stored_target: object = weakref.ref(dbapi_connection, _drop_dead_conn)
            is_weak = True
        except TypeError:
            stored_target = dbapi_connection
            is_weak = False
        replaced_lease: object = None
        with lock:
            previous = conn_leases.get(conn_id)
            if previous is not None and previous[1] != key:
                replaced_lease = active_leases.pop(previous[1], None)
            active_leases[key] = lease
            conn_leases[conn_id] = (stored_target, key, is_weak)
        if replaced_lease is not None:
            with contextlib.suppress(Exception):
                release_fn(replaced_lease)

    def on_checkin(self, dbapi_connection: object, connection_record: object = None) -> None:
        """SQLAlchemy PoolEvents.checkin hook releasing the lease."""
        _ = connection_record
        conn_id = id(dbapi_connection)
        lease: object = None
        with self._lock:
            entry = self._conn_leases.get(conn_id)
            if entry is not None:
                stored_target, key, is_weak = entry
                if is_weak:
                    resolved = cast("weakref.ReferenceType[object]", stored_target)()
                    if resolved is None or resolved is dbapi_connection:
                        self._conn_leases.pop(conn_id, None)
                        lease = self._active_leases.pop(key, None)
                elif stored_target is dbapi_connection:
                    self._conn_leases.pop(conn_id, None)
                    lease = self._active_leases.pop(key, None)
        if lease is not None:
            self._release_sync_target(lease)

    def _on_invalidate(
        self,
        dbapi_connection: object,
        connection_record: object = None,
        exception: object = None,
    ) -> None:
        """SQLAlchemy PoolEvents.invalidate hook releasing leases for invalidated connections."""
        _ = exception
        self.on_checkin(dbapi_connection, connection_record)

    @staticmethod
    def _lease_key(lease: object) -> int | str:
        """Return a stable dictionary key for a lease object."""
        if isinstance(lease, (SyncConnectionLease, AsyncConnectionLease)):
            return lease.lease_id
        if isinstance(lease_id := getattr(lease, "lease_id", None), str):
            return lease_id
        slot = getattr(lease, "slot_index", None)
        gen = getattr(lease, "generation", None)
        if isinstance(slot, int) and isinstance(gen, int):
            return f"{slot}:{gen}"
        return id(lease)

    @staticmethod
    def _resolve_session(session_factory: Any) -> Any:
        """Invoke a session provider, factory callable, or return an existing session."""
        if callable(provide_fn := getattr(session_factory, "provide_session", None)):
            return provide_fn()
        return session_factory() if callable(session_factory) else session_factory

    def _track_lease(self, lease: object, *, push_stack: bool = False) -> None:
        """Record an acquired lease under lock and optionally push it onto the LIFO stack."""
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
            if push_stack:
                self._lease_stack.append(key)

    def _pop_stack_lease(self) -> object:
        """Pop the most recent tracked lease from the LIFO stack."""
        with self._lock:
            while self._lease_stack:
                if (lease := self._active_leases.pop(self._lease_stack.pop(), None)) is not None:
                    return lease
        return None

    def _pop_tracked_lease(self, lease_or_slot: object, generation: int | None) -> object:
        """Remove and return a tracked lease by object or ``slot:generation`` key."""
        key = (
            f"{lease_or_slot}:{generation}"
            if generation is not None and isinstance(lease_or_slot, int)
            else self._lease_key(lease_or_slot)
        )
        with self._lock:
            tracked = self._active_leases.pop(key, None)
        return tracked if tracked is not None else lease_or_slot

    def _acquire_transport_sync(
        self,
        pool_name: str,
        worker_pid: int,
        timeout_ms: int | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Acquire a lease directly from the synchronous transport without signature inspection."""
        if isinstance(self.transport, SyncBrokerTransport):
            return self.transport.acquire(
                worker_id=worker_pid,
                timeout_ms=timeout_ms,
                bind_key=pool_name,
                timeout=timeout,
            )
        if self._transport_is_async:
            msg = "Async broker transport cannot acquire leases synchronously; use SyncBrokerTransport"
            raise InterfaceError(msg)
        return cast("SyncBrokerLeaseSource", self.transport).acquire(bind_key=pool_name, worker_id=worker_pid)

    def _release_sync_target(self, target_lease: object) -> bool:
        """Release a tracked lease via ``lease.release()`` or transport fallback."""
        if isinstance(target_lease, SyncConnectionLease):
            target_lease.release()
            return True
        if isinstance(target_lease, AsyncConnectionLease):
            target_lease.release_sync()
            return True
        release_fn = getattr(target_lease, "release", None)
        if callable(release_fn) and not is_coroutine_callable(release_fn):
            release_fn()
            return True
        if isinstance(target_lease, str) and isinstance(self.transport, SyncBrokerTransport):
            return self.transport.release(target_lease)
        return False


class SyncSessionBroker(BaseSessionBroker):
    """SQLAlchemy synchronous connection pool and session broker backed by shared-memory lease table."""

    _DEFAULT_TRANSPORT_CLS = SyncBrokerTransport

    __slots__ = ()

    def __init__(
        self,
        transport: SyncBrokerTransport | SyncBrokerLeaseSource | int | None = None,
        config: BrokerConfig | None = None,
        *,
        capacity: int = 10,
        bind_key: str = "sqlalchemy",
    ) -> None:
        super().__init__(transport=transport, config=config, capacity=capacity, bind_key=bind_key)

    def acquire(self, timeout: float | None = None) -> bool:
        """Acquire a session lease synchronously from the underlying transport."""
        try:
            lease = self._acquire_transport_sync(pool_name=self.bind_key, worker_pid=cached_pid(), timeout=timeout)
        except TimeoutError:
            return False
        if lease is None:
            return False
        self._track_lease(lease, push_stack=True)
        return True

    def release(self) -> None:
        """Release one held session lease back to the underlying transport."""
        if (lease := self._pop_stack_lease()) is not None:
            self._release_sync_target(lease)

    def acquire_lease(
        self,
        pool_name: str | None = None,
        worker_pid: int | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Acquire a connection lease from the underlying transport synchronously."""
        lease = self._acquire_transport_sync(
            pool_name=pool_name or self.bind_key,
            worker_pid=cached_pid() if worker_pid is None else worker_pid,
            timeout_ms=timeout_ms,
        )
        self._track_lease(lease)
        return lease

    def release_lease(
        self,
        lease_or_slot: object = None,
        generation: int | None = None,
        *,
        in_tx: bool = False,
        pool_name: str | None = None,
    ) -> bool:
        """Release an acquired connection lease back to the underlying transport."""
        _ = (in_tx, pool_name)
        return self._release_sync_target(self._pop_tracked_lease(lease_or_slot, generation))

    @contextlib.contextmanager
    def provide_session(
        self,
        session_factory: Any,
        *,
        pool_name: str | None = None,
        worker_pid: int | None = None,
    ) -> Generator[Any]:
        """Acquire a lease, yield a synchronous session, roll back on error, and release in finally."""
        lease = self.acquire_lease(pool_name=pool_name, worker_pid=worker_pid)
        session: Any = None
        try:
            session = self._resolve_session(session_factory)
            yield session
        except BaseException:
            if session is not None and callable(rollback_fn := getattr(session, "rollback", None)):
                rollback_fn()
            raise
        finally:
            try:
                if session is not None and callable(close_fn := getattr(session, "close", None)):
                    with contextlib.suppress(Exception):
                        close_fn()
            finally:
                self.release_lease(lease, in_tx=False, pool_name=pool_name)


class AsyncSessionBroker(BaseSessionBroker):
    """SQLAlchemy asynchronous connection pool and session broker backed by shared-memory lease table."""

    _DEFAULT_TRANSPORT_CLS = AsyncBrokerTransport

    __slots__ = ()

    def on_checkout(
        self,
        dbapi_connection: object,
        connection_record: object = None,
        connection_proxy: object = None,
    ) -> None:
        """Reject synchronous SQLAlchemy checkout hooks on an asynchronous session broker."""
        _ = (dbapi_connection, connection_record, connection_proxy)
        msg = "AsyncSessionBroker does not support synchronous pool checkout hooks; use SyncSessionBroker"
        raise InterfaceError(msg)

    def on_checkin(self, dbapi_connection: object, connection_record: object = None) -> None:
        """Reject synchronous SQLAlchemy checkin hooks on an asynchronous session broker."""
        _ = (dbapi_connection, connection_record)
        msg = "AsyncSessionBroker does not support synchronous pool checkin hooks; use SyncSessionBroker"
        raise InterfaceError(msg)

    async def acquire(self, timeout: float | None = None) -> bool:
        """Acquire a session lease asynchronously from the underlying transport."""
        try:
            lease = await self._acquire_transport_async(
                pool_name=self.bind_key,
                worker_pid=cached_pid(),
                timeout=timeout,
            )
        except TimeoutError:
            return False
        if lease is None:
            return False
        self._track_lease(lease, push_stack=True)
        return True

    async def release(self) -> None:
        """Release one held session lease back to the underlying transport asynchronously."""
        if (lease := self._pop_stack_lease()) is not None:
            await self._release_async_target(lease)

    async def acquire_lease(
        self,
        pool_name: str | None = None,
        worker_pid: int | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Acquire a connection lease from the underlying transport asynchronously."""
        lease = await self._acquire_transport_async(
            pool_name=pool_name or self.bind_key,
            worker_pid=cached_pid() if worker_pid is None else worker_pid,
            timeout_ms=timeout_ms,
        )
        self._track_lease(lease)
        return lease

    async def release_lease(
        self,
        lease_or_slot: object = None,
        generation: int | None = None,
        *,
        in_tx: bool = False,
        pool_name: str | None = None,
    ) -> bool:
        """Release an acquired connection lease back to the underlying transport asynchronously."""
        _ = (in_tx, pool_name)
        return await self._release_async_target(self._pop_tracked_lease(lease_or_slot, generation))

    @contextlib.asynccontextmanager
    async def provide_session(
        self,
        session_factory: Any,
        *,
        pool_name: str | None = None,
        worker_pid: int | None = None,
    ) -> AsyncGenerator[Any]:
        """Acquire a lease asynchronously, yield an async session, roll back on error, and release in finally."""
        lease = await self.acquire_lease(pool_name=pool_name, worker_pid=worker_pid)
        session: Any = None
        try:
            raw_session = self._resolve_session(session_factory)
            session = await raw_session if isinstance(raw_session, Awaitable) else raw_session
            yield session
        except BaseException:
            if session is not None and callable(rollback_fn := getattr(session, "rollback", None)):
                await _call_session_method_async(rollback_fn)
            raise
        finally:
            try:
                if session is not None and callable(close_fn := getattr(session, "close", None)):
                    with contextlib.suppress(Exception):
                        await _call_session_method_async(close_fn)
            finally:
                await self.release_lease(lease, in_tx=False, pool_name=pool_name)

    async def _acquire_transport_async(
        self,
        pool_name: str,
        worker_pid: int,
        timeout_ms: int | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Acquire a lease asynchronously, offloading blocking sync transports via ``run_sync``."""
        if isinstance(self.transport, AsyncBrokerTransport):
            return await self.transport.acquire(
                worker_id=worker_pid,
                timeout_ms=timeout_ms,
                bind_key=pool_name,
                timeout=timeout,
            )
        if isinstance(self.transport, SyncBrokerTransport):
            sync_transport = self.transport
            return await run_sync(
                lambda: sync_transport.acquire(
                    worker_id=worker_pid,
                    timeout_ms=timeout_ms,
                    bind_key=pool_name,
                    timeout=timeout,
                )
            )
        if self._transport_is_async:
            return await cast("AsyncBrokerLeaseSource", self.transport).acquire(
                bind_key=pool_name,
                worker_id=worker_pid,
            )
        sync_source = cast("SyncBrokerLeaseSource", self.transport)
        return await run_sync(lambda: sync_source.acquire(bind_key=pool_name, worker_id=worker_pid))

    async def _release_async_target(self, target_lease: object) -> bool:
        """Release a tracked lease via ``lease.release()`` or transport fallback."""
        if isinstance(target_lease, AsyncConnectionLease):
            await target_lease.release()
            return True
        if isinstance(target_lease, SyncConnectionLease):
            await run_sync(target_lease.release)
            return True
        if callable(release_fn := getattr(target_lease, "release", None)):
            await _call_session_method_async(release_fn, on_loop=self._transport_is_async)
            return True
        if isinstance(target_lease, str):
            if isinstance(self.transport, AsyncBrokerTransport):
                return await self.transport.release(target_lease)
            if isinstance(self.transport, SyncBrokerTransport):
                return await run_sync(self.transport.release, target_lease)
        return False


def _is_loop_bound_callable(fn: Callable[[], Any]) -> bool:
    """Return whether ``fn`` is an async callable, PyO3/native method, or bound to an async handle."""
    if is_coroutine_callable(fn) or isinstance(fn, types.BuiltinMethodType):
        return True
    owner = getattr(fn, "__self__", None)
    if owner is None:
        return False
    return (
        isinstance(owner, (contextlib.AbstractAsyncContextManager, AsyncIterable))
        or getattr(owner, "is_async", False) is True
    )


async def _call_session_method_async(fn: Callable[[], Any], *, on_loop: bool = False) -> None:
    """Invoke async callables and native/async handles on the loop, offloading blocking sync methods.

    Plain Python callables not bound to an async context manager, async iterable, or ``is_async=True``
    handle must be either ``async def`` or strictly synchronous; returning an ``Awaitable`` from an
    offloaded sync callable raises ``TypeError``.
    """
    if on_loop or _is_loop_bound_callable(fn):
        res = fn()
        if isinstance(res, Awaitable):
            await res
        return
    res = await run_sync(fn)
    if isinstance(res, Awaitable):
        if inspect.iscoroutine(res):
            res.close()
        msg = (
            f"Synchronous session callable {fn!r} returned an awaitable after worker-thread offload; "
            "define it with 'async def' or expose an async handle (__aenter__, __aiter__, or is_async=True)"
        )
        raise TypeError(msg)


def _validate_session_transport(transport: object) -> tuple[SessionBrokerTransport, bool]:
    """Validate ``transport`` against supported broker types and return ``(transport, is_async)``."""
    if isinstance(transport, SyncBrokerTransport):
        return transport, False
    if isinstance(transport, AsyncBrokerTransport):
        return transport, True
    if (
        callable(getattr(transport, "acquire", None))
        and callable(getattr(transport, "quarantine", None))
        and isinstance(transport, (SyncBrokerLeaseSource, AsyncBrokerLeaseSource))
    ):
        return transport, is_coroutine_callable(transport.acquire)
    msg = (
        f"Unsupported broker transport {type(transport).__name__!r}: expected "
        "SyncBrokerTransport, AsyncBrokerTransport, SyncBrokerLeaseSource, "
        "or AsyncBrokerLeaseSource"
    )
    raise TypeError(msg)


__getattr__, __dir__ = lazy_exports(
    __name__,
    __all__,
    {"BrokerPlugin": ("vertebra.extensions.broker.plugin", "BrokerPlugin")},
)
