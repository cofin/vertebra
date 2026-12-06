"""SQLAlchemy session connection leasing broker and transport integration."""

from __future__ import annotations

import contextlib
import os
import threading
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, cast, runtime_checkable

from vertebra.db.driver import InterfaceError
from vertebra.extensions.broker import (
    AsyncConnectionLease,
    AsyncSHMBrokerTransport,
    BrokerConfig,
    BrokerMetrics,
    BrokerPlugin,
    ChannelMessage,
    StatementPlan,
    SyncConnectionLease,
    SyncSHMBrokerTransport,
)
from vertebra.extensions.broker.transport import (
    AsyncBrokerLeaseSource,
    SyncBrokerLeaseSource,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

type SessionBrokerTransport = (
    SyncSHMBrokerTransport | AsyncSHMBrokerTransport | SyncBrokerLeaseSource | AsyncBrokerLeaseSource
)

__all__ = (
    "AsyncBrokerLeaseSource",
    "AsyncConnectionLease",
    "AsyncSHMBrokerTransport",
    "AsyncSHMSessionBroker",
    "BrokerConfig",
    "BrokerMetrics",
    "BrokerPlugin",
    "ChannelMessage",
    "StatementPlan",
    "SyncBrokerLeaseSource",
    "SyncConnectionLease",
    "SyncSHMBrokerTransport",
    "SyncSHMSessionBroker",
)

_CACHED_PID: int = os.getpid()


def _refresh_cached_pid() -> None:
    """Refresh the cached worker PID in child processes after ``os.fork()``."""
    global _CACHED_PID
    _CACHED_PID = os.getpid()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_cached_pid)


@runtime_checkable
class _HasSyncEngine(Protocol):
    sync_engine: object


@runtime_checkable
class _HasPool(Protocol):
    pool: object


@runtime_checkable
class _HasLeaseId(Protocol):
    lease_id: str


@runtime_checkable
class _HasSlotGeneration(Protocol):
    slot_index: int
    generation: int


@runtime_checkable
class _ReleasableLease(Protocol):
    def release(self) -> Any: ...


@runtime_checkable
class _HasProvideSession(Protocol):
    def provide_session(self) -> Any: ...


@runtime_checkable
class _HasRollback(Protocol):
    def rollback(self) -> Any: ...


@runtime_checkable
class _HasClose(Protocol):
    def close(self) -> Any: ...


def _validate_session_transport(transport: object) -> tuple[SessionBrokerTransport, bool]:
    """Validate ``transport`` against supported broker types and return ``(transport, is_async)``."""
    if isinstance(transport, SyncSHMBrokerTransport):
        return transport, False
    if isinstance(transport, AsyncSHMBrokerTransport):
        return transport, True
    if (
        isinstance(transport, (SyncBrokerLeaseSource, AsyncBrokerLeaseSource))
        and callable(transport.acquire)
        and callable(transport.quarantine)
    ):
        return transport, is_coroutine_callable(transport.acquire)
    msg = (
        f"Unsupported broker transport {type(transport).__name__!r}: expected "
        "SyncSHMBrokerTransport, AsyncSHMBrokerTransport, SyncBrokerLeaseSource, "
        "or AsyncBrokerLeaseSource"
    )
    raise TypeError(msg)


class _BaseSHMSessionBroker:
    """Shared state and lease tracking for SQLAlchemy session brokers."""

    _DEFAULT_TRANSPORT_CLS: ClassVar[type[SyncSHMBrokerTransport] | type[AsyncSHMBrokerTransport]] = (
        SyncSHMBrokerTransport
    )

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
        if transport is None:
            resolved_capacity = max(1, capacity)
            resolved_transport: SessionBrokerTransport = self._DEFAULT_TRANSPORT_CLS(
                config or BrokerConfig(pool_size=resolved_capacity, max_overflow=0)
            )
            transport_is_async = isinstance(resolved_transport, AsyncSHMBrokerTransport)
        elif isinstance(transport, int) and not isinstance(transport, bool):
            resolved_capacity = max(1, transport)
            resolved_transport = self._DEFAULT_TRANSPORT_CLS(
                config or BrokerConfig(pool_size=resolved_capacity, max_overflow=0)
            )
            transport_is_async = isinstance(resolved_transport, AsyncSHMBrokerTransport)
        else:
            resolved_capacity = max(1, capacity)
            resolved_transport, transport_is_async = _validate_session_transport(transport)
        self.transport: SessionBrokerTransport = resolved_transport
        self._transport_is_async: bool = transport_is_async
        self.bind_key = bind_key
        self._capacity = resolved_capacity
        self._active_leases: dict[int | str, object] = {}
        self._conn_leases: dict[int, int | str] = {}
        self._lease_stack: list[int | str] = []
        self._lock = threading.Lock()

    @property
    def capacity(self) -> int:
        """Return maximum concurrent session capacity."""
        return self._capacity

    @property
    def in_use(self) -> int:
        """Return number of currently active session leases."""
        if isinstance(self.transport, (SyncSHMBrokerTransport, AsyncSHMBrokerTransport)):
            return self.transport.metrics().active_leases
        with self._lock:
            return len(self._active_leases)

    def attach_to_engine(self, engine: object) -> None:
        """Attach checkout and checkin listeners to a SQLAlchemy engine."""
        sa_event = import_optional("sqlalchemy.event")
        if sa_event is None:
            return
        target_engine = engine.sync_engine if isinstance(engine, _HasSyncEngine) else engine
        if isinstance(target_engine, _HasPool) and target_engine.pool is not None:
            with contextlib.suppress(AttributeError, TypeError, ValueError):
                sa_event.listen(target_engine.pool, "checkout", self.on_checkout)
                sa_event.listen(target_engine.pool, "checkin", self.on_checkin)

    def on_checkout(
        self,
        dbapi_connection: object,
        connection_record: object = None,
        connection_proxy: object = None,
    ) -> None:
        """SQLAlchemy PoolEvents.checkout hook acquiring a lease."""
        _ = (connection_record, connection_proxy)
        conn_id = id(dbapi_connection)
        lease = self._acquire_transport_sync(pool_name=self.bind_key, worker_pid=_CACHED_PID)
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
            self._conn_leases[conn_id] = key

    def on_checkin(
        self,
        dbapi_connection: object,
        connection_record: object = None,
    ) -> None:
        """SQLAlchemy PoolEvents.checkin hook releasing the lease."""
        _ = connection_record
        conn_id = id(dbapi_connection)
        with self._lock:
            key = self._conn_leases.pop(conn_id, None)
            lease = self._active_leases.pop(key, None) if key is not None else None
        if lease is not None:
            self._release_sync_target(lease)

    @staticmethod
    def _lease_key(lease: object) -> int | str:
        """Return a stable dictionary key for a lease object."""
        if isinstance(lease, (SyncConnectionLease, AsyncConnectionLease)):
            return lease.lease_id
        if isinstance(lease, _HasLeaseId) and isinstance(lease.lease_id, str):
            return lease.lease_id
        if isinstance(lease, _HasSlotGeneration):
            return f"{lease.slot_index}:{lease.generation}"
        return id(lease)

    def _acquire_transport_sync(
        self,
        pool_name: str,
        worker_pid: int,
        timeout_ms: int | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Acquire a lease directly from the synchronous transport without signature inspection."""
        if isinstance(self.transport, SyncSHMBrokerTransport):
            return self.transport.acquire(
                worker_id=worker_pid,
                timeout_ms=timeout_ms,
                bind_key=pool_name,
                timeout=timeout,
            )
        if self._transport_is_async:
            msg = "Async broker transport cannot acquire leases synchronously; use SyncSHMBrokerTransport"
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
        if (
            isinstance(target_lease, _ReleasableLease)
            and callable(target_lease.release)
            and not is_coroutine_callable(target_lease.release)
        ):
            target_lease.release()
            return True
        if isinstance(target_lease, str) and isinstance(self.transport, SyncSHMBrokerTransport):
            return self.transport.release(target_lease)
        return False

    def _acquire_lease_impl(
        self,
        pool_name: str | None = None,
        worker_pid: int | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Acquire a connection lease from the underlying transport synchronously."""
        eff_pool = pool_name or self.bind_key
        pid = worker_pid if worker_pid is not None else _CACHED_PID
        lease = self._acquire_transport_sync(
            pool_name=eff_pool,
            worker_pid=pid,
            timeout_ms=timeout_ms,
        )
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
        return lease

    def _release_lease_impl(
        self,
        lease_or_slot: object = None,
        generation: int | None = None,
        *,
        in_tx: bool = False,
        pool_name: str | None = None,
    ) -> bool:
        """Release an acquired connection lease back to the underlying transport."""
        _ = (in_tx, pool_name)
        key = (
            f"{lease_or_slot}:{generation}"
            if generation is not None and isinstance(lease_or_slot, int)
            else self._lease_key(lease_or_slot)
        )
        with self._lock:
            tracked = self._active_leases.pop(key, None)

        target_lease = tracked if tracked is not None else lease_or_slot
        return self._release_sync_target(target_lease)


class SyncSHMSessionBroker(_BaseSHMSessionBroker):
    """SQLAlchemy synchronous connection pool and session broker backed by shared-memory lease table."""

    _DEFAULT_TRANSPORT_CLS = SyncSHMBrokerTransport

    __slots__ = ()

    def __init__(
        self,
        transport: SyncSHMBrokerTransport | SyncBrokerLeaseSource | int | None = None,
        config: BrokerConfig | None = None,
        *,
        capacity: int = 10,
        bind_key: str = "sqlalchemy",
    ) -> None:
        super().__init__(
            transport=transport,
            config=config,
            capacity=capacity,
            bind_key=bind_key,
        )

    def acquire(self, timeout: float | None = None) -> bool:
        """Acquire a session lease synchronously from the underlying transport."""
        try:
            lease = self._acquire_transport_sync(
                pool_name=self.bind_key,
                worker_pid=_CACHED_PID,
                timeout=timeout,
            )
        except TimeoutError:
            return False
        if lease is None:
            return False
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
            self._lease_stack.append(key)
        return True

    def release(self) -> None:
        """Release one held session lease back to the underlying transport."""
        lease: object = None
        with self._lock:
            while self._lease_stack:
                key = self._lease_stack.pop()
                lease = self._active_leases.pop(key, None)
                if lease is not None:
                    break
        if lease is not None:
            self._release_sync_target(lease)

    def acquire_lease(
        self,
        pool_name: str | None = None,
        worker_pid: int | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Acquire a connection lease from the underlying transport synchronously."""
        return self._acquire_lease_impl(pool_name=pool_name, worker_pid=worker_pid, timeout_ms=timeout_ms)

    def release_lease(
        self,
        lease_or_slot: object = None,
        generation: int | None = None,
        *,
        in_tx: bool = False,
        pool_name: str | None = None,
    ) -> bool:
        """Release an acquired connection lease back to the underlying transport."""
        return self._release_lease_impl(lease_or_slot, generation, in_tx=in_tx, pool_name=pool_name)

    @contextlib.contextmanager
    def provide_session(
        self,
        session_factory: Any,
        *,
        pool_name: str | None = None,
        worker_pid: int | None = None,
    ) -> Iterator[Any]:
        """Acquire a lease, yield a synchronous session, roll back on error, and release in finally."""
        lease = self.acquire_lease(pool_name=pool_name, worker_pid=worker_pid)
        session = (
            session_factory.provide_session()
            if isinstance(session_factory, _HasProvideSession)
            else (session_factory() if callable(session_factory) else session_factory)
        )
        released = False
        try:
            yield session
        except BaseException:
            if isinstance(session, _HasRollback):
                session.rollback()
            self.release_lease(lease, in_tx=False, pool_name=pool_name)
            released = True
            raise
        finally:
            if isinstance(session, _HasClose):
                with contextlib.suppress(Exception):
                    session.close()
            if not released:
                self.release_lease(lease, in_tx=False, pool_name=pool_name)


class AsyncSHMSessionBroker(_BaseSHMSessionBroker):
    """SQLAlchemy asynchronous connection pool and session broker backed by shared-memory lease table."""

    _DEFAULT_TRANSPORT_CLS = AsyncSHMBrokerTransport

    __slots__ = ()

    def __init__(
        self,
        transport: SessionBrokerTransport | int | None = None,
        config: BrokerConfig | None = None,
        *,
        capacity: int = 10,
        bind_key: str = "sqlalchemy",
    ) -> None:
        super().__init__(
            transport=transport,
            config=config,
            capacity=capacity,
            bind_key=bind_key,
        )

    def on_checkout(
        self,
        dbapi_connection: object,
        connection_record: object = None,
        connection_proxy: object = None,
    ) -> None:
        """Reject synchronous SQLAlchemy checkout hooks on an asynchronous session broker."""
        _ = (dbapi_connection, connection_record, connection_proxy)
        msg = "AsyncSHMSessionBroker does not support synchronous pool checkout hooks; use SyncSHMSessionBroker"
        raise InterfaceError(msg)

    def on_checkin(
        self,
        dbapi_connection: object,
        connection_record: object = None,
    ) -> None:
        """Reject synchronous SQLAlchemy checkin hooks on an asynchronous session broker."""
        _ = (dbapi_connection, connection_record)
        msg = "AsyncSHMSessionBroker does not support synchronous pool checkin hooks; use SyncSHMSessionBroker"
        raise InterfaceError(msg)

    async def _acquire_transport_async(
        self,
        pool_name: str,
        worker_pid: int,
        timeout_ms: int | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Acquire a lease from the asynchronous or compatible transport without signature inspection."""
        if isinstance(self.transport, AsyncSHMBrokerTransport):
            return await self.transport.acquire(
                worker_id=worker_pid,
                timeout_ms=timeout_ms,
                bind_key=pool_name,
                timeout=timeout,
            )
        if isinstance(self.transport, SyncSHMBrokerTransport):
            return self.transport.acquire(
                worker_id=worker_pid,
                timeout_ms=timeout_ms,
                bind_key=pool_name,
                timeout=timeout,
            )
        if self._transport_is_async:
            return await cast("AsyncBrokerLeaseSource", self.transport).acquire(
                bind_key=pool_name,
                worker_id=worker_pid,
            )
        return cast("SyncBrokerLeaseSource", self.transport).acquire(bind_key=pool_name, worker_id=worker_pid)

    async def _release_async_target(self, target_lease: object) -> bool:
        """Release a tracked lease via ``lease.release()`` or transport fallback."""
        if isinstance(target_lease, AsyncConnectionLease):
            await target_lease.release()
            return True
        if isinstance(target_lease, SyncConnectionLease):
            target_lease.release()
            return True
        if isinstance(target_lease, _ReleasableLease) and callable(target_lease.release):
            res = target_lease.release()
            if isinstance(res, Awaitable):
                await res
            return True
        if isinstance(target_lease, str):
            if isinstance(self.transport, AsyncSHMBrokerTransport):
                return await self.transport.release(target_lease)
            if isinstance(self.transport, SyncSHMBrokerTransport):
                return self.transport.release(target_lease)
        return False

    async def acquire(self, timeout: float | None = None) -> bool:
        """Acquire a session lease asynchronously from the underlying transport."""
        try:
            lease = await self._acquire_transport_async(
                pool_name=self.bind_key,
                worker_pid=_CACHED_PID,
                timeout=timeout,
            )
        except TimeoutError:
            return False
        if lease is None:
            return False
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
            self._lease_stack.append(key)
        return True

    async def release(self) -> None:
        """Release one held session lease back to the underlying transport asynchronously."""
        lease: object = None
        with self._lock:
            while self._lease_stack:
                key = self._lease_stack.pop()
                lease = self._active_leases.pop(key, None)
                if lease is not None:
                    break
        if lease is not None:
            await self._release_async_target(lease)

    async def acquire_lease(
        self,
        pool_name: str | None = None,
        worker_pid: int | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Acquire a connection lease from the underlying transport asynchronously."""
        eff_pool = pool_name or self.bind_key
        pid = worker_pid if worker_pid is not None else _CACHED_PID
        lease = await self._acquire_transport_async(
            pool_name=eff_pool,
            worker_pid=pid,
            timeout_ms=timeout_ms,
        )
        key = self._lease_key(lease)
        with self._lock:
            self._active_leases[key] = lease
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
        key = (
            f"{lease_or_slot}:{generation}"
            if generation is not None and isinstance(lease_or_slot, int)
            else self._lease_key(lease_or_slot)
        )
        with self._lock:
            tracked = self._active_leases.pop(key, None)

        target_lease = tracked if tracked is not None else lease_or_slot
        return await self._release_async_target(target_lease)

    @contextlib.asynccontextmanager
    async def provide_session(
        self,
        session_factory: Any,
        *,
        pool_name: str | None = None,
        worker_pid: int | None = None,
    ) -> AsyncIterator[Any]:
        """Acquire a lease asynchronously, yield an async session, roll back on error, and release in finally."""
        lease = await self.acquire_lease(pool_name=pool_name, worker_pid=worker_pid)
        raw_session = (
            session_factory.provide_session()
            if isinstance(session_factory, _HasProvideSession)
            else (session_factory() if callable(session_factory) else session_factory)
        )
        session = await raw_session if isinstance(raw_session, Awaitable) else raw_session
        released = False
        try:
            yield session
        except BaseException:
            if isinstance(session, _HasRollback):
                res = session.rollback()
                if isinstance(res, Awaitable):
                    await res
            await self.release_lease(lease, in_tx=False, pool_name=pool_name)
            released = True
            raise
        finally:
            if isinstance(session, _HasClose):
                with contextlib.suppress(Exception):
                    res = session.close()
                    if isinstance(res, Awaitable):
                        await res
            if not released:
                await self.release_lease(lease, in_tx=False, pool_name=pool_name)
