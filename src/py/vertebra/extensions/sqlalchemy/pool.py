"""SQLAlchemy connection pools backed by Vertebra SHM lease brokers."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any, ClassVar, Protocol, cast, runtime_checkable
from urllib.parse import unquote

from sqlalchemy import event as sa_event
from sqlalchemy.pool import ConnectionPoolEntry, Pool
from sqlalchemy.pool.base import _AsyncConnDialect
from sqlalchemy.util import await_only, hybridproperty
from sqlalchemy.util.concurrency import in_greenlet

from vertebra._vertebra import LeaseBroker
from vertebra.db.dbapi import SyncDBAPIConnection
from vertebra.db.driver import InterfaceError
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.alchemy.broker import _BaseSHMSessionBroker
from vertebra.extensions.broker import (
    AsyncBrokerLeaseSource,
    AsyncConnectionLease,
    AsyncSHMBrokerTransport,
    SyncBrokerLeaseSource,
    SyncConnectionLease,
    SyncSHMBrokerTransport,
)
from vertebra.extensions.sqlalchemy.async_adapter import SQLAlchemyAsyncDBAPI
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.sync_tools import SyncPool, run_
from vertebra.utils.type_guards import is_coroutine_callable

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.pool.base import _ConnDialect

type PoolBrokerTransport = (
    SyncSHMBrokerTransport | AsyncSHMBrokerTransport | SyncBrokerLeaseSource | AsyncBrokerLeaseSource
)
type PoolBrokerInput = PoolBrokerTransport | _BaseSHMSessionBroker

__all__ = (
    "AsyncBrokerPool",
    "PoolBrokerInput",
    "PoolBrokerTransport",
    "SyncBrokerPool",
    "broker_creator",
)

logger = logging.getLogger(__name__)

_DEFAULT_POOL_SIZE = 5
_DEFAULT_MAX_OVERFLOW = 10

_CACHED_PID: int = os.getpid()


def _refresh_cached_pid() -> None:
    """Refresh the cached worker PID in child processes after ``os.fork()``."""
    global _CACHED_PID
    _CACHED_PID = os.getpid()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_refresh_cached_pid)


@runtime_checkable
class _HasPoolKey(Protocol):
    def pool_key(self) -> Any: ...


@runtime_checkable
class _HasPoolSize(Protocol):
    pool_size: Any


@runtime_checkable
class _HasMaxOverflow(Protocol):
    max_overflow: Any


@runtime_checkable
class _SyncTeardownLease(Protocol):
    def release_sync(self) -> Any: ...


@runtime_checkable
class _ReleasableLease(Protocol):
    def release(self) -> Any: ...


@runtime_checkable
class _HasLeaseId(Protocol):
    lease_id: str


@runtime_checkable
class _TerminableConnection(Protocol):
    def terminate(self) -> Any: ...


@runtime_checkable
class _CloseableConnection(Protocol):
    def close(self) -> Any: ...


def _resolve_pool_broker_target(broker: object) -> PoolBrokerTransport:
    """Unwrap a session broker and validate the underlying lease transport or protocol."""
    if isinstance(broker, _BaseSHMSessionBroker):
        return broker.transport
    if isinstance(broker, (SyncSHMBrokerTransport, AsyncSHMBrokerTransport)):
        return broker
    if isinstance(broker, SyncBrokerLeaseSource) and callable(broker.acquire) and callable(broker.quarantine):
        return cast("PoolBrokerTransport", broker)
    msg = (
        f"Unsupported broker type {type(broker).__name__!r}: expected "
        "SyncSHMBrokerTransport, AsyncSHMBrokerTransport, SyncBrokerLeaseSource, "
        "AsyncBrokerLeaseSource, or a session broker wrapping one"
    )
    raise TypeError(msg)


def _validate_pool_bounds(pool_size: int | None, max_overflow: int | None) -> tuple[int, int]:
    resolved_size = _DEFAULT_POOL_SIZE if pool_size is None else pool_size
    resolved_overflow = _DEFAULT_MAX_OVERFLOW if max_overflow is None else max_overflow
    if isinstance(resolved_size, bool) or not isinstance(resolved_size, int) or resolved_size < 0:
        msg = f"pool_size must be an integer >= 0 (got {resolved_size!r})"
        raise ImproperConfigurationError(msg)
    if isinstance(resolved_overflow, bool) or not isinstance(resolved_overflow, int) or resolved_overflow < -1:
        msg = f"max_overflow must be an integer >= -1 (got {resolved_overflow!r})"
        raise ImproperConfigurationError(msg)
    return resolved_size, resolved_overflow


def broker_creator(
    url: str,
    *,
    broker: LeaseBroker | PoolBrokerInput | None,
    share_pool: bool = False,
    is_async: bool = False,
    connect_fn: Callable[[], Any] | None = None,
    **connect_kwargs: Any,
) -> Callable[[], Any]:
    """Build a zero-argument SQLAlchemy connection creator bound to ``url`` and ``broker``."""
    if broker is None:
        raise ImproperConfigurationError("broker_creator requires a configured broker transport or session broker")
    if not url or not url.strip():
        raise ImproperConfigurationError("broker_creator requires a non-empty database URL")

    resolved_broker: LeaseBroker | PoolBrokerTransport = (
        broker if isinstance(broker, LeaseBroker) else _resolve_pool_broker_target(broker)
    )

    if connect_fn is not None:
        return connect_fn

    conn_kwargs = dict(connect_kwargs)
    conn_kwargs.setdefault("lease_managed", True)
    if is_async:
        dialect_name = url.split(":", 1)[0].split("+", 1)[0].lower() if ":" in url else None
        module = SQLAlchemyAsyncDBAPI(dialect=dialect_name)
        return lambda: module.connect(url, broker=resolved_broker, share_pool=share_pool, **conn_kwargs)

    return lambda: SyncDBAPIConnection(url, broker=resolved_broker, share_pool=share_pool, **conn_kwargs)


class SyncBrokerPool(Pool):
    """Synchronous SQLAlchemy ``Pool`` leasing connections per config ``pool_key()`` partition."""

    _bound_broker: ClassVar[PoolBrokerInput | None] = None
    _bound_config: ClassVar[Any] = None
    _bound_url: ClassVar[str | None] = None
    _bound_pool_key: ClassVar[str | None] = None
    _bound_worker_id: ClassVar[int | None] = None
    _bound_acquire_timeout_ms: ClassVar[int | None] = None
    _bound_on_rollback: ClassVar[Callable[[Any], None] | None] = None
    _bound_on_dispose: ClassVar[Callable[[Any], None] | None] = None
    _bound_counter: ClassVar[int] = 0
    _bound_lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(
        self,
        creator: Callable[..., Any] | None = None,
        pool_size: int | None = None,
        max_overflow: int | None = None,
        *,
        broker: PoolBrokerInput | None = None,
        config: Any = None,
        url: str | None = None,
        pool_key: str | None = None,
        worker_id: int | None = None,
        acquire_timeout_ms: int | None = None,
        on_rollback: Callable[[Any], None] | None = None,
        on_dispose: Callable[[Any], None] | None = None,
        reset_on_return: Any = True,
        **pool_kw: Any,
    ) -> None:
        cls = type(self)
        resolved_broker = broker if broker is not None else cls._bound_broker
        resolved_config = config if config is not None else cls._bound_config
        resolved_url = url if url is not None else cls._bound_url
        resolved_key = pool_key if pool_key is not None else cls._bound_pool_key
        resolved_worker = worker_id if worker_id is not None else cls._bound_worker_id
        resolved_timeout = acquire_timeout_ms if acquire_timeout_ms is not None else cls._bound_acquire_timeout_ms
        resolved_on_rollback = on_rollback if on_rollback is not None else cls._bound_on_rollback
        resolved_on_dispose = on_dispose if on_dispose is not None else cls._bound_on_dispose

        if resolved_broker is None:
            raise ImproperConfigurationError("SyncBrokerPool requires a configured broker transport or session broker")

        target = _resolve_pool_broker_target(resolved_broker)
        resolved_size, resolved_overflow = _validate_pool_bounds(pool_size, max_overflow)

        if resolved_config is None and resolved_url:
            try:
                resolved_config = DatabaseRegistry.parse_url(resolved_url, broker=target)
            except ValueError:
                resolved_config = None

        partition_key = resolved_key
        if not partition_key and isinstance(resolved_config, _HasPoolKey):
            formatted = self._format_pool_key(resolved_config.pool_key())
            if formatted:
                partition_key = formatted
        if not partition_key and resolved_url:
            decoded_url = unquote(resolved_url)
            is_memory = (
                ":memory:" in decoded_url or "mode=memory" in decoded_url or decoded_url.rstrip("/").endswith("memory:")
            )
            partition_key = f"{resolved_url}#pool-{id(self)}" if is_memory else resolved_url
        if not partition_key:
            raise ImproperConfigurationError("SyncBrokerPool requires a config, url, or explicit pool_key")

        resolved_creator = creator
        if resolved_creator is None:
            if not resolved_url:
                raise ImproperConfigurationError("SyncBrokerPool requires a creator callable or database url")
            resolved_creator = broker_creator(
                resolved_url,
                broker=target,
                is_async=self._is_asyncio,
            )

        self._broker: PoolBrokerInput = resolved_broker
        self._target: PoolBrokerTransport = target
        self._target_acquire_is_async: bool = isinstance(target, AsyncSHMBrokerTransport) or (
            not isinstance(target, SyncSHMBrokerTransport) and is_coroutine_callable(target.acquire)
        )
        self._target_quarantine_is_async: bool = isinstance(target, AsyncSHMBrokerTransport) or (
            not isinstance(target, SyncSHMBrokerTransport) and is_coroutine_callable(target.quarantine)
        )
        self._config: Any = resolved_config
        self._url = resolved_url
        self._partition_key = partition_key
        self._pool_key_override = resolved_key
        self._worker_id = resolved_worker
        self._acquire_timeout_ms = resolved_timeout
        self._on_rollback = resolved_on_rollback
        self._on_dispose = resolved_on_dispose
        self._pool_size_arg: int | None = pool_size
        self._max_overflow_arg: int | None = max_overflow
        self._pool_size: int = resolved_size
        self._max_overflow: int = resolved_overflow
        self._lease_lock = threading.Lock()
        self._register_lock = threading.Lock()
        self._partition_registered = False
        self._dispose_epoch: int = 0
        self._idle_entries: deque[ConnectionPoolEntry] = deque()
        self._entry_leases: dict[int, tuple[ConnectionPoolEntry, Any]] = {}

        super().__init__(resolved_creator, reset_on_return=reset_on_return, **pool_kw)
        if "_dispatch" not in pool_kw:
            sa_event.listen(self, "invalidate", SyncBrokerPool._on_connection_invalidate)
            if resolved_on_rollback is not None:

                def _on_reset(dbapi_connection: Any, connection_record: Any, reset_state: Any) -> None:
                    _ = (connection_record, reset_state)
                    resolved_on_rollback(dbapi_connection)

                sa_event.listen(self, "reset", _on_reset)

    @property
    def partition_key(self) -> str:
        """Return the broker partition identifier bound to this pool."""
        return self._partition_key

    @classmethod
    def bind_class(
        cls,
        *,
        broker: PoolBrokerInput | None,
        config: Any = None,
        url: str | None = None,
        pool_key: str | None = None,
        worker_id: int | None = None,
        acquire_timeout_ms: int | None = None,
        on_rollback: Callable[[Any], None] | None = None,
        on_dispose: Callable[[Any], None] | None = None,
    ) -> type[SyncBrokerPool]:
        """Bind broker parameters onto a subclass compatible with SQLAlchemy's ``poolclass`` API."""
        if broker is None:
            raise ImproperConfigurationError("SyncBrokerPool.bind_class requires a non-None broker")
        _resolve_pool_broker_target(broker)
        with SyncBrokerPool._bound_lock:
            SyncBrokerPool._bound_counter += 1
            sub_name = f"{cls.__name__}Bound{SyncBrokerPool._bound_counter}"
        bound_cls: Any = type(
            sub_name,
            (cls,),
            {
                "_bound_broker": broker,
                "_bound_config": config,
                "_bound_url": url,
                "_bound_pool_key": pool_key,
                "_bound_worker_id": worker_id,
                "_bound_acquire_timeout_ms": acquire_timeout_ms,
                "_bound_on_rollback": staticmethod(on_rollback) if on_rollback is not None else None,
                "_bound_on_dispose": staticmethod(on_dispose) if on_dispose is not None else None,
            },
        )
        return cast("type[SyncBrokerPool]", bound_cls)

    def status(self) -> str:
        """Return human-readable pool status including active lease and idle connection counts."""
        with self._lease_lock:
            leased = len(self._entry_leases)
            idle = len(self._idle_entries)
        return f"{type(self).__name__}(partition={self._partition_key!r}, active_leases={leased}, idle={idle})"

    def recreate(self) -> SyncBrokerPool:
        """Return a freshly initialized copy of this pool preserving broker configuration."""
        return self.__class__(
            self._creator,
            pool_size=self._pool_size_arg,
            max_overflow=self._max_overflow_arg,
            broker=self._broker,
            config=self._config,
            url=self._url,
            pool_key=self._pool_key_override or self._partition_key,
            worker_id=self._worker_id,
            acquire_timeout_ms=self._acquire_timeout_ms,
            on_rollback=self._on_rollback,
            on_dispose=self._on_dispose,
            recycle=self._recycle,
            echo=self.echo,
            logging_name=self._orig_logging_name,
            reset_on_return=self._reset_on_return,
            pre_ping=self._pre_ping,
            _dispatch=self.dispatch,
            dialect=self._dialect,
        )

    def dispose(self) -> None:
        """Close idle pooled connections while leaving checked-out connections active until returned."""
        with self._lease_lock:
            self._dispose_epoch += 1
            idle_entries = list(self._idle_entries)
            self._idle_entries.clear()
        for entry in idle_entries:
            self._close_entry_safely(entry)

    @staticmethod
    def _format_pool_key(raw_key: Any) -> str | None:
        if raw_key is None:
            return None
        if isinstance(raw_key, tuple):
            return "|".join(str(part) for part in raw_key)
        rendered = str(raw_key)
        return rendered if rendered else None

    @staticmethod
    def _await_if_needed(value: Any) -> Any:
        if isinstance(value, Awaitable):
            if not in_greenlet():
                if isinstance(value, Coroutine):
                    value.close()
                msg = "Async broker operations in SQLAlchemy pools must execute within an async greenlet context"
                raise ImproperConfigurationError(msg)
            return await_only(value)
        return value

    @staticmethod
    def _has_running_loop() -> bool:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return False
        return True

    @staticmethod
    def _run_coro_sync(coro: Coroutine[Any, Any, Any]) -> Any:
        if SyncBrokerPool._has_running_loop():
            coro.close()
            msg = (
                "Async broker operations cannot block an active event loop outside greenlet; "
                "dispose inside an async greenlet or use SyncSHMBrokerTransport / SyncBrokerLeaseSource"
            )
            raise ImproperConfigurationError(msg)

        async def _runner() -> Any:
            return await coro

        return run_(_runner)()

    @staticmethod
    def _on_connection_invalidate(
        dbapi_connection: Any,
        connection_record: Any,
        exception: BaseException | None,
    ) -> None:
        if connection_record is None:
            return
        pool_ref = connection_record.info.pop("vtb_broker_pool", None)
        if pool_ref is not None:
            pool_ref._handle_invalidate(dbapi_connection, connection_record, exception)

    def _transport_target(self) -> PoolBrokerTransport:
        return self._target

    def _register_partition(self, target: PoolBrokerTransport) -> None:
        if not isinstance(target, (SyncSHMBrokerTransport, AsyncSHMBrokerTransport)):
            return
        pool_size = self._pool_size_arg
        if pool_size is None and isinstance(self._config, _HasPoolSize):
            pool_size = self._config.pool_size
        max_overflow = self._max_overflow_arg
        if max_overflow is None and isinstance(self._config, _HasMaxOverflow):
            max_overflow = self._config.max_overflow
        target.register_partition(
            self._partition_key,
            pool_size=pool_size if isinstance(pool_size, int) and not isinstance(pool_size, bool) else None,
            max_overflow=max_overflow if isinstance(max_overflow, int) and not isinstance(max_overflow, bool) else None,
        )

    def _ensure_partition_registered(self, target: PoolBrokerTransport) -> None:
        if self._partition_registered:
            return
        with self._register_lock:
            if self._partition_registered:
                return
            self._register_partition(target)
            self._partition_registered = True

    def _acquire_partition_lease(self) -> Any:
        target = self._target
        self._ensure_partition_registered(target)

        worker = self._worker_id if self._worker_id is not None else _CACHED_PID
        if isinstance(target, AsyncSHMBrokerTransport):
            if self._is_asyncio or in_greenlet():
                if not in_greenlet():
                    msg = "AsyncSHMBrokerTransport requires an async greenlet for acquire()"
                    raise InterfaceError(msg)
                return await_only(
                    target.acquire(
                        worker_id=worker,
                        timeout_ms=self._acquire_timeout_ms,
                        bind_key=self._partition_key,
                    )
                )
            raise InterfaceError(
                "AsyncSHMBrokerTransport requires an async greenlet or SyncSHMBrokerTransport for synchronous acquire"
            )
        if isinstance(target, SyncSHMBrokerTransport):
            if self._is_asyncio and in_greenlet():
                return await_only(
                    SyncPool.default().submit_async(
                        target.acquire,
                        worker_id=worker,
                        timeout_ms=self._acquire_timeout_ms,
                        bind_key=self._partition_key,
                    )
                )
            return target.acquire(
                worker_id=worker,
                timeout_ms=self._acquire_timeout_ms,
                bind_key=self._partition_key,
            )
        if self._target_acquire_is_async:
            if not in_greenlet():
                msg = "Async broker operations in SQLAlchemy pools must execute within an async greenlet context"
                raise ImproperConfigurationError(msg)
            return await_only(
                cast("AsyncBrokerLeaseSource", target).acquire(bind_key=self._partition_key, worker_id=worker)
            )
        sync_target = cast("SyncBrokerLeaseSource", target)
        if self._is_asyncio and in_greenlet():
            return await_only(
                SyncPool.default().submit_async(
                    sync_target.acquire,
                    bind_key=self._partition_key,
                    worker_id=worker,
                )
            )
        return sync_target.acquire(bind_key=self._partition_key, worker_id=worker)

    def _release_lease(self, lease: Any) -> None:
        if isinstance(lease, SyncConnectionLease):
            lease.release()
            return
        if isinstance(lease, AsyncConnectionLease):
            if in_greenlet():
                await_only(lease.release())
            else:
                lease.release_sync()
            return
        if not in_greenlet():
            if isinstance(lease, _SyncTeardownLease) and callable(lease.release_sync):
                lease.release_sync()
                return
            if isinstance(self._target, AsyncSHMBrokerTransport):
                raise InterfaceError(
                    "AsyncSHMBrokerTransport requires an async greenlet or SyncSHMBrokerTransport for synchronous release"
                )
        if isinstance(lease, _ReleasableLease) and callable(lease.release):
            if not in_greenlet() and is_coroutine_callable(lease.release):
                msg = "Async broker operations in SQLAlchemy pools must execute within an async greenlet context"
                raise ImproperConfigurationError(msg)
            self._await_if_needed(lease.release())
            return
        if isinstance(lease, _HasLeaseId):
            if isinstance(self._target, AsyncSHMBrokerTransport):
                if not in_greenlet():
                    msg = "Async broker operations in SQLAlchemy pools must execute within an async greenlet context"
                    raise ImproperConfigurationError(msg)
                await_only(self._target.release(lease.lease_id))
            elif isinstance(self._target, SyncSHMBrokerTransport):
                self._target.release(lease.lease_id)

    def _quarantine_lease(self, lease: Any, *, allow_sync_fallback: bool = False) -> None:
        target = self._target
        if self._target_quarantine_is_async:
            async_target = cast("AsyncSHMBrokerTransport | AsyncBrokerLeaseSource", target)
            if not in_greenlet():
                if allow_sync_fallback:
                    if self._has_running_loop():
                        msg = (
                            "Async broker operations cannot block an active event loop outside greenlet; "
                            "dispose inside an async greenlet or use SyncSHMBrokerTransport / SyncBrokerLeaseSource"
                        )
                        raise ImproperConfigurationError(msg)
                    self._run_coro_sync(cast("Coroutine[Any, Any, Any]", async_target.quarantine(lease)))
                    return
                msg = "Async broker operations in SQLAlchemy pools must execute within an async greenlet context"
                raise ImproperConfigurationError(msg)
            await_only(async_target.quarantine(lease))
            return
        cast("SyncSHMBrokerTransport | SyncBrokerLeaseSource", target).quarantine(lease)

    def _close_entry_safely(self, entry: ConnectionPoolEntry) -> None:
        conn = entry.dbapi_connection
        if conn is None:
            return
        try:
            if self._is_asyncio and not in_greenlet():
                if isinstance(conn, _TerminableConnection) and callable(conn.terminate):
                    conn.terminate()
                elif not (isinstance(conn, _CloseableConnection) and is_coroutine_callable(conn.close)):
                    entry.close()
                cast("Any", entry).dbapi_connection = None
                return
            entry.close()
        except Exception as exc:
            logger.debug("Ignored entry close failure while closing broker pool entry: %s", exc)

    def _handle_invalidate(
        self,
        dbapi_connection: Any,
        connection_record: Any,
        exception: BaseException | None,
    ) -> None:
        """Quarantine active leases if SQLAlchemy invalidates a checked-out connection record."""
        _ = dbapi_connection
        if connection_record is None:
            return
        with self._lease_lock:
            entry_pair = self._entry_leases.pop(id(connection_record), None)
        if entry_pair is None:
            return
        _, lease = entry_pair
        if exception is not None:
            self._quarantine_lease(lease, allow_sync_fallback=True)
            if self._on_dispose is not None:
                self._on_dispose(lease)
        else:
            self._release_lease(lease)

    def _do_get(self) -> ConnectionPoolEntry:
        """Acquire a SHM broker lease and reuse an idle connection entry or open a new one."""
        lease = self._acquire_partition_lease()
        entry: ConnectionPoolEntry | None = None
        while True:
            with self._lease_lock:
                if not self._idle_entries:
                    break
                candidate = self._idle_entries.popleft()
            if candidate.dbapi_connection is not None:
                entry = candidate
                break

        if entry is None:
            try:
                entry = self._create_connection()
            except BaseException:
                self._quarantine_lease(lease, allow_sync_fallback=True)
                if self._on_dispose is not None:
                    self._on_dispose(lease)
                raise

        with self._lease_lock:
            self._entry_leases[id(entry)] = (entry, lease)
            checkout_epoch = self._dispose_epoch
        entry.info["vtb_broker_lease"] = lease
        entry.info["vtb_broker_pool"] = self
        entry.info["vtb_dispose_epoch"] = checkout_epoch
        return entry

    def _do_return_conn(self, record: ConnectionPoolEntry) -> None:
        """Release the active lease and return healthy connections to the idle pool."""
        record.info.pop("vtb_broker_pool", None)
        record.info.pop("vtb_broker_lease", None)
        entry_epoch = record.info.pop("vtb_dispose_epoch", None)
        with self._lease_lock:
            entry_pair = self._entry_leases.pop(id(record), None)
            current_epoch = self._dispose_epoch

        if entry_pair is not None:
            _, lease = entry_pair
            try:
                self._release_lease(lease)
            except BaseException:
                self._close_entry_safely(record)
                raise

        if record.dbapi_connection is None or entry_epoch != current_epoch:
            self._close_entry_safely(record)
            return

        keep_idle = False
        with self._lease_lock:
            if self._dispose_epoch == current_epoch and (
                self._pool_size == 0 or len(self._idle_entries) < self._pool_size
            ):
                self._idle_entries.append(record)
                keep_idle = True
        if not keep_idle:
            self._close_entry_safely(record)


class AsyncBrokerPool(SyncBrokerPool):
    """Asynchronous SQLAlchemy ``Pool`` coordinating async greenlet checkouts with SHM broker leases."""

    _dialect: _ConnDialect | Dialect = _AsyncConnDialect()

    @hybridproperty
    def _is_asyncio(self) -> bool:
        """Report that AsyncBrokerPool coordinates asynchronous greenlet connections."""
        return True

    def __init__(
        self,
        creator: Callable[..., Any] | None = None,
        pool_size: int | None = None,
        max_overflow: int | None = None,
        *,
        broker: PoolBrokerInput | None = None,
        config: Any = None,
        url: str | None = None,
        pool_key: str | None = None,
        worker_id: int | None = None,
        acquire_timeout_ms: int | None = None,
        on_rollback: Callable[[Any], None] | None = None,
        on_dispose: Callable[[Any], None] | None = None,
        reset_on_return: Any = True,
        **pool_kw: Any,
    ) -> None:
        """Initialize an asynchronous broker-backed SQLAlchemy connection pool."""
        super().__init__(
            creator,
            pool_size=pool_size,
            max_overflow=max_overflow,
            broker=broker,
            config=config,
            url=url,
            pool_key=pool_key,
            worker_id=worker_id,
            acquire_timeout_ms=acquire_timeout_ms,
            on_rollback=on_rollback,
            on_dispose=on_dispose,
            reset_on_return=reset_on_return,
            **pool_kw,
        )
