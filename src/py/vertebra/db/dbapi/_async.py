"""Standalone asynchronous PEP 249 DB-API 2.0 connection and module."""

import inspect
import logging
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from typing import Any, Protocol, Self, cast

from vertebra.db.dbapi._sync import (
    InterfaceError,
    ProgrammingError,
    _BaseDBAPIConnection,
    _BaseDBAPIModule,
    _connect_error,
)
from vertebra.db.driver._common import BaseDatabaseConfig
from vertebra.db.registry import AnyDatabaseConfig, DatabaseRegistry
from vertebra.utils.concurrency import shield_cleanup

_logger = logging.getLogger(__name__)

__all__ = (
    "AsyncDBAPIConnection",
    "AsyncDBAPIModule",
    "AsyncSQLDriverProtocol",
    "async_connect",
)


class AsyncSQLDriverProtocol(Protocol):
    """Protocol describing asynchronous Vertebra SQL drivers consumed by AsyncDBAPIConnection."""

    dialect: str
    closed: bool

    def cursor(self, *, lazy_begin: bool = False) -> Any:
        """Create an asynchronous PEP 249 cursor for this driver."""
        ...

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> int:
        """Execute a statement asynchronously and return affected row count."""
        ...

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
    ) -> int:
        """Execute a statement asynchronously across parameter sets and return affected row count."""
        ...

    async def begin(self) -> None:
        """Begin a native asynchronous transaction."""
        ...

    async def commit(self) -> None:
        """Commit the active asynchronous transaction."""
        ...

    async def rollback(self) -> None:
        """Roll back the active asynchronous transaction."""
        ...

    async def close(self) -> None:
        """Close the underlying asynchronous driver."""
        ...


class _DeferredBeginAsyncCursor:
    """Async PEP 249 cursor wrapper deferring ``begin()`` and native cursor construction until execution."""

    __slots__ = ("_arraysize", "_closed", "_conn", "_cursor", "_factory")

    def __init__(self, conn: "AsyncDBAPIConnection", factory: Callable[..., Any]) -> None:
        self._conn = conn
        self._factory = factory
        self._cursor: Any = None
        self._closed = False
        self._arraysize = 1

    @property
    def description(self) -> Any:
        """Return column descriptions from the underlying cursor, or ``None`` before execution."""
        return self._cursor.description if self._cursor is not None else None

    @property
    def rowcount(self) -> int:
        """Return affected or fetched row count from the underlying cursor, or ``-1``."""
        return int(self._cursor.rowcount) if self._cursor is not None else -1

    @property
    def lastrowid(self) -> Any:
        """Return last inserted row ID from the underlying cursor, or ``None``."""
        return getattr(self._cursor, "lastrowid", None) if self._cursor is not None else None

    @property
    def arraysize(self) -> int:
        """Return the cursor fetch array size."""
        return int(self._cursor.arraysize) if self._cursor is not None else self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        """Set the cursor fetch array size."""
        self._arraysize = value
        if self._cursor is not None:
            self._cursor.arraysize = value

    @property
    def closed(self) -> bool:
        """Return whether this cursor has been closed."""
        return self._closed or bool(getattr(self._cursor, "closed", False))

    def __getattr__(self, name: str) -> Any:
        if self._cursor is not None:
            return getattr(self._cursor, name)
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    async def execute(
        self,
        operation: str,
        parameters: Sequence[Any] | Mapping[str, Any] | str | None = None,
    ) -> Any:
        """Begin a transaction if inactive, construct the native cursor, and execute ``operation``."""
        cursor = await self._ensure_cursor()
        if parameters is None:
            return await cursor.execute(operation)
        return await cursor.execute(operation, parameters)

    async def executemany(
        self,
        operation: str,
        seq_of_parameters: Sequence[Any],
    ) -> Any:
        """Begin a transaction if inactive, construct the native cursor, and execute ``operation`` across sets."""
        cursor = await self._ensure_cursor()
        return await cursor.executemany(operation, seq_of_parameters)

    async def fetchone(self) -> Any:
        """Fetch the next row from the underlying cursor, or ``None`` if unexecuted."""
        if self._closed:
            raise InterfaceError("Cannot operate on a closed cursor.")
        if self._cursor is None:
            return None
        return await self._cursor.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[Any]:
        """Fetch up to ``size`` rows from the underlying cursor."""
        if self._closed:
            raise InterfaceError("Cannot operate on a closed cursor.")
        if self._cursor is None:
            if size is not None and size < 0:
                raise ProgrammingError("fetchmany size must be >= 0")
            return []
        if size is not None:
            return list(await self._cursor.fetchmany(size))
        return list(await self._cursor.fetchmany())

    async def fetchall(self) -> list[Any]:
        """Fetch all remaining rows from the underlying cursor."""
        if self._closed:
            raise InterfaceError("Cannot operate on a closed cursor.")
        if self._cursor is None:
            return []
        return list(await self._cursor.fetchall())

    async def close(self) -> None:
        """Close the underlying cursor if created and mark this wrapper closed."""
        if not self._closed:
            self._closed = True
            if self._cursor is not None:
                res = self._cursor.close()
                if inspect.isawaitable(res):
                    await res

    async def aclose(self) -> None:
        """Close the cursor asynchronously (delegates to ``close()``)."""
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Any:
        row = await self.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        await self.close()

    async def _reset_cursor(self) -> None:
        if self._cursor is not None:
            try:
                close_fn = getattr(self._cursor, "close", None)
                if callable(close_fn):
                    res = close_fn()
                    if inspect.isawaitable(res):
                        await res
            finally:
                self._cursor = None

    async def _ensure_cursor(self) -> Any:
        if self._closed:
            raise InterfaceError("Cannot operate on a closed cursor.")
        if self._conn.closed:
            raise InterfaceError("Cannot operate on a closed connection.")
        began = False
        if self._conn.autocommit:
            if self._conn._transaction_open():
                await self._conn.commit()
                await self._reset_cursor()
        elif not self._conn._in_transaction:
            await self._conn.begin()
            began = True
            await self._reset_cursor()
        if self._cursor is None:
            try:
                raw = self._factory()
                if inspect.isawaitable(raw):
                    raw = await raw
            except BaseException:
                if began:
                    try:
                        await shield_cleanup(self._conn.rollback())
                    except Exception:
                        _logger.debug(
                            "Rollback failed after cursor creation error; preserving original exception",
                            exc_info=True,
                        )
                raise
            if self._arraysize != 1 and hasattr(raw, "arraysize"):
                raw.arraysize = self._arraysize
            self._cursor = raw
        return self._cursor


class AsyncDBAPIConnection(_BaseDBAPIConnection[AsyncSQLDriverProtocol]):
    """Standalone asynchronous PEP 249 connection backed by Vertebra async drivers."""

    __slots__ = ("cursor",)

    def __init__(
        self,
        url: str | BaseDatabaseConfig | None = None,
        *,
        driver: Any = None,
        broker: Any = None,
        share_pool: bool = True,
        lease_managed: bool = False,
        autocommit: bool | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize an asynchronous PEP 249 connection.

        Args:
            url: Non-empty database URL or typed database configuration.
            driver: Optional pre-built asynchronous driver. Ownership transfers to
                this connection, so ``close()`` closes the supplied driver.
            broker: Optional shared-memory lease broker.
            share_pool: When ``True`` and no ``driver`` or custom ``broker`` is
                supplied, reuse the shared registry driver (which ``close()``
                leaves open). When ``False``, build a private driver owned and
                closed by this connection.
            lease_managed: When ``True``, bypass shared registry reuse and build
                a private driver for pool-managed leases.
            autocommit: Explicit autocommit mode override.
            **kwargs: Engine-specific configuration overrides.
        """
        self._init_connection(
            url,
            driver=driver,
            broker=broker,
            share_pool=share_pool,
            lease_managed=lease_managed,
            autocommit=autocommit,
            connect_kwargs=kwargs,
            driver_builder=self._build_driver,
        )

    @property
    def driver(self) -> AsyncSQLDriverProtocol | None:
        """Return the active asynchronous driver."""
        return self._driver

    def __getattr__(self, name: str) -> Any:
        if self._driver is not None and hasattr(self._driver, name):
            return getattr(self._driver, name)
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    async def begin(self) -> None:
        """Begin a native transaction when implicit commit is disabled."""
        self._require_open()
        if self._autocommit:
            if self._in_transaction:
                await self.commit()
            return
        if self._transaction_open():
            self._in_transaction = True
            return
        if self._driver is not None and hasattr(self._driver, "begin"):
            await self._driver.begin()
            self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active asynchronous transaction."""
        self._require_open()
        try:
            if self._driver is not None and hasattr(self._driver, "commit"):
                await self._driver.commit()
        finally:
            self._in_transaction = False
            if self._autocommit and not self.closed:
                object.__setattr__(self, "cursor", self._bound_cursor())

    async def rollback(self) -> None:
        """Roll back the active asynchronous transaction."""
        self._require_open()
        try:
            if self._driver is not None and hasattr(self._driver, "rollback"):
                await self._driver.rollback()
        finally:
            self._in_transaction = False
            if self._autocommit and not self.closed:
                object.__setattr__(self, "cursor", self._bound_cursor())

    async def __aenter__(self) -> Self:
        """Enter asynchronous connection context."""
        self._require_open()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit asynchronous connection context, committing or rolling back transaction."""
        if exc_type is not None:
            await self.rollback()
        else:
            await self.commit()

    async def close(self) -> None:
        """Close the asynchronous driver connection."""
        if not self.closed:
            try:
                if self._transaction_open():
                    if self._autocommit:
                        await self.commit()
                    else:
                        await self.rollback()
            finally:
                self._in_transaction = False
                if self._owns_driver and self._driver is not None and hasattr(self._driver, "close"):
                    await self._driver.close()
                self.closed = True
                self.cursor = self._closed_cursor

    async def aclose(self) -> None:
        """Close the asynchronous driver connection (delegates to ``close()``)."""
        await self.close()

    def _bound_cursor(self) -> Callable[..., Any]:
        """Return the callable stored in ``cursor`` for the current autocommit and transaction state."""
        if self._autocommit and self._driver_cursor is not None and self._transaction_open():
            return self._begin_routed_cursor
        return super()._bound_cursor()

    def _begin_routed_cursor(self, *args: Any, **kwargs: Any) -> _DeferredBeginAsyncCursor:
        """Return a deferred-begin async cursor wrapper synchronously for begin-routed dialects."""
        base_factory = cast("Callable[..., Any]", self._driver_cursor)
        factory = partial(base_factory, *args, **kwargs) if (args or kwargs) else base_factory
        return _DeferredBeginAsyncCursor(self, factory)

    def _session_routed_cursor(self) -> Any:
        """Return a transactional async cursor, deferring session pinning via ``begin()`` when unpinned."""
        factory = cast("Callable[..., Any]", self._driver_cursor)
        try:
            return factory(lazy_begin=True)
        except InterfaceError:
            begin_fn = getattr(self._driver, "begin", None)
            if not callable(begin_fn) or self._in_transaction:
                raise
            return _DeferredBeginAsyncCursor(self, partial(factory, lazy_begin=True))

    @staticmethod
    def _build_async_driver_for_config(
        config: AnyDatabaseConfig | BaseDatabaseConfig,
        registry: DatabaseRegistry,
    ) -> Any:
        build_fn = getattr(config, "build_async_driver", None)
        if not callable(build_fn):
            msg = f"{type(config).__name__} does not support asynchronous DBAPI connections"
            raise InterfaceError(msg)
        return build_fn(registry)

    @staticmethod
    def _build_driver(
        config: AnyDatabaseConfig | BaseDatabaseConfig,
        *,
        broker: Any,
        share_pool: bool,
        lease_managed: bool,
    ) -> tuple[Any, bool]:
        """Construct or acquire an asynchronous driver for config inside PEP 249 error translation."""
        try:
            has_shared_key = config.pool_key() is not None
            has_custom_broker = broker is not None and broker is not DatabaseRegistry._DEFAULT_BROKER
            if share_pool and not lease_managed and has_shared_key and not has_custom_broker:
                driver = DatabaseRegistry.default().get_shared_driver(config)
                return driver, False
            target_registry = DatabaseRegistry(broker=None if lease_managed else broker)
            driver = AsyncDBAPIConnection._build_async_driver_for_config(config, target_registry)
        except Exception as exc:
            mapped = _connect_error(exc)
            if mapped is None:
                raise
            raise mapped from exc
        else:
            return driver, True


class AsyncDBAPIModule(_BaseDBAPIModule):
    """Standalone asynchronous DBAPI module adapter returning AsyncDBAPIConnection instances."""

    def connect(self, *args: Any, **kwargs: Any) -> AsyncDBAPIConnection:
        """Open a standalone AsyncDBAPIConnection instance with a required URL."""
        return AsyncDBAPIConnection(self._extract_connect_url(args, kwargs), **kwargs)


async def async_connect(url: str | BaseDatabaseConfig | None = None, **kwargs: Any) -> AsyncDBAPIConnection:
    """Open a standalone asynchronous PEP 249 DB-API connection."""
    if not isinstance(url, BaseDatabaseConfig) and (not url or not str(url).strip()) and "driver" not in kwargs:
        raise InterfaceError("A non-empty database connection URL is required.")
    return AsyncDBAPIConnection(url, **kwargs)
