"""Synchronous and asynchronous IBM Db2 LUW (DRDA) drivers and connection pools."""

from collections.abc import AsyncGenerator, Generator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, Self, cast, overload

from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.db2.config import DB2Config, resolve_driver_config
from vertebra.db.adapters.db2.core import DB2_DIALECT_TAG, DB2Core
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor, table_to_rows_and_cols
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.driver.pipeline import AsyncSQLPipelineBase, SyncSQLPipelineBase
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.db2._native import (
        AsyncDB2Client,
        AsyncDB2Cursor,
        AsyncDB2LobReader,
        SyncDB2ArrowStream,
        SyncDB2Client,
        SyncDB2Cursor,
        SyncDB2LobReader,
    )
    from vertebra.db.adapters.db2._native import (
        AsyncDB2Pool as NativeAsyncDB2Pool,
    )
    from vertebra.db.adapters.db2._native import (
        SyncDB2Pool as NativeSyncDB2Pool,
    )
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "AsyncDB2Driver",
    "AsyncDB2Pipeline",
    "AsyncDB2Pool",
    "SyncDB2Driver",
    "SyncDB2Pipeline",
    "SyncDB2Pool",
)


class _DB2ClientShape(Protocol):
    """Minimal native Db2 client attributes and zero-I/O telemetry methods inspected by ``_DB2DriverBase``."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    @property
    def cancel_supported(self) -> bool:
        """Return whether the server provided a DRDA interrupt token for query cancellation."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared-statement cache telemetry counters."""
        ...


class _DB2PoolShape(Protocol):
    """Minimal pool metric attributes inspected by ``_DB2DriverBase``."""

    @property
    def min_size(self) -> int:
        """Return the minimum pool size."""
        ...

    @property
    def max_size(self) -> int:
        """Return the maximum pool size."""
        ...

    @property
    def size(self) -> int:
        """Return the current total pool size."""
        ...

    @property
    def idle_size(self) -> int:
        """Return the current idle connection count."""
        ...

    @property
    def borrowed_size(self) -> int:
        """Return the current borrowed connection count."""
        ...

    @property
    def closed(self) -> bool:
        """Return whether the pool is closed."""
        ...


class _DB2DriverBase[ClientT: _DB2ClientShape](CommonDriverMixin[DB2Config]):
    """Shared dialect metadata, state accessors, and telemetry helpers for Db2 drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "db2"
    dialect_tag: ClassVar[int] = DB2_DIALECT_TAG

    _client: ClientT | None
    _in_transaction: bool
    _owns_pool: bool
    _pool: Any

    def __init__(
        self,
        config: DB2Config,
        *,
        broker: "DriverBroker | None" = None,
        client: ClientT | None = None,
        pool: _DB2PoolShape | None = None,
        owns_pool: bool = False,
    ) -> None:
        """Initialize shared non-I/O Db2 driver state."""
        super().__init__(config, broker=broker)
        object.__setattr__(self, "_client", client)
        object.__setattr__(self, "_in_transaction", False)
        object.__setattr__(self, "_pool", pool)
        object.__setattr__(self, "_owns_pool", owns_pool)

    @property
    def in_transaction(self) -> bool:
        """Return ``True`` when an explicit Db2 transaction is active."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    @property
    def cancel_supported(self) -> bool:
        """Return ``True`` when the active Db2 session supports DRDA query interrupts."""
        if self._closed or self._client is None:
            return False
        return bool(self._client.cancel_supported)

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._ensure_open().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared-statement cache telemetry counters."""
        stats = self._ensure_open().statement_cache_stats()
        return dict(stats) if stats is not None else None

    def pool_metrics(self) -> dict[str, int] | None:
        """Return a snapshot of attached pool metrics, or ``None`` for standalone drivers."""
        pool: _DB2PoolShape | None = self._pool
        if pool is None:
            return None
        return {
            "min_size": int(pool.min_size),
            "max_size": int(pool.max_size),
            "size": int(pool.size),
            "idle_size": int(pool.idle_size),
            "borrowed_size": int(pool.borrowed_size),
        }

    def _check_not_closed(self) -> None:
        """Raise ``InterfaceError`` when the driver has already been closed."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise ``InterfaceError`` when closed or detached."""
        self._check_not_closed()
        client = self._client
        if client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return client


class _DB2PoolBase[PoolT]:
    """Shared property accessors for synchronous and asynchronous IBM Db2 pools."""

    __slots__ = ("_config", "_pool")

    _config: DB2Config
    _pool: PoolT

    @property
    def config(self) -> DB2Config:
        """Return the ``DB2Config`` governing this pool."""
        return self._config

    @property
    def native_pool(self) -> PoolT:
        """Return the underlying native Db2 pool instance."""
        return self._pool

    @property
    def min_size(self) -> int:
        """Return the configured minimum pool size."""
        return int(cast("Any", self._pool).min_size)

    @property
    def max_size(self) -> int:
        """Return the configured maximum pool size."""
        return int(cast("Any", self._pool).max_size)

    @property
    def size(self) -> int:
        """Return the current total number of open connections in the pool."""
        return int(cast("Any", self._pool).size)

    @property
    def idle_size(self) -> int:
        """Return the current number of idle pooled connections."""
        return int(cast("Any", self._pool).idle_size)

    @property
    def borrowed_size(self) -> int:
        """Return the current number of checked-out pooled connections."""
        return int(cast("Any", self._pool).borrowed_size)

    @property
    def closed(self) -> bool:
        """Return ``True`` when the pool has been closed."""
        return bool(cast("Any", self._pool).closed)

    def _require_open_pool(self) -> None:
        if self.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)


class SyncDB2Pool(_DB2PoolBase["NativeSyncDB2Pool"]):
    """Synchronous physical IBM Db2 connection pool backed by ``vertebra.db.adapters.db2._native.SyncDB2Pool``."""

    __slots__ = ()

    def __init__(
        self,
        config: DB2Config | str | None = None,
        *,
        native_pool: "NativeSyncDB2Pool | None" = None,
        **overrides: Any,
    ) -> None:
        """Create a synchronous Db2 connection pool from ``config`` or an injected native pool."""
        resolved = resolve_driver_config(config, overrides)
        self._config = resolved
        self._pool = native_pool if native_pool is not None else DB2Core.create_sync_rust_pool(resolved)

    def __enter__(self) -> Self:
        """Enter the synchronous pool context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the pool upon exiting the synchronous context."""
        self.close()

    def acquire(self, *, broker: "DriverBroker | None" = None) -> "SyncDB2Driver":
        """Borrow a pooled connection and return a ``SyncDB2Driver`` bound to this pool."""
        self._require_open_pool()
        resolved_broker = broker if broker is not None else self._config.broker
        client = self._pool.acquire()
        driver = SyncDB2Driver(self._config, broker=resolved_broker, client=client, pool=self)
        if driver.broker is not None:
            try:
                driver._attach_checkout_lease(client)
            except BaseException:
                self._pool.release(client)
                raise
        return driver

    def release(self, driver: "SyncDB2Driver") -> None:
        """Return a borrowed ``SyncDB2Driver`` connection back to the pool."""
        driver.close()

    def close(self) -> None:
        """Close the underlying native Db2 pool idempotently."""
        self._pool.close()

    def _release_client(self, client: "SyncDB2Client") -> None:
        """Return a native client back to the underlying pool."""
        self._pool.release(client)


class SyncDB2Driver(_DB2DriverBase["SyncDB2Client"], SyncDatabaseDriver[DB2Config]):
    """Synchronous IBM Db2 LUW DRDA driver backed by ``vertebra.db.adapters.db2._native.SyncDB2Client``."""

    __slots__ = (
        "_client",
        "_in_transaction",
        "_owns_pool",
        "_pool",
    )

    _client: "SyncDB2Client | None"
    _in_transaction: bool
    _owns_pool: bool
    _pool: SyncDB2Pool | None

    def __init__(
        self,
        config: DB2Config | str | None = None,
        *,
        broker: "DriverBroker | None" = None,
        client: "SyncDB2Client | None" = None,
        pool: SyncDB2Pool | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize a synchronous Db2 driver without performing network I/O."""
        resolved = resolve_driver_config(config, overrides)
        super().__init__(resolved, broker=broker, client=client, pool=pool, owns_pool=False)

    def connect(self) -> Self:
        """Ensure the native ``SyncDB2Client`` is connected and attach any configured broker lease."""
        self._check_not_closed()
        existing = self._client
        if existing is None or existing.closed:
            created = True
            client = DB2Core.create_sync_rust_client(self.config)
            self._client = client
        else:
            created = False
            client = existing
        lease_attached = False
        try:
            if self._broker is not None:
                lease_attached = self._attach_checkout_lease(client)
            client.connect()
        except BaseException:
            if lease_attached:
                client.release_lease()
            if created:
                client.close()
                self._client = None
            raise
        self._closed = False
        return self

    def ping(self) -> bool:
        """Verify server reachability against the active Db2 session."""
        return bool(self._ensure_client().ping())

    def close(self) -> None:
        """Close the driver idempotently, releasing any lease once and returning pooled connections."""
        if self._closed:
            return
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is None:
            return
        if self._broker is not None:
            client.release_lease()
        if self._pool is not None:
            self._pool._release_client(client)
        else:
            client.close()

    def cursor(self, *, lazy_begin: bool = False) -> "SyncDB2Cursor":
        """Return a native PEP 249 ``SyncDB2Cursor`` bound to this driver's client."""
        return self._ensure_client().cursor(lazy_begin=lazy_begin)

    def pipeline(self) -> "SyncDB2Pipeline":
        """Create a synchronous transactional query pipeline bound to this driver."""
        return SyncDB2Pipeline(self)

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        affected = self._ensure_client().execute(sql, parameters)
        return max(int(affected), 0)

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Run a DML statement via the native single-call path and return ``(rowcount, lastrowid)``."""
        rowcount, lastrowid = self._ensure_client().execute_dml(sql, parameters)
        return max(int(rowcount), 0), lastrowid

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets and return total affected rows."""
        client = self._ensure_client()
        if not parameter_sets:
            return 0
        affected = client.execute_many(sql, list(parameter_sets))
        return max(int(affected), 0)

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL via ``fetch_rows`` and return ``(rows, column_names)``."""
        client = self._ensure_client()
        if list_names:
            return client.fetch_rows(sql, parameters, list_names=True)
        return client.fetch_rows(sql, parameters)

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a query returning dicts via ``fetch_dicts`` or hydrated ``schema_type`` instances."""
        client = self._ensure_client()
        if schema_type is None:
            return client.fetch_dicts(sql, parameters)
        rows, columns = client.fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, columns, schema_type)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query via ``fetch_value`` and return the first scalar column."""
        val = self._ensure_client().fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit Db2 transaction with an optional isolation level."""
        client = self._ensure_client()
        if isolation_level is not None:
            client.begin(isolation_level)
        else:
            client.begin()
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active Db2 transaction."""
        client = self._ensure_client()
        try:
            client.commit()
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active Db2 transaction."""
        client = self._ensure_client()
        try:
            client.rollback()
        finally:
            self._in_transaction = False

    def savepoint(self, name: str) -> None:
        """Create a Db2 transaction savepoint."""
        validate_identifier(name, "savepoint")
        self._ensure_client().savepoint(name)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back the active Db2 transaction to ``name``."""
        validate_identifier(name, "savepoint")
        self._ensure_client().rollback_to_savepoint(name)

    def release_savepoint(self, name: str) -> None:
        """Release a Db2 transaction savepoint."""
        validate_identifier(name, "savepoint")
        self._ensure_client().release_savepoint(name)

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and return an ``ArrowCursor``, spilling to ``VTBARROW`` SHM at ``threshold_rows``."""
        raw_cursor: object = self._ensure_client().select_to_arrow(
            sql, parameters, threshold_rows=max(0, int(threshold_rows))
        )
        return _wrap_arrow_cursor(raw_cursor)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an ``ArrowCursor``, PyArrow Table, Polars DataFrame, or row sequence into ``table_name``."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is not None:
            for col in columns:
                validate_identifier(str(col), "column", allow_dots=False)
        rows, cols = table_to_rows_and_cols(data, columns)
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not cols:
            return 0
        col_sql = ", ".join(str(col) for col in cols)
        placeholders = ", ".join("?" for _ in cols)
        sql = f"INSERT INTO {table_name} ({col_sql}) VALUES ({placeholders})"
        return self.execute_many(sql, rows, **kwargs)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 1_024,
        **kwargs: Any,
    ) -> Generator[ArrowCursor]:
        """Execute a query and yield zero-copy ``ArrowCursor`` batches lazily."""
        chunk = max(1, int(batch_size))
        stream = self._ensure_client().stream_arrow_batches(sql, parameters, chunk)
        return _iter_sync_arrow_stream(stream)

    def stream_lob(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        column_index: int = 0,
    ) -> "SyncDB2LobReader":
        """Open a progressive ``SyncDB2LobReader`` for ``column_index``."""
        return self._ensure_client().stream_lob(sql, parameters, column_index)

    def cancel(self) -> None:
        """Send a DRDA interrupt to cancel an in-flight Db2 query."""
        self._check_not_closed()
        if self._client is not None:
            self._client.cancel()

    def _ensure_client(self) -> "SyncDB2Client":
        """Return an open native client, creating it lazily when not yet instantiated."""
        self._check_not_closed()
        client = self._client
        if client is None:
            client = DB2Core.create_sync_rust_client(self.config)
            self._client = client
            if self._broker is not None:
                try:
                    self._attach_checkout_lease(client)
                except BaseException:
                    client.close()
                    self._client = None
                    raise
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return client


def _wrap_arrow_cursor(raw_cursor: object) -> ArrowCursor:
    """Wrap a native ``vertebra._vertebra.ArrowCursor`` into ``vertebra.db.arrow.ArrowCursor``."""
    if isinstance(raw_cursor, ArrowCursor):
        return raw_cursor
    return ArrowCursor(raw_cursor)


def _iter_sync_arrow_stream(stream: "SyncDB2ArrowStream") -> Generator[ArrowCursor]:
    """Yield wrapped ``ArrowCursor`` batches from ``stream`` and guarantee ``stream.close()``."""
    try:
        for batch in stream:
            yield _wrap_arrow_cursor(batch)
    finally:
        stream.close()


class AsyncDB2Pool(_DB2PoolBase["NativeAsyncDB2Pool"]):
    """Asynchronous physical IBM Db2 connection pool backed by ``vertebra.db.adapters.db2._native.AsyncDB2Pool``."""

    __slots__ = ()

    def __init__(
        self,
        config: DB2Config | str | None = None,
        *,
        native_pool: "NativeAsyncDB2Pool | None" = None,
        **overrides: Any,
    ) -> None:
        """Create an asynchronous Db2 connection pool from ``config`` or an injected native pool."""
        resolved = resolve_driver_config(config, overrides)
        self._config = resolved
        self._pool = native_pool if native_pool is not None else DB2Core.create_async_rust_pool(resolved)

    async def __aenter__(self) -> Self:
        """Enter the asynchronous pool context."""
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the pool upon exiting the asynchronous context."""
        await self.close()

    async def acquire(self, *, broker: "DriverBroker | None" = None) -> "AsyncDB2Driver":
        """Borrow a pooled connection and return an ``AsyncDB2Driver`` bound to this pool."""
        self._require_open_pool()
        resolved_broker = broker if broker is not None else self._config.broker
        client = await self._pool.acquire()
        driver = AsyncDB2Driver(self._config, broker=resolved_broker, client=client, pool=self)
        if driver.broker is not None:
            try:
                await driver._attach_checkout_lease_async(client)
            except BaseException:
                await shield_cleanup(self._pool.release(client))
                raise
        return driver

    async def release(self, driver: "AsyncDB2Driver") -> None:
        """Return a borrowed ``AsyncDB2Driver`` connection back to the pool."""
        await driver.close()

    async def close(self) -> None:
        """Close the underlying native Db2 pool idempotently inside a shielded scope."""
        await shield_cleanup(self._pool.close())

    async def _release_client(self, client: "AsyncDB2Client") -> None:
        """Return a native client back to the underlying pool."""
        await self._pool.release(client)


class AsyncDB2Driver(_DB2DriverBase["AsyncDB2Client"], AsyncDatabaseDriver[DB2Config]):
    """Asynchronous IBM Db2 LUW DRDA driver backed by ``vertebra.db.adapters.db2._native.AsyncDB2Client``."""

    __slots__ = (
        "_client",
        "_in_transaction",
        "_owns_pool",
        "_pool",
    )

    _client: "AsyncDB2Client | None"
    _in_transaction: bool
    _owns_pool: bool
    _pool: AsyncDB2Pool | None

    def __init__(
        self,
        config: DB2Config | str | None = None,
        *,
        broker: "DriverBroker | None" = None,
        client: "AsyncDB2Client | None" = None,
        pool: AsyncDB2Pool | None = None,
        **overrides: Any,
    ) -> None:
        """Initialize an asynchronous Db2 driver without performing network I/O."""
        resolved = resolve_driver_config(config, overrides)
        super().__init__(resolved, broker=broker, client=client, pool=pool, owns_pool=False)

    async def connect(self) -> Self:
        """Ensure the native ``AsyncDB2Client`` is connected and attach any configured broker lease."""
        self._check_not_closed()
        existing = self._client
        if existing is None or existing.closed:
            created = True
            client = DB2Core.create_async_rust_client(self.config)
            self._client = client
        else:
            created = False
            client = existing
        lease_attached = False
        try:
            if self._broker is not None:
                lease_attached = await self._attach_checkout_lease_async(client)
            await client.connect()
        except BaseException:
            if lease_attached:
                client.release_lease()
            if created:
                try:
                    await shield_cleanup(client.close())
                finally:
                    self._client = None
            raise
        self._closed = False
        return self

    async def ping(self) -> bool:
        """Verify server reachability asynchronously against the active Db2 session."""
        client = await self._ensure_client()
        return bool(await client.ping())

    async def close(self) -> None:
        """Close the driver idempotently inside a shielded scope, releasing any lease once."""
        if self._closed:
            return
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is None:
            return
        if self._broker is not None:
            client.release_lease()
        if self._pool is not None:
            await shield_cleanup(self._pool._release_client(client))
        else:
            await shield_cleanup(client.close())

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncDB2Cursor":
        """Return a native PEP 249 ``AsyncDB2Cursor`` bound to this driver's client."""
        return self._ensure_client_sync().cursor(lazy_begin=lazy_begin)

    def pipeline(self) -> "AsyncDB2Pipeline":
        """Create an asynchronous transactional query pipeline bound to this driver."""
        return AsyncDB2Pipeline(self)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement asynchronously and return the affected row count."""
        client = await self._ensure_client()
        affected = await client.execute(sql, parameters)
        return max(int(affected), 0)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Run a DML statement via the native async single-call path and return ``(rowcount, lastrowid)``."""
        client = await self._ensure_client()
        rowcount, lastrowid = await client.execute_dml(sql, parameters)
        return max(int(rowcount), 0), lastrowid

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets asynchronously."""
        client = await self._ensure_client()
        if not parameter_sets:
            return 0
        affected = await client.execute_many(sql, list(parameter_sets))
        return max(int(affected), 0)

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[False] = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: Literal[True],
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], list[str]]: ...

    @overload
    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]: ...

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        list_names: bool = False,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        """Execute SQL asynchronously via ``fetch_rows`` and return ``(rows, column_names)``."""
        client = await self._ensure_client()
        if list_names:
            return await client.fetch_rows(sql, parameters, list_names=True)
        return await client.fetch_rows(sql, parameters)

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a query asynchronously returning dicts or hydrated ``schema_type`` instances."""
        client = await self._ensure_client()
        if schema_type is None:
            return await client.fetch_dicts(sql, parameters)
        rows, columns = await client.fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, columns, schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously via ``fetch_value`` and return the first scalar column."""
        client = await self._ensure_client()
        val = await client.fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    async def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit Db2 transaction asynchronously with an optional isolation level."""
        client = await self._ensure_client()
        if isolation_level is not None:
            await client.begin(isolation_level)
        else:
            await client.begin()
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active Db2 transaction asynchronously."""
        client = await self._ensure_client()
        try:
            await client.commit()
        finally:
            self._in_transaction = False

    async def rollback(self) -> None:
        """Roll back the active Db2 transaction asynchronously."""
        client = await self._ensure_client()
        try:
            await client.rollback()
        finally:
            self._in_transaction = False

    async def savepoint(self, name: str) -> None:
        """Create a Db2 transaction savepoint asynchronously."""
        validate_identifier(name, "savepoint")
        client = await self._ensure_client()
        await client.savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back the active Db2 transaction to ``name`` asynchronously."""
        validate_identifier(name, "savepoint")
        client = await self._ensure_client()
        await client.rollback_to_savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        """Release a Db2 transaction savepoint asynchronously."""
        validate_identifier(name, "savepoint")
        client = await self._ensure_client()
        await client.release_savepoint(name)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and return an ``ArrowCursor``, spilling to SHM at ``threshold_rows``."""
        client = await self._ensure_client()
        raw_cursor: object = await client.select_to_arrow(sql, parameters, threshold_rows=max(0, int(threshold_rows)))
        return _wrap_arrow_cursor(raw_cursor)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an ``ArrowCursor``, PyArrow Table, Polars DataFrame, or row sequence asynchronously."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is not None:
            for col in columns:
                validate_identifier(str(col), "column", allow_dots=False)
        rows, cols = table_to_rows_and_cols(data, columns)
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        if not rows or not cols:
            return 0
        col_sql = ", ".join(str(col) for col in cols)
        placeholders = ", ".join("?" for _ in cols)
        sql = f"INSERT INTO {table_name} ({col_sql}) VALUES ({placeholders})"
        return await self.execute_many(sql, rows, **kwargs)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 1_024,
        **kwargs: Any,
    ) -> AsyncGenerator[ArrowCursor]:
        """Execute a query asynchronously and yield zero-copy ``ArrowCursor`` batches lazily."""
        chunk = max(1, int(batch_size))
        client = await self._ensure_client()
        stream = await client.stream_arrow_batches(sql, parameters, chunk)
        try:
            async for batch in stream:
                yield _wrap_arrow_cursor(batch)
        finally:
            await shield_cleanup(stream.close())

    async def stream_lob(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        column_index: int = 0,
    ) -> "AsyncDB2LobReader":
        """Open an asynchronous progressive ``AsyncDB2LobReader`` for ``column_index``."""
        client = await self._ensure_client()
        return await client.stream_lob(sql, parameters, column_index)

    async def cancel(self) -> None:
        """Trigger a non-blocking DRDA interrupt on the active Db2 client."""
        self._check_not_closed()
        if self._client is not None:
            self._client.cancel()

    async def _ensure_client(self) -> "AsyncDB2Client":
        """Return an open native client, creating it lazily and attaching any broker lease."""
        self._check_not_closed()
        client = self._client
        if client is None:
            client = DB2Core.create_async_rust_client(self.config)
            self._client = client
            if self._broker is not None:
                try:
                    await self._attach_checkout_lease_async(client)
                except BaseException:
                    self._client = None
                    await shield_cleanup(client.close())
                    raise
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return client

    def _ensure_client_sync(self) -> "AsyncDB2Client":
        """Return an open native client for synchronous handle creation (``cursor()``)."""
        self._check_not_closed()
        client = self._client
        if client is None:
            client = DB2Core.create_async_rust_client(self.config)
            self._client = client
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise InterfaceError(msg)
        return client


class SyncDB2Pipeline(SyncSQLPipelineBase[SyncDB2Driver]):
    """Synchronous IBM Db2 query pipeline with delayed commit and savepoint nesting."""

    __slots__ = ()

    _driver: SyncDB2Driver

    def __init__(self, driver: SyncDB2Driver) -> None:
        """Initialize a pipeline bound to the given IBM Db2 driver without performing I/O."""
        super().__init__(driver)


class AsyncDB2Pipeline(AsyncSQLPipelineBase[AsyncDB2Driver]):
    """Asynchronous IBM Db2 query pipeline with delayed commit and savepoint nesting."""

    __slots__ = ()

    _driver: AsyncDB2Driver

    def __init__(self, driver: AsyncDB2Driver) -> None:
        """Initialize a pipeline bound to the given IBM Db2 driver without performing I/O."""
        super().__init__(driver)
