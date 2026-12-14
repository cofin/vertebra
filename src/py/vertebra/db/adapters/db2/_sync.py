"""Synchronous pure-Rust IBM Db2 LUW (DRDA) driver and connection pool."""

from collections.abc import Generator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Self

from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.db2._base import _DB2DriverBase
from vertebra.db.adapters.db2.config import DB2Config, resolve_driver_config
from vertebra.db.adapters.db2.core import DB2Core
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor, _table_to_rows_and_cols
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra._db2 import (
        SyncDB2ArrowStream,
        SyncDB2Client,
        SyncDB2Cursor,
        SyncDB2LobReader,
    )
    from vertebra._db2 import (
        SyncDB2Pool as NativeSyncDB2Pool,
    )
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "SyncDB2Driver",
    "SyncDB2Pool",
)


class SyncDB2Pool:
    """Synchronous physical IBM Db2 connection pool backed by ``vertebra._db2.SyncDB2Pool``."""

    __slots__ = ("_config", "_pool")

    _config: DB2Config
    _pool: "NativeSyncDB2Pool"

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

    @property
    def config(self) -> DB2Config:
        """Return the ``DB2Config`` governing this pool."""
        return self._config

    @property
    def native_pool(self) -> "NativeSyncDB2Pool":
        """Return the underlying native ``SyncDB2Pool`` instance."""
        return self._pool

    @property
    def min_size(self) -> int:
        """Return the configured minimum pool size."""
        return int(self._pool.min_size)

    @property
    def max_size(self) -> int:
        """Return the configured maximum pool size."""
        return int(self._pool.max_size)

    @property
    def size(self) -> int:
        """Return the current total number of open connections in the pool."""
        return int(self._pool.size)

    @property
    def idle_size(self) -> int:
        """Return the current number of idle pooled connections."""
        return int(self._pool.idle_size)

    @property
    def borrowed_size(self) -> int:
        """Return the current number of checked-out pooled connections."""
        return int(self._pool.borrowed_size)

    @property
    def closed(self) -> bool:
        """Return ``True`` when the pool has been closed."""
        return bool(self._pool.closed)

    def __enter__(self) -> Self:
        """Enter the synchronous pool context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the pool upon exiting the synchronous context."""
        self.close()

    def acquire(self, *, broker: "DriverBroker | None" = None) -> "SyncDB2Driver":
        """Borrow a pooled connection and return a ``SyncDB2Driver`` bound to this pool."""
        if self._pool.closed:
            msg = "SyncDB2Pool is closed"
            raise InterfaceError(msg)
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
    """Synchronous IBM Db2 LUW DRDA driver backed by ``vertebra._db2.SyncDB2Client``."""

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

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute SQL via ``fetch_rows`` and return ``(rows, column_names)``."""
        rows, columns = self._ensure_client().fetch_rows(sql, parameters)
        return rows, columns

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
        """Execute a query and return a zero-copy ``ArrowCursor``."""
        raw_cursor: object = self._ensure_client().select_to_arrow(sql, parameters)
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
        rows, cols = _table_to_rows_and_cols(data, columns)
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
