"""Synchronous and asynchronous pure-Rust SAP ASE / Sybase (TDS 5.0) drivers."""

import contextlib
import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, Self, overload

from vertebra._vertebra import OperationalError
from vertebra.db.adapters.sybase.config import SYBASE_DIALECT_TAG, SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore
from vertebra.db.arrow import ARROW_SHM_THRESHOLD_ROWS, ArrowCursor, table_to_rows_and_cols
from vertebra.db.driver._async import AsyncDatabaseDriver
from vertebra.db.driver._common import CommonDriverMixin
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.db.driver.pipeline import AsyncSQLPipelineBase, SyncSQLPipelineBase
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.module_loader import import_optional
from vertebra.utils.schema import to_value_type
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from vertebra.db.adapters.sybase._native import (
        AsyncSybaseClient,
        AsyncSybaseCursor,
        SyncSybaseClient,
        SyncSybaseCursor,
    )
    from vertebra.db.driver._common import DriverBroker

__all__ = (
    "AsyncSybaseDriver",
    "AsyncSybasePipeline",
    "SyncSybaseDriver",
    "SyncSybasePipeline",
)


class _SybaseClientShape(Protocol):
    """Minimal native Sybase client state and telemetry members inspected by ``_SybaseDriverBase``."""

    @property
    def closed(self) -> bool:
        """Return whether the native client has been closed."""
        ...

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is active on the native client."""
        ...

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        ...

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared statement cache telemetry counters."""
        ...


class _SybaseDriverBase[ClientT: _SybaseClientShape](CommonDriverMixin[SybaseConfig]):
    """Shared dialect metadata, config resolution, identifier validation, and state helpers for Sybase drivers."""

    __slots__ = ()

    dialect: ClassVar[str] = "sybase"
    dialect_tag: ClassVar[int] = SYBASE_DIALECT_TAG

    _client: ClientT | None
    _in_transaction: bool

    def __init__(
        self,
        config: SybaseConfig,
        *,
        broker: "DriverBroker | None" = None,
    ) -> None:
        """Initialize shared Sybase driver state without performing network I/O."""
        super().__init__(config, broker=broker)

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently open."""
        if self._in_transaction:
            return True
        if self._client is not None:
            return bool(self._client.in_transaction)
        return False

    def lease_stats(self) -> dict[str, int]:
        """Return broker connection lease telemetry counters."""
        return dict(self._require_client().lease_stats())

    def statement_cache_stats(self) -> dict[str, int] | None:
        """Return prepared statement cache telemetry counters."""
        stats = self._require_client().statement_cache_stats()
        return dict(stats) if stats is not None else None

    def _config_for_database(self, database: str) -> SybaseConfig:
        """Return a validated ``SybaseConfig`` targeting ``database``."""
        return self.config.for_database(database)

    @staticmethod
    def _validate_savepoint_name(name: str) -> str:
        """Validate a Sybase savepoint identifier before sending SQL to the server."""
        validate_identifier(name, "savepoint")
        return name

    @staticmethod
    def _has_attached_lease(client: _SybaseClientShape) -> bool:
        """Return whether ``client`` already holds an attached broker lease."""
        held = getattr(client, "is_lease_held", None)
        if held is not None:
            return bool(held() if callable(held) else held)
        stats = client.lease_stats()
        return bool(stats.get("attached", 0) or stats.get("active_leases", 0))

    @staticmethod
    def _wrap_arrow_cursor(raw_cursor: object) -> ArrowCursor:
        """Wrap a native ``vertebra._vertebra.ArrowCursor`` in ``vertebra.db.arrow.ArrowCursor`` if needed."""
        if isinstance(raw_cursor, ArrowCursor):
            return raw_cursor
        return ArrowCursor(raw_cursor)

    def _ensure_open(self) -> ClientT:
        """Return the open native client or raise ``OperationalError`` if the driver is closed."""
        client = self._client
        if self._closed or client is None or client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    def _require_client(self) -> ClientT:
        """Return the attached native client or raise ``OperationalError`` if detached."""
        client = self._client
        if client is None:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    @staticmethod
    def _build_insert_sql(table_name: str, cols: Sequence[str]) -> str:
        """Validate column identifiers and format a parameterized ``INSERT INTO`` statement."""
        for col in cols:
            validate_identifier(str(col), "column", allow_dots=False)
        col_sql = ", ".join(str(col) for col in cols)
        placeholders = ", ".join("?" for _ in cols)
        return f"INSERT INTO {table_name} ({col_sql}) VALUES ({placeholders})"

    @classmethod
    def _iter_record_batches(
        cls,
        table_name: str,
        batches: Iterable[Any],
        columns: Sequence[str] | None,
        chunk_size: int | None,
    ) -> Iterator[tuple[str, list[tuple[Any, ...]]]]:
        """Yield ``(insert_sql, batch_rows)`` chunks from PyArrow ``RecordBatch`` objects."""
        sql: str | None = None
        for batch in batches:
            rows, cols = table_to_rows_and_cols(batch, columns)
            if not rows or not cols:
                continue
            if sql is None:
                sql = cls._build_insert_sql(table_name, cols)
            if chunk_size is None:
                yield sql, rows
            else:
                for offset in range(0, len(rows), chunk_size):
                    yield sql, rows[offset : offset + chunk_size]

    @classmethod
    def _iter_arrow_batches(
        cls,
        table_name: str,
        data: Any,
        columns: Sequence[str] | None,
        *,
        batch_size: int | None = None,
    ) -> Iterator[tuple[str, list[tuple[Any, ...]]]]:
        """Validate identifiers and yield ``(insert_sql, batch_rows)`` chunks for ``load_from_arrow``."""
        validate_identifier(table_name, "table_name", allow_dots=True)
        if columns is not None:
            for col in columns:
                validate_identifier(str(col), "column", allow_dots=False)
        else:
            schema = getattr(data, "schema", None)
            if schema is not None:
                for field_name in getattr(schema, "names", ()):
                    validate_identifier(str(field_name), "column", allow_dots=False)

        chunk_size = max(1, int(batch_size)) if batch_size is not None else None
        pa = import_optional("pyarrow")
        if pa is not None:
            if isinstance(data, pa.RecordBatchReader):
                yield from cls._iter_record_batches(table_name, data, columns, chunk_size)
                return
            if isinstance(data, pa.Table):
                if data.num_rows == 0:
                    return
                yield from cls._iter_record_batches(
                    table_name,
                    data.to_batches(max_chunksize=chunk_size),
                    columns,
                    chunk_size,
                )
                return
            if (
                not isinstance(data, (ArrowCursor, pa.RecordBatch))
                and not hasattr(data, "to_pylist")
                and not hasattr(data, "to_dicts")
                and hasattr(data, "__arrow_c_stream__")
            ):
                reader = pa.RecordBatchReader.from_stream(data)
                yield from cls._iter_record_batches(table_name, reader, columns, chunk_size)
                return

        if isinstance(data, (bytes, bytearray, memoryview)):
            if not data:
                return
            data = ArrowCursor(bytes(data))

        rows, cols = table_to_rows_and_cols(data, columns)
        if not rows or not cols:
            return
        sql = cls._build_insert_sql(table_name, cols)
        if chunk_size is None:
            yield sql, rows
            return
        for offset in range(0, len(rows), chunk_size):
            yield sql, rows[offset : offset + chunk_size]


class SyncSybaseDriver(_SybaseDriverBase["SyncSybaseClient"], SyncDatabaseDriver[SybaseConfig]):
    """Synchronous SAP ASE / Sybase (TDS 5.0) driver backed by ``vertebra.db.adapters.sybase._native.SyncSybaseClient``."""

    __slots__ = ("_client", "_in_transaction")

    _client: "SyncSybaseClient | None"
    _in_transaction: bool

    def __init__(
        self,
        config: SybaseConfig | str | None = None,
        *,
        broker: "DriverBroker | None" = None,
        client: "SyncSybaseClient | None" = None,
        **overrides: Any,
    ) -> None:
        """Initialize a synchronous Sybase driver without performing network I/O."""
        resolved = SybaseConfig._resolve_driver_config(config, overrides)
        super().__init__(resolved, broker=broker)
        self._client = client
        self._in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> "SyncSybaseCursor":
        """Return a native ``SyncSybaseCursor`` bound to this driver's client."""
        return self._ensure_open().cursor(lazy_begin=lazy_begin)

    def pipeline(self) -> "SyncSybasePipeline":
        """Create a new synchronous transactional query pipeline bound to this driver."""
        return SyncSybasePipeline(self)

    def connect(self) -> Self:
        """Open or reuse the native ``SyncSybaseClient`` and attach any configured broker lease.

        Raises:
            PoolExhaustedError: If no shared connection lease frees before the timeout; any client
                opened by this call is closed before re-raising.
        """
        created = self._client is None or self._client.closed
        client = SybaseCore.create_sync_rust_client(self.config) if created else self._client
        if client is None:
            client = SybaseCore.create_sync_rust_client(self.config)
            created = True
        self._client = client
        lease_attached = False
        try:
            if self._broker is not None and not self._has_attached_lease(client):
                lease_attached = self._attach_checkout_lease(client)
            client.connect()
        except BaseException:
            if lease_attached:
                with contextlib.suppress(Exception):
                    client.release_lease()
            if created:
                with contextlib.suppress(Exception):
                    client.close()
                self._client = None
            raise
        self._closed = False
        return self

    def ping(self) -> bool:
        """Execute a lightweight health check against the Sybase ASE session."""
        return bool(self._ensure_open().ping())

    def close(self) -> None:
        """Close the native Sybase session and release any attached broker lease."""
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is not None:
            try:
                client.close()
            finally:
                if self._broker is not None:
                    client.release_lease()

    def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit Sybase ASE transaction."""
        client = self._ensure_open()
        if isolation_level is not None:
            client.begin(isolation_level)
        else:
            client.begin()
        self._in_transaction = True

    def commit(self) -> None:
        """Commit the active Sybase ASE transaction."""
        try:
            self._ensure_open().commit()
        finally:
            self._in_transaction = False

    def rollback(self) -> None:
        """Roll back the active Sybase ASE transaction."""
        try:
            self._ensure_open().rollback()
        finally:
            self._in_transaction = False

    def savepoint(self, name: str) -> None:
        """Create a transaction savepoint (``SAVE TRANSACTION``)."""
        validated = self._validate_savepoint_name(name)
        self._ensure_open().savepoint(validated)

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a transaction savepoint (``ROLLBACK TRANSACTION <name>``)."""
        validated = self._validate_savepoint_name(name)
        self._ensure_open().rollback_to_savepoint(validated)

    @contextmanager
    def transaction(self, *, isolation_level: str | None = None) -> Generator[Self]:
        """Execute a block inside a ``begin()`` / ``commit()`` / ``rollback()`` transaction scope."""
        self.begin(isolation_level)
        try:
            yield self
        except BaseException:
            self.rollback()
            raise
        else:
            self.commit()

    def cancel(self) -> None:
        """Send an out-of-band TDS 5.0 ``ATTENTION`` packet to interrupt an in-flight query."""
        if not self._closed and self._client is not None:
            self._client.cancel()

    def use_database(self, database: str) -> None:
        """Switch the active session database catalog and update the driver's configuration."""
        next_config = self._config_for_database(database)
        self._ensure_open().use_database(database)
        self.config = next_config

    def connect_database(self, database: str, *, connect: bool = True) -> "SyncSybaseDriver":
        """Build a new ``SyncSybaseDriver`` targeting ``database`` and sharing this driver's broker."""
        next_config = self._config_for_database(database)
        driver = SyncSybaseDriver(next_config, broker=self._broker)
        if connect:
            driver.connect()
        return driver

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        rowcount, _ = self.execute_dml(sql, parameters, **kwargs)
        return max(int(rowcount), 0)

    def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement via the single-call native path and return ``(rowcount, lastrowid)``."""
        return self._ensure_open().execute_dml(sql, parameters)

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets and return total affected rows."""
        client = self._ensure_open()
        if not parameter_sets:
            return 0
        return int(client.execute_many(sql, list(parameter_sets)))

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
        """Execute a query via ``fetch_rows`` and return ``(tuple_rows, column_names)``."""
        client = self._ensure_open()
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
        """Execute a ``SELECT`` query and return dictionaries or hydrated ``schema_type`` instances."""
        client = self._ensure_open()
        if schema_type is None or schema_type is dict:
            return client.fetch_dicts(sql, parameters)
        rows, cols = client.fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, cols, schema_type)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query via ``fetch_value`` and return the first scalar column."""
        val = self._ensure_open().fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and return an ``ArrowCursor``, spilling to ``VTBARROW`` SHM at ``threshold_rows``."""
        raw_cursor = self._ensure_open().select_to_arrow(sql, parameters, threshold_rows=max(0, int(threshold_rows)))
        return self._wrap_arrow_cursor(raw_cursor)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 1024,
        **kwargs: Any,
    ) -> Iterator[ArrowCursor]:
        """Execute a query and yield ``ArrowCursor`` chunks of at most ``batch_size`` rows."""
        chunk = max(1, int(batch_size))
        for raw_batch in self._ensure_open().stream_arrow_batches(sql, parameters, chunk):
            yield self._wrap_arrow_cursor(raw_batch)

    def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow Table, ``RecordBatchReader``, ``RecordBatch``, ``ArrowCursor``, or row sequence."""
        self._ensure_open()
        batch_size = kwargs.pop("batch_size", None)
        total = 0
        for sql, batch_rows in self._iter_arrow_batches(table_name, data, columns, batch_size=batch_size):
            total += self.execute_many(sql, batch_rows, **kwargs)
        return total

    def _ensure_open(self) -> "SyncSybaseClient":
        """Return an open native client, creating it lazily when not yet instantiated."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        client = self._client
        if client is None:
            client = SybaseCore.create_sync_rust_client(self.config)
            self._client = client
            if self._broker is not None:
                try:
                    self._attach_checkout_lease(client)
                except BaseException:
                    with contextlib.suppress(Exception):
                        client.close()
                    self._client = None
                    raise
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client


class AsyncSybaseDriver(_SybaseDriverBase["AsyncSybaseClient"], AsyncDatabaseDriver[SybaseConfig]):
    """Asynchronous SAP ASE / Sybase (TDS 5.0) driver backed by ``vertebra.db.adapters.sybase._native.AsyncSybaseClient``."""

    __slots__ = ("_client", "_in_transaction")

    _client: "AsyncSybaseClient | None"
    _in_transaction: bool

    def __init__(
        self,
        config: SybaseConfig | str | None = None,
        *,
        broker: "DriverBroker | None" = None,
        client: "AsyncSybaseClient | None" = None,
        **overrides: Any,
    ) -> None:
        """Initialize an asynchronous Sybase driver without performing network I/O."""
        resolved = SybaseConfig._resolve_driver_config(config, overrides)
        super().__init__(resolved, broker=broker)
        self._client = client
        self._in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> "AsyncSybaseCursor":
        """Return a native ``AsyncSybaseCursor`` bound to this driver's client."""
        return self._ensure_open().cursor(lazy_begin=lazy_begin)

    def pipeline(self) -> "AsyncSybasePipeline":
        """Create a new asynchronous transactional query pipeline bound to this driver."""
        return AsyncSybasePipeline(self)

    async def connect(self) -> Self:
        """Open or reuse the native ``AsyncSybaseClient`` and attach any configured broker lease.

        Raises:
            PoolExhaustedError: If no shared connection lease frees before the timeout; any client
                opened by this call is closed before re-raising.
        """
        created = self._client is None or self._client.closed
        client = SybaseCore.create_async_rust_client(self.config) if created else self._client
        if client is None:
            client = SybaseCore.create_async_rust_client(self.config)
            created = True
        self._client = client
        lease_attached = False
        try:
            if self._broker is not None and not self._has_attached_lease(client):
                lease_attached = await self._attach_checkout_lease_async(client)
            await client.connect()
        except BaseException:
            if lease_attached:
                with contextlib.suppress(Exception):
                    client.release_lease()
            if created:
                with contextlib.suppress(Exception):
                    await shield_cleanup(client.close())
                self._client = None
            raise
        self._closed = False
        return self

    async def ping(self) -> bool:
        """Execute an asynchronous health check against the Sybase ASE session."""
        client = await self._ensure_open_async()
        return bool(await client.ping())

    async def close(self) -> None:
        """Close the native Sybase session asynchronously and release any attached broker lease."""
        self._closed = True
        self._in_transaction = False
        client = self._client
        self._client = None
        if client is not None:
            try:
                await client.close()
            finally:
                if self._broker is not None:
                    client.release_lease()

    async def begin(self, isolation_level: str | None = None) -> None:
        """Begin an explicit Sybase ASE transaction asynchronously."""
        client = await self._ensure_open_async()
        if isolation_level is not None:
            await client.begin(isolation_level)
        else:
            await client.begin()
        self._in_transaction = True

    async def commit(self) -> None:
        """Commit the active Sybase ASE transaction asynchronously."""
        try:
            client = await self._ensure_open_async()
            await client.commit()
        finally:
            self._in_transaction = False

    async def rollback(self) -> None:
        """Roll back the active Sybase ASE transaction asynchronously."""
        try:
            client = await self._ensure_open_async()
            await client.rollback()
        finally:
            self._in_transaction = False

    async def savepoint(self, name: str) -> None:
        """Create a transaction savepoint (``SAVE TRANSACTION``) asynchronously."""
        validated = self._validate_savepoint_name(name)
        client = await self._ensure_open_async()
        await client.savepoint(validated)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a transaction savepoint (``ROLLBACK TRANSACTION <name>``) asynchronously."""
        validated = self._validate_savepoint_name(name)
        client = await self._ensure_open_async()
        await client.rollback_to_savepoint(validated)

    @asynccontextmanager
    async def transaction(self, *, isolation_level: str | None = None) -> AsyncGenerator[Self]:
        """Execute a block inside an async ``begin()`` / ``commit()`` / ``rollback()`` transaction scope."""
        await self.begin(isolation_level)
        try:
            yield self
        except BaseException:
            await shield_cleanup(self.rollback())
            raise
        else:
            await self.commit()

    async def cancel(self) -> None:
        """Trigger an out-of-band TDS 5.0 ``ATTENTION`` interrupt without blocking."""
        if not self._closed and self._client is not None:
            self._client.cancel()

    async def use_database(self, database: str) -> None:
        """Switch the active session database catalog asynchronously and update the configuration."""
        next_config = self._config_for_database(database)
        client = await self._ensure_open_async()
        await client.use_database(database)
        self.config = next_config

    async def connect_database(self, database: str, *, connect: bool = True) -> "AsyncSybaseDriver":
        """Build a new ``AsyncSybaseDriver`` targeting ``database`` and sharing this driver's broker."""
        next_config = self._config_for_database(database)
        driver = AsyncSybaseDriver(next_config, broker=self._broker)
        if connect:
            await driver.connect()
        return driver

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement asynchronously and return the affected row count."""
        rowcount, _ = await self.execute_dml(sql, parameters, **kwargs)
        return max(int(rowcount), 0)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, int | None]:
        """Execute a DML or DDL statement asynchronously and return ``(rowcount, lastrowid)``."""
        client = await self._ensure_open_async()
        return await client.execute_dml(sql, parameters)

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across multiple parameter sets asynchronously."""
        client = await self._ensure_open_async()
        if not parameter_sets:
            return 0
        return int(await client.execute_many(sql, list(parameter_sets)))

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
        """Execute a query asynchronously via ``fetch_rows`` and return ``(tuple_rows, column_names)``."""
        client = await self._ensure_open_async()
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
        """Execute a ``SELECT`` query asynchronously and return dicts or hydrated ``schema_type`` instances."""
        client = await self._ensure_open_async()
        if schema_type is None or schema_type is dict:
            return await client.fetch_dicts(sql, parameters)
        rows, cols = await client.fetch_rows(sql, parameters)
        return self.hydrate_rows(rows, cols, schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query asynchronously via ``fetch_value`` and return the first scalar column."""
        client = await self._ensure_open_async()
        val = await client.fetch_value(sql, parameters)
        if value_type is not None and val is not None:
            return to_value_type(val, value_type)
        return val

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query asynchronously and return an ``ArrowCursor``, spilling to SHM at ``threshold_rows``."""
        client = await self._ensure_open_async()
        raw_cursor = await client.select_to_arrow(sql, parameters, threshold_rows=max(0, int(threshold_rows)))
        return self._wrap_arrow_cursor(raw_cursor)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 1024,
        **kwargs: Any,
    ) -> AsyncIterator[ArrowCursor]:
        """Execute a query asynchronously and yield ``ArrowCursor`` chunks of at most ``batch_size`` rows."""
        chunk = max(1, int(batch_size))
        client = await self._ensure_open_async()
        raw_batches = await client.stream_arrow_batches(sql, parameters, chunk)
        for raw_batch in raw_batches:
            yield self._wrap_arrow_cursor(raw_batch)

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow Table, ``RecordBatchReader``, ``RecordBatch``, ``ArrowCursor``, or row sequence."""
        await self._ensure_open_async()
        batch_size = kwargs.pop("batch_size", None)
        total = 0
        for sql, batch_rows in self._iter_arrow_batches(table_name, data, columns, batch_size=batch_size):
            total += await self.execute_many(sql, batch_rows, **kwargs)
        return total

    async def _ensure_open_async(self) -> "AsyncSybaseClient":
        """Return an open native client, creating it and acquiring any broker lease asynchronously."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        client = self._client
        if client is None:
            client = SybaseCore.create_async_rust_client(self.config)
            self._client = client
            if self._broker is not None:
                try:
                    await self._attach_checkout_lease_async(client)
                except BaseException:
                    with contextlib.suppress(Exception):
                        await shield_cleanup(client.close())
                    self._client = None
                    raise
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client

    def _ensure_open(self) -> "AsyncSybaseClient":
        """Return an open native client, creating it lazily and acquiring any sync broker lease."""
        if self._closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        client = self._client
        if client is None:
            client = SybaseCore.create_async_rust_client(self.config)
            self._client = client
            if self._broker is not None:
                try:
                    self._attach_checkout_lease(client)
                except BaseException:
                    with contextlib.suppress(Exception):
                        res = client.close()
                        if inspect.isawaitable(res):
                            close_coro = getattr(res, "close", None)
                            if callable(close_coro):
                                close_coro()
                    self._client = None
                    raise
            return client
        if client.closed:
            msg = f"{type(self).__name__} is closed"
            raise OperationalError(msg)
        return client


class SyncSybasePipeline(SyncSQLPipelineBase[SyncSybaseDriver]):
    """Synchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _release_savepoint_on_commit = False

    _driver: SyncSybaseDriver

    def __init__(self, driver: SyncSybaseDriver) -> None:
        """Initialize a pipeline bound to the given Sybase ASE driver without performing I/O."""
        super().__init__(driver)


class AsyncSybasePipeline(AsyncSQLPipelineBase[AsyncSybaseDriver]):
    """Asynchronous Sybase ASE query pipeline with delayed commit and ``SAVE TRANSACTION`` nesting."""

    __slots__ = ()

    _release_savepoint_on_commit = False

    _driver: AsyncSybaseDriver

    def __init__(self, driver: AsyncSybaseDriver) -> None:
        """Initialize a pipeline bound to the given Sybase ASE driver without performing I/O."""
        super().__init__(driver)
