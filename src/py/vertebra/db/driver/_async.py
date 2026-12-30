"""Asynchronous base driver contracts for Vertebra database drivers."""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Protocol, Self

from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
)
from vertebra.db.driver._common import (
    BaseDatabaseConfig,
    CommonDriverMixin,
    prepare_tabular_insert,
)
from vertebra.db.driver._sync import SyncDatabaseDriver
from vertebra.utils.concurrency import shield_cleanup

__all__ = (
    "AsyncDatabaseDriver",
    "DelegatedAsyncDatabaseDriver",
    "_SyncSelectPort",
    "select_rows",
)


class AsyncDatabaseDriver[ConfigT: BaseDatabaseConfig](CommonDriverMixin[ConfigT]):
    """Base execution contract for asynchronous SQL and analytical database drivers."""

    __slots__ = ()

    async def __aenter__(self) -> Self:
        """Connect and enter the asynchronous driver context."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the driver upon exiting the asynchronous context."""
        await self.close()

    async def connect(self) -> Self:
        """Establish or validate the underlying connection."""
        self._closed = False
        return self

    async def close(self) -> None:
        """Close the driver and release pooled resources."""
        self._closed = True

    async def aclose(self) -> None:
        """Close the driver asynchronously (delegates to ``close()``)."""
        await self.close()

    async def begin(self) -> None:
        """Begin an explicit transaction when supported by the engine."""

    async def commit(self) -> None:
        """Commit the active transaction when supported by the engine."""

    async def rollback(self) -> None:
        """Roll back the active transaction when supported by the engine."""

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator[Self]:
        """Execute a block inside an async `begin()` / `commit()` / `rollback()` transaction scope."""
        await self.begin()
        try:
            yield self
        except BaseException:
            await shield_cleanup(self.rollback())
            raise
        else:
            await self.commit()

    async def cancel(self) -> None:
        """Interrupt an in-flight query when supported, or act as an idempotent no-op."""

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        rows, _ = await self.execute_with_description(sql, parameters, **kwargs)
        return len(rows)

    if TYPE_CHECKING:

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            """Return a native async cursor on this driver."""

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Run a statement without reading rows and return `(rowcount, lastrowid)`.

        Args:
            sql: Statement text in the engine's parameter style.
            parameters: Positional or named parameters.
            **kwargs: Ignored by the base implementation.

        Returns:
            The affected row count, `0` when the engine reports none, and the cursor's `lastrowid`.
        """
        _ = kwargs
        cur = self.cursor()
        try:
            await cur.execute(sql, parameters or ())
            rowcount = cur.rowcount
            return (max(0, rowcount)), cur.lastrowid
        finally:
            await cur.close()

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across a sequence of parameter sets and return total affected rows."""
        total = 0
        for params in parameter_sets:
            total += await self.execute(sql, params, **kwargs)
        return total

    async def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute `sql` asynchronously and return an open native cursor for cursor-backed drivers."""
        raise NotImplementedError

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return unboxed tuple rows."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                if cur.description is None:
                    return []
                rows: list[tuple[Any, ...]] = await cur.fetchall()
                return rows
            finally:
                await shield_cleanup(cur.close())
        rows, _ = await self.execute_with_description(sql, parameters, **kwargs)
        return rows

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                if description is None:
                    return [], ()
                names = tuple(col[0] for col in description)
                rows: list[tuple[Any, ...]] = await cur.fetchall()
                return rows, names
            finally:
                await shield_cleanup(cur.close())
        raise NotImplementedError

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows, cols, schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                row = await cur.fetchone() if description is not None else None
                if row is None or description is None:
                    raise self._no_row_error()
                names = tuple(col[0] for col in description)
                return self.hydrate_rows((row,), names, schema_type)[0]
            finally:
                await shield_cleanup(cur.close())
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            raise self._no_row_error()
        return self.hydrate_rows((rows[0],), cols, schema_type)[0]

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                row = await cur.fetchone() if description is not None else None
                if row is None or description is None:
                    return None
                names = tuple(col[0] for col in description)
                return self.hydrate_rows((row,), names, schema_type)[0]
            finally:
                await shield_cleanup(cur.close())
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            return None
        return self.hydrate_rows((rows[0],), cols, schema_type)[0]

    async def select_many(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        size: int = 100,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and return at most `size` rows."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                if description is None:
                    return []
                rows = await cur.fetchmany(size)
                names = tuple(col[0] for col in description)
                return self.hydrate_rows(rows, names, schema_type)
            finally:
                await shield_cleanup(cur.close())
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows[:size], cols, schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                row = await cur.fetchone() if cur.description is not None else None
                if row is None:
                    raise self._no_row_error()
                return self._coerce_scalar(row[0] if row else None, value_type)
            finally:
                await shield_cleanup(cur.close())
        rows, _ = await self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            raise self._no_row_error()
        if not rows[0]:
            return None
        return self._coerce_scalar(rows[0][0], value_type)

    async def select_value_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or `None` when empty."""
        if self._cursor_backed:
            cur = await self._execute_cursor(sql, parameters)
            try:
                row = await cur.fetchone() if cur.description is not None else None
                if row is None:
                    return None
                return self._coerce_scalar(row[0] if row else None, value_type)
            finally:
                await shield_cleanup(cur.close())
        rows, _ = await self.execute_with_description(sql, parameters, **kwargs)
        if not rows or not rows[0]:
            return None
        return self._coerce_scalar(rows[0][0], value_type)

    async def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a `SELECT` query and return `(rows, total_count)`."""
        rows = await self.select(sql, parameters, schema_type=schema_type, **kwargs)
        count_sql = self._build_limit_count_sql(sql)
        if count_sql is not None:
            total_val = await self.select_value(count_sql, parameters)
            return rows, int(total_val or 0)
        return rows, len(rows)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and return a zero-copy `ArrowCursor`."""
        rows, cols = await self.execute_with_description(sql, parameters, **kwargs)
        return ArrowCursor.from_rows(rows, cols, threshold_rows=threshold_rows)

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Execute a query and yield Arrow record batches asynchronously."""
        chunk = max(1, int(batch_size))
        cursor = await self.select_to_arrow(sql, parameters, **kwargs)
        table = cursor.to_arrow_table()
        batches = table.to_batches(max_chunksize=chunk)
        if batches:
            for batch in batches:
                yield batch
            return
        if cursor.row_count == 0:
            return
        rows = cursor.to_pylist()
        for idx in range(0, len(rows), chunk):
            yield rows[idx : idx + chunk]

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an `ArrowCursor`, PyArrow Table, Polars DataFrame, or row sequence into `table_name`."""
        prepared = prepare_tabular_insert(table_name, data, columns, getattr(self, "dialect", "ansi"))
        if prepared is None:
            return 0
        sql, rows = prepared
        return await self.execute_many(sql, rows, **kwargs)


class DelegatedAsyncDatabaseDriver[
    ConfigT: BaseDatabaseConfig,
    SyncDriverT: SyncDatabaseDriver[Any],
](AsyncDatabaseDriver[ConfigT]):
    """Asynchronous driver backed by `asyncio.to_thread` delegation to a paired synchronous driver."""

    __slots__ = ("_sync",)

    def __init__(self, config: ConfigT, sync_driver: SyncDriverT, *, broker: Any = None) -> None:
        super().__init__(config, broker=broker)
        self._sync: SyncDriverT = sync_driver

    @property
    def sync_driver(self) -> SyncDriverT:
        """Return the underlying synchronous driver instance."""
        return self._sync

    async def connect(self) -> Self:
        """Connect the underlying synchronous driver on a worker thread."""
        await asyncio.to_thread(self._sync.connect)
        self._closed = False
        return self

    async def close(self) -> None:
        """Close the underlying synchronous driver on a worker thread."""
        await asyncio.to_thread(self._sync.close)
        self._closed = True

    async def begin(self) -> None:
        """Begin a transaction on the underlying synchronous driver."""
        await asyncio.to_thread(self._sync.begin)

    async def commit(self) -> None:
        """Commit the active transaction on the underlying synchronous driver."""
        await asyncio.to_thread(self._sync.commit)

    async def rollback(self) -> None:
        """Roll back the active transaction on the underlying synchronous driver."""
        await asyncio.to_thread(self._sync.rollback)

    async def cancel(self) -> None:
        """Interrupt an active query on the underlying synchronous driver."""
        await asyncio.to_thread(self._sync.cancel)

    async def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a statement via the paired synchronous driver."""
        return await asyncio.to_thread(self._sync.execute, sql, parameters, **kwargs)

    async def execute_dml(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[int, Any]:
        """Run a statement via the paired synchronous driver and return `(rowcount, lastrowid)`."""
        return await asyncio.to_thread(self._sync.execute_dml, sql, parameters, **kwargs)

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a batch statement via the paired synchronous driver."""
        return await asyncio.to_thread(self._sync.execute_many, sql, parameter_sets, **kwargs)

    async def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query returning tuple rows via the paired synchronous driver."""
        return await asyncio.to_thread(self._sync.execute_tuples, sql, parameters, **kwargs)

    async def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query with column descriptions via the paired synchronous driver."""
        return await asyncio.to_thread(self._sync.execute_with_description, sql, parameters, **kwargs)

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.select,
            sql,
            parameters,
            schema_type=schema_type,
            **kwargs,
        )

    async def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query returning a single row via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.select_one,
            sql,
            parameters,
            schema_type=schema_type,
            **kwargs,
        )

    async def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query returning the first row or `None` via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.select_one_or_none,
            sql,
            parameters,
            schema_type=schema_type,
            **kwargs,
        )

    async def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query returning the first scalar column via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.select_value,
            sql,
            parameters,
            value_type=value_type,
            **kwargs,
        )

    async def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query returning an `ArrowCursor` via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.select_to_arrow,
            sql,
            parameters,
            threshold_rows=threshold_rows,
            **kwargs,
        )

    async def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> AsyncIterator[Any]:
        """Stream Arrow record batches via the paired synchronous driver."""
        batches = await asyncio.to_thread(
            lambda: list(self._sync.stream_arrow_batches(sql, parameters, batch_size=batch_size, **kwargs))
        )
        for batch in batches:
            yield batch

    async def load_from_arrow(
        self,
        table_name: str,
        data: Any,
        *,
        columns: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> int:
        """Bulk-load an Arrow payload into `table_name` via the paired synchronous driver."""
        return await asyncio.to_thread(
            self._sync.load_from_arrow,
            table_name,
            data,
            columns=columns,
            **kwargs,
        )


async def select_rows(
    driver: "AsyncDatabaseDriver[Any] | _SyncSelectPort",
    sql: str,
    params: Mapping[str, Any] | Sequence[Any] | None = None,
) -> list[dict[str, Any]]:
    """Execute a SQL select query against a sync or async driver."""
    if isinstance(driver, AsyncDatabaseDriver):
        return list(await driver.select(sql, params))
    return list(await asyncio.to_thread(driver.select, sql, params))


class _SyncSelectPort(Protocol):
    """Structural synchronous SQL selection port accepted by `select_rows`."""

    def select(self, sql: str, parameters: Any = None, /) -> Sequence[Any]:
        """Execute `sql` and return row records."""
        ...
