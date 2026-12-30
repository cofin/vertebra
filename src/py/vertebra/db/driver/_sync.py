"""Synchronous base driver contract for Vertebra database drivers."""

from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Self

from vertebra.db.arrow import (
    ARROW_SHM_THRESHOLD_ROWS,
    ArrowCursor,
)
from vertebra.db.driver._common import (
    BaseDatabaseConfig,
    CommonDriverMixin,
    prepare_tabular_insert,
)

__all__ = ("SyncDatabaseDriver",)


class SyncDatabaseDriver[ConfigT: BaseDatabaseConfig](CommonDriverMixin[ConfigT]):
    """Base execution contract for synchronous SQL and analytical database drivers."""

    __slots__ = ()

    def __enter__(self) -> Self:
        """Connect and enter the synchronous driver context."""
        self.connect()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Close the driver upon exiting the synchronous context."""
        self.close()

    def connect(self) -> Self:
        """Establish or validate the underlying connection."""
        self._closed = False
        return self

    def close(self) -> None:
        """Close the driver and release pooled resources."""
        self._closed = True

    def begin(self) -> None:
        """Begin an explicit transaction when supported by the engine."""

    def commit(self) -> None:
        """Commit the active transaction when supported by the engine."""

    def rollback(self) -> None:
        """Roll back the active transaction when supported by the engine."""

    @contextmanager
    def transaction(self) -> Generator[Self]:
        """Execute a block inside a `begin()` / `commit()` / `rollback()` transaction scope."""
        self.begin()
        try:
            yield self
        except BaseException:
            self.rollback()
            raise
        else:
            self.commit()

    def cancel(self) -> None:
        """Interrupt an in-flight query when supported, or act as an idempotent no-op."""

    def execute(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> int:
        """Execute a DML or DDL statement and return the affected row count."""
        rows, _ = self.execute_with_description(sql, parameters, **kwargs)
        return len(rows)

    if TYPE_CHECKING:

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            """Return a native cursor on this driver."""

    def execute_dml(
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
            cur.execute(sql, parameters or ())
            rowcount = cur.rowcount
            return (max(0, rowcount)), cur.lastrowid
        finally:
            cur.close()

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]],
        **kwargs: Any,
    ) -> int:
        """Execute a statement across a sequence of parameter sets and return total affected rows."""
        total = 0
        for params in parameter_sets:
            total += self.execute(sql, params, **kwargs)
        return total

    def _execute_cursor(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        """Execute `sql` and return an open native cursor for cursor-backed drivers."""
        raise NotImplementedError

    def execute_tuples(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[tuple[Any, ...]]:
        """Execute a query and return unboxed tuple rows."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                if cur.description is None:
                    return []
                rows: list[tuple[Any, ...]] = cur.fetchall()
                return rows
            finally:
                cur.close()
        rows, _ = self.execute_with_description(sql, parameters, **kwargs)
        return rows

    def execute_with_description(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Execute a query and return `(tuple_rows, column_names)`."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                if description is None:
                    return [], ()
                names = tuple(col[0] for col in description)
                rows: list[tuple[Any, ...]] = cur.fetchall()
                return rows, names
            finally:
                cur.close()
        raise NotImplementedError

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Execute a `SELECT` query and hydrate rows into dictionaries or `schema_type` instances."""
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows, cols, schema_type)

    def select_one(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first row, raising `NotFoundError` when 0 rows match."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                row = cur.fetchone() if description is not None else None
                if row is None or description is None:
                    raise self._no_row_error()
                names = tuple(col[0] for col in description)
                return self.hydrate_rows((row,), names, schema_type)[0]
            finally:
                cur.close()
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            raise self._no_row_error()
        return self.hydrate_rows((rows[0],), cols, schema_type)[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any | None:
        """Execute a query and return the first row or `None` when empty."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                row = cur.fetchone() if description is not None else None
                if row is None or description is None:
                    return None
                names = tuple(col[0] for col in description)
                return self.hydrate_rows((row,), names, schema_type)[0]
            finally:
                cur.close()
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            return None
        return self.hydrate_rows((rows[0],), cols, schema_type)[0]

    def select_many(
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
            cur = self._execute_cursor(sql, parameters)
            try:
                description = cur.description
                if description is None:
                    return []
                rows = cur.fetchmany(size)
                names = tuple(col[0] for col in description)
                return self.hydrate_rows(rows, names, schema_type)
            finally:
                cur.close()
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        return self.hydrate_rows(rows[:size], cols, schema_type)

    def select_value(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a query and return the first scalar column, raising `NotFoundError` when 0 rows match."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                row = cur.fetchone() if cur.description is not None else None
                if row is None:
                    raise self._no_row_error()
                return self._coerce_scalar(row[0] if row else None, value_type)
            finally:
                cur.close()
        rows, _ = self.execute_with_description(sql, parameters, **kwargs)
        if not rows:
            raise self._no_row_error()
        if not rows[0]:
            return None
        return self._coerce_scalar(rows[0][0], value_type)

    def select_value_or_none(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        value_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> Any:
        """Execute a `SELECT` query and return the first scalar value or `None` when empty."""
        if self._cursor_backed:
            cur = self._execute_cursor(sql, parameters)
            try:
                row = cur.fetchone() if cur.description is not None else None
                if row is None:
                    return None
                return self._coerce_scalar(row[0] if row else None, value_type)
            finally:
                cur.close()
        rows, _ = self.execute_with_description(sql, parameters, **kwargs)
        if not rows or not rows[0]:
            return None
        return self._coerce_scalar(rows[0][0], value_type)

    def select_with_total(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
        **kwargs: Any,
    ) -> tuple[list[Any], int]:
        """Execute a `SELECT` query and return `(rows, total_count)`."""
        rows = self.select(sql, parameters, schema_type=schema_type, **kwargs)
        count_sql = self._build_limit_count_sql(sql)
        if count_sql is not None:
            total_val = self.select_value(count_sql, parameters)
            return rows, int(total_val or 0)
        return rows, len(rows)

    def select_to_arrow(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        threshold_rows: int = ARROW_SHM_THRESHOLD_ROWS,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Execute a query and return a zero-copy `ArrowCursor`."""
        rows, cols = self.execute_with_description(sql, parameters, **kwargs)
        return ArrowCursor.from_rows(rows, cols, threshold_rows=threshold_rows)

    def stream_arrow_batches(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        batch_size: int = 65_536,
        **kwargs: Any,
    ) -> Iterator[Any]:
        """Execute a query and yield Arrow record batches of at most `batch_size` rows."""
        chunk = max(1, int(batch_size))
        cursor = self.select_to_arrow(sql, parameters, **kwargs)
        table = cursor.to_arrow_table()
        batches = table.to_batches(max_chunksize=chunk)
        if batches:
            yield from batches
            return
        if cursor.row_count == 0:
            return
        rows = cursor.to_pylist()
        for idx in range(0, len(rows), chunk):
            yield rows[idx : idx + chunk]

    def load_from_arrow(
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
        return self.execute_many(sql, rows, **kwargs)
