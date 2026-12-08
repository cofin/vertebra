"""Shared SQLSpec unit-test doubles for cursors, streams, pools, and native bind connections."""

from __future__ import annotations

import contextlib
import sqlite3
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal, Self, cast

from sqlspec.core import ParameterStyle, StatementConfig

from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.extensions.sqlspec._driver import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.adapters.duckdb import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Iterable, Mapping, Sequence
    from types import TracebackType

__all__ = (
    "CountingAsyncCursor",
    "CountingDriver",
    "CountingSyncCursor",
    "EMBEDDED_NATIVE_DRIVERS",
    "FakeAsyncPool",
    "FakeCursorWithRowId",
    "FakeSyncPool",
    "LazyAsyncStreamDriver",
    "LazySyncStreamDriver",
    "NativeBindConnection",
    "RecordingAsyncCursor",
    "RecordingAsyncNativeDriver",
    "RecordingSyncCursor",
    "RecordingSyncNativeDriver",
    "SampleAsyncAdapter",
    "SampleSyncAdapter",
    "TrackingStream",
    "enter_context",
    "make_async_items_config",
    "make_sync_items_config",
)

_ROW_RETURNING_PREFIXES = ("SELECT", "WITH", "PRAGMA", "VALUES", "GRAPH")


def _is_row_returning_sql(sql: str) -> bool:
    """Return whether a SQL statement produces result rows in recording cursor doubles."""
    upper = sql.lstrip().upper()
    return upper.startswith(_ROW_RETURNING_PREFIXES) or "RETURNING" in upper or "THEN RETURN" in upper


def _resolve_result_set(
    driver: Any,
    *,
    fallback_column: str | None,
) -> tuple[tuple[tuple[Any, ...], ...], list[tuple[Any, ...]]]:
    """Extract PEP 249 cursor description and tuple rows from a recording driver double."""
    description_cols = getattr(driver, "description_cols", None)
    description_rows = getattr(driver, "description_rows", None)
    if description_cols:
        cols = list(description_cols)
        rows = [
            tuple(row) if isinstance(row, (tuple, list)) else tuple(row[col] for col in cols)
            for row in (description_rows or ())
        ]
        return tuple((col, None, None, None, None, None, None) for col in cols), rows

    select_rows = getattr(driver, "select_rows", None)
    if select_rows:
        cols = list(select_rows[0].keys())
        rows = [tuple(row[col] for col in cols) for row in select_rows]
        return tuple((col, None, None, None, None, None, None) for col in cols), rows

    driver_cols = getattr(driver, "_columns", None)
    driver_rows = getattr(driver, "_rows", None)
    if driver_cols:
        cols = list(driver_cols)
        rows = [tuple(row.get(col) for col in cols) for row in (driver_rows or ())]
        return tuple((col, None, None, None, None, None, None) for col in cols), rows
    if driver_rows:
        cols = list(driver_rows[0].keys())
        rows = [tuple(row.get(col) for col in cols) for row in driver_rows]
        return tuple((col, None, None, None, None, None, None) for col in cols), rows

    if fallback_column is not None:
        return ((fallback_column, None, None, None, None, None, None),), []
    return (), []


class TrackingStream:
    """Minimal row stream double recording session-exit stream closure."""

    def __init__(self) -> None:
        self.closed = False
        self.closed_errors: list[bool] = []

    def _close_for_session_exit(self, *, error: bool = False) -> None:
        self.closed = True
        self.closed_errors.append(error)

    async def _aclose_for_session_exit(self, *, error: bool = False) -> None:
        self.closed = True
        self.closed_errors.append(error)

    def _mark_session_closed(self) -> None:
        self.closed = True


class RecordingSyncCursor:
    """Sync DB-API cursor double recording calls onto a backing native driver double."""

    def __init__(
        self,
        driver: Any,
        *,
        record_kwargs: dict[str, Any] | None = None,
        group_call_args: bool = False,
        fallback_column: str | None = "column_0",
        select_rowcount: int | None = -1,
    ) -> None:
        self._driver = driver
        self._record_kwargs = dict(record_kwargs or {})
        self._group_call_args = group_call_args
        self._fallback_column = fallback_column
        self._select_rowcount = select_rowcount
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: int | None = None
        self.arraysize: int = 1
        self.closed: bool = False
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, parameters: Any = None) -> Self:
        """Record an execute call and populate rows when the SQL returns results."""
        if self._group_call_args:
            self._driver.calls.append(("execute", (sql, parameters), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("execute", sql, parameters))
        if _is_row_returning_sql(sql):
            self.description, self._rows = _resolve_result_set(
                self._driver,
                fallback_column=self._fallback_column,
            )
            self.rowcount = len(self._rows) if self._select_rowcount is None else self._select_rowcount
            return self
        self.description = None
        self._rows = []
        self.rowcount = 1
        return self

    def executemany(self, sql: str, parameter_sets: Iterable[Any]) -> Self:
        """Record a batched executemany call and update rowcount."""
        batch = list(parameter_sets)
        if self._group_call_args:
            self._driver.calls.append(("executemany", (sql, batch), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("executemany", sql, batch))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        rows = self._rows
        self._rows = []
        return rows

    def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` if exhausted."""
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk

    def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class RecordingAsyncCursor:
    """Async DB-API cursor double recording calls onto a backing native async driver double."""

    def __init__(
        self,
        driver: Any,
        *,
        record_kwargs: dict[str, Any] | None = None,
        group_call_args: bool = False,
        fallback_column: str | None = "column_0",
        select_rowcount: int | None = -1,
    ) -> None:
        self._driver = driver
        self._record_kwargs = dict(record_kwargs or {})
        self._group_call_args = group_call_args
        self._fallback_column = fallback_column
        self._select_rowcount = select_rowcount
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: int | None = None
        self.arraysize: int = 1
        self.closed: bool = False
        self._rows: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, parameters: Any = None) -> Self:
        """Record an async execute call and populate rows when the SQL returns results."""
        if self._group_call_args:
            self._driver.calls.append(("execute", (sql, parameters), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("execute", sql, parameters))
        if _is_row_returning_sql(sql):
            self.description, self._rows = _resolve_result_set(
                self._driver,
                fallback_column=self._fallback_column,
            )
            self.rowcount = len(self._rows) if self._select_rowcount is None else self._select_rowcount
            return self
        self.description = None
        self._rows = []
        self.rowcount = 1
        return self

    async def executemany(self, sql: str, parameter_sets: Iterable[Any]) -> Self:
        """Record a batched async executemany call and update rowcount."""
        batch = list(parameter_sets)
        if self._group_call_args:
            self._driver.calls.append(("executemany", (sql, batch), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("executemany", sql, batch))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)
        return self

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        rows = self._rows
        self._rows = []
        return rows

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` if exhausted."""
        return self._rows.pop(0) if self._rows else None

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk

    async def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class CountingSyncCursor:
    """Sync cursor double that proxies a native cursor or serves synthetic rows while counting calls."""

    def __init__(
        self,
        inner: Any | None = None,
        counter: dict[str, int] | None = None,
        *,
        rows: list[tuple[Any, ...]] | None = None,
        description: tuple[tuple[Any, ...], ...] | None = None,
        rowcount: int = 0,
        error: BaseException | None = None,
    ) -> None:
        self._inner = inner
        self._counter = counter
        self._rows = list(rows or [])
        self._description = description
        self._rowcount = rowcount
        self._error = error
        self._current_description: tuple[tuple[Any, ...], ...] | None = None
        self._current_rowcount: int = -1
        self.execute_calls: list[tuple[str, Any]] = []
        self.executemany_calls: list[tuple[str, list[Any]]] = []
        self.fetchall_calls: int = 0
        self.close_calls: int = 0

    def _bump(self, name: str) -> None:
        if self._counter is not None:
            self._counter[name] = self._counter.get(name, 0) + 1

    def execute(self, sql: str, params: Any = None) -> Any:
        """Execute a statement via the wrapped cursor or synthetic fixture state."""
        self._bump("execute")
        self.execute_calls.append((sql, params))
        if self._inner is not None:
            if params is None:
                return self._inner.execute(sql)
            return self._inner.execute(sql, params)
        if self._error is not None:
            raise self._error
        self._current_description = self._description
        self._current_rowcount = len(self._rows) if self._description is not None else self._rowcount
        return self

    def executemany(self, sql: str, params_seq: Any) -> Any:
        """Execute a parameter batch via the wrapped cursor or synthetic fixture state."""
        self._bump("executemany")
        if self._inner is not None:
            return self._inner.executemany(sql, params_seq)
        batch = list(params_seq)
        self.executemany_calls.append((sql, batch))
        self._current_description = None
        self._current_rowcount = len(batch)
        return self

    def fetchall(self) -> Any:
        """Fetch all rows via the wrapped cursor or synthetic rows."""
        self._bump("fetchall")
        self.fetchall_calls += 1
        if self._inner is not None:
            return self._inner.fetchall()
        return list(self._rows)

    def fetchone(self) -> Any:
        """Fetch one row via the wrapped cursor or synthetic rows."""
        self._bump("fetchone")
        if self._inner is not None:
            return self._inner.fetchone()
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int | None = None) -> Any:
        """Fetch up to ``size`` rows via the wrapped cursor or synthetic rows."""
        self._bump("fetchmany")
        if self._inner is not None:
            if size is None:
                return self._inner.fetchmany()
            return self._inner.fetchmany(size)
        count = 1 if size is None else size
        chunk = self._rows[:count]
        self._rows = self._rows[count:]
        return chunk

    def close(self) -> None:
        """Close the wrapped cursor if present and increment close counters."""
        self._bump("close")
        self.close_calls += 1
        if self._inner is not None:
            self._inner.close()

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        """Return cursor column metadata and record property access."""
        self._bump("description")
        if self._inner is not None:
            return cast("tuple[tuple[Any, ...], ...] | None", self._inner.description)
        return self._current_description

    @property
    def rowcount(self) -> int:
        """Return cursor rowcount and record property access."""
        self._bump("rowcount")
        if self._inner is not None:
            return int(self._inner.rowcount)
        return self._current_rowcount

    @property
    def lastrowid(self) -> Any:
        """Return cursor lastrowid and record property access."""
        self._bump("lastrowid")
        if self._inner is not None:
            return self._inner.lastrowid
        return None


class CountingAsyncCursor:
    """Async cursor double wrapping either a native async cursor or a ``CountingSyncCursor``."""

    def __init__(self, inner: Any, counter: dict[str, int] | None = None) -> None:
        self._inner = inner
        self._counter = counter
        self._sync_inner = isinstance(inner, CountingSyncCursor)

    def _bump(self, name: str) -> None:
        if self._counter is not None:
            self._counter[name] = self._counter.get(name, 0) + 1

    async def execute(self, sql: str, params: Any = None) -> Any:
        """Execute a statement asynchronously and increment the execute counter."""
        self._bump("execute")
        if self._sync_inner:
            self._inner.execute(sql, params)
            return self
        if params is None:
            return await self._inner.execute(sql)
        return await self._inner.execute(sql, params)

    async def executemany(self, sql: str, params_seq: Any) -> Any:
        """Execute a parameter batch asynchronously and increment the executemany counter."""
        self._bump("executemany")
        if self._sync_inner:
            self._inner.executemany(sql, params_seq)
            return self
        return await self._inner.executemany(sql, params_seq)

    async def fetchall(self) -> Any:
        """Fetch all rows asynchronously and increment the fetchall counter."""
        self._bump("fetchall")
        if self._sync_inner:
            return self._inner.fetchall()
        return await self._inner.fetchall()

    async def fetchone(self) -> Any:
        """Fetch one row asynchronously and increment the fetchone counter."""
        self._bump("fetchone")
        if self._sync_inner:
            return self._inner.fetchone()
        return await self._inner.fetchone()

    async def fetchmany(self, size: int | None = None) -> Any:
        """Fetch up to ``size`` rows asynchronously and increment the fetchmany counter."""
        self._bump("fetchmany")
        if self._sync_inner:
            return self._inner.fetchmany(size)
        if size is None:
            return await self._inner.fetchmany()
        return await self._inner.fetchmany(size)

    async def close(self) -> None:
        """Close the wrapped cursor asynchronously and increment the close counter."""
        self._bump("close")
        if self._sync_inner:
            self._inner.close()
            return
        await self._inner.close()

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        """Return cursor column metadata and record property access."""
        self._bump("description")
        return cast("tuple[tuple[Any, ...], ...] | None", self._inner.description)

    @property
    def rowcount(self) -> int:
        """Return cursor rowcount and record property access."""
        self._bump("rowcount")
        return int(self._inner.rowcount)

    @property
    def lastrowid(self) -> Any:
        """Return cursor lastrowid and record property access."""
        self._bump("lastrowid")
        return self._inner.lastrowid


class FakeCursorWithRowId:
    """Minimal cursor double exposing a configurable ``lastrowid`` attribute."""

    lastrowid: int = 99

    def __init__(self, lastrowid: int = 99) -> None:
        self.lastrowid = lastrowid


class FakeSyncPool:
    """Synchronous pool double recording ``sync_acquire`` and ``sync_release`` lifecycle events."""

    def __init__(
        self,
        conn_or_factory: Any,
        *,
        events: list[str] | None = None,
    ) -> None:
        self._conn_or_factory = conn_or_factory
        self.events: list[str] = events if events is not None else []

    @contextlib.contextmanager
    def get_connection(self) -> Generator[Any, None, None]:
        """Yield a sync connection and record acquire and release lifecycle events."""
        conn = self._conn_or_factory() if callable(self._conn_or_factory) else self._conn_or_factory
        self.events.append("sync_acquire")
        try:
            yield conn
        finally:
            self.events.append("sync_release")


class FakeAsyncPool:
    """Asynchronous pool double recording ``async_acquire`` and ``async_release`` lifecycle events."""

    def __init__(
        self,
        conn_or_factory: Any,
        *,
        events: list[str] | None = None,
    ) -> None:
        self._conn_or_factory = conn_or_factory
        self.events: list[str] = events if events is not None else []

    @contextlib.asynccontextmanager
    async def get_connection(self) -> AsyncGenerator[Any, None]:
        """Yield an async connection and record acquire and release lifecycle events."""
        conn = self._conn_or_factory() if callable(self._conn_or_factory) else self._conn_or_factory
        self.events.append("async_acquire")
        try:
            yield conn
        finally:
            self.events.append("async_release")


class _NativeBindCursor:
    """SQLite-backed cursor recording raw SQL and binds before placeholder adaptation."""

    def __init__(
        self,
        port: NativeBindConnection,
        cursor: sqlite3.Cursor,
        *,
        lazy_begin: bool = False,
    ) -> None:
        self._port = port
        self._cursor = cursor
        self._lazy_begin = lazy_begin
        self._rows: list[Any] | None = None

    @property
    def description(self) -> Any:
        """Return underlying SQLite cursor description."""
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        """Return underlying SQLite cursor rowcount."""
        return self._cursor.rowcount

    @property
    def lastrowid(self) -> Any:
        """Return underlying SQLite cursor lastrowid."""
        return self._cursor.lastrowid

    def execute(self, sql: str, params: Any = None) -> Self:
        """Record raw SQL and parameters, adapt placeholders, and execute against SQLite."""
        if self._lazy_begin and not self._port._in_tx:
            self._port.begin()
        self._port.calls.append((sql, params))
        adapted_sql, bound = self._port._adapt_sqlite(sql, params)
        self._cursor.execute(adapted_sql, bound)
        self._rows = list(self._cursor.fetchall()) if self._cursor.description is not None else None
        if not self._lazy_begin and not self._port._in_tx:
            self._port.raw.commit()
        return self

    def executemany(self, sql: str, param_sets: Any) -> Self:
        """Record each parameter set, adapt placeholders, and execute a batch against SQLite."""
        if self._lazy_begin and not self._port._in_tx:
            self._port.begin()
        adapted_rows: list[Any] = []
        adapted_sql = sql
        for params in param_sets:
            self._port.calls.append((sql, params))
            adapted_sql, bound = self._port._adapt_sqlite(sql, params)
            adapted_rows.append(bound)
        self._cursor.executemany(adapted_sql, adapted_rows)
        self._rows = None
        if not self._lazy_begin and not self._port._in_tx:
            self._port.raw.commit()
        return self

    def fetchone(self) -> Any:
        """Return the next buffered or SQLite cursor row."""
        if self._rows is not None:
            return self._rows.pop(0) if self._rows else None
        return self._cursor.fetchone()

    def fetchmany(self, size: int = 1) -> list[Any]:
        """Return up to ``size`` buffered or SQLite cursor rows."""
        if self._rows is not None:
            out = self._rows[:size]
            del self._rows[:size]
            return out
        return self._cursor.fetchmany(size)

    def fetchall(self) -> list[Any]:
        """Return all remaining buffered or SQLite cursor rows."""
        if self._rows is not None:
            out = list(self._rows)
            self._rows.clear()
            return out
        return self._cursor.fetchall()

    def close(self) -> None:
        """Close the underlying SQLite cursor."""
        self._cursor.close()


class NativeBindConnection:
    """DBAPI database port recording native placeholders before SQLite adaptation."""

    def __init__(self) -> None:
        self.raw = sqlite3.connect(":memory:")
        self.raw.execute("CREATE TABLE stack_items (id INTEGER)")
        self.calls: list[tuple[str, Any]] = []
        self._in_tx = False
        self.is_closed = False
        self.closed = False

    @property
    def in_transaction(self) -> bool:
        """Return whether an explicit transaction is currently active."""
        return self._in_tx

    def connection(self) -> Self:
        """Return this connection handle."""
        return self

    def cursor(self, *, lazy_begin: bool = False) -> _NativeBindCursor:
        """Create a recording cursor backed by the in-memory SQLite connection."""
        return _NativeBindCursor(self, self.raw.cursor(), lazy_begin=lazy_begin)

    @staticmethod
    def _adapt_sqlite(sql: str, params: Any = None) -> tuple[str, Any]:
        if "$1" in sql and params is not None:
            return sql, {str(index): value for index, value in enumerate(params, 1)}
        return sql.replace("%s", "?"), list(params) if isinstance(params, (list, tuple)) else (params or ())

    def execute(self, sql: str, params: Any = None) -> int:
        """Record and execute one SQL statement, returning affected rowcount."""
        bound = list(params) if params is not None else []
        self.calls.append((sql, bound))
        adapted_sql, adapted_bound = self._adapt_sqlite(sql, bound)
        cur = self.raw.cursor()
        try:
            cur.execute(adapted_sql, adapted_bound)
            return int(cur.rowcount) if cur.rowcount >= 0 else 0
        finally:
            cur.close()

    def execute_many(self, sql: str, param_sets: Any) -> int:
        """Execute ``sql`` once per parameter set and sum affected rowcounts."""
        total = 0
        for params in param_sets:
            total += self.execute(sql, params)
        return total

    def execute_with_description(self, sql: str, params: Any = None) -> tuple[list[tuple[Any, ...]], list[str]]:
        """Execute ``sql`` and return tuple rows together with column names."""
        bound = list(params) if params is not None else []
        self.calls.append((sql, bound))
        adapted_sql, adapted_bound = self._adapt_sqlite(sql, bound)
        cur = self.raw.cursor()
        try:
            cur.execute(adapted_sql, adapted_bound)
            rows = [tuple(row) for row in cur.fetchall()]
            cols = [str(col[0]) for col in (cur.description or ())]
            return rows, cols
        finally:
            cur.close()

    def fetch_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        """Execute ``sql`` and materialize all rows as column-keyed dicts."""
        rows, cols = NativeBindConnection.execute_with_description(self, sql, params)
        return [dict(zip(cols, row, strict=False)) for row in rows]

    def begin(self) -> None:
        """Mark the connection as inside an active transaction."""
        self._in_tx = True

    def savepoint(self, name: str) -> None:
        """Create a SQLite savepoint."""
        self.raw.execute(f"SAVEPOINT {name}")

    def release_savepoint(self, name: str) -> None:
        """Release a SQLite savepoint."""
        self.raw.execute(f"RELEASE SAVEPOINT {name}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Roll back to a SQLite savepoint."""
        self.raw.execute(f"ROLLBACK TO SAVEPOINT {name}")

    def commit(self) -> None:
        """Commit the active transaction on the backing SQLite connection."""
        self._in_tx = False
        self.raw.commit()

    def rollback(self) -> None:
        """Roll back the active transaction on the backing SQLite connection."""
        self._in_tx = False
        self.raw.rollback()

    def close(self) -> None:
        """Close the backing SQLite connection and mark this port closed."""
        self._in_tx = False
        self.is_closed = True
        self.closed = True
        self.raw.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        return None


class RecordingSyncNativeDriver(SyncDatabaseDriver[Any]):
    """Minimal native sync driver double recording calls for BaseSyncDriver verification."""

    def __init__(self, rows: list[dict[str, Any]] | None = None, columns: list[str] | None = None) -> None:
        self._in_tx = False
        self._closed = False
        self.calls: list[tuple[str, str, Any]] = []
        self._rows = list(rows or [])
        self._columns = list(columns or [])

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    def open(self) -> None:
        self._closed = False

    def close(self) -> None:
        self._closed = True

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        return 1

    def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]] = (),
        **kwargs: Any,
    ) -> int:
        _ = kwargs
        batch = list(parameter_sets)
        self.calls.append(("execute_many", sql, batch))
        return len(batch)

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows = [tuple(r.get(c) for c in self._columns) for r in self._rows]
        return tuple_rows, tuple(self._columns)

    def begin(self) -> None:
        self._in_tx = True

    def commit(self) -> None:
        self._in_tx = False

    def rollback(self) -> None:
        self._in_tx = False

    def cursor(self, *, lazy_begin: bool = False) -> RecordingSyncCursor:
        _ = lazy_begin
        return RecordingSyncCursor(self)


class RecordingAsyncNativeDriver(AsyncDatabaseDriver[Any]):
    """Minimal native async driver double recording calls for BaseAsyncDriver verification."""

    def __init__(self, rows: list[dict[str, Any]] | None = None, columns: list[str] | None = None) -> None:
        self._in_tx = False
        self._closed = False
        self.calls: list[tuple[str, str, Any]] = []
        self._rows = list(rows or [])
        self._columns = list(columns or [])

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    async def open(self) -> None:
        self._closed = False

    async def close(self) -> None:
        self._closed = True

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        return 1

    async def execute_many(
        self,
        sql: str,
        parameter_sets: Sequence[Sequence[Any] | Mapping[str, Any]] = (),
        **kwargs: Any,
    ) -> int:
        _ = kwargs
        batch = list(parameter_sets)
        self.calls.append(("execute_many", sql, batch))
        return len(batch)

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows = [tuple(r.get(c) for c in self._columns) for r in self._rows]
        return tuple_rows, tuple(self._columns)

    async def begin(self) -> None:
        self._in_tx = True

    async def commit(self) -> None:
        self._in_tx = False

    async def rollback(self) -> None:
        self._in_tx = False

    def cursor(self, *, lazy_begin: bool = False) -> RecordingAsyncCursor:
        _ = lazy_begin
        return RecordingAsyncCursor(self)


class SampleSyncAdapter(BaseSyncDriver):
    """Concrete BaseSyncDriver subclass for sqlite qmark execution."""

    dialect = "sqlite"

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        return cls._build_statement_config("sqlite", ParameterStyle.QMARK)


class SampleAsyncAdapter(BaseAsyncDriver):
    """Concrete BaseAsyncDriver subclass for sqlite qmark execution."""

    dialect = "sqlite"

    @classmethod
    def _default_statement_config(cls) -> StatementConfig:
        return BaseSyncDriver._build_statement_config("sqlite", ParameterStyle.QMARK)


class CountingDriver:
    """Proxy around a real native sync or async driver counting cursor openings and forwarded attributes."""

    def __init__(self, inner: Any, mode: Literal["sync", "async"]) -> None:
        self._inner = inner
        self._mode = mode
        self.config = inner.config
        self.cursor_calls = 0
        self.cursor_counts: dict[str, int] = {}
        self.forwarded_names: list[str] = []

    def cursor(self) -> CountingSyncCursor | CountingAsyncCursor:
        self.cursor_calls += 1
        cursor_cls = CountingSyncCursor if self._mode == "sync" else CountingAsyncCursor
        return cursor_cls(self._inner.cursor(), self.cursor_counts)

    def __getattr__(self, name: str) -> Any:
        self.forwarded_names.append(name)
        return getattr(self._inner, name)


EMBEDDED_NATIVE_DRIVERS: dict[tuple[Literal["sync", "async"], str], tuple[type[Any], Any, type[Any]]] = {
    ("sync", "sqlite"): (SyncSQLiteDriver, SQLiteConfig(path=":memory:"), SQLiteSyncDriver),
    ("async", "sqlite"): (AsyncSQLiteDriver, SQLiteConfig(path=":memory:"), SQLiteAsyncDriver),
    ("sync", "duckdb"): (SyncDuckDBDriver, DuckDBConfig(path=":memory:"), DuckDBSyncDriver),
    ("async", "duckdb"): (AsyncDuckDBDriver, DuckDBConfig(path=":memory:"), DuckDBAsyncDriver),
}


def make_sync_items_config(
    *,
    path: str = ":memory:",
    bind_key: str = "default",
    seed_rows: list[tuple[int, str]] | None = None,
) -> SQLiteSyncConfig:
    """Create a SQLiteSyncConfig initialized with the items table and optional seed rows."""
    cfg = SQLiteSyncConfig(path=path, bind_key=bind_key, share_pool=False)
    with cfg.provide_session() as sess:
        sess.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        if seed_rows:
            sess.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", seed_rows)
    return cfg


async def make_async_items_config(
    *,
    path: str = ":memory:",
    bind_key: str = "default",
    seed_rows: list[tuple[int, str]] | None = None,
) -> SQLiteAsyncConfig:
    """Create a SQLiteAsyncConfig initialized with the items table and optional seed rows."""
    cfg = SQLiteAsyncConfig(path=path, bind_key=bind_key, share_pool=False)
    async with cfg.provide_session() as sess:
        await sess.execute("CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        if seed_rows:
            await sess.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", seed_rows)
    return cfg


@asynccontextmanager
async def enter_context(mode: Literal["sync", "async"], cm: Any) -> AsyncGenerator[Any, None]:
    """Enter a sync or async context manager based strictly on ``mode``."""
    if mode == "async":
        async with cm as value:
            yield value
        return
    with cm as value:
        yield value


class LazySyncStreamDriver(SQLiteSyncDriver):
    """SQLiteSyncDriver subclass with lazy row stream tracking for stream lifecycle tests."""

    def __init__(self, connection: Any, *, raise_on_close: bool = False) -> None:
        super().__init__(connection)
        self.yielded_count = 0
        self.closed_count = 0
        self.raise_on_close = raise_on_close

    def select_stream(self, statement: Any, /, *parameters: Any, chunk_size: int = 1000, **kwargs: Any) -> Any:
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _LazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __iter__(self) -> _LazyIter:
                return self

            def __next__(self) -> dict[str, Any]:
                if driver.yielded_count >= 5:
                    raise StopIteration
                driver.yielded_count += 1
                return {"id": driver.yielded_count, "name": f"s-{driver.yielded_count}"}

            def close(self) -> None:
                driver.closed_count += 1
                if driver.raise_on_close:
                    raise RuntimeError("close failure")

        return _LazyIter()


class LazyAsyncStreamDriver(SQLiteAsyncDriver):
    """SQLiteAsyncDriver subclass with lazy async row stream tracking for stream lifecycle tests."""

    def __init__(self, connection: Any, *, raise_on_close: bool = False) -> None:
        super().__init__(connection)
        self.yielded_count = 0
        self.closed_count = 0
        self.raise_on_close = raise_on_close

    def select_stream(self, statement: Any, /, *parameters: Any, chunk_size: int = 1000, **kwargs: Any) -> Any:
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _AsyncLazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __aiter__(self) -> _AsyncLazyIter:
                return self

            async def __anext__(self) -> dict[str, Any]:
                if driver.yielded_count >= 5:
                    raise StopAsyncIteration
                driver.yielded_count += 1
                return {"id": driver.yielded_count, "name": f"as-{driver.yielded_count}"}

            async def aclose(self) -> None:
                driver.closed_count += 1
                if driver.raise_on_close:
                    raise RuntimeError("async close failure")

        return _AsyncLazyIter()
