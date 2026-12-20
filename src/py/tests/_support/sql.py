"""Unified SQL, database driver, and SQLSpec unit-test doubles."""

import asyncio
import base64
import contextlib
import re
import sqlite3
from collections.abc import Mapping
from contextlib import asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, Literal, Self, cast

from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig, NoPoolSyncConfig, SyncDatabaseConfig
from sqlspec.core import ParameterStyle, StatementConfig

from tests._support import enter_context, settle
from tests._support.sql_adapters.bigquery import MockBigQueryRestServer
from tests._support.sql_adapters.spanner import (
    ClosableFakeSpannerClient,
    FakeAsyncSpannerClient,
    FakeSpannerClient,
)
from vertebra.db import ArrowCursor, AsyncAlloyDBDialer, ChangeEvent, NotFoundError
from vertebra.db.adapters.bigquery import BigQueryConfig, BigQueryDryRunResult, ObjectTableConfig
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, DuckDBConfig, SyncDuckDBDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.driver import AsyncDatabaseDriver, SyncDatabaseDriver
from vertebra.db.driver.capabilities import NotificationEvent
from vertebra.extensions.sqlspec import ObjectStoreBackend
from vertebra.extensions.sqlspec.adapters.duckdb import DuckDBAsyncDriver, DuckDBSyncDriver
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteAsyncDriver,
    SQLiteSyncConfig,
    SQLiteSyncDriver,
)
from vertebra.extensions.sqlspec.driver import BaseAsyncDriver, BaseSyncDriver

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Generator,
        Iterable,
        Sequence,
    )
    from types import TracebackType

__all__ = (
    "EMBEDDED_NATIVE_DRIVERS",
    "ClosableFakeSpannerClient",
    "ConformingAsyncChangeSource",
    "ConformingNotificationSource",
    "CountingAsyncCursor",
    "CountingAwaitable",
    "CountingClient",
    "CountingDriver",
    "CountingSyncCursor",
    "DelegatingAsyncCursor",
    "DelegatingSyncCursor",
    "ExecuteOnlyAsyncConn",
    "ExecuteOnlySyncConn",
    "FailingAsyncConfig",
    "FailingAsyncSession",
    "FailingRollbackAsyncConn",
    "FailingRollbackSyncConn",
    "FailingSyncConfig",
    "FailingSyncSession",
    "FakeAsyncDataDictionaryDriver",
    "FakeAsyncPool",
    "FakeAsyncSpannerClient",
    "FakeCursorWithRowId",
    "FakeDataDictionaryDriver",
    "FakeReader",
    "FakeSpannerClient",
    "FakeSyncPool",
    "FakeWriter",
    "InMemoryBigQueryEngine",
    "LazyAsyncStreamDriver",
    "LazySyncStreamDriver",
    "LifecycleAsyncPoolConfig",
    "LifecycleSyncPoolConfig",
    "MockBigQueryRestServer",
    "NativeBindConnection",
    "NoPoolAsyncTestConfig",
    "NoTransactionSyncConfig",
    "RecordingAsyncConfig",
    "RecordingAsyncConn",
    "RecordingAsyncCursor",
    "RecordingAsyncNativeDriver",
    "RecordingConfigMixin",
    "RecordingSession",
    "RecordingSyncConfig",
    "RecordingSyncConn",
    "RecordingSyncCursor",
    "RecordingSyncNativeDriver",
    "ResettableAsyncNative",
    "ResettableSyncNative",
    "RollbackOnlyAsyncConn",
    "RollbackOnlySyncConn",
    "SampleAsyncAdapter",
    "SampleSyncAdapter",
    "SavepointAsyncConn",
    "SavepointSyncConn",
    "ScriptedAsyncConfig",
    "ScriptedAsyncDriver",
    "ScriptedResult",
    "ScriptedSyncConfig",
    "ScriptedSyncDriver",
    "SimulatedAsyncCoreDriver",
    "SimulatedAsyncCursor",
    "SimulatedSyncCoreDriver",
    "SimulatedSyncCursor",
    "StoreFakeSpannerClient",
    "ToggleRollbackAsyncDriver",
    "ToggleRollbackSyncDriver",
    "TrackingStream",
    "TxRecordingAsyncNative",
    "TxRecordingSyncNative",
    "enter_context",
    "is_row_returning_sql",
    "make_async_items_config",
    "make_sync_items_config",
    "settle",
)

_ROW_RETURNING_PREFIXES = ("SELECT", "WITH", "SHOW", "PRAGMA", "VALUES", "GRAPH")


def is_row_returning_sql(sql: str) -> bool:
    """Return whether a SQL statement produces result rows in test-double cursors."""
    upper = sql.lstrip().upper()
    return (
        upper.startswith(_ROW_RETURNING_PREFIXES)
        or "RETURNING" in upper
        or "THEN RETURN" in upper
        or " OUTPUT " in upper
    )


def _make_description(columns: "Sequence[Any]") -> tuple[tuple[Any, ...], ...]:
    """Build a PEP 249 7-tuple description sequence from column names."""
    return tuple((str(col), None, None, None, None, None, None) for col in columns)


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
        return _make_description(cols), rows

    select_rows = getattr(driver, "select_rows", None)
    if select_rows:
        cols = list(select_rows[0].keys())
        rows = [tuple(row[col] for col in cols) for row in select_rows]
        return _make_description(cols), rows

    driver_cols = getattr(driver, "_columns", None)
    driver_rows = getattr(driver, "_rows", None)
    if driver_cols:
        cols = list(driver_cols)
        rows = [tuple(row.get(col) for col in cols) for row in (driver_rows or ())]
        return _make_description(cols), rows
    if driver_rows:
        cols = list(driver_rows[0].keys())
        rows = [tuple(row.get(col) for col in cols) for row in driver_rows]
        return _make_description(cols), rows

    if fallback_column is not None:
        return ((fallback_column, None, None, None, None, None, None),), []
    return (), []


class _CursorBufferMixin:
    """Shared PEP 249 row-buffer draining helpers for sync and async test-double cursors."""

    _rows: list[tuple[Any, ...]]

    def _drain_all(self) -> list[tuple[Any, ...]]:
        rows = list(self._rows)
        self._rows = []
        return rows

    def _pop_one(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def _pop_many(self, size: int = 1) -> list[tuple[Any, ...]]:
        chunk = self._rows[:size]
        self._rows = self._rows[size:]
        return chunk


class CountingAwaitable:
    """Awaitable wrapper tracking await counts and optional start/end hooks."""

    def __init__(
        self,
        inner: "Awaitable[Any]",
        counter: list[int] | None = None,
        *,
        on_start: "Callable[[], None] | None" = None,
        on_end: "Callable[[], None] | None" = None,
    ) -> None:
        self._inner = inner
        self._counter = counter
        self._on_start = on_start
        self._on_end = on_end
        self.await_count = 0

    def __await__(self) -> "Generator[Any, None, Any]":
        """Increment counters and delegate to the wrapped awaitable."""
        if self._on_end is not None:
            return self._await_with_hooks()
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        return self._inner.__await__()

    def _await_with_hooks(self) -> "Generator[Any, None, Any]":
        self.await_count += 1
        if self._counter is not None:
            self._counter[0] += 1
        if self._on_start is not None:
            self._on_start()
        try:
            return (yield from self._inner.__await__())
        finally:
            if self._on_end is not None:
                self._on_end()


class CountingClient:
    """Proxy forwarding attributes to a native client while recording method call names."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        """Forward attribute lookups and wrap callables to append their names to ``calls``."""
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr

        def _record(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            return attr(*args, **kwargs)

        return _record


class FakeReader:
    """Async stream reader double returning an AlloyDB metadata exchange response."""

    def __init__(self, *, fail: bool = False, response: bytes | None = None) -> None:
        self._fail = fail
        self._response = response

    async def readexactly(self, n: int) -> bytes:
        """Return the 4-byte length prefix or payload, or raise ``IncompleteReadError``."""
        if self._fail:
            raise asyncio.IncompleteReadError(b"", 4)
        resp = self._response if self._response is not None else AsyncAlloyDBDialer.encode_metadata_exchange_response(1)
        return resp[:4] if n == 4 else resp[4:]


class FakeWriter:
    """Async stream writer double recording written frames and close calls."""

    def __init__(
        self,
        *,
        written: list[bytes] | None = None,
        on_close: "Callable[[], None] | None" = None,
    ) -> None:
        self.written: list[bytes] = written if written is not None else []
        self.close_calls = 0
        self._on_close = on_close

    def write(self, data: bytes) -> None:
        """Record an outgoing frame."""
        self.written.append(data)

    async def drain(self) -> None:
        """No-op async drain."""

    def close(self) -> None:
        """Record a stream close and invoke the optional close hook."""
        self.close_calls += 1
        if self._on_close is not None:
            self._on_close()

    async def wait_closed(self) -> None:
        """No-op async close completion."""


class ConformingNotificationSource:
    """Minimal conforming stand-in for ``AsyncNotificationSource``."""

    __slots__ = ("_events", "_subscribed")

    def __init__(self) -> None:
        self._subscribed: set[str] = set()
        self._events: list[NotificationEvent] = []

    @property
    def subscribed_channels(self) -> list[str]:
        """Return the currently subscribed channel names."""
        return list(self._subscribed)

    async def publish(self, channel: str, payload: bytes | str) -> None:
        """Record a notification event when ``channel`` is subscribed."""
        raw = payload.encode("utf-8") if isinstance(payload, str) else payload
        if channel in self._subscribed:
            self._events.append(NotificationEvent(channel=channel, payload=raw, sender_id="standin"))

    async def subscribe(self, channels: "Sequence[str]") -> None:
        """Subscribe to the given channels."""
        self._subscribed.update(channels)

    async def unsubscribe(self, channels: "Sequence[str]") -> None:
        """Unsubscribe from the given channels."""
        self._subscribed.difference_update(channels)

    async def listen(self) -> "AsyncIterator[NotificationEvent]":
        """Yield recorded notification events."""
        for event in tuple(self._events):
            yield event

    async def aclose(self) -> None:
        """No-op async close."""

    async def __aenter__(self) -> Self:
        """Enter the async context manager."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: "TracebackType | None" = None,
    ) -> None:
        """Exit the async context manager."""


class ConformingAsyncChangeSource:
    """Minimal conforming stand-in for ``AsyncChangeSource``."""

    async def stream(self) -> "AsyncIterator[ChangeEvent]":
        """Yield a single synthetic ``ChangeEvent``."""
        yield ChangeEvent(event_id=2, channel="orders", operation="UPDATE", payload={"id": 1})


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


class _RecordingCursorBase(_CursorBufferMixin):
    """Shared state and execute/executemany bookkeeping for recording sync and async cursors."""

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
        self._rows = []

    def _apply_execute(self, sql: str, parameters: Any) -> None:
        if self._group_call_args:
            self._driver.calls.append(("execute", (sql, parameters), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("execute", sql, parameters))
        if is_row_returning_sql(sql):
            self.description, self._rows = _resolve_result_set(
                self._driver,
                fallback_column=self._fallback_column,
            )
            self.rowcount = len(self._rows) if self._select_rowcount is None else self._select_rowcount
            return
        self.description = None
        self._rows = []
        self.rowcount = 1

    def _apply_executemany(self, sql: str, parameter_sets: "Iterable[Any]") -> None:
        batch = list(parameter_sets)
        if self._group_call_args:
            self._driver.calls.append(("executemany", (sql, batch), dict(self._record_kwargs)))
        else:
            self._driver.calls.append(("executemany", sql, batch))
        self.description = None
        self._rows = []
        self.rowcount = len(batch)


class RecordingSyncCursor(_RecordingCursorBase):
    """Sync DB-API cursor double recording calls onto a backing native driver double."""

    def execute(self, sql: str, parameters: Any = None) -> Self:
        """Record an execute call and populate rows when the SQL returns results."""
        self._apply_execute(sql, parameters)
        return self

    def executemany(self, sql: str, parameter_sets: "Iterable[Any]") -> Self:
        """Record a batched executemany call and update rowcount."""
        self._apply_executemany(sql, parameter_sets)
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        return self._drain_all()

    def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` if exhausted."""
        return self._pop_one()

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class RecordingAsyncCursor(_RecordingCursorBase):
    """Async DB-API cursor double recording calls onto a backing native async driver double."""

    async def execute(self, sql: str, parameters: Any = None) -> Self:
        """Record an async execute call and populate rows when the SQL returns results."""
        self._apply_execute(sql, parameters)
        return self

    async def executemany(self, sql: str, parameter_sets: "Iterable[Any]") -> Self:
        """Record a batched async executemany call and update rowcount."""
        self._apply_executemany(sql, parameter_sets)
        return self

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        return self._drain_all()

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` if exhausted."""
        return self._pop_one()

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    async def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class _DelegatingCursorBase(_CursorBufferMixin):
    """Shared PEP 249 state for delegating sync and async cursors."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self._rows = []

    def _populate_rows(self, rows: "Sequence[Any]", cols: "Sequence[Any]") -> None:
        self.description = _make_description(cols)
        self._rows = [tuple(row[col] for col in cols) if isinstance(row, dict) else tuple(row) for row in rows]
        self.rowcount = -1

    def _populate_dml(self, affected: Any) -> None:
        self.description = None
        self._rows = []
        self.rowcount = int(affected) if affected is not None else 0


class DelegatingSyncCursor(_DelegatingCursorBase):
    """Sync DB-API cursor double delegating to a recording fake connection's methods."""

    def execute(self, sql: str, parameters: Any = None) -> None:
        """Delegate execution to the backing connection and buffer any returned rows."""
        params = None if parameters in (None, (), [], {}) else parameters
        if is_row_returning_sql(sql):
            rows, cols = self._conn.execute_with_description(sql, params)
            self._populate_rows(rows, cols)
            return
        self._populate_dml(self._conn.execute(sql, params))

    def executemany(self, sql: str, param_sets: Any) -> None:
        """Delegate batched execution to the backing connection."""
        self._populate_dml(self._conn.execute_many(sql, param_sets))

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        return self._drain_all()

    def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` when exhausted."""
        return self._pop_one()

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    def close(self) -> None:
        """No-op close."""
        return


class DelegatingAsyncCursor(_DelegatingCursorBase):
    """Async DB-API cursor double delegating to a recording async fake connection's methods."""

    async def execute(self, sql: str, parameters: Any = None) -> None:
        """Delegate async execution to the backing connection and buffer any returned rows."""
        params = None if parameters in (None, (), [], {}) else parameters
        if is_row_returning_sql(sql):
            rows, cols = await self._conn.execute_with_description(sql, params)
            self._populate_rows(rows, cols)
            return
        self._populate_dml(await self._conn.execute(sql, params))

    async def executemany(self, sql: str, param_sets: Any) -> None:
        """Delegate batched async execution to the backing connection."""
        self._populate_dml(await self._conn.execute_many(sql, param_sets))

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all remaining buffered rows."""
        return self._drain_all()

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None`` when exhausted."""
        return self._pop_one()

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    async def close(self) -> None:
        """No-op async close."""
        return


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
    def get_connection(self) -> "Generator[Any, None, None]":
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
    async def get_connection(self) -> "AsyncGenerator[Any, None]":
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
        port: "NativeBindConnection",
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
        tb: "TracebackType | None",
    ) -> None:
        return None


class _RecordingDriverStateMixin:
    """Shared state initialization and row/description helpers for recording native drivers."""

    _closed: bool
    _in_tx: bool
    _broker: Any
    _broker_kind: int
    config: Any
    calls: list[tuple[Any, ...]]
    scripts: list[str]
    tx_events: list[str]
    rowcount: int
    rows: list[dict[str, Any]]
    columns: list[str]
    scalar: Any
    _rows: list[dict[str, Any]]
    _columns: list[str]

    def _init_recording_state(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        scalar: Any = None,
        config: Any = None,
        broker: Any = None,
    ) -> None:
        self.config = config
        self._broker = broker
        self._broker_kind = 0
        self._closed = False
        self._in_tx = False
        copied_rows = list(rows or [])
        copied_cols = list(columns or [])
        self.rows = copied_rows
        self.columns = copied_cols
        self._rows = copied_rows
        self._columns = copied_cols
        self.scalar = scalar
        self.calls = []
        self.scripts = []
        self.tx_events = []
        self.rowcount = 0

    @property
    def closed(self) -> bool:
        """Return whether the driver double is closed."""
        return self._closed

    @property
    def in_transaction(self) -> bool:
        """Return whether the driver double is currently in a transaction."""
        return self._in_tx

    def _build_description_result(
        self,
        *,
        tuple_cols: bool = False,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...] | list[str]]:
        if self.scalar is not None:
            cols_list = self.columns or ["val"]
            return [(self.scalar,)], (tuple(cols_list) if tuple_cols else cols_list)
        if tuple_cols:
            tuple_rows = [tuple(row.get(col) for col in self._columns) for row in self._rows]
            return tuple_rows, tuple(self._columns)
        cols = self.columns or (list(self.rows[0].keys()) if self.rows else [])
        tuple_rows = [tuple(row[col] for col in cols) for row in self.rows]
        return tuple_rows, cols


class RecordingSyncNativeDriver(_RecordingDriverStateMixin, SyncDatabaseDriver[Any]):
    """Minimal native sync driver double recording calls for BaseSyncDriver verification."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        scalar: Any = None,
        config: Any = None,
        broker: Any = None,
    ) -> None:
        self._init_recording_state(rows, columns, scalar=scalar, config=config, broker=broker)

    def open(self) -> None:
        """Mark the driver open."""
        self._closed = False

    def close(self) -> None:
        """Mark the driver closed."""
        self._closed = True

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        """Record a synchronous statement execution."""
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = 1
        return 1

    def execute_many(
        self,
        sql: str,
        parameter_sets: "Sequence[Sequence[Any] | Mapping[str, Any]]" = (),
        **kwargs: Any,
    ) -> int:
        """Record a synchronous batched execution."""
        _ = kwargs
        batch = list(parameter_sets)
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record a row-returning query and return configured rows and column names."""
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows, cols = self._build_description_result(tuple_cols=True)
        return tuple_rows, cast("tuple[str, ...]", cols)

    def begin(self) -> None:
        """Begin a synthetic transaction."""
        self._in_tx = True
        self.tx_events.append("begin")

    def commit(self) -> None:
        """Commit the active synthetic transaction."""
        self._in_tx = False
        self.tx_events.append("commit")

    def rollback(self) -> None:
        """Roll back the active synthetic transaction."""
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> Any:
        """Create a ``RecordingSyncCursor`` bound to this driver."""
        _ = lazy_begin
        return RecordingSyncCursor(self)


class RecordingAsyncNativeDriver(_RecordingDriverStateMixin, AsyncDatabaseDriver[Any]):
    """Minimal native async driver double recording calls for BaseAsyncDriver verification."""

    def __init__(
        self,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        *,
        scalar: Any = None,
        config: Any = None,
        broker: Any = None,
    ) -> None:
        self._init_recording_state(rows, columns, scalar=scalar, config=config, broker=broker)

    async def open(self) -> None:
        """Mark the async driver open."""
        self._closed = False

    async def close(self) -> None:
        """Mark the async driver closed."""
        self._closed = True

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        """Record an asynchronous statement execution."""
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = 1
        return 1

    async def execute_many(
        self,
        sql: str,
        parameter_sets: "Sequence[Sequence[Any] | Mapping[str, Any]]" = (),
        **kwargs: Any,
    ) -> int:
        """Record an asynchronous batched execution."""
        _ = kwargs
        batch = list(parameter_sets)
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record an async row-returning query and return configured rows and column names."""
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows, cols = self._build_description_result(tuple_cols=True)
        return tuple_rows, cast("tuple[str, ...]", cols)

    async def begin(self) -> None:
        """Begin a synthetic async transaction."""
        self._in_tx = True
        self.tx_events.append("begin")

    async def commit(self) -> None:
        """Commit the active synthetic async transaction."""
        self._in_tx = False
        self.tx_events.append("commit")

    async def rollback(self) -> None:
        """Roll back the active synthetic async transaction."""
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> Any:
        """Create a ``RecordingAsyncCursor`` bound to this driver."""
        _ = lazy_begin
        return RecordingAsyncCursor(self)


class RecordingSyncConn(RecordingSyncNativeDriver):
    """In-memory recording native sync driver double for relational adapter tests."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)

    def execute_many(self, sql: str, parameter_sets: Any = None, **kwargs: Any) -> int:
        """Record a batched execution call accepting optional ``parameter_sets``."""
        _ = kwargs
        batch = list(parameter_sets or [])
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    def executemany(self, sql: str, param_sets: Any = None, **kwargs: Any) -> None:
        """Record a DB-API style ``executemany`` call."""
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("executemany", sql, batch))
        self.rowcount = len(batch)

    def execute_script(self, sql: str, **kwargs: Any) -> int:
        """Record a multi-statement script execution."""
        _ = kwargs
        self.scripts.append(sql)
        return 1

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record a query and return configured tuple rows and column names."""
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows, cols = self._build_description_result(tuple_cols=True)
        return tuple_rows, cast("tuple[str, ...]", cols)

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        """Record a ``select`` call and return configured dict rows."""
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return self.rows

    def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        """Record a ``select_one`` call and return the first configured row or ``None``."""
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return self.rows[0] if self.rows else None

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingSyncCursor:
        """Create a ``DelegatingSyncCursor`` backed by this connection."""
        _ = lazy_begin
        return DelegatingSyncCursor(self)


class RecordingAsyncConn(RecordingAsyncNativeDriver):
    """In-memory recording native async driver double for relational adapter tests."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)

    async def execute_many(self, sql: str, parameter_sets: Any = None, **kwargs: Any) -> int:
        """Record an async batched execution call accepting optional ``parameter_sets``."""
        _ = kwargs
        batch = list(parameter_sets or [])
        self.calls.append(("execute_many", sql, batch))
        self.rowcount = len(batch)
        return len(batch)

    async def executemany(self, sql: str, param_sets: Any = None, **kwargs: Any) -> None:
        """Record an async DB-API style ``executemany`` call."""
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("executemany", sql, batch))
        self.rowcount = len(batch)

    async def execute_script(self, sql: str, **kwargs: Any) -> int:
        """Record an async multi-statement script execution."""
        _ = kwargs
        self.scripts.append(sql)
        return 1

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        """Record an async query and return configured tuple rows and column names."""
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        tuple_rows, cols = self._build_description_result(tuple_cols=True)
        return tuple_rows, cast("tuple[str, ...]", cols)

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        """Record an async ``select`` call and return configured dict rows."""
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return self.rows

    async def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        """Record an async ``select_one`` call and return the first configured row or ``None``."""
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return self.rows[0] if self.rows else None

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingAsyncCursor:
        """Create a ``DelegatingAsyncCursor`` backed by this connection."""
        _ = lazy_begin
        return DelegatingAsyncCursor(self)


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
        """Open a counting cursor around the inner driver's cursor."""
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


class LazySyncStreamDriver(SQLiteSyncDriver):
    """SQLiteSyncDriver subclass with lazy row stream tracking for stream lifecycle tests."""

    def __init__(self, connection: Any, *, raise_on_close: bool = False) -> None:
        super().__init__(connection)
        self.yielded_count = 0
        self.closed_count = 0
        self.raise_on_close = raise_on_close

    def select_stream(self, statement: Any, /, *parameters: Any, chunk_size: int = 1000, **kwargs: Any) -> Any:
        """Return a lazy synchronous row iterator recording yields and close calls."""
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _LazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __iter__(self) -> "_LazyIter":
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
        """Return a lazy asynchronous row iterator recording yields and close calls."""
        _ = (statement, parameters, chunk_size, kwargs)
        driver = self

        class _AsyncLazyIter:
            column_types = {"id": "INTEGER", "name": "TEXT"}

            def __aiter__(self) -> "_AsyncLazyIter":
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


class StoreFakeSpannerClient(ClosableFakeSpannerClient):
    """FakeSpannerClient extended with Spanner JSON, FARM_FINGERPRINT, and MERGE shims for SQLite."""

    def __init__(self) -> None:
        super().__init__()
        self.executed_queries: list[str] = []
        self._conn.create_function("PARSE_JSON", 1, lambda val: val)
        self._conn.create_function("FARM_FINGERPRINT", 1, lambda val: abs(hash(str(val))))

    def query(
        self,
        sql: str,
        params_json: str | None = None,
        staleness_mode: str = "strong",
        staleness_ms: int = 0,
    ) -> dict[str, Any]:
        """Record the query SQL and delegate to ``ClosableFakeSpannerClient.query``."""
        self.executed_queries.append(sql)
        return super().query(sql, params_json, staleness_mode, staleness_ms)

    @staticmethod
    def _coerce_cell(val: Any) -> Any:
        if isinstance(val, dict):
            typ = val.get("type")
            if typ == "BYTES":
                encoded = val.get("value") if "value" in val else val.get("base64")
                if isinstance(encoded, str):
                    return base64.b64decode(encoded)
            if typ in {"TIMESTAMP", "DATE", "JSON", "JSONB", "PG_JSONB", "NUMERIC"} and "value" in val:
                return val["value"]
        return FakeSpannerClient._coerce_cell(val)

    @staticmethod
    def _translate_ddl(ddl: str) -> str:
        cleaned = re.sub(
            r"DEFAULT\s*\(MOD\(ABS\(FARM_FINGERPRINT\([^)]+\)\)\s*,\s*\d+\)\)",
            "DEFAULT 0",
            ddl,
            flags=re.IGNORECASE,
        )
        cleaned = re.sub(r"\s+STORING\s*\([^)]+\)", "", cleaned, flags=re.IGNORECASE)
        return FakeSpannerClient._translate_ddl(cleaned)

    def _adapt_sql(self, sql: str, params_json: str | None) -> tuple[str, list[Any]]:
        rewritten = re.sub(r",\s*options\s*=>\s*JSON\s*'[^']*'", "", sql, flags=re.IGNORECASE)
        upper_rewritten = rewritten.upper()
        insert_marker = "WHEN NOT MATCHED THEN INSERT"
        insert_idx = upper_rewritten.find(insert_marker)
        if upper_rewritten.lstrip().startswith("MERGE") and insert_idx != -1:
            table_match = re.search(r"MERGE\s+INTO\s+([A-Za-z0-9_]+)", rewritten, re.IGNORECASE)
            rest = rewritten[insert_idx + len(insert_marker) :].strip()
            vals_idx = rest.upper().find("VALUES")
            if table_match and vals_idx != -1:
                table = table_match.group(1)
                cols_part = rest[:vals_idx].strip()
                vals_part = re.sub(r"\bsource\.", "@", rest[vals_idx + len("VALUES") :].strip())
                verb = "INSERT OR REPLACE" if "WHEN MATCHED THEN UPDATE" in upper_rewritten else "INSERT OR IGNORE"
                rewritten = f"{verb} INTO {table} {cols_part} VALUES {vals_part}"
        return super()._adapt_sql(rewritten, params_json)


class InMemoryBigQueryEngine:
    """In-memory GoogleSQL simulator backing sync and async BigQuery drivers for store unit tests."""

    def __init__(self, project_id: str = "test-proj", dataset_id: str = "app_ds") -> None:
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.config = BigQueryConfig(
            project_id=project_id,
            dataset_id=dataset_id,
            rest_endpoint="http://127.0.0.1:9050",
        )
        self.ddl_statements: list[str] = []
        self.executed_sql: list[tuple[str, Any]] = []
        self.kv_store: dict[str, dict[str, Any]] = {}
        self.event_queue: dict[str, dict[str, Any]] = {}
        self.metrics_rows: list[dict[str, Any]] = [
            {"id": 1, "name": "alpha", "score": 10.0},
            {"id": 2, "name": "beta", "score": 20.0},
        ]
        self.last_query_metadata: dict[str, Any] = {
            "job_id": "job-sim-1",
            "session_id": "sess-sim-1",
            "total_rows": 2,
            "total_bytes_processed": 1024,
            "total_bytes_billed": 1024,
            "cache_hit": False,
            "num_dml_affected_rows": 1,
        }

    def execute_sql(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> int:
        """Simulate GoogleSQL DDL and DML statements against in-memory stores."""
        params = dict(parameters) if isinstance(parameters, Mapping) else {}
        self.executed_sql.append((sql, params))
        upper = sql.strip().upper()

        if upper.startswith("CREATE "):
            self.ddl_statements.append(sql)
            return 0

        if "VERTEBRA_KV_STORE" in upper:
            if upper.startswith("MERGE "):
                k = str(params["session_id"])
                self.kv_store[k] = {
                    "session_id": k,
                    "data": params["data"],
                    "expires_at": params.get("expires_at"),
                }
                return 1
            if upper.startswith("DELETE "):
                if "SESSION_ID = @SESSION_ID" in upper:
                    self.kv_store.pop(str(params.get("session_id", "")), None)
                elif "EXPIRES_AT <=" in upper:
                    now_str = str(params.get("now", ""))
                    self.kv_store = {
                        k: v
                        for k, v in self.kv_store.items()
                        if not (v.get("expires_at") is not None and str(v["expires_at"]) <= now_str)
                    }
                else:
                    self.kv_store.clear()
                return 1

        if "VERTEBRA_EVENT_QUEUE" in upper:
            if upper.startswith("INSERT "):
                eid = str(params["event_id"])
                self.event_queue[eid] = {
                    "event_id": eid,
                    "channel": str(params["channel"]),
                    "payload_json": str(params["payload_json"]),
                    "status": "PENDING",
                    "published_at": params.get("published_at"),
                }
                return 1
            if upper.startswith("UPDATE "):
                eid = str(params.get("event_id", ""))
                if eid in self.event_queue:
                    self.event_queue[eid]["status"] = "ACKED"
                    return 1
                return 0

        return 1

    def select_sql(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> list[dict[str, Any]]:
        """Simulate GoogleSQL metadata and store SELECT queries."""
        params = dict(parameters) if isinstance(parameters, Mapping) else {}
        self.executed_sql.append((sql, params))
        upper = sql.strip().upper()

        if "INFORMATION_SCHEMA.TABLES" in upper:
            return [
                {
                    "table_catalog": self.project_id,
                    "table_schema": self.dataset_id,
                    "table_name": "metrics",
                    "table_type": "BASE TABLE",
                    "creation_time": "2026-11-02T00:00:00Z",
                    "ddl": "CREATE TABLE metrics (id INT64, name STRING, score FLOAT64)",
                }
            ]
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            return [
                {
                    "table_name": params.get("table_name", "metrics"),
                    "column_name": "id",
                    "ordinal_position": 1,
                    "is_nullable": "NO",
                    "data_type": "INT64",
                    "is_partitioning_column": "NO",
                    "clustering_ordinal_position": 1,
                }
            ]
        if "INFORMATION_SCHEMA.PARTITIONS" in upper:
            return [
                {
                    "table_name": params.get("table_name", "metrics"),
                    "partition_id": "20261102",
                    "total_rows": 2,
                    "total_logical_bytes": 1024,
                    "total_billable_bytes": 1024,
                    "last_modified_time": "2026-11-02T00:00:00Z",
                    "storage_tier": "ACTIVE",
                }
            ]

        if "VERTEBRA_KV_STORE" in upper:
            k = str(params.get("session_id", params.get("store_key", "")))
            entry = self.kv_store.get(k)
            return [entry] if entry is not None else []

        if "VERTEBRA_EVENT_QUEUE" in upper:
            ch = str(params.get("channel", ""))
            return [ev for ev in self.event_queue.values() if ev.get("channel") == ch and ev.get("status") == "PENDING"]

        return list(self.metrics_rows)


class _SimulatedCursorBase(_CursorBufferMixin):
    """Shared PEP 249 buffer and metadata handling for simulated BigQuery cursors."""

    def __init__(self, driver: Any) -> None:
        self._driver = driver
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount: int = -1
        self.query_metadata: dict[str, Any] | None = None
        self._rows = []

    def _populate_select(self, dict_rows: list[dict[str, Any]]) -> None:
        if dict_rows:
            cols = list(dict_rows[0].keys())
            self.description = _make_description(cols)
            self._rows = [tuple(row.get(col) for col in cols) for row in dict_rows]
            self.rowcount = len(self._rows)
        else:
            self.description = ()
            self._rows = []
            self.rowcount = 0
        self.query_metadata = dict(self._driver.last_query_metadata)

    def _populate_affected(self, affected: int) -> None:
        self.description = None
        self._rows = []
        self.rowcount = int(affected)
        self.query_metadata = dict(self._driver.last_query_metadata)


class SimulatedSyncCursor(_SimulatedCursorBase):
    """PEP 249 cursor adapter over ``SimulatedSyncCoreDriver``."""

    def execute(self, sql: str, parameters: Any = None) -> None:
        """Execute a simulated GoogleSQL query or DML statement."""
        if is_row_returning_sql(sql):
            self._populate_select(self._driver.select(sql, parameters))
        else:
            self._populate_affected(self._driver.execute(sql, parameters))

    def executemany(self, sql: str, seq_of_parameters: "Sequence[Any]") -> None:
        """Execute a batch of simulated GoogleSQL DML statements."""
        self._populate_affected(self._driver.execute_many(sql, seq_of_parameters))

    def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all buffered rows."""
        return self._drain_all()

    def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None``."""
        return self._pop_one()

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    def close(self) -> None:
        """Clear buffered rows."""
        self._rows.clear()


class SimulatedAsyncCursor(_SimulatedCursorBase):
    """Async PEP 249 cursor adapter over ``SimulatedAsyncCoreDriver``."""

    async def execute(self, sql: str, parameters: Any = None) -> None:
        """Execute a simulated async GoogleSQL query or DML statement."""
        if is_row_returning_sql(sql):
            self._populate_select(await self._driver.select(sql, parameters))
        else:
            self._populate_affected(await self._driver.execute(sql, parameters))

    async def executemany(self, sql: str, seq_of_parameters: "Sequence[Any]") -> None:
        """Execute a batch of simulated async GoogleSQL DML statements."""
        self._populate_affected(await self._driver.execute_many(sql, seq_of_parameters))

    async def fetchall(self) -> list[tuple[Any, ...]]:
        """Return and drain all buffered rows."""
        return self._drain_all()

    async def fetchone(self) -> tuple[Any, ...] | None:
        """Pop and return the next buffered row, or ``None``."""
        return self._pop_one()

    async def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        """Pop and return up to ``size`` buffered rows."""
        return self._pop_many(size)

    async def close(self) -> None:
        """Clear buffered rows."""
        self._rows.clear()


class SimulatedSyncCoreDriver:
    """Sync core driver backed by ``InMemoryBigQueryEngine``."""

    def __init__(self, engine: InMemoryBigQueryEngine) -> None:
        self._engine = engine
        self.config = engine.config
        self.project_id = engine.project_id
        self.dataset_id = engine.dataset_id
        self.last_query_metadata = engine.last_query_metadata

    def connect(self) -> "SimulatedSyncCoreDriver":
        """Return this driver."""
        return self

    def close(self) -> None:
        """No-op close."""
        return

    def begin(self) -> None:
        """No-op begin."""
        return

    def commit(self) -> None:
        """No-op commit."""
        return

    def rollback(self) -> None:
        """No-op rollback."""
        return

    def cursor(self) -> SimulatedSyncCursor:
        """Create a ``SimulatedSyncCursor`` bound to this driver."""
        return SimulatedSyncCursor(self)

    def execute(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        **_kwargs: Any,
    ) -> int:
        """Execute a simulated DML/DDL statement."""
        return self._engine.execute_sql(sql, parameters)

    def execute_many(
        self,
        sql: str,
        parameter_sets: "Sequence[Mapping[str, Any] | Sequence[Any]]",
    ) -> int:
        """Execute a simulated DML batch."""
        return sum(self._engine.execute_sql(sql, p) for p in parameter_sets)

    def execute_script(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> list[dict[str, Any]]:
        """Execute a simulated SQL script."""
        return self._engine.select_sql(sql, parameters)

    def select(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        """Select simulated rows."""
        _ = schema_type
        return self._engine.select_sql(sql, parameters)

    def select_one(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any:
        """Select the first simulated row or raise ``NotFoundError``."""
        rows = self.select(sql, parameters, schema_type=schema_type)
        if not rows:
            msg = "BigQuery query returned no rows"
            raise NotFoundError(msg)
        return rows[0]

    def select_one_or_none(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any | None:
        """Select the first simulated row or ``None``."""
        rows = self.select(sql, parameters, schema_type=schema_type)
        return rows[0] if rows else None

    def select_value(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> Any:
        """Select the first cell of the first simulated row or raise ``NotFoundError``."""
        rows = self.select(sql, parameters)
        if not rows:
            msg = "BigQuery query returned no rows"
            raise NotFoundError(msg)
        first = rows[0]
        return next(iter(first.values())) if first else None

    def dry_run(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> BigQueryDryRunResult:
        """Return deterministic dry-run metadata."""
        _ = (sql, parameters)
        return BigQueryDryRunResult(
            total_bytes_processed=2048,
            total_bytes_billed=2048,
            cache_hit=True,
            referenced_tables=("test-proj.app_ds.metrics",),
            estimated_cost_usd=0.0,
        )

    def select_to_arrow(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        **_kwargs: Any,
    ) -> ArrowCursor:
        """Materialize simulated query rows into an ``ArrowCursor``."""
        rows = self.select(sql, parameters)
        return ArrowCursor.from_rows(rows, threshold_rows=1)

    def load_from_arrow(self, table_name: str, data: ArrowCursor | bytes | Any, **_kwargs: Any) -> int:
        """Append rows from an ``ArrowCursor`` or Arrow IPC bytes into ``metrics_rows``."""
        _ = table_name
        cursor = data if isinstance(data, ArrowCursor) else ArrowCursor(bytes(data))
        rows = cursor.to_pylist()
        self._engine.metrics_rows.extend(rows)
        return len(rows)

    def export_to_object_store(
        self,
        sql_or_table: str,
        destination_uri: str,
        *,
        store: Any | None = None,
        format: str = "parquet",
        compression: str = "ZSTD",
        overwrite: bool = True,
    ) -> int:
        """Export simulated query results to an ``ObjectStoreBackend``."""
        _ = overwrite
        cursor = self.select_to_arrow(sql_or_table)
        if isinstance(store, ObjectStoreBackend):
            key = destination_uri.split("://", 1)[-1].split("/", 1)[-1]
            store.write_arrow_cursor_sync(key, cursor, file_format=format, compression=compression)
        return cursor.row_count

    def load_from_object_store(
        self,
        table: str,
        source_uris: "str | Sequence[str]",
        *,
        store: Any | None = None,
        format: str = "parquet",
        write_disposition: str = "WRITE_APPEND",
    ) -> int:
        """Load Arrow tables from an ``ObjectStoreBackend`` and return total row count."""
        _ = (table, write_disposition)
        uris = [source_uris] if isinstance(source_uris, str) else list(source_uris)
        total = 0
        for u in uris:
            if isinstance(store, ObjectStoreBackend):
                key = u.split("://", 1)[-1].split("/", 1)[-1]
                tbl = store.read_arrow_sync(key, file_format=format)
                total += len(tbl.to_pylist())
        return total

    def create_object_table(self, config: ObjectTableConfig, *, if_not_exists: bool = True) -> None:
        """Record the generated CREATE EXTERNAL TABLE DDL statement."""
        self._engine.ddl_statements.append(config.create_object_table_sql(if_not_exists=if_not_exists))


class SimulatedAsyncCoreDriver:
    """Async core driver backed by ``InMemoryBigQueryEngine``."""

    def __init__(self, engine: InMemoryBigQueryEngine) -> None:
        self._sync = SimulatedSyncCoreDriver(engine)
        self.config = engine.config
        self.project_id = engine.project_id
        self.dataset_id = engine.dataset_id
        self.last_query_metadata = engine.last_query_metadata

    async def connect(self) -> "SimulatedAsyncCoreDriver":
        """Return this async driver."""
        return self

    async def close(self) -> None:
        """No-op async close."""
        return

    async def begin(self) -> None:
        """No-op async begin."""
        return

    async def commit(self) -> None:
        """No-op async commit."""
        return

    async def rollback(self) -> None:
        """No-op async rollback."""
        return

    def cursor(self) -> SimulatedAsyncCursor:
        """Create a ``SimulatedAsyncCursor`` bound to this driver."""
        return SimulatedAsyncCursor(self)

    async def execute(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        **kwargs: Any,
    ) -> int:
        """Execute a simulated async DML/DDL statement."""
        return self._sync.execute(sql, parameters, **kwargs)

    async def execute_many(
        self,
        sql: str,
        parameter_sets: "Sequence[Mapping[str, Any] | Sequence[Any]]",
    ) -> int:
        """Execute a simulated async DML batch."""
        return self._sync.execute_many(sql, parameter_sets)

    async def execute_script(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> list[dict[str, Any]]:
        """Execute a simulated async SQL script."""
        return self._sync.execute_script(sql, parameters)

    async def select(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[Any]:
        """Select simulated rows asynchronously."""
        return self._sync.select(sql, parameters, schema_type=schema_type)

    async def select_one(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any:
        """Select the first simulated row asynchronously or raise ``NotFoundError``."""
        return self._sync.select_one(sql, parameters, schema_type=schema_type)

    async def select_one_or_none(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> Any | None:
        """Select the first simulated row asynchronously or ``None``."""
        return self._sync.select_one_or_none(sql, parameters, schema_type=schema_type)

    async def select_value(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> Any:
        """Select the first scalar cell asynchronously or raise ``NotFoundError``."""
        return self._sync.select_value(sql, parameters)

    async def dry_run(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
    ) -> BigQueryDryRunResult:
        """Return deterministic dry-run metadata asynchronously."""
        return self._sync.dry_run(sql, parameters)

    async def select_to_arrow(
        self,
        sql: str,
        parameters: "Mapping[str, Any] | Sequence[Any] | None" = None,
        **kwargs: Any,
    ) -> ArrowCursor:
        """Materialize simulated query rows into an ``ArrowCursor`` asynchronously."""
        return self._sync.select_to_arrow(sql, parameters, **kwargs)

    async def load_from_arrow(self, table_name: str, data: ArrowCursor | bytes | Any, **kwargs: Any) -> int:
        """Append Arrow rows into ``metrics_rows`` asynchronously."""
        return self._sync.load_from_arrow(table_name, data, **kwargs)

    async def export_to_object_store(
        self,
        sql_or_table: str,
        destination_uri: str,
        **kwargs: Any,
    ) -> int:
        """Export simulated query results to an ``ObjectStoreBackend`` asynchronously."""
        return self._sync.export_to_object_store(sql_or_table, destination_uri, **kwargs)

    async def load_from_object_store(
        self,
        table: str,
        source_uris: "str | Sequence[str]",
        **kwargs: Any,
    ) -> int:
        """Load Arrow tables from an ``ObjectStoreBackend`` asynchronously."""
        return self._sync.load_from_object_store(table, source_uris, **kwargs)


class TxRecordingSyncNative(RecordingSyncNativeDriver):
    """Sync native driver recording commit and rollback counts for SyncAdapterConfig tests."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config=config, broker=broker)
        self.rollbacks = 0
        self.commits = 0

    def commit(self) -> None:
        """Increment commit counter and commit."""
        self.commits += 1
        super().commit()

    def rollback(self) -> None:
        """Increment rollback counter and roll back."""
        self.rollbacks += 1
        super().rollback()


class TxRecordingAsyncNative(RecordingAsyncNativeDriver):
    """Async native driver recording commit and rollback counts for AsyncAdapterConfig tests."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config=config, broker=broker)
        self.rollbacks = 0
        self.commits = 0

    async def commit(self) -> None:
        """Increment commit counter and commit asynchronously."""
        self.commits += 1
        await super().commit()

    async def rollback(self) -> None:
        """Increment rollback counter and roll back asynchronously."""
        self.rollbacks += 1
        await super().rollback()


class ResettableSyncNative(TxRecordingSyncNative):
    """Sync native double tracking ``reset_session()`` calls."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config, broker=broker)
        self.reset_calls = 0

    def reset_session(self) -> None:
        """Record a synchronous session reset."""
        self.reset_calls += 1


class ResettableAsyncNative(TxRecordingAsyncNative):
    """Async native double tracking async ``reset_session()`` calls."""

    def __init__(self, config: Any = None, *, broker: Any = None) -> None:
        super().__init__(config, broker=broker)
        self.reset_calls = 0

    async def reset_session(self) -> None:
        """Record an asynchronous session reset."""
        self.reset_calls += 1


class RollbackOnlySyncConn(TxRecordingSyncNative):
    """Sync native double exposing a non-None ``_client`` for rollback-only cleanup checks."""

    def __init__(self, *, client: Any = None) -> None:
        super().__init__()
        self._client = object() if client is None else client


class RollbackOnlyAsyncConn(TxRecordingAsyncNative):
    """Async native double exposing a non-None ``_client`` for rollback-only cleanup checks."""

    def __init__(self, *, client: Any = None) -> None:
        super().__init__()
        self._client = object() if client is None else client


class ExecuteOnlySyncConn:
    """Minimal sync connection double exposing only ``execute`` for SQL-fallback rollback tests."""

    def __init__(self, *, client: Any = None, closed: bool = False, in_transaction: bool = True) -> None:
        self._client = client
        self.closed = closed
        self.in_transaction = in_transaction
        self.executed: list[str] = []

    def execute(self, sql: str) -> None:
        """Record executed SQL text."""
        self.executed.append(sql)


class ExecuteOnlyAsyncConn:
    """Minimal async connection double exposing only ``execute`` for SQL-fallback rollback tests."""

    def __init__(self, *, client: Any = None, closed: bool = False, in_transaction: bool = True) -> None:
        self._client = client
        self.closed = closed
        self.in_transaction = in_transaction
        self.executed: list[str] = []

    async def execute(self, sql: str) -> None:
        """Record executed SQL text asynchronously."""
        self.executed.append(sql)


class FailingRollbackSyncConn(RecordingSyncConn):
    """Sync recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("sync rollback failure")

    def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception."""
        self.tx_events.append("rollback")
        raise self._rollback_error


class FailingRollbackAsyncConn(RecordingAsyncConn):
    """Async recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("async rollback failure")

    async def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception asynchronously."""
        self.tx_events.append("rollback")
        raise self._rollback_error


class SavepointSyncConn(RecordingSyncConn):
    """Sync recording double exposing native savepoint lifecycle methods."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self.savepoints: list[tuple[str, str]] = []

    def savepoint(self, name: str) -> None:
        """Record a savepoint creation."""
        self.savepoints.append(("savepoint", name))

    def release_savepoint(self, name: str) -> None:
        """Record a savepoint release."""
        self.savepoints.append(("release", name))

    def rollback_to_savepoint(self, name: str) -> None:
        """Record a rollback to savepoint."""
        self.savepoints.append(("rollback", name))


class SavepointAsyncConn(RecordingAsyncConn):
    """Async recording double exposing native async savepoint lifecycle methods."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self.savepoints: list[tuple[str, str]] = []

    async def savepoint(self, name: str) -> None:
        """Record an async savepoint creation."""
        self.savepoints.append(("savepoint", name))

    async def release_savepoint(self, name: str) -> None:
        """Record an async savepoint release."""
        self.savepoints.append(("release", name))

    async def rollback_to_savepoint(self, name: str) -> None:
        """Record an async rollback to savepoint."""
        self.savepoints.append(("rollback", name))


class ScriptedResult:
    """Minimal driver execution result exposing ``rows_affected``."""

    def __init__(self, rows_affected: int | None = 1) -> None:
        self.rows_affected = rows_affected


class ScriptedSyncDriver:
    """Scripted synchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: "Sequence[Any]" = (),
        many_results: "Sequence[list[Any]]" = (),
        execute_results: "Sequence[int | None]" = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._one_queue = list(one_results)
        self._many_queue = list(many_results)
        self._exec_queue = list(execute_results)
        self._fail_with = fail_with
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, *params: Any) -> ScriptedResult:
        """Record statement execution and return the next queued ``ScriptedResult``."""
        if self._fail_with is not None:
            raise self._fail_with
        self.executed.append((sql, params))
        affected = self._exec_queue.pop(0) if self._exec_queue else 1
        return ScriptedResult(rows_affected=affected)

    def execute_script(self, sql: str) -> ScriptedResult:
        """Record script execution through ``execute``."""
        return self.execute(sql)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        """Record query and pop the next single-row result."""
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._one_queue.pop(0) if self._one_queue else None

    def select(self, sql: str, *params: Any) -> list[Any]:
        """Record query and pop the next multi-row result."""
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._many_queue.pop(0) if self._many_queue else []

    def commit(self) -> None:
        """No-op commit."""
        return

    def rollback(self) -> None:
        """No-op rollback."""
        return


class ScriptedAsyncDriver:
    """Scripted asynchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: "Sequence[Any]" = (),
        many_results: "Sequence[list[Any]]" = (),
        execute_results: "Sequence[int | None]" = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._sync = ScriptedSyncDriver(
            one_results=one_results,
            many_results=many_results,
            execute_results=execute_results,
            fail_with=fail_with,
        )

    @property
    def executed(self) -> list[tuple[str, tuple[Any, ...]]]:
        """Return recorded execution tuples."""
        return self._sync.executed

    @property
    def selected(self) -> list[tuple[str, tuple[Any, ...]]]:
        """Return recorded selection tuples."""
        return self._sync.selected

    async def execute(self, sql: str, *params: Any) -> ScriptedResult:
        """Record async statement execution and return the next queued ``ScriptedResult``."""
        return self._sync.execute(sql, *params)

    async def execute_script(self, sql: str) -> ScriptedResult:
        """Record async script execution through ``execute``."""
        return self._sync.execute_script(sql)

    async def select_one_or_none(self, sql: str, *params: Any) -> Any:
        """Record async query and pop the next single-row result."""
        return self._sync.select_one_or_none(sql, *params)

    async def select(self, sql: str, *params: Any) -> list[Any]:
        """Record async query and pop the next multi-row result."""
        return self._sync.select(sql, *params)

    async def commit(self) -> None:
        """No-op async commit."""
        return

    async def rollback(self) -> None:
        """No-op async rollback."""
        return


class _ScriptedSyncSessionCM:
    """Sync context manager yielding a ``ScriptedSyncDriver``."""

    def __init__(self, driver: ScriptedSyncDriver) -> None:
        self._driver = driver

    def __enter__(self) -> ScriptedSyncDriver:
        return self._driver

    def __exit__(self, *args: object) -> None:
        _ = args


class _ScriptedAsyncSessionCM:
    """Async context manager yielding a ``ScriptedAsyncDriver``."""

    def __init__(self, driver: ScriptedAsyncDriver) -> None:
        self._driver = driver

    async def __aenter__(self) -> ScriptedAsyncDriver:
        return self._driver

    async def __aexit__(self, *args: object) -> None:
        _ = args


class ScriptedSyncConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Sync SQLSpec config double yielding a ``ScriptedSyncDriver`` per session."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = ScriptedSyncDriver

    def __init__(
        self,
        driver: ScriptedSyncDriver,
        *,
        bind_key: str | None = None,
        extension_config: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(bind_key=bind_key, extension_config=extension_config, **kwargs)
        self._scripted_driver = driver

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        return _ScriptedSyncSessionCM(self._scripted_driver)


class ScriptedAsyncConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Async SQLSpec config double yielding a ``ScriptedAsyncDriver`` per session."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = ScriptedAsyncDriver

    def __init__(
        self,
        driver: ScriptedAsyncDriver,
        *,
        bind_key: str | None = None,
        extension_config: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(bind_key=bind_key, extension_config=extension_config, **kwargs)
        self._scripted_driver = driver

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        return _ScriptedAsyncSessionCM(self._scripted_driver)


class RecordingSession:
    """Session double appending ``<name>:commit`` and ``<name>:rollback`` events, optionally failing commit."""

    def __init__(self, name: str, events: list[str], commit_exc: Exception | None = None) -> None:
        self.name = name
        self.events = events
        self.commit_exc = commit_exc
        self.connection = object()

    def commit(self) -> None:
        """Record commit and optionally raise ``commit_exc``."""
        self.events.append(f"{self.name}:commit")
        if self.commit_exc is not None:
            raise self.commit_exc

    def rollback(self) -> None:
        """Record rollback."""
        self.events.append(f"{self.name}:rollback")


class _RecordingCtx:
    """Sync and async context manager double appending ``<name>:exit:<exc type>`` on exit."""

    def __init__(self, session: RecordingSession) -> None:
        self.session = session

    def _record_exit(self, exc_type: type[BaseException] | None) -> None:
        self.session.events.append(f"{self.session.name}:exit:{exc_type.__name__ if exc_type else None}")

    def __enter__(self) -> RecordingSession:
        return self.session

    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: Any) -> None:
        self._record_exit(exc_type)

    async def __aenter__(self) -> RecordingSession:
        return self.session

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        self._record_exit(exc_type)


class RecordingConfigMixin:
    """Primary, replica, and routing session factories recording every finalization step."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(
        self,
        *,
        routing_commit_exc: Exception | None = None,
        bind_key: str | None = None,
        **options: Any,
    ) -> None:
        routing_key = f"{bind_key}_routing" if bind_key else "db_routing"
        cast("Any", super()).__init__(
            bind_key=bind_key,
            extension_config={"vertebra": {"routing_session_key": routing_key, **options}},
        )
        self.events: list[str] = []
        self.routing_commit_exc = routing_commit_exc

    def provide_session(self, *args: Any, **kwargs: Any) -> _RecordingCtx:
        """Return a recording context manager for the primary session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("primary", self.events))

    def provide_replica_session(self, *args: Any, **kwargs: Any) -> _RecordingCtx:
        """Return a recording context manager for the replica session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("replica", self.events))

    def provide_routing_session(self, *args: Any, **kwargs: Any) -> Any:
        """Return a recording context manager for the routing session."""
        _ = (args, kwargs)
        return _RecordingCtx(RecordingSession("routing", self.events, self.routing_commit_exc))


class RecordingSyncConfig(RecordingConfigMixin, SyncDatabaseConfig[Any, Any, Any]):
    """Sync config double whose sessions record commit, rollback, and exit events."""

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()


class RecordingAsyncConfig(RecordingConfigMixin, AsyncDatabaseConfig[Any, Any, Any]):
    """Async config double whose sessions record commit, rollback, and exit events."""

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()


class FailingSyncSession:
    """Sync session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    def commit(self) -> None:
        """Mark commit called and raise ``commit_exc``."""
        self.commit_called = True
        raise self._commit_exc

    def rollback(self) -> None:
        """Mark rollback called and raise ``rollback_exc``."""
        self.rollback_called = True
        raise self._rollback_exc


class FailingSyncConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Sync config yielding a failing session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(self, session: FailingSyncSession, *, bind_key: str = "failing_sync") -> None:
        super().__init__(bind_key=bind_key)
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    def _create_pool(self) -> Any:
        return None

    def _close_pool(self) -> None:
        return None

    def create_connection(self) -> Any:
        return self.session.connection

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        cfg = self

        class _Ctx:
            def __enter__(self) -> FailingSyncSession:
                return cfg.session

            def __exit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                _ = (exc_val, exc_tb)
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _Ctx()


class FailingAsyncSession:
    """Async session double whose ``commit`` and ``rollback`` both raise to test fallback logging."""

    def __init__(self, commit_exc: Exception, rollback_exc: Exception) -> None:
        self._commit_exc = commit_exc
        self._rollback_exc = rollback_exc
        self.connection = object()
        self.commit_called = False
        self.rollback_called = False

    async def commit(self) -> None:
        """Mark commit called and raise ``commit_exc``."""
        self.commit_called = True
        raise self._commit_exc

    async def rollback(self) -> None:
        """Mark rollback called and raise ``rollback_exc``."""
        self.rollback_called = True
        raise self._rollback_exc


class FailingAsyncConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Async config yielding a failing async session and recording context exit."""

    supports_connection_pooling = False
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(self, session: FailingAsyncSession, *, bind_key: str = "failing_async") -> None:
        super().__init__(bind_key=bind_key)
        self.session = session
        self.exited = False
        self.exit_exc_type: type[BaseException] | None = None

    async def _create_pool(self) -> Any:
        return None

    async def _close_pool(self) -> None:
        return None

    async def create_connection(self) -> Any:
        return self.session.connection

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield self.session.connection

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = (args, kwargs)
        cfg = self

        class _AsyncCtx:
            async def __aenter__(self) -> FailingAsyncSession:
                return cfg.session

            async def __aexit__(
                self,
                exc_type: type[BaseException] | None,
                exc_val: BaseException | None,
                exc_tb: Any,
            ) -> None:
                _ = (exc_val, exc_tb)
                cfg.exited = True
                cfg.exit_exc_type = exc_type

        return _AsyncCtx()


class LifecycleSyncPoolConfig(SyncDatabaseConfig[Any, Any, Any]):
    """Pooled sync config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(
        self,
        bind_key: str,
        events: list[str],
        *,
        fail_create: Exception | None = None,
        fail_close: Exception | None = None,
    ) -> None:
        super().__init__(bind_key=bind_key)
        self._events = events
        self._fail_create = fail_create
        self._fail_close = fail_close
        self.pool_handle = object()

    def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()


class LifecycleAsyncPoolConfig(AsyncDatabaseConfig[Any, Any, Any]):
    """Pooled async config double recording create/close order with optional failure injection."""

    supports_connection_pooling = True
    supports_transactions = True
    connection_type = object
    driver_type = object

    def __init__(
        self,
        bind_key: str,
        events: list[str],
        *,
        fail_create: Exception | None = None,
        fail_close: Exception | None = None,
    ) -> None:
        super().__init__(bind_key=bind_key)
        self._events = events
        self._fail_create = fail_create
        self._fail_close = fail_close
        self.pool_handle = object()

    async def _create_pool(self) -> Any:
        self._events.append(f"create:{self.bind_key}")
        if self._fail_create is not None:
            raise self._fail_create
        return self.pool_handle

    async def _close_pool(self) -> None:
        self._events.append(f"close:{self.bind_key}")
        if self._fail_close is not None:
            raise self._fail_close

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    @asynccontextmanager
    async def provide_session(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()


class NoTransactionSyncConfig(NoPoolSyncConfig[Any, Any]):
    """Minimal non-transactional sync config for testing ``supports_transactions=False`` rules."""

    supports_transactions = False
    connection_type = object
    driver_type = object

    def create_connection(self) -> Any:
        return object()

    @contextmanager
    def provide_connection(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()

    @contextmanager
    def provide_session(self, *args: Any, **kwargs: Any) -> "Generator[Any, None, None]":
        _ = (args, kwargs)
        yield object()


class NoPoolAsyncTestConfig(NoPoolAsyncConfig[Any, Any]):
    """Minimal no-pool async config for verifying ``replica_pool_key`` fallback to ``None``."""

    supports_transactions = False
    connection_type = object
    driver_type = object

    async def create_connection(self) -> Any:
        return object()

    @asynccontextmanager
    async def provide_connection(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()

    @asynccontextmanager
    async def provide_session(self, *args: Any, **kwargs: Any) -> "AsyncGenerator[Any, None]":
        _ = (args, kwargs)
        yield object()


class FakeDataDictionaryDriver:
    """Minimal sync driver double returning pattern-matched rows for data-dictionary tests."""

    def __init__(
        self,
        responses: dict[str, Any] | None = None,
        *,
        version: str | None = "15.4.0",
        one_row: dict[str, Any] | None = None,
    ) -> None:
        self.responses: dict[str, Any] = dict(responses or {})
        self.version = version
        self._one_row = dict(one_row) if one_row is not None else {"catalog_name": "main", "schema_name": "analytics"}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        """Record call and return the configured server version."""
        self.calls.append((str(sql), dict(kwargs)))
        return self.version

    def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        """Record call and return the configured single-row metadata dict."""
        self.calls.append((str(sql), dict(kwargs)))
        return dict(self._one_row)

    def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        """Record call and return the first pattern-matched response list or raise configured error."""
        text = str(sql)
        self.calls.append((text, dict(kwargs)))
        for key, value in self.responses.items():
            if key in text:
                if isinstance(value, Exception):
                    raise value
                return list(value)
        return []


class FakeAsyncDataDictionaryDriver:
    """Minimal async driver double returning pattern-matched rows for async data-dictionary tests."""

    def __init__(
        self,
        responses: dict[str, Any] | None = None,
        *,
        version: str | None = "15.4.0",
        one_row: dict[str, Any] | None = None,
    ) -> None:
        self._sync = FakeDataDictionaryDriver(responses, version=version, one_row=one_row)

    @property
    def responses(self) -> dict[str, Any]:
        """Return configured pattern-to-response mapping."""
        return self._sync.responses

    @property
    def version(self) -> str | None:
        """Return configured server version string."""
        return self._sync.version

    @property
    def calls(self) -> list[tuple[str, dict[str, Any]]]:
        """Return recorded query calls."""
        return self._sync.calls

    async def select_value_or_none(self, sql: Any, **kwargs: Any) -> Any:
        """Record async call and return the configured server version."""
        return self._sync.select_value_or_none(sql, **kwargs)

    async def select_one_or_none(self, sql: Any, **kwargs: Any) -> dict[str, Any] | None:
        """Record async call and return the configured single-row metadata dict."""
        return self._sync.select_one_or_none(sql, **kwargs)

    async def select(self, sql: Any, **kwargs: Any) -> list[Any]:
        """Record async call and return the first pattern-matched response list or raise configured error."""
        return self._sync.select(sql, **kwargs)


class ToggleRollbackSyncDriver(SQLiteSyncDriver):
    """SQLiteSyncDriver subclass whose ``rollback`` can be toggled to raise on demand."""

    def __init__(
        self,
        connection: Any,
        *,
        statement_config: StatementConfig | None = None,
        fail_rollback: "bool | Callable[[], bool]" = False,
        error: Exception | None = None,
    ) -> None:
        super().__init__(connection, statement_config=statement_config)
        self.fail_rollback = fail_rollback
        self._rollback_error = error if error is not None else RuntimeError("sync rollback failed")

    def rollback(self) -> None:
        """Raise configured error when ``fail_rollback`` is active, else delegate."""
        should_fail = self.fail_rollback() if callable(self.fail_rollback) else self.fail_rollback
        if should_fail:
            raise self._rollback_error
        super().rollback()


class ToggleRollbackAsyncDriver(SQLiteAsyncDriver):
    """SQLiteAsyncDriver subclass whose async ``rollback`` can be toggled to raise on demand."""

    def __init__(
        self,
        connection: Any,
        *,
        statement_config: StatementConfig | None = None,
        fail_rollback: "bool | Callable[[], bool]" = False,
        error: Exception | None = None,
    ) -> None:
        super().__init__(connection, statement_config=statement_config)
        self.fail_rollback = fail_rollback
        self._rollback_error = error if error is not None else RuntimeError("async rollback failed")

    async def rollback(self) -> None:
        """Raise configured error when ``fail_rollback`` is active, else delegate."""
        should_fail = self.fail_rollback() if callable(self.fail_rollback) else self.fail_rollback
        if should_fail:
            raise self._rollback_error
        await super().rollback()
