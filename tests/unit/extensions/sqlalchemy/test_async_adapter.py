"""Unit tests for SQLAlchemy 2.1 async DBAPI adapter and cursor bridging."""

import warnings
from typing import TYPE_CHECKING, Any, cast

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.util.concurrency import greenlet_spawn

from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
)
from vertebra.db.adapters.sqlite._native import AsyncSQLiteCursor
from vertebra.db.dbapi import (
    AsyncDBAPIConnection,
)
from vertebra.extensions.sqlalchemy.async_adapter import (
    AsyncSQLAlchemyDBAPI,
    SQLAlchemyAsyncConnection,
    SQLAlchemyAsyncCursor,
    SQLAlchemyAsyncStreamingCursor,
)

if TYPE_CHECKING:
    from pathlib import Path


async def test_async_dialect_sqlite_transaction_ownership() -> None:
    """SQLAlchemyAsyncConnection owns transactions through SQLAlchemy's async adapter."""
    driver = AsyncSQLiteDriver()
    await driver.execute("CREATE TABLE transaction_items (id INTEGER)")
    module = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = await greenlet_spawn(module.connect, driver=driver, share_pool=False)
    try:
        cursor = await greenlet_spawn(adapted.cursor)
        await greenlet_spawn(cursor.execute, "INSERT INTO transaction_items VALUES (?)", (1,))
        await greenlet_spawn(adapted.rollback)
        assert await driver.select_value("SELECT COUNT(*) FROM transaction_items") == 0
    finally:
        await greenlet_spawn(adapted.close)


async def test_async_adapter_never_calls_cursor_aenter(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLAlchemyAsyncCursor executes statements without awaiting cursor.__aenter__."""
    orig_cursor = AsyncSQLiteDriver.cursor

    class _NoAenterCursorProxy:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        async def __aenter__(self) -> Any:
            msg = "cursor.__aenter__ must not be called"
            raise AssertionError(msg)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    monkeypatch.setattr(
        AsyncSQLiteDriver,
        "cursor",
        lambda self, *args, **kwargs: _NoAenterCursorProxy(orig_cursor(self, *args, **kwargs)),
    )
    engine = create_async_engine("sqlite+vertebra_async:///:memory:")
    try:
        async with engine.connect() as conn:
            row = (await conn.execute(text("SELECT 1"))).one()
            assert row == (1,)
    finally:
        await engine.dispose()


async def test_async_adapter_transaction_opens_on_first_statement() -> None:
    """Driver reports in_transaction after the first statement and rollback discards uncommitted rows."""
    engine = create_async_engine("sqlite+vertebra_async:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE tx_items (id INTEGER)"))

        async with engine.connect() as conn:
            raw_conn = await conn.get_raw_connection()
            driver = cast("Any", raw_conn.driver_connection).driver
            await conn.execute(text("INSERT INTO tx_items VALUES (1)"))
            assert driver.in_transaction is True
            await conn.rollback()
            count = (await conn.execute(text("SELECT COUNT(*) FROM tx_items"))).scalar_one()
            assert count == 0
    finally:
        await engine.dispose()


async def test_async_adapter_autocommit_isolation_level_opens_no_transaction(tmp_path: "Path") -> None:
    """Autocommit mode leaves driver.in_transaction False and exposes writes immediately."""
    db_path = tmp_path / "autocommit.db"
    url = f"sqlite+vertebra_async:///{db_path}"
    engine_a = create_async_engine(url, connect_args={"autocommit": True})
    engine_b = create_async_engine(url)
    try:
        async with engine_a.connect() as conn_a:
            raw_conn = await conn_a.get_raw_connection()
            driver = cast("Any", raw_conn.driver_connection).driver
            await conn_a.execute(text("CREATE TABLE ac_items (id INTEGER)"))
            await conn_a.execute(text("INSERT INTO ac_items VALUES (42)"))
            assert driver.in_transaction is False
            async with engine_b.connect() as conn_b:
                visible = (await conn_b.execute(text("SELECT id FROM ac_items"))).scalars().all()
                assert visible == [42]
    finally:
        await engine_a.dispose()
        await engine_b.dispose()


async def test_async_adapter_setinputsizes_var_nextset_and_terminate() -> None:
    """Verify synchronous setinputsizes, var, nextset, executemany RETURNING, autocommit, and terminate."""
    seen_inputsizes: list[Any] = []
    closed_graceful = False
    forced_closed = False

    class _FakeAsyncCursor:
        def __init__(self) -> None:
            self.description: tuple[tuple[Any, ...], ...] | None = None
            self.rowcount: int = 0
            self.lastrowid: int | None = None
            self.arraysize: int = 1
            self._sets: list[tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]] = []
            self._rows: list[tuple[Any, ...]] = []
            self._closed = False

        async def __aenter__(self) -> "_FakeAsyncCursor":
            return self

        async def __aexit__(self, *args: Any) -> None:
            await self.close()

        def setinputsizes(self, *sizes: Any) -> None:
            seen_inputsizes.append(sizes)

        def var(self, type_code: Any, size: int = 0) -> tuple[Any, int]:
            return (type_code, size)

        async def execute(self, operation: str, parameters: Any = None) -> None:
            _ = (operation, parameters)
            self._rows = [(1, "first")]
            self.description = (
                ("id", None, None, None, None, None, None),
                ("name", None, None, None, None, None, None),
            )
            self.rowcount = 1
            self.lastrowid = 1
            self._sets = [([(2, "second")], self.description)]

        async def executemany(self, operation: str, seq_of_parameters: Any) -> None:
            _ = operation
            self._rows = [(idx + 1, item["name"]) for idx, item in enumerate(seq_of_parameters)]
            self.description = (
                ("id", None, None, None, None, None, None),
                ("name", None, None, None, None, None, None),
            )
            self.rowcount = len(self._rows)
            self.lastrowid = len(self._rows)

        async def nextset(self) -> bool | None:
            if not self._sets:
                self._rows = []
                self.description = None
                return None
            rows, desc = self._sets.pop(0)
            self._rows = rows
            self.description = desc
            self.rowcount = len(rows)
            return True

        async def fetchall(self) -> list[tuple[Any, ...]]:
            rows = list(self._rows)
            self._rows = []
            return rows

        async def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows.pop(0) if self._rows else None

        async def close(self) -> None:
            self._closed = True

    class _FakeAsyncConnection:
        def __init__(self) -> None:
            self.autocommit = False
            self.closed = False

        def cursor(self) -> _FakeAsyncCursor:
            return _FakeAsyncCursor()

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def close(self) -> None:
            nonlocal closed_graceful
            closed_graceful = True
            self.closed = True

        def terminate(self) -> None:
            nonlocal forced_closed
            forced_closed = True
            self.closed = True

    dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    raw_graceful = _FakeAsyncConnection()
    adapted = SQLAlchemyAsyncConnection(dbapi, cast("Any", raw_graceful))
    assert adapted.autocommit is False
    adapted.autocommit = True
    assert raw_graceful.autocommit is True

    cur = await greenlet_spawn(adapted.cursor)
    assert isinstance(cur, SQLAlchemyAsyncCursor)
    assert cur._awaitable_cursor_close is True
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        cur.setinputsizes(10, 20)
    assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
    assert seen_inputsizes == [(10, 20)]
    assert cur.var("VARCHAR", size=64) == ("VARCHAR", 64)

    await greenlet_spawn(cur.execute, "SELECT id, name FROM t")
    assert cur.rowcount == 1
    assert cur.lastrowid == 1
    assert cur.fetchall() == [(1, "first")]
    assert await greenlet_spawn(cur.nextset) is True
    assert cur.fetchall() == [(2, "second")]
    assert await greenlet_spawn(cur.nextset) is None

    await greenlet_spawn(
        cur.executemany, "INSERT INTO t (name) VALUES (:name) RETURNING id, name", [{"name": "a"}, {"name": "b"}]
    )
    assert cur.rowcount == 2
    assert cur.lastrowid == 2
    assert cur.fetchall() == [(1, "a"), (2, "b")]
    await greenlet_spawn(cur.close)

    ss_cur = await greenlet_spawn(adapted.cursor, True)
    assert isinstance(ss_cur, SQLAlchemyAsyncStreamingCursor)
    await greenlet_spawn(ss_cur.close)

    await greenlet_spawn(adapted.terminate)
    assert closed_graceful is True
    assert raw_graceful.closed is True

    raw_force = _FakeAsyncConnection()
    adapted_force = SQLAlchemyAsyncConnection(dbapi, cast("Any", raw_force))
    with warnings.catch_warnings(record=True) as caught_force:
        warnings.simplefilter("always", RuntimeWarning)
        adapted_force.terminate()
    assert [w for w in caught_force if issubclass(w.category, RuntimeWarning)] == []
    assert forced_closed is True
    assert raw_force.closed is True


async def test_async_adapter_async_creator_fn_and_error_hierarchy() -> None:
    """Verify async_creator_fn, create_async_engine(..., async_creator=...), and DBAPI metadata."""
    created_drivers: list[AsyncSQLiteDriver] = []

    async def _make_conn() -> AsyncDBAPIConnection:
        driver = AsyncSQLiteDriver()
        created_drivers.append(driver)
        return AsyncDBAPIConnection(driver=driver, share_pool=False)

    pg_dbapi = AsyncSQLAlchemyDBAPI(paramstyle="numeric_dollar", dialect="postgresql")
    assert not hasattr(pg_dbapi, "sqlite_version")
    assert not hasattr(pg_dbapi, "sqlite_version_info")
    assert pg_dbapi.paramstyle == "numeric_dollar"
    assert pg_dbapi.Date(2026, 11, 17).year == 2026
    assert pg_dbapi.Time(1, 2, 3).minute == 2
    assert pg_dbapi.Timestamp(2026, 11, 17, 1, 2, 3).second == 3
    assert pg_dbapi.Binary(b"abc") == b"abc"
    assert issubclass(pg_dbapi.OperationalError, pg_dbapi.DatabaseError)
    assert issubclass(pg_dbapi.DatabaseError, pg_dbapi.Error)

    sqlite_dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    assert isinstance(sqlite_dbapi.sqlite_version, str)
    assert isinstance(sqlite_dbapi.sqlite_version_info, tuple)

    adapted = await greenlet_spawn(sqlite_dbapi.connect, async_creator_fn=_make_conn)
    try:
        assert isinstance(adapted, SQLAlchemyAsyncConnection)
        assert len(created_drivers) == 1
    finally:
        await greenlet_spawn(adapted.close)

    async_engine = create_async_engine("sqlite+vertebra_async:///:memory:", async_creator=_make_conn)
    try:
        async with async_engine.connect() as conn:
            res = await conn.exec_driver_sql("SELECT 41")
            assert res.fetchone() == (41,)
        assert len(created_drivers) == 2
    finally:
        await async_engine.dispose()


async def test_asyncio_adapter_receives_native_async_cursor() -> None:
    """Verify SQLAlchemy asyncio adapter holds an exact AsyncSQLiteCursor and executes queries."""
    driver = AsyncSQLiteDriver()
    module = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = await greenlet_spawn(module.connect, driver=driver, share_pool=False)
    try:
        cursor = await greenlet_spawn(adapted.cursor)
        try:
            assert type(cast("Any", cursor._cursor)) is AsyncSQLiteCursor
            await greenlet_spawn(cursor.execute, "select 1")
            assert await greenlet_spawn(cursor.fetchall) == [(1,)]
        finally:
            await greenlet_spawn(cursor.close)
    finally:
        await greenlet_spawn(adapted.close)


@pytest.mark.parametrize(
    "case",
    [
        "sqlite_buffer",
        "zero_copy_sentinel",
        "non_list_tuple",
        "reexecute_dml_nextset",
        "soft_close_drain",
    ],
)
async def test_async_cursor_indexed_buffer_fetch_semantics(case: str) -> None:
    """Verify indexed list buffer semantics across live SQLite and fake async cursors."""
    if case == "sqlite_buffer":
        engine = create_async_engine("sqlite+vertebra_async:///:memory:")
        try:
            async with engine.connect() as conn:
                raw_conn = await conn.get_raw_connection()
                adapted = cast("SQLAlchemyAsyncConnection", raw_conn.dbapi_connection)
                cur = await greenlet_spawn(adapted.cursor)
                try:
                    assert isinstance(cur, SQLAlchemyAsyncCursor)
                    assert not hasattr(cur, "_rows")
                    assert not hasattr(cur, "__dict__")

                    await greenlet_spawn(cur.execute, "SELECT 10")
                    assert cur.fetchone() == (10,)
                    assert cur._rows_list == []
                    assert cur._row_idx == 0
                    assert cur.fetchone() is None

                    await greenlet_spawn(
                        cur.execute,
                        "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4",
                    )
                    assert cur.fetchmany(0) == []
                    assert cur.fetchmany(-1) == []
                    assert cur._row_idx == 0
                    assert len(cur._rows_list) == 4

                    cur.arraysize = 2
                    assert cur.fetchmany(None) == [(1,), (2,)]
                    assert cur.fetchall() == [(3,), (4,)]
                    assert cur._rows_list == []
                    assert cur._row_idx == 0

                    await greenlet_spawn(
                        cur.execute,
                        "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3",
                    )
                    collected: list[Any] = []
                    for row in cur:
                        collected.append(row)
                        break
                    assert collected == [(1,)]
                    assert cur.fetchone() == (2,)
                    assert list(cur) == [(3,)]
                    assert cur._rows_list == []
                    assert cur._row_idx == 0
                    assert cur.fetchone() is None
                finally:
                    await greenlet_spawn(cur.close)
        finally:
            await engine.dispose()
        return

    sentinel_rows: list[tuple[int]] = [(1,), (2,), (3,)]
    close_calls = 0

    class _BufferFakeCursor:
        def __init__(self) -> None:
            self.description: tuple[tuple[Any, ...], ...] | None = (("id", None, None, None, None, None, None),)
            self.rowcount: int = 0
            self.lastrowid: int | None = None
            self.arraysize: int = 1
            self._payload: Any = sentinel_rows
            self._next_sets: list[tuple[Any, tuple[tuple[Any, ...], ...] | None]] = []

        async def execute(self, operation: str, parameters: Any = None) -> None:
            _ = parameters
            if operation.startswith("INSERT"):
                self.description = None
                self._payload = []
                return
            self.description = (("id", None, None, None, None, None, None),)
            if operation == "SECOND":
                self._payload = [(100,), (200,)]
                self._next_sets = [([(300,), (400,)], self.description)]
            elif case == "non_list_tuple":
                self._payload = ((7,), (8,))
            else:
                self._payload = sentinel_rows

        async def executemany(self, operation: str, seq_of_parameters: Any) -> None:
            _ = (operation, seq_of_parameters)

        async def nextset(self) -> bool | None:
            if not self._next_sets:
                self.description = None
                self._payload = []
                return None
            rows, desc = self._next_sets.pop(0)
            self.description = desc
            self._payload = rows
            return True

        async def fetchall(self) -> Any:
            return self._payload

        async def close(self) -> None:
            nonlocal close_calls
            close_calls += 1

    class _BufferFakeConnection:
        def __init__(self) -> None:
            self.autocommit = False

        def cursor(self) -> _BufferFakeCursor:
            return _BufferFakeCursor()

    dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted_fake = SQLAlchemyAsyncConnection(dbapi, cast("Any", _BufferFakeConnection()))
    cur = await greenlet_spawn(adapted_fake.cursor)
    assert isinstance(cur, SQLAlchemyAsyncCursor)

    if case == "zero_copy_sentinel":
        await greenlet_spawn(cur.execute, "SELECT")
        fetched = cur.fetchall()
        assert fetched is sentinel_rows
        assert cur.fetchall() == []
        fetched.append((999,))
        assert cur.fetchall() == []

        sentinel_rows.pop()
        await greenlet_spawn(cur.execute, "SELECT")
        many_all = cur.fetchmany(10)
        assert many_all is sentinel_rows
        many_all.append((888,))
        assert cur.fetchall() == []
    elif case == "non_list_tuple":
        await greenlet_spawn(cur.execute, "SELECT")
        fetched = cur.fetchall()
        assert type(fetched) is list
        assert fetched == [(7,), (8,)]
    elif case == "reexecute_dml_nextset":
        await greenlet_spawn(cur.execute, "SELECT")
        assert cur.fetchone() == (1,)
        assert cur._row_idx == 1

        await greenlet_spawn(cur.execute, "SECOND")
        assert cur._row_idx == 0
        assert cur.fetchone() == (100,)

        assert await greenlet_spawn(cur.nextset) is True
        assert cur._row_idx == 0
        assert cur.fetchone() == (300,)

        await greenlet_spawn(cur.execute, "INSERT INTO t VALUES (1)")
        assert cur._rows_list == []
        assert cur._row_idx == 0
        assert cur.fetchall() == []
    elif case == "soft_close_drain":
        await greenlet_spawn(cur.execute, "SELECT")
        await cur._async_soft_close()
        assert close_calls == 1
        assert cur.fetchone() == (1,)
        assert cur.fetchall() == [(2,), (3,)]
        await greenlet_spawn(cur.close)
        assert close_calls == 1
        assert cur._rows_list == []
        assert cur._row_idx == 0
        return

    await greenlet_spawn(cur.close)
    assert close_calls == 1


@pytest.mark.parametrize("supports_aiter", [True, False])
async def test_async_streaming_cursor_preserves_server_side_streaming(
    supports_aiter: bool,
) -> None:
    """Verify server-side streaming cursor delegates directly with zero __dict__."""
    fetchall_calls = 0
    fetchone_calls = 0
    fetchmany_calls: list[int | None] = []
    close_calls = 0

    class _BaseStreamCursor:
        def __init__(self) -> None:
            self.description: tuple[tuple[Any, ...], ...] | None = (("id", None, None, None, None, None, None),)
            self.rowcount: int = -1
            self.lastrowid: int | None = None
            self.arraysize: int = 1
            self._rows: list[tuple[int]] = []

        async def execute(self, operation: str, parameters: Any = None) -> None:
            _ = (operation, parameters)
            self._rows = [(1,), (2,), (3,), (4,), (5,)]

        async def fetchone(self) -> tuple[int] | None:
            nonlocal fetchone_calls
            fetchone_calls += 1
            return self._rows.pop(0) if self._rows else None

        async def fetchmany(self, size: int | None = None) -> list[tuple[int]]:
            nonlocal fetchmany_calls
            fetchmany_calls.append(size)
            limit = self.arraysize if size is None else size
            batch = self._rows[:limit]
            self._rows = self._rows[limit:]
            return batch

        async def fetchall(self) -> list[tuple[int]]:
            nonlocal fetchall_calls
            fetchall_calls += 1
            rows = self._rows
            self._rows = []
            return rows

        async def close(self) -> None:
            nonlocal close_calls
            close_calls += 1

    class _AiterStreamCursor(_BaseStreamCursor):
        async def __aiter__(self) -> Any:
            while self._rows:
                yield self._rows.pop(0)

    class _StreamFakeConnection:
        def __init__(self) -> None:
            self.autocommit = False

        def cursor(self) -> _BaseStreamCursor:
            return _AiterStreamCursor() if supports_aiter else _BaseStreamCursor()

    dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = SQLAlchemyAsyncConnection(dbapi, cast("Any", _StreamFakeConnection()))
    ss_cur = await greenlet_spawn(adapted.cursor, True)
    assert isinstance(ss_cur, SQLAlchemyAsyncStreamingCursor)
    assert not hasattr(ss_cur, "__dict__")

    await greenlet_spawn(ss_cur.execute, "SELECT id FROM t")
    assert fetchall_calls == 0

    assert await greenlet_spawn(ss_cur.fetchone) == (1,)
    assert fetchone_calls == 1
    assert await greenlet_spawn(ss_cur.fetchmany, 2) == [(2,), (3,)]
    assert fetchmany_calls == [2]
    assert await greenlet_spawn(ss_cur.fetchall) == [(4,), (5,)]
    assert fetchall_calls == 1

    await greenlet_spawn(ss_cur.execute, "SELECT id FROM t")
    assert fetchall_calls == 1
    assert await greenlet_spawn(list, ss_cur) == [(1,), (2,), (3,), (4,), (5,)]

    await greenlet_spawn(ss_cur.close)
    assert close_calls == 1
    assert ss_cur._cursor is None


async def test_async_adapter_enabling_autocommit_commits_open_transaction() -> None:
    """Enabling autocommit on SQLAlchemyAsyncConnection or AsyncDBAPIConnection closes an open transaction."""
    driver_a = AsyncSQLiteDriver()
    await driver_a.execute("CREATE TABLE ac_switch (id INTEGER)")
    module = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = await greenlet_spawn(module.connect, driver=driver_a, share_pool=False)
    try:
        cursor = await greenlet_spawn(adapted.cursor)
        await greenlet_spawn(cursor.execute, "INSERT INTO ac_switch VALUES (?)", (1,))
        assert driver_a.in_transaction is True

        def _enable_autocommit() -> None:
            adapted.autocommit = True

        await greenlet_spawn(_enable_autocommit)
        assert adapted.autocommit is True
        assert not bool(driver_a.in_transaction)
        assert await driver_a.select_value("SELECT COUNT(*) FROM ac_switch") == 1
    finally:
        await greenlet_spawn(adapted.close)

    driver_b = AsyncSQLiteDriver()
    await driver_b.execute("CREATE TABLE ac_switch_raw (id INTEGER)")
    conn = AsyncDBAPIConnection(driver=driver_b, share_pool=False)
    try:
        cur = conn.cursor()
        await cur.execute("INSERT INTO ac_switch_raw VALUES (?)", (1,))
        assert bool(driver_b.in_transaction) is True
        conn.autocommit = True
        next_cur = conn.cursor()
        await next_cur.execute("SELECT COUNT(*) FROM ac_switch_raw")
        assert await next_cur.fetchall() == [(1,)]
        assert not bool(driver_b.in_transaction)
    finally:
        await conn.close()


async def test_async_cursor_close_outside_greenlet_uses_sync_fallback() -> None:
    """Verify SQLAlchemyAsyncCursor.close() retains _cursor metadata, avoids warnings outside greenlet, and closes inside."""
    events: list[str] = []

    class _AsyncCursor:
        description = (("id", None, None, None, None, None, None),)
        rowcount = 3
        arraysize = 16
        lastrowid = 42

        async def close(self) -> None:
            events.append("async_close")

    class _FakeConn:
        def __init__(self, cur: Any) -> None:
            self._cur = cur

        def cursor(self) -> Any:
            return self._cur

    raw_cur = _AsyncCursor()
    dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = SQLAlchemyAsyncConnection(dbapi, cast("Any", _FakeConn(raw_cur)))
    cur = await greenlet_spawn(adapted.cursor)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        cur.close()
    assert [w for w in caught if issubclass(w.category, RuntimeWarning)] == []
    assert cast("object", cur._cursor) is raw_cur
    assert bool(cast("Any", cur)._closed) is False
    assert events == []
    assert cur.description == raw_cur.description
    assert cur.rowcount == 3
    assert cur.arraysize == 16
    assert cur.lastrowid == 42

    await greenlet_spawn(cur.close)
    assert bool(cast("Any", cur)._closed) is True
    assert cast("object", cur._cursor) is raw_cur
    assert events == ["async_close"]
    assert cur.description == raw_cur.description
    assert cur.rowcount == 3
    assert cur.arraysize == 16
    assert cur.lastrowid == 42

    await greenlet_spawn(cur.close)
    assert events == ["async_close"]
