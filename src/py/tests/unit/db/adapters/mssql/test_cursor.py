"""Unit tests for native sync and async MSSQL cursors and fetch controls."""

import asyncio
import gc
import weakref
from typing import Any, Literal, cast

import pytest

import vertebra._mssql as mssql_native
from tests.unit.db._doubles import settle
from tests.unit.db.adapters.mssql._doubles import _LoopbackTdsServer
from vertebra._vertebra import (
    DatabaseError,
    IntegrityError,
    InterfaceError,
    NotFoundError,
    OperationalError,
    ProgrammingError,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    MSSQLConfig,
    SyncMSSQLDriver,
)
from vertebra.db.cloud import AzureEntraTokenProvider


class TypedParameter:
    """Minimal TypedParameter stand-in for testing Rust slow-path `.value` unwrapping."""

    def __init__(self, value: Any) -> None:
        self.value = value


def test_sync_cursor_matrix_and_fetch_semantics() -> None:
    """Verify `SyncMSSQLCursor` across select, command, DML, OUTPUT, empty, positional, executemany, multi-set, and errors."""
    server = _LoopbackTdsServer()
    client = mssql_native.SyncMSSQLClient(server.dsn)
    try:
        cur = client.cursor()
        assert isinstance(cur, mssql_native.SyncMSSQLCursor)
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None
        assert cur.arraysize == 1
        assert cur.fetchone() is None
        assert cur.fetchmany() == []
        assert cur.fetchall() == []

        assert cur.execute("SELECT 1 AS a, N'x' AS b") is cur
        desc = cur.description
        assert desc == (
            ("a", "int", None, None, None, None, None),
            ("b", "nvarchar", None, None, None, None, None),
        )
        assert cur.rowcount == 1
        assert cur.fetchall() == [(1, "x")]
        assert cur.fetchone() is None

        cur.execute("CREATE TABLE #t (id INT)")
        desc = cur.description
        assert desc is None
        assert cur.fetchone() is None
        assert cur.fetchall() == []

        cur.execute("INSERT INTO #three (v) VALUES (1), (2), (3)")
        desc = cur.description
        assert desc is None
        assert cur.rowcount == 3

        cur.execute("INSERT INTO #t (id) OUTPUT inserted.id VALUES (101), (102)")
        desc = cur.description
        assert desc == (("id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        assert cur.fetchall() == [(101,), (102,)]

        cur.execute("SELECT 'output' AS output")
        desc = cur.description
        assert desc == (("output", "nvarchar", None, None, None, None, None),)
        assert cur.fetchall() == [("output",)]

        cur.execute("SELECT 1 WHERE 1 = 0")
        desc = cur.description
        assert desc is not None
        assert cur.rowcount == 0
        assert cur.fetchall() == []

        cur.execute("SELECT ? + ?", (1, 2))
        assert server.has_wire_text("SELECT @P1 + @P2")
        assert cur.fetchall() == [(3,)]

        cur.execute("SELECT ? + ?", (TypedParameter(1), TypedParameter(2)))
        assert cur.fetchall() == [(3,)]

        cur.execute("SELECT @a + @b", {"a": 1, "b": 2})
        assert cur.fetchall() == [(3,)]

        cur.execute("SELECT_MULTI")
        desc = cur.description
        assert desc == (("first_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        cur.arraysize = 1
        assert cur.fetchmany(0) == []
        assert cur.fetchmany() == [(10,)]
        assert cur.fetchall() == [(20,)]

        with pytest.raises(ProgrammingError):
            cur.arraysize = 0
        with pytest.raises(ProgrammingError):
            cur.fetchmany(-1)

        assert cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,), (2,), (TypedParameter(3),)]) is cur
        desc = cur.description
        assert desc is None
        assert cur.rowcount == 3

        cur.execute("SELECT 1 AS a, N'x' AS b")
        desc = cur.description
        assert desc is not None
        with pytest.raises(IntegrityError):
            cur.execute("RAISE_DUP")
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        assert cur.lastrowid is None

        cur.execute("SELECT 1 AS a, N'x' AS b")
        with pytest.raises(ProgrammingError):
            cur.execute("SELEC 1")
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1

        cur.close()
        cur.close()
        with pytest.raises(InterfaceError):
            cur.execute("SELECT 1")
        with pytest.raises(InterfaceError):
            cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,)])
        with pytest.raises(InterfaceError):
            cur.fetchone()
        with pytest.raises(InterfaceError):
            cur.fetchmany()
        with pytest.raises(InterfaceError):
            cur.fetchall()

        with client.cursor() as ctx_cur:
            assert ctx_cur.execute("SELECT 1 AS a, N'x' AS b").fetchall() == [(1, "x")]
        with pytest.raises(InterfaceError):
            ctx_cur.fetchone()
    finally:
        client.close()
        server.close()


def test_sync_cursor_lazy_begin_and_rollback_commit() -> None:
    """Verify `lazy_begin=True` opens transactions on demand, rolls back rows, re-opens after commit, and clears on begin failure."""
    server = _LoopbackTdsServer()
    client = mssql_native.SyncMSSQLClient(server.dsn)
    try:
        default_cur = client.cursor()
        default_cur.execute("INSERT INTO #lazy_t VALUES (1)")
        in_tx = client.in_transaction
        assert in_tx is False
        assert server.received_tx_requests == []
        default_cur.close()

        lazy_cur = client.cursor(lazy_begin=True)
        lazy_cur.execute("INSERT INTO #lazy_t VALUES (2)")
        in_tx = client.in_transaction
        assert in_tx is True
        assert server.received_tx_requests == [5]
        assert lazy_cur.execute("SELECT COUNT(*) AS cnt FROM #lazy_t").fetchone() == (2,)
        client.rollback()
        in_tx = client.in_transaction
        assert in_tx is False
        assert client.cursor().execute("SELECT COUNT(*) AS cnt FROM #lazy_t").fetchone() == (1,)

        lazy_cur.execute("INSERT INTO #lazy_t VALUES (3)")
        in_tx = client.in_transaction
        assert in_tx is True
        client.commit()
        in_tx = client.in_transaction
        assert in_tx is False

        lazy_cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(4,), (5,)])
        in_tx = client.in_transaction
        assert in_tx is True
        client.commit()
        in_tx = client.in_transaction
        assert in_tx is False
        assert server.received_tx_requests.count(5) == 3

        lazy_cur.execute("SELECT 1 AS a, N'x' AS b")
        lazy_desc = lazy_cur.description
        assert lazy_desc is not None
        client.commit()
        server.fail_begin = True
        with pytest.raises(DatabaseError):
            lazy_cur.execute("INSERT INTO #lazy_t VALUES (6)")
        lazy_desc = lazy_cur.description
        assert lazy_desc is None
        assert lazy_cur.rowcount == -1
        lazy_cur.close()
    finally:
        client.close()
        server.close()


def test_sync_cursor_client_lease_lifecycle() -> None:
    """Verify `SyncMSSQLClient` lease attach, idempotent release, replacement, close, and GC drop."""
    server = _LoopbackTdsServer()
    try:
        calls: list[str] = []
        client = mssql_native.SyncMSSQLClient(server.dsn)
        client.attach_lease(lambda: calls.append("first"))
        client.release_lease()
        client.release_lease()
        assert calls == ["first"]

        client.attach_lease(lambda: calls.append("second"))
        client.attach_lease(lambda: calls.append("third"))
        assert calls == ["first", "second"]
        client.close()
        assert calls == ["first", "second", "third"]

        gc_calls: list[int] = []
        gc_client: Any = mssql_native.SyncMSSQLClient(server.dsn)
        gc_client.attach_lease(lambda: gc_calls.append(1))
        del gc_client
        gc.collect()
        assert gc_calls == [1]
    finally:
        server.close()


def test_async_cursor_matrix_and_concurrent_guard() -> None:
    """Verify `AsyncMSSQLCursor` across the full matrix, pagination, errors, closed checks, and in-flight guard."""

    async def _run() -> None:
        server = _LoopbackTdsServer()
        client = mssql_native.AsyncMSSQLClient(server.dsn)
        try:
            cur = client.cursor()
            assert isinstance(cur, mssql_native.AsyncMSSQLCursor)
            desc = cur.description
            assert desc is None
            assert cur.rowcount == -1
            assert cur.lastrowid is None
            assert cur.arraysize == 1
            assert await cur.fetchone() is None
            assert await cur.fetchmany() == []
            assert await cur.fetchall() == []

            assert await cur.execute("SELECT 1 AS a, N'x' AS b") is cur
            desc = cur.description
            assert desc == (
                ("a", "int", None, None, None, None, None),
                ("b", "nvarchar", None, None, None, None, None),
            )
            assert cur.rowcount == 1
            assert await cur.fetchall() == [(1, "x")]
            assert await cur.fetchone() is None

            await cur.execute("CREATE TABLE #t (id INT)")
            desc = cur.description
            assert desc is None

            await cur.execute("INSERT INTO #three (v) VALUES (1), (2), (3)")
            desc = cur.description
            assert desc is None
            assert cur.rowcount == 3

            await cur.execute("INSERT INTO #t (id) OUTPUT inserted.id VALUES (101), (102)")
            desc = cur.description
            assert desc == (("id", "int", None, None, None, None, None),)
            assert cur.rowcount == 2
            assert await cur.fetchall() == [(101,), (102,)]

            await cur.execute("SELECT 'output' AS output")
            desc = cur.description
            assert desc == (("output", "nvarchar", None, None, None, None, None),)
            assert await cur.fetchall() == [("output",)]

            await cur.execute("SELECT 1 WHERE 1 = 0")
            desc = cur.description
            assert desc is not None
            assert cur.rowcount == 0
            assert await cur.fetchall() == []

            await cur.execute("SELECT ? + ?", (TypedParameter(1), TypedParameter(2)))
            assert await cur.fetchall() == [(3,)]

            await cur.execute("SELECT @a + @b", {"a": 1, "b": 2})
            assert await cur.fetchall() == [(3,)]

            await cur.execute("SELECT_MULTI")
            desc = cur.description
            assert desc == (("first_id", "int", None, None, None, None, None),)
            assert cur.rowcount == 2
            assert await cur.fetchmany(0) == []
            assert await cur.fetchmany(1) == [(10,)]
            assert await cur.fetchall() == [(20,)]

            with pytest.raises(ProgrammingError):
                cur.arraysize = 0
            with pytest.raises(ProgrammingError):
                await cur.fetchmany(-1)

            assert await cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,), (2,), (3,)]) is cur
            desc = cur.description
            assert desc is None
            assert cur.rowcount == 3

            await cur.execute("SELECT 1 AS a, N'x' AS b")
            with pytest.raises(IntegrityError):
                await cur.execute("RAISE_DUP")
            desc = cur.description
            assert desc is None
            assert cur.rowcount == -1

            await cur.execute("SELECT 1 AS a, N'x' AS b")
            with pytest.raises(ProgrammingError):
                await cur.execute("SELEC 1")
            desc = cur.description
            assert desc is None
            assert cur.rowcount == -1

            inflight_task = cur.execute("SLOW_CURSOR_HOLD")
            assert await asyncio.to_thread(server.slow_started.wait, 5.0)
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                await cur.execute("SELECT 1")
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                await cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,)])
            server.release_slow.set()
            await inflight_task
            assert await cur.fetchall() == [(1,)]

            await cur.close()
            await cur.close()
            with pytest.raises(InterfaceError):
                await cur.execute("SELECT 1")
            with pytest.raises(InterfaceError):
                await cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(1,)])
            with pytest.raises(InterfaceError):
                await cur.fetchone()
            with pytest.raises(InterfaceError):
                await cur.fetchmany()
            with pytest.raises(InterfaceError):
                await cur.fetchall()
        finally:
            server.release_slow.set()
            await client.close()
            server.close()

    asyncio.run(_run())


def test_async_cursor_fetch_returns_completed_awaitable() -> None:
    """Verify `AsyncMSSQLCursor.fetchall` returns a completed awaitable without yielding."""

    async def _run() -> None:
        server = _LoopbackTdsServer()
        client = mssql_native.AsyncMSSQLClient(server.dsn)
        try:
            cur = client.cursor()
            await cur.execute("SELECT 1 AS a, N'x' AS b")
            step = cur.fetchall().__await__()
            with pytest.raises(StopIteration) as exc_info:
                next(step)
            assert exc_info.value.value == [(1, "x")]
        finally:
            await client.close()
            server.close()

    asyncio.run(_run())


def test_async_cursor_close_takes_effect_at_call() -> None:
    """Verify `AsyncMSSQLCursor.close` closes state at call time and `fetchone` raises on await."""

    async def _run() -> None:
        server = _LoopbackTdsServer()
        client = mssql_native.AsyncMSSQLClient(server.dsn)
        try:
            cur = client.cursor()
            cur.close()
            pending = cur.fetchone()
            with pytest.raises(InterfaceError):
                await pending
        finally:
            await client.close()
            server.close()

    asyncio.run(_run())


def test_async_cursor_fetchmany_errors_raise_at_call() -> None:
    """Verify `AsyncMSSQLCursor.fetchmany` raises negative-size and closed-cursor errors at call time."""

    async def _run() -> None:
        server = _LoopbackTdsServer()
        client = mssql_native.AsyncMSSQLClient(server.dsn)
        try:
            cur = client.cursor()
            with pytest.raises(ProgrammingError):
                cur.fetchmany(-1)
            cur.close()
            with pytest.raises(InterfaceError):
                cur.fetchmany()
        finally:
            await client.close()
            server.close()

    asyncio.run(_run())


def test_async_cursor_lazy_begin_and_lease_lifecycle() -> None:
    """Verify `AsyncMSSQLCursor` `lazy_begin` transitions and `AsyncMSSQLClient` lease release semantics."""

    async def _run() -> None:
        server = _LoopbackTdsServer()
        client = mssql_native.AsyncMSSQLClient(server.dsn)
        try:
            default_cur = client.cursor()
            await default_cur.execute("INSERT INTO #lazy_t VALUES (1)")
            in_tx = client.in_transaction
            assert in_tx is False
            await default_cur.close()

            lazy_cur = client.cursor(lazy_begin=True)
            await lazy_cur.execute("INSERT INTO #lazy_t VALUES (2)")
            in_tx = client.in_transaction
            assert in_tx is True
            await client.rollback()
            in_tx = client.in_transaction
            assert in_tx is False
            check_cur = client.cursor()
            await check_cur.execute("SELECT COUNT(*) AS cnt FROM #lazy_t")
            assert await check_cur.fetchone() == (1,)
            await check_cur.close()

            await lazy_cur.execute("INSERT INTO #lazy_t VALUES (3)")
            in_tx = client.in_transaction
            assert in_tx is True
            await client.commit()
            in_tx = client.in_transaction
            assert in_tx is False

            await lazy_cur.executemany("INSERT INTO #lazy_t VALUES (?)", [(4,), (5,)])
            in_tx = client.in_transaction
            assert in_tx is True
            await client.commit()
            in_tx = client.in_transaction
            assert in_tx is False

            await lazy_cur.execute("SELECT 1 AS a, N'x' AS b")
            await client.commit()
            server.fail_begin = True
            with pytest.raises(DatabaseError):
                await lazy_cur.execute("INSERT INTO #lazy_t VALUES (6)")
            assert lazy_cur.description is None
            assert lazy_cur.rowcount == -1
            await lazy_cur.close()

            calls: list[str] = []
            client.attach_lease(lambda: calls.append("a"))
            client.release_lease()
            client.release_lease()
            assert calls == ["a"]
            client.attach_lease(lambda: calls.append("b"))
            client.attach_lease(lambda: calls.append("c"))
            assert calls == ["a", "b"]
            await client.close()
            assert calls == ["a", "b", "c"]

            gc_calls: list[int] = []
            gc_client: Any = mssql_native.AsyncMSSQLClient(server.dsn)
            gc_client.attach_lease(lambda: gc_calls.append(1))
            del gc_client
            gc.collect()
            assert gc_calls == [1]
        finally:
            server.close()

    asyncio.run(_run())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_driver_native_cursor_query_matrix(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async MSSQL drivers route query methods, `cursor()`, `lazy_begin`, and closed checks natively."""
    driver_cls: Any = {"sync": SyncMSSQLDriver, "async": AsyncMSSQLDriver}[mode]
    cursor_cls: Any = {"sync": mssql_native.SyncMSSQLCursor, "async": mssql_native.AsyncMSSQLCursor}[mode]
    server = _LoopbackTdsServer()
    driver = driver_cls(server.dsn)
    try:
        await settle(mode, driver.connect())

        cur = driver.cursor()
        assert isinstance(cur, cursor_cls)
        await settle(mode, cur.close())

        lazy_cur = driver.cursor(lazy_begin=True)
        await settle(mode, lazy_cur.execute("INSERT INTO #lazy_t VALUES (1)"))
        in_tx = driver.in_transaction
        assert in_tx is True
        await settle(mode, driver.rollback())
        in_tx = driver.in_transaction
        assert in_tx is False
        await settle(mode, lazy_cur.close())

        assert await settle(mode, driver.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, driver.execute_with_description("SELECT 1 AS a, 2 AS b")) == ([(1, 2)], ("a", "b"))
        assert await settle(mode, driver.execute_tuples("SELECT 1 AS a, 2 AS b")) == [(1, 2)]
        assert await settle(mode, driver.execute("UPDATE two_rows SET v = 1")) == 2
        assert await settle(mode, driver.select("SELECT ? AS a", (5,))) == [{"a": 5}]
        assert await settle(mode, driver.execute_many("INSERT INTO #lazy_t VALUES (?)", [(1,), (2,), (3,)])) == 3

        assert await settle(mode, driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, driver.select_one_or_none("SELECT_EMPTY")) is None
        assert await settle(mode, driver.select_value("SELECT 1 AS a", value_type=int)) == 1
        assert await settle(mode, driver.select_with_total("SELECT 1 AS a")) == ([{"a": 1}], 1)

        with pytest.raises(NotFoundError):
            await settle(mode, driver.select_value("SELECT_EMPTY"))
        with pytest.raises(IntegrityError):
            await settle(mode, driver.execute("RAISE_DUP"))

        await settle(mode, driver.close())
        with pytest.raises(OperationalError, match="closed"):
            driver.cursor()
        with pytest.raises(OperationalError, match="closed"):
            await settle(mode, driver.execute("SELECT 1"))
    finally:
        if not driver.closed:
            await settle(mode, driver.close())
        server.close()


@pytest.mark.anyio
async def test_async_mssql_driver_cursor_resolves_initial_entra_token_without_connect() -> None:
    """`AsyncMSSQLDriver.cursor()` resolves the initial Entra token on first execute without prior `connect()`."""
    seen_tokens: list[str | None] = []
    executed: list[tuple[str, Any]] = []

    class _FakeAsyncCursor:
        arraysize = 1
        description = (("ok", None, None, None, None, None, None),)
        rowcount = 1
        lastrowid = None

        async def execute(self, sql: str, params: Any = None) -> "_FakeAsyncCursor":
            executed.append((sql, params))
            return self

        async def executemany(self, sql: str, seq: Any) -> "_FakeAsyncCursor":
            executed.append((sql, list(seq)))
            return self

        async def fetchone(self) -> tuple[Any, ...] | None:
            return (1,)

        async def fetchall(self) -> list[tuple[Any, ...]]:
            return [(1,)]

        async def close(self) -> None:
            return None

    class _FakeAsyncClient:
        closed = False
        in_transaction = False

        def set_aad_token(self, token: str | None = None) -> None:
            seen_tokens.append(token)

        def cursor(self, *, lazy_begin: bool = False) -> _FakeAsyncCursor:
            _ = lazy_begin
            return _FakeAsyncCursor()

        async def close(self) -> None:
            self.closed = True

    async def _fetch_token(_scope: str) -> str:
        return "entra-initial-token"

    provider = AzureEntraTokenProvider(fetcher=_fetch_token)
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="master", token_provider=provider)
    driver = AsyncMSSQLDriver(cfg, client=cast("Any", _FakeAsyncClient()))
    try:
        cur = driver.cursor()
        assert weakref.ref(cur)() is cur
        assert seen_tokens == []
        await cur.execute("SELECT 1 AS ok")
        assert seen_tokens == ["entra-initial-token"]
        assert executed == [("SELECT 1 AS ok", None)]
        assert await cur.fetchone() == (1,)
        await cur.close()
    finally:
        await driver.close()


def test_mssql_native_clients_and_cursors_support_weakref() -> None:
    """Sync and async MSSQL native clients and cursors support `weakref.ref` and `WeakSet`."""
    refs: weakref.WeakSet[Any] = weakref.WeakSet()
    sync_client = mssql_native.SyncMSSQLClient("mssql://sa:pw@127.0.0.1:1433/master")
    async_client = mssql_native.AsyncMSSQLClient("mssql://sa:pw@127.0.0.1:1433/master")
    sync_cursor = sync_client.cursor()
    async_cursor = async_client.cursor()
    refs.add(sync_client)
    refs.add(async_client)
    refs.add(sync_cursor)
    refs.add(async_cursor)
    assert len(refs) == 4
    assert weakref.ref(sync_client)() is sync_client
    assert weakref.ref(async_cursor)() is async_cursor
    sync_cursor.close()
    sync_client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mssql_cursor_nextset_advances_multi_result_sets(mode: Literal["sync", "async"]) -> None:
    """Verify `nextset()` steps through buffered `SELECT_MULTI` result sets and clears state when exhausted."""
    client_cls: Any = {"sync": mssql_native.SyncMSSQLClient, "async": mssql_native.AsyncMSSQLClient}[mode]
    server = _LoopbackTdsServer()
    client = client_cls(server.dsn)
    try:
        cur: Any = client.cursor()
        await settle(mode, cur.execute("SELECT_MULTI"))
        desc = cur.description
        assert desc == (("first_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 2
        assert await settle(mode, cur.fetchall()) == [(10,), (20,)]

        assert await settle(mode, cur.nextset()) is True
        desc = cur.description
        assert desc == (("second_id", "int", None, None, None, None, None),)
        assert cur.rowcount == 1
        assert await settle(mode, cur.fetchall()) == [(99,)]

        assert await settle(mode, cur.nextset()) is False
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        assert await settle(mode, cur.fetchall()) == []

        await settle(mode, cur.execute("SELECT_MULTI"))
        await settle(mode, cur.execute("SELECT 1 AS a"))
        assert await settle(mode, cur.fetchall()) == [(1,)]
        assert await settle(mode, cur.nextset()) is False

        await settle(mode, cur.close())
        with pytest.raises(InterfaceError):
            await settle(mode, cur.nextset())
    finally:
        await settle(mode, client.close())
        server.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager_closes_and_propagates_exceptions(raise_exc: bool) -> None:
    """Verify `AsyncMSSQLCursor` async context manager yields self, closes on exit, and propagates exceptions."""
    server = _LoopbackTdsServer()
    client = mssql_native.AsyncMSSQLClient(server.dsn)
    try:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with cursor as entered:
                    assert entered is cursor
                    assert await entered.execute("SELECT 1 AS a, N'x' AS b") is cursor
                    assert await entered.fetchall() == [(1, "x")]
                    raise RuntimeError("boom")
        else:
            async with cursor as entered:
                assert entered is cursor
                assert await entered.execute("SELECT 1 AS a, N'x' AS b") is cursor
                assert await entered.fetchall() == [(1, "x")]

        with pytest.raises(InterfaceError):
            await cursor.fetchone()
        assert await cursor.__aexit__(None, None, None) is False
    finally:
        await client.close()
        server.close()
