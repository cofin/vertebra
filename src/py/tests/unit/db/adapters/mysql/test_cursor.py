"""Unit tests for native sync and async MySQL cursors and fetch controls."""

import asyncio
import gc
import uuid
from typing import Any, Literal

import msgspec
import pytest

from tests.unit.db._doubles import settle
from vertebra._mysql import (
    AsyncMySQLClient,
    AsyncMySQLCursor,
    MySQLWireTestServer,
    SyncMySQLClient,
    SyncMySQLCursor,
    compile_binds,
)
from vertebra.db import (
    ConnectionFailure,
    IntegrityError,
    InterfaceError,
    ProgrammingError,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    MySQLConfig,
    SyncMySQLDriver,
)


@pytest.mark.parametrize(
    ("sql", "params", "expected_sql", "expected_params"),
    [
        ("SELECT :a", {"a": 1}, "SELECT ?", (1,)),
        ("SELECT %(a)s, :b", {"a": 1, "b": "x"}, "SELECT ?, ?", (1, "x")),
        ("SELECT ? + ?", (1, 2), "SELECT ? + ?", (1, 2)),
        ("SELECT 1", None, "SELECT 1", ()),
        (
            "SELECT :u",
            {"u": uuid.UUID("12345678-1234-5678-1234-567812345678")},
            "SELECT ?",
            ("12345678-1234-5678-1234-567812345678",),
        ),
        ("SELECT :b", {"b": bytearray(b"hi")}, "SELECT ?", (b"hi",)),
    ],
)
def test_sync_cursor_compile_binds(
    sql: str,
    params: Any,
    expected_sql: str,
    expected_params: tuple[Any, ...],
) -> None:
    """Verify compile_binds rewrites named placeholders and coerces bind values."""
    out_sql, out_params = compile_binds(sql, params)
    assert out_sql == expected_sql
    assert out_params == expected_params


def test_sync_cursor_matrix_and_fetch_controls(mysql_server: MySQLWireTestServer) -> None:
    """Verify SyncMySQLCursor select, DML, positional/named binds, executemany, errors, and fetch APIs."""
    client = SyncMySQLClient(mysql_server.dsn)
    try:
        cur = client.cursor()
        assert isinstance(cur, SyncMySQLCursor)
        initial_desc = cur.description
        assert initial_desc is None
        assert cur.rowcount == -1
        initial_lastrowid = cur.lastrowid
        assert initial_lastrowid is None
        assert cur.arraysize == 1

        assert cur.fetchone() is None

        assert cur.execute("SELECT 2 AS a, 'x' AS b") is cur
        assert cur.fetchall() == [(2, "x")]
        desc = cur.description
        assert desc is not None
        assert [col[0] for col in desc] == ["a", "b"]
        for col in desc:
            raw_col: tuple[Any, ...] = col
            assert len(raw_col) == 7
            assert raw_col[2:] == (None, None, None, None, None)

        cur.execute("CREATE TEMPORARY TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        desc = cur.description
        assert desc is None
        assert cur.fetchall() == []

        cur.execute("INSERT INTO t (v) VALUES (?)", (10,))
        assert cur.rowcount == 1
        last_id = cur.lastrowid
        assert last_id is not None
        assert last_id >= 1

        cur.execute("INSERT INTO t (v) VALUES (?)", (20,))
        assert cur.rowcount == 1

        cur.execute("UPDATE t SET v = ? WHERE v >= ?", (99, 10))
        assert cur.rowcount == 2
        last_id = cur.lastrowid
        assert last_id is None

        cur.execute("SELECT v FROM t WHERE v = -1")
        desc = cur.description
        assert desc is not None
        assert cur.fetchall() == []

        cur.execute("SELECT ? AS a, ? AS b", (1, 2))
        assert cur.fetchall() == [(1, 2)]

        cur.execute("SELECT :a AS a, :b AS b", {"a": 1, "b": 2})
        assert cur.fetchall() == [(1, 2)]

        cur.executemany("INSERT INTO t (v) VALUES (?)", [(101,), (102,), (103,)])
        assert cur.rowcount == 3
        desc = cur.description
        assert desc is None

        before_exec = mysql_server.execute_count
        cur.executemany("INSERT INTO t (v) VALUES (?)", [])
        assert cur.rowcount == 0
        desc = cur.description
        assert desc is None
        assert mysql_server.execute_count == before_exec

        cur.execute("SELECT v FROM t ORDER BY id")
        cur.arraysize = 2
        assert cur.arraysize == 2
        assert cur.fetchmany(0) == []
        first_batch = cur.fetchmany()
        assert len(first_batch) == 2
        assert cur.fetchone() is not None
        remaining = cur.fetchall()
        assert len(first_batch) + 1 + len(remaining) == 5
        assert cur.fetchone() is None
        assert cur.fetchall() == []

        with pytest.raises(ProgrammingError):
            cur.arraysize = 0
        with pytest.raises(ProgrammingError):
            cur.fetchmany(-1)

        cur.execute("CREATE TEMPORARY TABLE pk_t (id INT PRIMARY KEY, v INT)")
        cur.execute("INSERT INTO pk_t (id, v) VALUES (?, ?)", (1, 10))
        cur.execute("SELECT 1 AS ok")
        desc = cur.description
        assert desc is not None
        with pytest.raises(IntegrityError):
            cur.execute("INSERT INTO pk_t (id, v) VALUES (?, ?)", (1, 20))
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        last_id = cur.lastrowid
        assert last_id is None

        cur.execute("SELECT 1 AS ok")
        with pytest.raises(ProgrammingError):
            cur.execute("SELEC 1")
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        last_id = cur.lastrowid
        assert last_id is None

        with pytest.raises(InterfaceError):
            cur.execute("SELECT ?", "not-a-sequence")

        cur.close()
        cur.close()
        with pytest.raises(InterfaceError):
            cur.execute("SELECT 1")
        with pytest.raises(InterfaceError):
            cur.fetchone()
        with pytest.raises(InterfaceError):
            cur.fetchmany()
        with pytest.raises(InterfaceError):
            cur.fetchall()

        with client.cursor() as ctx_cur:
            ctx_cur.execute("SELECT 1 AS v")
            assert ctx_cur.fetchone() == (1,)
        with pytest.raises(InterfaceError):
            ctx_cur.execute("SELECT 1")
    finally:
        client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_lazy_begin_and_lease_lifecycle(
    mode: Literal["sync", "async"],
    mysql_server: MySQLWireTestServer,
) -> None:
    """Verify sync and async MySQL client lazy_begin cursor transactions and lease attachment/release."""
    client_cls: Any = {"sync": SyncMySQLClient, "async": AsyncMySQLClient}[mode]
    table_name = "lb_t" if mode == "sync" else "alb_t"
    client = client_cls(mysql_server.dsn)
    try:
        default_cur = client.cursor()
        await settle(
            mode, default_cur.execute(f"CREATE TEMPORARY TABLE {table_name} (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        )
        in_tx = client.in_transaction
        assert in_tx is False
        await settle(mode, default_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (1,)))
        in_tx = client.in_transaction
        assert in_tx is False
        await settle(mode, default_cur.close())

        tx_cur = client.cursor(lazy_begin=True)
        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (2,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.rollback())
        in_tx = client.in_transaction
        assert in_tx is False

        check_cur = client.cursor()
        await settle(mode, check_cur.execute(f"SELECT v FROM {table_name} ORDER BY id"))
        assert await settle(mode, check_cur.fetchall()) == [(1,)]
        await settle(mode, check_cur.close())

        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (3,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        await settle(mode, tx_cur.execute(f"INSERT INTO {table_name} (v) VALUES (?)", (4,)))
        in_tx = client.in_transaction
        assert in_tx is True
        await settle(mode, client.commit())
        in_tx = client.in_transaction
        assert in_tx is False

        await settle(mode, tx_cur.execute(f"SELECT v FROM {table_name} ORDER BY id"))
        assert await settle(mode, tx_cur.fetchall()) == [(1,), (3,), (4,)]
        await settle(mode, client.rollback())

        calls: list[str] = []
        client.attach_lease(lambda: calls.append("first"))
        client.release_lease()
        client.release_lease()
        assert calls == ["first"]

        client.attach_lease(lambda: calls.append("second"))
        client.attach_lease(lambda: calls.append("third"))
        assert calls == ["first", "second"]

        await settle(mode, client.close())
        assert calls == ["first", "second", "third"]

        with pytest.raises(ConnectionFailure):
            await settle(mode, tx_cur.execute("SELECT 1"))
        assert tx_cur.description is None
        assert tx_cur.rowcount == -1
        assert tx_cur.lastrowid is None
    finally:
        await settle(mode, client.close())

    drop_calls: list[int] = []
    ephemeral = client_cls(mysql_server.dsn)
    ephemeral.attach_lease(lambda: drop_calls.append(1))
    del ephemeral
    gc.collect()
    assert drop_calls == [1]


@pytest.mark.anyio
async def test_async_cursor_matrix_and_fetch_controls(mysql_server: MySQLWireTestServer) -> None:
    """Verify AsyncMySQLCursor select, DML, positional/named binds, executemany, errors, and fetch APIs."""
    client = AsyncMySQLClient(mysql_server.dsn)
    try:
        cur = client.cursor()
        assert isinstance(cur, AsyncMySQLCursor)
        initial_desc = cur.description
        assert initial_desc is None
        assert cur.rowcount == -1
        initial_lastrowid = cur.lastrowid
        assert initial_lastrowid is None
        assert cur.arraysize == 1

        assert await cur.fetchone() is None

        assert await cur.execute("SELECT 2 AS a, 'x' AS b") is cur
        assert await cur.fetchall() == [(2, "x")]
        desc = cur.description
        assert desc is not None
        assert [col[0] for col in desc] == ["a", "b"]
        for col in desc:
            raw_col: tuple[Any, ...] = col
            assert len(raw_col) == 7
            assert raw_col[2:] == (None, None, None, None, None)

        await cur.execute("CREATE TEMPORARY TABLE at_t (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        desc = cur.description
        assert desc is None
        assert await cur.fetchall() == []

        await cur.execute("INSERT INTO at_t (v) VALUES (?)", (10,))
        assert cur.rowcount == 1
        last_id = cur.lastrowid
        assert last_id is not None
        assert last_id >= 1

        await cur.execute("INSERT INTO at_t (v) VALUES (?)", (20,))
        assert cur.rowcount == 1

        await cur.execute("UPDATE at_t SET v = ? WHERE v >= ?", (99, 10))
        assert cur.rowcount == 2
        last_id = cur.lastrowid
        assert last_id is None

        await cur.execute("SELECT v FROM at_t WHERE v = -1")
        desc = cur.description
        assert desc is not None
        assert await cur.fetchall() == []

        await cur.execute("SELECT ? AS a, ? AS b", (1, 2))
        assert await cur.fetchall() == [(1, 2)]

        await cur.execute("SELECT :a AS a, :b AS b", {"a": 1, "b": 2})
        assert await cur.fetchall() == [(1, 2)]

        await cur.executemany("INSERT INTO at_t (v) VALUES (?)", [(101,), (102,), (103,)])
        assert cur.rowcount == 3
        desc = cur.description
        assert desc is None

        before_exec = mysql_server.execute_count
        await cur.executemany("INSERT INTO at_t (v) VALUES (?)", [])
        assert cur.rowcount == 0
        desc = cur.description
        assert desc is None
        assert mysql_server.execute_count == before_exec

        await cur.execute("SELECT v FROM at_t ORDER BY id")
        cur.arraysize = 2
        assert cur.arraysize == 2
        assert await cur.fetchmany(0) == []
        first_batch = await cur.fetchmany()
        assert len(first_batch) == 2
        assert await cur.fetchone() is not None
        remaining = await cur.fetchall()
        assert len(first_batch) + 1 + len(remaining) == 5
        assert await cur.fetchone() is None
        assert await cur.fetchall() == []

        with pytest.raises(ProgrammingError):
            cur.arraysize = 0
        with pytest.raises(ProgrammingError):
            await cur.fetchmany(-1)

        await cur.execute("CREATE TEMPORARY TABLE apk_t (id INT PRIMARY KEY, v INT)")
        await cur.execute("INSERT INTO apk_t (id, v) VALUES (?, ?)", (1, 10))
        await cur.execute("SELECT 1 AS ok")
        with pytest.raises(IntegrityError):
            await cur.execute("INSERT INTO apk_t (id, v) VALUES (?, ?)", (1, 20))
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        last_id = cur.lastrowid
        assert last_id is None

        await cur.execute("SELECT 1 AS ok")
        with pytest.raises(ProgrammingError):
            await cur.execute("SELEC 1")
        desc = cur.description
        assert desc is None
        assert cur.rowcount == -1
        last_id = cur.lastrowid
        assert last_id is None

        with pytest.raises(InterfaceError):
            await cur.execute("SELECT ?", "not-a-sequence")

        pending = cur.execute("SELECT 1 AS a")
        with pytest.raises(InterfaceError, match="cursor is already executing"):
            cur.execute("SELECT 2 AS b")
        await pending
        assert await cur.fetchall() == [(1,)]

        await cur.close()
        await cur.close()
        with pytest.raises(InterfaceError):
            await cur.execute("SELECT 1")
        with pytest.raises(InterfaceError):
            await cur.fetchone()
        with pytest.raises(InterfaceError):
            await cur.fetchmany()
        with pytest.raises(InterfaceError):
            await cur.fetchall()
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_cursor_fetch_returns_completed_awaitable(mysql_server: MySQLWireTestServer) -> None:
    """Verify AsyncMySQLCursor.fetchall returns an immediately completed awaitable."""
    client = AsyncMySQLClient(mysql_server.dsn)
    try:
        cur = client.cursor()
        await cur.execute("SELECT 2 AS a, 'x' AS b")
        step = cur.fetchall().__await__()
        with pytest.raises(StopIteration) as exc_info:
            next(step)
        assert exc_info.value.value == [(2, "x")]
    finally:
        await client.close()


@pytest.mark.parametrize("method", ["fetchone", "fetchmany", "close"])
def test_async_cursor_ready_methods_complete_without_loop(
    mysql_server: MySQLWireTestServer,
    method: str,
) -> None:
    """Verify AsyncMySQLCursor fetchone, fetchmany, and close complete synchronously without a running loop."""
    client = AsyncMySQLClient(mysql_server.dsn)
    cur = client.cursor()

    async def _execute() -> None:
        await cur.execute("SELECT 2 AS a, 'x' AS b")

    async def _close_client() -> None:
        await client.close()

    try:
        asyncio.run(_execute())
        step = getattr(cur, method)().__await__()
        with pytest.raises(StopIteration) as exc_info:
            next(step)
        expected = {
            "fetchone": (2, "x"),
            "fetchmany": [(2, "x")],
            "close": None,
        }[method]
        assert exc_info.value.value == expected
    finally:
        asyncio.run(_close_client())


@pytest.mark.anyio
async def test_async_cursor_state_errors_raise_at_call(mysql_server: MySQLWireTestServer) -> None:
    """Verify AsyncMySQLCursor state errors raise immediately at the call site without awaiting."""
    client = AsyncMySQLClient(mysql_server.dsn)
    try:
        cur = client.cursor()
        assert await cur.fetchall() == []

        await cur.execute("SELECT 1 AS a")
        with pytest.raises(ProgrammingError):
            cur.fetchmany(-1)

        await cur.close()
        with pytest.raises(InterfaceError):
            cur.fetchone()
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager_closes_and_propagates(
    mysql_server: MySQLWireTestServer,
    raise_exc: bool,
) -> None:
    """Verify AsyncMySQLCursor async context manager closes on exit and propagates exceptions."""
    client = AsyncMySQLClient(mysql_server.dsn)
    try:
        entered: AsyncMySQLCursor | None = None
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with client.cursor() as cur:
                    entered = cur
                    await cur.execute("SELECT 1 AS a")
                    assert await cur.fetchone() == (1,)
                    raise RuntimeError("boom")
        else:
            async with client.cursor() as cur:
                entered = cur
                await cur.execute("SELECT 1 AS a")
                assert await cur.fetchone() == (1,)

        assert entered is not None
        with pytest.raises(InterfaceError):
            await entered.execute("SELECT 1")
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("params", [(), [], {}])
async def test_async_cursor_empty_container_matches_no_parameters(
    mysql_server: MySQLWireTestServer,
    params: tuple[()] | list[Any] | dict[str, Any],
) -> None:
    """Verify empty exact parameter containers bind identically to omitted parameters."""
    client = AsyncMySQLClient(mysql_server.dsn)
    try:
        cur = client.cursor()
        await cur.execute("SELECT 1 AS a", params)
        assert await cur.fetchall() == [(1,)]
    finally:
        await client.close()


class _MySQLSchemaRow(msgspec.Struct, frozen=True):
    a: int
    b: str = ""


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_mysql_driver_native_cursor_query_matrix(
    mysql_server: MySQLWireTestServer,
    mode: str,
) -> None:
    """Verify SyncMySQLDriver and AsyncMySQLDriver execute all query methods through the native cursor."""
    cfg = MySQLConfig.from_url(mysql_server.dsn)
    if mode == "sync":
        driver = SyncMySQLDriver(cfg)
        try:
            cur = driver.cursor()
            assert isinstance(cur, SyncMySQLCursor)
            cur.close()

            lazy_cur = driver.cursor(lazy_begin=True)
            assert isinstance(lazy_cur, SyncMySQLCursor)
            lazy_cur.close()

            assert driver.select("SELECT 1 AS a") == [{"a": 1}]
            assert driver.select("SELECT 1 AS a", schema_type=_MySQLSchemaRow) == [_MySQLSchemaRow(a=1, b="")]
            assert driver.select("SELECT :a AS a", {"a": 5}) == [{"a": 5}]

            driver.execute("CREATE TABLE t13_items (id INT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(64) NOT NULL)")
            assert driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("first",)) == 1
            first_id = driver.lastrowid
            assert first_id is not None and first_id >= 1

            assert driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("second",)) == 1
            second_id = driver.lastrowid
            assert second_id is not None and second_id > first_id

            assert driver.execute("UPDATE t13_items SET label = ?", ("updated",)) == 2
            assert driver.execute_with_description("SELECT id AS a, label AS b FROM t13_items ORDER BY id") == (
                [(first_id, "updated"), (second_id, "updated")],
                ("a", "b"),
            )
            assert driver.execute_tuples("SELECT id AS a, label AS b FROM t13_items ORDER BY id") == [
                (first_id, "updated"),
                (second_id, "updated"),
            ]
            assert driver.select(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id",
                schema_type=_MySQLSchemaRow,
            ) == [
                _MySQLSchemaRow(a=first_id, b="updated"),
                _MySQLSchemaRow(a=second_id, b="updated"),
            ]
            assert driver.execute_with_description(
                "SELECT id AS a, label AS b FROM t13_items WHERE id = ?", (999,)
            ) == (
                [],
                ("a", "b"),
            )
            assert (
                driver.execute_many(
                    "INSERT INTO t13_items (label) VALUES (?)",
                    [("m1",), ("m2",), ("m3",)],
                )
                == 3
            )

            assert driver.select_one("SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1") == {
                "a": first_id,
                "b": "updated",
            }
            assert driver.select_one(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1",
                schema_type=_MySQLSchemaRow,
            ) == _MySQLSchemaRow(a=first_id, b="updated")
            assert driver.select_one_or_none("SELECT id FROM t13_items WHERE id = ?", (999,)) is None
            assert len(driver.select_many("SELECT id, label FROM t13_items ORDER BY id", size=2)) == 2
            assert driver.select_value("SELECT COUNT(*) FROM t13_items", value_type=int) == 5
            assert driver.select_value_or_none("SELECT id FROM t13_items WHERE id = ?", (999,)) is None

            limited_rows, total = driver.select_with_total("SELECT id, label FROM t13_items ORDER BY id LIMIT 2")
            assert len(limited_rows) == 2
            assert total == 5

            with pytest.raises(IntegrityError):
                driver.execute("INSERT INTO t13_items (id, label) VALUES (?, ?)", (first_id, "dup"))
        finally:
            driver.close()
    else:
        async_driver = AsyncMySQLDriver(cfg)
        try:
            async_cur = async_driver.cursor()
            assert isinstance(async_cur, AsyncMySQLCursor)
            await async_cur.close()

            async_lazy_cur = async_driver.cursor(lazy_begin=True)
            assert isinstance(async_lazy_cur, AsyncMySQLCursor)
            await async_lazy_cur.close()

            assert await async_driver.select("SELECT 1 AS a") == [{"a": 1}]
            assert await async_driver.select("SELECT 1 AS a", schema_type=_MySQLSchemaRow) == [
                _MySQLSchemaRow(a=1, b="")
            ]
            assert await async_driver.select("SELECT :a AS a", {"a": 5}) == [{"a": 5}]

            await async_driver.execute(
                "CREATE TABLE t13_items (id INT AUTO_INCREMENT PRIMARY KEY, label VARCHAR(64) NOT NULL)"
            )
            assert await async_driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("first",)) == 1
            first_id = async_driver.lastrowid
            assert first_id is not None and first_id >= 1

            assert await async_driver.execute("INSERT INTO t13_items (label) VALUES (?)", ("second",)) == 1
            second_id = async_driver.lastrowid
            assert second_id is not None and second_id > first_id

            assert await async_driver.execute("UPDATE t13_items SET label = ?", ("updated",)) == 2
            assert await async_driver.execute_with_description(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id"
            ) == ([(first_id, "updated"), (second_id, "updated")], ("a", "b"))
            assert await async_driver.execute_tuples("SELECT id AS a, label AS b FROM t13_items ORDER BY id") == [
                (first_id, "updated"),
                (second_id, "updated"),
            ]
            assert await async_driver.select(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id",
                schema_type=_MySQLSchemaRow,
            ) == [
                _MySQLSchemaRow(a=first_id, b="updated"),
                _MySQLSchemaRow(a=second_id, b="updated"),
            ]
            assert await async_driver.execute_with_description(
                "SELECT id AS a, label AS b FROM t13_items WHERE id = ?",
                (999,),
            ) == ([], ("a", "b"))
            assert (
                await async_driver.execute_many(
                    "INSERT INTO t13_items (label) VALUES (?)",
                    [("m1",), ("m2",), ("m3",)],
                )
                == 3
            )

            assert await async_driver.select_one("SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1") == {
                "a": first_id,
                "b": "updated",
            }
            assert await async_driver.select_one(
                "SELECT id AS a, label AS b FROM t13_items ORDER BY id LIMIT 1",
                schema_type=_MySQLSchemaRow,
            ) == _MySQLSchemaRow(a=first_id, b="updated")
            assert await async_driver.select_one_or_none("SELECT id FROM t13_items WHERE id = ?", (999,)) is None
            assert len(await async_driver.select_many("SELECT id, label FROM t13_items ORDER BY id", size=2)) == 2
            assert await async_driver.select_value("SELECT COUNT(*) FROM t13_items", value_type=int) == 5
            assert await async_driver.select_value_or_none("SELECT id FROM t13_items WHERE id = ?", (999,)) is None

            limited_rows, total = await async_driver.select_with_total(
                "SELECT id, label FROM t13_items ORDER BY id LIMIT 2"
            )
            assert len(limited_rows) == 2
            assert total == 5

            with pytest.raises(IntegrityError):
                await async_driver.execute("INSERT INTO t13_items (id, label) VALUES (?, ?)", (first_id, "dup"))
        finally:
            await async_driver.close()
