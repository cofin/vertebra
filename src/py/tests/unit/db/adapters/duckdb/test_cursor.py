"""Unit tests for native DuckDB sync and async cursors, single-call parity, weakrefs, and ArrowCursor."""

import asyncio
import datetime
import decimal
import threading
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor
from types import MappingProxyType
from typing import Any, Literal

import msgspec
import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pytest

import vertebra._vertebra as native_core_mod
import vertebra.db.dbapi as dbapi_mod
from tests._support import settle
from tests._support.sql import CountingClient
from vertebra.db import (
    ArrowCursor,
    DatabaseError,
    InterfaceError,
    NotFoundError,
)
from vertebra.db.adapters.duckdb import AsyncDuckDBDriver, SyncDuckDBDriver
from vertebra.db.adapters.duckdb._native import AsyncDuckDBClient, SyncDuckDBClient
from vertebra.utils.serializers import decode_json, decode_msgpack


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_driver_wire_and_structs(mode: Literal["sync", "async"]) -> None:
    """Each driver operation makes one native call and retains named or positional parameters."""

    class Document(msgspec.Struct, kw_only=True):
        id: int
        payload: msgspec.Raw

    client_cls: Any = SyncDuckDBClient if mode == "sync" else AsyncDuckDBClient
    driver_cls: Any = SyncDuckDBDriver if mode == "sync" else AsyncDuckDBDriver
    client = CountingClient(client_cls(":memory:"))
    driver = driver_cls(_client=client)
    sql = "SELECT :id AS id, CAST(:payload AS JSON) AS payload"
    parameters = {"id": 41, "payload": '{"items" : [1]}'}
    client.calls.clear()
    try:
        json = await settle(mode, driver.fetch_json_bytes(sql, parameters=parameters, status=201))
        msgpack = await settle(mode, driver.fetch_msgpack_bytes(sql, parameters=parameters, status=202))
        raw = await settle(mode, driver.fetch_raw_json_value("SELECT ?::JSON", (parameters["payload"],), status=203))
        documents = await settle(mode, driver.fetch_structs(sql, parameters, Document, json_decode_mode="raw"))
        rows, columns = await settle(mode, driver.execute_with_description(sql, parameters, json_decode_mode="raw"))
        tuples = await settle(mode, driver.execute_tuples(sql, parameters, json_decode_mode="raw"))
        assert client.calls == [
            "fetch_json_bytes",
            "fetch_msgpack_bytes",
            "fetch_raw_json_value",
            "fetch_structs",
            "fetch_rows",
            "fetch_rows",
        ]
        assert (json.status, msgpack.status, raw.status) == (201, 202, 203)
        assert decode_json(json) == decode_msgpack(msgpack) == [{"id": 41, "payload": {"items": [1]}}]
        assert columns == ("id", "payload")
        assert documents[0].id == rows[0][0] == tuples[0][0] == 41
        assert bytes(raw) == b'{"items" : [1]}'
        for cell in (documents[0].payload, rows[0][1], tuples[0][1]):
            assert isinstance(cell, msgspec.Raw)
            assert bytes(cell) == bytes(raw)
    finally:
        await settle(mode, driver.close())

    for method in (driver.fetch_json_bytes, driver.fetch_msgpack_bytes, driver.fetch_raw_json_value):
        with pytest.raises(InterfaceError, match="closed"):
            await settle(mode, method(sql, parameters))
    with pytest.raises(InterfaceError, match="closed"):
        await settle(mode, driver.fetch_structs(sql, parameters, Document))


def _native_cursor_names(cursor: Any) -> list[str] | None:
    """Return the column names of a cursor description, or `None` without a result set."""
    description = cursor.description
    if description is None:
        return None
    assert all(len(entry) == 7 and entry[1:] == (None,) * 6 for entry in description)
    return [entry[0] for entry in description]


def test_duckdb_native_cursor_fresh_attributes() -> None:
    """A fresh cursor reports no result set and the PEP 249 defaults."""
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        assert type(cursor).__name__ == "SyncDuckDBCursor"
        assert cursor is not client.cursor()
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert cursor.arraysize == 1


@pytest.mark.parametrize(
    ("sql", "expected_names", "expected_rowcount", "expected_rows"),
    [
        ("SELECT 1 AS a, 'x' AS b", ["a", "b"], -1, [(1, "x")]),
        ("CREATE TABLE nc_ddl (id INTEGER)", None, 0, None),
        ("INSERT INTO nc_seed VALUES (10, 'p'), (11, 'q')", None, 2, None),
        ("INSERT INTO nc_seed VALUES (12, 'r') RETURNING id", ["id"], 1, [(12,)]),
        ("SELECT id, label FROM nc_seed WHERE 1 = 0", ["id", "label"], -1, []),
        ("SELECT id FROM nc_seed ORDER BY id", ["id"], -1, [(1,), (2,), (3,)]),
    ],
    ids=["query", "ddl", "insert", "returning", "empty_result", "seeded_query"],
)
def test_duckdb_native_cursor_statement_outcomes(
    sql: str,
    expected_names: list[str] | None,
    expected_rowcount: int,
    expected_rows: list[tuple[Any, ...]] | None,
) -> None:
    """`execute` returns the cursor and sets `description`, `rowcount`, and the buffered rows."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_seed (id INTEGER, label VARCHAR)")
        client.execute("INSERT INTO nc_seed VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        cursor = client.cursor()
        assert cursor.execute(sql) is cursor
        assert _native_cursor_names(cursor) == expected_names
        assert cursor.rowcount == expected_rowcount
        assert cursor.lastrowid is None
        if expected_rows is None:
            assert cursor.fetchall() == []
        else:
            assert cursor.fetchall() == expected_rows
            assert cursor.fetchall() == []
        assert client.in_transaction is False


def test_duckdb_native_cursor_rich_binds_match_client_execute() -> None:
    """Rich Python parameters bound through the cursor store the values `client.execute` stores."""
    params = (
        decimal.Decimal("12.34"),
        datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
        datetime.date(2024, 5, 6),
        uuid.UUID("12345678-1234-5678-1234-567812345678"),
        {"k": [1, 2], "n": None},
    )
    insert_sql = "INSERT INTO nc_rich VALUES (?, ?, ?, ?, ?, ?)"
    select_sql = "SELECT d, ts, dt, u, j FROM nc_rich ORDER BY id"
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_rich (id INTEGER, d DECIMAL(10, 2), ts TIMESTAMP, dt DATE, u UUID, j VARCHAR)")
        client.execute(insert_sql, (1, *params))
        cursor = client.cursor()
        cursor.execute(insert_sql, (2, *params))
        assert cursor.rowcount == 1
        rows = cursor.execute(select_sql).fetchall()
        assert len(rows) == 2
        assert rows[0] == rows[1]
        assert rows == client.cursor().execute(select_sql).fetchall()
        assert rows[1][0] == params[0]
        assert rows[1][1] == params[1]
        assert rows[1][1].tzinfo is None
        assert rows[1][2] == params[2]
        assert isinstance(rows[1][3], uuid.UUID)
        assert rows[1][3] == params[3]


@pytest.mark.parametrize(
    ("sql", "params", "expected"),
    [
        ("SELECT $v", {"v": 5}, [(5,)]),
        ("SELECT ? + ?", (2, 3), [(5,)]),
        ("SELECT ? + ?", [2, 3], [(5,)]),
        ("SELECT 7", None, [(7,)]),
        ("SELECT 7", (), [(7,)]),
    ],
    ids=["named", "tuple", "list", "none", "empty_tuple"],
)
def test_duckdb_native_cursor_parameter_styles(sql: str, params: Any, expected: list[tuple[Any, ...]]) -> None:
    """`execute` accepts named mappings, positional sequences, `None`, and an empty sequence."""
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        assert cursor.execute(sql, params).fetchall() == expected


def test_duckdb_native_cursor_fetch_walk_and_discard() -> None:
    """Fetch calls walk the buffer in order, and a new `execute` discards unfetched rows."""
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        cursor.execute("SELECT i FROM range(3) t(i) ORDER BY i")
        assert cursor.fetchone() == (0,)
        assert cursor.fetchmany(1) == [(1,)]
        assert cursor.fetchall() == [(2,)]
        assert cursor.fetchone() is None
        assert cursor.fetchmany() == []

        cursor.execute("SELECT i FROM range(5) t(i) ORDER BY i")
        cursor.arraysize = 2
        assert cursor.arraysize == 2
        assert cursor.fetchmany() == [(0,), (1,)]
        assert cursor.fetchmany(0) == []
        assert cursor.fetchmany(10) == [(2,), (3,), (4,)]

        cursor.execute("SELECT 'first' AS a")
        cursor.execute("SELECT 'second' AS b")
        assert _native_cursor_names(cursor) == ["b"]
        assert cursor.fetchall() == [("second",)]


def test_duckdb_native_cursor_executemany_counts_rows_and_skips_empty() -> None:
    """`executemany` reports the total changed rows, and an empty sequence reports zero."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_many (id INTEGER, label VARCHAR)")
        cursor = client.cursor()
        assert cursor.executemany("INSERT INTO nc_many VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")]) is cursor
        assert cursor.rowcount == 3
        assert cursor.description is None
        assert cursor.lastrowid is None
        assert cursor.executemany("INSERT INTO nc_many VALUES (?, ?)", []) is cursor
        assert cursor.rowcount == 0
        assert cursor.description is None
        assert client.cursor().execute("SELECT count(*) FROM nc_many").fetchall() == [(3,)]

        lazy = client.cursor(lazy_begin=True)
        lazy.executemany("INSERT INTO nc_many VALUES (?, ?)", [])
        assert lazy.rowcount == 0
        assert client.in_transaction is False


@pytest.mark.parametrize(
    ("setup_sql", "action", "expected_error", "expected_message"),
    [
        ("SELECT 1", "arraysize_zero", "ProgrammingError", "arraysize must be at least 1"),
        ("SELECT 1", "arraysize_negative", "ProgrammingError", "arraysize must be at least 1"),
        ("SELECT 1", "fetchmany_negative", "ProgrammingError", "fetchmany size must not be negative"),
    ],
    ids=[
        "arraysize_zero",
        "arraysize_negative",
        "fetchmany_negative",
    ],
)
def test_duckdb_native_cursor_state_errors(
    setup_sql: str | None,
    action: str,
    expected_error: str,
    expected_message: str,
) -> None:
    """Calls that the cursor state forbids raise the native DB-API error with a fixed message."""
    error_cls = getattr(native_core_mod, expected_error)
    assert getattr(dbapi_mod, expected_error) is error_cls
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        if setup_sql is not None:
            cursor.execute(setup_sql)
        with pytest.raises(error_cls, match=expected_message):
            if action == "arraysize_zero":
                cursor.arraysize = 0
            elif action == "arraysize_negative":
                cursor.arraysize = -3
            elif action == "fetchmany_negative":
                cursor.fetchmany(-1)
            else:
                getattr(cursor, action)()
        assert cursor.arraysize == 1


def test_duckdb_native_cursor_dml_then_fetch_returns_empty() -> None:
    """A fetch after DML without a returning clause returns an empty list."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_dml (id INTEGER)")
        cursor = client.cursor()
        cursor.execute("INSERT INTO nc_dml VALUES (1)")
        assert cursor.rowcount == 1
        assert cursor.fetchall() == []


@pytest.mark.parametrize(
    "action",
    ["execute", "executemany", "fetchone", "fetchmany", "fetchall"],
)
def test_duckdb_native_cursor_closed_cursor_raises_interface_error(action: str) -> None:
    """After `close`, which is idempotent, every other method raises `InterfaceError`."""
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        cursor.execute("SELECT 1 AS a")
        cursor.close()
        cursor.close()
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(native_core_mod.InterfaceError, match="cursor is closed") as exc_info:
            if action == "execute":
                cursor.execute("SELECT 1")
            elif action == "executemany":
                cursor.executemany("SELECT ?", [(1,)])
            else:
                getattr(cursor, action)()
        assert isinstance(exc_info.value, dbapi_mod.InterfaceError)
        assert client.cursor().execute("SELECT 2").fetchall() == [(2,)]


@pytest.mark.parametrize("raise_exc", [False, True])
def test_duckdb_native_cursor_context_manager(raise_exc: bool) -> None:
    """`SyncDuckDBCursor` supports `with`, closes on exit, and re-raises exceptions."""
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"), cursor as entered:
                assert entered is cursor
                assert entered.execute("SELECT 1 AS a").fetchall() == [(1,)]
                raise RuntimeError("boom")
        else:
            with cursor as entered:
                assert entered is cursor
                assert entered.execute("SELECT 1 AS a").fetchall() == [(1,)]
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(native_core_mod.InterfaceError, match="cursor is closed"):
            cursor.execute("SELECT 1")
        assert cursor.__exit__(None, None, None) is False


def test_duckdb_native_cursor_lazy_begin_opens_and_reopens_transactions() -> None:
    """A lazy-begin cursor opens a transaction before a statement whenever none is active."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_lazy (id INTEGER)")
        cursor = client.cursor(lazy_begin=True)
        in_tx = client.in_transaction
        assert in_tx is False
        cursor.execute("INSERT INTO nc_lazy VALUES (1)")
        in_tx = client.in_transaction
        assert in_tx is True
        client.rollback()
        in_tx = client.in_transaction
        assert in_tx is False
        assert client.cursor().execute("SELECT count(*) FROM nc_lazy").fetchall() == [(0,)]

        cursor.execute("INSERT INTO nc_lazy VALUES (2)")
        in_tx = client.in_transaction
        assert in_tx is True
        client.commit()
        in_tx = client.in_transaction
        assert in_tx is False
        cursor.execute("INSERT INTO nc_lazy VALUES (3)")
        in_tx = client.in_transaction
        assert in_tx is True
        client.rollback()
        assert client.cursor().execute("SELECT id FROM nc_lazy").fetchall() == [(2,)]


def test_duckdb_native_cursor_default_cursor_autocommits() -> None:
    """A default cursor opens no transaction, so its insert survives a later rollback of other work."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_auto (id INTEGER)")
        cursor = client.cursor()
        cursor.execute("INSERT INTO nc_auto VALUES (1)")
        assert client.in_transaction is False
        client.begin()
        client.execute("INSERT INTO nc_auto VALUES (2)")
        client.rollback()
        assert client.cursor().execute("SELECT id FROM nc_auto").fetchall() == [(1,)]


def test_duckdb_native_cursor_two_threads_share_one_cursor() -> None:
    """Two threads calling `execute` on one cursor both return, and one whole result remains."""
    statements = {
        "left": ("SELECT i AS left_col FROM range(200) t(i) ORDER BY i", ["left_col"], [(i,) for i in range(200)]),
        "right": (
            "SELECT i + 1000 AS right_col FROM range(300) t(i) ORDER BY i",
            ["right_col"],
            [(i + 1000,) for i in range(300)],
        ),
    }
    with SyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        barrier = threading.Barrier(2)
        returned: list[Any] = []

        def worker(key: str) -> None:
            barrier.wait(timeout=10)
            returned.append(cursor.execute(statements[key][0]))

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(worker, key) for key in statements]
            for fut in futures:
                fut.result(timeout=30)
        assert len(returned) == 2
        assert all(item is cursor for item in returned)
        names = _native_cursor_names(cursor)
        rows = cursor.fetchall()
        assert (names, rows) in [
            (expected_names, expected_rows) for _, expected_names, expected_rows in statements.values()
        ]


@pytest.mark.parametrize(
    ("method", "sql", "params", "expected_error", "expected_sqlstate"),
    [
        ("execute", "SELEC 1", None, "ProgrammingError", "42000"),
        ("execute", "INSERT INTO nc_fail VALUES (1)", None, "IntegrityError", "23000"),
        ("execute", "SELECT ?", object(), "InterfaceError", None),
        ("executemany", "INSERT INTO nc_fail VALUES (?)", [(5,), (5,)], "IntegrityError", "23000"),
        ("executemany", "INSERT INTO nc_fail VALUES (?)", 7, "InterfaceError", None),
    ],
    ids=[
        "execute_syntax",
        "execute_duplicate_key",
        "execute_bad_parameters",
        "executemany_duplicate_key",
        "executemany_bad_parameters",
    ],
)
def test_duckdb_native_cursor_failed_statement_clears_result(
    method: str,
    sql: str,
    params: Any,
    expected_error: str,
    expected_sqlstate: str | None,
) -> None:
    """A failed `execute` or `executemany` raises the mapped error and leaves no result behind."""
    native_cls = getattr(native_core_mod, expected_error)
    dbapi_cls = getattr(dbapi_mod, expected_error)
    assert dbapi_cls is native_cls
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE nc_fail (id INTEGER PRIMARY KEY)")
        client.execute("INSERT INTO nc_fail VALUES (1)")
        cursor = client.cursor()
        cursor.execute("SELECT 1 AS a")
        assert _native_cursor_names(cursor) == ["a"]
        with pytest.raises(native_cls) as exc_info:
            if method == "execute":
                cursor.execute(sql, params)
            else:
                cursor.executemany(sql, params)
        assert isinstance(exc_info.value, dbapi_cls)
        if expected_sqlstate is not None:
            assert exc_info.value.sqlstate == expected_sqlstate
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert cursor.fetchall() == []
        assert cursor.execute("SELECT 3").fetchall() == [(3,)]


async def test_duckdb_async_native_cursor_fresh_attributes() -> None:
    """A fresh async cursor reports no result set and the PEP 249 defaults."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        assert type(cursor).__name__ == "AsyncDuckDBCursor"
        assert cursor is not client.cursor()
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert cursor.arraysize == 1


@pytest.mark.parametrize(
    ("sql", "expected_names", "expected_rowcount", "expected_rows"),
    [
        ("SELECT 1 AS a", ["a"], -1, [(1,)]),
        ("INSERT INTO anc_seed VALUES (10, 'p'), (11, 'q')", None, 2, None),
        ("INSERT INTO anc_seed VALUES (12, 'r') RETURNING id", ["id"], 1, [(12,)]),
        ("SELECT id, label FROM anc_seed WHERE 1 = 0", ["id", "label"], -1, []),
    ],
    ids=["query", "insert", "returning", "empty_result"],
)
async def test_duckdb_async_native_cursor_statement_outcomes(
    sql: str,
    expected_names: list[str] | None,
    expected_rowcount: int,
    expected_rows: list[tuple[Any, ...]] | None,
) -> None:
    """An awaited `execute` resolves to the cursor and sets `description`, `rowcount`, and the rows."""
    async with AsyncDuckDBClient(":memory:") as client:
        await client.execute("CREATE TABLE anc_seed (id INTEGER, label VARCHAR)")
        await client.execute("INSERT INTO anc_seed VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        cursor = client.cursor()
        assert await cursor.execute(sql) is cursor
        assert _native_cursor_names(cursor) == expected_names
        assert cursor.rowcount == expected_rowcount
        assert cursor.lastrowid is None
        if expected_rows is None:
            assert await cursor.fetchall() == []
        else:
            assert await cursor.fetchall() == expected_rows
            assert await cursor.fetchall() == []
        assert client.in_transaction is False


async def test_duckdb_async_native_cursor_fetch_walk() -> None:
    """`fetchone`, `fetchmany`, and `fetchall` consume the buffered rows in order."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT * FROM (VALUES (1), (2), (3)) AS t(a) ORDER BY a")
        assert await cursor.fetchone() == (1,)
        assert await cursor.fetchmany(1) == [(2,)]
        assert await cursor.fetchall() == [(3,)]
        assert await cursor.fetchone() is None
        assert await cursor.fetchmany() == []


@pytest.mark.parametrize(
    ("param_sets", "expected_rowcount", "expected_ids"),
    [
        ([(1,), (2,), (3,)], 3, [(1,), (2,), (3,)]),
        ([], 0, []),
    ],
    ids=["three_sets", "no_sets"],
)
async def test_duckdb_async_native_cursor_executemany_counts_rows(
    param_sets: list[tuple[int, ...]],
    expected_rowcount: int,
    expected_ids: list[tuple[int, ...]],
) -> None:
    """`executemany` resolves to the cursor and reports the total changed-row count."""
    async with AsyncDuckDBClient(":memory:") as client:
        await client.execute("CREATE TABLE anc_many (id INTEGER)")
        cursor = client.cursor(lazy_begin=True)
        assert await cursor.executemany("INSERT INTO anc_many VALUES (?)", param_sets) is cursor
        assert cursor.rowcount == expected_rowcount
        assert cursor.description is None
        assert client.in_transaction is bool(param_sets)
        if param_sets:
            await client.commit()
        assert await (await client.cursor().execute("SELECT id FROM anc_many ORDER BY id")).fetchall() == expected_ids


@pytest.mark.parametrize(
    ("setup_sql", "action", "expected_message"),
    [
        ("SELECT 1", "arraysize_zero", "arraysize must be at least 1"),
        ("SELECT 1", "fetchmany_negative", "fetchmany size must not be negative"),
    ],
    ids=[
        "arraysize_zero",
        "fetchmany_negative",
    ],
)
async def test_duckdb_async_native_cursor_state_errors_raise_at_call(
    setup_sql: str | None,
    action: str,
    expected_message: str,
) -> None:
    """Calls that the cursor state forbids raise `ProgrammingError` from the call, before any await."""
    assert dbapi_mod.ProgrammingError is native_core_mod.ProgrammingError
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        if setup_sql is not None:
            await cursor.execute(setup_sql)
        with pytest.raises(native_core_mod.ProgrammingError, match=expected_message):
            if action == "arraysize_zero":
                cursor.arraysize = 0
            elif action == "fetchmany_negative":
                cursor.fetchmany(-1)
            else:
                getattr(cursor, action)()
        assert cursor.arraysize == 1


async def test_duckdb_async_native_cursor_fetchmany_zero_returns_no_rows() -> None:
    """`fetchmany(0)` resolves to an empty list and leaves the buffered rows in place."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS a")
        assert await cursor.fetchmany(0) == []
        assert await cursor.fetchall() == [(1,)]


@pytest.mark.parametrize(
    "action",
    ["execute", "executemany", "fetchone", "fetchmany", "fetchall"],
)
async def test_duckdb_async_native_cursor_closed_cursor_raises_interface_error(action: str) -> None:
    """After `close`, which is idempotent, every other method raises `InterfaceError` at the call."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS a")
        await cursor.close()
        await cursor.close()
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(native_core_mod.InterfaceError, match="cursor is closed") as exc_info:
            if action == "execute":
                cursor.execute("SELECT 1")
            elif action == "executemany":
                cursor.executemany("SELECT ?", [(1,)])
            else:
                getattr(cursor, action)()
        assert isinstance(exc_info.value, dbapi_mod.InterfaceError)
        other = client.cursor()
        await other.execute("SELECT 2")
        assert await other.fetchall() == [(2,)]


@pytest.mark.parametrize("raise_exc", [False, True])
async def test_duckdb_async_native_cursor_context_manager(raise_exc: bool) -> None:
    """`AsyncDuckDBCursor` supports `async with`, closes on exit, and re-raises exceptions."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="boom"):
                async with cursor as entered:
                    assert entered is cursor
                    await entered.execute("SELECT 1 AS a")
                    assert await entered.fetchall() == [(1,)]
                    raise RuntimeError("boom")
        else:
            async with cursor as entered:
                assert entered is cursor
                await entered.execute("SELECT 1 AS a")
                assert await entered.fetchall() == [(1,)]
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(native_core_mod.InterfaceError, match="cursor is closed"):
            cursor.execute("SELECT 1")
        assert await cursor.__aexit__(None, None, None) is False


@pytest.mark.parametrize(
    ("method", "sql", "params", "expected_error", "expected_sqlstate"),
    [
        ("execute", "INSERT INTO anc_fail VALUES (1)", (), "IntegrityError", "23000"),
        ("execute", "SELECT * FROM anc_missing_table", (), "ProgrammingError", None),
        ("executemany", "INSERT INTO anc_fail VALUES (?)", [(2,), (1,)], "IntegrityError", "23000"),
    ],
    ids=["execute_duplicate_key", "execute_missing_table", "executemany_duplicate_key"],
)
async def test_duckdb_async_native_cursor_failed_statement_clears_result(
    method: str,
    sql: str,
    params: Any,
    expected_error: str,
    expected_sqlstate: str | None,
) -> None:
    """A failed statement raises the mapped error on await and leaves no result behind."""
    native_cls = getattr(native_core_mod, expected_error)
    assert getattr(dbapi_mod, expected_error) is native_cls
    async with AsyncDuckDBClient(":memory:") as client:
        await client.execute("CREATE TABLE anc_fail (id INTEGER PRIMARY KEY)")
        await client.execute("INSERT INTO anc_fail VALUES (1)")
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS a")
        assert _native_cursor_names(cursor) == ["a"]
        pending = cursor.execute(sql, params) if method == "execute" else cursor.executemany(sql, params)
        with pytest.raises(native_cls) as exc_info:
            await pending
        if expected_sqlstate is not None:
            assert exc_info.value.sqlstate == expected_sqlstate
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert await cursor.fetchall() == []
        await cursor.execute("SELECT 3")
        assert await cursor.fetchall() == [(3,)]


@pytest.mark.parametrize(
    ("method", "params"),
    [("execute", object()), ("executemany", 7)],
    ids=["execute", "executemany"],
)
async def test_duckdb_async_native_cursor_bad_parameters_raise_at_call_and_clear_result(
    method: str,
    params: Any,
) -> None:
    """A parameter conversion error is raised by the call, clears the result, and frees the cursor."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS a")
        with pytest.raises(native_core_mod.InterfaceError):
            if method == "execute":
                cursor.execute("SELECT ?", params)
            else:
                cursor.executemany("SELECT ?", params)
        assert cursor.description is None
        assert cursor.rowcount == -1
        await cursor.execute("SELECT 4")
        assert await cursor.fetchall() == [(4,)]


@pytest.mark.parametrize("second", ["execute", "executemany"])
async def test_duckdb_async_native_cursor_rejects_statement_while_one_is_in_flight(second: str) -> None:
    """A second statement call before the first is awaited raises `InterfaceError`; the first completes."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        first = cursor.execute("SELECT 7 AS a")
        with pytest.raises(native_core_mod.InterfaceError, match="cursor is already executing"):
            if second == "execute":
                cursor.execute("SELECT 8")
            else:
                cursor.executemany("SELECT ?", [(8,)])
        assert await first is cursor
        assert await cursor.fetchall() == [(7,)]
        await cursor.execute("SELECT 9")
        assert await cursor.fetchall() == [(9,)]


async def test_duckdb_async_native_cursor_lazy_begin_opens_and_reopens_transactions() -> None:
    """A lazy-begin async cursor opens a transaction before a statement whenever none is active."""
    async with AsyncDuckDBClient(":memory:") as client:
        await client.execute("CREATE TABLE anc_lazy (id INTEGER)")
        cursor = client.cursor(lazy_begin=True)
        in_tx = client.in_transaction
        assert in_tx is False
        await cursor.execute("INSERT INTO anc_lazy VALUES (1)")
        in_tx = client.in_transaction
        assert in_tx is True
        await client.rollback()
        in_tx = client.in_transaction
        assert in_tx is False
        assert await (await client.cursor().execute("SELECT count(*) FROM anc_lazy")).fetchall() == [(0,)]

        await cursor.execute("INSERT INTO anc_lazy VALUES (2)")
        in_tx = client.in_transaction
        assert in_tx is True
        await client.commit()
        in_tx = client.in_transaction
        assert in_tx is False
        await cursor.execute("INSERT INTO anc_lazy VALUES (3)")
        in_tx = client.in_transaction
        assert in_tx is True
        await client.rollback()
        assert await (await client.cursor().execute("SELECT id FROM anc_lazy")).fetchall() == [(2,)]


async def test_duckdb_async_native_cursor_default_cursor_autocommits() -> None:
    """A default async cursor opens no transaction, so its insert survives a later rollback."""
    async with AsyncDuckDBClient(":memory:") as client:
        await client.execute("CREATE TABLE anc_auto (id INTEGER)")
        cursor = client.cursor()
        await cursor.execute("INSERT INTO anc_auto VALUES (1)")
        assert client.in_transaction is False
        await client.begin()
        await client.execute("INSERT INTO anc_auto VALUES (2)")
        await client.rollback()
        assert await (await client.cursor().execute("SELECT id FROM anc_auto")).fetchall() == [(1,)]


def test_duckdb_sync_single_call_select_dicts_empty_and_no_result() -> None:
    """Single-call read methods match cursor output for selects, empty results, and DDL statements."""
    with SyncDuckDBClient(":memory:") as client:
        select_sql = "SELECT 1 AS a, 'x' AS b"
        cursor = client.cursor()
        cursor.execute(select_sql)
        expected_rows = cursor.fetchall()
        assert cursor.description is not None
        expected_names = tuple(col[0] for col in cursor.description)

        rows, names = client.fetch_rows(select_sql)
        assert (rows, names) == (expected_rows, expected_names)

        dicts = client.fetch_dicts("SELECT i AS id, 'v' || CAST(i AS VARCHAR) AS label FROM range(2) t(i) ORDER BY i")
        assert dicts == [{"id": 0, "label": "v0"}, {"id": 1, "label": "v1"}]

        assert client.fetch_dicts("SELECT 1 AS a, 2 AS a") == [{"a": 2}]

        empty_sql = "SELECT 1 AS a WHERE false"
        assert client.fetch_rows(empty_sql) == ([], ("a",))
        assert client.fetch_dicts(empty_sql) == []
        with pytest.raises(NotFoundError):
            client.fetch_value(empty_sql)

        assert client.fetch_rows("CREATE TABLE sc_t1 (id INTEGER)") == ([], ())
        assert client.fetch_dicts("CREATE TABLE sc_t2 (id INTEGER)") == []
        with pytest.raises(NotFoundError):
            client.fetch_value("CREATE TABLE sc_t3 (id INTEGER)")
        assert client.fetch_value("SELECT count(*) FROM sc_t1") == 0
        assert client.fetch_value("SELECT count(*) FROM sc_t2") == 0
        assert client.fetch_value("SELECT count(*) FROM sc_t3") == 0

        assert client.fetch_value("SELECT 42") == 42
        assert client.fetch_value("SELECT NULL") is None


def test_duckdb_sync_single_call_dml_returning_and_no_transaction() -> None:
    """`execute_dml` and `fetch_rows` handle DML, RETURNING clauses, and leave no open transaction."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE sc_dml (id INTEGER)")
        assert client.execute_dml("INSERT INTO sc_dml VALUES (1), (2)") == (2, None)
        assert client.in_transaction is False
        assert client.execute_dml("UPDATE sc_dml SET id = 99 WHERE id = 999") == (0, None)
        assert client.execute_dml("SELECT id FROM sc_dml") == (0, None)

        assert client.fetch_rows("INSERT INTO sc_dml VALUES (9) RETURNING id") == ([(9,)], ("id",))
        assert client.execute_dml("INSERT INTO sc_dml VALUES (10) RETURNING id") == (1, None)
        assert client.in_transaction is False


def test_duckdb_sync_single_call_rich_values_match_cursor() -> None:
    """Rich Python parameter values bound via `fetch_rows` match the cursor output."""
    params = (
        decimal.Decimal("12.34"),
        datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
        datetime.date(2024, 5, 6),
        uuid.UUID("12345678-1234-5678-1234-567812345678"),
        {"k": [1, 2], "n": None},
    )
    insert_sql = "INSERT INTO sc_rich VALUES (?, ?, ?, ?, ?, ?)"
    select_sql = "SELECT d, ts, dt, u, j FROM sc_rich ORDER BY id"
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE sc_rich (id INTEGER, d DECIMAL(10, 2), ts TIMESTAMP, dt DATE, u UUID, j VARCHAR)")
        client.cursor().execute(insert_sql, (1, *params))
        assert client.execute_dml(insert_sql, (2, *params)) == (1, None)
        cursor_rows = client.cursor().execute(select_sql).fetchall()
        rows, names = client.fetch_rows(select_sql)
        assert names == ("d", "ts", "dt", "u", "j")
        assert rows == cursor_rows
        assert rows[0] == rows[1]

        single_rows, _ = client.fetch_rows(
            "SELECT ?::DECIMAL(10, 2), ?::TIMESTAMP, ?::DATE, ?::UUID, ?::VARCHAR",
            params,
        )
        direct_cursor_rows = (
            client.cursor()
            .execute(
                "SELECT ?::DECIMAL(10, 2), ?::TIMESTAMP, ?::DATE, ?::UUID, ?::VARCHAR",
                params,
            )
            .fetchall()
        )
        assert single_rows == direct_cursor_rows


@pytest.mark.parametrize(
    ("sql", "params"),
    [
        ("SELECT ? AS v", (7,)),
        ("SELECT ? AS v", [7]),
        ("SELECT $1 AS v", (7,)),
        ("SELECT $1 AS v", [7]),
        ("SELECT $v AS v", {"v": 7}),
        ("SELECT :v AS v", {"v": 7}),
        ("SELECT $v AS v", MappingProxyType({"v": 7})),
        ("SELECT :v AS v", MappingProxyType({"v": 7})),
    ],
    ids=[
        "qmark_tuple",
        "qmark_list",
        "dollar_pos_tuple",
        "dollar_pos_list",
        "dollar_named_dict",
        "colon_named_dict",
        "dollar_named_proxy",
        "colon_named_proxy",
    ],
)
def test_duckdb_sync_single_call_parameter_styles(sql: str, params: Any) -> None:
    """Positional sequences, dicts, and non-dict mappings match cursor results and bind by name."""
    with SyncDuckDBClient(":memory:") as client:
        cursor_rows = client.cursor().execute(sql, params).fetchall()
        rows, names = client.fetch_rows(sql, params)
        assert rows == cursor_rows == [(7,)]
        assert names == ("v",)


@pytest.mark.parametrize(
    "empty_params",
    [(), [], {}, None],
    ids=["empty_tuple", "empty_list", "empty_dict", "none"],
)
def test_duckdb_sync_single_call_empty_parameters(empty_params: Any) -> None:
    """Empty parameter containers and `None` behave identically to omitting parameters."""
    with SyncDuckDBClient(":memory:") as client:
        client.execute("CREATE TABLE sc_empty (id INTEGER)")
        assert client.fetch_rows("SELECT 1 AS a", empty_params) == client.fetch_rows("SELECT 1 AS a")
        assert client.fetch_dicts("SELECT 1 AS a", empty_params) == client.fetch_dicts("SELECT 1 AS a")
        assert client.fetch_value("SELECT 1 AS a", empty_params) == client.fetch_value("SELECT 1 AS a")
        assert client.execute_dml("INSERT INTO sc_empty VALUES (1)", empty_params) == (1, None)


@pytest.mark.parametrize(
    ("setup_sql", "bad_sql"),
    [
        ("CREATE TABLE sc_pk (id INTEGER PRIMARY KEY); INSERT INTO sc_pk VALUES (1)", "INSERT INTO sc_pk VALUES (1)"),
        (None, "SELEC 1"),
        (None, "SELECT * FROM sc_missing_table"),
    ],
    ids=["duplicate_key", "syntax_error", "missing_table"],
)
def test_duckdb_sync_single_call_error_classes_match_cursor(setup_sql: str | None, bad_sql: str) -> None:
    """Single-call methods raise the same error class and `sqlstate` as the cursor."""
    with SyncDuckDBClient(":memory:") as client:
        if setup_sql is not None:
            for stmt in setup_sql.split(";"):
                client.execute(stmt.strip())

        with pytest.raises(DatabaseError) as cursor_exc:
            client.cursor().execute(bad_sql)

        for call in (
            lambda: client.fetch_rows(bad_sql),
            lambda: client.fetch_dicts(bad_sql),
            lambda: client.fetch_value(bad_sql),
            lambda: client.execute_dml(bad_sql),
        ):
            with pytest.raises(type(cursor_exc.value)) as single_exc:
                call()
            assert single_exc.value.sqlstate == cursor_exc.value.sqlstate


def test_duckdb_sync_single_call_closed_client_matches_cursor() -> None:
    """All four single-call methods on a closed client raise the same error class as the cursor."""
    client = SyncDuckDBClient(":memory:")
    cursor = client.cursor()
    client.close()

    with pytest.raises(DatabaseError) as cursor_exc:
        cursor.execute("SELECT 1")

    for call in (
        lambda: client.fetch_rows("SELECT 1"),
        lambda: client.fetch_dicts("SELECT 1"),
        lambda: client.fetch_value("SELECT 1"),
        lambda: client.execute_dml("SELECT 1"),
    ):
        with pytest.raises(type(cursor_exc.value)):
            call()


async def test_duckdb_async_single_call_results_match_sync() -> None:
    """All four async single-call methods return the same values as the sync client across reads, DDL, DML, and RETURNING."""
    with SyncDuckDBClient(":memory:") as sync_client:
        async with AsyncDuckDBClient(":memory:") as async_client:
            select_sql = "SELECT 1 AS a, 'x' AS b"
            assert await async_client.fetch_rows(select_sql) == sync_client.fetch_rows(select_sql)

            dicts_sql = "SELECT i AS id, 'v' || CAST(i AS VARCHAR) AS label FROM range(2) t(i) ORDER BY i"
            assert await async_client.fetch_dicts(dicts_sql) == sync_client.fetch_dicts(dicts_sql)

            dup_sql = "SELECT 1 AS a, 2 AS a"
            assert await async_client.fetch_dicts(dup_sql) == sync_client.fetch_dicts(dup_sql)

            empty_sql = "SELECT 1 AS a WHERE false"
            assert await async_client.fetch_rows(empty_sql) == sync_client.fetch_rows(empty_sql)
            assert await async_client.fetch_dicts(empty_sql) == sync_client.fetch_dicts(empty_sql)

            assert await async_client.fetch_rows("CREATE TABLE asc_t1 (id INTEGER)") == sync_client.fetch_rows(
                "CREATE TABLE asc_t1 (id INTEGER)"
            )
            assert await async_client.fetch_dicts("CREATE TABLE asc_t2 (id INTEGER)") == sync_client.fetch_dicts(
                "CREATE TABLE asc_t2 (id INTEGER)"
            )
            assert await async_client.fetch_value("SELECT count(*) FROM asc_t1") == 0
            assert await async_client.fetch_value("SELECT count(*) FROM asc_t2") == 0

            assert await async_client.fetch_value("SELECT 42") == sync_client.fetch_value("SELECT 42")
            assert await async_client.fetch_value("SELECT NULL") is sync_client.fetch_value("SELECT NULL") is None

            await async_client.execute("CREATE TABLE asc_dml (id INTEGER)")
            sync_client.execute("CREATE TABLE asc_dml (id INTEGER)")
            assert await async_client.execute_dml("INSERT INTO asc_dml VALUES (1), (2)") == sync_client.execute_dml(
                "INSERT INTO asc_dml VALUES (1), (2)"
            )
            assert async_client.in_transaction is False
            assert await async_client.execute_dml(
                "UPDATE asc_dml SET id = 99 WHERE id = 999"
            ) == sync_client.execute_dml("UPDATE asc_dml SET id = 99 WHERE id = 999")
            assert await async_client.execute_dml("SELECT id FROM asc_dml") == sync_client.execute_dml(
                "SELECT id FROM asc_dml"
            )

            assert await async_client.fetch_rows(
                "INSERT INTO asc_dml VALUES (9) RETURNING id"
            ) == sync_client.fetch_rows("INSERT INTO asc_dml VALUES (9) RETURNING id")
            assert await async_client.execute_dml(
                "INSERT INTO asc_dml VALUES (10) RETURNING id"
            ) == sync_client.execute_dml("INSERT INTO asc_dml VALUES (10) RETURNING id")
            assert async_client.in_transaction is False


async def test_duckdb_async_single_call_one_awaitable() -> None:
    """A single `fetch_rows` call returns one awaitable resolving directly to `(rows, names)`."""
    async with AsyncDuckDBClient(":memory:") as client:
        aw = client.fetch_rows("SELECT 1 AS a")
        assert await aw == ([(1,)], ("a",))


@pytest.mark.parametrize(
    "method",
    ["fetch_rows", "fetch_dicts", "fetch_point_dict", "fetch_point_row", "fetch_value", "execute_dml"],
)
async def test_duckdb_async_single_call_bind_error_raises_at_call(method: str) -> None:
    """Parameter conversion errors raise `InterfaceError` synchronously at the call, before any await."""
    async with AsyncDuckDBClient(":memory:") as client:
        with pytest.raises(InterfaceError):
            getattr(client, method)("SELECT ?", 5)


@pytest.mark.parametrize(
    "method",
    ["fetch_rows", "fetch_dicts", "fetch_point_dict", "fetch_point_row", "fetch_value", "execute_dml"],
)
async def test_duckdb_async_single_call_engine_error_raises_on_await(method: str) -> None:
    """An engine error does not raise when building the awaitable and raises the cursor's error class on await."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        with pytest.raises(DatabaseError) as cursor_exc:
            await cursor.execute("SELEC 1")

        aw = getattr(client, method)("SELEC 1")
        with pytest.raises(type(cursor_exc.value)) as single_exc:
            await aw
        assert single_exc.value.sqlstate == cursor_exc.value.sqlstate


@pytest.mark.parametrize(
    "sql",
    ["SELECT 1 WHERE false", "CREATE TABLE asc_nf (id INTEGER)"],
    ids=["empty_select", "ddl_no_result"],
)
async def test_duckdb_async_single_call_fetch_value_not_found_raises_on_await(sql: str) -> None:
    """`fetch_value` raises `NotFoundError` on await when the statement produces no rows."""
    async with AsyncDuckDBClient(":memory:") as client:
        aw = client.fetch_value(sql)
        with pytest.raises(NotFoundError):
            await aw


@pytest.mark.parametrize(
    ("method", "args", "expected"),
    [
        ("fetchone", (), (0,)),
        ("fetchmany", (2,), [(0,), (1,)]),
        ("fetchall", (), [(0,), (1,), (2,)]),
        ("close", (), None),
    ],
    ids=["fetchone", "fetchmany", "fetchall", "close"],
)
async def test_duckdb_async_cursor_ready_fetch_does_not_iterate_loop(
    method: str,
    args: tuple[Any, ...],
    expected: Any,
) -> None:
    """Awaiting `fetchone`, `fetchmany`, `fetchall`, or `close` completes inline without running queued loop callbacks."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT i FROM range(3) t(i) ORDER BY i")

        loop = asyncio.get_running_loop()
        ran: list[int] = []
        loop.call_soon(ran.append, 1)

        result = await getattr(cursor, method)(*args)
        assert result == expected
        assert ran == []

        await asyncio.sleep(0)
        assert ran == [1]


@pytest.mark.parametrize(
    ("method", "args", "expected"),
    [
        ("fetchone", (), (0,)),
        ("fetchmany", (2,), [(0,), (1,)]),
        ("fetchall", (), [(0,), (1,), (2,)]),
        ("close", (), None),
    ],
    ids=["fetchone", "fetchmany", "fetchall", "close"],
)
async def test_duckdb_async_cursor_ready_awaitable_type_and_reawait(
    method: str,
    args: tuple[Any, ...],
    expected: Any,
) -> None:
    """Cursor fetch and close methods return a local `ReadyAwaitable` that resolves to the same object on repeated awaits."""
    async with AsyncDuckDBClient(":memory:") as client:
        cursor = client.cursor()
        await cursor.execute("SELECT i FROM range(3) t(i) ORDER BY i")

        aw = getattr(cursor, method)(*args)
        assert type(aw).__name__ == "ReadyAwaitable"
        assert not isinstance(aw, native_core_mod.ReadyAwaitable)

        first = await aw
        second = await aw
        assert first == expected
        assert second is first


async def test_duckdb_clients_and_cursors_support_weakref() -> None:
    """Sync and async DuckDB native clients and cursors support `weakref.ref` and `WeakSet`."""
    refs: weakref.WeakSet[Any] = weakref.WeakSet()
    with SyncDuckDBClient(":memory:") as sync_client:
        sync_cursor = sync_client.cursor()
        refs.add(sync_client)
        refs.add(sync_cursor)
        assert weakref.ref(sync_client)() is sync_client
        assert weakref.ref(sync_cursor)() is sync_cursor
        sync_cursor.close()

    async with AsyncDuckDBClient(":memory:") as async_client:
        async_cursor = async_client.cursor()
        refs.add(async_client)
        refs.add(async_cursor)
        assert weakref.ref(async_client)() is async_client
        assert weakref.ref(async_cursor)() is async_cursor
        await async_cursor.close()


def test_arrow_cursor_unified_close_and_release_clears_references() -> None:
    """`ArrowCursor.close()` returns `bool` matching `release()` and clears internal backing references."""
    table = pa.table({"id": [1, 2]})
    sink = pa.BufferOutputStream()
    with pa_ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    ipc_bytes = sink.getvalue().to_pybytes()

    anchor = (ipc_bytes, memoryview(ipc_bytes))
    cursor = ArrowCursor(ipc_bytes, rows=[(1,), (2,)], columns=("id",), shm_anchor=anchor)
    assert cursor.close() is True
    assert cursor.close() is False
    assert cursor.release() is False
    assert cursor._shm_anchor is None
    assert cursor._buffer is None
    assert cursor._rows == []
    assert cursor._native_ipc_cursor is None
    assert cursor._shm_cursor is None


async def test_duckdb_async_cursor_cancelled_execute_clears_result() -> None:
    """Cancelling a cursor statement clears the last result and permits immediate reuse."""
    async with AsyncDuckDBClient(":memory:", max_connections=1) as client:
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS previous")
        task = asyncio.ensure_future(cursor.execute("SELECT max(random() * i) FROM range(100000000000) t(i)"))
        await asyncio.sleep(0.1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cursor.description is None
        await asyncio.wait_for(cursor.execute("SELECT 7 AS n"), 10)
        assert await cursor.fetchall() == [(7,)]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("sql", "expected", "expected_type", "expected_tz"),
    [
        (
            "SELECT TIMESTAMP '2024-05-06 07:08:09.123456' AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09' AS TIMESTAMP_S) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09.123' AS TIMESTAMP_MS) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123000),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('2024-05-06 07:08:09.123456789' AS TIMESTAMP_NS) AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT TIMESTAMPTZ '2024-05-06 07:08:09.123456+00' AS v",
            datetime.datetime(2024, 5, 6, 7, 8, 9, 123456, tzinfo=datetime.UTC),
            datetime.datetime,
            datetime.UTC,
        ),
        (
            "SELECT TIMESTAMP '1969-12-31 23:59:59.123456' AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('1969-12-31 23:59:59' AS TIMESTAMP_S) AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('1969-12-31 23:59:59.500' AS TIMESTAMP_MS) AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000),
            datetime.datetime,
            None,
        ),
        (
            "SELECT CAST('1969-12-31 23:59:59.123456789' AS TIMESTAMP_NS) AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 123456),
            datetime.datetime,
            None,
        ),
        (
            "SELECT TIMESTAMPTZ '1969-12-31 23:59:59.123456+00' AS v",
            datetime.datetime(1969, 12, 31, 23, 59, 59, 123456, tzinfo=datetime.UTC),
            datetime.datetime,
            datetime.UTC,
        ),
        (
            "SELECT '12345678-1234-5678-1234-567812345678'::UUID AS v",
            uuid.UUID("12345678-1234-5678-1234-567812345678"),
            uuid.UUID,
            None,
        ),
    ],
    ids=[
        "timestamp",
        "timestamp_s",
        "timestamp_ms",
        "timestamp_ns",
        "timestamptz",
        "pre_1970_timestamp",
        "pre_1970_timestamp_s",
        "pre_1970_timestamp_ms",
        "pre_1970_timestamp_ns",
        "pre_1970_timestamptz",
        "uuid",
    ],
)
async def test_duckdb_native_timestamp_units_and_uuid_decoding(
    mode: Literal["sync", "async"],
    sql: str,
    expected: datetime.datetime | uuid.UUID,
    expected_type: type[Any],
    expected_tz: datetime.tzinfo | None,
) -> None:
    """TIMESTAMP unit variants, pre-1970 timestamps, TIMESTAMPTZ, and UUID decode to exact Python types."""
    client: Any = SyncDuckDBClient(":memory:") if mode == "sync" else AsyncDuckDBClient(":memory:")
    try:
        cursor = client.cursor()
        try:
            await settle(mode, cursor.execute(sql))
            cursor_rows = await settle(mode, cursor.fetchall())
        finally:
            await settle(mode, cursor.close())
        rows, names = await settle(mode, client.fetch_rows(sql))
        dicts = await settle(mode, client.fetch_dicts(sql))
        scalar = await settle(mode, client.fetch_value(sql))
        assert names == ("v",)
        for val in (cursor_rows[0][0], rows[0][0], dicts[0]["v"], scalar):
            assert isinstance(val, expected_type)
            assert val == expected
            if isinstance(val, datetime.datetime):
                assert val.tzinfo is expected_tz
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_native_null_timestamp_and_uuid_decode_to_none(mode: Literal["sync", "async"]) -> None:
    """NULL values in TIMESTAMP, TIMESTAMPTZ, and UUID columns decode to `None`."""
    sql = "SELECT NULL::TIMESTAMP AS ts, NULL::TIMESTAMPTZ AS tz, NULL::UUID AS u"
    client: Any = SyncDuckDBClient(":memory:") if mode == "sync" else AsyncDuckDBClient(":memory:")
    try:
        cursor = client.cursor()
        try:
            await settle(mode, cursor.execute(sql))
            cursor_rows = await settle(mode, cursor.fetchall())
        finally:
            await settle(mode, cursor.close())
        rows, _ = await settle(mode, client.fetch_rows(sql))
        dicts = await settle(mode, client.fetch_dicts(sql))
        assert cursor_rows == [(None, None, None)]
        assert rows == [(None, None, None)]
        assert dicts == [{"ts": None, "tz": None, "u": None}]
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_point_select_hit_miss_nulls_and_params(mode: Literal["sync", "async"], tmp_path: Any) -> None:
    """Point-select methods handle hits, 0-row misses, NULLs, bound parameters, NUL bytes, and read-only checks."""
    client: Any = SyncDuckDBClient(":memory:") if mode == "sync" else AsyncDuckDBClient(":memory:")
    try:
        await settle(
            mode, client.execute("CREATE TABLE pt_items (id INTEGER PRIMARY KEY, label VARCHAR, note VARCHAR)")
        )
        await settle(mode, client.execute("INSERT INTO pt_items VALUES (1, 'alpha', NULL), (2, 'beta', 'ok')"))

        hit_dict = await settle(
            mode, client.fetch_point_dict("SELECT id, label, note FROM pt_items WHERE id = ?", (1,))
        )
        assert hit_dict == {"id": 1, "label": "alpha", "note": None}

        hit_row, hit_cols = await settle(
            mode, client.fetch_point_row("SELECT id, label, note FROM pt_items WHERE id = :id", {"id": 2})
        )
        assert hit_row == (2, "beta", "ok")
        assert hit_cols == ("id", "label", "note")

        assert await settle(mode, client.fetch_value("SELECT note FROM pt_items WHERE id = ?", (1,))) is None
        assert await settle(mode, client.fetch_value("SELECT label FROM pt_items WHERE id = :id", {"id": 2})) == "beta"

        assert await settle(mode, client.fetch_point_dict("SELECT id FROM pt_items WHERE id = ?", (999,))) is None
        miss_row, miss_cols = await settle(
            mode, client.fetch_point_row("SELECT id, label FROM pt_items WHERE id = ?", (999,))
        )
        assert miss_row is None
        assert miss_cols == ("id", "label")

        with pytest.raises(NotFoundError):
            await settle(mode, client.fetch_value("SELECT id FROM pt_items WHERE id = ?", (999,)))

        assert await settle(mode, client.fetch_point_dict("SELECT NULL AS n")) == {"n": None}
        null_row, null_cols = await settle(mode, client.fetch_point_row("SELECT NULL AS n"))
        assert null_row == (None,)
        assert null_cols == ("n",)
        assert await settle(mode, client.fetch_value("SELECT NULL")) is None

        assert await settle(mode, client.fetch_point_dict("SELECT 1 AS a, 2 AS a")) == {"a": 2}
        for _ in range(3):
            multi_row, multi_cols = await settle(
                mode, client.fetch_point_row("SELECT i AS id FROM range(5) t(i) ORDER BY i")
            )
            assert multi_row == (0,)
            assert multi_cols == ("id",)

        assert await settle(mode, client.fetch_point_dict("CREATE TABLE pt_ddl (id INTEGER)")) is None
        ddl_row, ddl_cols = await settle(mode, client.fetch_point_row("CREATE TABLE pt_ddl2 (id INTEGER)"))
        assert (ddl_row, ddl_cols) == (None, ())
        assert await settle(mode, client.fetch_value("SELECT count(*) FROM pt_ddl")) == 0
        assert await settle(mode, client.fetch_value("SELECT count(*) FROM pt_ddl2")) == 0

        for method in ("fetch_point_dict", "fetch_point_row", "fetch_value"):
            with pytest.raises(InterfaceError):
                await settle(mode, getattr(client, method)("SELECT 1\0"))
    finally:
        await settle(mode, client.close())

    db_path = str(tmp_path / "ro_point.duckdb")
    with SyncDuckDBClient(db_path) as rw_client:
        rw_client.execute("CREATE TABLE ro_items (id INTEGER)")

    ro_client: Any = (
        SyncDuckDBClient(db_path, read_only=True) if mode == "sync" else AsyncDuckDBClient(db_path, read_only=True)
    )
    try:
        for method in ("fetch_point_dict", "fetch_point_row", "fetch_value"):
            with pytest.raises(DatabaseError):
                await settle(mode, getattr(ro_client, method)("INSERT INTO ro_items VALUES (1) RETURNING id"))
    finally:
        await settle(mode, ro_client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_nested_timestamps_preserve_utc_across_fetches(mode: Literal["sync", "async"]) -> None:
    """Mixed naive TIMESTAMP and aware TIMESTAMPTZ children keep exact UTC awareness across cursor and point fetches."""
    client_cls: Any = SyncDuckDBClient if mode == "sync" else AsyncDuckDBClient
    client = client_cls(":memory:")
    sql = """
        SELECT
            id,
            ts_list,
            ts_arr,
            ts_struct,
            ts_map
        FROM nested_ts_cases
        ORDER BY id
    """
    try:
        await settle(
            mode,
            client.execute(
                """
                CREATE TABLE nested_ts_cases (
                    id INTEGER,
                    ts_list TIMESTAMPTZ[],
                    ts_arr TIMESTAMP[2],
                    ts_struct STRUCT(aware TIMESTAMPTZ, naive TIMESTAMP),
                    ts_map MAP(VARCHAR, TIMESTAMPTZ)
                )
                """
            ),
        )
        await settle(
            mode,
            client.execute(
                """
                INSERT INTO nested_ts_cases VALUES
                (1, NULL, NULL, NULL, NULL),
                (
                    2,
                    [TIMESTAMPTZ '1969-12-31 23:59:58.500000+00', NULL, TIMESTAMPTZ '2025-01-02 03:04:05.123456+00'],
                    [TIMESTAMP '2025-01-02 03:04:05.123456', TIMESTAMP '1969-12-31 23:59:58.500000'],
                    {'aware': TIMESTAMPTZ '2025-01-02 03:04:05.123456+00', 'naive': TIMESTAMP '2025-01-02 03:04:05.123456'},
                    MAP {'k': TIMESTAMPTZ '2025-01-02 03:04:05.123456+00'}
                )
                """
            ),
        )

        expected_aware = datetime.datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.UTC)
        expected_pre_epoch_aware = datetime.datetime(1969, 12, 31, 23, 59, 58, 500000, tzinfo=datetime.UTC)
        expected_naive = datetime.datetime(2025, 1, 2, 3, 4, 5, 123456)
        expected_pre_epoch_naive = datetime.datetime(1969, 12, 31, 23, 59, 58, 500000)

        def assert_second_row(row: tuple[Any, ...]) -> None:
            row_id, ts_list, ts_arr, ts_struct, ts_map = row
            assert row_id == 2
            assert ts_list == [expected_pre_epoch_aware, None, expected_aware]
            assert ts_list[0].tzinfo == datetime.UTC
            assert ts_list[2].tzinfo == datetime.UTC
            assert ts_arr == [expected_naive, expected_pre_epoch_naive]
            assert ts_arr[0].tzinfo is None
            assert ts_arr[1].tzinfo is None
            assert ts_struct == {"aware": expected_aware, "naive": expected_naive}
            assert ts_struct["aware"].tzinfo == datetime.UTC
            assert ts_struct["naive"].tzinfo is None
            assert ts_map == {"k": expected_aware}
            assert ts_map["k"].tzinfo == datetime.UTC

        cursor = client.cursor()
        try:
            await settle(mode, cursor.execute(sql))
            first = await settle(mode, cursor.fetchone())
            assert first == (1, None, None, None, None)
            second = await settle(mode, cursor.fetchone())
            assert second is not None
            assert_second_row(second)
            assert await settle(mode, cursor.fetchone()) is None

            await settle(mode, cursor.execute(sql))
            batch = await settle(mode, cursor.fetchmany(2))
            assert batch[0] == (1, None, None, None, None)
            assert_second_row(batch[1])

            await settle(mode, cursor.execute(sql))
            all_rows = await settle(mode, cursor.fetchall())
            assert all_rows[0] == (1, None, None, None, None)
            assert_second_row(all_rows[1])

            await settle(mode, cursor.execute("SELECT ts_struct FROM nested_ts_cases WHERE id < 0"))
            assert await settle(mode, cursor.fetchall()) == []
        finally:
            await settle(mode, cursor.close())

        point_row, _ = await settle(
            mode,
            client.fetch_point_row("SELECT id, ts_list, ts_arr, ts_struct, ts_map FROM nested_ts_cases WHERE id = 2"),
        )
        assert point_row is not None
        assert_second_row(point_row)
    finally:
        await settle(mode, client.close())
