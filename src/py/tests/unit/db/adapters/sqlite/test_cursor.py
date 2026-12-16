"""Unit tests for native SQLite sync and async cursors and single-call client parity."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, NamedTuple

import msgspec
import pytest

import vertebra.db.dbapi as dbapi_pkg
from tests.unit.db._doubles import settle
from vertebra._sqlite import AsyncSQLiteClient, SyncSQLiteClient
from vertebra._vertebra import (
    DatabaseError,
    IntegrityError,
    InterfaceError,
    NotFoundError,
    ProgrammingError,
    ReadyAwaitable,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SyncSQLiteDriver


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(("placeholder", "params"), [("?", (7,)), (":id", {"id": 7})])
async def test_sqlite_driver_wire_and_struct_queries(
    mode: Literal["sync", "async"], placeholder: str, params: tuple[int] | dict[str, int]
) -> None:
    """The driver preserves raw JSON and status codes for both styles of parameter binding."""

    class Document(msgspec.Struct, frozen=True, gc=False):
        json_data: msgspec.Raw

    driver = SyncSQLiteDriver() if mode == "sync" else AsyncSQLiteDriver()
    sql = f"SELECT json_object('id', {placeholder}) AS json_data"
    try:
        response = await settle(mode, driver.fetch_json_bytes(sql, parameters=params, status=202))
        assert response.status == 202
        assert bytes(response.buffer_view()) == b'[{"json_data":{"id":7}}]'
        packed = await settle(mode, driver.fetch_msgpack_bytes(sql, parameters=params, status=203))
        assert packed.status == 203
        assert msgspec.msgpack.decode(packed.buffer_view()) == [{"json_data": {"id": 7}}]
        scalar = await settle(mode, driver.fetch_raw_json_value(sql, parameters=params, status=201))
        assert scalar is not None and scalar.status == 201
        assert bytes(scalar.buffer_view()) == b'{"id":7}'
        docs = await settle(
            mode, driver.fetch_structs(sql, parameters=params, schema_type=Document, json_decode_mode="raw")
        )
        rows, names = await settle(mode, driver.execute_with_description(sql, params, json_decode_mode="raw"))
        assert names == ("json_data",)
        tuples = await settle(mode, driver.execute_tuples(sql, params, json_decode_mode="raw"))
        for raw in (docs[0].json_data, rows[0][0], tuples[0][0]):
            assert isinstance(raw, msgspec.Raw)
            assert bytes(raw) == b'{"id":7}'
        assert await settle(mode, driver.execute_tuples(sql, params)) == [('{"id":7}',)]
    finally:
        await settle(mode, driver.close())


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_closed_projections(mode: Literal["sync", "async"]) -> None:
    """No projection may reopen a closed driver."""
    driver = SyncSQLiteDriver() if mode == "sync" else AsyncSQLiteDriver()
    await settle(mode, driver.close())
    for fetch in (
        driver.fetch_json_bytes,
        driver.fetch_msgpack_bytes,
        driver.fetch_raw_json_value,
        driver.execute_tuples,
    ):
        with pytest.raises(InterfaceError, match="SQLite driver is closed"):
            await settle(mode, fetch("SELECT 1"))
    with pytest.raises(InterfaceError, match="SQLite driver is closed"):
        await settle(mode, driver.fetch_structs("SELECT 1 AS value", None, dict))


def _seeded_cursor_client() -> SyncSQLiteClient:
    """Return an in-memory client holding an empty `items (id, label)` table."""
    client = SyncSQLiteClient(":memory:")
    client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
    return client


def test_sync_cursor_fresh_state() -> None:
    """Report PEP 249 defaults before any statement runs."""
    client = SyncSQLiteClient(":memory:")
    try:
        cursor = client.cursor()
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert cursor.arraysize == 1
    finally:
        client.close()


@pytest.mark.parametrize(
    ("sql", "params", "names", "rows", "rowcount", "lastrowid"),
    [
        pytest.param("SELECT 1 AS a, 'x' AS b", None, ["a", "b"], [(1, "x")], -1, None, id="query"),
        pytest.param("CREATE TABLE other (id INTEGER)", (), None, None, 0, None, id="ddl"),
        pytest.param("INSERT INTO items VALUES (?, ?)", (1, "a"), None, None, 1, 1, id="insert"),
        pytest.param("SELECT :v AS v", {"v": 5}, ["v"], [(5,)], -1, None, id="named_parameters"),
        pytest.param("INSERT INTO items VALUES (?, ?) RETURNING id", (7, "r"), ["id"], [(7,)], 1, 7, id="returning"),
        pytest.param("SELECT id FROM items WHERE 1 = 0", (), ["id"], [], -1, None, id="empty_result"),
    ],
)
def test_sync_cursor_execute_outcome(
    sql: str,
    params: Any,
    names: list[str] | None,
    rows: list[tuple[Any, ...]] | None,
    rowcount: int,
    lastrowid: int | None,
) -> None:
    """Leave the description, rows, changed-row count, and rowid of one statement on the cursor."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        assert cursor.execute(sql, params) is cursor
        description = cursor.description
        if names is None:
            assert description is None
            assert cursor.fetchone() is None
        else:
            assert description is not None
            assert [entry[0] for entry in description] == names
            assert all(entry[1:] == (None,) * 6 for entry in description)
            assert cursor.description is description
            assert cursor.fetchall() == rows
        assert cursor.rowcount == rowcount
        assert cursor.lastrowid == lastrowid
    finally:
        client.close()


def test_sync_cursor_fetch_walk_and_sizes() -> None:
    """Walk a result set with every fetch method and enforce `arraysize` and size limits."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        assert cursor.executemany("INSERT INTO items VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")]) is cursor
        assert cursor.rowcount == 3
        assert cursor.description is None
        assert cursor.executemany("INSERT INTO items VALUES (?, ?)", []).rowcount == 0
        assert cursor.description is None

        cursor.execute("SELECT id FROM items ORDER BY id")
        assert cursor.fetchone() == (1,)
        assert cursor.fetchmany(1) == [(2,)]
        assert cursor.fetchall() == [(3,)]
        assert cursor.fetchone() is None
        assert cursor.fetchall() == []

        cursor.execute("SELECT id FROM items ORDER BY id")
        cursor.arraysize = 2
        assert cursor.fetchmany() == [(1,), (2,)]
        for invalid in (0, -1):
            with pytest.raises(ProgrammingError, match="arraysize must be at least 1"):
                cursor.arraysize = invalid
            assert cursor.arraysize == 2
        assert cursor.fetchmany(0) == []
        with pytest.raises(ProgrammingError, match="fetchmany size must not be negative"):
            cursor.fetchmany(-1)
        assert cursor.fetchmany(5) == [(3,)]

        cursor.execute("SELECT id FROM items ORDER BY id")
        cursor.execute("SELECT label FROM items WHERE id = ?", (2,))
        assert cursor.fetchall() == [("b",)]
    finally:
        client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_cursor_lazy_begin_opens_transactions(mode: Literal["sync", "async"]) -> None:
    """Open a transaction before each statement when none is active, and only when asked."""
    client: Any = _seeded_cursor_client() if mode == "sync" else await _seeded_async_cursor_client()
    try:
        lazy = client.cursor(lazy_begin=True)
        await settle(mode, lazy.execute("INSERT INTO items VALUES (?, ?)", (1, "a")))
        in_tx_first = client.in_transaction
        assert in_tx_first is True
        await settle(mode, client.rollback())
        check = await settle(mode, client.cursor().execute("SELECT count(*) FROM items"))
        assert await settle(mode, check.fetchall()) == [(0,)]

        await settle(mode, lazy.execute("INSERT INTO items VALUES (?, ?)", (1, "a")))
        await settle(mode, client.commit())
        await settle(mode, lazy.executemany("INSERT INTO items VALUES (?, ?)", [(2, "b")]))
        in_tx_second = client.in_transaction
        assert in_tx_second is True
        await settle(mode, client.rollback())
        check_id = await settle(mode, client.cursor().execute("SELECT id FROM items"))
        assert await settle(mode, check_id.fetchall()) == [(1,)]

        await settle(mode, lazy.executemany("INSERT INTO items VALUES (?, ?)", []))
        in_tx_empty = client.in_transaction
        assert in_tx_empty is False

        default = client.cursor()
        await settle(mode, default.execute("INSERT INTO items VALUES (?, ?)", (3, "c")))
        assert client.in_transaction is False
        after_default = await settle(mode, default.execute("SELECT id FROM items ORDER BY id"))
        assert await settle(mode, after_default.fetchall()) == [(1,), (3,)]
    finally:
        await settle(mode, client.close())


def test_sync_cursor_serializes_two_threads() -> None:
    """Run concurrent `execute` calls on one cursor one after the other."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        barrier = threading.Barrier(2)

        def insert(row_id: int) -> object:
            barrier.wait(timeout=10)
            return cursor.execute("INSERT INTO items VALUES (?, ?)", (row_id, "t"))

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(insert, (1, 2)))
        assert results == [cursor, cursor]
        assert cursor.rowcount == 1
        assert cursor.lastrowid in {1, 2}
        assert cursor.description is None
        assert cursor.execute("SELECT id FROM items ORDER BY id").fetchall() == [(1,), (2,)]
    finally:
        client.close()


@pytest.mark.parametrize(
    ("method", "sql", "params", "error"),
    [
        pytest.param("execute", "SELEC 1", (), ProgrammingError, id="syntax"),
        pytest.param("execute", "SELECT ?", (object(),), InterfaceError, id="unsupported_bind"),
        pytest.param("execute", "INSERT INTO items VALUES (?, ?)", (1, "dup"), IntegrityError, id="constraint"),
        pytest.param(
            "executemany",
            "INSERT INTO items VALUES (?, ?)",
            [(2, "b"), (2, "dup")],
            IntegrityError,
            id="executemany_constraint",
        ),
        pytest.param(
            "executemany", "INSERT INTO items VALUES (?, ?)", [(object(), "x")], InterfaceError, id="many_bind"
        ),
    ],
)
@pytest.mark.parametrize(
    "prior",
    [
        pytest.param(("SELECT id FROM items", ()), id="after_query"),
        pytest.param(("INSERT INTO items VALUES (?, ?)", (9, "prior")), id="after_insert"),
    ],
)
def test_sync_cursor_failed_statement_clears_result(
    method: str, sql: str, params: Any, error: type[Exception], prior: tuple[str, Any]
) -> None:
    """Raise the classified error and clear the previous result when a statement fails."""
    client = _seeded_cursor_client()
    try:
        client.execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
        cursor = client.cursor()
        cursor.execute(*prior)
        with pytest.raises(error) as exc_info:
            getattr(cursor, method)(sql, params)
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert cursor.fetchall() == []
        if error is IntegrityError:
            assert error is dbapi_pkg.IntegrityError
            assert isinstance(exc_info.value, DatabaseError)
            assert exc_info.value.sqlstate
    finally:
        client.close()


@pytest.mark.parametrize(("fetch", "expected"), [("fetchone", None), ("fetchmany", []), ("fetchall", [])])
@pytest.mark.parametrize("after_dml", [False, True], ids=["before_execute", "after_dml"])
def test_sync_cursor_fetch_without_result_set(fetch: str, expected: Any, after_dml: bool) -> None:
    """Return empty results before any statement and after a statement with no result set."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        if after_dml:
            cursor.execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
        assert getattr(cursor, fetch)() == expected
    finally:
        client.close()


@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("execute", ("SELECT 1",)),
        ("executemany", ("INSERT INTO items VALUES (?, ?)", [(1, "a")])),
        ("fetchone", ()),
        ("fetchmany", ()),
        ("fetchall", ()),
    ],
)
def test_sync_cursor_closed_rejects_calls(method: str, args: tuple[Any, ...]) -> None:
    """Close silently twice and reject every later call with `InterfaceError`."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        cursor.execute("SELECT 1 AS a")
        cursor.close()
        cursor.close()
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(InterfaceError, match="cursor is closed"):
            getattr(cursor, method)(*args)
        assert client.cursor().execute("SELECT count(*) FROM items").fetchall() == [(0,)]
    finally:
        client.close()


async def _seeded_async_cursor_client(path: str = ":memory:") -> AsyncSQLiteClient:
    """Return an async client holding an empty `items (id, label)` table."""
    client = AsyncSQLiteClient(path)
    await client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
    return client


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("sql", "params", "names", "rows", "rowcount", "lastrowid"),
    [
        pytest.param("SELECT 1 AS a", None, ["a"], [(1,)], -1, None, id="query"),
        pytest.param("INSERT INTO items VALUES (?, ?)", (1, "a"), None, None, 1, 1, id="insert"),
        pytest.param("SELECT :v AS v", {"v": 5}, ["v"], [(5,)], -1, None, id="named_parameters"),
        pytest.param("SELECT id FROM items WHERE 1 = 0", (), ["id"], [], -1, None, id="empty_result"),
    ],
)
async def test_async_cursor_execute_outcome(
    sql: str,
    params: Any,
    names: list[str] | None,
    rows: list[tuple[Any, ...]] | None,
    rowcount: int,
    lastrowid: int | None,
) -> None:
    """Resolve `execute` to the cursor and leave one statement outcome on it."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        initial_desc = cursor.description
        assert initial_desc is None
        assert (cursor.rowcount, cursor.lastrowid, cursor.arraysize) == (-1, None, 1)
        assert await cursor.execute(sql, params) is cursor
        description = cursor.description
        if names is None:
            assert description is None
            assert await cursor.fetchone() is None
        else:
            assert description is not None
            assert [entry[0] for entry in description] == names
            assert all(entry[1:] == (None,) * 6 for entry in description)
            assert cursor.description is description
            assert await cursor.fetchall() == rows
        assert cursor.rowcount == rowcount
        assert cursor.lastrowid == lastrowid
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_cursor_fetch_walk_and_sizes() -> None:
    """Walk one buffered result through every awaitable fetch method and size rule."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        rows = [(1, "a"), (2, "b"), (3, "c")]
        assert await cursor.executemany("INSERT INTO items VALUES (?, ?)", rows) is cursor
        assert cursor.rowcount == 3
        assert cursor.description is None
        assert (await cursor.executemany("INSERT INTO items VALUES (?, ?)", [])).rowcount == 0

        await cursor.execute("SELECT id FROM items ORDER BY id")
        assert await cursor.fetchone() == (1,)
        assert await cursor.fetchmany(1) == [(2,)]
        assert await cursor.fetchall() == [(3,)]
        assert await cursor.fetchone() is None
        assert await cursor.fetchall() == []

        await cursor.execute("SELECT id FROM items ORDER BY id")
        cursor.arraysize = 2
        assert await cursor.fetchmany() == [(1,), (2,)]
        for invalid in (0, -1):
            with pytest.raises(ProgrammingError, match="arraysize"):
                cursor.arraysize = invalid
            assert cursor.arraysize == 2
        with pytest.raises(ProgrammingError, match="negative"):
            cursor.fetchmany(-1)
        assert await cursor.fetchmany(0) == []
        assert await cursor.fetchmany(5) == [(3,)]
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "args"),
    [
        ("execute", ("SELECT 1",)),
        ("executemany", ("INSERT INTO items VALUES (?, ?)", [(1, "a")])),
        ("fetchone", ()),
        ("fetchmany", ()),
        ("fetchall", ()),
    ],
)
async def test_async_cursor_state_errors_raise_at_the_call(method: str, args: tuple[Any, ...]) -> None:
    """Raise state errors from the method call itself, before any awaitable exists."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        if method.startswith("fetch"):
            expected: Any = None if method == "fetchone" else []
            assert await getattr(cursor, method)(*args) == expected
        await cursor.execute("SELECT 1 AS a")
        await cursor.close()
        await cursor.close()
        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(InterfaceError, match="cursor is closed"):
            getattr(cursor, method)(*args)
        assert await (await client.cursor().execute("SELECT count(*) FROM items")).fetchall() == [(0,)]
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method", "sql", "params", "error", "at_call"),
    [
        pytest.param("execute", "SELEC 1", (), ProgrammingError, False, id="syntax"),
        pytest.param("execute", "SELECT ?", (object(),), InterfaceError, True, id="unsupported_bind"),
        pytest.param("execute", "INSERT INTO items VALUES (?, ?)", (1, "dup"), IntegrityError, False, id="constraint"),
        pytest.param(
            "executemany",
            "INSERT INTO items VALUES (?, ?)",
            [(2, "b"), (2, "dup")],
            IntegrityError,
            False,
            id="executemany_constraint",
        ),
        pytest.param(
            "executemany", "INSERT INTO items VALUES (?, ?)", [(object(), "x")], InterfaceError, True, id="many_bind"
        ),
    ],
)
async def test_async_cursor_failed_statement_clears_result(
    method: str, sql: str, params: Any, error: type[Exception], at_call: bool
) -> None:
    """Raise bind errors at the call and engine errors at the await, clearing the prior result."""
    client = await _seeded_async_cursor_client()
    try:
        await client.execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
        cursor = client.cursor()
        await cursor.execute("SELECT id FROM items")
        select_desc = cursor.description
        assert select_desc is not None
        if at_call:
            with pytest.raises(error):
                getattr(cursor, method)(sql, params)
        else:
            awaitable = getattr(cursor, method)(sql, params)
            with pytest.raises(error) as exc_info:
                await awaitable
            if error is IntegrityError:
                assert getattr(exc_info.value, "sqlstate", None)
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.lastrowid is None
        assert await cursor.fetchall() == []
        assert await (await cursor.execute("SELECT 2 AS b")).fetchall() == [(2,)]
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_cursor_rejects_execute_in_flight() -> None:
    """Reject a second statement while one is in flight and leave the first untouched."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        first = cursor.execute("SELECT 1 AS a")
        for method, args in (("execute", ("SELECT 2 AS b",)), ("executemany", ("SELECT ?", [(1,)]))):
            with pytest.raises(InterfaceError, match="cursor is already executing"):
                getattr(cursor, method)(*args)
        assert await first is cursor
        assert await cursor.fetchall() == [(1,)]
        assert await (await cursor.execute("SELECT 2 AS b")).fetchall() == [(2,)]
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_cursor_cancelled_execute_clears_result_and_releases_cursor() -> None:
    """Clear the prior result when an awaited statement is cancelled and accept a later statement."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        await cursor.execute("SELECT 1 AS a")
        endless = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"
        started = asyncio.Event()

        async def _run_endless() -> Any:
            started.set()
            return await cursor.execute(endless)

        task = asyncio.create_task(_run_endless())
        await asyncio.wait_for(started.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cursor.description is None
        assert cursor.rowcount == -1

        await asyncio.wait_for(cursor.execute("SELECT 2 AS b"), 5)
        assert await cursor.fetchall() == [(2,)]
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_cursor_shares_pool_with_sync_cursor(tmp_path: Path) -> None:
    """Read through a sync cursor a row that the async cursor inserted on the same pool."""
    client = await _seeded_async_cursor_client(str(tmp_path / "shared.db"))
    try:
        await client.cursor().execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
        sync_cursor = client.to_sync().cursor()
        assert sync_cursor.execute("SELECT id, label FROM items").fetchall() == [(1, "a")]
    finally:
        await client.close()


class _ParamPair(NamedTuple):
    first: int
    second: int


@pytest.mark.parametrize(
    ("sql", "params", "expected"),
    [
        pytest.param("SELECT ?, ?", (1, "a"), [(1, "a")], id="tuple"),
        pytest.param("SELECT ?, ?", [1, "a"], [(1, "a")], id="list"),
        pytest.param("SELECT :v", {"v": 5}, [(5,)], id="dict"),
        pytest.param("SELECT 1", (), [(1,)], id="empty_tuple"),
        pytest.param("SELECT 1", [], [(1,)], id="empty_list"),
        pytest.param("SELECT 1", {}, [(1,)], id="empty_dict"),
        pytest.param("SELECT 1", None, [(1,)], id="none"),
        pytest.param("SELECT ?, ?", _ParamPair(1, 2), [(1, 2)], id="named_tuple"),
        pytest.param("SELECT :v", MappingProxyType({"v": 5}), [(5,)], id="mapping_proxy"),
    ],
)
def test_sync_cursor_bind_fast_path_and_fallbacks(
    sql: str,
    params: Any,
    expected: list[tuple[Any, ...]],
) -> None:
    """Bind exact containers, empty containers, subclasses, and non-dict mappings on sync cursor."""
    client = SyncSQLiteClient(":memory:")
    try:
        cursor = client.cursor()
        assert cursor.execute(sql, params).fetchall() == expected
    finally:
        client.close()


def test_sync_cursor_rejects_generator_params_and_clears_result() -> None:
    """Reject generator parameters with InterfaceError and clear the prior cursor result."""
    client = SyncSQLiteClient(":memory:")
    try:
        cursor = client.cursor()
        cursor.execute("SELECT 1 AS a")
        select_desc = cursor.description
        assert select_desc is not None
        bad_params: Any = (x for x in [1])
        with pytest.raises(InterfaceError, match="parameters must be a sequence or mapping"):
            cursor.execute("SELECT ?", bad_params)
        assert cursor.description is None
        assert cursor.rowcount == -1
        assert cursor.fetchone() is None
    finally:
        client.close()


def test_sync_cursor_reuses_same_sql_string() -> None:
    """Execute the same borrowed SQL string object repeatedly with varying parameters."""
    client = SyncSQLiteClient(":memory:")
    try:
        cursor = client.cursor()
        sql = "SELECT ?"
        for i in range(100):
            assert cursor.execute(sql, (i,)).fetchall() == [(i,)]
    finally:
        client.close()


def _seeded_single_call_client() -> SyncSQLiteClient:
    """Return an in-memory client seeded with two rows in `items (id, label)`."""
    client = _seeded_cursor_client()
    client.execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
    client.execute("INSERT INTO items VALUES (?, ?)", (2, "b"))
    return client


def test_sync_single_call_select_and_dicts_match_cursor() -> None:
    """Return rows, column names, and dicts matching the cursor on an equally seeded client."""
    client = _seeded_single_call_client()
    peer = _seeded_single_call_client()
    try:
        sql = "SELECT id, label FROM items ORDER BY id"
        rows, names = client.fetch_rows(sql)
        cursor = peer.cursor()
        cursor.execute(sql)
        cursor_rows = cursor.fetchall()
        assert cursor.description is not None
        cursor_names = tuple(entry[0] for entry in cursor.description)

        assert (rows, names) == (cursor_rows, cursor_names)
        assert isinstance(rows, list)
        assert all(isinstance(row, tuple) for row in rows)
        assert isinstance(names, tuple)
        assert all(isinstance(name, str) for name in names)
        assert client.fetch_dicts(sql) == [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}]
    finally:
        peer.close()
        client.close()


def test_sync_single_call_empty_result_and_no_result_set() -> None:
    """Handle empty result sets, statements with no result set, values, and duplicate names."""
    client = _seeded_single_call_client()
    try:
        empty_sql = "SELECT id, label FROM items WHERE 1 = 0"
        assert client.fetch_rows(empty_sql) == ([], ("id", "label"))
        assert client.fetch_dicts(empty_sql) == []
        with pytest.raises(NotFoundError):
            client.fetch_value(empty_sql)

        assert client.fetch_rows("CREATE TABLE other_rows (x INTEGER)") == ([], ())
        assert client.fetch_dicts("CREATE TABLE other_dicts (x INTEGER)") == []
        with pytest.raises(NotFoundError):
            client.fetch_value("CREATE TABLE other_value (x INTEGER)")
        assert (
            client.fetch_value("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name LIKE 'other_%'") == 3
        )

        assert client.fetch_value("SELECT count(*) FROM items") == 2
        assert client.fetch_value("SELECT NULL") is None
        assert client.fetch_dicts("SELECT 1 AS a, 2 AS a") == [{"a": 2}]
    finally:
        client.close()


def test_sync_single_call_dml_and_returning() -> None:
    """Report affected rows and rowids across DML, RETURNING, and read statements."""
    client = _seeded_single_call_client()
    try:
        assert client.execute_dml("INSERT INTO items (label) VALUES (?)", ("c",)) == (1, 3)
        assert client.execute_dml("UPDATE items SET label = ? WHERE id <= ?", ("z", 2)) == (2, None)
        assert client.execute_dml("UPDATE items SET label = ? WHERE id = ?", ("miss", 999)) == (0, None)
        assert client.execute_dml("SELECT id FROM items") == (0, None)

        rows, names = client.fetch_rows("INSERT INTO items (label) VALUES (?) RETURNING id", ("d",))
        assert rows == [(4,)]
        assert names == ("id",)
        assert client.fetch_dicts("INSERT INTO items (label) VALUES (?) RETURNING id", ("e",)) == [{"id": 5}]
        assert client.execute_dml("INSERT INTO items (label) VALUES (?) RETURNING id", ("f",)) == (1, 6)
    finally:
        client.close()


def test_sync_last_statement_rowid_lifecycle_and_isolation() -> None:
    """Track only single-call statements in `last_statement_rowid` and preserve it across failures and cursor calls."""
    client = _seeded_cursor_client()
    try:
        initial_rowid = client.last_statement_rowid
        assert initial_rowid is None
        async_view = client.to_async()
        sync_view = async_view.to_sync()
        assert sync_view.last_statement_rowid is None

        changes, first_rowid = client.execute_dml("INSERT INTO items (label) VALUES (?)", ("first",))
        assert changes == 1
        assert first_rowid == 1
        rowid_after_first = client.last_statement_rowid
        assert rowid_after_first == first_rowid

        assert client.fetch_rows("SELECT id FROM items") == ([(1,)], ("id",))
        rowid_after_select = client.last_statement_rowid
        assert rowid_after_select is None

        rows, names = client.fetch_rows("INSERT INTO items (label) VALUES (?) RETURNING id", ("second",))
        assert rows == [(2,)]
        assert names == ("id",)
        assert client.last_statement_rowid == 2

        with pytest.raises(ProgrammingError):
            client.fetch_rows("SELEC 1")
        assert client.last_statement_rowid == 2

        with pytest.raises(InterfaceError):
            client.execute_dml("INSERT INTO items (label) VALUES (?)", (object(),))
        assert client.last_statement_rowid == 2

        cursor = client.cursor()
        cursor.execute("INSERT INTO items (label) VALUES (?)", ("via_cursor",))
        assert cursor.lastrowid == 3
        assert client.last_statement_rowid == 2

        client.execute("INSERT INTO items (label) VALUES (?)", ("via_execute",))
        client.execute_many("INSERT INTO items (label) VALUES (?)", [("via_many",)])
        client.execute_pipeline([(False, "INSERT INTO items (label) VALUES (?)", ("via_pipe",))])
        assert client.last_statement_rowid == 2
    finally:
        client.close()


@pytest.mark.parametrize(
    ("select_sql", "dml_sql", "params"),
    [
        pytest.param(
            "SELECT id, label FROM items WHERE id = ?", "UPDATE items SET label = 'u' WHERE id = ?", (1,), id="tuple"
        ),
        pytest.param(
            "SELECT id, label FROM items WHERE id = ?", "UPDATE items SET label = 'u' WHERE id = ?", [1], id="list"
        ),
        pytest.param(
            "SELECT id, label FROM items WHERE id = :v",
            "UPDATE items SET label = 'u' WHERE id = :v",
            {"v": 1},
            id="dict",
        ),
        pytest.param(
            "SELECT id, label FROM items WHERE id = 1",
            "UPDATE items SET label = 'u' WHERE id = 1",
            (),
            id="empty_tuple",
        ),
        pytest.param(
            "SELECT id, label FROM items WHERE id = 1", "UPDATE items SET label = 'u' WHERE id = 1", None, id="none"
        ),
    ],
)
def test_sync_single_call_parameters_match_cursor(
    select_sql: str,
    dml_sql: str,
    params: Any,
) -> None:
    """Bind tuple, list, dict, empty tuple, and None parameters identically to the cursor across all four methods."""
    client = _seeded_single_call_client()
    peer = _seeded_single_call_client()
    try:
        cursor = peer.cursor()
        cursor.execute(select_sql, params)
        cursor_rows = cursor.fetchall()
        assert cursor.description is not None
        cursor_names = tuple(entry[0] for entry in cursor.description)
        cursor_dicts = [dict(zip(cursor_names, row, strict=True)) for row in cursor_rows]

        assert client.fetch_rows(select_sql, params) == (cursor_rows, cursor_names)
        assert client.fetch_dicts(select_sql, params) == cursor_dicts
        assert client.fetch_value(select_sql, params) == cursor_rows[0][0]

        cursor.execute(dml_sql, params)
        assert client.execute_dml(dml_sql, params) == (cursor.rowcount, cursor.lastrowid)
    finally:
        peer.close()
        client.close()


@pytest.mark.parametrize("method_name", ["fetch_rows", "fetch_dicts", "fetch_value", "execute_dml"])
@pytest.mark.parametrize(
    ("sql", "params", "expected_error", "expect_sqlstate"),
    [
        pytest.param("INSERT INTO items VALUES (?, ?)", (1, "dup"), IntegrityError, True, id="duplicate_key"),
        pytest.param("SELEC 1", (), ProgrammingError, False, id="syntax"),
        pytest.param("SELECT ?", (object(),), InterfaceError, False, id="unsupported_bind"),
    ],
)
def test_sync_single_call_error_classes_match_cursor(
    method_name: str,
    sql: str,
    params: Any,
    expected_error: type[DatabaseError],
    expect_sqlstate: bool,
) -> None:
    """Raise the same exception class and SQLSTATE metadata as the cursor across all four methods."""
    client = _seeded_single_call_client()
    peer = _seeded_single_call_client()
    try:
        with pytest.raises(expected_error) as cursor_exc:
            peer.cursor().execute(sql, params)
        with pytest.raises(expected_error) as single_exc:
            getattr(client, method_name)(sql, params)

        assert type(single_exc.value) is type(cursor_exc.value)
        if expect_sqlstate:
            assert getattr(single_exc.value, "sqlstate", None) is not None
            assert getattr(single_exc.value, "sqlstate", None) == getattr(cursor_exc.value, "sqlstate", None)
    finally:
        peer.close()
        client.close()


@pytest.mark.parametrize("method_name", ["fetch_rows", "fetch_dicts", "fetch_value", "execute_dml"])
def test_sync_single_call_closed_client_matches_cursor(method_name: str) -> None:
    """Raise the same closed-client exception class as `cursor().execute` on every single-call method."""
    client = _seeded_cursor_client()
    client.close()
    with pytest.raises(InterfaceError) as cursor_exc:
        client.cursor().execute("SELECT 1")
    with pytest.raises(InterfaceError) as single_exc:
        getattr(client, method_name)("SELECT 1")
    assert type(single_exc.value) is type(cursor_exc.value)


def test_sync_single_call_dml_opens_no_transaction(tmp_path: Path) -> None:
    """Commit `execute_dml` immediately without opening an explicit transaction."""
    db_path = str(tmp_path / "single_call_autocommit.db")
    client = SyncSQLiteClient(db_path)
    observer = SyncSQLiteClient(db_path)
    try:
        client.execute_dml("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        assert client.execute_dml("INSERT INTO items VALUES (?, ?)", (1, "visible")) == (1, 1)
        assert client.in_transaction is False
        assert observer.fetch_rows("SELECT id, label FROM items") == ([(1, "visible")], ("id", "label"))
    finally:
        observer.close()
        client.close()


async def _seeded_async_single_call_client() -> AsyncSQLiteClient:
    """Return an async in-memory client seeded with two rows in `items (id, label)`."""
    client = await _seeded_async_cursor_client()
    await client.execute("INSERT INTO items VALUES (?, ?)", (1, "a"))
    await client.execute("INSERT INTO items VALUES (?, ?)", (2, "b"))
    return client


@pytest.mark.anyio
async def test_async_single_call_results_equal_sync() -> None:
    """Return results identical to SyncSQLiteClient across all single-call queries and DML shapes."""
    async_client = await _seeded_async_single_call_client()
    sync_client = _seeded_single_call_client()
    try:
        select_sql = "SELECT id, label FROM items ORDER BY id"
        assert await async_client.fetch_rows(select_sql) == sync_client.fetch_rows(select_sql)
        assert await async_client.fetch_dicts(select_sql) == sync_client.fetch_dicts(select_sql)
        assert await async_client.fetch_dicts("SELECT 1 AS a, 2 AS a") == sync_client.fetch_dicts(
            "SELECT 1 AS a, 2 AS a"
        )

        empty_sql = "SELECT id, label FROM items WHERE 1 = 0"
        assert await async_client.fetch_rows(empty_sql) == sync_client.fetch_rows(empty_sql)
        assert await async_client.fetch_dicts(empty_sql) == sync_client.fetch_dicts(empty_sql)
        with pytest.raises(NotFoundError):
            await async_client.fetch_value(empty_sql)

        assert await async_client.fetch_rows("CREATE TABLE other_rows (x INTEGER)") == sync_client.fetch_rows(
            "CREATE TABLE other_rows (x INTEGER)"
        )
        assert await async_client.fetch_dicts("CREATE TABLE other_dicts (x INTEGER)") == sync_client.fetch_dicts(
            "CREATE TABLE other_dicts (x INTEGER)"
        )
        with pytest.raises(NotFoundError):
            await async_client.fetch_value("CREATE TABLE other_value (x INTEGER)")
        with pytest.raises(NotFoundError):
            sync_client.fetch_value("CREATE TABLE other_value (x INTEGER)")
        ddl_check = "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name LIKE 'other_%'"
        assert await async_client.fetch_value(ddl_check) == sync_client.fetch_value(ddl_check) == 3

        assert await async_client.fetch_value("SELECT count(*) FROM items") == sync_client.fetch_value(
            "SELECT count(*) FROM items"
        )
        assert await async_client.fetch_value("SELECT NULL") is None
        assert sync_client.fetch_value("SELECT NULL") is None

        assert await async_client.execute_dml(
            "INSERT INTO items (label) VALUES (?)", ("c",)
        ) == sync_client.execute_dml("INSERT INTO items (label) VALUES (?)", ("c",))
        assert await async_client.execute_dml(
            "UPDATE items SET label = ? WHERE id <= ?", ("z", 2)
        ) == sync_client.execute_dml("UPDATE items SET label = ? WHERE id <= ?", ("z", 2))
        assert await async_client.execute_dml(
            "UPDATE items SET label = ? WHERE id = ?", ("miss", 999)
        ) == sync_client.execute_dml("UPDATE items SET label = ? WHERE id = ?", ("miss", 999))
        assert await async_client.execute_dml("SELECT id FROM items") == sync_client.execute_dml("SELECT id FROM items")

        ret_sql = "INSERT INTO items (label) VALUES (?) RETURNING id"
        assert await async_client.fetch_rows(ret_sql, ("d",)) == sync_client.fetch_rows(ret_sql, ("d",))
        assert await async_client.fetch_dicts(ret_sql, ("e",)) == sync_client.fetch_dicts(ret_sql, ("e",))
        assert await async_client.execute_dml(ret_sql, ("f",)) == sync_client.execute_dml(ret_sql, ("f",))
    finally:
        sync_client.close()
        await async_client.close()


@pytest.mark.anyio
async def test_async_single_call_one_awaitable() -> None:
    """Return one awaitable from fetch_rows whose awaited value matches the expected rows and names."""
    client = AsyncSQLiteClient(":memory:")
    try:
        aw = client.fetch_rows("SELECT 1 AS a")
        assert await aw == ([(1,)], ("a",))
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("method_name", ["fetch_rows", "fetch_dicts", "fetch_value", "execute_dml"])
async def test_async_single_call_error_timing(method_name: str) -> None:
    """Raise bind errors at the call and engine or NotFound errors on await."""
    client = await _seeded_async_single_call_client()
    try:
        with pytest.raises(InterfaceError):
            getattr(client, method_name)("SELECT ?", (object(),))

        syntax_aw = getattr(client, method_name)("SELEC 1")
        with pytest.raises(ProgrammingError):
            await syntax_aw

        constraint_aw = getattr(client, method_name)("INSERT INTO items VALUES (?, ?)", (1, "dup"))
        with pytest.raises(IntegrityError):
            await constraint_aw

        if method_name == "fetch_value":
            missing_aw = client.fetch_value("SELECT 1 WHERE 0")
            with pytest.raises(NotFoundError):
                await missing_aw
    finally:
        await client.close()


@pytest.mark.anyio
async def test_async_last_statement_rowid_lifecycle_and_isolation() -> None:
    """Update last_statement_rowid on completion, isolate it from sync/cursor calls, and preserve on failure."""
    client = await _seeded_async_cursor_client()
    try:
        initial_rowid = client.last_statement_rowid
        assert initial_rowid is None

        sync_peer = _seeded_cursor_client()
        try:
            sync_peer.execute_dml("INSERT INTO items (label) VALUES (?)", ("from_sync",))
            assert sync_peer.last_statement_rowid == 1
            async_view = sync_peer.to_async()
            assert async_view.last_statement_rowid is None
        finally:
            sync_peer.close()

        changes, first_rowid = await client.execute_dml("INSERT INTO items (label) VALUES (?)", ("first",))
        assert changes == 1
        assert first_rowid == 1
        rowid_after_first = client.last_statement_rowid
        assert rowid_after_first == first_rowid

        assert await client.fetch_rows("SELECT id FROM items") == ([(1,)], ("id",))
        rowid_after_select = client.last_statement_rowid
        assert rowid_after_select is None

        rows, names = await client.fetch_rows("INSERT INTO items (label) VALUES (?) RETURNING id", ("second",))
        assert rows == [(2,)]
        assert names == ("id",)
        assert client.last_statement_rowid == 2

        with pytest.raises(ProgrammingError):
            await client.fetch_rows("SELEC 1")
        assert client.last_statement_rowid == 2

        with pytest.raises(InterfaceError):
            client.execute_dml("INSERT INTO items (label) VALUES (?)", (object(),))
        assert client.last_statement_rowid == 2

        cursor = client.cursor()
        await cursor.execute("INSERT INTO items (label) VALUES (?)", ("via_cursor",))
        assert cursor.lastrowid == 3
        assert client.last_statement_rowid == 2

        await client.execute("INSERT INTO items (label) VALUES (?)", ("via_execute",))
        assert client.last_statement_rowid == 2
    finally:
        await client.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("method_name", "expected"),
    [
        pytest.param("fetchall", [(1,), (2,)], id="fetchall"),
        pytest.param("fetchone", (1,), id="fetchone"),
        pytest.param("fetchmany", [(1,)], id="fetchmany"),
        pytest.param("close", None, id="close"),
    ],
)
async def test_async_cursor_ready_awaitable_does_not_iterate_loop(method_name: str, expected: Any) -> None:
    """Resolve async cursor fetch and close methods via ReadyAwaitable without yielding to the event loop."""
    client = await _seeded_async_single_call_client()
    try:
        cursor = client.cursor()
        await cursor.execute("SELECT id FROM items ORDER BY id")
        ran: list[int] = []
        loop = asyncio.get_running_loop()
        loop.call_soon(ran.append, 1)

        aw = getattr(cursor, method_name)()
        assert type(aw).__name__ == "ReadyAwaitable"
        assert not isinstance(aw, ReadyAwaitable)
        result = await aw

        assert result == expected
        assert ran == []
        await asyncio.sleep(0)
        assert ran == [1]
    finally:
        await client.close()


def test_async_cursor_ready_awaitable_no_loop_reuse_and_create_task_rejected() -> None:
    """Allow creating ReadyAwaitable without a running loop, re-awaiting it, and reject create_task."""
    client = AsyncSQLiteClient(":memory:")
    try:
        cursor = client.cursor()
        aw_no_loop = cursor.fetchall()
        assert type(aw_no_loop).__name__ == "ReadyAwaitable"

        async def _verify() -> None:
            first = await aw_no_loop
            second = await aw_no_loop
            assert first == []
            assert first is second

            await cursor.execute("SELECT 1 UNION ALL SELECT 2")
            rows_aw = cursor.fetchall()
            rows_first = await rows_aw
            rows_second = await rows_aw
            assert rows_first == [(1,), (2,)]
            assert rows_first is rows_second

            bad_coro: Any = cursor.fetchall()
            with pytest.raises(TypeError):
                asyncio.create_task(bad_coro)

        asyncio.run(_verify())
    finally:
        client.to_sync().close()


@pytest.mark.anyio
async def test_async_single_call_cancel_recovers() -> None:
    """Cancel an in-flight single-call query, keep last_statement_rowid intact, and serve subsequent queries."""
    client = await _seeded_async_cursor_client()
    try:
        assert await client.execute_dml("INSERT INTO items (label) VALUES (?)", ("before_cancel",)) == (1, 1)
        assert client.last_statement_rowid == 1

        endless = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"
        started = asyncio.Event()

        async def _run_endless() -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            started.set()
            return await client.fetch_rows(endless)

        task = asyncio.create_task(_run_endless())
        await asyncio.wait_for(started.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert client.last_statement_rowid == 1
        assert await client.fetch_value("SELECT 1") == 1
    finally:
        await client.close()


@pytest.mark.anyio
async def test_sync_and_async_cursor_lazy_begin_skips_read_only_select() -> None:
    """Verify lazy_begin cursors leave in_transaction False on read-only SELECTs including audit columns."""
    sync_driver = SyncSQLiteDriver()
    try:
        sync_driver.execute(
            "CREATE TABLE audit_items (id INTEGER PRIMARY KEY, created_at TEXT, updated_at TEXT, deleted_at TEXT)"
        )
        sync_driver.execute("INSERT INTO audit_items VALUES (1, '2026-01-01', '2026-01-02', NULL)")
        sync_cur = sync_driver.cursor(lazy_begin=True)
        sync_cur.execute("SELECT id, created_at, updated_at, deleted_at FROM audit_items WHERE id = ?", (1,))
        assert sync_cur.fetchall() == [(1, "2026-01-01", "2026-01-02", None)]
        in_tx_first_select = sync_driver.in_transaction
        assert in_tx_first_select is False
        sync_cur.execute("/* trace */ SELECT id FROM audit_items WHERE id = ?", (1,))
        assert sync_cur.fetchall() == [(1,)]
        in_tx_second_select = sync_driver.in_transaction
        assert in_tx_second_select is False
        sync_driver.begin()
        sync_cur.execute("SELECT id FROM audit_items WHERE id = ?", (1,))
        assert sync_cur.fetchall() == [(1,)]
        in_tx_after_begin = sync_driver.in_transaction
        assert in_tx_after_begin is True
        sync_driver.rollback()
        assert sync_driver.in_transaction is False
    finally:
        sync_driver.close()

    async_driver = AsyncSQLiteDriver()
    try:
        await async_driver.execute(
            "CREATE TABLE audit_items (id INTEGER PRIMARY KEY, created_at TEXT, updated_at TEXT, deleted_at TEXT)"
        )
        await async_driver.execute("INSERT INTO audit_items VALUES (1, '2026-01-01', '2026-01-02', NULL)")
        async_cur = async_driver.cursor(lazy_begin=True)
        await async_cur.execute("SELECT id, created_at, updated_at, deleted_at FROM audit_items WHERE id = ?", (1,))
        assert await async_cur.fetchall() == [(1, "2026-01-01", "2026-01-02", None)]
        assert async_driver.in_transaction is False
        await async_cur.execute("/* trace */ SELECT id FROM audit_items WHERE id = ?", (1,))
        assert await async_cur.fetchall() == [(1,)]
        assert async_driver.in_transaction is False
    finally:
        await async_driver.close()


@pytest.mark.anyio
async def test_lazy_begin_read_then_write_opens_rollbackable_tx() -> None:
    """Verify SELECT followed by DML or WITH REPLACE on lazy_begin cursor opens a rollbackable transaction."""
    driver = AsyncSQLiteDriver()
    try:
        await driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)")
        await driver.execute("INSERT INTO items VALUES (1, 10)")
        cur = driver.cursor(lazy_begin=True)
        await cur.execute("SELECT val FROM items WHERE id = ?", (1,))
        assert await cur.fetchall() == [(10,)]
        in_tx_after_select = driver.in_transaction
        assert in_tx_after_select is False

        await cur.execute("UPDATE items SET val = ? WHERE id = ?", (20, 1))
        in_tx_after_update = driver.in_transaction
        assert in_tx_after_update is True
        await driver.rollback()
        in_tx_after_first_rollback = driver.in_transaction
        assert in_tx_after_first_rollback is False
        assert await driver.execute_tuples("SELECT val FROM items WHERE id = ?", (1,)) == [(10,)]

        await cur.execute("WITH src AS (SELECT 1 AS id, 30 AS val) REPLACE INTO items SELECT id, val FROM src")
        in_tx_after_replace = driver.in_transaction
        assert in_tx_after_replace is True
        await driver.rollback()
        assert driver.in_transaction is False
        assert await driver.execute_tuples("SELECT val FROM items WHERE id = ?", (1,)) == [(10,)]
    finally:
        await driver.close()


@pytest.mark.anyio
async def test_lazy_begin_raw_sql_transaction_control_syncs_in_transaction() -> None:
    """Verify raw BEGIN/COMMIT on lazy_begin cursors keeps driver.in_transaction synchronized."""
    driver = AsyncSQLiteDriver()
    try:
        await driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val INTEGER)")
        cur = driver.cursor(lazy_begin=True)
        await cur.execute("BEGIN")
        in_tx_after_begin = driver.in_transaction
        assert in_tx_after_begin is True
        await cur.execute("INSERT INTO items VALUES (?, ?)", (1, 100))
        in_tx_after_first_insert = driver.in_transaction
        assert in_tx_after_first_insert is True
        await cur.execute("COMMIT")
        in_tx_after_commit = driver.in_transaction
        assert in_tx_after_commit is False

        await cur.execute("INSERT INTO items VALUES (?, ?)", (2, 200))
        in_tx_after_second_insert = driver.in_transaction
        assert in_tx_after_second_insert is True
        await driver.rollback()
        assert driver.in_transaction is False
        assert await driver.execute_tuples("SELECT id, val FROM items ORDER BY id") == [(1, 100)]
    finally:
        await driver.close()


def test_sync_cursor_description_follows_schema_changes() -> None:
    """Refresh cursor metadata even when a rename leaves the column count unchanged."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        cursor.execute("SELECT * FROM items")
        assert [item[0] for item in cursor.description or ()] == ["id", "label"]
        client.execute("ALTER TABLE items RENAME COLUMN label TO title")
        cursor.execute("SELECT * FROM items")
        assert [item[0] for item in cursor.description or ()] == ["id", "title"]
    finally:
        client.close()


@pytest.mark.parametrize("row_count", [0, 1, 257])
def test_sync_client_row_lists_have_exact_length(row_count: int) -> None:
    """Both row formats preserve the exact result length and column order."""
    client = _seeded_cursor_client()
    try:
        expected = [(i, str(i)) for i in range(row_count)]
        client.execute_many("INSERT INTO items VALUES (?, ?)", expected)
        sql = "SELECT id, label FROM items ORDER BY id"
        rows, names = client.fetch_rows(sql)
        assert names == ("id", "label")
        assert rows == expected
        dicts = client.fetch_dicts(sql)
        assert len(dicts) == row_count
        assert all(list(row) == ["id", "label"] for row in dicts)
    finally:
        client.close()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("uri", "table_name"),
    [
        pytest.param("file:mem_shared_py?mode=memory&cache=shared", "shared_py_named", id="named_file_uri"),
        pytest.param("?mode=memory&cache=shared", "shared_py_bare", id="bare_query_uri"),
        pytest.param("file::memory:?cache=shared", "shared_py_colon", id="colon_memory_uri"),
    ],
)
async def test_sqlite_shared_in_memory_uri_shares_tables_across_clients(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    uri: str,
    table_name: str,
) -> None:
    """Share tables across independent sync and async native clients on shared in-memory URIs without creating files."""
    monkeypatch.chdir(tmp_path)
    sync_a = SyncSQLiteClient(uri, wal_mode=True, max_readers=4)
    async_b = AsyncSQLiteClient(uri, wal_mode=True, max_readers=4)
    try:
        assert sync_a.fetch_value("PRAGMA journal_mode") == "memory"
        sync_a.execute(f"CREATE TABLE IF NOT EXISTS {table_name} (id INTEGER PRIMARY KEY, label TEXT)")
        sync_a.execute(f"DELETE FROM {table_name}")
        sync_a.execute(f"INSERT INTO {table_name} VALUES (?, ?)", (1, "alpha"))

        rows_b, _ = await async_b.fetch_rows(f"SELECT id, label FROM {table_name} ORDER BY id")
        assert rows_b == [(1, "alpha")]

        await async_b.execute(f"INSERT INTO {table_name} VALUES (?, ?)", (2, "beta"))
        rows_a, _ = sync_a.fetch_rows(f"SELECT id, label FROM {table_name} ORDER BY id")
        assert rows_a == [(1, "alpha"), (2, "beta")]
        assert list(tmp_path.iterdir()) == []
    finally:
        await async_b.close()
        sync_a.close()


@pytest.mark.anyio
async def test_async_cursor_cancelled_parameterized_fetch_reuses_clean_statement() -> None:
    """Reset cached statement bindings and cursor state when an awaited parameterized fetch is cancelled."""
    client = await _seeded_async_cursor_client()
    sql = (
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < COALESCE(?3, 1)) "
        "SELECT ?1 AS a, ?2 AS b, x FROM c"
    )
    try:
        cursor = client.cursor()
        started = asyncio.Event()

        async def _run_endless() -> Any:
            started.set()
            return await cursor.execute(sql, (111, 222, 10_000_000))

        task = asyncio.create_task(_run_endless())
        await asyncio.wait_for(started.wait(), timeout=5.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cursor.description is None
        assert cursor.rowcount == -1

        await asyncio.wait_for(cursor.execute(sql), 5.0)
        assert await cursor.fetchall() == [(None, None, 1)]

        started_fetch = asyncio.Event()

        async def _run_fetch_rows() -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
            started_fetch.set()
            return await client.fetch_rows(sql, (333, 444, 10_000_000))

        fetch_task = asyncio.create_task(_run_fetch_rows())
        await asyncio.wait_for(started_fetch.wait(), timeout=5.0)
        fetch_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await fetch_task

        rows, cols = await asyncio.wait_for(client.fetch_rows(sql), 5.0)
        assert cols == ("a", "b", "x")
        assert rows == [(None, None, 1)]
    finally:
        await client.close()


@pytest.mark.parametrize("raise_exc", [False, True])
def test_sync_cursor_context_manager(raise_exc: bool) -> None:
    """Close `SyncSQLiteCursor` on `with` exit and propagate exceptions."""
    client = _seeded_cursor_client()
    try:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="sync boom"), cursor as entered:
                assert entered is cursor
                assert entered.execute("SELECT 1 AS a").fetchall() == [(1,)]
                raise RuntimeError("sync boom")
        else:
            with cursor as entered:
                assert entered is cursor
                assert entered.execute("SELECT 1 AS a").fetchall() == [(1,)]

        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(InterfaceError, match="cursor is closed"):
            cursor.execute("SELECT 1")
        with client.cursor() as follow_up:
            assert follow_up.execute("SELECT count(*) FROM items").fetchall() == [(0,)]
    finally:
        client.close()


@pytest.mark.anyio
@pytest.mark.parametrize("raise_exc", [False, True])
async def test_async_cursor_context_manager(raise_exc: bool) -> None:
    """Close `AsyncSQLiteCursor` on `async with` exit and propagate exceptions."""
    client = await _seeded_async_cursor_client()
    try:
        cursor = client.cursor()
        if raise_exc:
            with pytest.raises(RuntimeError, match="async boom"):
                async with cursor as entered:
                    assert entered is cursor
                    await entered.execute("SELECT 1 AS a")
                    assert await entered.fetchall() == [(1,)]
                    raise RuntimeError("async boom")
        else:
            async with cursor as entered:
                assert entered is cursor
                await entered.execute("SELECT 1 AS a")
                assert await entered.fetchall() == [(1,)]

        assert cursor.description is None
        assert cursor.rowcount == -1
        with pytest.raises(InterfaceError, match="cursor is closed"):
            cursor.execute("SELECT 1")
        async with client.cursor() as follow_up:
            await follow_up.execute("SELECT count(*) FROM items")
            assert await follow_up.fetchall() == [(0,)]
    finally:
        await client.close()
