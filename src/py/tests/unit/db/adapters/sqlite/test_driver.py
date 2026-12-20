"""Unit tests for SQLite sync and async drivers, RETURNING transactions, hydration, and Arrow loads."""

import asyncio
import datetime as dt
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import msgspec
import pyarrow as pa
import pytest

from tests._support import settle
from tests._support.sql import CountingClient
from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra._vertebra import (
    DatabaseError,
    IntegrityError,
    InterfaceError,
    LeaseBroker,
    NotFoundError,
    ProgrammingError,
    RawJsonResponse,
    RawMsgPackResponse,
)
from vertebra.db.adapters import sqlite as sqlite_pkg
from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
    SQLiteConfig,
    SyncSQLiteDriver,
)
from vertebra.db.adapters.sqlite import driver as sqlite_async_mod
from vertebra.db.adapters.sqlite import driver as sqlite_driver_mod
from vertebra.db.adapters.sqlite import driver as sqlite_sync_mod
from vertebra.db.adapters.sqlite._native import AsyncSQLiteClient, SyncSQLiteClient
from vertebra.db.adapters.sqlite.driver import _SQLiteDriverBase
from vertebra.db.arrow import ArrowCursor


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_wire_rows_and_json_markers(mode: Literal["sync", "async"]) -> None:
    """Declared JSON and JSON expressions retain structure while plain TEXT retains its spelling."""
    client = SyncSQLiteClient() if mode == "sync" else AsyncSQLiteClient()
    try:
        await settle(mode, client.execute("CREATE TABLE docs (payload JSON, json_name TEXT, raw BLOB)"))
        for value in ({"id": 1}, [2, 3]):
            await settle(mode, client.execute("INSERT INTO docs VALUES (?, ?, ?)", (value, "[4]", b"abcd")))
        sql = (
            "SELECT payload, json_name, raw, json_object('v', 1), json_array(2) AS json_arr, "
            "json_array(3) AS ordinary FROM docs ORDER BY rowid"
        )
        response = await settle(mode, client.fetch_json_bytes(sql, status=201))
        assert isinstance(response, RawJsonResponse)
        assert response.status == 201
        expected = [
            {
                "payload": value,
                "json_name": "[4]",
                "raw": "YWJjZA==",
                "json_object('v', 1)": {"v": 1},
                "json_arr": [2],
                "ordinary": "[3]",
            }
            for value in ({"id": 1}, [2, 3])
        ]
        assert msgspec.json.decode(response.buffer_view()) == expected
        packed = await settle(mode, client.fetch_msgpack_bytes(sql))
        assert isinstance(packed, RawMsgPackResponse)
        assert msgspec.msgpack.decode(packed.buffer_view()) == [{**item, "raw": b"abcd"} for item in expected]
        rows, names = await settle(mode, client.fetch_rows(sql, json_decode_mode="raw"))
        assert names == tuple(expected[0])
        assert isinstance(rows[0][0], msgspec.Raw)
        assert bytes(rows[0][0]) == b'{"id":1}'
        assert bytes(rows[1][0]) == b"[2,3]"
        assert rows[0][1:3] == ("[4]", b"abcd")
        assert bytes(rows[0][3]) == b'{"v":1}'
        assert bytes(rows[0][4]) == b"[2]"
        assert rows[0][5] == "[3]"
        assert (await settle(mode, client.fetch_rows("SELECT payload FROM docs ORDER BY rowid")))[0] == [
            ('{"id":1}',),
            ("[2,3]",),
        ]
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_raw_json_scalar_and_validation(mode: Literal["sync", "async"]) -> None:
    """A scalar response distinguishes SQL NULL, no rows, and invalid JSON."""
    client = SyncSQLiteClient() if mode == "sync" else AsyncSQLiteClient()
    try:
        response = await settle(mode, client.fetch_raw_json_value("SELECT json_object('a', :v)", {"v": 1}))
        assert isinstance(response, RawJsonResponse)
        assert bytes(response.buffer_view()) == b'{"a":1}'
        assert await settle(mode, client.fetch_raw_json_value("SELECT 1 WHERE 0")) is None
        null = await settle(mode, client.fetch_raw_json_value("SELECT NULL"))
        assert isinstance(null, RawJsonResponse)
        assert bytes(null.buffer_view()) == b"null"
        for query in ("SELECT 1, 2", "SELECT 1, 2 WHERE 0", "SELECT NULL UNION ALL SELECT NULL", "SELECT '1,2'"):
            with pytest.raises(ValueError):
                await settle(mode, client.fetch_raw_json_value(query))
        await settle(mode, client.execute("CREATE TABLE docs (payload JSON)"))
        insert = "INSERT INTO docs VALUES ('1,2')"
        for fetch in (client.fetch_json_bytes, client.fetch_msgpack_bytes, client.fetch_raw_json_value):
            with pytest.raises(ValueError, match="status"):
                await settle(mode, fetch(insert, status=600))
        invalid_mode: Any = "bad"
        with pytest.raises(ValueError, match="json_decode_mode"):
            await settle(mode, client.fetch_rows(insert, json_decode_mode=invalid_mode))
        assert await settle(mode, client.fetch_value("SELECT count(*) FROM docs")) == 0
        await settle(mode, client.execute(insert))
        with pytest.raises(ValueError, match="JSON"):
            await settle(mode, client.fetch_rows("SELECT payload FROM docs", json_decode_mode="raw"))
        for fetch in (client.fetch_json_bytes, client.fetch_msgpack_bytes):
            with pytest.raises(ValueError, match="JSON"):
                await settle(mode, fetch("SELECT payload FROM docs"))
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_fetch_structs(mode: Literal["sync", "async"]) -> None:
    """The shared hydration plan supports permutations, keyword-only fields and default gaps."""

    class Item(msgspec.Struct, frozen=True, gc=False):
        a: int
        b: int = 0
        c: int = 0

    class Document(msgspec.Struct, kw_only=True, frozen=True, gc=False):
        value: int
        json_data: msgspec.Raw

    client = SyncSQLiteClient() if mode == "sync" else AsyncSQLiteClient()
    try:
        assert await settle(mode, client.fetch_structs("SELECT 2 AS b, ? AS a", (1,), Item)) == [Item(1, 2)]
        assert await settle(mode, client.fetch_structs("SELECT 3 AS c, 1 AS a", None, Item)) == [Item(1, c=3)]
        with pytest.raises(TypeError, match="uplicate"):
            await settle(mode, client.fetch_structs("SELECT 2 AS a, 1 AS a", None, Item))
        sql = "SELECT json_array(1, 2) AS json_data, 3 AS value"
        docs = await settle(mode, client.fetch_structs(sql, None, Document, json_decode_mode="raw"))
        assert docs[0].value == 3
        assert isinstance(docs[0].json_data, msgspec.Raw)
        assert bytes(docs[0].json_data) == b"[1,2]"
    finally:
        await settle(mode, client.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_execute_returning_commits_affected_rows(mode: Literal["sync", "async"], tmp_path: "Path") -> None:
    """Complete RETURNING statements before committing and report their affected counts."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    config = SQLiteConfig(database=tmp_path / f"returning_{mode}.db")
    driver = driver_cls(config)
    observer = driver_cls(config)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (value INTEGER)"))
        assert await settle(mode, driver.execute("INSERT INTO items VALUES (?), (?) RETURNING value", (1, 2))) == 2
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items ORDER BY value")) == [(1,), (2,)]
        assert await settle(mode, driver.execute("UPDATE items SET value = value + ? RETURNING value", (10,))) == 2
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items ORDER BY value")) == [(11,), (12,)]
        assert (
            await settle(mode, driver.execute("UPDATE items SET value = ? WHERE value = ? RETURNING value", (0, -1)))
            == 0
        )
        assert await settle(mode, driver.execute("DELETE FROM items WHERE value = ? RETURNING value", (-1,))) == 0
        assert await settle(mode, driver.execute("DELETE FROM items RETURNING value")) == 2
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == []
    finally:
        await settle(mode, observer.close())
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("commit_transaction", [False, True], ids=["rollback", "commit"])
async def test_execute_returning_respects_transaction(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
    commit_transaction: bool,
) -> None:
    """RETURNING reports counts while the transaction retains control of persistence."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    config = SQLiteConfig(database=tmp_path / f"returning_tx_{mode}.db")
    driver = driver_cls(config)
    observer = driver_cls(config)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (value INTEGER)"))
        await settle(mode, driver.begin())
        assert await settle(mode, driver.execute("INSERT INTO items VALUES (?), (?) RETURNING value", (1, 2))) == 2
        assert await settle(mode, driver.execute("UPDATE items SET value = value + ? RETURNING value", (10,))) == 2
        assert await settle(mode, driver.execute("DELETE FROM items WHERE value = ? RETURNING value", (11,))) == 1
        assert (
            await settle(mode, driver.execute("UPDATE items SET value = ? WHERE value = ? RETURNING value", (0, -1)))
            == 0
        )
        assert await settle(mode, driver.execute_tuples("SELECT value FROM items")) == [(12,)]
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == []
        if commit_transaction:
            await settle(mode, driver.commit())
        else:
            await settle(mode, driver.rollback())
        expected = [(12,)] if commit_transaction else []
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == expected
        assert await settle(mode, driver.execute("INSERT INTO items VALUES (?) RETURNING value", (20,))) == 1
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items ORDER BY value")) == [
            *expected,
            (20,),
        ]
    finally:
        await settle(mode, observer.close())
        await settle(mode, driver.close())


def test_sync_sqlite_driver_connect_reopens_closed_connection_and_reapplies_pragmas(tmp_path: "Path") -> None:
    """Reopening a closed SyncSQLiteDriver restores connectivity, persisted rows, and initialization pragmas."""
    db_file = tmp_path / "reopen.db"
    config = SQLiteConfig(path=str(db_file), busy_timeout_ms=2500, foreign_keys=True)
    driver = SyncSQLiteDriver(config)
    try:
        driver.execute("CREATE TABLE items (value INTEGER)")
        assert driver.execute("INSERT INTO items VALUES (?)", (42,)) == 1
        driver.close()
        assert driver.connect() is driver
        assert driver.execute_tuples("SELECT value FROM items") == [(42,)]
        assert driver.execute_tuples("PRAGMA busy_timeout") == [(2500,)]
        assert driver.execute_tuples("PRAGMA foreign_keys") == [(1,)]
        assert driver.execute("INSERT INTO items VALUES (?)", (99,)) == 1
        assert driver.execute_tuples("SELECT value FROM items ORDER BY value") == [(42,), (99,)]
    finally:
        driver.close()


def test_sync_sqlite_driver_serializes_concurrent_multithreaded_operations(tmp_path: "Path") -> None:
    """Concurrent multi-threaded SyncSQLiteDriver writes and reads serialize cleanly without corruption."""
    config = SQLiteConfig(path=str(tmp_path / "concurrent.db"), busy_timeout_ms=5000)
    driver = SyncSQLiteDriver(config)
    try:
        driver.execute("CREATE TABLE concurrent_items (worker_id INTEGER, seq INTEGER)")

        def run_worker(worker_id: int) -> int:
            inserted = sum(
                driver.execute("INSERT INTO concurrent_items (worker_id, seq) VALUES (?, ?)", (worker_id, seq))
                for seq in range(10)
            )
            count_rows = driver.execute_tuples("SELECT COUNT(*) FROM concurrent_items")
            assert count_rows[0][0] >= inserted
            return inserted

        with ThreadPoolExecutor(max_workers=6) as pool:
            counts = list(pool.map(run_worker, range(6)))

        assert counts == [10, 10, 10, 10, 10, 10]
        assert driver.execute_tuples("SELECT COUNT(*) FROM concurrent_items") == [(60,)]
    finally:
        driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_queries_take_no_lease_or_statement_cache_entry(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
) -> None:
    """Sync and async SQLite driver query methods leave broker lease and statement-cache counters untouched."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    broker = LeaseBroker(pool_size=2, max_overflow=0, stmt_capacity=16)
    driver = driver_cls(SQLiteConfig(path=str(tmp_path / f"broker_{mode}.db")), broker=broker)
    assert driver.broker is broker
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"))
        insert_sql = "INSERT INTO items (id, label) VALUES (?, ?)"
        assert await settle(mode, driver.execute(insert_sql, (1, "first"))) == 1
        assert await settle(mode, driver.execute(insert_sql, (2, "second"))) == 1
        assert await settle(mode, driver.execute_tuples("SELECT id FROM items ORDER BY id")) == [(1,), (2,)]
        assert await settle(mode, driver.execute_many(insert_sql, [(3, "third")])) == 1
        assert (await settle(mode, driver.select_to_arrow("SELECT id FROM items"))).to_arrow_table().num_rows == 3

        with pytest.raises(DatabaseError):
            await settle(mode, driver.execute_tuples("SELECT * FROM nonexistent_sqlite_table"))

        broker_stats = broker.stats()
        assert broker_stats.total_acquired == 0
        assert broker_stats.active_leases == 0
        sc = broker.statement_cache()
        assert sc is not None
        cache_stats = sc.stats()
        assert cache_stats.inserts == 0
        assert cache_stats.hits == 0
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_cursor_backed_query_results(mode: Literal["sync", "async"]) -> None:
    """Sync and async driver query methods report rows, columns, counts, and rowids from one native cursor call."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    driver = driver_cls()
    try:
        assert await settle(
            mode,
            driver.execute_with_description("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"),
        ) == ([], ())
        initial_rowid = driver.lastrowid
        assert initial_rowid is None

        assert await settle(mode, driver.execute_dml("INSERT INTO items (label) VALUES (?)", ("a",))) == (1, 1)
        insert_rowid = driver.lastrowid
        assert insert_rowid == 1
        assert await settle(mode, driver.execute_dml("UPDATE items SET label = ?", ("b",))) == (1, None)
        update_rowid = driver.lastrowid
        assert update_rowid is None

        assert await settle(
            mode, driver.execute_tuples("INSERT INTO items (label) VALUES (?) RETURNING id", ("c",))
        ) == [(2,)]
        returning_rowid = driver.lastrowid
        assert returning_rowid == 2
        assert await settle(mode, driver.execute_with_description("SELECT id, label FROM items ORDER BY id")) == (
            [(1, "b"), (2, "c")],
            ("id", "label"),
        )
        assert driver.lastrowid is None

        assert await settle(mode, driver.execute("SELECT id FROM items")) == 0
        assert await settle(mode, driver.execute_dml("UPDATE items SET label = 'z' WHERE id = 99")) == (0, None)
        assert await settle(mode, driver.select("CREATE TABLE other (id INTEGER)")) == []
        assert await settle(mode, driver.select_one("SELECT 1 AS a")) == {"a": 1}
        assert await settle(mode, driver.select_value("SELECT count(*) FROM items")) == 2

        many_sql = "INSERT INTO items (label) VALUES (?)"
        assert await settle(mode, driver.execute_many(many_sql, [("d",), ("e",), ("f",)])) == 3
        assert await settle(mode, driver.execute_many(many_sql, [])) == 0
        assert await settle(mode, driver.select_value("SELECT count(*) FROM items")) == 5

        with pytest.raises(IntegrityError):
            await settle(mode, driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "dup")))
        with pytest.raises(ProgrammingError):
            await settle(mode, driver.execute_tuples("SELECT * FROM missing_items"))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_cursor_returns_new_native_cursor(mode: Literal["sync", "async"]) -> None:
    """SQLite driver cursor() hands out a distinct native cursor per call and rejects a closed driver."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    expected_cursor_name = {"sync": "SyncSQLiteCursor", "async": "AsyncSQLiteCursor"}[mode]
    driver = driver_cls()
    try:
        first = driver.cursor()
        second = driver.cursor()
        assert first is not second
        assert type(first).__name__ == expected_cursor_name
        assert type(second).__name__ == expected_cursor_name
        await settle(mode, first.execute("SELECT 1"))
        assert await settle(mode, first.fetchall()) == [(1,)]
    finally:
        await settle(mode, driver.close())
    with pytest.raises(InterfaceError, match="SQLite driver is closed"):
        driver.cursor()
    with pytest.raises(InterfaceError, match="SQLite driver is closed"):
        await settle(mode, driver.execute_tuples("SELECT 1"))


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_cursor_lazy_begin_opens_transaction(mode: Literal["sync", "async"]) -> None:
    """A lazy-begin cursor from sync or async SQLite drivers opens a transaction the driver can roll back."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    driver = driver_cls()
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"))
        in_tx_initial = driver.in_transaction
        assert in_tx_initial is False
        await settle(mode, driver.cursor(lazy_begin=True).execute("INSERT INTO items VALUES (?, ?)", (1, "a")))
        in_tx_after_insert = driver.in_transaction
        assert in_tx_after_insert is True
        await settle(mode, driver.rollback())
        in_tx_after_rollback = driver.in_transaction
        assert in_tx_after_rollback is False
        assert await settle(mode, driver.execute_tuples("SELECT count(*) FROM items")) == [(0,)]

        await settle(mode, driver.execute("INSERT INTO items VALUES (?, ?)", (2, "b")))
        assert driver.in_transaction is False
        assert await settle(mode, driver.execute_tuples("SELECT id FROM items")) == [(2,)]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_execute_tuples_returning_autocommits_without_implicit_transaction(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
) -> None:
    """Sync and async execute_tuples with RETURNING run in autocommit outside an explicit transaction."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    config = SQLiteConfig(database=tmp_path / f"{mode}_tuples_autocommit.db")
    driver = driver_cls(config)
    observer = driver_cls(config)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (value INTEGER)"))
        assert driver.in_transaction is False

        inserted = await settle(mode, driver.execute_tuples("INSERT INTO items VALUES (?) RETURNING value", (1,)))
        assert inserted == [(1,)]
        assert driver.in_transaction is False
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items ORDER BY value")) == [(1,)]

        updated = await settle(
            mode,
            driver.execute_tuples("UPDATE items SET value = value + ? RETURNING value", (10,)),
        )
        assert updated == [(11,)]
        assert driver.in_transaction is False
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items ORDER BY value")) == [(11,)]

        deleted = await settle(
            mode,
            driver.execute_tuples("DELETE FROM items WHERE value = ? RETURNING value", (11,)),
        )
        assert deleted == [(11,)]
        assert driver.in_transaction is False
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == []
    finally:
        await settle(mode, observer.close())
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("commit_transaction", [False, True], ids=["rollback", "commit"])
async def test_execute_tuples_returning_respects_explicit_transaction(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
    commit_transaction: bool,
) -> None:
    """Sync and async execute_tuples preserve active caller transaction scope until commit or rollback."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    config = SQLiteConfig(database=tmp_path / f"{mode}_tuples_tx.db")
    driver = driver_cls(config)
    observer = driver_cls(config)
    try:
        await settle(mode, driver.execute("CREATE TABLE items (value INTEGER)"))
        await settle(mode, driver.begin())
        in_tx_after_begin = driver.in_transaction
        assert in_tx_after_begin is True
        assert await settle(mode, driver.execute_tuples("INSERT INTO items VALUES (?) RETURNING value", (7,))) == [(7,)]
        in_tx_after_insert = driver.in_transaction
        assert in_tx_after_insert is True
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == []
        if commit_transaction:
            await settle(mode, driver.commit())
        else:
            await settle(mode, driver.rollback())
        assert driver.in_transaction is False
        expected = [(7,)] if commit_transaction else []
        assert await settle(mode, observer.execute_tuples("SELECT value FROM items")) == expected
    finally:
        await settle(mode, observer.close())
        await settle(mode, driver.close())


class _ItemSchema(msgspec.Struct, frozen=True, gc=False):
    """Typed row schema for SQLite single-call hydration tests."""

    id: int
    label: str


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_first_dict_completes_statement(mode: Literal["sync", "async"]) -> None:
    """First-row projection preserves later errors, RETURNING effects and duplicate-column semantics."""
    driver = SyncSQLiteDriver() if mode == "sync" else AsyncSQLiteDriver()
    try:
        sql = "SELECT 1 AS n, 2 AS n UNION ALL SELECT 3, 4"
        assert await settle(mode, driver.select_one(sql)) == {"n": 2}
        assert await settle(mode, driver.select_one_or_none(sql, schema_type=dict)) == {"n": 2}
        assert await settle(mode, driver.select(sql)) == [{"n": 2}, {"n": 4}]
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)"))
        result = await settle(mode, driver.select_one("INSERT INTO items VALUES (1), (2), (3) RETURNING id"))
        assert result == {"id": 1}
        assert driver.lastrowid == 3
        assert await settle(mode, driver.select_value("SELECT count(*) FROM items")) == 3
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("method_name", ["select_one", "select_one_or_none"])
async def test_sqlite_first_dict_propagates_late_error(
    mode: Literal["sync", "async"],
    method_name: Literal["select_one", "select_one_or_none"],
) -> None:
    """First-row projection still drains trailing rows and surfaces later SQLite errors."""
    driver = SyncSQLiteDriver() if mode == "sync" else AsyncSQLiteDriver()
    try:
        late_error = "SELECT 1 AS n UNION ALL SELECT abs(-9223372036854775808)"
        method = getattr(driver, method_name)
        with pytest.raises(DatabaseError, match="integer overflow"):
            await settle(mode, method(late_error))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_single_call_dispatch_and_hydration(mode: Literal["sync", "async"]) -> None:
    """Each SQLite driver query method dispatches through one bound native client call."""
    client_cls: Any = {"sync": SyncSQLiteClient, "async": AsyncSQLiteClient}[mode]
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    counter = CountingClient(client_cls(":memory:"))
    driver = driver_cls(_client=counter)
    try:
        counter.calls.clear()
        assert await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")) == 0
        assert counter.calls == ["execute_dml"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_dml("INSERT INTO items (label) VALUES (?)", ("alpha",))) == (1, 1)
        assert counter.calls == ["execute_dml"]

        counter.calls.clear()
        assert await settle(mode, driver.select("SELECT id, label FROM items ORDER BY id")) == [
            {"id": 1, "label": "alpha"}
        ]
        assert counter.calls == ["fetch_dicts"]

        counter.calls.clear()
        assert await settle(mode, driver.select_one("SELECT id, label FROM items WHERE id = ?", (1,))) == {
            "id": 1,
            "label": "alpha",
        }
        assert counter.calls == ["fetch_dict"]

        counter.calls.clear()
        assert await settle(
            mode, driver.select_one_or_none("SELECT id, label FROM items WHERE id = ?", (1,), schema_type=dict)
        ) == {"id": 1, "label": "alpha"}
        assert counter.calls == ["fetch_dict"]

        counter.calls.clear()
        assert await settle(mode, driver.select_value("SELECT label FROM items WHERE id = ?", (1,))) == "alpha"
        assert counter.calls == ["fetch_value"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_with_description("SELECT id, label FROM items ORDER BY id")) == (
            [(1, "alpha")],
            ("id", "label"),
        )
        assert counter.calls == ["fetch_rows"]

        counter.calls.clear()
        assert await settle(mode, driver.execute_tuples("SELECT id, label FROM items ORDER BY id")) == [(1, "alpha")]
        assert counter.calls == ["fetch_rows"]

        counter.calls.clear()
        assert await settle(mode, driver.select("SELECT 1 AS a", schema_type=dict)) == [{"a": 1}]
        assert counter.calls == ["fetch_dicts"]

        counter.calls.clear()
        assert await settle(
            mode,
            driver.select("SELECT id, label FROM items ORDER BY id", schema_type=_ItemSchema),
        ) == [_ItemSchema(id=1, label="alpha")]
        assert counter.calls == ["fetch_structs"]

        counter.calls.clear()
        assert await settle(
            mode,
            driver.select_one("SELECT id, label FROM items WHERE id = ?", (1,), schema_type=_ItemSchema),
        ) == _ItemSchema(id=1, label="alpha")
        assert counter.calls == ["fetch_rows"]

        counter.calls.clear()
        assert await settle(
            mode,
            driver.select_one_or_none(
                "SELECT id, label FROM items WHERE id = ?",
                (1,),
                schema_type=_ItemSchema,
            ),
        ) == _ItemSchema(id=1, label="alpha")
        assert counter.calls == ["fetch_rows"]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_value_type_not_found_and_lastrowid(mode: Literal["sync", "async"]) -> None:
    """SQLite drivers coerce select_value, raise NotFoundError on empty sets, and read lastrowid from the client."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    driver = driver_cls()
    try:
        initial_rowid = driver.lastrowid
        assert initial_rowid is None
        assert await settle(mode, driver.select("SELECT 1 AS a", schema_type=dict)) == [{"a": 1}]
        assert await settle(mode, driver.select_value("SELECT 1", value_type=str)) == "1"

        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_one("SELECT 1 WHERE 1 = 0"))
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_value("SELECT 1 WHERE 1 = 0"))
        assert await settle(mode, driver.select_one_or_none("SELECT 1 WHERE 1 = 0")) is None

        assert await settle(mode, driver.select("CREATE TABLE ddl_empty_a (id INTEGER)")) == []
        assert await settle(mode, driver.execute_with_description("CREATE TABLE ddl_empty_b (id INTEGER)")) == ([], ())
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_one("CREATE TABLE ddl_empty_c (id INTEGER)"))
        with pytest.raises(NotFoundError, match="Query returned no rows"):
            await settle(mode, driver.select_value("CREATE TABLE ddl_empty_d (id INTEGER)"))
        assert await settle(mode, driver.select_one_or_none("CREATE TABLE ddl_empty_e (id INTEGER)")) is None

        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"))
        assert await settle(mode, driver.execute("INSERT INTO items (label) VALUES (?)", ("first",))) == 1
        rowid_after_insert = driver.lastrowid
        assert rowid_after_insert == 1
        assert (
            await settle(mode, driver.execute_many("INSERT INTO items (label) VALUES (?)", [("second",), ("third",)]))
            == 2
        )
        rowid_after_many = driver.lastrowid
        assert rowid_after_many == 1
        await settle(mode, driver.cursor().execute("INSERT INTO items (label) VALUES (?)", ("via_cursor",)))
        rowid_after_cursor = driver.lastrowid
        assert rowid_after_cursor == 1
        with pytest.raises(ProgrammingError):
            await settle(mode, driver.execute("SELEC 1"))
        rowid_after_error = driver.lastrowid
        assert rowid_after_error == 1

        await settle(mode, driver.close())
        assert driver.lastrowid is None
        assert await settle(mode, driver.connect()) is driver
        assert await settle(mode, driver.select_value("SELECT 1")) == 1
        assert driver.lastrowid is None
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize(
    ("method_name", "sql"),
    [
        pytest.param("select", "SELECT 1", id="select"),
        pytest.param("select_one", "SELECT 1", id="select_one"),
        pytest.param("select_one_or_none", "SELECT 1", id="select_one_or_none"),
        pytest.param("select_value", "SELECT 1", id="select_value"),
        pytest.param("execute_with_description", "SELECT 1", id="execute_with_description"),
        pytest.param("execute_tuples", "SELECT 1", id="execute_tuples"),
        pytest.param("execute", "SELECT 1", id="execute"),
        pytest.param("execute_dml", "SELECT 1", id="execute_dml"),
    ],
)
def test_sync_sqlite_driver_closed_query_methods_raise_interface_error(method_name: str, sql: str) -> None:
    """Every query method on a closed SyncSQLiteDriver raises InterfaceError through the closed binding."""
    driver = SyncSQLiteDriver()
    driver.close()
    with pytest.raises(InterfaceError, match="SQLite driver is closed"):
        getattr(driver, method_name)(sql)


@pytest.mark.parametrize(
    ("method_name", "sql"),
    [
        pytest.param("select", "SELECT 1", id="select"),
        pytest.param("select_one", "SELECT 1", id="select_one"),
        pytest.param("select_one_or_none", "SELECT 1", id="select_one_or_none"),
        pytest.param("select_value", "SELECT 1", id="select_value"),
        pytest.param("execute_with_description", "SELECT 1", id="execute_with_description"),
        pytest.param("execute_tuples", "SELECT 1", id="execute_tuples"),
        pytest.param("execute", "SELECT 1", id="execute"),
        pytest.param("execute_dml", "SELECT 1", id="execute_dml"),
    ],
)
async def test_async_sqlite_driver_closed_query_methods_raise_interface_error(method_name: str, sql: str) -> None:
    """Every query method on a closed AsyncSQLiteDriver raises InterfaceError when awaited."""
    driver = AsyncSQLiteDriver()
    await driver.close()
    coro = getattr(driver, method_name)(sql)
    with pytest.raises(InterfaceError, match="SQLite driver is closed"):
        await coro


@pytest.mark.parametrize(
    "source_kind",
    ["table", "record_batch", "reader", "stream_capsule", "array_capsule", "arrow_cursor", "ipc_bytes"],
)
async def test_sqlite_load_from_arrow_streams_c_data_interface_and_nested_savepoints(
    source_kind: str,
) -> None:
    """Verify sync and async SQLite load_from_arrow stream Arrow C Data Interface inputs with projection and savepoints."""
    base_table = pa.table(
        {
            "id": pa.array([10, 20, 30], type=pa.int64()),
            "label": pa.array(["one", None, "three"], type=pa.string()),
            "ignored": pa.array([99, 98, 97], type=pa.int64()),
        }
    )

    def _make_source() -> Any:
        if source_kind == "table":
            return base_table
        if source_kind == "record_batch":
            return base_table.to_batches()[0]
        if source_kind == "reader":
            return pa.RecordBatchReader.from_batches(base_table.schema, base_table.to_batches())
        if source_kind == "stream_capsule":
            return base_table.__arrow_c_stream__()
        if source_kind == "array_capsule":
            return base_table.to_batches()[0].__arrow_c_array__()
        if source_kind == "arrow_cursor":
            return ArrowCursor.from_rows(
                [(10, "one", 99), (20, None, 98), (30, "three", 97)],
                columns=("id", "label", "ignored"),
            )
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, base_table.schema) as writer:
            writer.write_table(base_table)
        return sink.getvalue().to_pybytes()

    sync_driver = SyncSQLiteDriver()
    try:
        sync_driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        assert sync_driver.load_from_arrow("items", _make_source(), columns=("id", "label")) == 3
        assert sync_driver.execute_tuples("SELECT id, label FROM items ORDER BY id") == [
            (10, "one"),
            (20, None),
            (30, "three"),
        ]
        with sync_driver.transaction():
            sync_driver.execute("CREATE TEMP TABLE temp_items (id INTEGER, label TEXT)")
            assert sync_driver.load_from_arrow("temp_items", _make_source(), columns=("id", "label")) == 3
            assert sync_driver.select_value("SELECT count(*) FROM temp_items") == 3
    finally:
        sync_driver.close()

    async_driver = AsyncSQLiteDriver()
    try:
        await async_driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
        assert await async_driver.load_from_arrow("items", _make_source(), columns=("id", "label")) == 3
        assert await async_driver.execute_tuples("SELECT id, label FROM items ORDER BY id") == [
            (10, "one"),
            (20, None),
            (30, "three"),
        ]
    finally:
        await async_driver.close()


def test_sqlite_driver_base_mro_slots_and_direct_bound_methods() -> None:
    """Verify SQLite sync and async drivers bind native client methods directly."""
    sync_driver = SyncSQLiteDriver()
    async_driver = AsyncSQLiteDriver()
    try:
        assert sync_driver._client is not None
        assert async_driver._client is not None
        assert sync_driver._fetch_dict == sync_driver._client.fetch_dict
        assert sync_driver._fetch_dicts == sync_driver._client.fetch_dicts
        assert sync_driver._fetch_rows == sync_driver._client.fetch_rows
        assert sync_driver._fetch_value == sync_driver._client.fetch_value
        assert sync_driver._run_dml == sync_driver._client.execute_dml
        assert sync_driver.cursor == sync_driver._client.cursor
        assert async_driver._fetch_dict == async_driver._client.fetch_dict
        assert async_driver._fetch_dicts == async_driver._client.fetch_dicts
        assert async_driver._fetch_rows == async_driver._client.fetch_rows
        assert async_driver._fetch_value == async_driver._client.fetch_value
        assert async_driver._run_dml == async_driver._client.execute_dml
    finally:
        sync_driver.close()
        asyncio.run(async_driver.close())


class _MockLeaseGrant:
    __slots__ = ("_broker", "generation", "slot_index")

    def __init__(self, broker: "_MockBroker | None" = None, slot_index: int = 0, generation: int = 1) -> None:
        self._broker = broker
        self.slot_index = slot_index
        self.generation = generation

    def release(self) -> None:
        if self._broker is not None:
            self._broker.release(self.slot_index, self.generation)


class _MockStatementEntry:
    __slots__ = ("compiled_sql", "param_count", "param_plan")

    def __init__(self, param_count: int, compiled_sql: bytes, param_plan: bytes) -> None:
        self.param_count = param_count
        self.compiled_sql = compiled_sql
        self.param_plan = param_plan


class _MockStatementCache:
    def __init__(self) -> None:
        self.entries: dict[tuple[int, bytes], _MockStatementEntry] = {}
        self.hits: int = 0
        self.misses: int = 0

    def lookup(self, dialect_tag: int, raw_sql: object) -> _MockStatementEntry | None:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        key = (dialect_tag, raw_sql)
        if key in self.entries:
            self.hits += 1
            return self.entries[key]
        self.misses += 1
        return None

    def insert(
        self,
        dialect_tag: int,
        raw_sql: object,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> bool:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        self.entries[(dialect_tag, raw_sql)] = _MockStatementEntry(param_count, compiled_sql, param_plan)
        return True


class _MockBroker:
    def __init__(self) -> None:
        self.acquired: int = 0
        self.released: int = 0
        self._statement_cache = _MockStatementCache()

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> _MockLeaseGrant:
        _ = (bind_key, worker_id)
        self.acquired += 1
        return _MockLeaseGrant(self, slot_index=0, generation=self.acquired)

    def release(self, slot_index: int, generation: int) -> bool:
        _ = (slot_index, generation)
        self.released += 1
        return True

    def quarantine(self, lease: Any, /) -> None:
        _ = lease

    def statement_cache(self) -> _MockStatementCache:
        return self._statement_cache


def test_sqlite_initialization_pragmas_and_no_broker_lease(tmp_path: "Path") -> None:
    """Verify SQLite WAL initialization pragmas, zero broker leases on the query path, and the Arrow SHM threshold."""
    db_file = tmp_path / "test_shm.sqlite3"
    cfg = SQLiteConfig(path=str(db_file), mmap_size=67_108_864, busy_timeout_ms=3000)
    pragmas = cfg.initialization_pragmas()
    assert "PRAGMA journal_mode = WAL" in pragmas
    assert "PRAGMA synchronous = NORMAL" in pragmas
    assert "PRAGMA foreign_keys = ON" in pragmas
    assert "PRAGMA busy_timeout = 3000" in pragmas
    assert "PRAGMA mmap_size = 67108864" in pragmas

    broker = _MockBroker()
    driver = SyncSQLiteDriver(cfg, broker=broker)
    driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
    driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "first"))
    driver.execute("INSERT INTO items (id, label) VALUES (?, ?)", (2, "second"))

    rows = driver.select("SELECT id, label FROM items ORDER BY id")
    assert rows == [{"id": 1, "label": "first"}, {"id": 2, "label": "second"}]
    assert broker.acquired == 0
    assert broker.released == 0

    arrow_cur = driver.select_to_arrow("SELECT id, label FROM items ORDER BY id", threshold_rows=1)
    assert arrow_cur.shm_region is not None
    assert arrow_cur.to_pylist() == rows
    assert broker.acquired == 0
    assert broker.released == 0
    driver.close()


async def test_sqlite_plain_tuple_fetching_for_sqlalchemy_21() -> None:
    """Verify SQLite WAL configuration, explicit commit/rollback, and plain-tuple row fetching."""
    with pytest.raises(ValueError, match="Invalid synchronous mode"):
        SQLiteConfig(synchronous=cast("Any", "INVALID"))

    driver = AsyncSQLiteDriver(SQLiteConfig(database=":memory:"))
    await driver.execute_tuples("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    await driver.begin()
    await driver.execute_tuples("INSERT INTO items (id, name) VALUES (?, ?)", (1, "alpha"))
    await driver.commit()
    await driver.begin()
    await driver.execute_tuples("INSERT INTO items (id, name) VALUES (?, ?)", (2, "rolled_back"))
    await driver.rollback()
    rows = await driver.execute_tuples("SELECT id, name FROM items")
    assert rows == [(1, "alpha")]
    assert type(rows[0]) is tuple
    await driver.close()


async def test_async_sqlite_cancelled_query_interrupts_and_recovers() -> None:
    """A cancelled query releases the only connection for the next statement."""
    driver = AsyncSQLiteDriver()
    try:
        task = asyncio.create_task(
            driver.execute_tuples(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"
            )
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await asyncio.wait_for(driver.execute_tuples("SELECT 1"), 5) == [(1,)]
    finally:
        await driver.close()


async def test_async_sqlite_unawaited_call_does_not_block_later_queries() -> None:
    """Dropping a native awaitable interrupts its worker even without an asyncio task."""
    client = AsyncSQLiteClient(":memory:")
    try:
        pending = client.fetch_value(
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c"
        )
        del pending
        assert await asyncio.wait_for(client.fetch_value("SELECT 1"), 5) == 1
    finally:
        await client.close()


class _LegacyArrowClientDouble:
    """Client double wrapping a native SQLite client while omitting `schema` on `select_to_arrow`."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.calls: list[tuple[str, Any]] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def select_to_arrow(
        self,
        sql: str,
        params: Any = None,
    ) -> Any:
        self.calls.append((sql, params))
        return self._inner.select_to_arrow(sql, params)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_shared_in_memory_uri_shares_tables_across_drivers(
    mode: Literal["sync", "async"],
) -> None:
    """Shared in-memory URI shares tables across multiple pooled and concurrent SQLite drivers."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    uri = f"file:vtb_shared_mem_{mode}?mode=memory&cache=shared"
    config = SQLiteConfig(path=uri, wal_mode=True, max_readers=3)
    primary = driver_cls(config)
    peer = driver_cls(config)
    try:
        journal = await settle(mode, primary.select_value("PRAGMA journal_mode"))
        assert str(journal).lower() == "memory"

        await settle(mode, primary.execute("CREATE TABLE shared_items (id INTEGER PRIMARY KEY, label TEXT)"))
        await settle(mode, primary.execute("INSERT INTO shared_items VALUES (?, ?)", (1, "from_primary")))
        await settle(mode, peer.execute("INSERT INTO shared_items VALUES (?, ?)", (2, "from_peer")))

        if mode == "async":
            await asyncio.gather(
                primary.execute("INSERT INTO shared_items VALUES (?, ?)", (3, "concurrent_a")),
                peer.execute("INSERT INTO shared_items VALUES (?, ?)", (4, "concurrent_b")),
            )
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(primary.execute, "INSERT INTO shared_items VALUES (?, ?)", (3, "concurrent_a"))
                fut_b = pool.submit(peer.execute, "INSERT INTO shared_items VALUES (?, ?)", (4, "concurrent_b"))
                fut_a.result()
                fut_b.result()

        expected = [(1, "from_primary"), (2, "from_peer"), (3, "concurrent_a"), (4, "concurrent_b")]
        assert await settle(mode, primary.execute_tuples("SELECT id, label FROM shared_items ORDER BY id")) == expected
        assert await settle(mode, peer.execute_tuples("SELECT id, label FROM shared_items ORDER BY id")) == expected
        arrow_table = (
            await settle(
                mode,
                peer.select_to_arrow("SELECT id, label FROM shared_items ORDER BY id", schema={"id": "int64"}),
            )
        ).to_arrow_table()
        assert arrow_table.num_rows == 4
        assert arrow_table.schema.field("id").type == pa.int64()
    finally:
        await settle(mode, peer.close())
        await settle(mode, primary.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("schema_kind", ["mapping", "pyarrow", "pairs"])
async def test_sqlite_select_to_arrow_honors_schema_hints(
    mode: Literal["sync", "async"],
    schema_kind: Literal["mapping", "pyarrow", "pairs"],
) -> None:
    """Explicit schema hints shape empty results, all-NULL columns, and mixed-type expressions."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    driver = driver_cls()
    try:
        await settle(
            mode,
            driver.execute(
                "CREATE TABLE typed_src (idx INTEGER PRIMARY KEY, raw_num, flag TEXT, label TEXT, raw_bin BLOB, d TEXT, ts TEXT)"
            ),
        )
        await settle(
            mode,
            driver.execute(
                "INSERT INTO typed_src VALUES (1, NULL, NULL, NULL, NULL, NULL, NULL)",
            ),
        )
        await settle(
            mode,
            driver.execute(
                "INSERT INTO typed_src VALUES (2, '42', 'true', 99, X'DEADBEEF', '2026-01-15', '2026-01-15T12:30:45Z')",
            ),
        )
        await settle(
            mode,
            driver.execute(
                "INSERT INTO typed_src VALUES (3, 7.5, '0', 'hello', 'raw', '2024-02-29', '2024-02-29 23:59:59')",
            ),
        )

        schema_spec: Any
        if schema_kind == "mapping":
            schema_spec = {
                "raw_num": "float64",
                "flag": "bool",
                "label": "utf8",
                "raw_bin": "binary",
                "d": "date32",
                "ts": "timestamp[us, tz=UTC]",
            }
        elif schema_kind == "pyarrow":
            schema_spec = pa.schema(
                [
                    ("raw_num", pa.float64()),
                    ("flag", pa.bool_()),
                    ("label", pa.string()),
                    ("raw_bin", pa.binary()),
                    ("d", pa.date32()),
                    ("ts", pa.timestamp("us", tz="UTC")),
                ]
            )
        else:
            schema_spec = [
                ("raw_num", "float64"),
                ("flag", "bool"),
                ("label", "string"),
                ("raw_bin", "binary"),
                ("d", "date32"),
                ("ts", "timestamp[us, tz=UTC]"),
            ]

        empty_cursor = await settle(
            mode,
            driver.select_to_arrow(
                "SELECT raw_num, flag, label, raw_bin, d, ts FROM typed_src WHERE 1 = 0",
                schema=schema_spec,
            ),
        )
        empty_table = empty_cursor.to_arrow_table()
        assert empty_table.num_rows == 0
        assert empty_table.schema.field("raw_num").type == pa.float64()
        assert empty_table.schema.field("flag").type == pa.bool_()
        assert empty_table.schema.field("label").type == pa.string()
        assert empty_table.schema.field("raw_bin").type == pa.binary()
        assert empty_table.schema.field("d").type == pa.date32()
        assert empty_table.schema.field("ts").type == pa.timestamp("us", tz="UTC")

        null_cursor = await settle(
            mode,
            driver.select_to_arrow(
                "SELECT NULL AS raw_num, NULL AS flag, NULL AS label, NULL AS raw_bin, NULL AS d, NULL AS ts",
                schema=schema_spec,
            ),
        )
        null_table = null_cursor.to_arrow_table()
        assert null_table.num_rows == 1
        assert null_table.schema.field("raw_num").type == pa.float64()
        assert null_table.schema.field("flag").type == pa.bool_()
        assert null_table.schema.field("d").type == pa.date32()
        assert null_table.schema.field("ts").type == pa.timestamp("us", tz="UTC")
        assert null_table["raw_num"].to_pylist() == [None]

        mixed_cursor = await settle(
            mode,
            driver.select_to_arrow(
                "SELECT CASE WHEN idx = 1 THEN NULL ELSE raw_num END AS raw_num, flag, label, raw_bin, d, ts "
                "FROM typed_src ORDER BY idx",
                schema=schema_spec,
            ),
        )
        mixed_table = mixed_cursor.to_arrow_table()
        assert mixed_table["raw_num"].to_pylist() == [None, 42.0, 7.5]
        assert mixed_table["flag"].to_pylist() == [None, True, False]
        assert mixed_table["label"].to_pylist() == [None, "99", "hello"]
        assert mixed_table["raw_bin"].to_pylist() == [None, b"\xde\xad\xbe\xef", b"raw"]
        assert mixed_table["d"].to_pylist() == [None, dt.date(2026, 1, 15), dt.date(2024, 2, 29)]
        assert mixed_table["ts"].to_pylist() == [
            None,
            dt.datetime(2026, 1, 15, 12, 30, 45, tzinfo=dt.UTC),
            dt.datetime(2024, 2, 29, 23, 59, 59, tzinfo=dt.UTC),
        ]

        forwarded_cursor = await settle(
            mode,
            driver.select_to_arrow("SELECT NULL AS id", schema_hints={"id": "int64"}),
        )
        assert forwarded_cursor.to_arrow_table().schema.field("id").type == pa.int64()

        for bad_schema in (
            {"v": "unsupported_type"},
            pa.schema([("v", pa.list_(pa.int64()))]),
            "int64",
        ):
            with pytest.raises((ValueError, InterfaceError)):
                await settle(mode, driver.select_to_arrow("SELECT 1 AS v", schema=bad_schema))
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_driver_select_to_arrow_preserves_legacy_client_double(
    mode: Literal["sync", "async"],
) -> None:
    """Drivers omit `schema` when invoking `_client` doubles unless a schema is explicitly supplied."""
    client_cls: Any = {"sync": SyncSQLiteClient, "async": AsyncSQLiteClient}[mode]
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    double = _LegacyArrowClientDouble(client_cls(":memory:"))
    driver = driver_cls(_client=double)
    try:
        cursor = await settle(mode, driver.select_to_arrow("SELECT 1 AS id, 'ok' AS label"))
        assert cursor.to_pylist() == [{"id": 1, "label": "ok"}]
        assert double.calls == [("SELECT 1 AS id, 'ok' AS label", None)]
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_mid_iteration_cancelled_fetch_leaves_driver_and_cursor_clean(
    mode: Literal["sync", "async"],
) -> None:
    """Cancelling an active fetch mid-iteration resets cursor state so subsequent driver and cursor queries succeed."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    driver = driver_cls()
    sql = (
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < COALESCE(?2, 3)) "
        "SELECT ?1 AS tag, x FROM c"
    )
    try:
        cursor = driver.cursor()
        await settle(mode, cursor.execute(sql, ("seed", 3)))
        first_row = await settle(mode, cursor.fetchone())
        assert first_row == ("seed", 1)

        if mode == "sync":
            client = driver._require_client()
            cancel_error = threading.Event()

            def _cancel_later() -> None:
                cancel_error.wait(0.05)
                while not cancel_error.is_set():
                    client.cancel()
                    cancel_error.wait(0.01)

            canceller = threading.Thread(target=_cancel_later, daemon=True)
            canceller.start()
            with pytest.raises(DatabaseError):
                driver.select_to_arrow(sql, ("cancelled", 10_000_000))
            cancel_error.set()
            canceller.join(timeout=2.0)
        else:
            started = asyncio.Event()

            async def _run_cursor_query() -> Any:
                started.set()
                return await cursor.execute(sql, ("cancelled", 10_000_000))

            task = asyncio.create_task(_run_cursor_query())
            await asyncio.wait_for(started.wait(), timeout=5.0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert cursor.description is None
            assert cursor.rowcount == -1

            arrow_started = asyncio.Event()

            async def _run_arrow_query() -> Any:
                arrow_started.set()
                return await driver.select_to_arrow(sql, ("cancelled_arrow", 10_000_000))

            arrow_task = asyncio.create_task(_run_arrow_query())
            await asyncio.wait_for(arrow_started.wait(), timeout=5.0)
            arrow_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await arrow_task

        await settle(mode, cursor.execute(sql))
        assert await settle(mode, cursor.fetchall()) == [(None, 1), (None, 2), (None, 3)]
        assert await settle(mode, driver.execute_tuples("SELECT 42")) == [(42,)]
        clean_arrow = await settle(
            mode,
            driver.select_to_arrow(sql, schema={"tag": "utf8", "x": "int64"}),
        )
        assert clean_arrow.to_arrow_table().num_rows == 3
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_sqlite_pipeline_exit_contract(
    tmp_path: Path,
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """SQLite pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="CREATE TABLE pipeline_exit (id INTEGER PRIMARY KEY, label TEXT)",
        insert="INSERT INTO pipeline_exit VALUES (?, ?)",
        select="SELECT id, label FROM pipeline_exit ORDER BY id",
    )
    config = SQLiteConfig(database=tmp_path / f"pipe_{mode}_{scenario}.db")
    if mode == "sync":
        driver = SyncSQLiteDriver(config)
        observer = SyncSQLiteDriver(config)
        try:
            run_sync_pipeline_exit(driver, scenario, sql, observer=observer)
        finally:
            observer.close()
            driver.close()
        return
    async_driver = AsyncSQLiteDriver(config)
    async_observer = AsyncSQLiteDriver(config)
    try:
        await run_async_pipeline_exit(async_driver, scenario, sql, observer=async_observer)
    finally:
        await async_observer.close()
        await async_driver.close()


def test_sqlite_driver_module_split_import_parity() -> None:
    """SQLite package, driver barrel, _sync, and _async expose identical driver classes."""
    assert sqlite_pkg.SyncSQLiteDriver is sqlite_driver_mod.SyncSQLiteDriver
    assert sqlite_driver_mod.SyncSQLiteDriver is sqlite_sync_mod.SyncSQLiteDriver
    assert sqlite_pkg.AsyncSQLiteDriver is sqlite_driver_mod.AsyncSQLiteDriver
    assert sqlite_driver_mod.AsyncSQLiteDriver is sqlite_async_mod.AsyncSQLiteDriver


@pytest.mark.parametrize(
    ("driver_cls", "client_attr"),
    [
        pytest.param(SyncSQLiteDriver, "SyncSQLiteClient", id="sync"),
        pytest.param(AsyncSQLiteDriver, "AsyncSQLiteClient", id="async"),
    ],
)
def test_sqlite_driver_open_in_memory_and_loose_config_coercion(
    monkeypatch: pytest.MonkeyPatch,
    driver_cls: type[SyncSQLiteDriver] | type[AsyncSQLiteDriver],
    client_attr: str,
) -> None:
    """Verify default in-memory open and loose config field types coerce identically before native construction."""
    captured: list[dict[str, Any]] = []

    class _FakeClient:
        in_transaction = False
        last_statement_rowid: int | None = None

        def fetch_dict(self, sql: str, params: Any = None) -> Any:
            return None

        def fetch_dicts(self, sql: str, params: Any = None) -> Any:
            return []

        def fetch_rows(self, sql: str, params: Any = None, *, list_names: bool = False) -> Any:
            return ([], [] if list_names else ())

        def fetch_structs(
            self,
            sql: str,
            params: Any,
            schema_type: type[Any],
            *,
            json_decode_mode: str = "decode",
            return_raw_on_mismatch: bool = False,
        ) -> Any:
            return []

        def fetch_value(self, sql: str, params: Any = None) -> Any:
            return None

        def execute_dml(self, sql: str, params: Any = None) -> Any:
            return (0, None)

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            return None

        def close(self) -> None:
            return None

    def _capture_client(**kwargs: Any) -> _FakeClient:
        captured.append(kwargs)
        return _FakeClient()

    fake_mod = SimpleNamespace(**{client_attr: _capture_client})
    monkeypatch.setattr(_SQLiteDriverBase, "_load_native_module", staticmethod(lambda: fake_mod))

    driver_cls(SQLiteConfig())
    assert captured[-1] == {
        "path": ":memory:",
        "wal_mode": True,
        "synchronous": "NORMAL",
        "mmap_size": 268_435_456,
        "busy_timeout_ms": 5000,
        "max_readers": 8,
        "foreign_keys": True,
        "enable_jsonb": True,
    }

    loose = SQLiteConfig(
        mmap_size=cast("Any", "4096"),
        max_readers=cast("Any", 4.0),
        busy_timeout_ms=cast("Any", 2500.0),
        wal_mode=cast("Any", 0),
        foreign_keys=cast("Any", 1),
        enable_jsonb=cast("Any", 0),
    )
    driver_cls(loose)
    assert captured[-1] == {
        "path": ":memory:",
        "wal_mode": False,
        "synchronous": "NORMAL",
        "mmap_size": 4096,
        "busy_timeout_ms": 2500,
        "max_readers": 4,
        "foreign_keys": True,
        "enable_jsonb": False,
    }
    assert type(captured[-1]["mmap_size"]) is int
    assert type(captured[-1]["max_readers"]) is int
    assert type(captured[-1]["busy_timeout_ms"]) is int
    assert captured[-1]["wal_mode"] is False
    assert captured[-1]["foreign_keys"] is True
    assert captured[-1]["enable_jsonb"] is False

    bad = SQLiteConfig(mmap_size=cast("Any", "not-an-int"))
    with pytest.raises(ValueError, match="invalid literal for int"):
        driver_cls(bad)


@pytest.mark.parametrize(
    ("url", "expected_path", "expect_shared_pool_key"),
    [
        pytest.param(
            "sqlite:///file:mem_shared?mode=memory&cache=shared",
            "file:mem_shared?mode=memory&cache=shared",
            True,
            id="named_file_shared_memory",
        ),
        pytest.param(
            "sqlite:///file::memory:?cache=shared",
            "file::memory:?cache=shared",
            True,
            id="colon_memory_shared",
        ),
        pytest.param(
            "sqlite:///?mode=memory&cache=shared",
            "file::memory:?mode=memory&cache=shared",
            True,
            id="bare_query_shared_memory",
        ),
        pytest.param(
            "sqlite:///mem_bare?mode=memory&cache=shared",
            "file:mem_bare?mode=memory&cache=shared",
            True,
            id="bare_name_shared_memory",
        ),
        pytest.param(
            "sqlite:///file:mem_iso?mode=memory",
            "file:mem_iso?mode=memory",
            False,
            id="isolated_memory_uri",
        ),
    ],
)
def test_sqlite_config_shared_in_memory_uri_parsing(
    url: str,
    expected_path: str,
    expect_shared_pool_key: bool,
) -> None:
    """Parse shared and isolated in-memory SQLite URIs into normalized config paths and pool keys."""
    cfg = SQLiteConfig.from_url(url)
    assert cfg.path == expected_path
    assert cfg.is_in_memory is True
    assert (cfg.pool_key() is not None) is expect_shared_pool_key


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_select_routes_msgspec_struct_and_single_row_hydration(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`select(schema_type=Struct)` uses native `fetch_structs` and `select_one*` hydrates only one row."""

    class ItemStruct(msgspec.Struct, frozen=True, gc=False):
        id: int
        name: str

    @dataclass(frozen=True)
    class ItemData:
        id: int
        name: str

    driver_cls: Any = SyncSQLiteDriver if mode == "sync" else AsyncSQLiteDriver
    driver = driver_cls(SQLiteConfig(path=":memory:"))
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER, name TEXT)"))
        await settle(mode, driver.execute_many("INSERT INTO items VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")]))

        fetch_structs_calls = 0
        orig_fetch_structs = driver._fetch_structs

        def _spy_fetch_structs(*args: Any, **kwargs: Any) -> Any:
            nonlocal fetch_structs_calls
            fetch_structs_calls += 1
            return orig_fetch_structs(*args, **kwargs)

        monkeypatch.setattr(driver, "_fetch_structs", _spy_fetch_structs)
        structs = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=ItemStruct))
        assert fetch_structs_calls == 1
        assert structs == [ItemStruct(1, "a"), ItemStruct(2, "b"), ItemStruct(3, "c")]

        extra_col = await settle(
            mode, driver.select("SELECT id, name, 99 AS extra FROM items ORDER BY id", schema_type=ItemStruct)
        )
        assert fetch_structs_calls == 2
        assert extra_col == [ItemStruct(1, "a"), ItemStruct(2, "b"), ItemStruct(3, "c")]

        dc_rows = await settle(mode, driver.select("SELECT id, name FROM items ORDER BY id", schema_type=ItemData))
        assert fetch_structs_calls == 2
        assert dc_rows == [ItemData(1, "a"), ItemData(2, "b"), ItemData(3, "c")]

        hydrated_lengths: list[int] = []
        orig_hydrate = driver_cls.hydrate_rows

        def _spy_hydrate(self_drv: Any, rows: Any, cols: Any, schema_type: Any = None) -> Any:
            hydrated_lengths.append(len(rows))
            return orig_hydrate(self_drv, rows, cols, schema_type)

        monkeypatch.setattr(driver_cls, "hydrate_rows", _spy_hydrate)
        first = await settle(mode, driver.select_one("SELECT id, name FROM items ORDER BY id", schema_type=ItemStruct))
        first_opt = await settle(
            mode, driver.select_one_or_none("SELECT id, name FROM items ORDER BY id", schema_type=ItemData)
        )
        assert first == ItemStruct(1, "a")
        assert first_opt == ItemData(1, "a")
        assert hydrated_lengths == [1, 1]
    finally:
        await settle(mode, driver.close())


class _SqliteInnerStruct(msgspec.Struct, frozen=True):
    x: int


class _SqliteRenamedStruct(msgspec.Struct, frozen=True, rename="camel"):
    item_id: int


class _SqliteNestedStruct(msgspec.Struct, frozen=True):
    inner: _SqliteInnerStruct


class _SqliteStrictStruct(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    id: int


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_select_returning_mismatch_executes_once(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`INSERT ... RETURNING` with mismatched columns hydrates from the single `fetch_structs` execution."""

    class ItemStruct(msgspec.Struct, frozen=True):
        id: int
        name: str

    driver_cls: Any = SyncSQLiteDriver if mode == "sync" else AsyncSQLiteDriver
    driver = driver_cls(SQLiteConfig(path=":memory:"))
    try:
        await settle(mode, driver.execute("CREATE TABLE items (id INTEGER, name TEXT)"))
        fetch_structs_calls: list[bool] = []
        fetch_rows_calls = 0
        orig_fetch_structs = driver._fetch_structs
        orig_fetch_rows = driver._fetch_rows

        def _spy_structs(*args: Any, **kwargs: Any) -> Any:
            fetch_structs_calls.append(bool(kwargs.get("return_raw_on_mismatch")))
            return orig_fetch_structs(*args, **kwargs)

        def _spy_rows(*args: Any, **kwargs: Any) -> Any:
            nonlocal fetch_rows_calls
            fetch_rows_calls += 1
            return orig_fetch_rows(*args, **kwargs)

        monkeypatch.setattr(driver, "_fetch_structs", _spy_structs)
        monkeypatch.setattr(driver, "_fetch_rows", _spy_rows)
        inserted = await settle(
            mode,
            driver.select(
                "INSERT INTO items VALUES (1, 'once') RETURNING id, name, 99 AS extra",
                schema_type=ItemStruct,
            ),
        )
        assert inserted == [ItemStruct(1, "once")]
        assert fetch_structs_calls == [True]
        assert fetch_rows_calls == 0
        assert await settle(mode, driver.select_value("SELECT count(*) FROM items")) == 1
    finally:
        await settle(mode, driver.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    ("schema_type", "raw_result", "expected"),
    [
        pytest.param(_SqliteRenamedStruct, ([(5,)], ("itemId",)), [_SqliteRenamedStruct(item_id=5)], id="renamed"),
        pytest.param(
            _SqliteNestedStruct,
            ([({"x": 2},)], ("inner",)),
            [_SqliteNestedStruct(inner=_SqliteInnerStruct(x=2))],
            id="nested",
        ),
        pytest.param(_SqliteStrictStruct, ([(8,)], ("id",)), [_SqliteStrictStruct(id=8)], id="forbid-unknown"),
    ],
)
async def test_sqlite_select_skips_fetch_structs_for_ineligible_schemas(
    mode: Literal["sync", "async"],
    schema_type: type[Any],
    raw_result: tuple[list[tuple[Any, ...]], tuple[str, ...]],
    expected: list[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Renamed, nested, and forbid_unknown_fields structs bypass SQLite native `fetch_structs`."""
    driver_cls: Any = SyncSQLiteDriver if mode == "sync" else AsyncSQLiteDriver
    driver = driver_cls(SQLiteConfig(path=":memory:"))
    try:
        rows_calls = 0

        def _forbid_structs(*_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("fetch_structs must not be called")

        def _fake_rows(*_args: Any, **_kwargs: Any) -> Any:
            nonlocal rows_calls
            rows_calls += 1
            if mode == "async":

                async def _coro() -> Any:
                    return raw_result

                return _coro()
            return raw_result

        monkeypatch.setattr(driver, "_fetch_structs", _forbid_structs)
        monkeypatch.setattr(driver, "_fetch_rows", _fake_rows)
        assert await settle(mode, driver.select("SELECT 1", schema_type=schema_type)) == expected
        assert rows_calls == 1
    finally:
        await settle(mode, driver.close())
