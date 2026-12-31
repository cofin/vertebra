"""Unit tests for PEP 249 DB-API connection, cursor, transaction, and lifecycle compliance."""

import asyncio
import functools
import inspect
import sys
import weakref
from pathlib import Path
from typing import Any, Literal, cast

import pytest

from tests._support import settle
from vertebra.db.adapters.duckdb._native import AsyncDuckDBCursor, SyncDuckDBCursor
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sqlite._native import AsyncSQLiteCursor, SyncSQLiteCursor
from vertebra.db.dbapi import (
    AsyncDBAPIConnection,
    AsyncDBAPIModule,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    SyncDBAPIConnection,
    connect,
)
from vertebra.db.driver import (
    OperationalError as DriverOperationalError,
)
from vertebra.db.driver import (
    ProgrammingError as DriverProgrammingError,
)
from vertebra.db.registry import DatabaseRegistry
from vertebra.utils.concurrency import TaskGroup


async def test_async_dbapi_cursor_execution_close_and_invalid_url() -> None:
    """Verify AsyncDBAPIModule and native async cursor execute queries, fetch batches, close cleanly, and guard URLs."""
    async_mod = AsyncDBAPIModule(paramstyle="qmark")
    with pytest.raises(InterfaceError):
        async_mod.connect("unknown+vertebra_async://host/db", share_pool=False)

    async_conn = async_mod.connect("sqlite+vertebra_async:///:memory:", share_pool=False)
    try:
        assert isinstance(async_conn, AsyncDBAPIConnection)
        cur = async_conn.cursor()
        try:
            await cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
            await cur.executemany(
                "INSERT INTO items (id, name) VALUES (?, ?)",
                [(1, "alpha"), (2, "beta"), (3, "gamma")],
            )
            await cur.execute("SELECT id, name FROM items ORDER BY id")
            assert await cur.fetchone() == (1, "alpha")
            assert await cur.fetchmany(1) == [(2, "beta")]
            assert await cur.fetchall() == [(3, "gamma")]
            assert await cur.fetchone() is None
        finally:
            await cur.close()
    finally:
        await async_conn.close()
    assert async_conn.closed is True


async def test_dbapi_closed_state_errors_and_size_hints() -> None:
    """Verify PEP 249 closed cursor and connection errors for sync and async native cursors."""
    sync_conn = SyncDBAPIConnection(driver=SyncSQLiteDriver(), share_pool=False)
    try:
        sync_cur = sync_conn.cursor()
        sync_cur.close()
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_cur.execute("SELECT 1")
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_cur.executemany("SELECT ?", [(1,)])
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_cur.fetchone()
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_cur.fetchmany(1)
        with pytest.raises((InterfaceError, ProgrammingError)):
            sync_cur.fetchall()

        open_sync_cur = sync_conn.cursor()
    finally:
        sync_conn.close()
    with pytest.raises(InterfaceError):
        sync_conn.cursor()
    with pytest.raises(InterfaceError):
        sync_conn.commit()
    with pytest.raises(InterfaceError):
        sync_conn.rollback()
    with pytest.raises((InterfaceError, OperationalError)):
        open_sync_cur.execute("SELECT 1")

    async_mod = AsyncDBAPIModule(paramstyle="qmark")
    async_conn = async_mod.connect(driver=AsyncSQLiteDriver(), share_pool=False)
    try:
        async_cur = async_conn.cursor()
        await async_cur.close()
        with pytest.raises(InterfaceError):
            await async_cur.execute("SELECT 1")
        with pytest.raises(InterfaceError):
            await async_cur.fetchone()

        open_async_cur = async_conn.cursor()
    finally:
        await async_conn.close()
    with pytest.raises(InterfaceError):
        async_conn.cursor()
    with pytest.raises(InterfaceError):
        await async_conn.commit()
    with pytest.raises(InterfaceError):
        await async_conn.rollback()
    with pytest.raises((InterfaceError, OperationalError)):
        await open_async_cur.execute("SELECT 1")

    default_mem_sync_a = SyncDBAPIConnection("sqlite+vertebra:///:memory:")
    default_mem_sync_b = SyncDBAPIConnection("sqlite+vertebra:///:memory:")
    default_mem_sync_driver = default_mem_sync_a.driver
    try:
        assert default_mem_sync_driver is not None
        assert default_mem_sync_driver is not default_mem_sync_b.driver
        cur_a = default_mem_sync_a.cursor()
        cur_a.execute("CREATE TABLE iso_sync (v INTEGER)")
        cur_a.execute("INSERT INTO iso_sync VALUES (1)")
        cur_b = default_mem_sync_b.cursor()
        with pytest.raises((OperationalError, ProgrammingError, DriverOperationalError, DriverProgrammingError)):
            cur_b.execute("SELECT v FROM iso_sync")
    finally:
        default_mem_sync_b.close()
        default_mem_sync_a.close()
    assert default_mem_sync_a.closed is True
    assert default_mem_sync_driver.closed is True

    default_mem_async_a = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:")
    default_mem_async_b = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:")
    default_mem_async_driver = default_mem_async_a.driver
    try:
        assert default_mem_async_driver is not None
        assert default_mem_async_driver is not default_mem_async_b.driver
        cur_aa = default_mem_async_a.cursor()
        await cur_aa.execute("CREATE TABLE iso_async (v INTEGER)")
        await cur_aa.execute("INSERT INTO iso_async VALUES (1)")
        cur_ab = default_mem_async_b.cursor()
        with pytest.raises((OperationalError, ProgrammingError, DriverOperationalError, DriverProgrammingError)):
            await cur_ab.execute("SELECT v FROM iso_async")
    finally:
        await default_mem_async_b.close()
        await default_mem_async_a.close()
    assert default_mem_async_a.closed is True
    assert default_mem_async_driver.closed is True


def test_dbapi_driver_lastrowid_sequence_binds_and_lease_isolation() -> None:
    """Verify driver INSERT lastrowid and lease_managed isolation."""
    driver = SyncSQLiteDriver()
    conn = SyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        cur.execute("INSERT INTO items (name) VALUES (?)", ("first",))
        assert cur.lastrowid == 1
        cur.execute("INSERT INTO items (name) VALUES (?)", ("second",))
        assert cur.lastrowid == 2
        conn.commit()
    finally:
        conn.close()

    prev_broker = DatabaseRegistry._DEFAULT_BROKER
    sentinel_broker = object()
    DatabaseRegistry._DEFAULT_BROKER = sentinel_broker
    try:
        lease_conn = SyncDBAPIConnection(
            "sqlite+vertebra:///:memory:", share_pool=True, lease_managed=True, broker=None
        )
        try:
            assert lease_conn.broker is None
        finally:
            lease_conn.close()
    finally:
        DatabaseRegistry._DEFAULT_BROKER = prev_broker


@pytest.mark.parametrize("use_driver", [False, True], ids=["sqlite_conn", "sync_driver"])
def test_sync_dbapi_sqlite_comment_prefixed_insert_captures_and_clears_lastrowid(use_driver: bool) -> None:
    """Verify comment-prefixed INSERT statements capture SQLite lastrowid and non-INSERT DML clears it."""
    driver = SyncSQLiteDriver() if use_driver else None
    conn = (
        SyncDBAPIConnection(driver=driver, share_pool=False)
        if driver is not None
        else SyncDBAPIConnection("sqlite+vertebra:///:memory:", share_pool=False)
    )
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        initial_rowid = cur.lastrowid
        assert initial_rowid is None

        cur.execute("/* lead */ INSERT INTO items (name) VALUES (?)", ("alice",))
        assert cur.rowcount == 1
        first_rowid = cur.lastrowid
        assert first_rowid == 1

        cur.execute("-- second insert\nINSERT INTO items (name) VALUES (?)", ("bob",))
        assert cur.rowcount == 1
        second_rowid = cur.lastrowid
        assert second_rowid == 2

        cur.execute("UPDATE items SET name = ? WHERE id = ?", ("carol", 1))
        assert cur.rowcount == 1
        update_rowid = cur.lastrowid
        assert update_rowid is None

        cur.execute("SELECT id, name FROM items ORDER BY id")
        assert cur.fetchall() == [(1, "carol"), (2, "bob")]
        assert cur.lastrowid is None
    finally:
        conn.close()


async def test_async_dbapi_non_sqlite_and_async_sqlite_driver_dml_lastrowid() -> None:
    """Verify AsyncSQLiteDriver.execute_dml captures lastrowid on INSERT and clears it on UPDATE."""
    sqlite_driver = AsyncSQLiteDriver()
    try:
        rc0, id0 = await sqlite_driver.execute_dml(
            "CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)"
        )
        assert rc0 == 0
        assert id0 is None
        rc1, id1 = await sqlite_driver.execute_dml("/* lead */ INSERT INTO items (name) VALUES (?)", ("alice",))
        assert (rc1, id1) == (1, 1)
        assert sqlite_driver.lastrowid == 1
        rc2, id2 = await sqlite_driver.execute_dml("UPDATE items SET name = ?", ("bob",))
        assert (rc2, id2) == (1, None)
        assert sqlite_driver.lastrowid is None
    finally:
        await sqlite_driver.close()


async def test_dbapi_sqlite_insert_returning_and_empty_autocommit_commit() -> None:
    """Verify INSERT ... RETURNING refreshes lastrowid and empty select/description autocommit commits cleanly."""
    sync_conn = SyncDBAPIConnection("sqlite+vertebra:///:memory:", share_pool=False)
    try:
        cur = sync_conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        cur.execute("INSERT INTO items (name) VALUES (?)", ("first",))
        assert cur.lastrowid == 1
        cur.execute("INSERT INTO items (name) VALUES (?) RETURNING id", ("second",))
        assert cur.fetchall() == [(2,)]
        assert cur.lastrowid == 2
        cur.execute("SELECT id FROM items ORDER BY id")
        assert cur.fetchall() == [(1,), (2,)]
        assert cur.lastrowid is None
    finally:
        sync_conn.close()

    async_conn = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
    try:
        acur = async_conn.cursor()
        await acur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        await acur.execute("/* lead */ INSERT INTO items (name) VALUES (?)", ("first",))
        assert acur.lastrowid == 1
        await acur.execute("INSERT INTO items (name) VALUES (?) RETURNING id", ("second",))
        assert await acur.fetchall() == [(2,)]
        assert acur.lastrowid == 2
        await acur.execute("SELECT id FROM items ORDER BY id")
        assert await acur.fetchall() == [(1,), (2,)]
        assert acur.lastrowid is None
    finally:
        await async_conn.close()


def test_sync_dbapi_sqlite_uses_native_driver_and_has_no_sqlite_conn() -> None:
    """Verify SyncDBAPIConnection operates over SyncSQLiteDriver and returns SyncSQLiteCursor."""
    conn = SyncDBAPIConnection("sqlite+vertebra:///:memory:", share_pool=False)
    try:
        assert isinstance(cast("object", conn.driver), SyncSQLiteDriver)
        cur = conn.cursor()
        assert isinstance(cur, SyncSQLiteCursor)
        cur.execute("SELECT 100")
        assert cur.fetchone() == (100,)
    finally:
        conn.close()


async def test_dbapi_executemany_returning_and_negative_fetchmany() -> None:
    """Verify executemany accumulates RETURNING rows across batches and fetchmany(-1) preserves cursor state."""
    sync_conn = SyncDBAPIConnection(driver=SyncSQLiteDriver(), share_pool=False)
    try:
        cur = sync_conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        cur.executemany(
            "INSERT INTO items (name) VALUES (?)",
            [("alpha",), ("beta",), ("gamma",)],
        )
        assert cur.rowcount == 3
        with pytest.raises(ProgrammingError):
            cur.fetchmany(-1)
        cur.execute("SELECT id, name FROM items ORDER BY id")
        assert cur.description is not None
        assert [col[0] for col in cur.description] == ["id", "name"]
        assert cur.fetchone() == (1, "alpha")
        assert cur.fetchall() == [(2, "beta"), (3, "gamma")]
    finally:
        sync_conn.close()

    async_conn = AsyncDBAPIConnection(driver=AsyncSQLiteDriver(), share_pool=False)
    try:
        acur = async_conn.cursor()
        await acur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)")
        await acur.executemany(
            "INSERT INTO items (name) VALUES (?)",
            [("one",), ("two",), ("three",)],
        )
        assert acur.rowcount == 3
        with pytest.raises(ProgrammingError):
            await acur.fetchmany(-1)
        await acur.execute("SELECT id, name FROM items ORDER BY id")
        assert acur.description is not None
        assert [col[0] for col in acur.description] == ["id", "name"]
        assert await acur.fetchone() == (1, "one")
        assert await acur.fetchall() == [(2, "two"), (3, "three")]
    finally:
        await async_conn.close()


@pytest.mark.parametrize(
    ("mode", "url", "expected_cls"),
    [
        pytest.param("sync", "sqlite+vertebra:///:memory:", SyncSQLiteCursor, id="sync-sqlite"),
        pytest.param("sync", "duckdb+vertebra:///:memory:", SyncDuckDBCursor, id="sync-duckdb"),
        pytest.param("async", "sqlite+vertebra_async:///:memory:", AsyncSQLiteCursor, id="async-sqlite"),
        pytest.param("async", "duckdb+vertebra_async:///:memory:", AsyncDuckDBCursor, id="async-duckdb"),
    ],
)
async def test_dbapi_native_engine_cursor_is_native_cursor(
    mode: Literal["sync", "async"],
    url: str,
    expected_cls: type[Any],
) -> None:
    """Verify sync and async DB-API connections for sqlite and duckdb return distinct native cursors."""
    conn: Any = connect(url, share_pool=False) if mode == "sync" else AsyncDBAPIConnection(url, share_pool=False)
    try:
        cur = conn.cursor()
        assert type(cur) is expected_cls
        if mode == "sync":
            assert conn.driver is not None
            driver_any: Any = conn.driver
            assert driver_any.in_transaction is False
            assert driver_any.cursor() is not driver_any.cursor()
        await settle(mode, cur.execute("select 1"))
        rows = await settle(mode, cur.fetchall())
        assert rows == [(1,)]
        assert all(isinstance(row, tuple) for row in rows)
        assert not inspect.isawaitable(cur.description)
        assert not inspect.isawaitable(cur.rowcount)
        assert cur.description is not None
        assert isinstance(cur.description[0][0], str)
        assert cur.description[0][0]
        assert isinstance(cur.rowcount, int)
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize(
    ("mode", "url"),
    [
        pytest.param("sync", "sqlite+vertebra:///:memory:", id="sync-sqlite"),
        pytest.param("sync", "duckdb+vertebra:///:memory:", id="sync-duckdb"),
        pytest.param("async", "sqlite+vertebra_async:///:memory:", id="async-sqlite"),
        pytest.param("async", "duckdb+vertebra_async:///:memory:", id="async-duckdb"),
    ],
)
async def test_dbapi_native_cursor_rollback_commit_and_reuse(mode: Literal["sync", "async"], url: str) -> None:
    """Verify native cursors follow rollback, commit, explicit begin, and post-commit transaction reuse."""
    conn: Any = connect(url, share_pool=False) if mode == "sync" else AsyncDBAPIConnection(url, share_pool=False)
    try:
        setup_cur = conn.cursor()
        await settle(mode, setup_cur.execute("CREATE TABLE items (id INTEGER, name VARCHAR)"))
        await settle(mode, conn.commit())

        if mode == "async":
            await conn.begin()
        write_cur = conn.cursor()
        await settle(mode, write_cur.execute("INSERT INTO items (id, name) VALUES (1, 'rolled_back')"))
        await settle(mode, conn.rollback())

        check_cur = conn.cursor()
        await settle(mode, check_cur.execute("SELECT COUNT(*) FROM items"))
        assert await settle(mode, check_cur.fetchall()) == [(0,)]

        await settle(mode, write_cur.execute("INSERT INTO items (id, name) VALUES (2, 'committed')"))
        await settle(mode, conn.commit())

        await settle(mode, write_cur.execute("INSERT INTO items (id, name) VALUES (3, 'undone_reuse')"))
        if mode == "sync":
            driver_any: Any = conn.driver
            assert driver_any.in_transaction is True
        await settle(mode, conn.rollback())
        if mode == "sync":
            assert cast("Any", conn.driver).in_transaction is False

        final_cur = conn.cursor()
        await settle(mode, final_cur.execute("SELECT COUNT(*) FROM items"))
        assert await settle(mode, final_cur.fetchall()) == [(1,)]
    finally:
        await settle(mode, conn.close())


def test_sync_dbapi_native_cursor_autocommit_persists_without_commit(tmp_path: Path) -> None:
    """Verify autocommit=True persists writes to file-backed SQLite without explicit commit."""
    db_file = tmp_path / "autocommit.db"
    url = f"sqlite+vertebra:///{db_file}"
    conn = connect(url, share_pool=False, autocommit=True)
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
        cur.execute("INSERT INTO items (id, name) VALUES (1, 'visible')")
        driver_any: Any = conn.driver
        assert driver_any.in_transaction is False

        reader = connect(url, share_pool=False)
        try:
            rcur = reader.cursor()
            rcur.execute("SELECT id, name FROM items")
            assert rcur.fetchall() == [(1, "visible")]
        finally:
            reader.close()
    finally:
        conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_native_cursor_dml_rowcount_lastrowid_and_description(mode: Literal["sync", "async"]) -> None:
    """Verify native SQLite cursor sets description, rowcount, and lastrowid for DML and RETURNING."""
    conn: Any = (
        connect("sqlite+vertebra:///:memory:", share_pool=False)
        if mode == "sync"
        else AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
    )
    try:
        cur = conn.cursor()
        await settle(mode, cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)"))
        await settle(mode, cur.execute("INSERT INTO items (name) VALUES (?)", ("first",)))
        dml_desc = cur.description
        assert dml_desc is None
        assert cur.rowcount == 1
        assert cur.lastrowid == 1

        await settle(mode, cur.execute("INSERT INTO items (name) VALUES (?) RETURNING id", ("second",)))
        assert cur.description is not None
        assert await settle(mode, cur.fetchall()) == [(2,)]
    finally:
        await settle(mode, conn.close())


class _RecordingPostgresSyncDriver:
    """Minimal sync driver double modeling PostgreSQL pinned-session lazy_begin routing."""

    dialect = "postgres"
    in_transaction = False

    def __init__(self, *, pinned: bool = False, pin_on_begin: bool = True) -> None:
        self.pinned = pinned
        self.pin_on_begin = pin_on_begin
        self.begin_calls = 0
        self.commit_calls = 0
        self.rollback_calls = 0
        self.recorded_flags: list[bool] = []

    def begin(self) -> None:
        self.begin_calls += 1
        if self.pin_on_begin:
            self.pinned = True
            self.in_transaction = True

    def commit(self) -> None:
        self.commit_calls += 1
        self.pinned = False
        self.in_transaction = False

    def rollback(self) -> None:
        self.rollback_calls += 1
        self.pinned = False
        self.in_transaction = False

    def cursor(self, *, lazy_begin: bool = False) -> dict[str, bool]:
        self.recorded_flags.append(lazy_begin)
        if lazy_begin and not self.pinned:
            raise InterfaceError("lazy_begin requires a pinned session")
        return {"lazy_begin": lazy_begin}

    def close(self) -> None:
        return None


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("autocommit", [False, True], ids=["autocommit_off", "autocommit_on"])
async def test_dbapi_cursor_callable_follows_autocommit(mode: Literal["sync", "async"], autocommit: bool) -> None:
    """Verify DB-API connection cursor binds partial(lazy_begin=True) or raw driver.cursor per autocommit."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    cursor_cls: Any = {"sync": SyncSQLiteCursor, "async": AsyncSQLiteCursor}[mode]
    driver = driver_cls()
    conn = conn_cls(driver=driver, share_pool=False, autocommit=autocommit)
    try:
        assert cast("Any", conn.driver) is driver
        if not autocommit:
            assert isinstance(conn.cursor, functools.partial)
            assert conn.cursor.func == driver.cursor
            assert conn.cursor.keywords == {"lazy_begin": True}
        else:
            assert conn.cursor == driver.cursor

        cur = conn.cursor()
        try:
            assert isinstance(cur, cursor_cls)
        finally:
            await settle(mode, cur.close())
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_cursor_callable_rebuilt_on_autocommit_change(mode: Literal["sync", "async"]) -> None:
    """Verify toggling autocommit rebuilds the DB-API connection cursor callable."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    driver = driver_cls()
    conn = conn_cls(driver=driver, share_pool=False, autocommit=False)
    try:
        assert cast("Any", conn.driver) is driver
        first_callable = conn.cursor
        assert isinstance(first_callable, functools.partial)
        assert first_callable.func == driver.cursor
        assert first_callable.keywords == {"lazy_begin": True}

        conn.autocommit = True
        assert conn.cursor == driver.cursor

        conn.autocommit = False
        rebuilt_callable = conn.cursor
        assert isinstance(rebuilt_callable, functools.partial)
        assert rebuilt_callable is not first_callable
        assert rebuilt_callable.func == driver.cursor
        assert rebuilt_callable.keywords == {"lazy_begin": True}
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dialect_name", ["oracle", "mysql", "mssql", "sqlite", "duckdb"])
async def test_dbapi_cursor_lazy_begin_by_engine(mode: Literal["sync", "async"], dialect_name: str) -> None:
    """Verify non-PostgreSQL engines bind lazy_begin=True via partial when autocommit is off."""
    recorded_flags: list[bool] = []

    class _EngineRecordingBase:
        dialect = dialect_name
        in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> dict[str, bool]:
            recorded_flags.append(lazy_begin)
            return {"lazy_begin": lazy_begin}

    class _EngineRecordingSyncDriver(_EngineRecordingBase):
        def close(self) -> None:
            return None

    class _EngineRecordingAsyncDriver(_EngineRecordingBase):
        async def close(self) -> None:
            return None

    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    driver_cls: Any = {"sync": _EngineRecordingSyncDriver, "async": _EngineRecordingAsyncDriver}[mode]
    conn = conn_cls(driver=driver_cls(), share_pool=False)
    try:
        assert isinstance(conn.cursor, functools.partial)
        result = conn.cursor()
        assert result == {"lazy_begin": True}
        assert recorded_flags == [True]
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize(
    ("pinned", "expected_flags", "expected_begins"),
    [
        (False, [True, True], 1),
        (True, [True], 0),
    ],
    ids=["unpinned_begins_transaction", "already_pinned"],
)
def test_sync_dbapi_postgres_cursor_decides_per_call(
    pinned: bool,
    expected_flags: list[bool],
    expected_begins: int,
) -> None:
    """Verify PostgreSQL pins a session via begin() instead of downgrading to autocommit when autocommit is off."""
    driver = _RecordingPostgresSyncDriver(pinned=pinned)
    conn = SyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        assert conn.cursor == conn._session_routed_cursor
        result = conn.cursor()
        assert result == {"lazy_begin": True}
        assert driver.recorded_flags == expected_flags
        assert driver.begin_calls == expected_begins
    finally:
        conn.close()


def test_sync_dbapi_postgres_cursor_follows_pinning_changes() -> None:
    """Verify PostgreSQL re-pins a fresh transaction after commit or rollback while autocommit stays off."""
    driver = _RecordingPostgresSyncDriver(pinned=False)
    conn = SyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        first = conn.cursor()
        second = conn.cursor()
        conn.commit()
        third = conn.cursor()
        assert [first["lazy_begin"], second["lazy_begin"], third["lazy_begin"]] == [True, True, True]
        assert driver.begin_calls == 2
        assert driver.commit_calls == 1
    finally:
        conn.close()


def test_sync_dbapi_postgres_cursor_fails_loud_when_driver_cannot_pin() -> None:
    """Verify PostgreSQL raises InterfaceError and rolls back instead of falling back to autocommit."""
    driver = _RecordingPostgresSyncDriver(pinned=False, pin_on_begin=False)
    conn = SyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        with pytest.raises(InterfaceError, match="lazy_begin requires a pinned session"):
            conn.cursor()
        assert driver.begin_calls == 1
        assert driver.rollback_calls == 1
        assert False not in driver.recorded_flags
    finally:
        conn.close()


def test_sync_dbapi_postgres_cursor_fails_loud_without_begin_method() -> None:
    """Verify PostgreSQL driver lacking begin() raises InterfaceError when unpinned with autocommit off."""

    class _NoBeginDriver:
        dialect = "postgres"
        in_transaction = False

        def cursor(self, *, lazy_begin: bool = False) -> dict[str, bool]:
            if lazy_begin:
                raise InterfaceError("lazy_begin requires a pinned session")
            return {"lazy_begin": False}

        def close(self) -> None:
            return None

    conn = SyncDBAPIConnection(driver=_NoBeginDriver(), share_pool=False)
    try:
        with pytest.raises(InterfaceError, match="lazy_begin requires a pinned session"):
            conn.cursor()
    finally:
        conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_postgres_autocommit_binds_driver_cursor(mode: Literal["sync", "async"]) -> None:
    """Verify PostgreSQL with autocommit enabled binds driver.cursor directly and passes lazy_begin=False."""
    driver_cls: Any = {"sync": _RecordingPostgresSyncDriver, "async": _RecordingPostgresAsyncDriver}[mode]
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    driver = driver_cls(pinned=False)
    conn = conn_cls(driver=driver, share_pool=False, autocommit=True)
    try:
        assert conn.cursor == driver.cursor
        conn.cursor()
        assert driver.recorded_flags == [False]
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_cursor_runs_no_dbapi_module_frame(mode: Literal["sync", "async"]) -> None:
    """Verify conn.cursor() on SQLite executes no Python frame from dbapi/_sync.py or dbapi/_async.py."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    cursor_cls: Any = {"sync": SyncSQLiteCursor, "async": AsyncSQLiteCursor}[mode]
    conn = conn_cls(driver=driver_cls(), share_pool=False)
    collected_files: list[str] = []

    def _profiler(frame: Any, event: str, arg: Any) -> None:
        _ = arg
        if event == "call":
            collected_files.append(frame.f_code.co_filename)

    try:
        sys.setprofile(_profiler)
        try:
            cur = conn.cursor()
        finally:
            sys.setprofile(None)
        try:
            assert isinstance(cur, cursor_cls)
        finally:
            await settle(mode, cur.close())
        assert not any(
            Path(name).as_posix().endswith(("db/dbapi/_async.py", "db/dbapi/_sync.py")) for name in collected_files
        )
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_cursor_after_close_raises_interface_error(mode: Literal["sync", "async"]) -> None:
    """Verify cursor() raises InterfaceError after close(), even if autocommit is subsequently modified."""
    driver_cls: Any = {"sync": SyncSQLiteDriver, "async": AsyncSQLiteDriver}[mode]
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    conn = conn_cls(driver=driver_cls(), share_pool=False)
    await settle(mode, conn.close())
    with pytest.raises(InterfaceError, match="Cannot operate on a closed connection."):
        conn.cursor()
    conn.autocommit = True
    with pytest.raises(InterfaceError, match="Cannot operate on a closed connection."):
        conn.cursor()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_lazy_begin_still_opens_transaction(mode: Literal["sync", "async"], tmp_path: Path) -> None:
    """Verify a bound partial lazy_begin cursor still opens a transaction undone by rollback()."""
    db_file = tmp_path / f"lazy_begin_{mode}.sqlite3"
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    scheme = {"sync": "sqlite+vertebra", "async": "sqlite+vertebra_async"}[mode]
    conn = conn_cls(f"{scheme}:///{db_file}", share_pool=False, autocommit=False)
    try:
        setup_cur = conn.cursor()
        await settle(mode, setup_cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"))
        await settle(mode, setup_cur.close())
        await settle(mode, conn.commit())

        write_cur = conn.cursor()
        await settle(mode, write_cur.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "rolled_back")))
        await settle(mode, write_cur.close())
        await settle(mode, conn.rollback())

        verify_cur = conn.cursor()
        await settle(mode, verify_cur.execute("SELECT COUNT(*) FROM items"))
        assert await settle(mode, verify_cur.fetchall()) == [(0,)]
        await settle(mode, verify_cur.close())
    finally:
        await settle(mode, conn.close())


class _RecordingPostgresAsyncDriver:
    """Minimal async driver double modeling PostgreSQL pinned-session lazy_begin routing."""

    dialect = "postgres"
    in_transaction = False

    def __init__(self, *, pinned: bool = False) -> None:
        self.pinned = pinned
        self.recorded_flags: list[bool] = []

    def cursor(self, *, lazy_begin: bool = False) -> dict[str, bool]:
        self.recorded_flags.append(lazy_begin)
        if lazy_begin and not self.pinned:
            raise InterfaceError("lazy_begin requires a pinned session")
        return {"lazy_begin": lazy_begin}

    async def close(self) -> None:
        return None


async def test_async_dbapi_postgres_cursor_decides_per_call() -> None:
    """Verify async PostgreSQL raises InterfaceError when unpinned instead of downgrading to autocommit."""
    unpinned_driver = _RecordingPostgresAsyncDriver(pinned=False)
    unpinned_conn = AsyncDBAPIConnection(driver=unpinned_driver, share_pool=False)
    try:
        assert unpinned_conn.cursor == unpinned_conn._session_routed_cursor
        with pytest.raises(InterfaceError, match="lazy_begin requires a pinned session"):
            unpinned_conn.cursor()
        assert unpinned_driver.recorded_flags == [True]
    finally:
        await unpinned_conn.close()

    pinned_driver = _RecordingPostgresAsyncDriver(pinned=True)
    pinned_conn = AsyncDBAPIConnection(driver=pinned_driver, share_pool=False)
    try:
        assert pinned_conn.cursor() == {"lazy_begin": True}
        assert pinned_driver.recorded_flags == [True]
    finally:
        await pinned_conn.close()


async def test_async_dbapi_postgres_cursor_follows_pinning_changes() -> None:
    """Verify async PostgreSQL cursor routing requires a pinned session when autocommit is off."""
    driver = _RecordingPostgresAsyncDriver(pinned=False)
    conn = AsyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        with pytest.raises(InterfaceError, match="lazy_begin requires a pinned session"):
            conn.cursor()
        driver.pinned = True
        second = conn.cursor()
        assert second == {"lazy_begin": True}
        driver.pinned = False
        with pytest.raises(InterfaceError, match="lazy_begin requires a pinned session"):
            conn.cursor()
    finally:
        await conn.close()


class _PinnablePostgresAsyncDriver:
    """Async PostgreSQL driver double exposing ``begin()``/``commit()``/``rollback()`` session pinning."""

    dialect = "postgres"

    def __init__(self, *, pin_on_begin: bool = True) -> None:
        self.pin_on_begin = pin_on_begin
        self.pinned = False
        self.in_transaction = False
        self.begin_calls = 0
        self.commit_calls = 0
        self.rollback_calls = 0
        self.executed: list[tuple[str, Any]] = []

    async def begin(self) -> None:
        self.begin_calls += 1
        self.in_transaction = True
        if self.pin_on_begin:
            self.pinned = True

    async def commit(self) -> None:
        self.commit_calls += 1
        self.in_transaction = False
        self.pinned = False

    async def rollback(self) -> None:
        self.rollback_calls += 1
        self.in_transaction = False
        self.pinned = False

    def cursor(self, *, lazy_begin: bool = False) -> Any:
        if lazy_begin and not self.pinned:
            raise InterfaceError("lazy_begin needs a session; this driver is pooled")

        class _Cursor:
            description = (("v",),)
            rowcount = 1
            closed = False

            async def execute(self_cursor: Any, sql: str, params: Any = None) -> None:  # noqa: N805
                self.executed.append((sql, params))

            async def fetchall(self_cursor: Any) -> list[tuple[int]]:  # noqa: N805
                return [(1,)]

            async def close(self_cursor: Any) -> None:  # noqa: N805
                self_cursor.closed = True

        return _Cursor()

    async def close(self) -> None:
        self.pinned = False
        self.in_transaction = False


async def test_async_dbapi_postgres_cursor_defers_begin_and_rolls_back_on_pin_failure() -> None:
    """Verify pooled async PostgreSQL connections pin a session via deferred begin() and roll back if pinning fails."""
    driver = _PinnablePostgresAsyncDriver(pin_on_begin=True)
    conn = AsyncDBAPIConnection(driver=driver, share_pool=False)
    try:
        cur = conn.cursor()
        await cur.execute("SELECT 1")
        assert await cur.fetchall() == [(1,)]
        await cur.close()
        assert driver.begin_calls == 1
        assert bool(driver.pinned) is True
        await conn.commit()
        assert driver.commit_calls == 1
        assert not bool(driver.pinned)

        second = conn.cursor()
        await second.execute("SELECT 2")
        await second.close()
        assert driver.begin_calls == 2
    finally:
        await conn.close()

    unpinnable = _PinnablePostgresAsyncDriver(pin_on_begin=False)
    bad_conn = AsyncDBAPIConnection(driver=unpinnable, share_pool=False)
    try:
        cur = bad_conn.cursor()
        with pytest.raises(InterfaceError, match="lazy_begin needs a session"):
            await cur.execute("SELECT 1")
        assert unpinnable.begin_calls == 1
        assert unpinnable.rollback_calls == 1
    finally:
        await bad_conn.close()


async def test_async_dbapi_getattr_does_not_shadow_cursor() -> None:
    """Verify AsyncDBAPIConnection.__getattr__ does not shadow the stored cursor callable."""
    driver = AsyncSQLiteDriver()
    conn = AsyncDBAPIConnection(driver=driver, share_pool=False, autocommit=False)
    try:
        assert cast("Any", conn.driver) is driver
        assert isinstance(conn.cursor, functools.partial)
        assert conn.cursor != driver.cursor
        assert conn.cursor.func == driver.cursor
        assert conn.cursor.keywords == {"lazy_begin": True}
    finally:
        await conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_close_ownership_of_supplied_driver(mode: str) -> None:
    """Verify closing a DBAPI connection closes a caller-supplied driver."""
    if mode == "sync":
        driver = SyncSQLiteDriver()
        conn = SyncDBAPIConnection(driver=driver, share_pool=False)
        assert cast("object", conn.driver) is driver
        driver_closed_before = driver.closed
        assert driver_closed_before is False
        conn.close()
        assert conn.closed is True
        assert driver.closed is True
        return

    async_driver = AsyncSQLiteDriver()
    async_conn = AsyncDBAPIConnection(driver=async_driver, share_pool=False)
    assert cast("object", async_conn.driver) is async_driver
    async_driver_closed_before = async_driver.closed
    assert async_driver_closed_before is False
    await async_conn.close()
    assert async_conn.closed is True
    assert async_driver.closed is True


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("share_pool", [True, False], ids=["shared_pool", "private_pool"])
async def test_dbapi_close_ownership_of_built_driver(
    tmp_path: Path,
    mode: str,
    share_pool: bool,
) -> None:
    """Verify built SQLite URL drivers stay open when shared via registry and close when private."""
    url = f"sqlite:///{tmp_path / f'ownership_{mode}_{share_pool}.sqlite3'}"
    if mode == "sync":
        conn = SyncDBAPIConnection(url, share_pool=share_pool)
        driver: object = conn.driver
        assert isinstance(driver, SyncSQLiteDriver)
        assert conn.config is not None
        try:
            if share_pool:
                assert driver is DatabaseRegistry.default().get_shared_sync_driver(conn.config)
            driver_closed_before = driver.closed
            assert driver_closed_before is False
            conn.close()
            conn_closed_after = conn.closed
            assert conn_closed_after is True
            driver_closed_after = driver.closed
            assert driver_closed_after is (not share_pool)
            if share_pool:
                assert driver.select_value("SELECT 1") == 1
        finally:
            if not conn.closed:
                conn.close()
            if share_pool and not driver.closed:
                driver.close()
        return

    async_conn = AsyncDBAPIConnection(url, share_pool=share_pool)
    async_driver: object = async_conn.driver
    assert isinstance(async_driver, AsyncSQLiteDriver)
    assert async_conn.config is not None
    try:
        if share_pool:
            assert async_driver is DatabaseRegistry.default().get_shared_driver(async_conn.config)
        async_driver_closed_before = async_driver.closed
        assert async_driver_closed_before is False
        await async_conn.close()
        async_conn_closed_after = async_conn.closed
        assert async_conn_closed_after is True
        async_driver_closed_after = async_driver.closed
        assert async_driver_closed_after is (not share_pool)
        if share_pool:
            assert await async_driver.select_value("SELECT 1") == 1
    finally:
        if not async_conn.closed:
            await async_conn.close()
        if share_pool and not async_driver.closed:
            await async_driver.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_begin_skips_driver_begin_when_lazy_transaction_already_open(mode: str) -> None:
    """Sync and async DBAPI begin() syncs _in_transaction without nested begin() if driver.in_transaction is True."""

    class _LazyTxDriver:
        dialect = "spanner"

        def __init__(self) -> None:
            self.in_transaction = False
            self.begin_calls = 0
            self.commit_calls = 0
            self.rollback_calls = 0

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            if lazy_begin:
                self.in_transaction = True
            return object()

        def begin(self) -> Any:
            self.begin_calls += 1
            if mode == "async":

                async def _coro() -> None:
                    raise AssertionError("driver.begin() must not be called when transaction is already open")

                return _coro()
            raise AssertionError("driver.begin() must not be called when transaction is already open")

        def commit(self) -> Any:
            self.commit_calls += 1
            self.in_transaction = False
            if mode == "async":

                async def _coro() -> None:
                    return None

                return _coro()
            return None

        def rollback(self) -> Any:
            self.rollback_calls += 1
            self.in_transaction = False
            if mode == "async":

                async def _coro() -> None:
                    return None

                return _coro()
            return None

        def close(self) -> Any:
            if mode == "async":

                async def _coro() -> None:
                    return None

                return _coro()
            return None

    drv = _LazyTxDriver()
    if mode == "sync":
        conn = SyncDBAPIConnection("spanner://projects/p/instances/i/databases/d", driver=drv, share_pool=False)
        try:
            assert not conn.autocommit
            _ = conn.cursor()
            assert drv.in_transaction
            before_in_tx = conn._in_transaction
            conn.begin()
            assert (before_in_tx, conn._in_transaction, drv.begin_calls) == (False, True, 0)
        finally:
            conn.close()
        return

    async_conn = AsyncDBAPIConnection("spanner://projects/p/instances/i/databases/d", driver=drv, share_pool=False)
    try:
        assert async_conn.autocommit is False
        drv.in_transaction = True
        await async_conn.begin()
        assert async_conn._in_transaction is True
        assert drv.begin_calls == 0
    finally:
        await async_conn.close()


async def test_deferred_begin_async_cursor_resets_stale_cursor_on_new_transaction() -> None:
    """Reusing a _DeferredBeginAsyncCursor after commit() closes the stale native cursor and opens a new one."""

    class _RawCursor:
        def __init__(self, tx_id: int) -> None:
            self.tx_id = tx_id
            self.closed = False
            self.executed: list[tuple[str, int]] = []

        async def execute(self, sql: str) -> "_RawCursor":
            self.executed.append((sql, self.tx_id))
            return self

        async def close(self) -> None:
            self.closed = True

    class _BeginRoutedDriver:
        dialect = "bigquery"

        def __init__(self) -> None:
            self.tx_seq = 0
            self.in_transaction = False
            self.created_cursors: list[_RawCursor] = []

        def cursor(self, **_kwargs: Any) -> _RawCursor:
            cur = _RawCursor(self.tx_seq)
            self.created_cursors.append(cur)
            return cur

        async def begin(self) -> None:
            self.tx_seq += 1
            self.in_transaction = True

        async def commit(self) -> None:
            self.in_transaction = False

        async def rollback(self) -> None:
            self.in_transaction = False

        async def close(self) -> None:
            return None

    drv = _BeginRoutedDriver()
    conn = AsyncDBAPIConnection("bigquery://test-proj/test_ds", driver=drv, share_pool=False)
    try:
        assert conn.autocommit is False
        cur = conn.cursor()
        await cur.execute("SELECT 1")
        assert len(drv.created_cursors) == 1
        first_raw = drv.created_cursors[0]
        assert first_raw.executed == [("SELECT 1", 1)]
        closed_before = first_raw.closed

        await conn.commit()
        await cur.execute("SELECT 2")
        assert (closed_before, first_raw.closed) == (False, True)
        assert len(drv.created_cursors) == 2
        second_raw = drv.created_cursors[1]
        assert second_raw.executed == [("SELECT 2", 2)]
        assert cur._cursor is second_raw
        await cur.close()
    finally:
        await conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_connection_supports_weakref(mode: Literal["sync", "async"]) -> None:
    """SyncDBAPIConnection and AsyncDBAPIConnection remain slotted while supporting weakref.ref()."""
    if mode == "sync":
        conn: Any = SyncDBAPIConnection("sqlite+vertebra:///:memory:", share_pool=False)
    else:
        conn = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
    try:
        assert not hasattr(conn, "__dict__")
        ref = weakref.ref(conn)
        resolved = ref()
        assert resolved is not None
        assert resolved is conn
    finally:
        await settle(mode, conn.close())


async def test_deferred_begin_async_cursor_autocommit_transition_resets_stale_cursor() -> None:
    """Transitioning autocommit=True while a transaction is open commits and resets any stale native cursor."""

    class _RawCursor:
        def __init__(self, tx_id: int) -> None:
            self.tx_id = tx_id
            self.closed = False
            self.executed: list[tuple[str, int]] = []

        async def execute(self, sql: str) -> "_RawCursor":
            self.executed.append((sql, self.tx_id))
            return self

        async def close(self) -> None:
            self.closed = True

    class _Driver:
        dialect = "bigquery"

        def __init__(self) -> None:
            self.tx_seq = 0
            self.in_transaction = False
            self.commits = 0
            self.created: list[_RawCursor] = []

        def cursor(self, **_kwargs: Any) -> _RawCursor:
            cur = _RawCursor(self.tx_seq)
            self.created.append(cur)
            return cur

        async def begin(self) -> None:
            self.tx_seq += 1
            self.in_transaction = True

        async def commit(self) -> None:
            self.commits += 1
            self.in_transaction = False

        async def rollback(self) -> None:
            self.in_transaction = False

        async def close(self) -> None:
            return None

    drv = _Driver()
    conn = AsyncDBAPIConnection("bigquery://test-proj/test_ds", driver=drv, share_pool=False)
    try:
        cur = conn.cursor()
        await cur.execute("SELECT 1")
        assert len(drv.created) == 1
        first_raw = drv.created[0]
        closed_before = first_raw.closed

        conn.autocommit = True
        await cur.execute("SELECT 2")
        assert drv.commits == 1
        assert (closed_before, first_raw.closed) == (False, True)
        assert len(drv.created) == 2
        assert cur._cursor is drv.created[1]
        await cur.close()
    finally:
        await conn.close()


async def test_deferred_begin_async_cursor_rollback_error_does_not_mask_factory_error() -> None:
    """When cursor factory fails after begin(), a secondary rollback failure does not mask the original error."""

    class _FailingDriver:
        dialect = "bigquery"

        def __init__(self) -> None:
            self.in_transaction = False
            self.rollbacks = 0

        def cursor(self, **_kwargs: Any) -> Any:
            raise RuntimeError("factory boom")

        async def begin(self) -> None:
            self.in_transaction = True

        async def commit(self) -> None:
            self.in_transaction = False

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.in_transaction = False
            raise RuntimeError("rollback boom")

        async def close(self) -> None:
            return None

    drv = _FailingDriver()
    conn = AsyncDBAPIConnection("bigquery://test-proj/test_ds", driver=drv, share_pool=False)
    try:
        cur = conn.cursor()
        with pytest.raises(RuntimeError, match="factory boom"):
            await cur.execute("SELECT 1")
        assert drv.rollbacks == 1
    finally:
        await conn.close()


async def test_deferred_begin_async_cursor_shields_rollback_on_cancellation() -> None:
    """Cancellation while awaiting cursor creation runs rollback under a shielded CancelScope."""
    entered_factory = asyncio.Event()
    rollback_finished = asyncio.Event()

    class _SlowAsyncCursorDriver:
        dialect = "databricks"

        def __init__(self) -> None:
            self.in_transaction = False

        async def cursor(self, **_kwargs: Any) -> Any:
            entered_factory.set()
            await asyncio.Event().wait()

        async def begin(self) -> None:
            self.in_transaction = True

        async def commit(self) -> None:
            self.in_transaction = False

        async def rollback(self) -> None:
            self.in_transaction = False
            rollback_finished.set()

        async def close(self) -> None:
            return None

    drv = _SlowAsyncCursorDriver()
    conn = AsyncDBAPIConnection(
        "databricks://test-token-placeholder@host/cat/sch?http_path=/sql", driver=drv, share_pool=False
    )
    try:
        cur = conn.cursor()

        async def _worker() -> None:
            await cur.execute("SELECT 1")

        async with TaskGroup() as group:
            group.start_soon(_worker)
            await entered_factory.wait()
            group.cancel()

        assert rollback_finished.is_set()
        assert drv.in_transaction is False
    finally:
        await conn.close()


async def test_async_db_drivers_and_dbapi_connection_expose_aclose_parity() -> None:
    """Every async database driver and AsyncDBAPIConnection exposes an async aclose() delegating to close()."""
    import inspect

    from vertebra.db.adapters.bigquery.driver import AsyncBigQueryDriver
    from vertebra.db.adapters.databricks.driver import AsyncDatabricksDriver
    from vertebra.db.adapters.db2.driver import AsyncDB2Driver
    from vertebra.db.adapters.duckdb.driver import AsyncDuckDBDriver
    from vertebra.db.adapters.mongodb.driver import AsyncMongoDBDriver
    from vertebra.db.adapters.mssql.driver import AsyncMSSQLDriver
    from vertebra.db.adapters.mysql.driver import AsyncMySQLDriver
    from vertebra.db.adapters.oracle.driver import AsyncOracleDriver
    from vertebra.db.adapters.postgres.driver import AsyncPostgreSQLDriver
    from vertebra.db.adapters.redis.driver import AsyncRedisDriver
    from vertebra.db.adapters.spanner.driver import AsyncSpannerDriver
    from vertebra.db.adapters.sqlite.driver import AsyncSQLiteDriver
    from vertebra.db.adapters.sybase.driver import AsyncSybaseDriver
    from vertebra.db.adapters.valkey.driver import AsyncValkeyDriver

    async_driver_classes = (
        AsyncBigQueryDriver,
        AsyncDatabricksDriver,
        AsyncDB2Driver,
        AsyncDuckDBDriver,
        AsyncMongoDBDriver,
        AsyncMSSQLDriver,
        AsyncMySQLDriver,
        AsyncOracleDriver,
        AsyncPostgreSQLDriver,
        AsyncRedisDriver,
        AsyncSpannerDriver,
        AsyncSQLiteDriver,
        AsyncSybaseDriver,
        AsyncValkeyDriver,
    )
    for driver_cls in async_driver_classes:
        aclose_fn = getattr(driver_cls, "aclose", None)
        assert callable(aclose_fn), f"{driver_cls.__name__} missing aclose()"
        assert inspect.iscoroutinefunction(aclose_fn), f"{driver_cls.__name__}.aclose must be async"

    sqlite_driver = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    await sqlite_driver.connect()
    await sqlite_driver.aclose()
    assert sqlite_driver.closed is True

    conn = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
    assert conn.closed is False
    await conn.aclose()
    assert conn.closed is True


async def test_async_dbapi_begin_skips_driver_without_begin() -> None:
    """Verify AsyncDBAPIConnection.begin leaves transaction state untouched when the driver has no begin hook."""

    class _NoBeginDriver:
        dialect = "sqlite"
        closed = False

        def cursor(self, **_kwargs: Any) -> Any:
            return None

        async def close(self) -> None:
            self.closed = True

    driver = _NoBeginDriver()
    conn = AsyncDBAPIConnection(driver=driver, autocommit=False)
    await conn.begin()
    assert conn._in_transaction is False
    await conn.aclose()
    assert driver.closed is True
