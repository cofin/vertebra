"""Unit tests for standalone PEP 249 interfaces in vertebra.db.dbapi."""

import asyncio
import datetime
import functools
import inspect
import sqlite3
import subprocess
import sys
import weakref
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal, cast

import pytest

import vertebra._vertebra as native_module
import vertebra._vertebra as vertebra_native
import vertebra.db.dbapi as dbapi_pkg
import vertebra.db.dbapi as vertebra_dbapi
import vertebra.db.dbapi._sync as dbapi_sync
import vertebra.db.driver._common as driver_common
from tests.unit.db._doubles import settle
from vertebra._duckdb import AsyncDuckDBCursor, SyncDuckDBCursor
from vertebra._sqlite import AsyncSQLiteCursor, SyncSQLiteCursor
from vertebra.db.adapters.databricks import AsyncDatabricksDriver, DatabricksConfig, SyncDatabricksDriver
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, StalenessBound, SyncSpannerDriver
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.dbapi import (
    BINARY,
    DATETIME,
    NUMBER,
    ROWID,
    STRING,
    AsyncDBAPIConnection,
    AsyncDBAPIModule,
    Binary,
    Date,
    DateFromTicks,
    Error,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    SyncDBAPIConnection,
    SyncDBAPIModule,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
    apilevel,
    connect,
    paramstyle,
    threadsafety,
)
from vertebra.db.driver import (
    OperationalError as DriverOperationalError,
)
from vertebra.db.driver import (
    ProgrammingError as DriverProgrammingError,
)
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.alchemy.config import normalize_alchemy_url
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    UnsupportedBackendError,
    VertebraError,
)
from vertebra.utils.concurrency import TaskGroup


def test_dbapi_standalone_imports_without_sqlalchemy_or_extensions() -> None:
    """Verify vertebra.db.dbapi stays lazy and imports cleanly without sqlalchemy or vertebra.extensions."""
    script = (
        "import sys\n"
        "import vertebra.db.dbapi as dbapi\n"
        "assert 'vertebra.db.dbapi._sync' not in sys.modules\n"
        "assert 'vertebra.db.dbapi._async' not in sys.modules\n"
        "conn = dbapi.SyncDBAPIConnection('sqlite+vtb:///:memory:', share_pool=False)\n"
        "cur = conn.cursor()\n"
        "cur.execute('SELECT 42 AS answer')\n"
        "assert cur.fetchone() == (42,)\n"
        "conn.close()\n"
        "assert 'sqlalchemy' not in sys.modules\n"
        "ext_mods = [m for m in sys.modules if m == 'vertebra.extensions' or m.startswith('vertebra.extensions.')]\n"
        "assert not ext_mods, ext_mods\n"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, proc.stderr or proc.stdout


class _CloudBeginCursorDouble:
    """Minimal cursor double recording executed operations for BigQuery and Databricks DB-API tests."""

    def __init__(self, calls: list[tuple[str, Any]], *, is_async: bool) -> None:
        self._calls = calls
        self._is_async = is_async
        self.description: tuple[tuple[str, None, None, None, None, None, None], ...] | None = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self.arraysize: int = 1
        self.closed: bool = False
        self._rows: list[tuple[Any, ...]] = []

    def execute(
        self,
        operation: str,
        parameters: Any = None,
    ) -> Any:
        """Record an execute operation synchronously or asynchronously."""
        if self._is_async:
            return self._async_execute(operation, parameters)
        self._run_execute(operation, parameters)
        return self

    async def _async_execute(self, operation: str, parameters: Any = None) -> "_CloudBeginCursorDouble":
        self._run_execute(operation, parameters)
        return self

    def _run_execute(self, operation: str, parameters: Any) -> None:
        self._calls.append(("execute", (operation, parameters)))
        self.description = (("value", None, None, None, None, None, None),)
        self.rowcount = 1
        self._rows = [(operation,)]

    def executemany(self, operation: str, seq_of_parameters: Any) -> Any:
        """Record an executemany operation synchronously or asynchronously."""
        if self._is_async:
            return self._async_executemany(operation, seq_of_parameters)
        self._run_executemany(operation, seq_of_parameters)
        return self

    async def _async_executemany(self, operation: str, seq_of_parameters: Any) -> "_CloudBeginCursorDouble":
        self._run_executemany(operation, seq_of_parameters)
        return self

    def _run_executemany(self, operation: str, seq_of_parameters: Any) -> None:
        items = list(seq_of_parameters)
        self._calls.append(("executemany", (operation, items)))
        self.rowcount = len(items)
        self._rows = []

    def fetchone(self) -> Any:
        """Fetch one row synchronously or asynchronously."""
        if self._is_async:
            return self._async_fetchone()
        return self._rows.pop(0) if self._rows else None

    async def _async_fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int | None = None) -> Any:
        """Fetch up to ``size`` rows synchronously or asynchronously."""
        if self._is_async:
            return self._async_fetchmany(size)
        return self._pop_many(size)

    async def _async_fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._pop_many(size)

    def _pop_many(self, size: int | None) -> list[tuple[Any, ...]]:
        count = self.arraysize if size is None else size
        out = self._rows[:count]
        self._rows = self._rows[count:]
        return out

    def fetchall(self) -> Any:
        """Fetch all remaining rows synchronously or asynchronously."""
        if self._is_async:
            return self._async_fetchall()
        out = list(self._rows)
        self._rows.clear()
        return out

    async def _async_fetchall(self) -> list[tuple[Any, ...]]:
        out = list(self._rows)
        self._rows.clear()
        return out

    def close(self) -> Any:
        """Close the cursor synchronously or asynchronously."""
        if self._is_async:
            return self._async_close()
        self.closed = True
        return None

    async def _async_close(self) -> None:
        self.closed = True


class _CloudBeginSyncDriverDouble:
    """Sync driver double modeling BigQuery and Databricks begin/commit/rollback routing."""

    def __init__(self, dialect_name: str) -> None:
        self.dialect = dialect_name
        self.in_transaction = False
        self.closed = False
        self.calls: list[tuple[str, Any]] = []

    def begin(self) -> None:
        """Start a transaction and record the call."""
        self.in_transaction = True
        self.calls.append(("begin", None))

    def commit(self) -> None:
        """Commit the active transaction and record the call."""
        self.in_transaction = False
        self.calls.append(("commit", None))

    def rollback(self) -> None:
        """Roll back the active transaction and record the call."""
        self.in_transaction = False
        self.calls.append(("rollback", None))

    def cursor(self) -> _CloudBeginCursorDouble:
        """Return a sync cursor without accepting ``lazy_begin``."""
        self.calls.append(("cursor", None))
        return _CloudBeginCursorDouble(self.calls, is_async=False)

    def close(self) -> None:
        """Mark the driver closed."""
        self.closed = True


class _CloudBeginAsyncDriverDouble:
    """Async driver double modeling BigQuery (sync cursor) and Databricks (async cursor) routing."""

    cursor: Callable[..., Any]

    def __init__(self, dialect_name: str, *, async_cursor: bool) -> None:
        self.dialect = dialect_name
        self.in_transaction = False
        self.closed = False
        self.calls: list[tuple[str, Any]] = []
        if async_cursor:
            self.cursor = self._async_cursor
        else:
            self.cursor = self._sync_cursor

    async def begin(self) -> None:
        """Start an async transaction and record the call."""
        self.in_transaction = True
        self.calls.append(("begin", None))

    async def commit(self) -> None:
        """Commit the active async transaction and record the call."""
        self.in_transaction = False
        self.calls.append(("commit", None))

    async def rollback(self) -> None:
        """Roll back the active async transaction and record the call."""
        self.in_transaction = False
        self.calls.append(("rollback", None))

    def _sync_cursor(self) -> _CloudBeginCursorDouble:
        self.calls.append(("cursor", None))
        return _CloudBeginCursorDouble(self.calls, is_async=True)

    async def _async_cursor(self) -> _CloudBeginCursorDouble:
        self.calls.append(("cursor", None))
        return _CloudBeginCursorDouble(self.calls, is_async=True)

    async def close(self) -> None:
        """Mark the async driver closed."""
        self.closed = True


class _CloudSpannerDriverDouble:
    """Sync and async driver double modeling Spanner lazy_begin and _active_transaction routing."""

    def __init__(self, dialect_name: str, *, is_async: bool) -> None:
        self.dialect = dialect_name
        self._is_async = is_async
        self._active_transaction: object | None = None
        self.closed = False
        self.calls: list[tuple[str, Any]] = []

    def begin(self) -> Any:
        """Begin an explicit Spanner transaction synchronously or asynchronously."""
        if self._is_async:
            return self._async_begin()
        self._active_transaction = object()
        self.calls.append(("begin", None))
        return None

    async def _async_begin(self) -> None:
        self._active_transaction = object()
        self.calls.append(("begin", None))

    def commit(self) -> Any:
        """Commit the active Spanner transaction synchronously or asynchronously."""
        if self._is_async:
            return self._async_commit()
        self._active_transaction = None
        self.calls.append(("commit", None))
        return None

    async def _async_commit(self) -> None:
        self._active_transaction = None
        self.calls.append(("commit", None))

    def rollback(self) -> Any:
        """Roll back the active Spanner transaction synchronously or asynchronously."""
        if self._is_async:
            return self._async_rollback()
        self._active_transaction = None
        self.calls.append(("rollback", None))
        return None

    async def _async_rollback(self) -> None:
        self._active_transaction = None
        self.calls.append(("rollback", None))

    def cursor(self, *, lazy_begin: bool = False) -> _CloudBeginCursorDouble:
        """Create a cursor and record whether ``lazy_begin`` opened a lazy transaction."""
        self.calls.append(("cursor", lazy_begin))
        if lazy_begin and self._active_transaction is None:
            self._active_transaction = object()
        return _CloudBeginCursorDouble(self.calls, is_async=self._is_async)

    def close(self) -> Any:
        """Close the driver synchronously or asynchronously."""
        if self._is_async:
            return self._async_close()
        self.closed = True
        return None

    async def _async_close(self) -> None:
        self.closed = True


class _FakeRestDatabricksClient:
    """Minimal Databricks REST client double rejecting session transactions."""

    protocol = "rest"

    def __init__(self, *, is_async: bool) -> None:
        self._is_async = is_async

    def close(self) -> Any:
        """Close the client double synchronously or asynchronously."""
        if self._is_async:
            return self._async_close()
        return None

    async def _async_close(self) -> None:
        return None


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize(
    "url",
    [
        "bigquery://my-project/my_dataset",
        "spanner://my-project/my-instance/my-db",
        "spangres://my-project/my-instance/my-db",
        "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster&protocol=thrift",
    ],
)
async def test_dbapi_cloud_backends_allow_autocommit_false_and_toggle(
    mode: Literal["sync", "async"],
    url: str,
) -> None:
    """Verify sync and async DB-API connections default autocommit=False and allow toggling on cloud backends."""
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    default_conn = conn_cls(url, share_pool=False)
    try:
        assert default_conn.autocommit is False
    finally:
        await settle(mode, default_conn.close())

    toggled_conn = conn_cls(url, share_pool=False, autocommit=True)
    try:
        assert toggled_conn.autocommit is True
        toggled_conn.autocommit = False
        assert toggled_conn.autocommit is False
    finally:
        await settle(mode, toggled_conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dialect_name", ["bigquery", "databricks", "googlesql", "spangres"])
@pytest.mark.parametrize("outcome", ["commit", "rollback"])
async def test_dbapi_cloud_begin_commit_rollback_lifecycle(
    mode: Literal["sync", "async"],
    dialect_name: str,
    outcome: Literal["commit", "rollback"],
) -> None:
    """Verify explicit begin, implicit cursor transaction routing, commit, and rollback on cloud dialects."""
    is_async = mode == "async"
    is_begin_routed = dialect_name in {"bigquery", "databricks"}
    driver: Any
    if is_begin_routed:
        driver = (
            _CloudBeginAsyncDriverDouble(dialect_name, async_cursor=dialect_name == "databricks")
            if is_async
            else _CloudBeginSyncDriverDouble(dialect_name)
        )
    else:
        driver = _CloudSpannerDriverDouble(dialect_name, is_async=is_async)

    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    conn = conn_cls(driver=driver, share_pool=False, autocommit=False)
    try:
        cur = conn.cursor()
        if is_async and is_begin_routed:
            assert [name for name, _ in driver.calls] == []
        await settle(mode, cur.execute("INSERT INTO events VALUES (1)"))
        await settle(mode, cur.fetchall())
        await settle(mode, cur.close())

        if is_begin_routed:
            assert conn._in_transaction is True
            assert driver.in_transaction is True
            assert [name for name, _ in driver.calls] == ["begin", "cursor", "execute"]
            cur2 = conn.cursor()
            await settle(mode, cur2.execute("SELECT 2"))
            await settle(mode, cur2.close())
            assert [name for name, _ in driver.calls] == ["begin", "cursor", "execute", "cursor", "execute"]
        else:
            assert driver._active_transaction is not None
            assert ("cursor", True) in driver.calls

        if outcome == "commit":
            await settle(mode, conn.commit())
        else:
            await settle(mode, conn.rollback())

        assert conn._in_transaction is False
        if is_begin_routed:
            assert driver.in_transaction is False
        else:
            assert driver._active_transaction is None
        assert driver.calls[-1] == (outcome, None)

        await settle(mode, conn.begin())
        assert bool(conn._in_transaction) is True
        if is_begin_routed:
            assert bool(driver.in_transaction) is True
        else:
            assert driver._active_transaction is not None

        many_cur = conn.cursor()
        await settle(mode, many_cur.executemany("INSERT INTO events VALUES (?)", [(2,), (3,)]))
        await settle(mode, many_cur.close())
        await settle(mode, conn.commit())
        assert conn._in_transaction is False

        if is_async and is_begin_routed:
            deferred_many = conn.cursor()
            await settle(mode, deferred_many.executemany("INSERT INTO events VALUES (?)", [(4,)]))
            assert bool(conn._in_transaction) is True
            await settle(mode, deferred_many.close())
            await settle(mode, conn.rollback())
            assert bool(conn._in_transaction) is False
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("dialect_name", ["bigquery", "databricks", "googlesql", "spangres"])
@pytest.mark.parametrize("raise_error", [False, True], ids=["commit_on_exit", "rollback_on_error"])
async def test_dbapi_cloud_context_manager_commit_and_rollback(
    mode: Literal["sync", "async"],
    dialect_name: str,
    raise_error: bool,
) -> None:
    """Verify connection context managers commit or roll back active transactions across cloud dialects."""
    is_async = mode == "async"
    driver: Any
    if dialect_name in {"bigquery", "databricks"}:
        driver = (
            _CloudBeginAsyncDriverDouble(dialect_name, async_cursor=dialect_name == "databricks")
            if is_async
            else _CloudBeginSyncDriverDouble(dialect_name)
        )
    else:
        driver = _CloudSpannerDriverDouble(dialect_name, is_async=is_async)

    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    conn = conn_cls(driver=driver, share_pool=False, autocommit=False)
    try:
        if mode == "sync":
            if raise_error:
                with pytest.raises(RuntimeError, match="boom"), conn:
                    cur = conn.cursor()
                    cur.execute("INSERT INTO events VALUES (1)")
                    raise RuntimeError("boom")
            else:
                with conn:
                    cur = conn.cursor()
                    cur.execute("INSERT INTO events VALUES (1)")
        elif raise_error:
            with pytest.raises(RuntimeError, match="boom"):
                async with conn:
                    cur = conn.cursor()
                    await cur.execute("INSERT INTO events VALUES (1)")
                    raise RuntimeError("boom")
        else:
            async with conn:
                cur = conn.cursor()
                await cur.execute("INSERT INTO events VALUES (1)")

        expected_exit = "rollback" if raise_error else "commit"
        assert driver.calls[-1] == (expected_exit, None)
        assert conn._in_transaction is False
    finally:
        await settle(mode, conn.close())


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("backend", ["databricks-rest", "spanner-readonly"])
async def test_dbapi_cloud_unsupported_transaction_modes_raise_not_supported(
    mode: Literal["sync", "async"],
    backend: Literal["databricks-rest", "spanner-readonly"],
) -> None:
    """Verify stateless Databricks REST and read-only Spanner snapshots raise NotSupportedError cleanly."""
    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    if backend == "databricks-rest":
        cfg = DatabricksConfig(
            host="https://adb-12345.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/wh1",
            token="test-token-placeholder",
            protocol="rest",
        )
        client = _FakeRestDatabricksClient(is_async=mode == "async")
        driver: Any = (
            AsyncDatabricksDriver(cfg, client=cast("Any", client))
            if mode == "async"
            else SyncDatabricksDriver(cfg, client=cast("Any", client))
        )
        conn = conn_cls(driver=driver, share_pool=False, autocommit=False)
        try:
            with pytest.raises(NotSupportedError, match="stateless"):
                await settle(mode, conn.begin())
            assert conn._in_transaction is False
            if mode == "sync":
                with pytest.raises(NotSupportedError, match="stateless"):
                    conn.cursor()
            else:
                cur = conn.cursor()
                with pytest.raises(NotSupportedError, match="stateless"):
                    await cur.execute("SELECT 1")
            assert conn._in_transaction is False
        finally:
            await settle(mode, conn.close())
        return

    spanner_cfg = SpannerConfig(
        project_id="my-project",
        instance_id="my-instance",
        database_id="my-db",
        endpoint="http://127.0.0.1:9010",
    )
    spanner_driver: Any = AsyncSpannerDriver(spanner_cfg) if mode == "async" else SyncSpannerDriver(spanner_cfg)
    spanner_conn = conn_cls(driver=spanner_driver, share_pool=False, autocommit=False)
    try:
        with pytest.raises(NotSupportedError, match="lazy_begin"):
            spanner_conn.cursor(staleness=StalenessBound.exact_staleness(1000))
        assert spanner_conn._in_transaction is False
    finally:
        await settle(mode, spanner_conn.close())


def test_dbapi_module_connect_and_invalid_url_errors() -> None:
    """Verify SyncDBAPIModule, module-level PEP 249 attributes, connect(), and InterfaceError handling."""
    assert apilevel == "2.0"
    assert threadsafety == 2
    assert paramstyle == "qmark"
    assert dbapi_pkg.connect is connect

    direct_conn = connect("sqlite+vtb:///:memory:", share_pool=False)
    try:
        direct_cur = direct_conn.cursor()
        direct_cur.execute("SELECT 7")
        assert direct_cur.fetchone() == (7,)
    finally:
        direct_conn.close()

    sync_mod = SyncDBAPIModule(paramstyle="qmark")
    sync_conn = sync_mod.connect("sqlite+vtb:///:memory:", share_pool=False)
    try:
        cur = sync_conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        cur.executemany("INSERT INTO t (id, name) VALUES (?, ?)", [(1, "a"), (2, "b")])
        cur.execute("SELECT id, name FROM t ORDER BY id")
        assert cur.fetchall() == [(1, "a"), (2, "b")]
    finally:
        sync_conn.close()

    with pytest.raises(InterfaceError):
        sync_mod.connect("unknown+vtb://host/db", share_pool=False)


async def test_async_dbapi_cursor_execution_close_and_invalid_url() -> None:
    """Verify AsyncDBAPIModule and native async cursor execute queries, fetch batches, close cleanly, and guard URLs."""
    async_mod = AsyncDBAPIModule(paramstyle="qmark")
    with pytest.raises(InterfaceError):
        async_mod.connect("unknown+vtb_async://host/db", share_pool=False)

    async_conn = async_mod.connect("sqlite+vtb_async:///:memory:", share_pool=False)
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

    default_mem_sync_a = SyncDBAPIConnection("sqlite+vtb:///:memory:")
    default_mem_sync_b = SyncDBAPIConnection("sqlite+vtb:///:memory:")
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

    default_mem_async_a = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:")
    default_mem_async_b = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:")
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
        lease_conn = SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=True, lease_managed=True, broker=None)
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
        else SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=False)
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


@pytest.mark.parametrize(
    ("url", "expected_path", "expect_none_pool_key"),
    [
        ("sqlite:///%3Amemory%3A", ":memory:", True),
        ("sqlite+vtb:///%3Amemory%3A", ":memory:", True),
        ("sqlite:///file::memory:?cache=shared", "file::memory:?cache=shared", False),
        ("sqlite:///file:mem_x?mode=memory&cache=shared", "file:mem_x?mode=memory&cache=shared", False),
        ("sqlite:///file:mem_iso?mode=memory", "file:mem_iso?mode=memory", True),
    ],
)
async def test_sqlite_memory_url_variants_never_create_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    url: str,
    expected_path: str,
    expect_none_pool_key: bool,
) -> None:
    """Verify encoded and file: memory SQLite URLs classify cleanly and never leak disk files."""
    monkeypatch.chdir(tmp_path)
    cfg = SQLiteConfig.from_url(url)
    assert cfg.path == expected_path
    assert cfg.is_in_memory is True
    assert (cfg.pool_key() is None) is expect_none_pool_key
    assert SQLiteConfig(path="%3Amemory%3A").path == ":memory:"

    driver = SyncSQLiteDriver(cfg)
    try:
        rows, _cols = driver.execute_with_description("SELECT 1")
        assert rows == [(1,)]
    finally:
        driver.close()

    sync_conn = SyncDBAPIConnection(url, share_pool=False)
    try:
        cur = sync_conn.cursor()
        cur.execute("SELECT 2")
        assert cur.fetchall() == [(2,)]
    finally:
        sync_conn.close()

    async_url = (
        url.replace("sqlite://", "sqlite+vtb_async://", 1)
        if url.startswith("sqlite:///")
        else "sqlite+vtb_async:///%3Amemory%3A"
    )
    async_conn = AsyncDBAPIConnection(async_url, share_pool=False)
    try:
        acur = async_conn.cursor()
        await acur.execute("SELECT 3")
        assert await acur.fetchall() == [(3,)]
    finally:
        await async_conn.close()

    assert list(tmp_path.iterdir()) == []


async def test_dbapi_sqlite_insert_returning_and_empty_autocommit_commit() -> None:
    """Verify INSERT ... RETURNING refreshes lastrowid and empty select/description autocommit commits cleanly."""
    sync_conn = SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=False)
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

    async_conn = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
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


@pytest.mark.parametrize(
    "empty_url",
    ["", "   ", None],
)
def test_dbapi_empty_or_missing_url_raises_interface_error(empty_url: Any) -> None:
    """Verify empty or omitted connection URLs raise InterfaceError for sync and async DBAPI entry points."""
    with pytest.raises(InterfaceError):
        SyncDBAPIConnection(empty_url)
    with pytest.raises(InterfaceError):
        connect(empty_url)
    with pytest.raises(InterfaceError):
        SyncDBAPIModule().connect(empty_url)
    with pytest.raises(InterfaceError):
        AsyncDBAPIConnection(empty_url)
    with pytest.raises(InterfaceError):
        AsyncDBAPIModule().connect(empty_url)


def test_sync_dbapi_sqlite_uses_native_driver_and_has_no_sqlite_conn() -> None:
    """Verify SyncDBAPIConnection operates over SyncSQLiteDriver and returns SyncSQLiteCursor."""
    conn = SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=False)
    try:
        assert isinstance(cast("object", conn.driver), SyncSQLiteDriver)
        cur = conn.cursor()
        assert isinstance(cur, SyncSQLiteCursor)
        cur.execute("SELECT 100")
        assert cur.fetchone() == (100,)
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("url", "overrides", "expected_attrs"),
    [
        (
            "sqlite+vtb:///:memory:",
            {"wal_mode": False, "busy_timeout_ms": 1500},
            {"wal_mode": False, "busy_timeout_ms": 1500},
        ),
        (
            "postgres+vtb://localhost/app",
            {"application_name": "vtb-app", "statement_timeout_ms": 2500},
            {"application_name": "vtb-app", "statement_timeout_ms": 2500},
        ),
        (
            "mysql+vtb://localhost/app",
            {"charset": "latin1", "connect_timeout": 5.0},
            {"charset": "latin1", "connect_timeout": 5.0},
        ),
        (
            "mssql+vtb://localhost/app",
            {"application_name": "vtb-mssql", "connect_timeout_ms": 3000},
            {"application_name": "vtb-mssql", "connect_timeout_ms": 3000},
        ),
        (
            "bigquery://my-project/my_dataset",
            {"maximum_bytes_billed": 1024},
            {"maximum_bytes_billed": 1024},
        ),
        (
            "spanner://my-project/my-instance/my-db",
            {"database_role": "reader"},
            {"database_role": "reader"},
        ),
        (
            "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
            {"catalog": "override_cat", "protocol": "thrift"},
            {"catalog": "override_cat", "protocol": "thrift"},
        ),
        (
            "db2+vtb://127.0.0.1:50000/testdb",
            {
                "application_name": "vtb-db2",
                "current_schema": "APP",
                "statement_cache_size": 128,
                "enable_lowercase_column_names": False,
            },
            {
                "application_name": "vtb-db2",
                "current_schema": "APP",
                "statement_cache_size": 128,
                "enable_lowercase_column_names": False,
            },
        ),
        (
            "db2s+vtb://127.0.0.1:50001/testdb",
            {"application_name": "vtb-db2s", "connect_timeout_ms": 5000, "tls_enabled": True},
            {"application_name": "vtb-db2s", "connect_timeout_ms": 5000, "tls_enabled": True},
        ),
        (
            "sybase+vtb://127.0.0.1:5000/master",
            {
                "application_name": "vtb-sybase",
                "charset": "iso_1",
                "statement_cache_capacity": 64,
                "allow_plaintext_login": True,
            },
            {
                "application_name": "vtb-sybase",
                "charset": "iso_1",
                "statement_cache_capacity": 64,
                "allow_plaintext_login": True,
            },
        ),
        (
            "sybases+vtb://127.0.0.1:5001/master",
            {"application_name": "vtb-sybases", "connect_timeout_ms": 4000, "enable_lowercase_column_names": True},
            {
                "application_name": "vtb-sybases",
                "connect_timeout_ms": 4000,
                "enable_lowercase_column_names": True,
                "tls_mode": "verify-full",
            },
        ),
    ],
)
async def test_dbapi_connect_args_forwarding_and_validation(
    url: str,
    overrides: dict[str, Any],
    expected_attrs: dict[str, Any],
) -> None:
    """Verify per-engine connect_args forward to config and invalid keys or build errors raise PEP 249 Error."""

    class _StubDriver:
        dialect = "stub"
        in_transaction: bool = False

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            _ = lazy_begin
            return None

        def close(self) -> None:
            return None

    class _StubAsyncDriver:
        dialect = "stub"
        in_transaction: bool = False

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            _ = lazy_begin
            return None

        async def close(self) -> None:
            return None

    use_stub = not url.startswith(("sqlite", "bigquery", "spanner", "databricks"))
    sync_kwargs: dict[str, Any] = {"share_pool": False, **overrides}
    async_kwargs: dict[str, Any] = {"share_pool": False, **overrides}
    if use_stub:
        sync_kwargs["driver"] = _StubDriver()
        async_kwargs["driver"] = _StubAsyncDriver()

    sync_conn = connect(url, **sync_kwargs)
    try:
        for attr, expected in expected_attrs.items():
            assert getattr(sync_conn.config, attr) == expected
    finally:
        sync_conn.close()

    async_url = url.replace("+vtb://", "+vtb_async://", 1) if "+vtb://" in url else url
    async_conn = AsyncDBAPIConnection(async_url, **async_kwargs)
    try:
        for attr, expected in expected_attrs.items():
            assert getattr(async_conn.config, attr) == expected
    finally:
        await async_conn.close()

    raw_engine = url.partition("://")[0].partition("+")[0].lower()
    engine_name = dbapi_sync._SCHEME_ALIASES.get(raw_engine, raw_engine)
    with pytest.raises(InterfaceError) as sync_bad_exc:
        connect(url, share_pool=False, bad_key=1)
    assert engine_name in str(sync_bad_exc.value).lower()
    assert "bad_key" in str(sync_bad_exc.value)

    with pytest.raises(InterfaceError) as async_bad_exc:
        AsyncDBAPIConnection(async_url, share_pool=False, bad_key=1)
    assert engine_name in str(async_bad_exc.value).lower()
    assert "bad_key" in str(async_bad_exc.value)

    autocommit_conn = connect("sqlite+vtb:///:memory:", share_pool=False, autocommit=True)
    try:
        assert autocommit_conn.autocommit is True
    finally:
        autocommit_conn.close()

    class _FailingConfig(SQLiteConfig, frozen=True):
        def build_sync_driver(self, registry: Any) -> Any:
            _ = registry
            raise VertebraError("sync driver build failed")

        def build_async_driver(self, registry: Any) -> Any:
            _ = registry
            raise TypeError("async driver bad arg type")

    with pytest.raises(Error, match="sync driver build failed"):
        SyncDBAPIConnection(_FailingConfig(), share_pool=False)

    with pytest.raises(Error, match="async driver bad arg type"):
        AsyncDBAPIConnection(_FailingConfig(), share_pool=False)


@pytest.mark.parametrize(
    ("dbapi_name", "native_name"),
    [
        ("Error", "DatabaseError"),
        ("DatabaseError", "DatabaseError"),
        ("InterfaceError", "InterfaceError"),
        ("DataError", "DataError"),
        ("OperationalError", "OperationalError"),
        ("IntegrityError", "IntegrityError"),
        ("InternalError", "InternalError"),
        ("ProgrammingError", "ProgrammingError"),
        ("NotSupportedError", "NotSupportedError"),
    ],
)
def test_dbapi_exception_names_are_native_classes(dbapi_name: str, native_name: str) -> None:
    """Verify each PEP 249 error name is the vertebra._vertebra class on the package and both module objects."""
    native_cls = getattr(native_module, native_name)
    assert getattr(dbapi_pkg, dbapi_name) is native_cls
    assert getattr(dbapi_sync, dbapi_name) is native_cls
    assert getattr(SyncDBAPIModule(), dbapi_name) is native_cls
    assert getattr(AsyncDBAPIModule(), dbapi_name) is native_cls


def test_dbapi_native_classes_keep_hierarchy_and_remove_old_translators() -> None:
    """Verify the native PEP 249 exception hierarchy shape and Python construction."""
    assert issubclass(dbapi_pkg.InterfaceError, dbapi_pkg.DatabaseError)
    assert issubclass(dbapi_pkg.Warning, Exception)
    assert not issubclass(dbapi_pkg.Warning, dbapi_pkg.Error)
    assert SyncDBAPIModule().IntegrityError is native_module.IntegrityError
    assert AsyncDBAPIModule().IntegrityError is native_module.IntegrityError

    constructed = dbapi_pkg.ProgrammingError("x")
    assert str(constructed) == "x"
    assert constructed.sqlstate is None
    assert constructed.is_transient is False


def test_dbapi_oracle_connect_args_allow_enable_reset_relay() -> None:
    """Verify Oracle DB-API connect_args accept enable_reset_relay and forward it to OracleConfig."""
    assert "enable_reset_relay" in dbapi_sync._SUPPORTED_CONNECT_ARGS_BY_DIALECT["oracle"]
    _, cfg = dbapi_sync._resolve_dbapi_config(
        "oracle://system:bench@127.0.0.1:1521/FREEPDB1",
        driver=None,
        driver_broker=None,
        connect_kwargs={"enable_reset_relay": False},
    )
    assert getattr(cfg, "enable_reset_relay", None) is False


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


def test_dbapi_pep249_constructors_version_scope_and_oracle_var() -> None:
    """Verify PEP 249 constructors, type objects, SQLite version attributes, and Oracle Var exposure."""
    str_type: Any = str
    bytes_type: Any = bytes
    int_type: Any = int
    dt_type: Any = datetime.datetime
    bytearray_type: Any = bytearray
    float_type: Any = float
    date_type: Any = datetime.date

    for target in (dbapi_pkg, SyncDBAPIModule(dialect="sqlite"), AsyncDBAPIModule(dialect="sqlite")):
        assert target.Date(2026, 11, 17) == datetime.date(2026, 11, 17)
        assert target.Time(12, 30, 45) == datetime.time(12, 30, 45)
        assert target.Timestamp(2026, 11, 17, 12, 30, 45) == datetime.datetime(2026, 11, 17, 12, 30, 45)
        assert isinstance(target.DateFromTicks(0), datetime.date)
        assert isinstance(target.TimeFromTicks(0), datetime.time)
        assert isinstance(target.TimestampFromTicks(0), datetime.datetime)
        assert target.Binary(b"abc") == b"abc"
        assert str_type == target.STRING
        assert bytes_type == target.BINARY
        assert int_type == target.NUMBER
        assert dt_type == target.DATETIME
        assert target.ROWID == "ROWID"

    assert Date(2026, 1, 2) == datetime.date(2026, 1, 2)
    assert Time(3, 4, 5) == datetime.time(3, 4, 5)
    assert Timestamp(2026, 1, 2, 3, 4, 5) == datetime.datetime(2026, 1, 2, 3, 4, 5)
    assert isinstance(DateFromTicks(100), datetime.date)
    assert isinstance(TimeFromTicks(100), datetime.time)
    assert isinstance(TimestampFromTicks(100), datetime.datetime)
    assert Binary(bytearray(b"xy")) == b"xy"
    assert STRING == "TEXT"
    assert bytearray_type == BINARY
    assert float_type == NUMBER
    assert date_type == DATETIME
    assert ROWID == 26

    sync_sqlite_mod = SyncDBAPIModule(paramstyle="qmark", dialect="sqlite")
    async_sqlite_mod = AsyncDBAPIModule(paramstyle="qmark", dialect="sqlite")
    assert sync_sqlite_mod.sqlite_version == sqlite3.sqlite_version
    assert sync_sqlite_mod.sqlite_version_info == sqlite3.sqlite_version_info
    assert async_sqlite_mod.sqlite_version == sqlite3.sqlite_version
    assert async_sqlite_mod.sqlite_version_info == sqlite3.sqlite_version_info
    assert not hasattr(sync_sqlite_mod, "Var")
    assert not hasattr(async_sqlite_mod, "Var")

    sync_pg_mod = SyncDBAPIModule(paramstyle="pyformat", dialect="postgresql")
    async_pg_mod = AsyncDBAPIModule(paramstyle="pyformat", dialect="postgresql")
    assert not hasattr(sync_pg_mod, "sqlite_version")
    assert not hasattr(sync_pg_mod, "sqlite_version_info")
    assert not hasattr(async_pg_mod, "sqlite_version")
    assert not hasattr(async_pg_mod, "sqlite_version_info")
    assert not hasattr(sync_pg_mod, "Var")
    assert not hasattr(async_pg_mod, "Var")


def test_dbapi_oracle_module_exposes_native_out_bind_var() -> None:
    """Verify sync and async Oracle DB-API modules expose vertebra._oracle.OracleOutBindVar as Var."""
    oracle_ext = pytest.importorskip("vertebra._oracle")
    sync_oracle_mod = SyncDBAPIModule(dialect="oracle")
    async_oracle_mod = AsyncDBAPIModule(dialect="oracle")
    assert vars(sync_oracle_mod)["Var"] is oracle_ext.OracleOutBindVar
    assert vars(async_oracle_mod)["Var"] is oracle_ext.OracleOutBindVar


@pytest.mark.parametrize(
    ("url", "expected_cls"),
    [
        ("sqlite+vtb:///:memory:", SyncSQLiteCursor),
        ("duckdb+vtb:///:memory:", SyncDuckDBCursor),
    ],
    ids=["sqlite", "duckdb"],
)
def test_sync_dbapi_native_engine_cursor_is_native_cursor(url: str, expected_cls: type[Any]) -> None:
    """Verify sync DB-API connections for sqlite and duckdb return distinct native cursors."""
    conn = connect(url, share_pool=False)
    try:
        cur = conn.cursor()
        assert type(cur) is expected_cls
        assert conn.driver is not None
        driver_any: Any = conn.driver
        assert driver_any.in_transaction is False
        c1 = driver_any.cursor()
        c2 = driver_any.cursor()
        assert c1 is not c2
        cur.execute("select 1")
        rows = cur.fetchall()
        assert rows == [(1,)]
        assert all(isinstance(row, tuple) for row in rows)
        assert cur.description is not None
        assert isinstance(cur.description[0][0], str)
        assert cur.description[0][0]
    finally:
        conn.close()


@pytest.mark.parametrize(
    "url",
    ["sqlite+vtb:///:memory:", "duckdb+vtb:///:memory:"],
    ids=["sqlite", "duckdb"],
)
def test_sync_dbapi_native_cursor_rollback_and_commit_follow_connection_state(url: str) -> None:
    """Verify native cursor writes roll back and commit through SyncDBAPIConnection."""
    conn = connect(url, share_pool=False)
    try:
        setup_cur = conn.cursor()
        setup_cur.execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        conn.commit()

        write_cur = conn.cursor()
        write_cur.execute("INSERT INTO items (id, name) VALUES (1, 'rolled_back')")
        conn.rollback()

        check_cur = conn.cursor()
        check_cur.execute("SELECT COUNT(*) FROM items")
        assert check_cur.fetchall() == [(0,)]

        write_cur.execute("INSERT INTO items (id, name) VALUES (2, 'committed')")
        conn.commit()

        final_cur = conn.cursor()
        final_cur.execute("SELECT COUNT(*) FROM items")
        assert final_cur.fetchall() == [(1,)]
    finally:
        conn.close()


def test_sync_dbapi_native_cursor_autocommit_persists_without_commit(tmp_path: Path) -> None:
    """Verify autocommit=True persists writes to file-backed SQLite without explicit commit."""
    db_file = tmp_path / "autocommit.db"
    url = f"sqlite+vtb:///{db_file}"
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
        connect("sqlite+vtb:///:memory:", share_pool=False)
        if mode == "sync"
        else AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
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


@pytest.mark.parametrize(
    "url",
    ["sqlite+vtb:///:memory:", "duckdb+vtb:///:memory:"],
    ids=["sqlite", "duckdb"],
)
def test_sync_dbapi_native_cursor_reused_after_commit_starts_new_transaction(url: str) -> None:
    """Verify reusing a native cursor after commit opens a new transaction that rollback undoes."""
    conn = connect(url, share_pool=False)
    try:
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        conn.commit()

        cur.execute("INSERT INTO items (id, name) VALUES (1, 'kept')")
        conn.commit()

        cur.execute("INSERT INTO items (id, name) VALUES (2, 'undone')")
        driver_any: Any = conn.driver
        in_tx_before = driver_any.in_transaction
        assert in_tx_before is True

        conn.rollback()
        assert driver_any.in_transaction is False

        check_cur = conn.cursor()
        check_cur.execute("SELECT COUNT(*) FROM items")
        assert check_cur.fetchall() == [(1,)]
    finally:
        conn.close()


def test_sync_dbapi_native_cursor_raises_dbapi_exception_classes() -> None:
    """Verify native SQLite cursor raises native PEP 249 exception classes directly."""
    conn = connect("sqlite+vtb:///:memory:", share_pool=False)
    try:
        cur = conn.cursor()
        assert cur.fetchall() == []
        with pytest.raises(dbapi_pkg.ProgrammingError):
            cur.fetchmany(-1)

        cur.execute("CREATE TABLE uniq_items (id INTEGER PRIMARY KEY)")
        cur.execute("INSERT INTO uniq_items (id) VALUES (1)")
        with pytest.raises(dbapi_pkg.IntegrityError) as exc_info:
            cur.execute("INSERT INTO uniq_items (id) VALUES (1)")
        assert type(exc_info.value) is native_module.IntegrityError

        with pytest.raises(dbapi_pkg.DatabaseError) as missing_exc:
            cur.execute("SELECT * FROM table_that_does_not_exist")
        assert isinstance(missing_exc.value, dbapi_pkg.DatabaseError)
    finally:
        conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_dbapi_native_engine_rejects_driver_without_cursor(mode: Literal["sync", "async"]) -> None:
    """Verify DB-API connections raise InterfaceError when a native-cursor engine driver lacks cursor()."""

    class _NoCursorSyncDriver:
        url = "sqlite://"

        def close(self) -> None:
            return None

    class _NoCursorAsyncDriver:
        url = "sqlite://"

        async def close(self) -> None:
            return None

    conn_cls: Any = {"sync": SyncDBAPIConnection, "async": AsyncDBAPIConnection}[mode]
    driver_cls: Any = {"sync": _NoCursorSyncDriver, "async": _NoCursorAsyncDriver}[mode]
    with pytest.raises(InterfaceError, match="cursor"):
        conn_cls(driver=driver_cls(), share_pool=False)


@pytest.mark.parametrize(
    ("url", "expected_cls"),
    [
        ("sqlite+vtb_async:///:memory:", AsyncSQLiteCursor),
        ("duckdb+vtb_async:///:memory:", AsyncDuckDBCursor),
    ],
    ids=["sqlite", "duckdb"],
)
async def test_async_dbapi_native_engine_cursor_is_native_cursor(url: str, expected_cls: type[Any]) -> None:
    """Verify async DB-API connections for sqlite and duckdb return native async cursors."""
    conn = AsyncDBAPIConnection(url, share_pool=False)
    try:
        cur = conn.cursor()
        assert type(cur) is expected_cls
        await cur.execute("select 1")
        rows = await cur.fetchall()
        assert rows == [(1,)]
        assert all(isinstance(row, tuple) for row in rows)
        assert not inspect.isawaitable(cur.description)
        assert not inspect.isawaitable(cur.rowcount)
        assert cur.description is not None
        assert isinstance(cur.rowcount, int)
    finally:
        await conn.close()


@pytest.mark.parametrize(
    "url",
    ["sqlite+vtb_async:///:memory:", "duckdb+vtb_async:///:memory:"],
    ids=["sqlite", "duckdb"],
)
async def test_async_dbapi_native_cursor_explicit_begin_rollback_and_commit(url: str) -> None:
    """Verify explicit begin, rollback, and commit control native async cursor writes."""
    conn = AsyncDBAPIConnection(url, share_pool=False)
    try:
        setup_cur = conn.cursor()
        await setup_cur.execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        await conn.commit()

        await conn.begin()
        write_cur = conn.cursor()
        await write_cur.execute("INSERT INTO items (id, name) VALUES (1, 'rolled_back')")
        await conn.rollback()

        check_cur = conn.cursor()
        await check_cur.execute("SELECT COUNT(*) FROM items")
        assert await check_cur.fetchall() == [(0,)]
        await conn.rollback()

        await conn.begin()
        await write_cur.execute("INSERT INTO items (id, name) VALUES (2, 'committed')")
        await conn.commit()

        final_cur = conn.cursor()
        await final_cur.execute("SELECT COUNT(*) FROM items")
        assert await final_cur.fetchall() == [(1,)]
    finally:
        await conn.close()


@pytest.mark.parametrize(
    "url",
    ["sqlite+vtb_async:///:memory:", "duckdb+vtb_async:///:memory:"],
    ids=["sqlite", "duckdb"],
)
async def test_async_dbapi_native_cursor_execute_without_begin_is_rolled_back(url: str) -> None:
    """Verify executing without begin() opens a lazy transaction that rollback undoes, including after commit."""
    conn = AsyncDBAPIConnection(url, share_pool=False)
    try:
        setup_cur = conn.cursor()
        await setup_cur.execute("CREATE TABLE items (id INTEGER, name VARCHAR)")
        await conn.commit()

        cur = conn.cursor()
        await cur.execute("INSERT INTO items (id, name) VALUES (1, 'undone_first')")
        await conn.rollback()

        check_cur = conn.cursor()
        await check_cur.execute("SELECT COUNT(*) FROM items")
        assert await check_cur.fetchall() == [(0,)]

        await cur.execute("INSERT INTO items (id, name) VALUES (2, 'kept')")
        await conn.commit()

        await cur.execute("INSERT INTO items (id, name) VALUES (3, 'undone_second')")
        await conn.rollback()

        final_cur = conn.cursor()
        await final_cur.execute("SELECT COUNT(*) FROM items")
        assert await final_cur.fetchall() == [(1,)]
    finally:
        await conn.close()


async def test_async_dbapi_native_cursor_raises_dbapi_exception_classes() -> None:
    """Verify native async SQLite cursor raises native PEP 249 exception classes directly."""
    conn = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
    try:
        cur = conn.cursor()
        assert await cur.fetchall() == []
        with pytest.raises(dbapi_pkg.ProgrammingError):
            await cur.fetchmany(-1)

        await cur.execute("CREATE TABLE uniq_items (id INTEGER PRIMARY KEY)")
        await cur.execute("INSERT INTO uniq_items (id) VALUES (1)")
        with pytest.raises(dbapi_pkg.IntegrityError) as exc_info:
            await cur.execute("INSERT INTO uniq_items (id) VALUES (1)")
        assert type(exc_info.value) is native_module.IntegrityError
    finally:
        await conn.close()


@pytest.mark.parametrize(
    ("exc", "expected_cls"),
    [
        (ImproperConfigurationError("x"), InterfaceError),
        (UnsupportedBackendError("x"), InterfaceError),
        (MissingDependencyError("x"), InterfaceError),
        (VertebraError("x"), dbapi_pkg.DatabaseError),
        (ValueError("x"), InterfaceError),
        (TypeError("x"), InterfaceError),
        (OperationalError("x"), None),
        (dbapi_pkg.DatabaseError("x"), None),
        (dbapi_pkg.Warning("x"), None),
        (RuntimeError("x"), None),
    ],
    ids=[
        "improper-config",
        "unsupported-backend",
        "missing-dependency",
        "vertebra-error",
        "value-error",
        "type-error",
        "operational-error",
        "database-error",
        "warning",
        "runtime-error",
    ],
)
def test_connect_error_mapping(exc: Exception, expected_cls: type[Exception] | None) -> None:
    """Verify _connect_error maps configuration and driver-build errors to PEP 249 classes or None."""
    mapped = dbapi_sync._connect_error(exc)
    if expected_cls is None:
        assert mapped is None
    else:
        assert type(mapped) is expected_cls
        assert str(mapped) == str(exc)


def test_sync_dbapi_transaction_call_propagates_native_error_unchanged() -> None:
    """Verify a native OperationalError raised during commit reaches the caller unchanged."""
    native_err = OperationalError("commit boom")

    class _CommitFailDriver:
        dialect = "sqlite"
        in_transaction = True

        def cursor(self, *, lazy_begin: bool = False) -> Any:
            _ = lazy_begin
            return None

        def commit(self) -> None:
            raise native_err

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    conn = SyncDBAPIConnection(driver=_CommitFailDriver(), share_pool=False)
    try:
        with pytest.raises(OperationalError) as exc_info:
            conn.commit()
        assert exc_info.value is native_err
        assert exc_info.value.__cause__ is None
    finally:
        conn.close()


def test_sync_dbapi_connect_maps_improper_configuration_to_interface_error() -> None:
    """Verify ImproperConfigurationError during sync driver build maps to InterfaceError."""

    class _BadConfig(driver_common.BaseDatabaseConfig, frozen=True):
        dialect: str = "sqlite"

        def pool_key(self) -> None:
            return None

        def build_sync_driver(self, registry: Any) -> Any:
            _ = registry
            raise ImproperConfigurationError("bad sync config")

    with pytest.raises(InterfaceError, match="bad sync config") as exc_info:
        SyncDBAPIConnection(_BadConfig(), share_pool=False)
    assert isinstance(exc_info.value.__cause__, ImproperConfigurationError)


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
    scheme = {"sync": "sqlite+vtb", "async": "sqlite+vtb_async"}[mode]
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


@pytest.mark.parametrize(
    ("dbapi_name", "native_name"),
    [
        ("Error", "DatabaseError"),
        ("DatabaseError", "DatabaseError"),
        ("InterfaceError", "InterfaceError"),
        ("DataError", "DataError"),
        ("OperationalError", "OperationalError"),
        ("IntegrityError", "IntegrityError"),
        ("InternalError", "InternalError"),
        ("ProgrammingError", "ProgrammingError"),
        ("NotSupportedError", "NotSupportedError"),
    ],
)
def test_dbapi_package_exception_names_are_native_classes(dbapi_name: str, native_name: str) -> None:
    """Verify each PEP 249 error name on vertebra.db.dbapi binds directly to the native vertebra._vertebra class."""
    assert getattr(vertebra_dbapi, dbapi_name) is getattr(vertebra_native, native_name)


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


@pytest.mark.parametrize(
    ("raw_url", "is_async", "expected_url"),
    [
        (
            "db2://127.0.0.1:50000/testdb",
            True,
            "db2+vtb_async://127.0.0.1:50000/testdb",
        ),
        (
            "db2://127.0.0.1:50000/testdb",
            False,
            "db2+vtb://127.0.0.1:50000/testdb",
        ),
        (
            "db2s://127.0.0.1:50001/testdb",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb",
            False,
            "db2+vtb://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?application_name=vtb",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?application_name=vtb&tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb#frag",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?tls=true#frag",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?tls=true",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?ssl=true",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?ssl=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?security=ssl",
            True,
            "db2+vtb_async://127.0.0.1:50001/testdb?security=ssl",
        ),
        (
            "sybase://127.0.0.1:5000/master",
            True,
            "sybase+vtb_async://127.0.0.1:5000/master",
        ),
        (
            "sybase://127.0.0.1:5000/master",
            False,
            "sybase+vtb://127.0.0.1:5000/master",
        ),
        (
            "sybases://127.0.0.1:5001/master",
            True,
            "sybase+vtb_async://127.0.0.1:5001/master?tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master",
            False,
            "sybase+vtb://127.0.0.1:5001/master?tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master?charset=utf8",
            True,
            "sybase+vtb_async://127.0.0.1:5001/master?charset=utf8&tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master#frag",
            True,
            "sybase+vtb_async://127.0.0.1:5001/master?tls_mode=verify-full#frag",
        ),
        (
            "sybases://127.0.0.1:5001/master?tls_mode=require",
            True,
            "sybase+vtb_async://127.0.0.1:5001/master?tls_mode=require",
        ),
        (
            "sybases://127.0.0.1:5001/master?sslmode=verify-ca",
            True,
            "sybase+vtb_async://127.0.0.1:5001/master?sslmode=verify-ca",
        ),
        (
            "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
            True,
            "databricks+vtb_async://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
        ),
        (
            "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
            False,
            "databricks+vtb://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
        ),
    ],
)
def test_normalize_alchemy_url_supports_db2_sybase_and_databricks(
    raw_url: str,
    is_async: bool,
    expected_url: str,
) -> None:
    """Verify normalize_alchemy_url normalizes db2/sybase/databricks URLs and preserves implicit TLS."""
    assert normalize_alchemy_url(raw_url, is_async=is_async) == expected_url


def test_normalize_alchemy_url_preserves_effective_tls_through_config_parse() -> None:
    """Verify normalized db2s:// and sybases:// URLs preserve TLS posture when parsed back into configs."""
    db2_normalized = normalize_alchemy_url("db2s://127.0.0.1:50001/testdb", is_async=False)
    db2_cfg = DatabaseRegistry.parse_url(db2_normalized)
    assert getattr(db2_cfg, "effective_tls_enabled", None) is True

    sybase_normalized = normalize_alchemy_url("sybases://127.0.0.1:5001/master", is_async=False)
    sybase_cfg = DatabaseRegistry.parse_url(sybase_normalized)
    assert getattr(sybase_cfg, "tls_mode", None) == "verify-full"


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_connection_supports_weakref(mode: Literal["sync", "async"]) -> None:
    """SyncDBAPIConnection and AsyncDBAPIConnection remain slotted while supporting weakref.ref()."""
    if mode == "sync":
        conn: Any = SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=False)
    else:
        conn = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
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


@pytest.mark.parametrize(
    ("url", "expected_attr", "expected_is_bytes"),
    [
        ("postgresql://u:p@db.example:5432/app", "ca_pem", False),
        ("mysql://u:p@db.example:3306/app", "ssl_ca", False),
        ("mariadb://u:p@db.example:3306/app", "ssl_ca", False),
        ("mssql://u:p@db.example:1433/app", "ca_pem", True),
        ("bigquery://proj-1/ds_1", "ca_pem", True),
        ("spanner://proj-1/inst-1/db-1", "ca_pem", True),
        ("spangres://proj-1/inst-1/db-1", "ca_pem", True),
        ("databricks://tok@adb-1.azuredatabricks.net?http_path=/sql/1.0/warehouses/wh1", "ca_pem", True),
        ("db2://u:p@db.example:50000/app", "ca_pem", True),
        ("sybase://u:p@db.example:5000/app", "ca_pem", True),
    ],
)
@pytest.mark.parametrize("param_name", ["ca_pem", "ssl_ca"])
@pytest.mark.parametrize("as_bytes", [False, True], ids=["str", "bytes"])
def test_dbapi_unifies_ca_pem_and_ssl_ca_str_or_bytes_across_engines(
    url: str,
    expected_attr: str,
    expected_is_bytes: bool,
    param_name: str,
    as_bytes: bool,
) -> None:
    """PEP 249 DB-API normalizes both ca_pem and ssl_ca (str or bytes) onto every TLS-capable engine config."""
    pem_text = "-----BEGIN CERTIFICATE-----\nMIIB+TCCAWACCQD=\n-----END CERTIFICATE-----\n"
    raw_value: str | bytes = pem_text.encode("utf-8") if as_bytes else pem_text
    expected_value: str | bytes = pem_text.encode("utf-8") if expected_is_bytes else pem_text

    _, cfg = dbapi_sync._resolve_dbapi_config(
        url,
        driver=None,
        driver_broker=None,
        connect_kwargs={param_name: raw_value},
    )
    assert cfg is not None
    assert getattr(cfg, expected_attr) == expected_value

    _, base_cfg = dbapi_sync._resolve_dbapi_config(
        url,
        driver=None,
        driver_broker=None,
        connect_kwargs={},
    )
    assert base_cfg is not None
    _, replaced_cfg = dbapi_sync._resolve_dbapi_config(
        base_cfg,
        driver=None,
        driver_broker=None,
        connect_kwargs={param_name: raw_value},
    )
    assert replaced_cfg is not None
    assert getattr(replaced_cfg, expected_attr) == expected_value


def test_dbapi_ca_pem_ssl_ca_rejects_conflicts_and_invalid_values() -> None:
    """Conflicting ca_pem+ssl_ca, invalid types, and bad UTF-8 bytes raise PEP 249 InterfaceError."""
    pem_text = "-----BEGIN CERTIFICATE-----\nMIIB+TCCAWACCQD=\n-----END CERTIFICATE-----\n"
    with pytest.raises(InterfaceError, match="Specify only one"):
        dbapi_sync._resolve_dbapi_config(
            "postgresql://u:p@db.example:5432/app",
            driver=None,
            driver_broker=None,
            connect_kwargs={"ca_pem": pem_text, "ssl_ca": pem_text},
        )
    with pytest.raises(InterfaceError, match="Invalid UTF-8"):
        dbapi_sync._resolve_dbapi_config(
            "mysql://u:p@db.example:3306/app",
            driver=None,
            driver_broker=None,
            connect_kwargs={"ca_pem": b"\xff\xfe"},
        )
    with pytest.raises(InterfaceError, match="must be str or bytes"):
        dbapi_sync._resolve_dbapi_config(
            "databricks://tok@adb-1.azuredatabricks.net?http_path=/sql/1.0/warehouses/wh1",
            driver=None,
            driver_broker=None,
            connect_kwargs={"ssl_ca": 12345},
        )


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

    conn = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
    assert conn.closed is False
    await conn.aclose()
    assert conn.closed is True
