"""Unit tests for PEP 249 DB-API type constructors, exception hierarchy, URL/TLS validation, and cloud modes."""

import datetime
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest

import vertebra._vertebra as native_module
import vertebra._vertebra as vertebra_native
import vertebra.db.dbapi as dbapi_pkg
import vertebra.db.dbapi as vertebra_dbapi
import vertebra.db.dbapi._sync as dbapi_sync
import vertebra.db.driver._common as driver_common
from tests._support import settle
from vertebra.db.adapters.databricks import AsyncDatabricksDriver, DatabricksConfig, SyncDatabricksDriver
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, StalenessBound, SyncSpannerDriver
from vertebra.db.adapters.sqlite import SQLiteConfig, SyncSQLiteDriver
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
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.alchemy.config import normalize_alchemy_url
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    UnsupportedBackendError,
    VertebraError,
    reset_dependency_cache,
)


def test_dbapi_standalone_imports_without_sqlalchemy_or_extensions() -> None:
    """Verify vertebra.db.dbapi stays lazy and imports cleanly without sqlalchemy or vertebra.extensions."""
    script = (
        "import sys\n"
        "import vertebra.db.dbapi as dbapi\n"
        "assert 'vertebra.db.dbapi._sync' not in sys.modules\n"
        "assert 'vertebra.db.dbapi._async' not in sys.modules\n"
        "conn = dbapi.SyncDBAPIConnection('sqlite+vertebra:///:memory:', share_pool=False)\n"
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

    direct_conn = connect("sqlite+vertebra:///:memory:", share_pool=False)
    try:
        direct_cur = direct_conn.cursor()
        direct_cur.execute("SELECT 7")
        assert direct_cur.fetchone() == (7,)
    finally:
        direct_conn.close()

    sync_mod = SyncDBAPIModule(paramstyle="qmark")
    sync_conn = sync_mod.connect("sqlite+vertebra:///:memory:", share_pool=False)
    try:
        cur = sync_conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        cur.executemany("INSERT INTO t (id, name) VALUES (?, ?)", [(1, "a"), (2, "b")])
        cur.execute("SELECT id, name FROM t ORDER BY id")
        assert cur.fetchall() == [(1, "a"), (2, "b")]
    finally:
        sync_conn.close()

    with pytest.raises(InterfaceError):
        sync_mod.connect("unknown+vertebra://host/db", share_pool=False)


@pytest.mark.parametrize(
    ("url", "expected_path", "expect_none_pool_key"),
    [
        ("sqlite:///%3Amemory%3A", ":memory:", True),
        ("sqlite+vertebra:///%3Amemory%3A", ":memory:", True),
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
        url.replace("sqlite://", "sqlite+vertebra_async://", 1)
        if url.startswith("sqlite:///")
        else "sqlite+vertebra_async:///%3Amemory%3A"
    )
    async_conn = AsyncDBAPIConnection(async_url, share_pool=False)
    try:
        acur = async_conn.cursor()
        await acur.execute("SELECT 3")
        assert await acur.fetchall() == [(3,)]
    finally:
        await async_conn.close()

    assert list(tmp_path.iterdir()) == []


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


@pytest.mark.parametrize(
    ("url", "overrides", "expected_attrs"),
    [
        (
            "sqlite+vertebra:///:memory:",
            {"wal_mode": False, "busy_timeout_ms": 1500},
            {"wal_mode": False, "busy_timeout_ms": 1500},
        ),
        (
            "postgres+vertebra://localhost/app",
            {"application_name": "vtb-app", "statement_timeout_ms": 2500},
            {"application_name": "vtb-app", "statement_timeout_ms": 2500},
        ),
        (
            "mysql+vertebra://localhost/app",
            {"charset": "latin1", "connect_timeout": 5.0},
            {"charset": "latin1", "connect_timeout": 5.0},
        ),
        (
            "mssql+vertebra://localhost/app",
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
            "db2+vertebra://127.0.0.1:50000/testdb",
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
            "db2s+vertebra://127.0.0.1:50001/testdb",
            {"application_name": "vtb-db2s", "connect_timeout_ms": 5000, "tls_enabled": True},
            {"application_name": "vtb-db2s", "connect_timeout_ms": 5000, "tls_enabled": True},
        ),
        (
            "sybase+vertebra://127.0.0.1:5000/master",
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
            "sybases+vertebra://127.0.0.1:5001/master",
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

    async_url = url.replace("+vertebra://", "+vertebra_async://", 1) if "+vertebra://" in url else url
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

    autocommit_conn = connect("sqlite+vertebra:///:memory:", share_pool=False, autocommit=True)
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
    driver = SyncSQLiteDriver(SQLiteConfig())
    try:
        bundled_version = driver.select_value("SELECT sqlite_version()", value_type=str)
    finally:
        driver.close()
    bundled_info = tuple(int(part) for part in bundled_version.split("."))
    assert sync_sqlite_mod.sqlite_version == bundled_version
    assert sync_sqlite_mod.sqlite_version_info == bundled_info
    assert async_sqlite_mod.sqlite_version == bundled_version
    assert async_sqlite_mod.sqlite_version_info == bundled_info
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
    """Verify sync and async Oracle DB-API modules expose vertebra.db.adapters.oracle._native.OracleOutBindVar as Var."""
    oracle_ext = pytest.importorskip("vertebra.db.adapters.oracle._native")
    sync_oracle_mod = SyncDBAPIModule(dialect="oracle")
    async_oracle_mod = AsyncDBAPIModule(dialect="oracle")
    assert vars(sync_oracle_mod)["Var"] is oracle_ext.OracleOutBindVar
    assert vars(async_oracle_mod)["Var"] is oracle_ext.OracleOutBindVar


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_dbapi_native_cursor_raises_dbapi_exception_classes(mode: Literal["sync", "async"]) -> None:
    """Verify native sync/async SQLite cursors raise native PEP 249 exception classes directly."""
    conn: Any = (
        connect("sqlite+vertebra:///:memory:", share_pool=False)
        if mode == "sync"
        else AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
    )
    try:
        cur = conn.cursor()
        assert await settle(mode, cur.fetchall()) == []
        with pytest.raises(dbapi_pkg.ProgrammingError):
            await settle(mode, cur.fetchmany(-1))

        await settle(mode, cur.execute("CREATE TABLE uniq_items (id INTEGER PRIMARY KEY)"))
        await settle(mode, cur.execute("INSERT INTO uniq_items (id) VALUES (1)"))
        with pytest.raises(dbapi_pkg.IntegrityError) as exc_info:
            await settle(mode, cur.execute("INSERT INTO uniq_items (id) VALUES (1)"))
        assert type(exc_info.value) is native_module.IntegrityError

        with pytest.raises(dbapi_pkg.DatabaseError) as missing_exc:
            await settle(mode, cur.execute("SELECT * FROM table_that_does_not_exist"))
        assert isinstance(missing_exc.value, dbapi_pkg.DatabaseError)
    finally:
        await settle(mode, conn.close())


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


@pytest.mark.parametrize(
    ("raw_url", "is_async", "expected_url"),
    [
        (
            "db2://127.0.0.1:50000/testdb",
            True,
            "db2+vertebra_async://127.0.0.1:50000/testdb",
        ),
        (
            "db2://127.0.0.1:50000/testdb",
            False,
            "db2+vertebra://127.0.0.1:50000/testdb",
        ),
        (
            "db2s://127.0.0.1:50001/testdb",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb",
            False,
            "db2+vertebra://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?application_name=vtb",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?application_name=vtb&tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb#frag",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?tls=true#frag",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?tls=true",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?tls=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?ssl=true",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?ssl=true",
        ),
        (
            "db2s://127.0.0.1:50001/testdb?security=ssl",
            True,
            "db2+vertebra_async://127.0.0.1:50001/testdb?security=ssl",
        ),
        (
            "sybase://127.0.0.1:5000/master",
            True,
            "sybase+vertebra_async://127.0.0.1:5000/master",
        ),
        (
            "sybase://127.0.0.1:5000/master",
            False,
            "sybase+vertebra://127.0.0.1:5000/master",
        ),
        (
            "sybases://127.0.0.1:5001/master",
            True,
            "sybase+vertebra_async://127.0.0.1:5001/master?tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master",
            False,
            "sybase+vertebra://127.0.0.1:5001/master?tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master?charset=utf8",
            True,
            "sybase+vertebra_async://127.0.0.1:5001/master?charset=utf8&tls_mode=verify-full",
        ),
        (
            "sybases://127.0.0.1:5001/master#frag",
            True,
            "sybase+vertebra_async://127.0.0.1:5001/master?tls_mode=verify-full#frag",
        ),
        (
            "sybases://127.0.0.1:5001/master?tls_mode=require",
            True,
            "sybase+vertebra_async://127.0.0.1:5001/master?tls_mode=require",
        ),
        (
            "sybases://127.0.0.1:5001/master?sslmode=verify-ca",
            True,
            "sybase+vertebra_async://127.0.0.1:5001/master?sslmode=verify-ca",
        ),
        (
            "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
            True,
            "databricks+vertebra_async://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
        ),
        (
            "databricks://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
            False,
            "databricks+vertebra://test-token-placeholder@adb-12345.cloud.databricks.com/main_cat/analytics?http_path=/sql/protocolv1/o/12345/0102-cluster",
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
        cast("Any", base_cfg),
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


@pytest.mark.parametrize("module_cls", [SyncDBAPIModule, AsyncDBAPIModule])
@pytest.mark.parametrize("native_installed", [True, False], ids=["bundled", "stdlib-fallback"])
def test_sqlite_version_metadata_source(
    monkeypatch: pytest.MonkeyPatch, module_cls: type[Any], native_installed: bool
) -> None:
    """The bundled SQLite version wins, and the standard library version is used without the extension."""
    monkeypatch.setattr(sqlite3, "sqlite_version", "3.1.2")
    monkeypatch.setitem(
        sys.modules,
        "vertebra.db.adapters.sqlite._native",
        cast("Any", SimpleNamespace(SQLITE_VERSION="3.99.1") if native_installed else None),
    )
    reset_dependency_cache("vertebra.db.adapters.sqlite._native")
    try:
        module = module_cls(paramstyle="qmark", dialect="sqlite")
    finally:
        reset_dependency_cache("vertebra.db.adapters.sqlite._native")
    assert module.sqlite_version == ("3.99.1" if native_installed else "3.1.2")
    assert module.sqlite_version_info == ((3, 99, 1) if native_installed else (3, 1, 2))
