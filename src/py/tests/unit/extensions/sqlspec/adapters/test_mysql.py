"""Unit tests for Vertebra SQLSpec MySQL adapter."""

import importlib.util
import sqlite3
import sys
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any, cast

import pytest
from sqlspec.config import ADKConfig
from sqlspec.core import SQL, ParameterStyle, TypedParameter
from sqlspec.core._pipeline import StatementPipelineRegistry
from sqlspec.exceptions import (
    DatabaseConnectionError,
    PermissionDeniedError,
    UniqueViolationError,
)
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.migrations.context import MigrationContext

from tests.unit.extensions.sqlspec._doubles import FakeAsyncPool, FakeSyncPool, TrackingStream
from tests.unit.extensions.sqlspec.adapters._doubles import (
    DelegatingAsyncCursor,
    DelegatingSyncCursor,
    RecordingAsyncConn,
    RecordingSyncConn,
)
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra.db.adapters.mysql import AsyncMySQLDriver, MySQLConfig, SyncMySQLDriver
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.extensions.sqlspec.adapters.mysql import (
    MySQLAsyncConfig,
    MySQLAsyncDataDictionary,
    MySQLAsyncDriver,
    MySQLEventQueueStore,
    MySQLLitestarStore,
    MySQLSyncConfig,
    MySQLSyncDataDictionary,
    MySQLSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.mysql import (
    build_statement_config as build_mysql_statement_config,
)
from vertebra.extensions.sqlspec.adapters.mysql import (
    reconcile as mysql_reconcile,
)
from vertebra.extensions.sqlspec.adapters.mysql.adk import (
    MySQLADKConfig,
    MySQLAsyncADKArtifactStore,
    MySQLAsyncADKMemoryStore,
    MySQLAsyncADKStore,
    MySQLSyncADKArtifactStore,
    MySQLSyncADKMemoryStore,
    MySQLSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    driver_profile as mysql_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    format_mysql_vector_literal,
    mysql_json_dict,
    mysql_table_options,
)
from vertebra.storage import ArtifactReference
from vertebra.typing import ImproperConfigurationError, MissingDependencyError
from vertebra.utils.serializers import encode_json


def test_mysql_core_driver_dictionary_events_and_litestar() -> None:
    """Verify MySQL `QMARK` compilation, vector/JSON helpers, MariaDB feature flags, and stores."""
    stmt_cfg = build_mysql_statement_config()
    assert stmt_cfg.dialect == "mysql"
    assert stmt_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    compiled = SQL("SELECT * FROM docs WHERE id = :id", {"id": 42}, statement_config=stmt_cfg).compile()
    assert "?" in compiled[0]
    assert compiled[1] == (42,)

    assert format_mysql_vector_literal([1.0, 2.5, 3.0]) == "[1.0,2.5,3.0]"
    assert mysql_json_dict(b'{"k": 1}') == {"k": 1}
    assert mysql_table_options({"table_options": "ROW_FORMAT=DYNAMIC"}) == " ROW_FORMAT=DYNAMIC"

    conn = RecordingSyncConn(rows=[{"id": 1, "name": "row1"}], columns=["id", "name"])
    driver = MySQLSyncDriver(conn)
    result = driver.execute("SELECT id, name FROM docs WHERE id = ?", TypedParameter(1, int, semantic_name="INT"))
    assert result.all() == [{"id": 1, "name": "row1"}]
    assert list(conn.calls[-1][2]) == [1]

    many_result = driver.execute_many("INSERT INTO docs (id) VALUES (?)", [(1,), (2,)])
    assert conn.calls[-1][0] in {"execute_many", "executemany"}
    assert conn.calls[-1][2] == [(1,), (2,)]
    assert many_result.rows_affected == 2

    dict_sync = MySQLSyncDataDictionary()
    maria_conn = RecordingSyncConn(scalar="11.7.2-MariaDB")
    maria_drv = MySQLSyncDriver(maria_conn)
    assert dict_sync.get_feature_flag(maria_drv, "supports_vector") is True

    mysql8_conn = RecordingSyncConn(scalar="8.4.3")
    mysql8_drv = MySQLSyncDriver(mysql8_conn)
    assert dict_sync.get_feature_flag(mysql8_drv, "supports_vector") is False
    assert isinstance(MySQLAsyncDataDictionary(), MySQLAsyncDataDictionary)

    cfg = MySQLSyncConfig(url="mysql://user:pw@127.0.0.1:3306/app")
    ev_store = MySQLEventQueueStore(cfg)
    assert ev_store._column_types() == ("JSON", "JSON", "DATETIME(6)")
    assert "ADD INDEX" in (ev_store._index_ddl() or "")
    lit_store = MySQLLitestarStore(cfg)
    ddl = lit_store._table_ddl()
    assert "LONGBLOB NOT NULL" in ddl
    assert "DATETIME(6)" in ddl


@pytest.mark.anyio
async def test_mysql_async_driver_dispatch() -> None:
    """Verify `MySQLAsyncDriver` executes parameterized `?` queries asynchronously."""
    conn = RecordingAsyncConn(rows=[{"id": 9}], columns=["id"])
    driver = MySQLAsyncDriver(conn)
    selected = await driver.select("SELECT id FROM items WHERE id = ?", (9,))
    assert selected == [{"id": 9}]
    assert conn.calls[-1][2] == [9]


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_mysql_native_cursor_cache_hit_crud_json_error_and_dbapi(asynchronous: bool) -> None:
    """Verify MySQL SQLSpec cache hit performs one native execute, CRUD/many/JSON/errors, and DB-API cursor."""
    raw = sqlite3.connect(":memory:")
    raw.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload TEXT, flag INTEGER, ts TEXT)")
    raw.execute("INSERT INTO items (id, name, payload, flag, ts) VALUES (7, 'alpha', '{\"k\": 1}', 1, '2026-01-01')")
    raw.commit()
    cfg = MySQLConfig(dsn="mysql://localhost:3306/app")
    direct_writes: list[tuple[Any, ...]] = []
    counts = {"execute": 0, "fetchall": 0}

    def _adapt_param(val: Any) -> Any:
        if isinstance(val, datetime):
            return val.isoformat()
        return val

    class _SyncCountingMySQLCursor:
        def __init__(self) -> None:
            self._cur = raw.cursor()

        @property
        def description(self) -> Any:
            return self._cur.description

        @property
        def rowcount(self) -> int:
            return int(self._cur.rowcount)

        @property
        def lastrowid(self) -> Any:
            return self._cur.lastrowid

        def execute(self, sql: str, params: Any = None) -> Any:
            counts["execute"] += 1
            if "DUPLICATE_TRIGGER" in sql:
                raise NativeIntegrityError("ERROR 1062 (23000): Duplicate entry '7' for key 'PRIMARY'")
            bound = [_adapt_param(p) for p in params] if params else ()
            self._cur.execute(sql, bound)
            return self

        def executemany(self, sql: str, param_sets: Any) -> Any:
            adapted = [[_adapt_param(p) for p in row] for row in param_sets]
            self._cur.executemany(sql, adapted)
            return self

        def fetchall(self) -> list[tuple[Any, ...]]:
            counts["fetchall"] += 1
            return list(self._cur.fetchall())

        def close(self) -> None:
            self._cur.close()

    class _SyncFakeMySQLClient:
        in_transaction: bool = False
        is_closed: bool = False

        def execute_dml(self, sql: str, params: tuple[Any, ...]) -> tuple[int, int | None]:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount, None

        def cursor(self, *, lazy_begin: bool = False) -> _SyncCountingMySQLCursor:
            _ = lazy_begin
            return _SyncCountingMySQLCursor()

        def close(self) -> None:
            raw.close()

    class _AsyncCountingMySQLCursor:
        def __init__(self) -> None:
            self._inner = _SyncCountingMySQLCursor()

        @property
        def description(self) -> Any:
            return self._inner.description

        @property
        def rowcount(self) -> int:
            return self._inner.rowcount

        @property
        def lastrowid(self) -> Any:
            return self._inner.lastrowid

        async def execute(self, sql: str, params: Any = None) -> Any:
            self._inner.execute(sql, params)
            return self

        async def executemany(self, sql: str, param_sets: Any) -> Any:
            self._inner.executemany(sql, param_sets)
            return self

        async def fetchall(self) -> list[tuple[Any, ...]]:
            return self._inner.fetchall()

        async def close(self) -> None:
            self._inner.close()

    class _AsyncFakeMySQLClient:
        in_transaction: bool = False
        is_closed: bool = False

        async def execute_dml(self, sql: str, params: tuple[Any, ...]) -> tuple[int, int | None]:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount, None

        def cursor(self, *, lazy_begin: bool = False) -> _AsyncCountingMySQLCursor:
            _ = lazy_begin
            return _AsyncCountingMySQLCursor()

        async def close(self) -> None:
            raw.close()

    aware_ts = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)

    if asynchronous:
        native_async = AsyncMySQLDriver(cfg, client=cast("Any", _AsyncFakeMySQLClient()))
        adapter_async = MySQLAsyncDriver(native_async, statement_config=MySQLAsyncConfig(cfg).statement_config)
        try:
            assert await adapter_async.select("SELECT 1 AS a") == [{"a": 1}]
            assert await adapter_async.select("SELECT id, name FROM items WHERE id = ?", 7) == [
                {"id": 7, "name": "alpha"}
            ]
            counts["execute"] = 0
            counts["fetchall"] = 0
            assert await adapter_async.select("SELECT id, name FROM items WHERE id = ?", 7) == [
                {"id": 7, "name": "alpha"}
            ]
            assert counts == {"execute": 1, "fetchall": 1}

            upd = await adapter_async.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7))
            assert upd.rows_affected == 1
            assert adapter_async._cache_hit_callables() == (
                native_async.execute_with_description,
                native_async.execute_dml,
            )
            assert not direct_writes
            counts["execute"] = 0
            cached = await adapter_async.execute("UPDATE items SET name = ? WHERE id = ?", ("gamma", 7))
            assert cached.rows_affected == 1
            assert direct_writes == [("gamma", 7)]
            assert counts["execute"] == 0
            assert raw.execute("SELECT name FROM items WHERE id = 7").fetchone() == ("gamma",)

            empty_many = await adapter_async.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", [])
            assert empty_many.rows_affected == 0
            many = await adapter_async.execute_many(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                [
                    (10, "x", "{}", True, aware_ts),
                    (11, "y", "{}", False, aware_ts),
                    (12, "z", "{}", True, aware_ts),
                ],
            )
            assert many.rows_affected == 3

            await adapter_async.execute(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                (20, "json-row", {"nested": True}, TypedParameter(True, bool), aware_ts),
            )
            row = await adapter_async.select_one("SELECT payload, flag, ts FROM items WHERE id = ?", 20)
            assert row is not None
            assert mysql_json_dict(row["payload"]) == {"nested": True}
            assert row["flag"] == 1
            assert row["ts"] == aware_ts.replace(tzinfo=None).isoformat()

            with pytest.raises(UniqueViolationError):
                await adapter_async.execute("INSERT INTO items (id) VALUES (7) /* DUPLICATE_TRIGGER */")

            dbapi_async = AsyncDBAPIConnection("mysql+vtb_async://localhost/app", driver=native_async, share_pool=False)
            try:
                cur = dbapi_async.cursor()
                assert isinstance(cur, _AsyncCountingMySQLCursor)
            finally:
                await dbapi_async.close()
        finally:
            await native_async.close()
        return

    native_sync = SyncMySQLDriver(cfg, client=cast("Any", _SyncFakeMySQLClient()))
    adapter_sync = MySQLSyncDriver(native_sync, statement_config=MySQLSyncConfig(cfg).statement_config)
    try:
        assert adapter_sync.select("SELECT 1 AS a") == [{"a": 1}]
        assert adapter_sync.select("SELECT id, name FROM items WHERE id = ?", 7) == [{"id": 7, "name": "alpha"}]
        counts["execute"] = 0
        counts["fetchall"] = 0
        assert adapter_sync.select("SELECT id, name FROM items WHERE id = ?", 7) == [{"id": 7, "name": "alpha"}]
        assert counts == {"execute": 1, "fetchall": 1}

        upd = adapter_sync.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7))
        assert upd.rows_affected == 1
        assert adapter_sync._cache_hit_callables() == (native_sync.execute_with_description, native_sync.execute_dml)
        assert not direct_writes
        counts["execute"] = 0
        cached = adapter_sync.execute("UPDATE items SET name = ? WHERE id = ?", ("gamma", 7))
        assert cached.rows_affected == 1
        assert direct_writes == [("gamma", 7)]
        assert counts["execute"] == 0
        assert raw.execute("SELECT name FROM items WHERE id = 7").fetchone() == ("gamma",)

        empty_many = adapter_sync.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", [])
        assert empty_many.rows_affected == 0
        many = adapter_sync.execute_many(
            "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
            [
                (10, "x", "{}", True, aware_ts),
                (11, "y", "{}", False, aware_ts),
                (12, "z", "{}", True, aware_ts),
            ],
        )
        assert many.rows_affected == 3

        adapter_sync.execute(
            "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
            (20, "json-row", {"nested": True}, TypedParameter(True, bool), aware_ts),
        )
        row = adapter_sync.select_one("SELECT payload, flag, ts FROM items WHERE id = ?", 20)
        assert row is not None
        assert mysql_json_dict(row["payload"]) == {"nested": True}
        assert row["flag"] == 1
        assert row["ts"] == aware_ts.replace(tzinfo=None).isoformat()

        with pytest.raises(UniqueViolationError):
            adapter_sync.execute("INSERT INTO items (id) VALUES (7) /* DUPLICATE_TRIGGER */")

        dbapi_sync = SyncDBAPIConnection("mysql+vtb://localhost/app", driver=native_sync, share_pool=False)
        try:
            cur = dbapi_sync.cursor()
            assert isinstance(cur, _SyncCountingMySQLCursor)
        finally:
            dbapi_sync.close()
    finally:
        native_sync.close()


@pytest.mark.anyio
async def test_mysql_session_context_isolation_and_mark_closed() -> None:
    """Verify sync/async MySQL session contexts yield distinct drivers and mark them closed on exit."""
    sync_conn = RecordingSyncConn()
    sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=sync_conn,
    )
    with sync_cfg.provide_session("primary", timeout=5) as d1, sync_cfg.provide_session("primary") as d2:
        assert d1 is not d2
        assert isinstance(d1, MySQLSyncDriver)
        assert isinstance(d2, MySQLSyncDriver)
        assert d1.native_driver is sync_conn
        assert d2.native_driver is sync_conn
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d2.connection.execute("SELECT 1")

    async_conn = RecordingAsyncConn()
    async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=async_conn,
    )
    async with async_cfg.provide_session("primary") as ad1, async_cfg.provide_session("primary") as ad2:
        assert ad1 is not ad2
        assert isinstance(ad1, MySQLAsyncDriver)
        assert isinstance(ad2, MySQLAsyncDriver)
        assert ad1.native_driver is async_conn
        assert ad2.native_driver is async_conn
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad2.connection.execute("SELECT 1")


@pytest.mark.anyio
async def test_mysql_reset_session_on_release_and_connection_hooks() -> None:
    """Verify `reset_session_on_release=True` rolls back uncommitted state, runs `RESET CONNECTION`, and invokes hooks."""
    sync_conn = RecordingSyncConn()
    sync_hooks: list[Any] = []
    sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=sync_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": sync_hooks.append},
    )
    with sync_cfg.provide_session() as drv:
        drv.begin()
        in_tx_before = sync_conn.in_transaction
        assert in_tx_before is True
    assert len(sync_hooks) == 1
    assert sync_hooks[0] is sync_conn
    assert sync_conn.in_transaction is False
    assert "rollback" in sync_conn.tx_events
    assert ("execute", "RESET CONNECTION", None) in sync_conn.calls
    with sync_cfg.provide_connection() as conn:
        leased_conn: object = conn
        assert leased_conn is sync_conn
    assert len(sync_hooks) == 1
    assert sync_conn.calls.count(("execute", "RESET CONNECTION", None)) == 2

    async_conn = RecordingAsyncConn()
    async_hooks: list[Any] = []
    async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=async_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": async_hooks.append},
    )
    async with async_cfg.provide_session() as adrv:
        await adrv.begin()
        async_in_tx_before = async_conn.in_transaction
        assert async_in_tx_before is True
    assert len(async_hooks) == 1
    assert async_hooks[0] is async_conn
    assert async_conn.in_transaction is False
    assert "rollback" in async_conn.tx_events
    assert ("execute", "RESET CONNECTION", None) in async_conn.calls
    async with async_cfg.provide_connection() as aconn:
        leased_aconn: object = aconn
        assert leased_aconn is async_conn
    assert len(async_hooks) == 1
    assert async_conn.calls.count(("execute", "RESET CONNECTION", None)) == 2


@pytest.mark.parametrize("config_cls", [MySQLSyncConfig, MySQLAsyncConfig])
def test_mysql_replicas_reject_boolean_shorthand(config_cls: type[Any]) -> None:
    """Verify MySQL adapters reject `replicas=True` shorthand with `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match="explicit replica"):
        config_cls(url="mysql://user:pw@127.0.0.1:3306/appdb", replicas=True, share_pool=False)


@pytest.mark.anyio
async def test_mysql_replicas_routing_and_replica_session() -> None:
    """Verify MySQL `replicas=` routes reads to replicas and writes to primary for sync and async configs."""
    pri_sync_conn = RecordingSyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_sync_conn = RecordingSyncConn(rows=[{"src": "replica"}], columns=["src"])
    sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pri_sync_conn,
        replicas=[{"host": "127.0.0.2", "port": 3307}],
    )
    assert sync_cfg.has_replicas is True
    replica_cfg = sync_cfg.replica_groups["default"].specs[0].config
    assert replica_cfg.driver_config.parse_dsn_params_sync()["host"] == "127.0.0.2"
    assert replica_cfg.driver_config.parse_dsn_params_sync()["port"] == 3307
    replica_cfg.connection_instance = cast("Any", rep_sync_conn)

    with sync_cfg.provide_replica_session() as rep_drv:
        assert rep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    routing = sync_cfg.provide_routing_session()
    assert routing.select("SELECT src FROM notes") == [{"src": "replica"}]
    routing.execute("INSERT INTO notes (id) VALUES (1)")
    assert any(call[1] == "SELECT src FROM notes" for call in rep_sync_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (1)" for call in pri_sync_conn.calls)

    pri_async_conn = RecordingAsyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_async_conn = RecordingAsyncConn(rows=[{"src": "replica"}], columns=["src"])
    async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pri_async_conn,
        replicas=["mysql://user:pw@127.0.0.3:3308/appdb"],
    )
    assert async_cfg.has_replicas is True
    async_replica_cfg = async_cfg.replica_groups["default"].specs[0].config
    assert async_replica_cfg.driver_config.parse_dsn_params_sync()["host"] == "127.0.0.3"
    assert async_replica_cfg.driver_config.parse_dsn_params_sync()["port"] == 3308
    async_replica_cfg.connection_instance = cast("Any", rep_async_conn)

    async with async_cfg.provide_replica_session() as arep_drv:
        assert await arep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    arouting = async_cfg.provide_routing_session()
    assert await arouting.select("SELECT src FROM notes") == [{"src": "replica"}]
    await arouting.execute("INSERT INTO notes (id) VALUES (2)")
    assert any(call[1] == "SELECT src FROM notes" for call in rep_async_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (2)" for call in pri_async_conn.calls)


@pytest.mark.anyio
async def test_mysql_session_exit_closes_streams_when_rollback_raises_and_chains_notes() -> None:
    """Verify MySQL session exit closes streams even if rollback raises and chains notes via `add_note`."""

    class _FailingSyncRollbackConn(RecordingSyncConn):
        def rollback(self) -> None:
            raise RuntimeError("sync rollback failure")

    class _FailingAsyncRollbackConn(RecordingAsyncConn):
        async def rollback(self) -> None:
            raise RuntimeError("async rollback failure")

    sync_conn = _FailingSyncRollbackConn()
    sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=sync_conn,
        reset_session_on_release=True,
    )
    sync_stream = TrackingStream()
    with pytest.raises(ValueError, match="body boom") as sync_exc_info, sync_cfg.provide_session() as s_drv:
        s_drv._register_open_stream(sync_stream)
        s_drv.begin()
        raise ValueError("body boom")
    assert sync_stream.closed is True
    assert any("sync rollback failure" in note for note in (sync_exc_info.value.__notes__ or []))
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = s_drv.connection.execute("SELECT 1")

    async_conn = _FailingAsyncRollbackConn()
    async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=async_conn,
        reset_session_on_release=True,
    )
    async_stream = TrackingStream()
    with pytest.raises(ValueError, match="async body boom") as async_exc_info:
        async with async_cfg.provide_session() as a_drv:
            a_drv._register_open_stream(async_stream)
            await a_drv.begin()
            raise ValueError("async body boom")
    assert async_stream.closed is True
    assert any("async rollback failure" in note for note in (async_exc_info.value.__notes__ or []))
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = a_drv.connection.execute("SELECT 1")


@pytest.mark.anyio
async def test_mysql_enter_failure_releases_lease_and_marks_driver_closed() -> None:
    """Verify connection/hook/prepare failures during `__enter__`/`__aenter__` release leases and close drivers."""
    events: list[str] = []

    def _fail_connect(_conn: Any) -> None:
        raise DatabaseConnectionError("Unknown MySQL server host 'bad-host'")

    sync_cfg = MySQLSyncConfig(
        url="mysql://user:pw@bad-host:3306/appdb",
        share_pool=False,
        connection_instance=FakeSyncPool(RecordingSyncConn, events=events),
        driver_features={"on_connection_create": _fail_connect},
    )
    with pytest.raises(DatabaseConnectionError, match="bad-host"), sync_cfg.provide_session():
        pass
    assert events == ["sync_acquire", "sync_release"]

    constructed_drivers: list[MySQLSyncDriver] = []

    class _TrackingSyncConfig(MySQLSyncConfig):
        def _prepare_driver(self, driver: MySQLSyncDriver) -> MySQLSyncDriver:
            constructed_drivers.append(driver)
            raise PermissionDeniedError("Access denied for user 'svc'")

    events.clear()
    sync_prepare_cfg = _TrackingSyncConfig(
        url="mysql://svc:bad@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=FakeSyncPool(RecordingSyncConn, events=events),
    )
    with pytest.raises(PermissionDeniedError, match="Access denied"), sync_prepare_cfg.provide_session():
        pass
    assert events == ["sync_acquire", "sync_release"]
    assert len(constructed_drivers) == 1
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = constructed_drivers[0].connection.execute("SELECT 1")

    events.clear()
    async_cfg = MySQLAsyncConfig(
        url="mysql://user:pw@bad-host:3306/appdb",
        share_pool=False,
        connection_instance=FakeAsyncPool(RecordingAsyncConn, events=events),
        driver_features={"on_connection_create": _fail_connect},
    )
    with pytest.raises(DatabaseConnectionError, match="bad-host"):
        async with async_cfg.provide_session():
            pass
    assert events == ["async_acquire", "async_release"]

    constructed_async_drivers: list[MySQLAsyncDriver] = []

    class _TrackingAsyncConfig(MySQLAsyncConfig):
        def _prepare_driver(self, driver: MySQLAsyncDriver) -> MySQLAsyncDriver:
            constructed_async_drivers.append(driver)
            raise PermissionDeniedError("Access denied for user 'svc'")

    events.clear()
    async_prepare_cfg = _TrackingAsyncConfig(
        url="mysql://svc:bad@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=FakeAsyncPool(RecordingAsyncConn, events=events),
    )
    with pytest.raises(PermissionDeniedError, match="Access denied"):
        async with async_prepare_cfg.provide_session():
            pass
    assert events == ["async_acquire", "async_release"]
    assert len(constructed_async_drivers) == 1
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = constructed_async_drivers[0].connection.execute("SELECT 1")


class _MySQLADKScriptedConn:
    """Query-routing recording MySQL connection double for statement-shape and transaction boundary tests."""

    def __init__(self, handler: Any) -> None:
        self._closed = False
        self._in_tx = False
        self._handler = handler
        self.calls: list[tuple[str, str, Any]] = []
        self.scripts: list[str] = []
        self.tx_events: list[str] = []

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    def open(self) -> None:
        self._closed = False

    def close(self) -> None:
        self._closed = True

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        res = self._handler("execute", sql, parameters)
        return int(res) if res is not None else 1

    def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("execute_many", sql, batch))
        res = self._handler("execute_many", sql, batch)
        return int(res) if res is not None else len(batch)

    def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        return 1

    def execute_with_description(self, sql: str, parameters: Any = None, **kwargs: Any) -> tuple[list[Any], list[str]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return cast("tuple[list[Any], list[str]]", self._handler("execute_with_description", sql, parameters))

    def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return list(self._handler("select", sql, parameters) or [])

    def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return cast("dict[str, Any] | None", self._handler("select_one", sql, parameters))

    def begin(self) -> None:
        self._in_tx = True
        self.tx_events.append("begin")

    def commit(self) -> None:
        self._in_tx = False
        self.tx_events.append("commit")

    def rollback(self) -> None:
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingSyncCursor:
        _ = lazy_begin
        return DelegatingSyncCursor(self)


class _MySQLADKAsyncScriptedConn:
    """Async query-routing recording MySQL connection double for statement-shape and transaction tests."""

    def __init__(self, handler: Any) -> None:
        self._closed = False
        self._in_tx = False
        self._handler = handler
        self.calls: list[tuple[str, str, Any]] = []
        self.scripts: list[str] = []
        self.tx_events: list[str] = []

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def in_transaction(self) -> bool:
        return self._in_tx

    async def open(self) -> None:
        self._closed = False

    async def close(self) -> None:
        self._closed = True

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        res = self._handler("execute", sql, parameters)
        return int(res) if res is not None else 1

    async def execute_many(self, sql: str, param_sets: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        batch = list(param_sets or [])
        self.calls.append(("execute_many", sql, batch))
        res = self._handler("execute_many", sql, batch)
        return int(res) if res is not None else len(batch)

    async def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        return 1

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[Any], list[str]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return cast("tuple[list[Any], list[str]]", self._handler("execute_with_description", sql, parameters))

    async def select(self, sql: str, parameters: Any = None, **kwargs: Any) -> list[dict[str, Any]]:
        _ = kwargs
        self.calls.append(("select", sql, parameters))
        return list(self._handler("select", sql, parameters) or [])

    async def select_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> dict[str, Any] | None:
        _ = kwargs
        self.calls.append(("select_one", sql, parameters))
        return cast("dict[str, Any] | None", self._handler("select_one", sql, parameters))

    async def begin(self) -> None:
        self._in_tx = True
        self.tx_events.append("begin")

    async def commit(self) -> None:
        self._in_tx = False
        self.tx_events.append("commit")

    async def rollback(self) -> None:
        self._in_tx = False
        self.tx_events.append("rollback")

    def cursor(self, *, lazy_begin: bool = False) -> DelegatingAsyncCursor:
        _ = lazy_begin
        return DelegatingAsyncCursor(self)


def test_mysql_adk_config_and_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MySQL ADK aligned config keys and MissingDependencyError without google-adk."""
    adk_module = import_module("vertebra.extensions.sqlspec.adapters.mysql.adk")

    expected_keys = {
        "use_vector_type",
        "vector_dimensions",
        "memory_table",
        "artifact_table",
        "enable_memory",
        "memory_use_fts",
        "memory_max_results",
        "memory_retention_days",
        "owner_id_column",
        "enable_event_generated_columns",
        "enable_covering_indexes",
        "session_table_options",
        "events_table_options",
        "app_state_table_options",
        "user_state_table_options",
        "memory_table_options",
    }
    config_keys = set(MySQLADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    adk_file = Path(adk_module.__file__ or "")
    spec = importlib.util.spec_from_file_location("_test_mysql_adk_missing_dep", adk_file)
    assert spec is not None
    assert spec.loader is not None
    with monkeypatch.context() as mp:
        for mod_name in list(sys.modules):
            if mod_name == "google.adk" or mod_name.startswith("google.adk."):
                mp.setitem(sys.modules, mod_name, None)
            elif mod_name == "sqlspec.extensions.adk" or mod_name.startswith("sqlspec.extensions.adk."):
                mp.delitem(sys.modules, mod_name, raising=False)
        mp.setitem(sys.modules, "google.adk", None)
        isolated_mod = importlib.util.module_from_spec(spec)
        with pytest.raises(MissingDependencyError) as exc_info:
            spec.loader.exec_module(isolated_mod)
        assert exc_info.value.package == "google-adk"
        assert exc_info.value.install_package == "google-adk"


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_mysql_adk_session_deltas_events_and_transactions(is_async_mode: bool) -> None:
    """Verify MySQL ADK session deltas, merged-state returns, event appends, and transaction rollbacks."""
    now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    app_state_store: dict[str, Any] = {"app:existing": "yes"}
    user_state_store: dict[str, Any] = {"user:existing": 1}
    session_state_value: dict[str, Any] = {"local": 1}
    missing_session_mode = False
    missing_event_target = False

    def _handler(op: str, sql: str, params: Any) -> Any:
        if op == "execute":
            if "INSERT INTO adk_event" in sql and "SELECT" in sql and missing_event_target:
                return 0
            return 1
        if op == "execute_with_description":
            if "FROM adk_session" in sql:
                if missing_session_mode:
                    return [], ["id", "app_name", "user_id", "state", "create_time", "update_time"]
                return [
                    ("sess-1", "app-1", "user-1", session_state_value, now, now),
                ], ["id", "app_name", "user_id", "state", "create_time", "update_time"]
            if "FROM adk_app_state" in sql:
                return [(app_state_store,)], ["state"]
            if "FROM adk_user_state" in sql:
                return [(user_state_store,)], ["state"]
        return []

    ev_record: Any = {
        "id": "ev-1",
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "invocation_id": "inv-1",
        "timestamp": now,
        "event_data": {"author": "user"},
    }
    bad_ev: Any = {**ev_record, "user_id": "other-user"}

    if not is_async_mode:
        conn = _MySQLADKScriptedConn(_handler)
        cfg = MySQLSyncConfig(
            url="mysql://user:pw@127.0.0.1:3306/appdb",
            share_pool=False,
            connection_instance=conn,
        )
        store = MySQLSyncADKStore(cfg)

        created = store.create_session(
            "sess-1",
            "app-1",
            "user-1",
            {"local": 1},
            app_state_delta={"app:theme": "dark"},
            user_state_delta={"user:lang": "en"},
        )
        assert created["state"] == {
            "local": 1,
            "app:existing": "yes",
            "app:theme": "dark",
            "user:existing": 1,
            "user:lang": "en",
        }
        assert conn.tx_events == ["begin", "commit"]
        assert any("SELECT state FROM adk_app_state WHERE app_name = ? FOR UPDATE" in c[1] for c in conn.calls)
        assert any(
            "SELECT state FROM adk_user_state WHERE app_name = ? AND user_id = ? FOR UPDATE" in c[1] for c in conn.calls
        )

        conn.calls.clear()
        conn.tx_events.clear()
        session_state_value = {"local": 2}
        updated = store.append_event_and_update_state(
            ev_record,
            "app-1",
            "user-1",
            "sess-1",
            {"local": 2},
            app_state_delta={"app:count": 5},
            user_state_delta={"user:tier": "pro"},
        )
        assert updated["state"] == {
            "local": 2,
            "app:existing": "yes",
            "app:count": 5,
            "user:existing": 1,
            "user:tier": "pro",
        }
        assert conn.tx_events == ["begin", "commit"]

        conn.tx_events.clear()
        missing_session_mode = True
        with pytest.raises(RuntimeError, match=r"^Failed to reload newly created MySQL ADK session sess-1$"):
            store.create_session("sess-1", "app-1", "user-1", {"local": 1})
        assert conn.tx_events == ["begin", "rollback"]

        conn.tx_events.clear()
        with pytest.raises(ValueError, match="not found during append_event_and_update_state"):
            store.append_event_and_update_state(ev_record, "app-1", "user-1", "sess-1", {})
        assert conn.tx_events == ["begin", "rollback"]
        missing_session_mode = False

        conn.calls.clear()
        conn.tx_events.clear()
        renewed = store.get_session("app-1", "user-1", "sess-1", renew_for=60)
        assert renewed is not None
        assert renewed["id"] == "sess-1"
        assert conn.tx_events == ["commit"]
        assert any("UPDATE adk_session SET update_time" in c[1] for c in conn.calls)
        assert any("SELECT id, app_name, user_id, state" in c[1] for c in conn.calls)
        assert store.get_app_state("app-1") == app_state_store
        assert store.get_user_state("app-1", "user-1") == user_state_store

        with pytest.raises(ValueError, match="event_record scope"):
            store.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})

        conn.calls.clear()
        conn.tx_events.clear()
        store.append_event(ev_record)
        assert any("INSERT INTO adk_event" in c[1] and "FROM adk_session" in c[1] for c in conn.calls)
        assert conn.tx_events == ["commit"]

        conn.tx_events.clear()
        missing_event_target = True
        with pytest.raises(ValueError, match="Session sess-1 not found"):
            store.append_event(ev_record)
        assert "rollback" in conn.tx_events
        assert "commit" not in conn.tx_events
        return

    aconn = _MySQLADKAsyncScriptedConn(_handler)
    acfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=aconn,
    )
    astore = MySQLAsyncADKStore(acfg)

    created_a = await astore.create_session(
        "sess-1",
        "app-1",
        "user-1",
        {"local": 1},
        app_state_delta={"app:theme": "dark"},
        user_state_delta={"user:lang": "en"},
    )
    assert created_a["state"] == {
        "local": 1,
        "app:existing": "yes",
        "app:theme": "dark",
        "user:existing": 1,
        "user:lang": "en",
    }
    assert aconn.tx_events == ["begin", "commit"]

    aconn.calls.clear()
    aconn.tx_events.clear()
    session_state_value = {"local": 2}
    updated_a = await astore.append_event_and_update_state(
        ev_record,
        "app-1",
        "user-1",
        "sess-1",
        {"local": 2},
        app_state_delta={"app:count": 5},
        user_state_delta={"user:tier": "pro"},
    )
    assert updated_a["state"] == {
        "local": 2,
        "app:existing": "yes",
        "app:count": 5,
        "user:existing": 1,
        "user:tier": "pro",
    }
    assert aconn.tx_events == ["begin", "commit"]

    aconn.tx_events.clear()
    missing_session_mode = True
    with pytest.raises(RuntimeError, match=r"^Failed to reload newly created MySQL ADK session sess-1$"):
        await astore.create_session("sess-1", "app-1", "user-1", {"local": 1})
    assert aconn.tx_events == ["begin", "rollback"]

    aconn.tx_events.clear()
    with pytest.raises(ValueError, match="not found during append_event_and_update_state"):
        await astore.append_event_and_update_state(ev_record, "app-1", "user-1", "sess-1", {})
    assert aconn.tx_events == ["begin", "rollback"]
    missing_session_mode = False

    aconn.calls.clear()
    aconn.tx_events.clear()
    renewed_a = await astore.get_session("app-1", "user-1", "sess-1", renew_for=60)
    assert renewed_a is not None
    assert renewed_a["id"] == "sess-1"
    assert aconn.tx_events == ["commit"]
    assert any("UPDATE adk_session SET update_time" in c[1] for c in aconn.calls)
    assert any("SELECT id, app_name, user_id, state" in c[1] for c in aconn.calls)
    assert await astore.get_app_state("app-1") == app_state_store
    assert await astore.get_user_state("app-1", "user-1") == user_state_store

    with pytest.raises(ValueError, match="event_record scope"):
        await astore.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})

    aconn.calls.clear()
    aconn.tx_events.clear()
    await astore.append_event(ev_record)
    assert any("INSERT INTO adk_event" in c[1] and "FROM adk_session" in c[1] for c in aconn.calls)
    assert aconn.tx_events == ["commit"]

    aconn.tx_events.clear()
    missing_event_target = True
    with pytest.raises(ValueError, match="Session sess-1 not found"):
        await astore.append_event(ev_record)
    assert "rollback" in aconn.tx_events
    assert "commit" not in aconn.tx_events


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("server_version", "expected_col", "expected_dist_fn"),
    [
        ("11.7.2-MariaDB", "VECTOR(3)", "VEC_DISTANCE_COSINE"),
        ("9.0.1", "VECTOR(3)", "DISTANCE"),
        ("8.4.3", "JSON", None),
    ],
)
async def test_mysql_adk_memory_vector_guards_sql_ranking_and_owner_scoped_delete(
    is_async_mode: bool,
    server_version: str,
    expected_col: str,
    expected_dist_fn: str | None,
) -> None:
    """Verify MySQL ADK memory vector syntax guards, SQL FTS/vector ordering, and owner-scoped session deletes."""
    now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    sample_rows = [
        {
            "id": "m1",
            "session_id": "s1",
            "app_name": "app-a",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": now,
            "content_json": '{"text": "first"}',
            "content_text": "postgres migration",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": "[0.1, 0.9, 0.0]",
        },
        {
            "id": "m2",
            "session_id": "s1",
            "app_name": "app-a",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e2",
            "author": "user",
            "timestamp": now,
            "content_json": '{"text": "second"}',
            "content_text": "postgres pool",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": "[0.95, 0.05, 0.0]",
        },
    ]

    def _handler(op: str, sql: str, params: Any) -> Any:
        _ = params
        if op == "execute_with_description":
            if "SELECT VERSION()" in sql:
                return [(server_version,)], ["VERSION()"]
            cols = list(sample_rows[0].keys())
            return [tuple(r[c] for c in cols) for r in sample_rows], cols
        if op == "execute":
            if "DELETE FROM adk_memory" in sql:
                return 2
            return 1
        return []

    ext_cfg = {
        "adk": {
            "use_vector_type": True,
            "vector_dimensions": 3,
            "memory_use_fts": True,
            "memory_max_results": 10,
            "memory_retention_days": 30,
        }
    }

    if not is_async_mode:
        conn = _MySQLADKScriptedConn(_handler)
        cfg = MySQLSyncConfig(
            url="mysql://user:pw@127.0.0.1:3306/appdb",
            share_pool=False,
            connection_instance=conn,
            extension_config=ext_cfg,
        )
        mem = MySQLSyncADKMemoryStore(cfg)
        mem.create_tables()
        ddl_sql = next(c[1] for c in conn.calls if "CREATE TABLE IF NOT EXISTS adk_memory" in c[1])
        assert expected_col in ddl_sql
        assert "FULLTEXT INDEX" in ddl_sql

        conn.calls.clear()
        vec_hits = mem.search_entries("postgres", "app-a", "u1", limit=5, embedding=[1.0, 0.0, 0.0])
        search_sql = conn.calls[-1][1]
        if expected_dist_fn is not None:
            assert expected_dist_fn in search_sql
            assert "ORDER BY vector_distance ASC LIMIT ?" in search_sql
            assert [h["id"] for h in vec_hits] == ["m1", "m2"]
        else:
            assert "VEC_DISTANCE_COSINE" not in search_sql
            assert "DISTANCE(" not in search_sql
            assert [h["id"] for h in vec_hits] == ["m2", "m1"]

        conn.calls.clear()
        fts_hits = mem.search_entries("postgres", "app-a", "u1", limit=5)
        fts_sql = conn.calls[-1][1]
        assert (
            "ORDER BY MATCH(content_text) AGAINST (? IN NATURAL LANGUAGE MODE) DESC, timestamp DESC LIMIT ?" in fts_sql
        )
        assert [h["id"] for h in fts_hits] == ["m1", "m2"]

        conn.calls.clear()
        deleted = mem.delete_entries_by_session("s1", "app-a", "u1")
        assert deleted == 2
        del_call = next(c for c in conn.calls if c[0] == "execute")
        assert del_call[1] == "DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?"
        assert del_call[2] == ["s1", "app-a", "u1"]
        return

    aconn = _MySQLADKAsyncScriptedConn(_handler)
    acfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=aconn,
        extension_config=ext_cfg,
    )
    amem = MySQLAsyncADKMemoryStore(acfg)
    await amem.create_tables()
    ddl_sql_a = next(c[1] for c in aconn.calls if "CREATE TABLE IF NOT EXISTS adk_memory" in c[1])
    assert expected_col in ddl_sql_a
    assert "FULLTEXT INDEX" in ddl_sql_a

    aconn.calls.clear()
    vec_hits_a = await amem.search_entries("postgres", "app-a", "u1", limit=5, embedding=[1.0, 0.0, 0.0])
    search_sql_a = aconn.calls[-1][1]
    if expected_dist_fn is not None:
        assert expected_dist_fn in search_sql_a
        assert "ORDER BY vector_distance ASC LIMIT ?" in search_sql_a
        assert [h["id"] for h in vec_hits_a] == ["m1", "m2"]
    else:
        assert "VEC_DISTANCE_COSINE" not in search_sql_a
        assert "DISTANCE(" not in search_sql_a
        assert [h["id"] for h in vec_hits_a] == ["m2", "m1"]

    aconn.calls.clear()
    fts_hits_a = await amem.search_entries("postgres", "app-a", "u1", limit=5)
    fts_sql_a = aconn.calls[-1][1]
    assert "ORDER BY MATCH(content_text) AGAINST (? IN NATURAL LANGUAGE MODE) DESC, timestamp DESC LIMIT ?" in fts_sql_a
    assert [h["id"] for h in fts_hits_a] == ["m1", "m2"]

    aconn.calls.clear()
    deleted_a = await amem.delete_entries_by_session("s1", "app-a", "u1")
    assert deleted_a == 2
    del_call_a = next(c for c in aconn.calls if c[0] == "execute")
    assert del_call_a[1] == "DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?"
    assert del_call_a[2] == ["s1", "app-a", "u1"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_mysql_adk_artifact_store_statements_and_transactions(is_async_mode: bool) -> None:
    """Verify MySQL ADK artifact store DDL, CRUD statement shapes, transactions, and missing-table handling."""
    now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    raise_missing = False
    artifact_row = {
        "app_name": "app-1",
        "user_id": "user-1",
        "session_id": "sess-1",
        "filename": "report.json",
        "version": 1,
        "mime_type": "application/json",
        "canonical_uri": "memory://artifacts/report_v1.json",
        "custom_metadata": '{"stage": "final"}',
        "size": 128,
        "updated": now,
        "signed_url": "https://example.invalid/signed",
        "created_at": now,
    }

    def _handler(op: str, sql: str, params: Any) -> Any:
        _ = params
        if raise_missing:
            raise RuntimeError("ERROR 1146 (42S02): Table 'appdb.adk_artifacts_custom' doesn't exist")
        if op == "execute_with_description":
            if "SELECT MAX(version)" in sql:
                return [(1,)], ["MAX(version)"]
            if "SELECT DISTINCT filename" in sql:
                return [("report.json",)], ["filename"]
            if "SELECT *" in sql:
                cols = list(artifact_row.keys())
                return [tuple(artifact_row[c] for c in cols)], cols
            cols = [
                "app_name",
                "user_id",
                "session_id",
                "filename",
                "version",
                "mime_type",
                "canonical_uri",
                "custom_metadata",
                "created_at",
            ]
            return [tuple(artifact_row[c] for c in cols)], cols
        return 1

    ref = ArtifactReference(
        uri="memory://artifacts/report_v1.json",
        version=1,
        content_type="application/json",
        size=128,
        updated=now,
        signed_url="https://example.invalid/signed",
    )
    ext_cfg = {"adk": {"artifact_table": "adk_artifacts_custom"}}

    if not is_async_mode:
        conn = _MySQLADKScriptedConn(_handler)
        cfg = MySQLSyncConfig(
            url="mysql://user:pw@127.0.0.1:3306/appdb",
            share_pool=False,
            connection_instance=conn,
            extension_config=ext_cfg,
        )
        art = MySQLSyncADKArtifactStore(cfg)
        art.create_table()
        assert any("CREATE TABLE IF NOT EXISTS adk_artifacts_custom" in c[1] for c in conn.calls)

        art.insert_artifact_reference("app-1", "user-1", "report.json", ref, session_id="sess-1")
        assert any("ON DUPLICATE KEY UPDATE" in c[1] for c in conn.calls)
        fetched_ref = art.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1")
        assert fetched_ref is not None and fetched_ref.version == 1
        assert art.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 2
        assert art.list_artifact_keys("app-1", "user-1", session_id="sess-1") == ["report.json"]

        conn.tx_events.clear()
        removed = art.delete_artifact("app-1", "user-1", "report.json", session_id="sess-1")
        assert len(removed) == 1
        assert conn.tx_events == ["begin", "commit"]

        conn.tx_events.clear()
        pruned = art.delete_artifacts_older_than(now, app_name="app-1")
        assert len(pruned) == 1
        assert conn.tx_events == ["begin", "commit"]

        raise_missing = True
        assert art.get_artifact("app-1", "user-1", "report.json") is None
        assert art.list_artifact_keys("app-1", "user-1") == []
        assert art.get_next_version("app-1", "user-1", "report.json") == 0
        return

    aconn = _MySQLADKAsyncScriptedConn(_handler)
    acfg = MySQLAsyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=aconn,
        extension_config=ext_cfg,
    )
    aart = MySQLAsyncADKArtifactStore(acfg)
    await aart.create_table()
    assert any("CREATE TABLE IF NOT EXISTS adk_artifacts_custom" in c[1] for c in aconn.calls)

    await aart.insert_artifact_reference("app-1", "user-1", "report.json", ref, session_id="sess-1")
    assert any("ON DUPLICATE KEY UPDATE" in c[1] for c in aconn.calls)
    fetched_ref_a = await aart.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1")
    assert fetched_ref_a is not None and fetched_ref_a.version == 1
    assert await aart.get_next_version("app-1", "user-1", "report.json", session_id="sess-1") == 2
    assert await aart.list_artifact_keys("app-1", "user-1", session_id="sess-1") == ["report.json"]

    aconn.tx_events.clear()
    removed_a = await aart.delete_artifact("app-1", "user-1", "report.json", session_id="sess-1")
    assert len(removed_a) == 1
    assert aconn.tx_events == ["begin", "commit"]

    aconn.tx_events.clear()
    pruned_a = await aart.delete_artifacts_older_than(now, app_name="app-1")
    assert len(pruned_a) == 1
    assert aconn.tx_events == ["begin", "commit"]

    raise_missing = True
    assert await aart.get_artifact("app-1", "user-1", "report.json") is None
    assert await aart.list_artifact_keys("app-1", "user-1") == []
    assert await aart.get_next_version("app-1", "user-1", "report.json") == 0


class _RecordingMySQLReconcileSyncConn(RecordingSyncConn):
    """Recording sync MySQL connection serving catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__(scalar="8.4.3")
        self.existing_indexes = list(existing_indexes or [])

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", sql, parameters))
        lowered = sql.lower()
        if "information_schema.tables" in lowered:
            return [], ["schema_name", "table_name"]
        if "information_schema.statistics" in lowered:
            cols = ["index_name", "table_name", "is_unique", "is_primary", "columns"]
            table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
            matched = [row for row in self.existing_indexes if table_param is None or row["table_name"] == table_param]
            return [tuple(row[c] for c in cols) for row in matched], cols
        return [("8.4.3",)], ["version"]


class _RecordingMySQLReconcileAsyncConn(RecordingAsyncConn):
    """Recording async MySQL connection serving catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.existing_indexes = list(existing_indexes or [])

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", sql, parameters))
        lowered = sql.lower()
        if "information_schema.tables" in lowered:
            return [], ["schema_name", "table_name"]
        if "information_schema.statistics" in lowered:
            cols = ["index_name", "table_name", "is_unique", "is_primary", "columns"]
            table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
            matched = [row for row in self.existing_indexes if table_param is None or row["table_name"] == table_param]
            return [tuple(row[c] for c in cols) for row in matched], cols
        return [("8.4.3",)], ["version"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("is_async_mode", "index_already_present"),
    [
        (False, False),
        (False, True),
        (True, False),
        (True, True),
    ],
)
async def test_mysql_reconcile_companion_index_metadata_and_downgrade(
    is_async_mode: bool,
    index_already_present: bool,
) -> None:
    """Verify MySQL reconcile checks `get_indexes()` via `metadata_has_index` and downgrades in reverse order."""
    existing_indexes = (
        [
            {
                "index_name": "idx_vtb_sessions_expires_at",
                "table_name": "vtb_sessions",
                "is_unique": 0,
                "is_primary": 0,
                "columns": "expires_at",
            },
            {
                "index_name": "idx_vtb_events_channel_status",
                "table_name": "vtb_events",
                "is_unique": 0,
                "is_primary": 0,
                "columns": "channel,status,available_at",
            },
        ]
        if index_already_present
        else []
    )
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events", "table_options": "ENGINE=InnoDB"},
    }

    if is_async_mode:
        aconn = _RecordingMySQLReconcileAsyncConn(existing_indexes=existing_indexes)
        acfg = MySQLAsyncConfig(
            url="mysql://user:pw@127.0.0.1:3306/app",
            share_pool=False,
            connection_instance=aconn,
            extension_config=ext_cfg,
        )
        driver = MySQLAsyncDriver(aconn)
        ctx = MigrationContext(config=acfg, driver=driver)
        awaitable = mysql_reconcile.reconcile(ctx)
        assert awaitable is not None
        await awaitable

        executed = [*aconn.scripts, *(c[1] for c in aconn.calls)]
        all_sql = "\n".join(executed)
        assert "CREATE TABLE IF NOT EXISTS vtb_sessions" in all_sql
        assert "CREATE TABLE IF NOT EXISTS vtb_events" in all_sql
        assert "ENGINE=InnoDB" in all_sql
        has_lit_idx = any("CREATE INDEX idx_vtb_sessions_expires_at" in s for s in executed)
        has_ev_idx = any("ALTER TABLE vtb_events ADD INDEX idx_vtb_events_channel_status" in s for s in executed)
        assert has_lit_idx is (not index_already_present)
        assert has_ev_idx is (not index_already_present)

        aconn.scripts.clear()
        aconn.calls.clear()
        down_awaitable = mysql_reconcile.downgrade(ctx)
        assert down_awaitable is not None
        await down_awaitable
        drop_sql = [c[1] for c in aconn.calls if "DROP TABLE" in c[1]]
        assert drop_sql == ["DROP TABLE IF EXISTS vtb_events", "DROP TABLE IF EXISTS vtb_sessions"]
        return

    conn = _RecordingMySQLReconcileSyncConn(existing_indexes=existing_indexes)
    cfg = MySQLSyncConfig(
        url="mysql://user:pw@127.0.0.1:3306/app",
        share_pool=False,
        connection_instance=conn,
        extension_config=ext_cfg,
    )
    sdriver = MySQLSyncDriver(conn)
    sctx = MigrationContext(config=cfg, driver=sdriver)
    assert mysql_reconcile.reconcile(sctx) is None

    executed = [*conn.scripts, *(c[1] for c in conn.calls)]
    all_sql = "\n".join(executed)
    assert "CREATE TABLE IF NOT EXISTS vtb_sessions" in all_sql
    assert "CREATE TABLE IF NOT EXISTS vtb_events" in all_sql
    assert "ENGINE=InnoDB" in all_sql
    has_lit_idx = any("CREATE INDEX idx_vtb_sessions_expires_at" in s for s in executed)
    has_ev_idx = any("ALTER TABLE vtb_events ADD INDEX idx_vtb_events_channel_status" in s for s in executed)
    assert has_lit_idx is (not index_already_present)
    assert has_ev_idx is (not index_already_present)

    conn.scripts.clear()
    conn.calls.clear()
    assert mysql_reconcile.downgrade(sctx) is None
    drop_sql = [c[1] for c in conn.calls if "DROP TABLE" in c[1]]
    assert drop_sql == ["DROP TABLE IF EXISTS vtb_events", "DROP TABLE IF EXISTS vtb_sessions"]


@pytest.mark.parametrize(
    ("config_cls", "store_cls"),
    [
        pytest.param(MySQLSyncConfig, MySQLSyncADKMemoryStore, id="sync"),
        pytest.param(MySQLAsyncConfig, MySQLAsyncADKMemoryStore, id="async"),
    ],
)
def test_mysql_adk_memory_ddl_declares_longtext_content_column(
    config_cls: type[MySQLSyncConfig] | type[MySQLAsyncConfig],
    store_cls: type[MySQLSyncADKMemoryStore] | type[MySQLAsyncADKMemoryStore],
) -> None:
    """MySQL sync and async ADK memory DDL widen content_text to LONGTEXT NOT NULL."""
    cfg = config_cls(dsn="mysql://user:pass@127.0.0.1:3306/app", share_pool=False)
    store = store_cls(cast("Any", cfg))
    ddl = store._build_memory_table_ddl()
    assert "content_text LONGTEXT NOT NULL" in ddl
    assert "content_text TEXT NOT NULL" not in ddl


@pytest.mark.parametrize(
    ("config_cls", "store_cls"),
    [
        pytest.param(MySQLSyncConfig, MySQLSyncADKMemoryStore, id="sync"),
        pytest.param(MySQLAsyncConfig, MySQLAsyncADKMemoryStore, id="async"),
    ],
)
def test_mysql_adk_memory_like_wildcard_escaping(
    config_cls: type[MySQLSyncConfig] | type[MySQLAsyncConfig],
    store_cls: type[MySQLSyncADKMemoryStore] | type[MySQLAsyncADKMemoryStore],
) -> None:
    """MySQL non-FTS ADK memory LIKE clauses escape %, _, and \\ in both vector and text paths."""
    text_cfg = config_cls(
        dsn="mysql://user:pass@127.0.0.1:3306/app",
        share_pool=False,
        extension_config={"adk": {"memory_use_fts": False}},
    )
    text_store = store_cls(cast("Any", text_cfg))
    text_sql, text_params = text_store._build_memory_search_query("100%_a\\b", True, "app", "u1", 10, "user", None)
    assert "content_text LIKE ? ESCAPE '\\\\'" in text_sql
    assert "CASE WHEN content_text LIKE ? ESCAPE '\\\\' THEN 0 ELSE 1 END" in text_sql
    assert text_params == ("app", "u1", "%100\\%\\_a\\\\b%", "100\\%\\_a\\\\b%", 10)

    vec_cfg = config_cls(
        dsn="mysql://user:pass@127.0.0.1:3306/app",
        share_pool=False,
        extension_config={
            "adk": {
                "memory_use_fts": False,
                "use_vector_type": True,
                "server_version": "9.0.1",
            }
        },
    )
    vec_store = store_cls(cast("Any", vec_cfg))
    vec_sql, vec_params = vec_store._build_memory_search_query("100%_a\\b", True, "app", "u1", 5, "user", [0.25, 0.75])
    assert "AND content_text LIKE ? ESCAPE '\\\\'" in vec_sql
    assert vec_params == ("[0.25,0.75]", "app", "u1", "%100\\%\\_a\\\\b%", 5)


def _custom_mysql_json_serializer(value: Any) -> str:
    return encode_json(value)


@pytest.mark.parametrize(
    "use_custom_serializer",
    [
        pytest.param(False, id="default_serializer"),
        pytest.param(True, id="custom_serializer"),
    ],
)
def test_mysql_driver_profile_and_statement_config_reuse_identity(use_custom_serializer: bool) -> None:
    """Verify repeated `driver_profile()` and `build_statement_config()` calls match and share pipeline keys."""
    first_profile = mysql_driver_profile()
    second_profile = mysql_driver_profile()
    assert first_profile.custom_type_coercions == second_profile.custom_type_coercions
    assert first_profile.custom_type_coercions[type(None)] is second_profile.custom_type_coercions[type(None)]
    assert first_profile.custom_type_coercions[type(None)](None) is None

    serializer = _custom_mysql_json_serializer if use_custom_serializer else None
    first = build_mysql_statement_config(json_serializer=serializer)
    second = build_mysql_statement_config(json_serializer=serializer)
    first.freeze()
    second.freeze()

    assert first == second
    assert hash(first) == hash(second)
    assert first.parameter_config.type_coercion_map[type(None)] is second.parameter_config.type_coercion_map[type(None)]
    assert first.parameter_config.type_coercion_map[type(None)](None) is None

    registry = StatementPipelineRegistry()
    first_processor = registry.resolve_processor(first)
    second_processor = registry.resolve_processor(second)
    assert first_processor is not None
    assert first_processor is second_processor
    assert registry._fingerprint_config(first) == registry._fingerprint_config(second)
    assert len(registry._pipelines) == 1
