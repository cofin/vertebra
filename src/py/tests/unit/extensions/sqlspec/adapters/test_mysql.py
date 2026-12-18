"""Unit tests for Vertebra SQLSpec MySQL adapter."""

import sqlite3
from datetime import UTC, datetime
from typing import Any, cast

import pytest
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
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    driver_profile as mysql_driver_profile,
)
from vertebra.extensions.sqlspec.adapters.mysql.core import (
    mysql_table_options,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json


def test_mysql_core_driver_dictionary_events_and_litestar() -> None:
    """Verify MySQL `QMARK` compilation, DDL options, MariaDB feature flags, and stores."""
    stmt_cfg = build_mysql_statement_config()
    assert stmt_cfg.dialect == "mysql"
    assert stmt_cfg.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    compiled = SQL("SELECT * FROM docs WHERE id = :id", {"id": 42}, statement_config=stmt_cfg).compile()
    assert "?" in compiled[0]
    assert compiled[1] == (42,)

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
            assert decode_json(row["payload"]) == {"nested": True}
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
        assert decode_json(row["payload"]) == {"nested": True}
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
