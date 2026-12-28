"""Unit tests for Vertebra SQLSpec MySQL adapter."""

import sqlite3
from datetime import UTC, datetime
from typing import Any, Literal, cast

import pytest
from sqlspec.core import SQL, ParameterStyle, TypedParameter
from sqlspec.exceptions import (
    DatabaseConnectionError,
    PermissionDeniedError,
    UniqueViolationError,
)
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.migrations.context import MigrationContext

from tests._support import enter_context, settle
from tests._support.sql import (
    CountingAsyncCursor,
    CountingSyncCursor,
    FakeAsyncPool,
    FakeSyncPool,
    RecordingAsyncConn,
    RecordingSyncConn,
    TrackingStream,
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
    mysql_table_options,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json


class FailingRollbackSyncConn(RecordingSyncConn):
    """Sync recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("sync rollback failure")

    def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception."""
        self.tx_events.append("rollback")
        raise self._rollback_error


class FailingRollbackAsyncConn(RecordingAsyncConn):
    """Async recording connection double whose ``rollback`` raises a configurable exception."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        scalar: Any = None,
    ) -> None:
        super().__init__(rows=rows, columns=columns, scalar=scalar)
        self._rollback_error = error if error is not None else RuntimeError("async rollback failure")

    async def rollback(self) -> None:
        """Record rollback attempt and raise the configured exception asynchronously."""
        self.tx_events.append("rollback")
        raise self._rollback_error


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

    cfg = MySQLSyncConfig(url="mysql://user:pw@127.0.0.1:3306/app")
    ev_store = MySQLEventQueueStore(cfg)
    assert ev_store._column_types() == ("JSON", "JSON", "DATETIME(6)")
    assert "ADD INDEX" in (ev_store._index_ddl() or "")
    lit_store = MySQLLitestarStore(cfg)
    ddl = lit_store._table_ddl()
    assert "LONGBLOB NOT NULL" in ddl
    assert "DATETIME(6)" in ddl


async def test_mysql_async_driver_dispatch() -> None:
    """Verify `MySQLAsyncDriver` executes parameterized `?` queries asynchronously."""
    conn = RecordingAsyncConn(rows=[{"id": 9}], columns=["id"])
    driver = MySQLAsyncDriver(conn)
    selected = await driver.select("SELECT id FROM items WHERE id = ?", (9,))
    assert selected == [{"id": 9}]
    assert conn.calls[-1][2] == [9]

    dict_async = MySQLAsyncDataDictionary()
    maria_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="11.7.2-MariaDB"))
    assert await dict_async.get_feature_flag(maria_drv, "supports_vector") is True
    mysql8_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="8.4.3"))
    assert await dict_async.get_feature_flag(mysql8_drv, "supports_vector") is False
    mysql9_drv = MySQLAsyncDriver(RecordingAsyncConn(scalar="9.0.1"))
    assert await dict_async.get_feature_flag(mysql9_drv, "supports_vector") is True


async def test_mysql_native_cursor_cache_hit_crud_json_error_and_dbapi(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL SQLSpec cache hit performs one native execute, CRUD/many/JSON/errors, and DB-API cursor."""
    raw = sqlite3.connect(":memory:")
    raw.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, payload TEXT, flag INTEGER, ts TEXT)")
    raw.execute("INSERT INTO items (id, name, payload, flag, ts) VALUES (7, 'alpha', '{\"k\": 1}', 1, '2026-01-01')")
    raw.commit()
    cfg = MySQLConfig(dsn="mysql://localhost:3306/app")
    direct_writes: list[tuple[Any, ...]] = []
    counts = {"execute": 0, "fetchall": 0}

    def _adapt_param(val: Any) -> Any:
        return val.isoformat() if isinstance(val, datetime) else val

    class _SyncCountingMySQLCursor(CountingSyncCursor):
        def __init__(self) -> None:
            super().__init__(raw.cursor(), counts)

        def execute(self, sql: str, params: Any = None) -> Any:
            if "DUPLICATE_TRIGGER" in sql:
                self._bump("execute")
                raise NativeIntegrityError("ERROR 1062 (23000): Duplicate entry '7' for key 'PRIMARY'")
            super().execute(sql, [_adapt_param(p) for p in params] if params else ())
            return self

        def executemany(self, sql: str, params_seq: Any) -> Any:
            super().executemany(sql, [[_adapt_param(p) for p in row] for row in params_seq])
            return self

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

    class _AsyncFakeMySQLClient:
        in_transaction: bool = False
        is_closed: bool = False

        async def execute_dml(self, sql: str, params: tuple[Any, ...]) -> tuple[int, int | None]:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount, None

        def cursor(self, *, lazy_begin: bool = False) -> CountingAsyncCursor:
            _ = lazy_begin
            return CountingAsyncCursor(_SyncCountingMySQLCursor())

        async def close(self) -> None:
            raw.close()

    aware_ts = datetime(2026, 4, 15, 10, 30, 45, tzinfo=UTC)
    native: Any = (
        AsyncMySQLDriver(cfg, client=cast("Any", _AsyncFakeMySQLClient()))
        if mode == "async"
        else SyncMySQLDriver(cfg, client=cast("Any", _SyncFakeMySQLClient()))
    )
    adapter: Any = (
        MySQLAsyncDriver(native, statement_config=MySQLAsyncConfig(cfg).statement_config)
        if mode == "async"
        else MySQLSyncDriver(native, statement_config=MySQLSyncConfig(cfg).statement_config)
    )
    try:
        assert await settle(mode, adapter.select("SELECT 1 AS a")) == [{"a": 1}]
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        counts["execute"] = 0
        counts["fetchall"] = 0
        assert await settle(mode, adapter.select("SELECT id, name FROM items WHERE id = ?", 7)) == [
            {"id": 7, "name": "alpha"}
        ]
        assert counts["execute"] == 1 and counts["fetchall"] == 1

        upd = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("beta", 7)))
        assert upd.rows_affected == 1
        assert adapter._cache_hit_callables() == (native.execute_with_description, native.execute_dml)
        assert not direct_writes
        counts["execute"] = 0
        cached = await settle(mode, adapter.execute("UPDATE items SET name = ? WHERE id = ?", ("gamma", 7)))
        assert cached.rows_affected == 1
        assert direct_writes == [("gamma", 7)]
        assert counts["execute"] == 0
        assert raw.execute("SELECT name FROM items WHERE id = 7").fetchone() == ("gamma",)

        assert (
            await settle(mode, adapter.execute_many("INSERT INTO items (id, name) VALUES (?, ?)", []))
        ).rows_affected == 0
        many = await settle(
            mode,
            adapter.execute_many(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                [
                    (10, "x", "{}", True, aware_ts),
                    (11, "y", "{}", False, aware_ts),
                    (12, "z", "{}", True, aware_ts),
                ],
            ),
        )
        assert many.rows_affected == 3

        await settle(
            mode,
            adapter.execute(
                "INSERT INTO items (id, name, payload, flag, ts) VALUES (?, ?, ?, ?, ?)",
                (20, "json-row", {"nested": True}, TypedParameter(True, bool), aware_ts),
            ),
        )
        row = await settle(mode, adapter.select_one("SELECT payload, flag, ts FROM items WHERE id = ?", 20))
        assert row is not None
        assert decode_json(row["payload"]) == {"nested": True}
        assert row["flag"] == 1
        assert row["ts"] == aware_ts.replace(tzinfo=None).isoformat()

        with pytest.raises(UniqueViolationError):
            await settle(mode, adapter.execute("INSERT INTO items (id) VALUES (7) /* DUPLICATE_TRIGGER */"))

        dbapi: Any = (
            AsyncDBAPIConnection("mysql+vtb_async://localhost/app", driver=native, share_pool=False)
            if mode == "async"
            else SyncDBAPIConnection("mysql+vtb://localhost/app", driver=native, share_pool=False)
        )
        try:
            cur = dbapi.cursor()
            assert isinstance(cur, CountingAsyncCursor if mode == "async" else _SyncCountingMySQLCursor)
        finally:
            await settle(mode, dbapi.close())
    finally:
        await settle(mode, native.close())


async def test_mysql_session_context_isolation_and_mark_closed(mode: Literal["sync", "async"]) -> None:
    """Verify sync/async MySQL session contexts yield distinct drivers and mark them closed on exit."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    driver_cls: type[Any] = MySQLAsyncDriver if mode == "async" else MySQLSyncDriver
    cfg = cfg_cls(url="mysql://user:pw@127.0.0.1:3306/appdb", share_pool=False, connection_instance=conn)
    async with (
        enter_context(mode, cfg.provide_session("primary", timeout=5)) as d1,
        enter_context(mode, cfg.provide_session("primary")) as d2,
    ):
        assert d1 is not d2
        assert isinstance(d1, driver_cls) and isinstance(d2, driver_cls)
        assert d1.native_driver is conn and d2.native_driver is conn
    for closed_drv in (d1, d2):
        with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
            _ = closed_drv.connection.execute("SELECT 1")


async def test_mysql_reset_session_on_release_and_connection_hooks(mode: Literal["sync", "async"]) -> None:
    """Verify `reset_session_on_release=True` rolls back uncommitted state, runs `RESET CONNECTION`, and invokes hooks."""
    conn: Any = RecordingAsyncConn() if mode == "async" else RecordingSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    hooks: list[Any] = []
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": hooks.append},
    )
    async with enter_context(mode, cfg.provide_session()) as drv:
        await settle(mode, drv.begin())
        assert conn.in_transaction is True
    assert hooks == [conn]
    assert not cast("bool", conn.in_transaction)
    assert "rollback" in conn.tx_events
    assert ("execute", "RESET CONNECTION", None) in conn.calls
    async with enter_context(mode, cfg.provide_connection()) as leased:
        assert cast("object", leased) is conn
    assert len(hooks) == 1
    assert cast("Any", conn).calls.count(("execute", "RESET CONNECTION", None)) == 2


@pytest.mark.parametrize("config_cls", [MySQLSyncConfig, MySQLAsyncConfig])
def test_mysql_replicas_reject_boolean_shorthand(config_cls: type[Any]) -> None:
    """Verify MySQL adapters reject `replicas=True` shorthand with `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match="explicit replica"):
        config_cls(url="mysql://user:pw@127.0.0.1:3306/appdb", replicas=True, share_pool=False)


async def test_mysql_replicas_routing_and_replica_session(mode: Literal["sync", "async"]) -> None:
    """Verify MySQL `replicas=` routes reads to replicas and writes to primary for sync and async configs."""
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    pri_conn = conn_cls(rows=[{"src": "primary"}], columns=["src"])
    rep_conn = conn_cls(rows=[{"src": "replica"}], columns=["src"])
    replicas: Any = (
        ["mysql://user:pw@127.0.0.3:3308/appdb"] if mode == "async" else [{"host": "127.0.0.2", "port": 3307}]
    )
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pri_conn,
        replicas=replicas,
    )
    assert cfg.has_replicas is True
    replica_cfg = cfg.replica_groups["default"].specs[0].config
    params = replica_cfg.driver_config.parse_dsn_params_sync()
    assert (params["host"], params["port"]) == (("127.0.0.3", 3308) if mode == "async" else ("127.0.0.2", 3307))
    replica_cfg.connection_instance = cast("Any", rep_conn)

    async with enter_context(mode, cfg.provide_replica_session()) as rep_drv:
        assert await settle(mode, rep_drv.select("SELECT 'replica' AS src")) == [{"src": "replica"}]
    routing = cfg.provide_routing_session()
    assert await settle(mode, routing.select("SELECT src FROM notes")) == [{"src": "replica"}]
    await settle(mode, routing.execute("INSERT INTO notes (id) VALUES (1)"))
    assert any(call[1] == "SELECT src FROM notes" for call in rep_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (1)" for call in pri_conn.calls)


async def test_mysql_session_exit_closes_streams_when_rollback_raises_and_chains_notes(
    mode: Literal["sync", "async"],
) -> None:
    """Verify MySQL session exit closes streams even if rollback raises and chains notes via `add_note`."""
    conn: Any = FailingRollbackAsyncConn() if mode == "async" else FailingRollbackSyncConn()
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=conn,
        reset_session_on_release=True,
    )
    stream = TrackingStream()
    with pytest.raises(ValueError, match="body boom") as exc_info:
        async with enter_context(mode, cfg.provide_session()) as drv:
            drv._register_open_stream(stream)
            await settle(mode, drv.begin())
            raise ValueError("body boom")
    assert stream.closed is True
    assert any(f"{mode} rollback failure" in note for note in (exc_info.value.__notes__ or []))
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = drv.connection.execute("SELECT 1")


async def test_mysql_enter_failure_releases_lease_and_marks_driver_closed(mode: Literal["sync", "async"]) -> None:
    """Verify connection/hook/prepare failures during `__enter__`/`__aenter__` release leases and close drivers."""
    events: list[str] = []
    pool_cls: type[Any] = FakeAsyncPool if mode == "async" else FakeSyncPool
    conn_cls: type[Any] = RecordingAsyncConn if mode == "async" else RecordingSyncConn
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig

    def _fail_connect(_conn: Any) -> None:
        raise DatabaseConnectionError("Unknown MySQL server host 'bad-host'")

    cfg = cfg_cls(
        url="mysql://user:pw@bad-host:3306/appdb",
        share_pool=False,
        connection_instance=pool_cls(conn_cls, events=events),
        driver_features={"on_connection_create": _fail_connect},
    )
    with pytest.raises(DatabaseConnectionError, match="bad-host"):
        async with enter_context(mode, cfg.provide_session()):
            pass
    assert events == [f"{mode}_acquire", f"{mode}_release"]

    constructed_drivers: list[Any] = []

    def _fail_prepare(self: Any, driver: Any) -> Any:
        _ = self
        constructed_drivers.append(driver)
        raise PermissionDeniedError("Access denied for user 'svc'")

    tracking_cls: Any = type("_TrackingConfig", (cfg_cls,), {"_prepare_driver": _fail_prepare})

    events.clear()
    prepare_cfg = tracking_cls(
        url="mysql://svc:bad@127.0.0.1:3306/appdb",
        share_pool=False,
        connection_instance=pool_cls(conn_cls, events=events),
    )
    with pytest.raises(PermissionDeniedError, match="Access denied"):
        async with enter_context(mode, prepare_cfg.provide_session()):
            pass
    assert events == [f"{mode}_acquire", f"{mode}_release"]
    assert len(constructed_drivers) == 1
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = constructed_drivers[0].connection.execute("SELECT 1")


def _mysql_catalog_result(
    existing_indexes: list[dict[str, Any]], sql: str, parameters: Any
) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
    lowered = sql.lower()
    if "information_schema.tables" in lowered:
        return [], ("schema_name", "table_name")
    if "information_schema.statistics" in lowered:
        cols = ("index_name", "table_name", "is_unique", "is_primary", "columns")
        table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
        matched = [row for row in existing_indexes if table_param is None or row["table_name"] == table_param]
        return [tuple(row[c] for c in cols) for row in matched], cols
    return [("8.4.3",)], ("version",)


class _RecordingMySQLReconcileSyncConn(RecordingSyncConn):
    """Recording sync MySQL connection serving catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__(scalar="8.4.3")
        self.existing_indexes = list(existing_indexes or [])

    def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return _mysql_catalog_result(self.existing_indexes, sql, parameters)


class _RecordingMySQLReconcileAsyncConn(RecordingAsyncConn):
    """Recording async MySQL connection serving catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.existing_indexes = list(existing_indexes or [])

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return _mysql_catalog_result(self.existing_indexes, sql, parameters)


@pytest.mark.parametrize("index_already_present", [False, True])
async def test_mysql_reconcile_companion_index_metadata_and_downgrade(
    mode: Literal["sync", "async"],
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
    conn: Any = (
        _RecordingMySQLReconcileAsyncConn(existing_indexes=existing_indexes)
        if mode == "async"
        else _RecordingMySQLReconcileSyncConn(existing_indexes=existing_indexes)
    )
    cfg_cls: type[Any] = MySQLAsyncConfig if mode == "async" else MySQLSyncConfig
    driver_cls: type[Any] = MySQLAsyncDriver if mode == "async" else MySQLSyncDriver
    cfg = cfg_cls(
        url="mysql://user:pw@127.0.0.1:3306/app",
        share_pool=False,
        connection_instance=conn,
        extension_config=ext_cfg,
    )
    ctx = MigrationContext(config=cfg, driver=driver_cls(conn))
    reconcile_fn: Any = mysql_reconcile.reconcile
    downgrade_fn: Any = mysql_reconcile.downgrade
    assert await settle(mode, reconcile_fn(ctx)) is None

    executed = [*conn.scripts, *(c[1] for c in conn.calls)]
    all_sql = "\n".join(executed)
    assert "CREATE TABLE IF NOT EXISTS vtb_sessions" in all_sql
    assert "CREATE TABLE IF NOT EXISTS vtb_events" in all_sql
    assert "ENGINE=InnoDB" in all_sql
    assert any("CREATE INDEX idx_vtb_sessions_expires_at" in s for s in executed) is (not index_already_present)
    assert any("ALTER TABLE vtb_events ADD INDEX idx_vtb_events_channel_status" in s for s in executed) is (
        not index_already_present
    )

    conn.scripts.clear()
    conn.calls.clear()
    assert await settle(mode, downgrade_fn(ctx)) is None
    assert [c[1] for c in conn.calls if "DROP TABLE" in c[1]] == [
        "DROP TABLE IF EXISTS vtb_events",
        "DROP TABLE IF EXISTS vtb_sessions",
    ]
