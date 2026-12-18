"""Unit tests for Vertebra SQLSpec MSSQL adapter."""

import importlib.util
import sqlite3
import sys
from datetime import UTC, datetime, timedelta
from importlib import import_module
from pathlib import Path
from typing import Any, cast

import pytest
from sqlspec.config import ADKConfig
from sqlspec.exceptions import (
    ImproperConfigurationError as SQLSpecImproperConfigurationError,
)
from sqlspec.exceptions import (
    UniqueViolationError,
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
from vertebra.db.adapters.mssql import AsyncMSSQLDriver, MSSQLConfig, SyncMSSQLDriver
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.db.rls import TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlspec.adapters.mssql import (
    AzureEntraTokenProvider as SQLSpecMSSQLAzureEntraTokenProvider,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    MSSQLAsyncConfig,
    MSSQLAsyncDataDictionary,
    MSSQLAsyncDriver,
    MSSQLConnectionParams,
    MSSQLEventQueueStore,
    MSSQLLitestarStore,
    MSSQLPoolParams,
    MSSQLSyncConfig,
    MSSQLSyncDataDictionary,
    MSSQLSyncDriver,
    rewrite_mssql_placeholders,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    build_connection_config as build_mssql_connection_config,
)
from vertebra.extensions.sqlspec.adapters.mssql import (
    reconcile as mssql_reconcile,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk import (
    MSSQLADKConfig,
    MSSQLAsyncADKArtifactStore,
    MSSQLAsyncADKMemoryStore,
    MSSQLAsyncADKStore,
    MSSQLSyncADKArtifactStore,
    MSSQLSyncADKMemoryStore,
    MSSQLSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.mssql.adk._common import resolve_vector_config
from vertebra.extensions.sqlspec.adapters.mssql.core import (
    build_mssql_scope_where,
    build_session_context_sql,
    build_tenant_predicate_sql,
    mssql_vector_distance_sql,
    mssql_vector_literal,
    quote_bracket_identifier,
)
from vertebra.storage import ArtifactReference
from vertebra.typing import ImproperConfigurationError, MissingDependencyError


def test_mssql_core_odbc_rewrites_savepoints_and_stores() -> None:
    """Verify MSSQL ODBC parsing, `@P1` placeholder rewrite, T-SQL savepoints, and store DDL."""
    built = build_mssql_connection_config(
        connection_config={
            "connection_string": "Server=db.internal,14330;Database=sales;Uid=svc;Pwd=secret;ApplicationIntent=ReadOnly;TrustServerCertificate=yes"
        }
    )
    assert built.host == "db.internal"
    assert built.port == 14330
    assert built.database == "sales"
    assert built.read_only_intent is True
    assert built.trust_server_certificate is True

    rewritten, count = rewrite_mssql_placeholders("SELECT '?' AS q, * FROM t WHERE a = ? AND b = $2")
    assert rewritten == "SELECT '?' AS q, * FROM t WHERE a = @P1 AND b = @P2"
    assert count == 2
    assert quote_bracket_identifier("dbo].users") == "[dbo]].users]"
    scope_sql, scope_binds = build_mssql_scope_where("app1", "usr1", "all")
    assert "N'user'" in scope_sql
    assert scope_binds == ("app1", "usr1")

    conn = RecordingSyncConn(rows=[{"v": 1}], columns=["v"])
    driver = MSSQLSyncDriver(conn)
    driver.create_savepoint("sp_one")
    driver.release_savepoint("sp_one")
    driver.rollback_to_savepoint("sp_one")
    assert ("execute", "SAVE TRANSACTION sp_one", None) in conn.calls
    assert ("execute", "ROLLBACK TRANSACTION sp_one", None) in conn.calls
    assert isinstance(driver.data_dictionary, MSSQLSyncDataDictionary)

    cfg = MSSQLSyncConfig(url="mssql://sa:pw@127.0.0.1:1433/app")
    ev_store = MSSQLEventQueueStore(cfg)
    assert ev_store._column_types() == ("NVARCHAR(MAX)", "NVARCHAR(MAX)", "DATETIMEOFFSET(6)")
    assert "IF OBJECT_ID" in ev_store._wrap_create_statement("CREATE TABLE q (id NVARCHAR(64))", "table")

    lit_store = MSSQLLitestarStore(cfg)
    lit_ddl = lit_store._table_ddl()
    assert "VARBINARY(MAX) NOT NULL" in lit_ddl
    assert "WHERE expires_at IS NOT NULL" in lit_ddl


@pytest.mark.anyio
async def test_mssql_async_driver_savepoints() -> None:
    """Verify `MSSQLAsyncDriver` delegates T-SQL savepoints and exposes `MSSQLAsyncDataDictionary`."""
    conn = RecordingAsyncConn()
    driver = MSSQLAsyncDriver(conn)
    await driver.create_savepoint("sp_async")
    await driver.rollback_to_savepoint("sp_async")
    assert ("execute", "SAVE TRANSACTION sp_async", None) in conn.calls
    assert ("execute", "ROLLBACK TRANSACTION sp_async", None) in conn.calls
    assert isinstance(driver.data_dictionary, MSSQLAsyncDataDictionary)


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_mssql_native_cursor_cache_hit_crud_output_error_and_dbapi(asynchronous: bool) -> None:
    """Verify MSSQL SQLSpec cache hit performs one native execute, CRUD/many/OUTPUT/errors, and DB-API cursor."""
    raw = sqlite3.connect(":memory:")
    raw.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    raw.execute("INSERT INTO items (id, name) VALUES (7, 'alpha')")
    raw.commit()
    cfg = MSSQLConfig(host="127.0.0.1", port=1433, database="app")
    direct_writes: list[tuple[Any, ...]] = []
    counts = {"execute": 0, "fetchall": 0}

    class _SyncCountingMSSQLCursor:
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
                raise NativeIntegrityError("Msg 2627, Level 14, State 1: Violation of PRIMARY KEY constraint")
            bound = tuple(params) if params else ()
            if "OUTPUT INSERTED.id" in sql:
                translated = sql.replace(" OUTPUT INSERTED.id", "") + " RETURNING id"
                self._cur.execute(translated, bound)
                return self
            self._cur.execute(sql, bound)
            return self

        def executemany(self, sql: str, param_sets: Any) -> Any:
            self._cur.executemany(sql, [tuple(row) for row in param_sets])
            return self

        def fetchall(self) -> list[tuple[Any, ...]]:
            counts["fetchall"] += 1
            return list(self._cur.fetchall())

        def close(self) -> None:
            self._cur.close()

    class _SyncFakeMSSQLClient:
        in_transaction: bool = False
        closed: bool = False

        def execute(self, sql: str, params: tuple[Any, ...]) -> int:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount

        def cursor(self, *, lazy_begin: bool = False) -> _SyncCountingMSSQLCursor:
            _ = lazy_begin
            return _SyncCountingMSSQLCursor()

        def close(self) -> None:
            raw.close()

    class _AsyncCountingMSSQLCursor:
        def __init__(self) -> None:
            self._inner = _SyncCountingMSSQLCursor()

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

    class _AsyncFakeMSSQLClient:
        in_transaction: bool = False
        closed: bool = False

        async def execute(self, sql: str, params: tuple[Any, ...]) -> int:
            direct_writes.append(params)
            return raw.execute(sql, params).rowcount

        def cursor(self, *, lazy_begin: bool = False) -> _AsyncCountingMSSQLCursor:
            _ = lazy_begin
            return _AsyncCountingMSSQLCursor()

        async def close(self) -> None:
            raw.close()

    if asynchronous:
        native_async = AsyncMSSQLDriver(cfg, client=cast("Any", _AsyncFakeMSSQLClient()))
        adapter_async = MSSQLAsyncDriver(native_async, statement_config=MSSQLAsyncConfig(cfg).statement_config)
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
                "INSERT INTO items (id, name) VALUES (?, ?)",
                [(10, "x"), (11, "y"), (12, "z")],
            )
            assert many.rows_affected == 3

            output_rows = await adapter_async.select(
                "INSERT INTO items (id, name) OUTPUT INSERTED.id VALUES (?, ?)",
                (30, "out-row"),
            )
            assert output_rows == [{"id": 30}]

            with pytest.raises(UniqueViolationError):
                await adapter_async.execute("INSERT INTO items (id, name) VALUES (7, 'dup') /* DUPLICATE_TRIGGER */")

            dbapi_async = AsyncDBAPIConnection("mssql+vtb_async://localhost/app", driver=native_async, share_pool=False)
            try:
                cur = dbapi_async.cursor()
                assert isinstance(cur, _AsyncCountingMSSQLCursor)
            finally:
                await dbapi_async.close()
        finally:
            await native_async.close()
        return

    native_sync = SyncMSSQLDriver(cfg, client=cast("Any", _SyncFakeMSSQLClient()))
    adapter_sync = MSSQLSyncDriver(native_sync, statement_config=MSSQLSyncConfig(cfg).statement_config)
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
            "INSERT INTO items (id, name) VALUES (?, ?)",
            [(10, "x"), (11, "y"), (12, "z")],
        )
        assert many.rows_affected == 3

        output_rows = adapter_sync.select(
            "INSERT INTO items (id, name) OUTPUT INSERTED.id VALUES (?, ?)",
            (30, "out-row"),
        )
        assert output_rows == [{"id": 30}]

        with pytest.raises(UniqueViolationError):
            adapter_sync.execute("INSERT INTO items (id, name) VALUES (7, 'dup') /* DUPLICATE_TRIGGER */")

        dbapi_sync = SyncDBAPIConnection("mssql+vtb://localhost/app", driver=native_sync, share_pool=False)
        try:
            cur = dbapi_sync.cursor()
            assert isinstance(cur, _SyncCountingMSSQLCursor)
        finally:
            dbapi_sync.close()
    finally:
        native_sync.close()


@pytest.mark.anyio
async def test_mssql_session_context_isolation_streams_and_mark_closed() -> None:
    """Verify sync/async MSSQL session contexts yield distinct drivers, close open streams, and mark closed."""
    sync_conn = RecordingSyncConn()
    sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=sync_conn,
    )
    sync_stream = TrackingStream()
    with sync_cfg.provide_session("primary", timeout=5) as d1, sync_cfg.provide_session("primary") as d2:
        assert d1 is not d2
        assert isinstance(d1, MSSQLSyncDriver)
        assert isinstance(d2, MSSQLSyncDriver)
        assert d1.native_driver is sync_conn
        assert d2.native_driver is sync_conn
        d1._register_open_stream(sync_stream)
    assert sync_stream.closed is True
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = d2.connection.execute("SELECT 1")

    async_conn = RecordingAsyncConn()
    async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=async_conn,
    )
    async_stream = TrackingStream()
    async with async_cfg.provide_session("primary") as ad1, async_cfg.provide_session("primary") as ad2:
        assert ad1 is not ad2
        assert isinstance(ad1, MSSQLAsyncDriver)
        assert isinstance(ad2, MSSQLAsyncDriver)
        assert ad1.native_driver is async_conn
        assert ad2.native_driver is async_conn
        ad1._register_open_stream(async_stream)
    assert async_stream.closed is True
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad1.connection.execute("SELECT 1")
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = ad2.connection.execute("SELECT 1")


@pytest.mark.anyio
async def test_mssql_reset_session_on_release_and_connection_hooks() -> None:
    """Verify `reset_session_on_release=True` rolls back state, executes `sp_reset_connection`, and runs hooks."""
    sync_conn = RecordingSyncConn()
    sync_hooks: list[Any] = []
    sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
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
    assert ("execute", "EXEC sp_reset_connection", None) in sync_conn.calls
    with sync_cfg.provide_connection() as conn:
        leased_conn: object = conn
        assert leased_conn is sync_conn
    assert len(sync_hooks) == 1
    assert sync_conn.calls.count(("execute", "EXEC sp_reset_connection", None)) == 2

    async_conn = RecordingAsyncConn()
    async_hooks: list[Any] = []
    async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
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
    assert ("execute", "EXEC sp_reset_connection", None) in async_conn.calls
    async with async_cfg.provide_connection() as aconn:
        leased_aconn: object = aconn
        assert leased_aconn is async_conn
    assert len(async_hooks) == 1
    assert async_conn.calls.count(("execute", "EXEC sp_reset_connection", None)) == 2


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
def test_mssql_replicas_reject_boolean_shorthand(config_cls: type[Any]) -> None:
    """Verify MSSQL adapters reject `replicas=True` shorthand with `ImproperConfigurationError`."""
    with pytest.raises(ImproperConfigurationError, match="explicit replica"):
        config_cls(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            replicas=True,
            share_pool=False,
        )


@pytest.mark.anyio
async def test_mssql_replicas_routing_and_derive_pool() -> None:
    """Verify MSSQL `replicas=` routes reads/writes and `derive_pool` preserves concrete specialization."""
    pri_sync_conn = RecordingSyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_sync_conn = RecordingSyncConn(rows=[{"src": "replica"}], columns=["src"])
    sync_hooks: list[Any] = []
    sync_hook = sync_hooks.append
    sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=pri_sync_conn,
        reset_session_on_release=True,
        driver_features={"on_connection_create": sync_hook},
        replicas=[{"host": "127.0.0.2", "port": 1434}],
    )
    assert sync_cfg.has_replicas is True
    replica_cfg = sync_cfg.replica_groups["default"].specs[0].config
    assert type(replica_cfg) is MSSQLSyncConfig
    assert replica_cfg.driver_config.host == "127.0.0.2"
    assert replica_cfg.driver_config.port == 1434
    assert replica_cfg.driver_config.database == "appdb"
    assert replica_cfg.driver_features.get("reset_session_on_release") is True
    assert replica_cfg.driver_features.get("on_connection_create") is sync_hook
    replica_cfg.connection_instance = cast("Any", rep_sync_conn)

    derived_sync = sync_cfg.derive_pool(host="127.0.0.4", port=1436)
    assert type(derived_sync) is MSSQLSyncConfig
    assert derived_sync.driver_config.host == "127.0.0.4"
    assert derived_sync.driver_config.port == 1436
    assert derived_sync.driver_features.get("reset_session_on_release") is True

    with sync_cfg.provide_replica_session() as rep_drv:
        assert rep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    routing = sync_cfg.provide_routing_session()
    assert routing.select("SELECT src FROM notes") == [{"src": "replica"}]
    routing.execute("INSERT INTO notes (id) VALUES (1)")
    assert any(call[1] == "SELECT src FROM notes" for call in rep_sync_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (1)" for call in pri_sync_conn.calls)

    pri_async_conn = RecordingAsyncConn(rows=[{"src": "primary"}], columns=["src"])
    rep_async_conn = RecordingAsyncConn(rows=[{"src": "replica"}], columns=["src"])
    async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=pri_async_conn,
        reset_session_on_release=True,
        replicas=["mssql://sa:test-token-placeholder@127.0.0.3:1435/appdb"],
    )
    assert async_cfg.has_replicas is True
    async_replica_cfg = async_cfg.replica_groups["default"].specs[0].config
    assert type(async_replica_cfg) is MSSQLAsyncConfig
    assert async_replica_cfg.driver_config.host == "127.0.0.3"
    assert async_replica_cfg.driver_config.port == 1435
    assert async_replica_cfg.driver_features.get("reset_session_on_release") is True
    async_replica_cfg.connection_instance = cast("Any", rep_async_conn)

    derived_async = async_cfg.derive_pool(host="127.0.0.5", port=1437)
    assert type(derived_async) is MSSQLAsyncConfig
    assert derived_async.driver_config.host == "127.0.0.5"
    assert derived_async.driver_config.port == 1437
    assert derived_async.driver_features.get("reset_session_on_release") is True

    async with async_cfg.provide_replica_session() as arep_drv:
        assert await arep_drv.select("SELECT 'replica' AS src") == [{"src": "replica"}]
    arouting = async_cfg.provide_routing_session()
    assert await arouting.select("SELECT src FROM notes") == [{"src": "replica"}]
    await arouting.execute("INSERT INTO notes (id) VALUES (2)")
    assert any(call[1] == "SELECT src FROM notes" for call in rep_async_conn.calls)
    assert any(call[1] == "INSERT INTO notes (id) VALUES (2)" for call in pri_async_conn.calls)


@pytest.mark.anyio
async def test_mssql_session_exit_releases_and_rolls_back_on_savepoint_error() -> None:
    """Verify savepoint/session exit errors roll back uncommitted transactions, release leases, and close drivers."""
    events: list[str] = []

    class _FailingReleaseSyncConn(RecordingSyncConn):
        def release_savepoint(self, name: str) -> None:
            _ = name
            raise RuntimeError("savepoint release boom")

    class _FailingReleaseAsyncConn(RecordingAsyncConn):
        async def release_savepoint(self, name: str) -> None:
            _ = name
            raise RuntimeError("async savepoint release boom")

    sync_conn = _FailingReleaseSyncConn()
    sync_cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=FakeSyncPool(sync_conn, events=events),
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match="savepoint release boom"), sync_cfg.provide_session() as s_drv:
        s_drv.begin()
        s_drv.create_savepoint("sp_1")
        s_drv.release_savepoint("sp_1")
    assert events == ["sync_acquire", "sync_release"]
    assert sync_conn.in_transaction is False
    assert "rollback" in sync_conn.tx_events
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = s_drv.connection.execute("SELECT 1")

    events.clear()
    async_conn = _FailingReleaseAsyncConn()
    async_cfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=FakeAsyncPool(async_conn, events=events),
        reset_session_on_release=True,
    )
    with pytest.raises(RuntimeError, match="async savepoint release boom"):
        async with async_cfg.provide_session() as a_drv:
            await a_drv.begin()
            await a_drv.create_savepoint("sp_1")
            await a_drv.release_savepoint("sp_1")
    assert events == ["async_acquire", "async_release"]
    assert async_conn.in_transaction is False
    assert "rollback" in async_conn.tx_events
    with pytest.raises(SQLSpecImproperConfigurationError, match="already closed"):
        _ = a_drv.connection.execute("SELECT 1")


class _MSSQLADKScriptedConn:
    """Query-routing recording MSSQL connection double for statement-shape and transaction tests."""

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


class _MSSQLADKAsyncScriptedConn:
    """Async query-routing recording MSSQL connection double for statement-shape and transaction tests."""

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


def test_mssql_adk_config_and_missing_dependency(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify MSSQL ADK aligned config keys and MissingDependencyError without google-adk."""
    adk_module = import_module("vertebra.extensions.sqlspec.adapters.mssql.adk")

    expected_keys = {
        "memory_table",
        "artifact_table",
        "enable_memory",
        "memory_use_fts",
        "memory_max_results",
        "memory_retention_days",
        "json_type",
        "native_json",
        "owner_id_column",
    }
    config_keys = set(MSSQLADKConfig.__optional_keys__) | set(ADKConfig.__optional_keys__)
    assert expected_keys <= config_keys

    adk_file = Path(adk_module.__file__ or "")
    spec = importlib.util.spec_from_file_location("_test_mssql_adk_missing_dep", adk_file)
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
async def test_mssql_adk_session_deltas_events_and_transactions(is_async_mode: bool) -> None:
    """Verify MSSQL ADK session deltas, merged-state returns, event appends, and transaction rollbacks."""
    now = datetime(2026, 11, 17, 4, 0, tzinfo=UTC)
    app_state_store: dict[str, Any] = {"app:existing": "yes"}
    user_state_store: dict[str, Any] = {"user:existing": 1}
    session_state_value: dict[str, Any] = {"local": 1}
    missing_session_mode = False
    missing_event_target = False

    def _handler(op: str, sql: str, params: Any) -> Any:
        _ = params
        if op == "execute":
            if "INSERT INTO [dbo].[adk_event]" in sql and "SELECT" in sql and missing_event_target:
                return 0
            return 1
        if op == "execute_with_description":
            if "FROM [dbo].[adk_session]" in sql:
                if missing_session_mode:
                    return [], ["id", "app_name", "user_id", "state", "create_time", "update_time"]
                return [
                    ("sess-1", "app-1", "user-1", session_state_value, now, now),
                ], ["id", "app_name", "user_id", "state", "create_time", "update_time"]
            if "FROM [dbo].[adk_app_state]" in sql:
                return [(app_state_store,)], ["state"]
            if "FROM [dbo].[adk_user_state]" in sql:
                return [(user_state_store,)], ["state"]
            if "FROM [dbo].[adk_event]" in sql:
                return [
                    ("ev-2", "app-1", "user-1", "sess-1", "inv-2", now + timedelta(seconds=1), '{"n": 2}'),
                    ("ev-1", "app-1", "user-1", "sess-1", "inv-1", now, '{"n": 1}'),
                ], ["id", "app_name", "user_id", "session_id", "invocation_id", "timestamp", "event_data"]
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
        conn = _MSSQLADKScriptedConn(_handler)
        cfg = MSSQLSyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=conn,
        )
        store = MSSQLSyncADKStore(cfg)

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
        assert any(
            "SELECT TOP (1) state FROM [dbo].[adk_app_state] WITH (UPDLOCK, HOLDLOCK) WHERE app_name = ?" in c[1]
            for c in conn.calls
        )
        assert any(
            "SELECT TOP (1) state FROM [dbo].[adk_user_state] WITH (UPDLOCK, HOLDLOCK) WHERE app_name = ? AND user_id = ?"
            in c[1]
            for c in conn.calls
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
        with pytest.raises(RuntimeError, match=r"^Failed to reload newly created MSSQL ADK session sess-1$"):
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
        assert any("UPDATE [dbo].[adk_session] SET update_time" in c[1] for c in conn.calls)
        assert any("SELECT TOP (1) id, app_name, user_id, state" in c[1] for c in conn.calls)
        assert store.get_app_state("app-1") == app_state_store
        assert store.get_user_state("app-1", "user-1") == user_state_store

        with pytest.raises(ValueError, match="event_record scope"):
            store.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})

        conn.calls.clear()
        conn.tx_events.clear()
        store.append_event(ev_record)
        assert any("INSERT INTO [dbo].[adk_event]" in c[1] and "FROM [dbo].[adk_session]" in c[1] for c in conn.calls)
        assert conn.tx_events == ["commit"]

        conn.tx_events.clear()
        missing_event_target = True
        with pytest.raises(ValueError, match="Session sess-1 not found"):
            store.append_event(ev_record)
        assert "rollback" in conn.tx_events
        assert "commit" not in conn.tx_events
        missing_event_target = False

        conn.calls.clear()
        events = store.get_events("app-1", "user-1", "sess-1", limit=2)
        assert [ev["id"] for ev in events] == ["ev-1", "ev-2"]
        assert any("JOIN [dbo].[adk_session]" in c[1] and "ORDER BY e.timestamp DESC" in c[1] for c in conn.calls)
        return

    aconn = _MSSQLADKAsyncScriptedConn(_handler)
    acfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=aconn,
    )
    astore = MSSQLAsyncADKStore(acfg)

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
    with pytest.raises(RuntimeError, match=r"^Failed to reload newly created MSSQL ADK session sess-1$"):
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
    assert any("UPDATE [dbo].[adk_session] SET update_time" in c[1] for c in aconn.calls)
    assert any("SELECT TOP (1) id, app_name, user_id, state" in c[1] for c in aconn.calls)
    assert await astore.get_app_state("app-1") == app_state_store
    assert await astore.get_user_state("app-1", "user-1") == user_state_store

    with pytest.raises(ValueError, match="event_record scope"):
        await astore.append_event_and_update_state(bad_ev, "app-1", "user-1", "sess-1", {})

    aconn.calls.clear()
    aconn.tx_events.clear()
    await astore.append_event(ev_record)
    assert any("INSERT INTO [dbo].[adk_event]" in c[1] and "FROM [dbo].[adk_session]" in c[1] for c in aconn.calls)
    assert aconn.tx_events == ["commit"]

    aconn.tx_events.clear()
    missing_event_target = True
    with pytest.raises(ValueError, match="Session sess-1 not found"):
        await astore.append_event(ev_record)
    assert "rollback" in aconn.tx_events
    assert "commit" not in aconn.tx_events
    missing_event_target = False

    aconn.calls.clear()
    events_a = await astore.get_events("app-1", "user-1", "sess-1", limit=2)
    assert [ev["id"] for ev in events_a] == ["ev-1", "ev-2"]
    assert any("JOIN [dbo].[adk_session]" in c[1] and "ORDER BY e.timestamp DESC" in c[1] for c in aconn.calls)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("adk_options", "expected_json_col"),
    [
        ({"json_type": "JSON"}, "JSON"),
        ({"json_type": "NVARCHAR(MAX)"}, "NVARCHAR(MAX)"),
        ({"native_json": True}, "JSON"),
        ({}, "NVARCHAR(MAX)"),
    ],
)
async def test_mssql_adk_memory_json_type_like_search_and_owner_scoped_delete(
    is_async_mode: bool,
    adk_options: dict[str, Any],
    expected_json_col: str,
) -> None:
    """Verify MSSQL ADK memory DDL json_type detection, LIKE search, embedding error, and owner-scoped delete."""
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
            "content_text": "sqlserver migration",
            "metadata_json": None,
            "inserted_at": now,
        }
    ]

    def _handler(op: str, sql: str, params: Any) -> Any:
        _ = params
        if op == "execute_with_description":
            if "@@VERSION" in sql or "SERVERPROPERTY" in sql:
                return [("Microsoft SQL Server 2022 (RTM) - 16.0.1000.6",)], ["version"]
            if "sys.indexes" in sql:
                return [], ["table_name", "index_name", "columns", "is_unique", "is_primary"]
            cols = list(sample_rows[0].keys())
            return [tuple(r[c] for c in cols) for r in sample_rows], cols
        if op == "execute":
            if "DELETE FROM [sales].[adk_memory_custom]" in sql:
                return 2
            return 1
        return []

    ext_cfg = {
        "adk": {
            "memory_table": "sales.adk_memory_custom",
            "memory_use_fts": True,
            "memory_max_results": 10,
            "memory_retention_days": 30,
            "create_schema": True,
            **adk_options,
        }
    }

    if not is_async_mode:
        conn = _MSSQLADKScriptedConn(_handler)
        cfg = MSSQLSyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=conn,
            extension_config=ext_cfg,
        )
        mem = MSSQLSyncADKMemoryStore(cfg)
        mem.create_tables()
        ddl_sql = next(c[1] for c in conn.calls if "CREATE TABLE [sales].[adk_memory_custom]" in c[1])
        assert f"content_json {expected_json_col} NOT NULL" in ddl_sql
        assert f"metadata_json {expected_json_col} NULL" in ddl_sql
        assert "UNIQUE (app_name, user_id, event_id)" in ddl_sql

        conn.calls.clear()
        hits = mem.search_entries("sqlserver", "app-a", "u1", limit=5)
        assert [h["id"] for h in hits] == ["m1"]
        search_call = next(c for c in conn.calls if "LIKE ? ESCAPE N'\\'" in c[1])
        assert "[sales].[adk_memory_custom]" in search_call[1]
        assert mem.search_entries("   ", "app-a", "u1") == []
        assert mem.search_entries("sqlserver", "app-a", "u1", limit=0) == []
        with pytest.raises(ImproperConfigurationError, match="Vector embeddings"):
            mem.search_entries("sqlserver", "app-a", "u1", embedding=[0.1, 0.2])

        conn.calls.clear()
        deleted = mem.delete_entries_by_session("s1", "app-a", "u1")
        assert deleted == 2
        del_call = next(c for c in conn.calls if c[0] == "execute")
        assert (
            del_call[1]
            == "DELETE FROM [sales].[adk_memory_custom] WHERE session_id = ? AND app_name = ? AND user_id = ?"
        )
        assert del_call[2] == ["s1", "app-a", "u1"]
        return

    aconn = _MSSQLADKAsyncScriptedConn(_handler)
    acfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=aconn,
        extension_config=ext_cfg,
    )
    amem = MSSQLAsyncADKMemoryStore(acfg)
    await amem.create_tables()
    ddl_sql_a = next(c[1] for c in aconn.calls if "CREATE TABLE [sales].[adk_memory_custom]" in c[1])
    assert f"content_json {expected_json_col} NOT NULL" in ddl_sql_a
    assert f"metadata_json {expected_json_col} NULL" in ddl_sql_a
    assert "UNIQUE (app_name, user_id, event_id)" in ddl_sql_a

    aconn.calls.clear()
    hits_a = await amem.search_entries("sqlserver", "app-a", "u1", limit=5)
    assert [h["id"] for h in hits_a] == ["m1"]
    search_call_a = next(c for c in aconn.calls if "LIKE ? ESCAPE N'\\'" in c[1])
    assert "[sales].[adk_memory_custom]" in search_call_a[1]
    assert await amem.search_entries("   ", "app-a", "u1") == []
    assert await amem.search_entries("sqlserver", "app-a", "u1", limit=0) == []
    with pytest.raises(ImproperConfigurationError, match="Vector embeddings"):
        await amem.search_entries("sqlserver", "app-a", "u1", embedding=[0.1, 0.2])

    aconn.calls.clear()
    deleted_a = await amem.delete_entries_by_session("s1", "app-a", "u1")
    assert deleted_a == 2
    del_call_a = next(c for c in aconn.calls if c[0] == "execute")
    assert (
        del_call_a[1] == "DELETE FROM [sales].[adk_memory_custom] WHERE session_id = ? AND app_name = ? AND user_id = ?"
    )
    assert del_call_a[2] == ["s1", "app-a", "u1"]


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_mssql_adk_artifact_store_versioning_and_transactions(is_async_mode: bool) -> None:
    """Verify MSSQL ADK artifact store DDL, MERGE statements, versioning, transactions, and missing-table handling."""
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
            raise RuntimeError("Msg 208: Invalid object name 'dbo.adk_artifacts_custom'")
        if op == "execute_with_description":
            if "SELECT MAX(version)" in sql:
                return [(1,)], ["max_ver"]
            if "SELECT DISTINCT filename" in sql:
                return [("report.json",)], ["filename"]
            if "SELECT TOP (1) *" in sql:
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
    ext_cfg = {"adk": {"artifact_table": "adk_artifacts_custom", "json_type": "JSON"}}

    if not is_async_mode:
        conn = _MSSQLADKScriptedConn(_handler)
        cfg = MSSQLSyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=conn,
            extension_config=ext_cfg,
        )
        art = MSSQLSyncADKArtifactStore(cfg)
        art.create_table()
        assert any(
            "CREATE TABLE [dbo].[adk_artifacts_custom]" in c[1] and "custom_metadata JSON NULL" in c[1]
            for c in conn.calls
        )

        art.insert_artifact_reference("app-1", "user-1", "report.json", ref, session_id="sess-1")
        assert any("MERGE INTO [dbo].[adk_artifacts_custom] WITH (HOLDLOCK)" in c[1] for c in conn.calls)
        fetched_ref = art.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1")
        assert fetched_ref is not None and fetched_ref.version == 1
        assert any("ORDER BY version DESC" in c[1] for c in conn.calls)
        exact_art = art.get_artifact("app-1", "user-1", "report.json", session_id="sess-1", version=1)
        assert exact_art is not None and exact_art["version"] == 1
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

    aconn = _MSSQLADKAsyncScriptedConn(_handler)
    acfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=aconn,
        extension_config=ext_cfg,
    )
    aart = MSSQLAsyncADKArtifactStore(acfg)
    await aart.create_table()
    assert any(
        "CREATE TABLE [dbo].[adk_artifacts_custom]" in c[1] and "custom_metadata JSON NULL" in c[1] for c in aconn.calls
    )

    await aart.insert_artifact_reference("app-1", "user-1", "report.json", ref, session_id="sess-1")
    assert any("MERGE INTO [dbo].[adk_artifacts_custom] WITH (HOLDLOCK)" in c[1] for c in aconn.calls)
    fetched_ref_a = await aart.get_artifact_reference("app-1", "user-1", "report.json", session_id="sess-1")
    assert fetched_ref_a is not None and fetched_ref_a.version == 1
    assert any("ORDER BY version DESC" in c[1] for c in aconn.calls)
    exact_art_a = await aart.get_artifact("app-1", "user-1", "report.json", session_id="sess-1", version=1)
    assert exact_art_a is not None and exact_art_a["version"] == 1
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


class _RecordingMSSQLReconcileSyncConn(RecordingSyncConn):
    """Recording sync MSSQL connection serving T-SQL catalog table/index metadata for reconciliation tests."""

    def __init__(self, *, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        super().__init__()
        self.existing_indexes = list(existing_indexes or [])

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        self.calls.append(("execute_with_description", sql, parameters))
        lowered = sql.lower()
        if "from sys.tables" in lowered or "from information_schema.tables" in lowered:
            return [], ["schema_name", "table_name"]
        if "from sys.indexes" in lowered:
            cols = ["schema_name", "table_name", "index_name", "type_desc", "is_unique", "is_primary"]
            table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
            matched = [row for row in self.existing_indexes if table_param is None or row["table_name"] == table_param]
            return [tuple(row[c] for c in cols) for row in matched], cols
        return [], ["value"]


class _RecordingMSSQLReconcileAsyncConn(RecordingAsyncConn):
    """Recording async MSSQL connection serving T-SQL catalog table/index metadata for reconciliation tests."""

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
        if "from sys.tables" in lowered or "from information_schema.tables" in lowered:
            return [], ["schema_name", "table_name"]
        if "from sys.indexes" in lowered:
            cols = ["schema_name", "table_name", "index_name", "type_desc", "is_unique", "is_primary"]
            table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
            matched = [row for row in self.existing_indexes if table_param is None or row["table_name"] == table_param]
            return [tuple(row[c] for c in cols) for row in matched], cols
        return [], ["value"]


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
async def test_mssql_reconcile_companion_index_metadata_and_downgrade(
    is_async_mode: bool,
    index_already_present: bool,
) -> None:
    """Verify MSSQL reconcile checks `get_indexes()` via `metadata_has_index` and emits guarded T-SQL DDL."""
    existing_indexes = (
        [
            {
                "schema_name": "dbo",
                "table_name": "vtb_sessions",
                "index_name": "IX_vtb_sessions_expires_at",
                "type_desc": "NONCLUSTERED",
                "is_unique": 0,
                "is_primary": 0,
            },
            {
                "schema_name": "dbo",
                "table_name": "vtb_events",
                "index_name": "idx_vtb_events_channel_status",
                "type_desc": "NONCLUSTERED",
                "is_unique": 0,
                "is_primary": 0,
            },
        ]
        if index_already_present
        else []
    )
    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
    }

    if is_async_mode:
        aconn = _RecordingMSSQLReconcileAsyncConn(existing_indexes=existing_indexes)
        acfg = MSSQLAsyncConfig(
            url="mssql://sa:pw@127.0.0.1:1433/app",
            share_pool=False,
            connection_instance=aconn,
            extension_config=ext_cfg,
        )
        driver = MSSQLAsyncDriver(aconn)
        ctx = MigrationContext(config=acfg, driver=driver)
        awaitable = mssql_reconcile.reconcile(ctx)
        assert awaitable is not None
        await awaitable

        executed = [*aconn.scripts, *(c[1] for c in aconn.calls)]
        all_sql = "\n".join(executed)
        assert "CREATE TABLE [dbo].[vtb_sessions]" in all_sql
        assert "IF OBJECT_ID(N'[dbo].[vtb_events]', N'U') IS NULL BEGIN CREATE TABLE vtb_events" in all_sql
        has_lit_idx = any(
            "CREATE INDEX [IX_vtb_sessions_expires_at]" in s and "sys.indexes" in s and "CREATE TABLE" not in s
            for s in executed
        )
        has_ev_idx = any("CREATE INDEX idx_vtb_events_channel_status" in s and "sys.indexes" in s for s in executed)
        assert has_lit_idx is (not index_already_present)
        assert has_ev_idx is (not index_already_present)

        aconn.scripts.clear()
        aconn.calls.clear()
        down_awaitable = mssql_reconcile.downgrade(ctx)
        assert down_awaitable is not None
        await down_awaitable
        drop_sql = [c[1] for c in aconn.calls if "DROP TABLE" in c[1]]
        assert len(drop_sql) == 2
        assert "[dbo].[vtb_events]" in drop_sql[0]
        assert "[dbo].[vtb_sessions]" in drop_sql[1]
        return

    conn = _RecordingMSSQLReconcileSyncConn(existing_indexes=existing_indexes)
    cfg = MSSQLSyncConfig(
        url="mssql://sa:pw@127.0.0.1:1433/app",
        share_pool=False,
        connection_instance=conn,
        extension_config=ext_cfg,
    )
    sdriver = MSSQLSyncDriver(conn)
    sctx = MigrationContext(config=cfg, driver=sdriver)
    assert mssql_reconcile.reconcile(sctx) is None

    executed = [*conn.scripts, *(c[1] for c in conn.calls)]
    all_sql = "\n".join(executed)
    assert "CREATE TABLE [dbo].[vtb_sessions]" in all_sql
    assert "IF OBJECT_ID(N'[dbo].[vtb_events]', N'U') IS NULL BEGIN CREATE TABLE vtb_events" in all_sql
    has_lit_idx = any(
        "CREATE INDEX [IX_vtb_sessions_expires_at]" in s and "sys.indexes" in s and "CREATE TABLE" not in s
        for s in executed
    )
    has_ev_idx = any("CREATE INDEX idx_vtb_events_channel_status" in s and "sys.indexes" in s for s in executed)
    assert has_lit_idx is (not index_already_present)
    assert has_ev_idx is (not index_already_present)

    conn.scripts.clear()
    conn.calls.clear()
    assert mssql_reconcile.downgrade(sctx) is None
    drop_sql = [c[1] for c in conn.calls if "DROP TABLE" in c[1]]
    assert len(drop_sql) == 2
    assert "[dbo].[vtb_events]" in drop_sql[0]
    assert "[dbo].[vtb_sessions]" in drop_sql[1]


@pytest.mark.parametrize(
    ("raw_encrypt", "expected_encryption"),
    [
        (True, "required"),
        (False, "off"),
        ("1", "required"),
        ("0", "off"),
        ("strict", "strict"),
        ("optional", "optional"),
    ],
)
def test_mssql_build_connection_config_coerces_encrypt_and_maps_dict_kwargs(
    raw_encrypt: bool | str,
    expected_encryption: str,
) -> None:
    """`build_connection_config` coerces boolean/string `encrypt` and maps `MSSQLConnectionParams` dict kwargs."""
    cfg = build_mssql_connection_config(
        connection_config={
            "server": "sql.corp.example,14331",
            "db": "analytics",
            "uid": "svc_reader",
            "pwd": "secret-placeholder",
            "encrypt": raw_encrypt,
            "hostname_in_certificate": "cert.corp.example",
            "appname": "reporting-svc",
            "application_intent": "ReadOnly",
            "trust": "yes",
            "min_size": 2,
            "max_size": 8,
        }
    )
    assert cfg.host == "sql.corp.example"
    assert cfg.port == 14331
    assert cfg.database == "analytics"
    assert cfg.user == "svc_reader"
    assert cfg.encryption == expected_encryption
    assert cfg.server_name == "cert.corp.example"
    assert cfg.application_name == "reporting-svc"
    assert cfg.read_only_intent is True
    assert cfg.trust_server_certificate is True
    assert cfg.pool_min_size == 2
    assert cfg.pool_max_size == 8
    assert SQLSpecMSSQLAzureEntraTokenProvider.__name__ == "AzureEntraTokenProvider"


@pytest.mark.parametrize(
    "param_key",
    sorted({*MSSQLConnectionParams.__annotations__, *MSSQLPoolParams.__annotations__}),
)
def test_mssql_sqlspec_param_typeddict_keys_are_not_rejected_as_unknown(param_key: str) -> None:
    """Every key the MSSQL parameter TypedDicts declare reaches value validation instead of the unknown-key error."""
    message = ""
    try:
        MSSQLSyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", param_key: None},
            share_pool=False,
        )
    except (ImproperConfigurationError, TypeError) as exc:
        message = str(exc)

    assert "parameter(s)" not in message


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("bad_params", "expected_match"),
    [
        ({"authentication": "ActiveDirectoryPassword"}, "ActiveDirectoryPassword"),
        ({"fedauth": "ActiveDirectoryPassword"}, "ActiveDirectoryPassword"),
        (
            {"connection_string": "Server=db.internal;Authentication=ActiveDirectoryPassword;"},
            "AzureEntraTokenProvider",
        ),
        (
            {"connection_string": "Server=db.internal;FedAuth=ActiveDirectoryPassword;"},
            "ActiveDirectoryPassword",
        ),
        ({"authentication": "UnsupportedMode"}, "Unsupported MSSQL authentication"),
        ({"fedauth": "UnknownFedAuth"}, "Unsupported MSSQL fedauth"),
        (
            {"authentication": "ActiveDirectoryDefault", "fedauth": "ActiveDirectoryServicePrincipal"},
            "Conflicting MSSQL",
        ),
        ({"authentication": "SqlPassword", "client_id": "cid"}, "SqlPassword"),
        ({"pool_recycle": 300}, "pool_recycle"),
        ({"unknown_mssql_opt": True}, "unknown_mssql_opt"),
        ({"extra": {"unsupported_nested": 1}}, "unsupported_nested"),
    ],
)
def test_mssql_sqlspec_rejects_unsupported_and_entra_params(
    config_cls: type[Any],
    bad_params: dict[str, Any],
    expected_match: str,
) -> None:
    """`MSSQLSyncConfig` and `MSSQLAsyncConfig` fail loudly on unsupported and Entra ROPC keys."""
    with pytest.raises(ImproperConfigurationError, match=expected_match):
        config_cls(
            connection_config={"host": "127.0.0.1", "database": "master", **bad_params},
            share_pool=False,
        )


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("entra_params", "expected_provider_attrs", "expected_aad_token"),
    [
        (
            {
                "client_id": "cid-placeholder",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
            },
            {
                "client_id": "cid-placeholder",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
            },
            None,
        ),
        (
            {"fedauth": "ActiveDirectoryDefault"},
            {"scope": "https://database.windows.net/.default"},
            None,
        ),
        (
            {
                "authentication": "ActiveDirectoryServicePrincipal",
                "client_id": "sp-client",
                "client_secret": "test-token-placeholder",
                "tenant_id": "contoso.onmicrosoft.com",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
            {
                "client_id": "sp-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "authority_host": "https://login.microsoftonline.com",
                "scope": "https://custom.database.windows.net/.default",
            },
            None,
        ),
        (
            {
                "authentication": "ActiveDirectoryWorkloadIdentity",
                "client_id": "wi-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
            },
            {
                "client_id": "wi-client",
                "tenant_id": "contoso.onmicrosoft.com",
                "federated_token_file": "/var/run/secrets/azure/tokens/azure-identity-token",
            },
            None,
        ),
        (
            {
                "fedauth": "ActiveDirectoryManagedIdentity",
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
            },
            {
                "imds_endpoint": "http://169.254.169.254/metadata/identity/oauth2/token",
                "token_endpoint": "https://login.microsoftonline.com/contoso/oauth2/v2.0/token",
            },
            None,
        ),
        (
            {"authentication": "ActiveDirectoryInteractive"},
            {"scope": "https://database.windows.net/.default"},
            None,
        ),
        (
            {
                "connection_string": (
                    "Server=127.0.0.1;Database=master;"
                    "Authentication=ActiveDirectoryServicePrincipal;"
                    "tenant_id=contoso.onmicrosoft.com;client_id=odbc-client;"
                    "client_secret=test-token-placeholder;"
                )
            },
            {"tenant_id": "contoso.onmicrosoft.com", "client_id": "odbc-client"},
            None,
        ),
        (
            {"access_token": "test-token-placeholder"},
            None,
            "test-token-placeholder",
        ),
        (
            {"aad_token": "test-token-placeholder"},
            None,
            "test-token-placeholder",
        ),
        (
            {"connection_string": "Server=127.0.0.1;Database=master;access_token=test-token-placeholder;"},
            None,
            "test-token-placeholder",
        ),
    ],
)
def test_mssql_sqlspec_forwards_non_ropc_entra_params(
    config_cls: type[Any],
    entra_params: dict[str, Any],
    expected_provider_attrs: dict[str, Any] | None,
    expected_aad_token: str | None,
) -> None:
    """`MSSQLSyncConfig` and `MSSQLAsyncConfig` forward non-ROPC Entra params and `access_token`."""
    cfg = config_cls(
        connection_config={"host": "127.0.0.1", "database": "master", **entra_params},
        share_pool=False,
    )
    driver_cfg = cfg.driver_config
    assert driver_cfg.aad_token == expected_aad_token
    if expected_provider_attrs is None:
        assert driver_cfg.token_provider is None
    else:
        assert isinstance(driver_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
        for attr, expected_val in expected_provider_attrs.items():
            assert getattr(driver_cfg.token_provider, attr) == expected_val


def test_mssql_sqlspec_explicit_token_provider_takes_precedence() -> None:
    """Explicit `token_provider` is preserved without synthesis or `access_token` fallback."""
    explicit = SQLSpecMSSQLAzureEntraTokenProvider(
        fetcher=lambda _scope: ("test-token-placeholder", 9999.0),
    )
    cfg = build_mssql_connection_config(
        connection_config={
            "host": "127.0.0.1",
            "database": "master",
            "token_provider": explicit,
            "access_token": "test-token-placeholder-ignored",
            "client_id": "cid-ignored",
        }
    )
    assert cfg.token_provider == explicit.with_default_scope("https://database.windows.net/.default")
    assert cfg.aad_token is None


@pytest.mark.parametrize("config_cls", [MSSQLSyncConfig, MSSQLAsyncConfig])
@pytest.mark.parametrize(
    ("url", "dict_kwargs", "expected_attrs", "expected_aad_token"),
    [
        (
            "mssql://127.0.0.1:1433/master?authentication=ActiveDirectoryServicePrincipal&tenant_id=url-tenant&client_id=url-client",
            {"client_secret": "test-token-placeholder"},
            {
                "tenant_id": "url-tenant",
                "client_id": "url-client",
                "client_secret": "test-token-placeholder",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?authentication=ActiveDirectoryServicePrincipal&tenant_id=url-tenant&client_id=url-client&scope=https://custom.scope/.default",
            {"client_id": "override-client", "client_secret": "test-token-placeholder"},
            {
                "tenant_id": "url-tenant",
                "client_id": "override-client",
                "client_secret": "test-token-placeholder",
                "scope": "https://custom.scope/.default",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?tenant_id=url-tenant&authority_host=https://login.microsoftonline.us",
            {"fedauth": "ActiveDirectoryWorkloadIdentity", "client_id": "wi-client"},
            {
                "tenant_id": "url-tenant",
                "client_id": "wi-client",
                "authority_host": "https://login.microsoftonline.us",
            },
            None,
        ),
        (
            "mssql://127.0.0.1:1433/master?aad_token=test-token-placeholder&tenant_id=url-tenant",
            {"client_id": "dict-client"},
            {"tenant_id": "url-tenant", "client_id": "dict-client"},
            "test-token-placeholder",
        ),
    ],
    ids=[
        "url-tenant-client-with-dict-secret",
        "dict-client-overrides-url-client-preserving-tenant-and-scope",
        "url-tenant-authority-with-dict-fedauth-and-client",
        "url-aad-token-and-tenant-with-dict-client",
    ],
)
def test_mssql_sqlspec_merges_url_entra_params_with_dict_kwargs(
    config_cls: type[Any],
    url: str,
    dict_kwargs: dict[str, Any],
    expected_attrs: dict[str, Any],
    expected_aad_token: str | None,
) -> None:
    """Entra URL query params are preserved and overridden selectively by dict kwargs."""
    cfg = config_cls(
        connection_config={"url": url, **dict_kwargs},
        share_pool=False,
    )
    driver_cfg = cfg.driver_config
    assert driver_cfg.aad_token == expected_aad_token
    assert isinstance(driver_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
    for attr, expected_val in expected_attrs.items():
        assert getattr(driver_cfg.token_provider, attr) == expected_val


def test_mssql_sqlspec_url_entra_conflict_and_overrides_merge() -> None:
    """Conflicting URL and dict Entra auth modes fail, while `overrides` merges cleanly with URL params."""
    with pytest.raises(ImproperConfigurationError, match="Conflicting MSSQL authentication and fedauth modes"):
        build_mssql_connection_config(
            connection_config={
                "url": "mssql://127.0.0.1:1433/master?fedauth=ActiveDirectoryDefault",
                "authentication": "ActiveDirectoryServicePrincipal",
            }
        )

    merged_cfg = build_mssql_connection_config(
        connection_config={
            "url": "mssql://127.0.0.1:1433/master?tenant_id=url-tenant&client_id=url-client",
        },
        overrides={"client_id": "override-client", "client_secret": "test-token-placeholder"},
    )
    assert isinstance(merged_cfg.token_provider, SQLSpecMSSQLAzureEntraTokenProvider)
    assert merged_cfg.token_provider.tenant_id == "url-tenant"
    assert merged_cfg.token_provider.client_id == "override-client"
    assert merged_cfg.token_provider.client_secret == "test-token-placeholder"


@pytest.mark.parametrize(
    "ca_pem_value",
    [
        "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n",
        b"-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n",
    ],
)
@pytest.mark.parametrize("via", ["connection_config", "overrides", "sync_config", "async_config"])
def test_mssql_sqlspec_forwards_ca_pem(ca_pem_value: str | bytes, via: str) -> None:
    """`build_connection_config` and SQLSpec MSSQL configs forward `str` and `bytes` `ca_pem`."""
    expected_bytes = ca_pem_value.encode("utf-8") if isinstance(ca_pem_value, str) else ca_pem_value
    if via == "connection_config":
        cfg = build_mssql_connection_config(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value}
        )
    elif via == "overrides":
        cfg = build_mssql_connection_config(
            connection_config={"host": "127.0.0.1", "database": "master"},
            overrides={"ca_pem": ca_pem_value},
        )
    elif via == "sync_config":
        cfg = MSSQLSyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value},
            share_pool=False,
        ).driver_config
    else:
        cfg = MSSQLAsyncConfig(
            connection_config={"host": "127.0.0.1", "database": "master", "ca_pem": ca_pem_value},
            share_pool=False,
        ).driver_config

    assert cfg.ca_pem == expected_bytes


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_mssql_adk_upsert_app_and_user_state_placeholder_parity_and_round_trip(is_async_mode: bool) -> None:
    """MSSQL sync and async ADK stores bind exact placeholder counts on state MERGE upserts and round-trip."""
    app_rows: dict[str, str] = {}
    user_rows: dict[tuple[str, str], str] = {}

    def _handler(op: str, sql: str, params: Any) -> Any:
        bound = tuple(params or ())
        if op == "execute":
            assert sql.count("?") == len(bound)
            if "MERGE INTO [dbo].[adk_app_state]" in sql:
                assert len(bound) == 2
                app_rows[str(bound[0])] = str(bound[1])
                return 1
            if "MERGE INTO [dbo].[adk_user_state]" in sql:
                assert len(bound) == 3
                user_rows[(str(bound[0]), str(bound[1]))] = str(bound[2])
                return 1
            return 1
        if op == "execute_with_description":
            assert sql.count("?") == len(bound)
            if "FROM [dbo].[adk_app_state]" in sql:
                val = app_rows.get(str(bound[0]))
                return ([(val,)] if val is not None else []), ["state"]
            if "FROM [dbo].[adk_user_state]" in sql:
                val = user_rows.get((str(bound[0]), str(bound[1])))
                return ([(val,)] if val is not None else []), ["state"]
        return []

    if not is_async_mode:
        conn = _MSSQLADKScriptedConn(_handler)
        cfg = MSSQLSyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=conn,
        )
        store = MSSQLSyncADKStore(cfg)
        app_sql, app_params = store._upsert_app_state_sql_and_params("app-1", {"theme": "dark"})
        user_sql, user_params = store._upsert_user_state_sql_and_params("app-1", "user-1", {"lang": "en"})
        assert app_sql.count("?") == len(app_params) == 2
        assert user_sql.count("?") == len(user_params) == 3

        store.upsert_app_state("app-1", {"theme": "dark"})
        assert store.get_app_state("app-1") == {"theme": "dark"}
        store.upsert_app_state("app-1", {"theme": "light"})
        assert store.get_app_state("app-1") == {"theme": "light"}

        store.upsert_user_state("app-1", "user-1", {"lang": "en"})
        assert store.get_user_state("app-1", "user-1") == {"lang": "en"}
        store.upsert_user_state("app-1", "user-1", {"lang": "de"})
        assert store.get_user_state("app-1", "user-1") == {"lang": "de"}
        return

    aconn = _MSSQLADKAsyncScriptedConn(_handler)
    acfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=aconn,
    )
    astore = MSSQLAsyncADKStore(acfg)
    app_sql, app_params = astore._upsert_app_state_sql_and_params("app-1", {"theme": "dark"})
    user_sql, user_params = astore._upsert_user_state_sql_and_params("app-1", "user-1", {"lang": "en"})
    assert app_sql.count("?") == len(app_params) == 2
    assert user_sql.count("?") == len(user_params) == 3

    await astore.upsert_app_state("app-1", {"theme": "dark"})
    assert await astore.get_app_state("app-1") == {"theme": "dark"}
    await astore.upsert_app_state("app-1", {"theme": "light"})
    assert await astore.get_app_state("app-1") == {"theme": "light"}

    await astore.upsert_user_state("app-1", "user-1", {"lang": "en"})
    assert await astore.get_user_state("app-1", "user-1") == {"lang": "en"}
    await astore.upsert_user_state("app-1", "user-1", {"lang": "de"})
    assert await astore.get_user_state("app-1", "user-1") == {"lang": "de"}


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_mssql_driver_apply_tenant_predicate(is_async_mode: bool) -> None:
    """MSSQL sync and async drivers bind sp_set_session_context and return the tenant predicate."""
    scope = TenantScopeConfig(
        setting_name="tenant_ctx",
        tenant_column="org_id",
        parameter_cast="UNIQUEIDENTIFIER",
    )
    default_predicate = TenantPredicate(tenant_value="tenant-42")
    scoped_predicate = TenantPredicate(table_alias="o", tenant_value="org-9", config=scope)
    bad_predicate = TenantPredicate(tenant_value="tenant-x", config=TenantScopeConfig(setting_name="bad\x00key"))

    if not is_async_mode:
        conn = RecordingSyncConn()
        driver = MSSQLSyncDriver(conn)
        assert driver.apply_tenant_predicate(default_predicate) == "tenant_id = ?"
        assert driver.apply_tenant_predicate(scoped_predicate) == "o.org_id = CAST(? AS UNIQUEIDENTIFIER)"
        assert conn.calls == [
            (
                "execute",
                "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
                ("app.tenant_id", "tenant-42", 1),
            ),
            (
                "execute",
                "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
                ("tenant_ctx", "org-9", 1),
            ),
        ]
        with pytest.raises(ImproperConfigurationError):
            driver.apply_tenant_predicate(bad_predicate)
        assert len(conn.calls) == 2
        return

    aconn = RecordingAsyncConn()
    adriver = MSSQLAsyncDriver(aconn)
    assert await adriver.apply_tenant_predicate(default_predicate) == "tenant_id = ?"
    assert await adriver.apply_tenant_predicate(scoped_predicate) == "o.org_id = CAST(? AS UNIQUEIDENTIFIER)"
    assert aconn.calls == [
        (
            "execute",
            "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
            ("app.tenant_id", "tenant-42", 1),
        ),
        (
            "execute",
            "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
            ("tenant_ctx", "org-9", 1),
        ),
    ]
    with pytest.raises(ImproperConfigurationError):
        await adriver.apply_tenant_predicate(bad_predicate)
    assert len(aconn.calls) == 2


def test_mssql_session_context_and_tenant_predicate_helpers() -> None:
    """Verify build_session_context_sql and build_tenant_predicate_sql validation and rendering."""
    scope = TenantScopeConfig(
        setting_name="app'tenant",
        tenant_column="org_id",
        parameter_cast="UNIQUEIDENTIFIER",
    )
    sql, binds = build_session_context_sql("t-1", scope, read_only=False)
    assert sql == "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?"
    assert binds == ("app'tenant", "t-1", 0)

    predicate = TenantPredicate(table_alias="o", tenant_value="t-1", config=scope)
    assert build_tenant_predicate_sql(predicate, placeholder="@P1") == "o.org_id = CAST(@P1 AS UNIQUEIDENTIFIER)"
    assert (
        build_tenant_predicate_sql(predicate, use_session_context=True)
        == "o.org_id = CAST(SESSION_CONTEXT(N'app''tenant') AS UNIQUEIDENTIFIER)"
    )
    plain = TenantPredicate(tenant_value="t-1")
    assert (
        build_tenant_predicate_sql(plain, use_session_context=True) == "tenant_id = SESSION_CONTEXT(N'app.tenant_id')"
    )


@pytest.mark.parametrize("bad_key", ["", "   ", "k" * 129, "bad\x00key"])
def test_mssql_session_context_rejects_invalid_setting_name(bad_key: str) -> None:
    """Reject empty, whitespace, oversized, and NUL-byte session context keys."""
    scope = TenantScopeConfig(setting_name=bad_key)
    with pytest.raises(ImproperConfigurationError):
        build_session_context_sql("tenant-1", scope)
    with pytest.raises(ImproperConfigurationError):
        build_tenant_predicate_sql(TenantPredicate(tenant_value="tenant-1", config=scope), use_session_context=True)


@pytest.mark.parametrize(
    ("embedding", "expected"),
    [
        ([1, 2.5, -0.25], "[1.0,2.5,-0.25]"),
        ((0.0, 1.0), "[0.0,1.0]"),
    ],
)
def test_mssql_vector_literal_formats_finite_vectors(embedding: Any, expected: str) -> None:
    """Format finite numeric sequences into SQL Server VECTOR JSON array literals."""
    assert mssql_vector_literal(embedding) == expected


@pytest.mark.parametrize(
    "bad_embedding",
    [
        [],
        (),
        [float("nan")],
        [1.0, float("inf")],
        [float("-inf"), 0.0],
        [True, 1.0],
        ["not-a-number"],
        "123",
    ],
)
def test_mssql_vector_literal_rejects_invalid_vectors(bad_embedding: Any) -> None:
    """Reject empty, non-finite, boolean, and non-numeric vector inputs."""
    with pytest.raises(ImproperConfigurationError):
        mssql_vector_literal(bad_embedding)


@pytest.mark.parametrize(
    ("column", "placeholder", "metric", "dimensions", "expected"),
    [
        ("embedding", "?", "cosine", 1536, "VECTOR_DISTANCE('cosine', embedding, CAST(? AS VECTOR(1536)))"),
        ("m.embedding", "@P1", "euclidean", None, "VECTOR_DISTANCE('euclidean', m.embedding, CAST(@P1 AS VECTOR))"),
        ("[embedding]", "?", "dot", 3, "VECTOR_DISTANCE('dot', [embedding], CAST(? AS VECTOR(3)))"),
        ("embedding", ":vec", "COSINE", 4, "VECTOR_DISTANCE('cosine', embedding, CAST(:vec AS VECTOR(4)))"),
    ],
)
def test_mssql_vector_distance_sql_builds_valid_expressions(
    column: str,
    placeholder: str,
    metric: Any,
    dimensions: int | None,
    expected: str,
) -> None:
    """Emit SQL Server 2025 VECTOR_DISTANCE expressions with optional VECTOR(N) cast."""
    assert mssql_vector_distance_sql(column, placeholder, metric=metric, dimensions=dimensions) == expected


@pytest.mark.parametrize(
    ("column", "placeholder", "metric", "dimensions"),
    [
        ("embedding", "?", "l2", 3),
        ("embedding", "?", "manhattan", None),
        ("embedding", "?", "", 3),
        ("embedding", "?", "cosine'; DROP TABLE t--", 3),
        ("", "?", "cosine", 3),
        ("embedding; DROP TABLE t", "?", "cosine", 3),
        ("embedding", " ", "cosine", 3),
        ("embedding", "?", "cosine", 0),
        ("embedding", "?", "cosine", -4),
        ("embedding", "?", "cosine", True),
    ],
)
def test_mssql_vector_distance_sql_rejects_invalid_inputs(
    column: str,
    placeholder: str,
    metric: Any,
    dimensions: Any,
) -> None:
    """Reject unsupported distance metrics, unsafe column names, empty placeholders, and bad dimensions."""
    with pytest.raises(ImproperConfigurationError):
        mssql_vector_distance_sql(column, placeholder, metric=metric, dimensions=dimensions)


@pytest.mark.parametrize(
    ("adk_options", "expected"),
    [
        ({}, (None, "cosine")),
        ({"vector_dimensions": 3}, (3, "cosine")),
        ({"vector_dimensions": 1998, "vector_distance_type": "COSINE"}, (1998, "cosine")),
        ({"vector_dimensions": 768, "vector_distance_type": "euclidean"}, (768, "euclidean")),
        ({"vector_dimensions": 512, "vector_distance_type": "Dot"}, (512, "dot")),
    ],
)
def test_mssql_adk_resolve_vector_config_accepts_valid_options(
    adk_options: dict[str, Any],
    expected: tuple[int | None, str],
) -> None:
    """Resolve and normalize valid MSSQL ADK vector_dimensions and vector_distance_type options."""
    cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        extension_config={"adk": adk_options},
    )
    assert resolve_vector_config(cfg) == expected


@pytest.mark.parametrize(
    "bad_adk_options",
    [
        {"vector_dimensions": True},
        {"vector_dimensions": False},
        {"vector_dimensions": 0},
        {"vector_dimensions": -8},
        {"vector_dimensions": 1999},
        {"vector_dimensions": 3.5},
        {"vector_dimensions": "3"},
        {"vector_dimensions": 3, "vector_distance_type": "l2"},
        {"vector_dimensions": 3, "vector_distance_type": ""},
        {"vector_dimensions": 3, "vector_distance_type": 123},
    ],
)
def test_mssql_adk_resolve_vector_config_rejects_invalid_options(bad_adk_options: dict[str, Any]) -> None:
    """Reject boolean, out-of-range, and non-integer vector_dimensions or invalid distance metrics."""
    cfg = MSSQLSyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        extension_config={"adk": bad_adk_options},
    )
    with pytest.raises(ImproperConfigurationError):
        resolve_vector_config(cfg)


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("distance_type", ["cosine", "euclidean", "dot"])
async def test_mssql_adk_memory_vector_ddl_insert_and_distance_search(
    is_async_mode: bool,
    distance_type: str,
) -> None:
    """Verify MSSQL ADK memory VECTOR(N) DDL, CAST(? AS VECTOR(N)) inserts, VECTOR_DISTANCE search, and errors."""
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
            "content_text": "sqlserver vector memory",
            "metadata_json": None,
            "inserted_at": now,
        }
    ]
    entries: Any = [
        {
            "id": "m1",
            "session_id": "s1",
            "app_name": "app-a",
            "user_id": "u1",
            "scope": "user",
            "event_id": "e1",
            "author": "user",
            "timestamp": now,
            "content_json": {"text": "first"},
            "content_text": "sqlserver vector memory",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": [0.1, 0.2, 0.3],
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
            "content_json": {"text": "second"},
            "content_text": "no embedding",
            "metadata_json": None,
            "inserted_at": now,
            "embedding": None,
        },
    ]

    def _handler(op: str, sql: str, params: Any) -> Any:
        _ = params
        if op == "execute_with_description":
            if "@@VERSION" in sql or "SERVERPROPERTY" in sql:
                return [("Microsoft SQL Server 2025 (RTM) - 17.0.1000.0",)], ["version"]
            if "sys.indexes" in sql:
                return [], ["table_name", "index_name", "columns", "is_unique", "is_primary"]
            cols = list(sample_rows[0].keys())
            return [tuple(r[c] for c in cols) for r in sample_rows], cols
        if op == "execute_many":
            return len(params)
        if op == "execute":
            return 1
        return []

    ext_cfg = {
        "adk": {
            "memory_table": "sales.adk_memory_vec",
            "create_schema": True,
            "vector_dimensions": 3,
            "vector_distance_type": distance_type,
        }
    }
    expected_distance = f"VECTOR_DISTANCE('{distance_type}', embedding, CAST(? AS VECTOR(3)))"

    if not is_async_mode:
        conn = _MSSQLADKScriptedConn(_handler)
        cfg = MSSQLSyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=conn,
            extension_config=ext_cfg,
        )
        mem = MSSQLSyncADKMemoryStore(cfg)
        mem.create_tables()
        ddl_sql = next(c[1] for c in conn.calls if "CREATE TABLE [sales].[adk_memory_vec]" in c[1])
        assert "embedding VECTOR(3) NULL" in ddl_sql

        conn.calls.clear()
        inserted = mem.insert_memory_entries(entries)
        assert inserted == 2
        ins_call = next(c for c in conn.calls if c[0] == "execute_many")
        assert ", embedding)" in ins_call[1]
        assert "CAST(? AS VECTOR(3))" in ins_call[1]
        assert ins_call[1].count("?") == len(ins_call[2][0])
        assert ins_call[2][0][11] == "[0.1,0.2,0.3]"
        assert ins_call[2][1][11] is None

        bad_entry: Any = [{**entries[0], "id": "m-bad", "event_id": "e-bad", "embedding": [0.1, 0.2]}]
        with pytest.raises(ImproperConfigurationError, match="dimension mismatch"):
            mem.insert_memory_entries(bad_entry)

        conn.calls.clear()
        hits = mem.search_entries("", "app-a", "u1", limit=5, embedding=[0.2, 0.4, 0.6])
        assert [h["id"] for h in hits] == ["m1"]
        vec_call = next(c for c in conn.calls if "VECTOR_DISTANCE" in c[1])
        assert "SELECT TOP (?)" in vec_call[1]
        assert "AND embedding IS NOT NULL" in vec_call[1]
        assert f"ORDER BY {expected_distance} ASC, timestamp DESC" in vec_call[1]
        assert vec_call[1].count("?") == len(vec_call[2])
        assert vec_call[2] == [5, "app-a", "u1", "[0.2,0.4,0.6]"]

        with pytest.raises(ImproperConfigurationError, match="dimension mismatch"):
            mem.search_entries("", "app-a", "u1", embedding=[0.1, 0.2])

        unconfigured_mem = MSSQLSyncADKMemoryStore(
            MSSQLSyncConfig(
                url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
                share_pool=False,
                connection_instance=conn,
            )
        )
        with pytest.raises(ImproperConfigurationError, match="Vector embeddings are not configured"):
            unconfigured_mem.search_entries("sqlserver", "app-a", "u1", embedding=[0.1, 0.2, 0.3])
        return

    aconn = _MSSQLADKAsyncScriptedConn(_handler)
    acfg = MSSQLAsyncConfig(
        url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
        share_pool=False,
        connection_instance=aconn,
        extension_config=ext_cfg,
    )
    amem = MSSQLAsyncADKMemoryStore(acfg)
    await amem.create_tables()
    ddl_sql_a = next(c[1] for c in aconn.calls if "CREATE TABLE [sales].[adk_memory_vec]" in c[1])
    assert "embedding VECTOR(3) NULL" in ddl_sql_a

    aconn.calls.clear()
    inserted_a = await amem.insert_memory_entries(entries)
    assert inserted_a == 2
    ins_call_a = next(c for c in aconn.calls if c[0] == "execute_many")
    assert ", embedding)" in ins_call_a[1]
    assert "CAST(? AS VECTOR(3))" in ins_call_a[1]
    assert ins_call_a[1].count("?") == len(ins_call_a[2][0])
    assert ins_call_a[2][0][11] == "[0.1,0.2,0.3]"
    assert ins_call_a[2][1][11] is None

    bad_entry_a: Any = [{**entries[0], "id": "m-bad", "event_id": "e-bad", "embedding": [0.1, 0.2]}]
    with pytest.raises(ImproperConfigurationError, match="dimension mismatch"):
        await amem.insert_memory_entries(bad_entry_a)

    aconn.calls.clear()
    hits_a = await amem.search_entries("", "app-a", "u1", limit=5, embedding=[0.2, 0.4, 0.6])
    assert [h["id"] for h in hits_a] == ["m1"]
    vec_call_a = next(c for c in aconn.calls if "VECTOR_DISTANCE" in c[1])
    assert "SELECT TOP (?)" in vec_call_a[1]
    assert "AND embedding IS NOT NULL" in vec_call_a[1]
    assert f"ORDER BY {expected_distance} ASC, timestamp DESC" in vec_call_a[1]
    assert vec_call_a[1].count("?") == len(vec_call_a[2])
    assert vec_call_a[2] == [5, "app-a", "u1", "[0.2,0.4,0.6]"]

    with pytest.raises(ImproperConfigurationError, match="dimension mismatch"):
        await amem.search_entries("", "app-a", "u1", embedding=[0.1, 0.2])

    unconfigured_amem = MSSQLAsyncADKMemoryStore(
        MSSQLAsyncConfig(
            url="mssql://sa:test-token-placeholder@127.0.0.1:1433/appdb",
            share_pool=False,
            connection_instance=aconn,
        )
    )
    with pytest.raises(ImproperConfigurationError, match="Vector embeddings are not configured"):
        await unconfigured_amem.search_entries("sqlserver", "app-a", "u1", embedding=[0.1, 0.2, 0.3])
