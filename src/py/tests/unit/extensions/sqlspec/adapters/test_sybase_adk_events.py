"""Unit tests for SAP ASE / Sybase SQLSpec events, Litestar, reconciler, ADK stores, and lazy exports."""

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext

from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra.extensions.sqlspec.adapters import sybase as sybase_pkg
from vertebra.extensions.sqlspec.adapters.sybase.adk import (
    SybaseADKConfig,
    SybaseAsyncADKArtifactStore,
    SybaseAsyncADKMemoryStore,
    SybaseAsyncADKStore,
    SybaseSyncADKArtifactStore,
    SybaseSyncADKMemoryStore,
    SybaseSyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.sybase.adk._common import (
    JSON_COLUMN_TYPE,
    SYBASE_ADK_DIALECT,
    SYBASE_ADK_EXTENSION_OPTIONS,
    drop_if_exists_sql,
)
from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
from vertebra.extensions.sqlspec.adapters.sybase.driver import SybaseAsyncDriver, SybaseSyncDriver
from vertebra.extensions.sqlspec.adapters.sybase.events import SybaseEventQueueStore
from vertebra.extensions.sqlspec.adapters.sybase.litestar import SybaseLitestarStore
from vertebra.extensions.sqlspec.adapters.sybase.reconcile import down, downgrade, reconcile
from vertebra.storage import ArtifactReference

_NOW = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


class _MissingTableSyncConn(RecordingSyncConn):
    """Sync connection double raising SAP ASE error 208 (object not found) on reads and deletes."""

    def fetch_all(self, sql: str, parameters: Any = None, **kwargs: Any) -> Any:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)

    def fetch_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> Any:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)


class _MissingTableAsyncConn(RecordingAsyncConn):
    """Async connection double raising SAP ASE error 208 (object not found) on reads and deletes."""

    async def fetch_all(self, sql: str, parameters: Any = None, **kwargs: Any) -> Any:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)

    async def fetch_one(self, sql: str, parameters: Any = None, **kwargs: Any) -> Any:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = sql, parameters, kwargs
        msg = "Msg 208: dbo.missing_table not found. Specify owner.objectname"
        raise RuntimeError(msg)


class _ScriptAwareSyncConn(RecordingSyncConn):
    """Sync connection double recording ``execute_script`` calls and configurable ``rowcount``."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        execute_rowcount: int = 1,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.scripts: list[str] = []
        self._execute_rowcount = execute_rowcount

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = self._execute_rowcount
        return self._execute_rowcount

    def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        self.calls.append(("execute_script", sql, None))
        return 0


class _ScriptAwareAsyncConn(RecordingAsyncConn):
    """Async connection double recording ``execute_script`` calls and configurable ``rowcount``."""

    def __init__(
        self,
        *,
        rows: list[dict[str, Any]] | None = None,
        columns: list[str] | None = None,
        execute_rowcount: int = 1,
    ) -> None:
        super().__init__(rows=rows, columns=columns)
        self.scripts: list[str] = []
        self._execute_rowcount = execute_rowcount

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        self.calls.append(("execute", sql, parameters))
        self.rowcount = self._execute_rowcount
        return self._execute_rowcount

    async def execute_script(self, sql: str, **kwargs: Any) -> int:
        _ = kwargs
        self.scripts.append(sql)
        self.calls.append(("execute_script", sql, None))
        return 0


class _FakeSyncIndexDriver:
    """Minimal sync driver double for companion index reconciliation tests."""

    def __init__(self, existing_indexes: list[dict[str, Any]]) -> None:
        self.scripts: list[str] = []
        self._existing = existing_indexes
        self.data_dictionary = self

    def get_indexes(self, driver: Any, *, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        _ = driver, table, schema
        return list(self._existing)

    def execute_script(self, sql: str) -> None:
        self.scripts.append(sql)


class _FakeAsyncIndexDriver:
    """Minimal async driver double for companion index reconciliation tests."""

    def __init__(self, existing_indexes: list[dict[str, Any]]) -> None:
        self.scripts: list[str] = []
        self._existing = existing_indexes
        self.data_dictionary = self

    async def get_indexes(
        self, driver: Any, *, table: str | None = None, schema: str | None = None
    ) -> list[dict[str, Any]]:
        _ = driver, table, schema
        return list(self._existing)

    async def execute_script(self, sql: str) -> None:
        self.scripts.append(sql)


@pytest.mark.anyio
async def test_sybase_event_queue_store_ddl_drops_schema_target_and_companion_indexes() -> None:
    """Verify SybaseEventQueueStore emits ASE DDL, guarded drops, SchemaTarget, and companion indexes."""
    cfg = SybaseSyncConfig(
        "sybase://sa:test-token-placeholder@localhost:5000/app",
        extension_config={"events": {"queue_table": "app.custom_events"}},
    )
    store = SybaseEventQueueStore(cfg)
    assert store.adapter_name == "vertebra_sybase"
    assert store.dialect == "sybase"
    assert store._column_types() == ("TEXT", "TEXT", "BIGDATETIME")
    assert store._string_type(64) == "VARCHAR(64)"
    assert store._string_type(4000) == "TEXT"
    assert store._integer_type() == "INT"
    assert store._timestamp_default() == "GETUTCDATE()"

    stmts = store.create_statements()
    assert len(stmts) == 2
    assert "IF OBJECT_ID('[app].[custom_events]') IS NULL EXECUTE(" in stmts[0]
    assert "DEFAULT ''pending'' NOT NULL" in stmts[0]
    assert "DEFAULT GETUTCDATE() NOT NULL" in stmts[0]
    assert "metadata_json TEXT NULL" in stmts[0]
    assert "dbo.sysindexes" in stmts[1]
    assert "EXECUTE(" in stmts[1]

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "custom_events"
    assert targets[0].schema == "app"

    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert drops[0].statement == "IF OBJECT_ID('[app].[custom_events]') IS NOT NULL DROP TABLE [app].[custom_events]"
    assert "DROP TABLE IF EXISTS" not in drops[0].statement

    unqualified_cfg = SybaseSyncConfig(
        "sybase://sa:test-token-placeholder@localhost:5000/app",
        extension_config={"events": {"queue_table": "custom_events"}},
    )
    unqualified_drops = SybaseEventQueueStore(unqualified_cfg).downgrade_drops()
    assert len(unqualified_drops) == 1
    assert (
        unqualified_drops[0].statement
        == "IF OBJECT_ID('[dbo].[custom_events]') IS NOT NULL DROP TABLE [dbo].[custom_events]"
    )

    sync_missing = _FakeSyncIndexDriver([])
    store.reconcile_companion_objects_sync(sync_missing)
    assert len(sync_missing.scripts) == 1
    assert "dbo.sysindexes" in sync_missing.scripts[0]

    sync_present = _FakeSyncIndexDriver(
        [{"table_name": "custom_events", "index_name": store._index_name(), "schema_name": "app"}]
    )
    store.reconcile_companion_objects_sync(sync_present)
    assert sync_present.scripts == []

    async_missing = _FakeAsyncIndexDriver([])
    await store.reconcile_companion_objects_async(async_missing)
    assert len(async_missing.scripts) == 1


@pytest.mark.anyio
async def test_sybase_litestar_store_ddl_companion_index_crud_and_missing_table() -> None:
    """Verify SybaseLitestarStore DDL, companion index metadata, CRUD SQL, and missing-table handling."""
    sync_conn = _ScriptAwareSyncConn(
        rows=[{"data": b"session-bytes", "expires_at": _NOW + timedelta(minutes=30)}],
        columns=["data", "expires_at"],
        execute_rowcount=3,
    )
    cfg = SybaseSyncConfig(
        connection_instance=sync_conn,
        extension_config={"litestar": {"session_table": "app.vtb_sessions"}},
    )
    store = SybaseLitestarStore(cfg)
    assert store.adapter_name == "vertebra_sybase"
    assert store._dialect == "sybase"
    assert store._reconcile_after_create_table is True

    companions = store.get_companion_indexes()
    assert len(companions) == 1
    assert companions[0].name == "IX_vtb_sessions_expires_at"
    assert companions[0].schema == "app"
    assert companions[0].table == "vtb_sessions"
    assert "dbo.sysindexes" in companions[0].ddl
    assert "CREATE INDEX IX_vtb_sessions_expires_at" in companions[0].ddl
    assert "WHERE expires_at" not in companions[0].ddl

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "vtb_sessions"
    assert targets[0].schema == "app"

    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert drops[0].statement == "IF OBJECT_ID('[app].[vtb_sessions]') IS NOT NULL DROP TABLE [app].[vtb_sessions]"

    set_sql, set_params = store._set_query("sid-1", b"payload", _NOW)
    assert "IF EXISTS (SELECT 1 FROM [app].[vtb_sessions] WHERE session_id = ?)" in set_sql
    assert "UPDATE [app].[vtb_sessions] SET data = ?, expires_at = ?, updated_at = GETUTCDATE()" in set_sql
    assert "ELSE INSERT INTO [app].[vtb_sessions] (session_id, data, expires_at) VALUES (?, ?, ?)" in set_sql
    assert "MERGE" not in set_sql
    assert len(set_params) == 7

    await store.set("sid-1", b"payload", expires_in=60)
    data = await store.get("sid-1", renew_for=120)
    assert data == b"session-bytes"
    assert await store.exists("sid-1") is True
    await store.delete("sid-1")
    await store.delete_all()
    expired_count = await store.delete_expired()
    assert expired_count == 3

    with pytest.raises(ValueError, match="Invalid table name"):
        SybaseLitestarStore._ensure_table_name("a.b.c")
    with pytest.raises(ValueError, match="Table name must not be empty"):
        SybaseLitestarStore._ensure_table_name("   ")

    missing_cfg = SybaseAsyncConfig(connection_instance=_MissingTableAsyncConn())
    missing_store = SybaseLitestarStore(missing_cfg)
    assert await missing_store.get("missing") is None
    assert await missing_store.exists("missing") is False
    assert await missing_store.expires_in("missing") is None
    assert await missing_store.delete_expired() == 0
    await missing_store.delete("missing")
    await missing_store.delete_all()


def test_sybase_reconciler_exports_and_import_isolation() -> None:
    """Verify reconcile.py exports reconcile/downgrade/down and does not import adk at top level."""
    assert down is downgrade
    assert callable(reconcile)
    assert callable(downgrade)

    reconcile_path = (
        Path(__file__).resolve().parents[5]
        / "vertebra"
        / "extensions"
        / "sqlspec"
        / "adapters"
        / "sybase"
        / "reconcile.py"
    )
    tree = ast.parse(reconcile_path.read_text(encoding="utf-8"))
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
    assert not any("adk" in mod or "google" in mod for mod in imported)

    class _BadContext:
        driver = object()
        is_async_driver = False
        config = type("_BadCfg", (), {"adapter_name": "postgres"})()

    with pytest.raises(MigrationError, match="Sybase"):
        reconcile(cast("Any", _BadContext()))


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.anyio
async def test_sybase_reconcile_downgrade_emits_guarded_drops_for_all_adk_stores(is_async: bool) -> None:
    """Verify sybase.reconcile.downgrade() emits IF OBJECT_ID drops (never DROP TABLE IF EXISTS) for ADK stores."""
    adk_ext = {
        "adk": {
            "enable_sessions": True,
            "enable_memory": True,
            "session_table": "app.adk_sessions",
            "events_table": "app.adk_events",
            "memory_table": "app.adk_memory",
            "artifact_table": "adk_artifacts",
        }
    }
    if is_async:
        conn: Any = _ScriptAwareAsyncConn()
        cfg: Any = SybaseAsyncConfig(connection_instance=conn, extension_config=adk_ext)
        driver: Any = SybaseAsyncDriver(conn)
        ctx = MigrationContext(config=cfg, driver=driver)
        res = downgrade(ctx)
        if res is not None:
            await res
    else:
        conn = _ScriptAwareSyncConn()
        cfg = SybaseSyncConfig(connection_instance=conn, extension_config=adk_ext)
        driver = SybaseSyncDriver(conn)
        ctx = MigrationContext(config=cfg, driver=driver)
        assert downgrade(ctx) is None

    executed_sql = [sql for _, sql, _ in conn.calls]
    assert len(executed_sql) >= 7
    for sql in executed_sql:
        assert "DROP TABLE IF EXISTS" not in sql
        assert "IF OBJECT_ID(" in sql
        assert "IS NOT NULL DROP TABLE" in sql
    assert "IF OBJECT_ID('[dbo].[adk_artifacts]') IS NOT NULL DROP TABLE [dbo].[adk_artifacts]" in executed_sql
    assert "IF OBJECT_ID('[app].[adk_memory]') IS NOT NULL DROP TABLE [app].[adk_memory]" in executed_sql
    assert "IF OBJECT_ID('[app].[adk_events]') IS NOT NULL DROP TABLE [app].[adk_events]" in executed_sql
    assert "IF OBJECT_ID('[app].[adk_sessions]') IS NOT NULL DROP TABLE [app].[adk_sessions]" in executed_sql


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.anyio
async def test_sybase_adk_session_store_ddl_paging_events_and_missing_table(is_async: bool) -> None:
    """Verify SybaseSyncADKStore and SybaseAsyncADKStore DDL, ROWS LIMIT paging, TOP events, and missing tables."""
    assert SYBASE_ADK_DIALECT.placeholder == "qmark"
    assert SYBASE_ADK_DIALECT.metadata_key_column == "[key]"
    assert JSON_COLUMN_TYPE == "TEXT"
    assert "memory_retention_days" in SYBASE_ADK_EXTENSION_OPTIONS
    assert drop_if_exists_sql("app.adk_sessions") == (
        "IF OBJECT_ID('[app].[adk_sessions]') IS NOT NULL DROP TABLE [app].[adk_sessions]"
    )

    session_row = {
        "id": "sess-1",
        "app_name": "demo",
        "user_id": "u-1",
        "state": '{"step": 1}',
        "create_time": _NOW,
        "update_time": _NOW,
    }
    if is_async:
        conn: Any = _ScriptAwareAsyncConn(rows=[session_row], columns=list(session_row.keys()), execute_rowcount=2)
        cfg: Any = SybaseAsyncConfig(connection_instance=conn)
        store: Any = SybaseAsyncADKStore(cfg)
    else:
        conn = _ScriptAwareSyncConn(rows=[session_row], columns=list(session_row.keys()), execute_rowcount=2)
        cfg = SybaseSyncConfig(connection_instance=conn)
        store = SybaseSyncADKStore(cfg)

    ddls = store._create_table_ddls()
    assert len(ddls) == 5
    for ddl in ddls:
        assert "IF OBJECT_ID(" in ddl
        assert "EXECUTE(" in ddl
    assert "DEFAULT GETUTCDATE() NOT NULL" in ddls[0]
    assert "invocation_id VARCHAR(256) NULL" in ddls[1]
    assert "ON DELETE CASCADE" not in ddls[1]

    paged = store._list_sessions_sql_and_params("demo", "u-1", limit=10, offset=20)
    assert paged is not None
    paged_sql, paged_params = paged
    assert "ROWS LIMIT 10 OFFSET 20" in paged_sql
    assert "LIMIT ?" not in paged_sql
    assert paged_params == ("demo", "u-1")
    with pytest.raises(ValueError, match="offset requires a limit"):
        store._list_sessions_sql_and_params("demo", "u-1", limit=None, offset=15)
    unbounded = store._list_sessions_sql_and_params("demo", "u-1", limit=None, offset=None)
    assert unbounded is not None
    assert "ROWS LIMIT" not in unbounded[0]
    assert "ROWS OFFSET" not in unbounded[0]
    assert store._list_sessions_sql_and_params("demo", "u-1", limit=0) is None

    events_sql, events_params = store._get_events_sql_and_params("demo", "u-1", "sess-1", _NOW, limit=5)
    assert "SELECT TOP 5 " in events_sql
    assert "TOP (?)" not in events_sql
    assert events_params == ("demo", "u-1", "sess-1", _NOW)

    app_upsert_sql, _ = store._upsert_app_state_sql_and_params("demo", {"k": "v"})
    assert "IF EXISTS" in app_upsert_sql
    assert "MERGE" not in app_upsert_sql

    if is_async:
        await store.create_tables()
        create_sqls = [sql for _, sql, _ in conn.calls]
        async with cfg.provide_session() as target_driver:
            session_targets = await store.get_schema_targets_async(target_driver)
        created = await store.create_session("sess-1", "demo", "u-1", {"step": 1})
        fetched = await store.get_session("demo", "u-1", "sess-1")
        listed = await store.list_sessions("demo", "u-1", limit=5, offset=0)
        updated = await store.append_event_and_update_state(
            {
                "id": "ev-1",
                "app_name": "demo",
                "user_id": "u-1",
                "session_id": "sess-1",
                "invocation_id": "inv-1",
                "timestamp": _NOW,
                "event_data": {"ok": True},
            },
            app_name="demo",
            user_id="u-1",
            session_id="sess-1",
            state={"step": 2},
        )
        await store.delete_session("demo", "u-1", "sess-1")
        conn.calls.clear()
        conn.tx_events.clear()
        deleted_idle = await store.delete_idle_sessions(_NOW, app_name="demo")
    else:
        store.create_tables()
        create_sqls = [sql for _, sql, _ in conn.calls]
        with cfg.provide_session() as target_driver:
            session_targets = store.get_schema_targets_sync(target_driver)
        created = store.create_session("sess-1", "demo", "u-1", {"step": 1})
        fetched = store.get_session("demo", "u-1", "sess-1")
        listed = store.list_sessions("demo", "u-1", limit=5, offset=0)
        updated = store.append_event_and_update_state(
            {
                "id": "ev-1",
                "app_name": "demo",
                "user_id": "u-1",
                "session_id": "sess-1",
                "invocation_id": "inv-1",
                "timestamp": _NOW,
                "event_data": {"ok": True},
            },
            app_name="demo",
            user_id="u-1",
            session_id="sess-1",
            state={"step": 2},
        )
        store.delete_session("demo", "u-1", "sess-1")
        conn.calls.clear()
        conn.tx_events.clear()
        deleted_idle = store.delete_idle_sessions(_NOW, app_name="demo")

    assert any(f"CREATE TABLE [dbo].[{store.session_table}]" in sql for sql in create_sqls)
    assert any(f"CREATE TABLE [dbo].[{store.events_table}]" in sql for sql in create_sqls)
    assert any(f"CREATE INDEX [idx_{store.session_table}_app_user]" in sql for sql in create_sqls)
    assert len(session_targets) == 5
    assert created["id"] == "sess-1"
    assert fetched is not None and fetched["state"] == {"step": 1}
    assert len(listed) == 1
    assert updated["id"] == "sess-1"
    assert deleted_idle == 2
    assert conn.tx_events == ["begin", "commit"]
    idle_sqls = [sql for op, sql, _ in conn.calls if op == "execute"]
    assert len(idle_sqls) == 2
    assert (
        f"DELETE FROM [dbo].[{store.events_table}] WHERE session_id IN (SELECT id FROM [dbo].[{store.session_table}]"
        in idle_sqls[0]
    )
    assert f"DELETE FROM [dbo].[{store.session_table}] WHERE update_time < ? AND app_name = ?" == idle_sqls[1]

    missing_store: Any = (
        SybaseAsyncADKStore(SybaseAsyncConfig(connection_instance=_MissingTableAsyncConn()))
        if is_async
        else SybaseSyncADKStore(SybaseSyncConfig(connection_instance=_MissingTableSyncConn()))
    )
    if is_async:
        assert await missing_store.get_session("demo", "u-1", "s") is None
        assert await missing_store.list_sessions("demo", "u-1") == []
        assert await missing_store.get_events("demo", "u-1", "s") == []
        assert await missing_store.delete_idle_sessions(_NOW) == 0
    else:
        assert missing_store.get_session("demo", "u-1", "s") is None
        assert missing_store.list_sessions("demo", "u-1") == []
        assert missing_store.get_events("demo", "u-1", "s") == []
        assert missing_store.delete_idle_sessions(_NOW) == 0


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.anyio
async def test_sybase_adk_memory_store_insert_search_cosine_retention_and_disabled(is_async: bool) -> None:
    """Verify SybaseSyncADKMemoryStore and SybaseAsyncADKMemoryStore DDL, keyword/cosine search, retention, and guards."""
    mem_rows = [
        {
            "id": "m-low",
            "session_id": "s-1",
            "app_name": "demo",
            "user_id": "u-1",
            "scope": "user",
            "event_id": "e-1",
            "author": "user",
            "timestamp": _NOW,
            "content_json": '{"text": "orthogonal"}',
            "content_text": "orthogonal",
            "metadata_json": '{"tag": "a"}',
            "inserted_at": _NOW,
            "embedding": "[0.0, 1.0]",
        },
        {
            "id": "m-high",
            "session_id": "s-1",
            "app_name": "demo",
            "user_id": "u-1",
            "scope": "user",
            "event_id": "e-2",
            "author": "user",
            "timestamp": _NOW,
            "content_json": '{"text": "exact"}',
            "content_text": "exact match",
            "metadata_json": None,
            "inserted_at": _NOW,
            "embedding": "[1.0, 0.0]",
        },
    ]
    adk_cfg: SybaseADKConfig = {"memory_retention_days": 30}
    if is_async:
        conn: Any = _ScriptAwareAsyncConn(rows=mem_rows, columns=list(mem_rows[0].keys()), execute_rowcount=2)
        cfg: Any = SybaseAsyncConfig(connection_instance=conn, extension_config={"adk": adk_cfg})
        store: Any = SybaseAsyncADKMemoryStore(cfg)
    else:
        conn = _ScriptAwareSyncConn(rows=mem_rows, columns=list(mem_rows[0].keys()), execute_rowcount=2)
        cfg = SybaseSyncConfig(connection_instance=conn, extension_config={"adk": adk_cfg})
        store = SybaseSyncADKMemoryStore(cfg)

    ddl = store._build_memory_table_ddl()
    assert "IF OBJECT_ID(" in ddl
    assert "DEFAULT 'user' NOT NULL" in ddl or "DEFAULT ''user'' NOT NULL" in ddl
    assert "BIGDATETIME DEFAULT GETUTCDATE() NOT NULL" in ddl

    specs = store._memory_index_specs()
    spec_cols = [cols for _, _, cols in specs]
    assert "app_name, user_id" in spec_cols
    assert "inserted_at" in spec_cols

    kw_built = store._build_search_sql_and_params("100%_test", "demo", "u-1", 5, "all", None)
    assert kw_built is not None
    kw_sql, kw_params = kw_built
    assert "SELECT TOP 5 " in kw_sql
    assert "LIKE ? ESCAPE '\\'" in kw_sql
    assert kw_params[-1] == "%100\\%\\_test%"

    hybrid_built = store._build_search_sql_and_params("100%_exact", "demo", "u-1", 5, "all", [1.0, 0.0])
    assert hybrid_built is not None
    hybrid_sql, hybrid_params = hybrid_built
    assert "embedding IS NOT NULL" in hybrid_sql
    assert "content_text LIKE ? ESCAPE '\\'" in hybrid_sql
    assert hybrid_params[-1] == "%100\\%\\_exact%"

    entry: Any = {
        "id": "m-new",
        "session_id": "s-1",
        "app_name": "demo",
        "user_id": "u-1",
        "scope": "user",
        "event_id": "e-3",
        "author": "user",
        "timestamp": _NOW,
        "content_json": {"text": "hello"},
        "content_text": "hello",
        "metadata_json": None,
        "inserted_at": _NOW,
        "embedding": [1.0, 0.0],
    }

    if is_async:
        await store.create_tables()
        async with cfg.provide_session() as target_driver:
            mem_targets = await store.get_schema_targets_async(target_driver)
        inserted = await store.insert_memory_entries([entry])
        ranked = await store.search_entries("", "demo", "u-1", limit=2, embedding=[1.0, 0.0])
        deleted_old = await store.delete_entries_older_than(30, app_name="demo")
        deleted_sess = await store.delete_entries_by_session("s-1", "demo", "u-1")
    else:
        store.create_tables()
        with cfg.provide_session() as target_driver:
            mem_targets = store.get_schema_targets_sync(target_driver)
        inserted = store.insert_memory_entries([entry])
        ranked = store.search_entries("", "demo", "u-1", limit=2, embedding=[1.0, 0.0])
        deleted_old = store.delete_entries_older_than(30, app_name="demo")
        deleted_sess = store.delete_entries_by_session("s-1", "demo", "u-1")

    assert any(f"CREATE TABLE [dbo].[{store.memory_table}]" in sql for _, sql, _ in conn.calls)
    assert len(mem_targets) == 1
    assert inserted == 2
    assert [r["id"] for r in ranked] == ["m-high", "m-low"]
    assert deleted_old == 2
    assert deleted_sess == 2

    disabled_cfg: Any = (
        SybaseAsyncConfig(connection_instance=conn, extension_config={"adk": {"enable_memory": False}})
        if is_async
        else SybaseSyncConfig(connection_instance=conn, extension_config={"adk": {"enable_memory": False}})
    )
    disabled_store: Any = (
        SybaseAsyncADKMemoryStore(disabled_cfg) if is_async else SybaseSyncADKMemoryStore(disabled_cfg)
    )
    with pytest.raises(RuntimeError, match="disabled"):
        if is_async:
            await disabled_store.insert_memory_entries([entry])
        else:
            disabled_store.insert_memory_entries([entry])

    missing_store: Any = (
        SybaseAsyncADKMemoryStore(SybaseAsyncConfig(connection_instance=_MissingTableAsyncConn()))
        if is_async
        else SybaseSyncADKMemoryStore(SybaseSyncConfig(connection_instance=_MissingTableSyncConn()))
    )
    if is_async:
        assert await missing_store.search_entries("hello", "demo", "u-1") == []
        assert await missing_store.delete_entries_older_than(30) == 0
    else:
        assert missing_store.search_entries("hello", "demo", "u-1") == []
        assert missing_store.delete_entries_older_than(30) == 0


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.anyio
async def test_sybase_adk_artifact_store_ddl_crud_and_missing_table(is_async: bool) -> None:
    """Verify SybaseSyncADKArtifactStore and SybaseAsyncADKArtifactStore DDL, CRUD, and missing-table behavior."""
    artifact_row = {
        "app_name": "demo",
        "user_id": "u-1",
        "session_id": "s-1",
        "filename": "report.pdf",
        "version": 1,
        "mime_type": "application/pdf",
        "canonical_uri": "s3://bucket/report.pdf",
        "custom_metadata": '{"pages": 4}',
        "size": 1024,
        "updated": _NOW,
        "signed_url": "https://example.invalid/signed",
        "created_at": _NOW,
    }
    if is_async:
        conn: Any = _ScriptAwareAsyncConn(rows=[artifact_row], columns=list(artifact_row.keys()))
        cfg: Any = SybaseAsyncConfig(connection_instance=conn)
        store: Any = SybaseAsyncADKArtifactStore(cfg)
    else:
        conn = _ScriptAwareSyncConn(rows=[artifact_row], columns=list(artifact_row.keys()))
        cfg = SybaseSyncConfig(connection_instance=conn)
        store = SybaseSyncADKArtifactStore(cfg)

    ddl = store._build_artifact_table_ddl()
    assert "IF OBJECT_ID(" in ddl
    assert "PRIMARY KEY (app_name, user_id, session_id, filename, version)" in ddl
    assert "size BIGINT NULL" in ddl
    assert "created_at BIGDATETIME DEFAULT GETUTCDATE() NOT NULL" in ddl

    record: Any = {
        "app_name": "demo",
        "user_id": "u-1",
        "session_id": "s-1",
        "filename": "report.pdf",
        "version": 1,
        "mime_type": "application/pdf",
        "canonical_uri": "s3://bucket/report.pdf",
        "custom_metadata": {"pages": 4},
        "created_at": _NOW,
    }
    insert_sql, _ = store._insert_artifact_sql_and_params(record)
    assert "IF EXISTS" in insert_sql
    assert "ELSE INSERT INTO" in insert_sql
    assert "MERGE" not in insert_sql

    ref = ArtifactReference(
        uri="s3://bucket/report.pdf",
        version=2,
        content_type="application/pdf",
        size=2048,
        updated=_NOW,
        signed_url="https://example.invalid/v2",
    )
    if is_async:
        await store.create_table()
        async with cfg.provide_session() as target_driver:
            art_targets = await store.get_schema_targets_async(target_driver)
        await store.insert_artifact(record)
        await store.insert_artifact_reference("demo", "u-1", "report.pdf", ref, session_id="s-1")
        fetched = await store.get_artifact("demo", "u-1", "report.pdf", session_id="s-1", version=1)
        fetched_ref = await store.get_artifact_reference("demo", "u-1", "report.pdf", session_id="s-1")
        keys = await store.list_artifact_keys("demo", "u-1", session_id="s-1")
        versions = await store.list_artifact_versions("demo", "u-1", "report.pdf", session_id="s-1")
        deleted = await store.delete_artifact("demo", "u-1", "report.pdf", session_id="s-1")
    else:
        store.create_table()
        with cfg.provide_session() as target_driver:
            art_targets = store.get_schema_targets_sync(target_driver)
        store.insert_artifact(record)
        store.insert_artifact_reference("demo", "u-1", "report.pdf", ref, session_id="s-1")
        fetched = store.get_artifact("demo", "u-1", "report.pdf", session_id="s-1", version=1)
        fetched_ref = store.get_artifact_reference("demo", "u-1", "report.pdf", session_id="s-1")
        keys = store.list_artifact_keys("demo", "u-1", session_id="s-1")
        versions = store.list_artifact_versions("demo", "u-1", "report.pdf", session_id="s-1")
        deleted = store.delete_artifact("demo", "u-1", "report.pdf", session_id="s-1")

    assert art_targets == []
    assert any(f"CREATE TABLE [dbo].[{store.artifact_table}]" in sql for _, sql, _ in conn.calls)
    assert store._build_drop_artifact_table_sql() == [
        f"IF OBJECT_ID('[dbo].[{store.artifact_table}]') IS NOT NULL DROP TABLE [dbo].[{store.artifact_table}]"
    ]
    assert fetched is not None and fetched["filename"] == "report.pdf"
    assert fetched_ref is not None and fetched_ref.uri == "s3://bucket/report.pdf"
    assert keys == ["report.pdf"]
    assert len(versions) == 1
    assert len(deleted) == 1

    missing_store: Any = (
        SybaseAsyncADKArtifactStore(SybaseAsyncConfig(connection_instance=_MissingTableAsyncConn()))
        if is_async
        else SybaseSyncADKArtifactStore(SybaseSyncConfig(connection_instance=_MissingTableSyncConn()))
    )
    if is_async:
        assert await missing_store.get_artifact("demo", "u-1", "report.pdf") is None
        assert await missing_store.list_artifact_keys("demo", "u-1") == []
        assert await missing_store.delete_artifact("demo", "u-1", "report.pdf") == []
    else:
        assert missing_store.get_artifact("demo", "u-1", "report.pdf") is None
        assert missing_store.list_artifact_keys("demo", "u-1") == []
        assert missing_store.delete_artifact("demo", "u-1", "report.pdf") == []


def test_sybase_package_lazy_exports_and_unknown_attribute() -> None:
    """Verify adapters.sybase resolves all PEP 562 lazy exports and raises AttributeError on unknown names."""
    exported_names = set(sybase_pkg.__all__)
    assert exported_names.issubset(set(dir(sybase_pkg)))
    for name in sybase_pkg.__all__:
        resolved = getattr(sybase_pkg, name)
        assert resolved is not None

    unknown_name = "NonExistentSybaseSymbol"
    with pytest.raises(AttributeError):
        getattr(sybase_pkg, unknown_name)
