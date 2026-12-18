"""Unit tests for SAP ASE / Sybase SQLSpec events, Litestar, reconciler, and lazy exports."""

import ast
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import pytest
from sqlspec.exceptions import MigrationError

from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra.extensions.sqlspec.adapters import sybase as sybase_pkg
from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
from vertebra.extensions.sqlspec.adapters.sybase.events import SybaseEventQueueStore
from vertebra.extensions.sqlspec.adapters.sybase.litestar import SybaseLitestarStore
from vertebra.extensions.sqlspec.adapters.sybase.reconcile import down, downgrade, reconcile

_NOW = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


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

    assert len(store._index_name()) <= 28
    assert f"CREATE INDEX {store._index_name()} ON [app].[custom_events]" in stmts[1]

    long_session_cfg = SybaseSyncConfig(
        "sybase://sa:test-token-placeholder@localhost:5000/app",
        extension_config={"litestar": {"session_table": "dbo.vtb_ext_syb_sessions_long"}},
    )
    long_companions = SybaseLitestarStore(long_session_cfg).get_companion_indexes()
    assert len(long_companions) == 1
    assert len(long_companions[0].name) <= 28
    assert f"CREATE INDEX {long_companions[0].name} ON [dbo].[vtb_ext_syb_sessions_long]" in long_companions[0].ddl


@pytest.mark.parametrize(
    "queue_table",
    [
        "dbo.my-events",
        "dbo.my events",
        "dbo.o'brien;events",
        "dbo.123_events",
        "dbo.very_long_event_queue_table_name_for_sybase_ase",
    ],
)
def test_sybase_event_queue_store_index_name_sanitizes_identifiers(queue_table: str) -> None:
    """Verify SybaseEventQueueStore._index_name yields deterministic valid ASE identifiers within 28 chars."""
    cfg = SybaseSyncConfig("sybase://sa:test-token-placeholder@localhost:5000/app")
    store = SybaseEventQueueStore(cfg)
    store._table_name = queue_table
    first = store._index_name()
    second = store._index_name()
    assert first == second
    assert len(first) <= 28
    assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", first) is not None


def test_sybase_event_queue_store_index_name_avoids_sanitization_collisions() -> None:
    """Verify distinct raw table names that sanitize identically produce distinct index names."""
    cfg = SybaseSyncConfig("sybase://sa:test-token-placeholder@localhost:5000/app")
    store_a = SybaseEventQueueStore(cfg)
    store_a._table_name = "dbo.my-events"
    store_b = SybaseEventQueueStore(cfg)
    store_b._table_name = "dbo.my events"
    assert store_a._index_name() != store_b._index_name()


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
    """Verify reconcile.py exports reconcile/downgrade/down and does not import litestar at top level."""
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
    assert not any("litestar" in mod for mod in imported)

    class _BadContext:
        driver = object()
        is_async_driver = False
        config = type("_BadCfg", (), {"adapter_name": "postgres"})()

    with pytest.raises(MigrationError, match="Sybase"):
        reconcile(cast("Any", _BadContext()))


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


def test_sybase_litestar_store_delete_all_uses_delete_from() -> None:
    """SybaseLitestarStore._delete_all_query uses DELETE FROM so transactional deletes succeed on SAP ASE."""
    store = SybaseLitestarStore(SybaseSyncConfig(connection_instance=RecordingSyncConn()))
    sql, params = store._delete_all_query()
    assert sql.startswith("DELETE FROM ")
    assert "TRUNCATE TABLE" not in sql
    assert params == ()
