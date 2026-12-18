"""Unit tests for IBM Db2 SQLSpec events, Litestar store, reconciler, and lazy exports."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext

import vertebra.extensions.sqlspec.adapters.db2 as db2_pkg
from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra.extensions.sqlspec.adapters.db2 import reconcile as db2_reconcile
from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
from vertebra.extensions.sqlspec.adapters.db2.core import (
    build_connection_config,
    build_statement_config,
    default_statement_config,
    driver_profile,
    map_db2_exception,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
from vertebra.extensions.sqlspec.adapters.db2.events import DB2EventQueueStore
from vertebra.extensions.sqlspec.adapters.db2.litestar import DB2LitestarStore


class _Db2MissingTableError(Exception):
    """Simulated IBM Db2 SQL0204N / SQLSTATE 42704 undefined object error."""

    sqlstate = "42704"
    sqlcode = -204


class _StubSyncDB2Conn(RecordingSyncConn):
    """Programmable synchronous Db2 connection double for store unit tests."""

    def __init__(
        self,
        *,
        select_rows: Sequence[Any] = (),
        select_queue: Sequence[Sequence[Any]] | None = None,
        table_rows: dict[str, Sequence[Any]] | None = None,
        index_rows: Sequence[Any] = (),
        rows_affected: int = 1,
        raise_on_select: Exception | None = None,
        raise_on_execute: Exception | None = None,
    ) -> None:
        super().__init__()
        self._default_rows = list(select_rows)
        self._select_queue = [list(batch) for batch in select_queue] if select_queue is not None else []
        self._table_rows = {k.upper(): list(v) for k, v in (table_rows or {}).items()}
        self._index_rows = list(index_rows)
        self._rows_affected = rows_affected
        self._raise_on_select = raise_on_select
        self._raise_on_execute = raise_on_execute

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        if self._raise_on_execute is not None:
            raise self._raise_on_execute
        self.calls.append(("execute", sql, parameters))
        return self._rows_affected

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        _ = kwargs
        if self._raise_on_select is not None:
            raise self._raise_on_select
        self.calls.append(("execute_with_description", sql, parameters))
        upper_sql = sql.upper()
        if "SYSCAT.INDEXES" in upper_sql:
            batch = list(self._index_rows)
        elif "SYSCAT." in upper_sql:
            batch = []
        elif self._table_rows:
            batch = next((list(rows) for tbl, rows in self._table_rows.items() if tbl in upper_sql), [])
        else:
            batch = self._select_queue.pop(0) if self._select_queue else list(self._default_rows)
        if not batch:
            return [], []
        cols = list(batch[0].keys())
        tuple_rows = [tuple(row[col] for col in cols) for row in batch]
        return tuple_rows, cols


class _StubAsyncDB2Conn(RecordingAsyncConn):
    """Programmable asynchronous Db2 connection double for store unit tests."""

    def __init__(
        self,
        *,
        select_rows: Sequence[Any] = (),
        select_queue: Sequence[Sequence[Any]] | None = None,
        index_rows: Sequence[Any] = (),
        rows_affected: int = 1,
        raise_on_select: Exception | None = None,
        raise_on_execute: Exception | None = None,
    ) -> None:
        super().__init__()
        self._default_rows = list(select_rows)
        self._select_queue = [list(batch) for batch in select_queue] if select_queue is not None else []
        self._index_rows = list(index_rows)
        self._rows_affected = rows_affected
        self._raise_on_select = raise_on_select
        self._raise_on_execute = raise_on_execute

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        if self._raise_on_execute is not None:
            raise self._raise_on_execute
        self.calls.append(("execute", sql, parameters))
        return self._rows_affected

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = None,
        **kwargs: Any,
    ) -> tuple[list[Any], list[str]]:
        _ = kwargs
        if self._raise_on_select is not None:
            raise self._raise_on_select
        self.calls.append(("execute_with_description", sql, parameters))
        upper_sql = sql.upper()
        if "SYSCAT.INDEXES" in upper_sql:
            batch = list(self._index_rows)
        elif "SYSCAT." in upper_sql:
            batch = []
        else:
            batch = self._select_queue.pop(0) if self._select_queue else list(self._default_rows)
        if not batch:
            return [], []
        cols = list(batch[0].keys())
        tuple_rows = [tuple(row[col] for col in cols) for row in batch]
        return tuple_rows, cols


def _sync_cfg(conn: Any, extension_config: dict[str, Any] | None = None) -> DB2SyncConfig:
    return DB2SyncConfig(
        connection_config={"url": "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"},
        connection_instance=conn,
        extension_config=extension_config,
    )


def _async_cfg(conn: Any, extension_config: dict[str, Any] | None = None) -> DB2AsyncConfig:
    return DB2AsyncConfig(
        connection_config={"url": "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"},
        connection_instance=conn,
        extension_config=extension_config,
    )


def test_db2_event_queue_store_ddl_schema_target_and_drops() -> None:
    """Verify DB2EventQueueStore DDL types, schema targets, index targets, and SQLSTATE-guarded drops."""
    cfg = _sync_cfg(_StubSyncDB2Conn(), extension_config={"events": {"queue_table": "app.vtb_events"}})
    store = DB2EventQueueStore(cfg)

    assert store.adapter_name == "vertebra_db2"
    assert store.dialect == "db2"
    assert store._column_types() == ("VARCHAR(2048)", "VARCHAR(1024)", "TIMESTAMP")
    assert store._string_type(64) == "VARCHAR(64)"
    assert store._integer_type() == "INTEGER"
    assert store._timestamp_default() == "CURRENT TIMESTAMP"
    assert store._index_existence_target() == ("APP", "VTB_EVENTS")

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].schema == "APP"
    assert targets[0].table_name == "VTB_EVENTS"

    create_stmts = store.create_statements()
    assert len(create_stmts) == 2
    assert all("42710" in stmt and "IF NOT EXISTS" not in stmt for stmt in create_stmts)
    assert '"APP"."VTB_EVENTS"' in create_stmts[0]
    assert "event_id VARCHAR(64) NOT NULL PRIMARY KEY" in create_stmts[0]
    assert "VARCHAR(2048)" in create_stmts[0]
    assert "CURRENT TIMESTAMP" in create_stmts[0]

    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert "BEGIN" in drops[0].statement
    assert "DROP TABLE" in drops[0].statement
    assert "42704" in drops[0].statement
    assert "DROP TABLE IF EXISTS" not in drops[0].statement


def test_db2_litestar_store_ddl_companion_index_drops_and_validation() -> None:
    """Verify DB2LitestarStore DDL, companion index naming, drops, and table name validation."""
    cfg = _sync_cfg(_StubSyncDB2Conn(), extension_config={"litestar": {"session_table": "app.vtb_sessions"}})
    store = DB2LitestarStore(cfg)

    assert store.adapter_name == "vertebra_db2"
    assert store._dialect == "db2"

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].schema == "APP"
    assert targets[0].table_name == "VTB_SESSIONS"

    indexes = store.get_companion_indexes()
    assert len(indexes) == 1
    assert indexes[0].name == "IX_VTB_SESSIONS_EXP"
    assert indexes[0].schema == "APP"
    assert indexes[0].table == "VTB_SESSIONS"
    assert indexes[0].ddl.startswith('CREATE INDEX "APP"."IX_VTB_SESSIONS_EXP" ON')

    unqualified_store = DB2LitestarStore(_sync_cfg(_StubSyncDB2Conn()))
    unqualified_indexes = unqualified_store.get_companion_indexes()
    assert unqualified_indexes[0].schema is None
    assert unqualified_indexes[0].ddl.startswith('CREATE INDEX "IX_LITESTAR_SESSION_EXP" ON')

    table_ddl = store._table_ddl()
    assert "BLOB(10M) NOT NULL" in table_ddl
    assert "DEFAULT CURRENT TIMESTAMP" in table_ddl

    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert "BEGIN" in drops[0].statement
    assert "DROP TABLE" in drops[0].statement
    assert "42704" in drops[0].statement

    aware = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    encoded = store._encode_expires_at(aware)
    assert encoded is not None and encoded.tzinfo is None
    decoded = store._decode_expires_at(encoded)
    assert decoded == aware
    assert store._encode_expires_at(None) is None
    assert store._decode_expires_at(None) is None

    get_sql, get_params = store._get_query("sid-1")
    assert "CURRENT TIMESTAMP" not in get_sql
    assert len(get_params) == 2 and isinstance(get_params[1], datetime) and get_params[1].tzinfo is None

    exists_sql, exists_params = store._exists_query("sid-1")
    assert "CURRENT TIMESTAMP" not in exists_sql
    assert len(exists_params) == 2 and isinstance(exists_params[1], datetime) and exists_params[1].tzinfo is None

    renew_sql, renew_params = store._renew_query("sid-1", encoded)
    assert "CURRENT TIMESTAMP" not in renew_sql
    assert len(renew_params) == 3 and isinstance(renew_params[1], datetime) and renew_params[1].tzinfo is None

    set_sql, set_params = store._set_query("sid-1", b"payload", encoded)
    assert "CURRENT TIMESTAMP" not in set_sql
    assert len(set_params) == 4 and isinstance(set_params[3], datetime) and set_params[3].tzinfo is None

    del_sql, del_params = store._delete_expired_query(aware)
    assert "CURRENT TIMESTAMP" not in del_sql
    assert del_params == (encoded,)


@pytest.mark.parametrize(
    "bad_name",
    ["", "   ", " lead", "a.b.c", "bad-name", '"unterminated', "a." + "x" * 200],
)
def test_db2_litestar_store_rejects_invalid_table_names(bad_name: str) -> None:
    """Reject empty, whitespace-padded, 3-part, overlong, or malformed Db2 table names."""
    with pytest.raises(ValueError, match="Table name|Invalid table name"):
        DB2LitestarStore._ensure_table_name(bad_name)


@pytest.mark.anyio
async def test_db2_litestar_store_sync_and_async_operations() -> None:
    """Exercise DB2LitestarStore CRUD, expiry, and missing-table behavior across sync and async configs."""
    future = datetime.now(UTC) + timedelta(minutes=5)
    sync_conn = _StubSyncDB2Conn(
        select_queue=[
            [{"DATA": b"session-bytes", "EXPIRES_AT": future.replace(tzinfo=None)}],
            [{"PRESENT": 1}],
            [{"EXPIRES_AT": future.replace(tzinfo=None)}],
        ]
    )
    sync_store = DB2LitestarStore(
        _sync_cfg(sync_conn, extension_config={"litestar": {"session_table": "app.vtb_sessions"}})
    )
    await sync_store.set("sid-1", b"session-bytes", expires_in=300)
    assert any("MERGE INTO" in call[1] and "CAST(? AS BLOB(10M))" in call[1] for call in sync_conn.calls)
    assert await sync_store.get("sid-1", renew_for=60) == b"session-bytes"
    assert await sync_store.exists("sid-1") is True
    ttl = await sync_store.expires_in("sid-1")
    assert ttl is not None and ttl > 0
    await sync_store.delete("sid-1")
    assert await sync_store.delete_expired() == 1
    await sync_store.delete_all()

    missing_async_conn = _StubAsyncDB2Conn(
        raise_on_select=_Db2MissingTableError("SQL0204N table not found SQLSTATE=42704"),
        raise_on_execute=_Db2MissingTableError("SQL0204N table not found SQLSTATE=42704"),
    )
    missing_store = DB2LitestarStore(_async_cfg(missing_async_conn))
    assert await missing_store.get("missing") is None
    assert await missing_store.exists("missing") is False
    assert await missing_store.expires_in("missing") is None
    assert await missing_store.delete_expired() == 0


@pytest.mark.anyio
async def test_db2_reconcile_and_downgrade_sync_async_and_mismatch() -> None:
    """Verify db2_reconcile handles valid sync/async contexts and mismatched adapters."""
    assert db2_reconcile.down is db2_reconcile.downgrade

    sync_conn = _StubSyncDB2Conn()
    sync_cfg = _sync_cfg(sync_conn)
    sync_driver = DB2SyncDriver(sync_conn)
    ctx_sync = MigrationContext(config=sync_cfg, driver=sync_driver)
    assert db2_reconcile.reconcile(ctx_sync) is None
    assert db2_reconcile.downgrade(ctx_sync) is None

    async_conn = _StubAsyncDB2Conn()
    async_cfg = _async_cfg(async_conn)
    async_driver = DB2AsyncDriver(async_conn)
    ctx_async = MigrationContext(config=async_cfg, driver=async_driver)
    res_rec = db2_reconcile.reconcile(ctx_async)
    if res_rec is not None:
        await res_rec
    res_down = db2_reconcile.downgrade(ctx_async)
    if res_down is not None:
        await res_down

    class _OtherConfig:
        adapter_name = "postgres"
        is_async = False
        extension_config: dict[str, Any] = {}

    with pytest.raises(MigrationError):
        db2_reconcile.reconcile(MigrationContext(config=cast("Any", _OtherConfig()), driver=sync_driver))


def test_db2_quoted_mixed_case_identifiers_and_schema_qualified_indexes() -> None:
    """Verify quoted mixed-case schema/table names are preserved on Litestar stores and companion indexes."""
    quoted_table = '"MySchema"."MyTable"'
    litestar_store = DB2LitestarStore(
        _sync_cfg(_StubSyncDB2Conn(), extension_config={"litestar": {"session_table": quoted_table}})
    )
    ls_target = litestar_store.get_schema_targets()[0]
    assert ls_target.schema == "MySchema"
    assert ls_target.table_name == "MyTable"
    ls_index = litestar_store.get_companion_indexes()[0]
    assert ls_index.schema == "MySchema"
    assert ls_index.table == "MyTable"
    assert '"MySchema"."MyTable"' in ls_index.ddl


def test_db2_package_lazy_exports_and_unknown_attribute() -> None:
    """Verify PEP 562 lazy exports on adapters.db2 match submodule identities and raise AttributeError."""
    expected: dict[str, Any] = {
        "DB2AsyncConfig": DB2AsyncConfig,
        "DB2AsyncDriver": DB2AsyncDriver,
        "DB2EventQueueStore": DB2EventQueueStore,
        "DB2LitestarStore": DB2LitestarStore,
        "DB2SyncConfig": DB2SyncConfig,
        "DB2SyncDriver": DB2SyncDriver,
        "build_connection_config": build_connection_config,
        "build_statement_config": build_statement_config,
        "default_statement_config": default_statement_config,
        "driver_profile": driver_profile,
        "map_db2_exception": map_db2_exception,
        "quote_db2_identifier": quote_db2_identifier,
        "split_db2_table_name": split_db2_table_name,
    }
    exported_names = set(dir(db2_pkg))
    for name, obj in expected.items():
        assert name in db2_pkg.__all__
        assert name in exported_names
        assert getattr(db2_pkg, name) is obj

    missing_attr = "NonExistentDB2Symbol"
    with pytest.raises(AttributeError):
        getattr(db2_pkg, missing_attr)
