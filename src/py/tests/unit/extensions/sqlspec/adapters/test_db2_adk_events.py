"""Unit tests for IBM Db2 SQLSpec events, Litestar store, reconciler, ADK stores, and lazy exports."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext

import vertebra.extensions.sqlspec.adapters.db2 as db2_pkg
from tests.unit.extensions.sqlspec.adapters._doubles import RecordingAsyncConn, RecordingSyncConn
from vertebra.extensions.sqlspec.adapters.db2 import reconcile as db2_reconcile
from vertebra.extensions.sqlspec.adapters.db2.adk import (
    DB2ADKConfig,
    DB2AsyncADKArtifactStore,
    DB2AsyncADKMemoryStore,
    DB2AsyncADKStore,
    DB2SyncADKArtifactStore,
    DB2SyncADKMemoryStore,
    DB2SyncADKStore,
)
from vertebra.extensions.sqlspec.adapters.db2.adk._common import _index_schemas, missing_index_ddls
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
from vertebra.storage import ArtifactReference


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
    assert indexes[0].ddl.startswith("CREATE INDEX IX_VTB_SESSIONS_EXP ON")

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
    """Verify db2_reconcile handles valid sync/async contexts, mismatched adapters, and zero adk import."""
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


def test_db2_sync_adk_session_store_crud_and_missing_table() -> None:
    """Verify DB2SyncADKStore DDL, session CRUD, pagination, events, state merge, and missing-table handling."""
    now = datetime.now(UTC)
    session_row = {
        "ID": "sess-1",
        "APP_NAME": "agent-app",
        "USER_ID": "u-1",
        "STATE": '{"step": 1}',
        "CREATE_TIME": now.replace(tzinfo=None),
        "UPDATE_TIME": now.replace(tzinfo=None),
    }
    event_row = {
        "ID": "ev-1",
        "APP_NAME": "agent-app",
        "USER_ID": "u-1",
        "SESSION_ID": "sess-1",
        "INVOCATION_ID": "inv-1",
        "TIMESTAMP": now.replace(tzinfo=None),
        "EVENT_DATA": '{"msg": "hello"}',
    }
    conn = _StubSyncDB2Conn(
        index_rows=[
            {"table_name": "VTB_SESSIONS", "index_name": "IDX_VTB_SESSIONS_APP_USER", "column_name": "APP_NAME"}
        ],
        table_rows={
            "VTB_EVENTS": [event_row],
            "VTB_SESSIONS": [session_row],
            "VTB_META": [{"VALUE": "v1"}],
        },
    )
    cfg = _sync_cfg(
        conn,
        extension_config={
            "adk": {
                "session_table": "app.vtb_sessions",
                "events_table": "app.vtb_events",
                "app_state_table": "app.vtb_app_state",
                "user_state_table": "app.vtb_user_state",
                "metadata_table": "app.vtb_meta",
            }
        },
    )
    store = DB2SyncADKStore(cfg)
    store.create_tables()

    ddl_calls = [sql for _, sql, _ in conn.calls if "CREATE TABLE" in sql]
    assert len(ddl_calls) == 5
    assert any("CLOB(1M)" in sql and "DEFAULT CURRENT TIMESTAMP" in sql for sql in ddl_calls)
    assert any("ON DELETE CASCADE" in sql for sql in ddl_calls)
    assert any("CREATE INDEX" in sql and '"APP"."IDX_VTB_SESSIONS_UPD_TIME"' in sql for _, sql, _ in conn.calls)
    assert not any('"IDX_VTB_SESSIONS_APP_USER"' in sql for _, sql, _ in conn.calls)

    created = store.create_session("sess-1", "agent-app", "u-1", {"step": 1})
    assert created["id"] == "sess-1"
    assert created["state"] == {"step": 1}
    create_calls = [call for call in conn.calls if call[0] == "execute" and "INSERT INTO" in call[1]]
    assert create_calls
    assert "CURRENT TIMESTAMP" not in create_calls[0][1]
    assert isinstance(create_calls[0][2][-1], datetime) and create_calls[0][2][-1].tzinfo is None

    store.update_session_state("agent-app", "u-1", "sess-1", {"step": 1})
    store.upsert_app_state("agent-app", {"flag": True})
    store.upsert_user_state("agent-app", "u-1", {"pref": "dark"})
    dml_calls = [
        call
        for call in conn.calls
        if call[0] == "execute" and call[1].startswith(("INSERT ", "UPDATE ", "MERGE ", "DELETE "))
    ]
    assert len(dml_calls) == 4
    assert all("CURRENT TIMESTAMP" not in sql for _, sql, _ in dml_calls)
    assert all(
        any(isinstance(param, datetime) and param.tzinfo is None for param in (params or ()))
        for _, _, params in dml_calls
    )

    del_sql, del_params = store._delete_before_sql_and_params(store._session_table, "update_time", now, "agent-app")
    assert "CURRENT TIMESTAMP" not in del_sql
    assert isinstance(del_params, tuple) and isinstance(del_params[0], datetime) and del_params[0].tzinfo is None

    fetched = store.get_session("agent-app", "u-1", "sess-1")
    assert fetched is not None and fetched["state"] == {"step": 1}

    listed = store.list_sessions("agent-app", user_id="u-1", limit=10, offset=5)
    assert len(listed) == 1
    assert any("OFFSET ? ROWS FETCH NEXT ? ROWS ONLY" in sql for _, sql, _ in conn.calls)

    events = store.get_events("agent-app", "u-1", "sess-1", after_timestamp=now - timedelta(minutes=1), limit=5)
    assert len(events) == 1
    assert events[0]["event_data"] == {"msg": "hello"}
    assert any("OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY" in sql for _, sql, _ in conn.calls)

    updated = store.append_event_and_update_state(
        {
            "id": "ev-2",
            "app_name": "agent-app",
            "user_id": "u-1",
            "session_id": "sess-1",
            "invocation_id": "inv-2",
            "timestamp": now,
            "event_data": {"kind": "turn"},
        },
        "agent-app",
        "u-1",
        "sess-1",
        {"step": 2},
    )
    assert updated["id"] == "sess-1"

    store.set_metadata("schema_version", "v1")
    assert store.get_metadata("schema_version") == "v1"
    store.delete_session("agent-app", "u-1", "sess-1")

    drop_sqls = store._drop_tables_sql()
    assert len(drop_sqls) == 5
    assert all("42704" in stmt and "DROP TABLE" in stmt for stmt in drop_sqls)

    missing_conn = _StubSyncDB2Conn(raise_on_select=_Db2MissingTableError("SQL0204N SQLSTATE=42704"))
    missing_store = DB2SyncADKStore(_sync_cfg(missing_conn))
    assert missing_store.get_session("agent-app", "u-1", "missing") is None
    assert missing_store.list_sessions("agent-app", user_id="u-1") == []
    assert missing_store.get_events("agent-app", "u-1", "missing") == []


@pytest.mark.anyio
async def test_db2_async_adk_session_store_crud() -> None:
    """Verify DB2AsyncADKStore async DDL creation, session CRUD, and missing-table behavior."""
    now = datetime.now(UTC)
    session_row = {
        "ID": "as-1",
        "APP_NAME": "agent-app",
        "USER_ID": "au-1",
        "STATE": '{"ok": true}',
        "CREATE_TIME": now.replace(tzinfo=None),
        "UPDATE_TIME": now.replace(tzinfo=None),
    }
    conn = _StubAsyncDB2Conn(select_rows=[session_row])
    store = DB2AsyncADKStore(_async_cfg(conn))
    await store.create_tables()
    created = await store.create_session("as-1", "agent-app", "au-1", {"ok": True})
    assert created["state"] == {"ok": True}
    fetched = await store.get_session("agent-app", "au-1", "as-1")
    assert fetched is not None and fetched["id"] == "as-1"
    await store.update_session_state("agent-app", "au-1", "as-1", {"ok": False})
    await store.delete_session("agent-app", "au-1", "as-1")

    missing_conn = _StubAsyncDB2Conn(raise_on_select=_Db2MissingTableError("SQL0204N SQLSTATE=42704"))
    missing_store = DB2AsyncADKStore(_async_cfg(missing_conn))
    assert await missing_store.get_session("agent-app", "au-1", "missing") is None


@pytest.mark.parametrize("scope_filter", ["all", "user", "app"])
def test_db2_sync_adk_memory_store_insert_search_rerank_and_prune(scope_filter: Any) -> None:
    """Verify DB2SyncADKMemoryStore DDL, insert, LIKE search, cosine rerank, retention, and disabled guard."""
    now = datetime.now(UTC)
    rows = [
        {
            "ID": "m-far",
            "SESSION_ID": "s-1",
            "APP_NAME": "app1",
            "USER_ID": "u-1",
            "SCOPE": "user",
            "EVENT_ID": "e-1",
            "AUTHOR": "user",
            "TIMESTAMP": now.replace(tzinfo=None),
            "CONTENT_JSON": '{"text": "alpha"}',
            "CONTENT_TEXT": "alpha note",
            "METADATA_JSON": '{"k": 1}',
            "INSERTED_AT": now.replace(tzinfo=None),
            "EMBEDDING": "[0.0, 1.0]",
        },
        {
            "ID": "m-near",
            "SESSION_ID": "s-1",
            "APP_NAME": "app1",
            "USER_ID": "u-1",
            "SCOPE": "app",
            "EVENT_ID": "e-2",
            "AUTHOR": "assistant",
            "TIMESTAMP": now.replace(tzinfo=None),
            "CONTENT_JSON": '{"text": "beta"}',
            "CONTENT_TEXT": "beta note",
            "METADATA_JSON": None,
            "INSERTED_AT": now.replace(tzinfo=None),
            "EMBEDDING": "[1.0, 0.0]",
        },
    ]
    conn = _StubSyncDB2Conn(select_queue=[rows, rows])
    store = DB2SyncADKMemoryStore(
        _sync_cfg(conn, extension_config={"adk": {"memory_table": "app.vtb_mem", "enable_memory": True}})
    )
    store.create_tables()
    assert any("CREATE TABLE" in sql and "CLOB(1M)" in sql for _, sql, _ in conn.calls)
    assert any("CREATE INDEX" in sql and "(app_name, user_id)" in sql for _, sql, _ in conn.calls)
    assert any("CREATE INDEX" in sql and "(inserted_at)" in sql for _, sql, _ in conn.calls)

    inserted = store.insert_memory_entries(
        [
            {
                "id": "m-near",
                "session_id": "s-1",
                "app_name": "app1",
                "user_id": "u-1",
                "scope": "user",
                "event_id": "e-2",
                "author": "user",
                "timestamp": now,
                "content_json": {"text": "beta"},
                "content_text": "beta note",
                "metadata_json": None,
                "inserted_at": now,
                "embedding": [1.0, 0.0],
            }
        ]
    )
    assert inserted == 1
    assert any("MERGE INTO" in sql for _, sql, _ in conn.calls)

    explicit_inserted = datetime(2026, 4, 1, 10, 30, tzinfo=UTC)
    mem_sql, mem_params = store._build_insert_sql_and_params(
        {
            "id": "m-ts",
            "session_id": "s-1",
            "app_name": "app1",
            "user_id": "u-1",
            "event_id": "e-ts",
            "timestamp": now,
            "content_json": {"text": "ts"},
            "content_text": "ts",
            "inserted_at": explicit_inserted,
        },
        None,
    )
    assert "inserted_at" in mem_sql
    assert "CURRENT TIMESTAMP" not in mem_sql
    assert mem_params[11] == explicit_inserted.replace(tzinfo=None)

    _, default_mem_params = store._build_insert_sql_and_params(
        {
            "id": "m-default-ts",
            "session_id": "s-1",
            "app_name": "app1",
            "user_id": "u-1",
            "event_id": "e-default-ts",
            "timestamp": now,
            "content_json": {"text": "ts"},
            "content_text": "ts",
        },
        None,
    )
    assert isinstance(default_mem_params[11], datetime) and default_mem_params[11].tzinfo is None

    text_hits = store.search_entries("100%_note", "app1", "u-1", limit=5, scope_filter=scope_filter)
    assert len(text_hits) == 2
    assert any(
        "LIKE ? ESCAPE '\\'" in sql and "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY" in sql for _, sql, _ in conn.calls
    )

    vec_hits = store.search_entries("note", "app1", "u-1", limit=1, scope_filter=scope_filter, embedding=[0.99, 0.01])
    assert len(vec_hits) == 1
    assert vec_hits[0]["id"] == "m-near"

    assert store.delete_entries_by_session("s-1", "app1", "u-1") == 1
    assert store.delete_entries_older_than(30, app_name="app1", scope="user") == 1

    missing_conn = _StubSyncDB2Conn(raise_on_select=_Db2MissingTableError("SQL0204N SQLSTATE=42704"))
    missing_store = DB2SyncADKMemoryStore(_sync_cfg(missing_conn, extension_config={"adk": {"enable_memory": True}}))
    assert missing_store.search_entries("note", "app1", "u-1") == []

    disabled_store = DB2SyncADKMemoryStore(
        _sync_cfg(_StubSyncDB2Conn(), extension_config={"adk": {"enable_memory": False}})
    )
    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        disabled_store.search_entries("note", "app1", "u-1")


@pytest.mark.anyio
async def test_db2_async_adk_memory_store() -> None:
    """Verify DB2AsyncADKMemoryStore async create, insert, search, prune, and missing-table resilience."""
    now = datetime.now(UTC)
    row = {
        "ID": "am-1",
        "SESSION_ID": "s-1",
        "APP_NAME": "app1",
        "USER_ID": "u-1",
        "SCOPE": "user",
        "EVENT_ID": "e-1",
        "AUTHOR": "user",
        "TIMESTAMP": now.replace(tzinfo=None),
        "CONTENT_JSON": '{"text": "async"}',
        "CONTENT_TEXT": "async note",
        "METADATA_JSON": None,
        "INSERTED_AT": now.replace(tzinfo=None),
        "EMBEDDING": "[1.0, 0.0]",
    }
    conn = _StubAsyncDB2Conn(select_queue=[[row]])
    store = DB2AsyncADKMemoryStore(_async_cfg(conn, extension_config={"adk": {"enable_memory": True}}))
    await store.create_tables()
    assert (
        await store.insert_memory_entries(
            [
                {
                    "id": "am-1",
                    "session_id": "s-1",
                    "app_name": "app1",
                    "user_id": "u-1",
                    "scope": "user",
                    "event_id": "e-1",
                    "author": "user",
                    "timestamp": now,
                    "content_json": {"text": "async"},
                    "content_text": "async note",
                    "metadata_json": None,
                    "inserted_at": now,
                    "embedding": [1.0, 0.0],
                }
            ]
        )
        == 1
    )
    hits = await store.search_entries("async", "app1", "u-1", limit=2, embedding=[1.0, 0.0])
    assert len(hits) == 1 and hits[0]["id"] == "am-1"
    assert await store.delete_entries_older_than(7) == 1

    missing_conn = _StubAsyncDB2Conn(raise_on_select=_Db2MissingTableError("SQL0204N SQLSTATE=42704"))
    missing_store = DB2AsyncADKMemoryStore(_async_cfg(missing_conn, extension_config={"adk": {"enable_memory": True}}))
    assert await missing_store.search_entries("async", "app1", "u-1") == []


@pytest.mark.anyio
async def test_db2_sync_and_async_adk_artifact_stores() -> None:
    """Verify DB2SyncADKArtifactStore and DB2AsyncADKArtifactStore CRUD, versions, references, and missing table."""
    now = datetime.now(UTC)
    art_row = {
        "APP_NAME": "app1",
        "USER_ID": "u-1",
        "SESSION_ID": "s-1",
        "FILENAME": "report.pdf",
        "VERSION": 2,
        "MIME_TYPE": "application/pdf",
        "CANONICAL_URI": "s3://bucket/report.pdf",
        "CUSTOM_METADATA": '{"tag": "q4"}',
        "SIZE": 1024,
        "UPDATED": now.replace(tzinfo=None),
        "SIGNED_URL": "https://example.invalid/signed",
        "CREATED_AT": now.replace(tzinfo=None),
    }
    sync_conn = _StubSyncDB2Conn(
        select_queue=[
            [art_row],
            [art_row],
            [{"FILENAME": "report.pdf"}],
            [art_row],
            [{"MAX_VER": 2}],
            [art_row],
        ],
        select_rows=[art_row],
    )
    sync_store = DB2SyncADKArtifactStore(
        _sync_cfg(sync_conn, extension_config={"adk": {"artifact_table": "vtb_artifacts"}})
    )
    sync_store.create_table()
    assert any(
        "VARCHAR(2048)" in sql and "CLOB(1M)" in sql and "BIGINT" in sql
        for sql in (*sync_conn.scripts, *(c[1] for c in sync_conn.calls))
    )

    sync_store.insert_artifact(
        {
            "app_name": "app1",
            "user_id": "u-1",
            "session_id": "s-1",
            "filename": "report.pdf",
            "version": 2,
            "mime_type": "application/pdf",
            "canonical_uri": "s3://bucket/report.pdf",
            "custom_metadata": {"tag": "q4"},
            "created_at": now,
        }
    )
    sync_store.insert_artifact_reference(
        "app1",
        "u-1",
        "report.pdf",
        ArtifactReference(
            uri="s3://bucket/report.pdf",
            version=2,
            content_type="application/pdf",
            size=1024,
            updated=now,
            signed_url="https://example.invalid/signed",
        ),
        session_id="s-1",
        custom_metadata={"tag": "q4"},
    )
    assert any("MERGE INTO" in sql and "USING (VALUES" in sql for _, sql, _ in sync_conn.calls)

    loaded = sync_store.get_artifact("app1", "u-1", "report.pdf", session_id="s-1", version=2)
    assert loaded is not None and loaded["custom_metadata"] == {"tag": "q4"}
    ref_sql, _ = sync_store._get_artifact_sql_and_params("app1", "u-1", "report.pdf", "s-1", 2, include_ref_cols=True)
    assert "SELECT canonical_uri, version, mime_type, size, updated, signed_url FROM" in ref_sql
    ref = sync_store.get_artifact_reference("app1", "u-1", "report.pdf", session_id="s-1")
    assert ref is not None and ref.size == 1024 and ref.signed_url == "https://example.invalid/signed"
    tuple_ref = sync_store._row_to_artifact_reference(
        (
            "s3://bucket/tuple.pdf",
            3,
            "application/pdf",
            2048,
            now.replace(tzinfo=None),
            "https://example.invalid/tuple",
        )
    )
    assert tuple_ref.uri == "s3://bucket/tuple.pdf"
    assert tuple_ref.version == 3
    assert tuple_ref.content_type == "application/pdf"
    assert tuple_ref.size == 2048
    assert tuple_ref.updated == now
    assert tuple_ref.signed_url == "https://example.invalid/tuple"
    assert sync_store.list_artifact_keys("app1", "u-1", session_id="s-1") == ["report.pdf"]
    assert len(sync_store.list_artifact_versions("app1", "u-1", "report.pdf", session_id="s-1")) == 1
    assert sync_store.get_next_version("app1", "u-1", "report.pdf", session_id="s-1") == 3
    sync_store.delete_artifact("app1", "u-1", "report.pdf", session_id="s-1")
    pruned = sync_store.delete_artifacts_older_than(now + timedelta(days=1), app_name="app1")
    assert len(pruned) == 1

    async_conn = _StubAsyncDB2Conn(select_queue=[[art_row], [{"FILENAME": "report.pdf"}]])
    async_store = DB2AsyncADKArtifactStore(_async_cfg(async_conn))
    await async_store.create_table()
    loaded_async = await async_store.get_artifact("app1", "u-1", "report.pdf", session_id="s-1")
    assert loaded_async is not None and loaded_async["version"] == 2
    assert await async_store.list_artifact_keys("app1", "u-1") == ["report.pdf"]

    missing_conn = _StubAsyncDB2Conn(raise_on_select=_Db2MissingTableError("SQL0204N SQLSTATE=42704"))
    missing_store = DB2AsyncADKArtifactStore(_async_cfg(missing_conn))
    assert await missing_store.get_artifact("app1", "u-1", "missing") is None


def test_db2_quoted_mixed_case_identifiers_and_schema_qualified_indexes() -> None:
    """Verify quoted mixed-case schema/table names are preserved and ADK indexes are schema-qualified."""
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

    quoted_specs = [("IDX_MyTable_APP_USER", quoted_table, "app_name, user_id")]
    assert _index_schemas(quoted_specs) == ["MySchema"]
    quoted_ddls = missing_index_ddls(quoted_specs, set())
    assert quoted_ddls == ['CREATE INDEX "MySchema"."IDX_MYTABLE_APP_USER" ON "MySchema"."MyTable" (app_name, user_id)']

    unqualified_ddls = missing_index_ddls([("IDX_ADK_SESSIONS_APP_USER", "adk_sessions", "app_name, user_id")], set())
    assert unqualified_ddls == ['CREATE INDEX "IDX_ADK_SESSIONS_APP_USER" ON "ADK_SESSIONS" (app_name, user_id)']

    adk_conn = _StubSyncDB2Conn()
    adk_store = DB2SyncADKStore(
        _sync_cfg(
            adk_conn,
            extension_config={
                "adk": {
                    "session_table": "app.vtb_sessions",
                    "events_table": "app.vtb_events",
                }
            },
        )
    )
    adk_store.create_tables()
    index_sqls = [sql for _, sql, _ in adk_conn.calls if sql.startswith("CREATE INDEX")]
    assert any(
        sql.startswith('CREATE INDEX "APP"."IDX_VTB_SESSIONS_APP_USER" ON "APP"."VTB_SESSIONS"') for sql in index_sqls
    )
    assert any(sql.startswith('CREATE INDEX "APP"."IDX_VTB_EVENTS_SCOPE" ON "APP"."VTB_EVENTS"') for sql in index_sqls)

    mem_conn = _StubSyncDB2Conn()
    mem_store = DB2SyncADKMemoryStore(
        _sync_cfg(
            mem_conn,
            extension_config={"adk": {"memory_table": "app.vtb_mem", "enable_memory": True}},
        )
    )
    mem_store.create_tables()
    mem_index_sqls = [sql for _, sql, _ in mem_conn.calls if sql.startswith("CREATE INDEX")]
    assert any(sql.startswith('CREATE INDEX "APP"."IDX_VTB_MEM_APP_USER" ON "APP"."VTB_MEM"') for sql in mem_index_sqls)


def test_db2_package_lazy_exports_and_unknown_attribute() -> None:
    """Verify PEP 562 lazy exports on adapters.db2 match submodule identities and raise AttributeError."""
    expected: dict[str, Any] = {
        "DB2ADKConfig": DB2ADKConfig,
        "DB2AsyncADKArtifactStore": DB2AsyncADKArtifactStore,
        "DB2AsyncADKMemoryStore": DB2AsyncADKMemoryStore,
        "DB2AsyncADKStore": DB2AsyncADKStore,
        "DB2AsyncConfig": DB2AsyncConfig,
        "DB2AsyncDriver": DB2AsyncDriver,
        "DB2EventQueueStore": DB2EventQueueStore,
        "DB2LitestarStore": DB2LitestarStore,
        "DB2SyncADKArtifactStore": DB2SyncADKArtifactStore,
        "DB2SyncADKMemoryStore": DB2SyncADKMemoryStore,
        "DB2SyncADKStore": DB2SyncADKStore,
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
