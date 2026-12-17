"""Unit tests for Vertebra SQLSpec Databricks events, Litestar, reconcile, ADK, and lazy exports."""

import base64
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlspec.migrations.schema import DropStatement, SchemaTarget

import vertebra.extensions.sqlspec.adapters.databricks as databricks_pkg
from vertebra.db.adapters.databricks.auth import DatabricksTokenProvider
from vertebra.extensions.sqlspec import ObjectStoreBackend
from vertebra.extensions.sqlspec.adapters.databricks import (
    DatabricksADKConfig,
    DatabricksAsyncADKArtifactStore,
    DatabricksAsyncADKMemoryStore,
    DatabricksAsyncADKStore,
    DatabricksAsyncConfig,
    DatabricksEventQueueStore,
    DatabricksLitestarStore,
    DatabricksSyncADKArtifactStore,
    DatabricksSyncADKMemoryStore,
    DatabricksSyncADKStore,
    DatabricksSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.databricks import reconcile as databricks_reconcile
from vertebra.extensions.sqlspec.adapters.databricks.adk._common import (
    DATABRICKS_ADK_DIALECT,
    DATABRICKS_ADK_EXTENSION_OPTIONS,
    cosine_similarity,
    drop_if_exists_sql,
    encode_json_text,
)
from vertebra.storage import ArtifactReference, SigningConfig, SyncObjectStore
from vertebra.typing import ImproperConfigurationError


class _MissingTableError(Exception):
    """Test error mimicking Databricks ``TABLE_OR_VIEW_NOT_FOUND``."""

    def __init__(self, message: str = "TABLE_OR_VIEW_NOT_FOUND: table cannot be found") -> None:
        super().__init__(message)
        self.error_class = "TABLE_OR_VIEW_NOT_FOUND"


class _ScriptedResult:
    """Minimal driver execution result exposing ``rows_affected``."""

    def __init__(self, rows_affected: int | None = 1) -> None:
        self.rows_affected = rows_affected


class _ScriptedSyncDriver:
    """Scripted synchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: Sequence[Any] = (),
        many_results: Sequence[list[Any]] = (),
        execute_results: Sequence[int | None] = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._one_queue = list(one_results)
        self._many_queue = list(many_results)
        self._exec_queue = list(execute_results)
        self._fail_with = fail_with
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []

    def execute(self, sql: str, *params: Any) -> _ScriptedResult:
        if self._fail_with is not None:
            raise self._fail_with
        self.executed.append((sql, params))
        affected = self._exec_queue.pop(0) if self._exec_queue else 1
        return _ScriptedResult(rows_affected=affected)

    def execute_script(self, sql: str) -> _ScriptedResult:
        return self.execute(sql)

    def select_one_or_none(self, sql: str, *params: Any) -> Any:
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._one_queue.pop(0) if self._one_queue else None

    def select(self, sql: str, *params: Any) -> list[Any]:
        if self._fail_with is not None:
            raise self._fail_with
        self.selected.append((sql, params))
        return self._many_queue.pop(0) if self._many_queue else []

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None


class _ScriptedAsyncDriver:
    """Scripted asynchronous driver double recording SQL/params and returning queued rows."""

    def __init__(
        self,
        *,
        one_results: Sequence[Any] = (),
        many_results: Sequence[list[Any]] = (),
        execute_results: Sequence[int | None] = (),
        fail_with: Exception | None = None,
    ) -> None:
        self._sync = _ScriptedSyncDriver(
            one_results=one_results,
            many_results=many_results,
            execute_results=execute_results,
            fail_with=fail_with,
        )

    @property
    def executed(self) -> list[tuple[str, tuple[Any, ...]]]:
        return self._sync.executed

    @property
    def selected(self) -> list[tuple[str, tuple[Any, ...]]]:
        return self._sync.selected

    async def execute(self, sql: str, *params: Any) -> _ScriptedResult:
        return self._sync.execute(sql, *params)

    async def execute_script(self, sql: str) -> _ScriptedResult:
        return self._sync.execute_script(sql)

    async def select_one_or_none(self, sql: str, *params: Any) -> Any:
        return self._sync.select_one_or_none(sql, *params)

    async def select(self, sql: str, *params: Any) -> list[Any]:
        return self._sync.select(sql, *params)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _SyncSessionCM:
    """Context manager yielding a scripted sync driver."""

    def __init__(self, driver: _ScriptedSyncDriver) -> None:
        self._driver = driver

    def __enter__(self) -> _ScriptedSyncDriver:
        return self._driver

    def __exit__(self, *args: object) -> None:
        _ = args


class _AsyncSessionCM:
    """Async context manager yielding a scripted async driver."""

    def __init__(self, driver: _ScriptedAsyncDriver) -> None:
        self._driver = driver

    async def __aenter__(self) -> _ScriptedAsyncDriver:
        return self._driver

    async def __aexit__(self, *args: object) -> None:
        _ = args


class _ScriptedSyncConfig(DatabricksSyncConfig):
    """DatabricksSyncConfig subclass yielding a scripted sync driver per session."""

    def __init__(self, driver: _ScriptedSyncDriver, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._scripted_driver = driver

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        return _SyncSessionCM(self._scripted_driver)


class _ScriptedAsyncConfig(DatabricksAsyncConfig):
    """DatabricksAsyncConfig subclass yielding a scripted async driver per session."""

    def __init__(self, driver: _ScriptedAsyncDriver, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._scripted_driver = driver

    def provide_session(self, *args: Any, **kwargs: Any) -> Any:
        _ = args, kwargs
        return _AsyncSessionCM(self._scripted_driver)


def _make_sync_config(
    driver: _ScriptedSyncDriver,
    *,
    catalog: str | None = "main",
    schema: str | None = "analytics",
    extension_config: dict[str, Any] | None = None,
    storage_backend: ObjectStoreBackend | None = None,
) -> DatabricksSyncConfig:
    features: dict[str, Any] = {}
    if storage_backend is not None:
        features["storage_backend"] = storage_backend
    return _ScriptedSyncConfig(
        driver,
        host="adb-123.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="test-token-placeholder",
        catalog=catalog,
        schema=schema,
        driver_features=features,
        extension_config=extension_config,
    )


def _make_async_config(
    driver: _ScriptedAsyncDriver,
    *,
    catalog: str | None = "main",
    schema: str | None = "analytics",
    extension_config: dict[str, Any] | None = None,
    storage_backend: ObjectStoreBackend | None = None,
) -> DatabricksAsyncConfig:
    features: dict[str, Any] = {}
    if storage_backend is not None:
        features["storage_backend"] = storage_backend
    return _ScriptedAsyncConfig(
        driver,
        host="adb-123.azuredatabricks.net",
        http_path="/sql/1.0/warehouses/wh1",
        token="test-token-placeholder",
        catalog=catalog,
        schema=schema,
        driver_features=features,
        extension_config=extension_config,
    )


def _make_memory_backend() -> ObjectStoreBackend:
    store = SyncObjectStore(
        "memory://",
        signing=SigningConfig(
            provider="hmac",
            hmac_secret=base64.b64encode(b"secret-signing-key").decode("ascii"),
            endpoint="https://artifacts.example.com",
        ),
    )
    return ObjectStoreBackend("memory://databricks-artifacts", store=store)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("catalog", "schema", "queue_table", "expected_ref", "expected_schema"),
    [
        ("main", "analytics", "events_q", "`main`.`analytics`.`events_q`", "main.analytics"),
        (None, "analytics", "events_q", "`analytics`.`events_q`", "analytics"),
        (None, None, "events_q", "`events_q`", None),
        ("main", "analytics", "prod.analytics.events_q", "`prod`.`analytics`.`events_q`", "prod.analytics"),
    ],
)
async def test_databricks_event_queue_store_delta_ddl_and_drops(
    catalog: str | None,
    schema: str | None,
    queue_table: str,
    expected_ref: str,
    expected_schema: str | None,
) -> None:
    """DatabricksEventQueueStore generates Delta Lake DDL without secondary indexes and supports 1-3 part names."""
    driver = _ScriptedSyncDriver()
    cfg = _make_sync_config(
        driver,
        catalog=catalog,
        schema=schema,
        extension_config={"events": {"queue_table": queue_table}},
    )
    store = DatabricksEventQueueStore(cfg)

    assert store.adapter_name == "vertebra_databricks"
    assert store.dialect == "databricks"
    assert store._column_types() == ("STRING", "STRING", "TIMESTAMP")
    assert store._string_type(64) == "STRING"
    assert store._integer_type() == "INT"
    assert store._timestamp_default() == "CURRENT_TIMESTAMP()"
    assert store._index_ddl() is None
    assert store.companion_index_statement() is None
    assert store.get_companion_indexes() == []

    table_ddl = store._table_ddl()
    stmts = store.create_statements()
    assert len(stmts) == 1
    assert stmts == [table_ddl]
    assert f"CREATE TABLE IF NOT EXISTS {expected_ref} (" in table_ddl
    assert "CREATE INDEX" not in table_ddl
    assert "attempts INT NOT NULL DEFAULT 0" in table_ddl
    assert "acknowledged_at TIMESTAMP" in table_ddl
    assert "acknowledged_at TIMESTAMP" in stmts[0]

    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert isinstance(targets[0], SchemaTarget)
    assert targets[0].table_name == "events_q"
    assert targets[0].schema == expected_schema

    drops = store.downgrade_drops()
    assert drops == [DropStatement(f"DROP TABLE IF EXISTS {expected_ref}")]

    store.reconcile_companion_objects_sync(driver)
    await store.reconcile_companion_objects_async(driver)
    assert driver.executed == []


@pytest.mark.parametrize(
    ("raw_value", "expected"),
    [
        (b"raw-bytes", b"raw-bytes"),
        (bytearray(b"buf"), b"buf"),
        (memoryview(b"view"), b"view"),
        ("68656c6c6f", b"hello"),
        ("0x776f726c64", b"world"),
        ("not-hex-payload", b"not-hex-payload"),
        (None, b""),
    ],
)
def test_databricks_litestar_store_decode_binary(raw_value: Any, expected: bytes) -> None:
    """DatabricksLitestarStore decodes raw bytes and hex-encoded Databricks BINARY values."""
    cfg = _make_sync_config(_ScriptedSyncDriver())
    store = DatabricksLitestarStore(cfg)
    assert store._decode_binary(raw_value) == expected
    assert store._coerce_bytes(raw_value) == expected


@pytest.mark.anyio
async def test_databricks_litestar_store_crud_and_expiry() -> None:
    """DatabricksLitestarStore executes Delta MERGE INTO, hex decoding, expiry checks, and missing-table handling."""
    future_iso = (datetime.now(UTC) + timedelta(minutes=10)).isoformat()
    past_iso = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    driver = _ScriptedAsyncDriver(
        one_results=[
            {"data": b"hello-session".hex(), "expires_at": future_iso},
            {"expires_at": future_iso},
            {"expires_at": future_iso},
            {"data": b"stale".hex(), "expires_at": past_iso},
        ],
        execute_results=[1, 1, 1, 1, 2, 1],
    )
    cfg = _make_async_config(
        driver,
        extension_config={"litestar": {"session_table": "kv_sessions"}},
    )
    store = DatabricksLitestarStore(cfg)

    assert store.adapter_name == "vertebra_databricks"
    assert store.get_companion_indexes() == []
    ddl = store._table_ddl()
    assert "CREATE TABLE IF NOT EXISTS `main`.`analytics`.`kv_sessions` (" in ddl
    assert "session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP" in ddl
    assert store.downgrade_drops() == [DropStatement("DROP TABLE IF EXISTS `main`.`analytics`.`kv_sessions`")]
    litestar_targets = store.get_schema_targets()
    assert len(litestar_targets) == 1
    assert litestar_targets[0].schema == "main.analytics"
    assert litestar_targets[0].table_name == "kv_sessions"

    await store.create_table()
    await store.set("sid-1", b"hello-session", expires_in=timedelta(minutes=10))
    assert "MERGE INTO `main`.`analytics`.`kv_sessions` t" in driver.executed[-1][0]
    assert "UNHEX(?)" in driver.executed[-1][0]
    assert "CAST(? AS TIMESTAMP) AS expires_at" in driver.executed[-1][0]
    assert driver.executed[-1][1][0] == "sid-1"
    assert driver.executed[-1][1][1] == b"hello-session".hex()
    assert isinstance(driver.executed[-1][1][2], datetime)
    assert driver.executed[-1][1][2].tzinfo == UTC

    payload = await store.get("sid-1", renew_for=timedelta(minutes=15))
    assert payload == b"hello-session"
    assert "UPDATE `main`.`analytics`.`kv_sessions` SET expires_at = ? WHERE session_id = ?" in driver.executed[-1][0]
    assert isinstance(driver.executed[-1][1][0], datetime)

    assert await store.exists("sid-1") is True
    ttl = await store.expires_in("sid-1")
    assert ttl is not None and ttl > 0

    assert await store.get("sid-expired") is None
    assert "DELETE FROM `main`.`analytics`.`kv_sessions` WHERE session_id = ?" in driver.executed[-1][0]

    assert await store.delete_expired() == 2
    assert isinstance(driver.executed[-1][1][0], datetime)
    await store.delete("sid-1")
    await store.delete_all()

    missing_driver = _ScriptedAsyncDriver(fail_with=_MissingTableError())
    missing_store = DatabricksLitestarStore(_make_async_config(missing_driver))
    assert await missing_store.get("sid-1") is None
    assert await missing_store.exists("sid-1") is False
    assert await missing_store.expires_in("sid-1") is None
    assert await missing_store.delete_expired() == 0

    with pytest.raises(ImproperConfigurationError):
        DatabricksLitestarStore._ensure_table_name("a.b.c.d")
    for invalid_name in ("bad; DROP TABLE x", "123bad", "a" * 64, "main.123bad.tbl", "tbl\x00x"):
        with pytest.raises(ValueError):
            DatabricksLitestarStore._ensure_table_name(invalid_name)


def test_databricks_reconcile_exports_and_qualification() -> None:
    """Databricks reconciler exposes reconcile/downgrade/down and qualifies 3-part Unity Catalog targets."""
    assert callable(databricks_reconcile.reconcile)
    assert callable(databricks_reconcile.downgrade)
    assert databricks_reconcile.down is databricks_reconcile.downgrade

    cfg = _make_sync_config(_ScriptedSyncDriver(), catalog="prod", schema="adk")
    raw_target = SchemaTarget.from_ddl(
        "sessions",
        "CREATE TABLE IF NOT EXISTS sessions (id STRING NOT NULL)",
        dialect="databricks",
    )
    qualified = databricks_reconcile._qualify_schema_target(cfg, object(), raw_target)
    assert qualified.table_name == "sessions"
    assert qualified.schema == "prod.adk"

    partial_target = SchemaTarget.from_ddl(
        "`prod`.`analytics`.`events_q`",
        "CREATE TABLE IF NOT EXISTS `prod`.`analytics`.`events_q` (id STRING NOT NULL)",
        dialect="databricks",
    )
    requalified = databricks_reconcile._qualify_schema_target(cfg, object(), partial_target)
    assert requalified.table_name == "events_q"
    assert requalified.schema == "prod.analytics"


def test_databricks_adk_common_helpers() -> None:
    """Databricks ADK common helpers configure qmark dialect, drop SQL, JSON encoding, and cosine similarity."""
    assert DATABRICKS_ADK_DIALECT.placeholder == "qmark"
    assert DATABRICKS_ADK_DIALECT.limit_style == "limit_offset"
    assert DATABRICKS_ADK_DIALECT.delete_events_explicitly is True
    assert {"artifact_storage_uri", "memory_retention_days"} <= DATABRICKS_ADK_EXTENSION_OPTIONS
    assert drop_if_exists_sql("cat.sch.tbl") == "DROP TABLE IF EXISTS `cat`.`sch`.`tbl`"
    assert encode_json_text({"a": 1}) == '{"a":1}'
    assert encode_json_text(None) == "{}"
    assert cosine_similarity([1.0, 0.0], [1.0, 0.0]) == pytest.approx(1.0)
    assert cosine_similarity([1.0, 0.0], [0.0, 1.0]) == pytest.approx(0.0)
    assert cosine_similarity([], []) == 0.0


@pytest.mark.anyio
async def test_databricks_sync_and_async_adk_session_stores() -> None:
    """DatabricksSyncADKStore and DatabricksAsyncADKStore handle Delta DDL, CRUD, events, and missing tables."""
    now = datetime.now(UTC)
    session_row = {
        "id": "s-1",
        "app_name": "app",
        "user_id": "u-1",
        "state": '{"step": 2}',
        "create_time": now.isoformat(),
        "update_time": now.isoformat(),
    }
    event_row = {
        "id": "ev-1",
        "app_name": "app",
        "user_id": "u-1",
        "session_id": "s-1",
        "invocation_id": "inv-1",
        "timestamp": now.isoformat(),
        "event_data": '{"author": "user"}',
    }
    sync_driver = _ScriptedSyncDriver(
        one_results=[None, None, session_row, session_row, session_row, {"state": '{"k": 1}'}, {"value": "v1"}],
        many_results=[[session_row], [event_row]],
    )
    sync_cfg = _make_sync_config(sync_driver, catalog="prod", schema="agent_adk")
    sync_store = DatabricksSyncADKStore(sync_cfg)

    sync_store.create_tables()
    assert len(sync_driver.executed) == 5
    assert all("CREATE TABLE IF NOT EXISTS `prod`.`agent_adk`." in sql for sql, _ in sync_driver.executed)
    assert all("CREATE INDEX" not in sql for sql, _ in sync_driver.executed)
    assert "invocation_id STRING, " in sync_store._build_events_ddl()
    assert "invocation_id STRING NOT NULL" not in sync_store._build_events_ddl()

    created = sync_store.create_session("s-1", "app", "u-1", state={"step": 1})
    assert created["id"] == "s-1"
    assert created["state"] == {"step": 1}
    assert isinstance(sync_driver.executed[-1][1][-1], datetime)
    assert isinstance(sync_driver.executed[-1][1][-2], datetime)

    fetched = sync_store.get_session("app", "u-1", "s-1")
    assert fetched is not None and fetched["state"] == {"step": 2}

    updated = sync_store.append_event_and_update_state(
        {
            "id": "ev-1",
            "app_name": "app",
            "user_id": "u-1",
            "session_id": "s-1",
            "invocation_id": "inv-1",
            "timestamp": now,
            "event_data": {"author": "user"},
        },
        "app",
        "u-1",
        "s-1",
        {"step": 2},
    )
    assert updated["state"] == {"step": 2}
    assert isinstance(sync_driver.executed[-2][1][1], datetime)
    assert isinstance(sync_driver.executed[-1][1][5], datetime)

    null_inv_event = cast(
        "Any",
        {
            "id": "ev-null-inv",
            "app_name": "app",
            "user_id": "u-1",
            "session_id": "s-1",
            "invocation_id": None,
            "timestamp": now,
            "event_data": {"author": "system"},
        },
    )
    sync_store.append_event_and_update_state(null_inv_event, "app", "u-1", "s-1", {"step": 3})
    append_sql_params = sync_driver.executed[-1][1]
    assert append_sql_params[4] == ""
    assert isinstance(append_sql_params[5], datetime)
    _, insert_event_params = sync_store._insert_event_sql_and_params(null_inv_event)
    assert insert_event_params[4] == ""
    assert isinstance(insert_event_params[5], datetime)

    assert len(sync_store.list_sessions("app", user_id="u-1")) == 1
    events = sync_store.get_events("app", "u-1", "s-1")
    assert len(events) == 1 and events[0]["event_data"] == {"author": "user"}

    sync_store.upsert_app_state("app", {"k": 1})
    assert isinstance(sync_driver.executed[-1][1][2], datetime)
    assert sync_store.get_app_state("app") == {"k": 1}
    sync_store.set_metadata("schema_version", "v1")
    assert isinstance(sync_driver.executed[-1][1][2], datetime)
    assert sync_store.get_metadata("schema_version") == "v1"

    before_delete = len(sync_driver.executed)
    sync_store.delete_session("app", "u-1", "s-1")
    delete_sqls = [sql for sql, _ in sync_driver.executed[before_delete:]]
    assert len(delete_sqls) == 2
    assert "DELETE FROM `prod`.`agent_adk`.`adk_event`" in delete_sqls[0]
    assert "DELETE FROM `prod`.`agent_adk`.`adk_session`" in delete_sqls[1]

    async_driver = _ScriptedAsyncDriver(
        one_results=[None, None, session_row],
        many_results=[[event_row]],
    )
    async_store = DatabricksAsyncADKStore(_make_async_config(async_driver, catalog="prod", schema="agent_adk"))
    await async_store.create_tables()
    assert len(async_driver.executed) == 5
    async_created = await async_store.create_session("s-1", "app", "u-1", state={"step": 1})
    assert async_created["id"] == "s-1"
    async_fetched = await async_store.get_session("app", "u-1", "s-1")
    assert async_fetched is not None
    async_events = await async_store.get_events("app", "u-1", "s-1")
    assert len(async_events) == 1

    missing_store = DatabricksSyncADKStore(_make_sync_config(_ScriptedSyncDriver(fail_with=_MissingTableError())))
    assert missing_store.get_session("app", "u-1", "s-1") is None
    assert missing_store.list_sessions("app", user_id="u-1") == []
    assert missing_store.get_events("app", "u-1", "s-1") == []
    missing_store.delete_session("app", "u-1", "s-1")


@pytest.mark.anyio
async def test_databricks_sync_and_async_adk_memory_stores() -> None:
    """Databricks memory stores build Delta DDL, deduplicate via MERGE, rerank by cosine, and prune retention."""
    now = datetime.now(UTC)
    mem_rows = [
        {
            "id": "m-1",
            "session_id": "s-1",
            "app_name": "app",
            "user_id": "u-1",
            "scope": "user",
            "event_id": "ev-1",
            "author": "user",
            "timestamp": now.isoformat(),
            "content_json": '{"text": "Delta Lake supports ACID"}',
            "content_text": "Delta Lake supports ACID",
            "metadata_json": '{"topic": "delta"}',
            "inserted_at": now.isoformat(),
            "embedding": "[0.0, 1.0]",
        },
        {
            "id": "m-2",
            "session_id": "s-1",
            "app_name": "app",
            "user_id": "u-1",
            "scope": "user",
            "event_id": "ev-2",
            "author": "user",
            "timestamp": now.isoformat(),
            "content_json": '{"text": "Unity Catalog governance"}',
            "content_text": "Unity Catalog governance",
            "metadata_json": '{"topic": "uc"}',
            "inserted_at": now.isoformat(),
            "embedding": "[1.0, 0.0]",
        },
    ]
    sample_entry: Any = {
        "id": "m-1",
        "session_id": "s-1",
        "app_name": "app",
        "user_id": "u-1",
        "scope": "user",
        "event_id": "ev-1",
        "author": "user",
        "timestamp": now,
        "content_json": {"text": "Delta Lake supports ACID"},
        "content_text": "Delta Lake supports ACID",
        "metadata_json": {"topic": "delta"},
        "inserted_at": now,
        "embedding": [0.0, 1.0],
    }
    sync_driver = _ScriptedSyncDriver(many_results=[mem_rows], execute_results=[1, 1, 2])
    sync_cfg = _make_sync_config(sync_driver, catalog="prod", schema="agent_adk")
    mem_store = DatabricksSyncADKMemoryStore(sync_cfg)

    ddls = mem_store._build_memory_table_ddl()
    assert len(ddls) == 1
    assert "CREATE TABLE IF NOT EXISTS `prod`.`agent_adk`.`adk_memory`" in ddls[0]
    assert "CREATE INDEX" not in ddls[0]

    inserted = mem_store.insert_memory_entries([sample_entry])
    assert inserted == 1
    assert "MERGE INTO `prod`.`agent_adk`.`adk_memory` t" in sync_driver.executed[0][0]
    assert isinstance(sync_driver.executed[0][1][8], datetime)
    assert isinstance(sync_driver.executed[0][1][12], datetime)

    dedup_sync_store = DatabricksSyncADKMemoryStore(
        _make_sync_config(_ScriptedSyncDriver(execute_results=[0]), catalog="prod", schema="agent_adk")
    )
    assert dedup_sync_store.insert_memory_entries([sample_entry]) == 0

    unknown_count_store = DatabricksSyncADKMemoryStore(
        _make_sync_config(_ScriptedSyncDriver(execute_results=[-1, None]), catalog="prod", schema="agent_adk")
    )
    assert unknown_count_store.insert_memory_entries([sample_entry, sample_entry]) == 2

    ranked = mem_store.search_entries("catalog", "app", "u-1", limit=1, embedding=[0.99, 0.01])
    assert len(ranked) == 1
    assert ranked[0]["id"] == "m-2"
    assert "LOWER(content_text) LIKE ? ESCAPE '\\'" in sync_driver.selected[0][0]
    assert "LIMIT ?" in sync_driver.selected[0][0]

    assert mem_store.delete_entries_older_than(30, app_name="app") == 1
    assert mem_store.delete_entries_by_session("s-1", "app", "u-1") == 2

    async_driver = _ScriptedAsyncDriver(many_results=[mem_rows], execute_results=[1, 0, 3])
    async_mem = DatabricksAsyncADKMemoryStore(_make_async_config(async_driver, catalog="prod", schema="agent_adk"))
    await async_mem.create_tables()
    assert await async_mem.insert_memory_entries([sample_entry]) == 0
    async_hits = await async_mem.search_entries("delta", "app", "u-1", limit=1, embedding=[0.0, 1.0])
    assert len(async_hits) == 1 and async_hits[0]["id"] == "m-1"
    assert await async_mem.delete_entries_older_than(7) == 3

    disabled_cfg = _make_sync_config(_ScriptedSyncDriver(), extension_config={"adk": {"enable_memory": False}})
    disabled_store = DatabricksSyncADKMemoryStore(disabled_cfg)
    with pytest.raises(RuntimeError, match="disabled"):
        disabled_store.search_entries("delta", "app", "u-1")

    missing_mem = DatabricksSyncADKMemoryStore(_make_sync_config(_ScriptedSyncDriver(fail_with=_MissingTableError())))
    assert missing_mem.search_entries("delta", "app", "u-1") == []
    assert missing_mem.delete_entries_older_than(7) == 0


@pytest.mark.anyio
async def test_databricks_sync_and_async_adk_artifact_stores() -> None:
    """Databricks artifact stores integrate ObjectStoreBackend with Delta MERGE INTO and 12-column DDL."""
    now = datetime.now(UTC)
    updated_ts = now - timedelta(seconds=30)
    backend = _make_memory_backend()
    canonical_uri = "memory://databricks-artifacts/adk-artifacts/app/u-1/s-1/report.pdf/v0"
    art_row: dict[str, Any] = {
        "app_name": "app",
        "user_id": "u-1",
        "session_id": "s-1",
        "filename": "report.pdf",
        "version": 0,
        "mime_type": "application/pdf",
        "canonical_uri": canonical_uri,
        "custom_metadata": '{"tag": "q1"}',
        "size": 11,
        "updated": updated_ts.isoformat(),
        "signed_url": "https://artifacts.example.com/signed/report.pdf?sig=abc",
        "created_at": now.isoformat(),
    }

    sync_driver = _ScriptedSyncDriver(
        one_results=[{"max_ver": -1}, art_row, art_row],
        many_results=[[{"filename": "report.pdf"}], [art_row]],
    )
    sync_cfg = _make_sync_config(sync_driver, catalog="prod", schema="agent_adk", storage_backend=backend)
    art_store = DatabricksSyncADKArtifactStore(sync_cfg)

    ddl = art_store._build_artifact_table_ddl()
    assert "CREATE TABLE IF NOT EXISTS `prod`.`agent_adk`.`adk_artifact` (" in ddl
    for col in ("app_name", "user_id", "session_id", "filename", "version", "mime_type", "canonical_uri", "size"):
        assert col in ddl

    art_store.create_table()
    ref = art_store.save_artifact_object(
        "app",
        "u-1",
        "report.pdf",
        b"pdf-payload",
        session_id="s-1",
        mime_type="application/pdf",
        custom_metadata={"tag": "q1"},
    )
    assert isinstance(ref, ArtifactReference)
    assert ref.version == 0
    assert ref.size == 11
    assert "MERGE INTO `prod`.`agent_adk`.`adk_artifact` t" in sync_driver.executed[-1][0]
    assert isinstance(sync_driver.executed[-1][1][8], datetime)

    input_ref = ArtifactReference(
        uri=art_row["canonical_uri"],
        version=0,
        content_type="application/pdf",
        size=11,
        updated=updated_ts,
        signed_url="https://artifacts.example.com/signed/report.pdf?sig=abc",
    )
    art_store.insert_artifact_reference("app", "u-1", "report.pdf", input_ref, session_id="s-1")
    assert "CAST(? AS TIMESTAMP) AS updated" in sync_driver.executed[-1][0]
    assert isinstance(sync_driver.executed[-1][1][9], datetime)
    assert isinstance(sync_driver.executed[-1][1][11], datetime)

    loaded = art_store.get_artifact("app", "u-1", "report.pdf", session_id="s-1")
    assert loaded is not None
    assert loaded["custom_metadata"] == {"tag": "q1"}

    loaded_ref = art_store.get_artifact_reference("app", "u-1", "report.pdf", session_id="s-1")
    assert loaded_ref is not None
    assert loaded_ref.size == 11
    assert loaded_ref.updated == updated_ts
    assert loaded_ref.signed_url == "https://artifacts.example.com/signed/report.pdf?sig=abc"
    assert "size, updated, signed_url" in sync_driver.selected[-1][0]

    assert art_store.list_artifact_keys("app", "u-1", session_id="s-1") == ["report.pdf"]
    deleted = art_store.delete_artifact("app", "u-1", "report.pdf", session_id="s-1")
    assert len(deleted) == 1

    async_driver = _ScriptedAsyncDriver(
        one_results=[{"max_ver": 0}, art_row, art_row],
        many_results=[[{"filename": "report.pdf"}]],
    )
    async_store = DatabricksAsyncADKArtifactStore(
        _make_async_config(async_driver, catalog="prod", schema="agent_adk", storage_backend=backend)
    )
    await async_store.create_table()
    async_ref = await async_store.save_artifact_object("app", "u-1", "report.pdf", b"async-bytes", session_id="s-1")
    assert async_ref.version == 1
    assert await async_store.get_artifact("app", "u-1", "report.pdf", session_id="s-1") is not None
    async_loaded_ref = await async_store.get_artifact_reference("app", "u-1", "report.pdf", session_id="s-1")
    assert async_loaded_ref is not None
    assert async_loaded_ref.size == 11
    assert async_loaded_ref.updated == updated_ts
    assert async_loaded_ref.signed_url == "https://artifacts.example.com/signed/report.pdf?sig=abc"
    assert await async_store.list_artifact_keys("app", "u-1", session_id="s-1") == ["report.pdf"]

    missing_art = DatabricksSyncADKArtifactStore(_make_sync_config(_ScriptedSyncDriver(fail_with=_MissingTableError())))
    assert missing_art.get_artifact("app", "u-1", "report.pdf") is None
    assert missing_art.get_artifact_reference("app", "u-1", "report.pdf") is None
    assert missing_art.list_artifact_keys("app", "u-1") == []
    assert missing_art.get_next_version("app", "u-1", "report.pdf") == 0


def test_databricks_package_lazy_exports_and_config_store_bindings() -> None:
    """adapters.databricks exports all declared symbols lazily and rejects unknown attributes."""
    exported = set(databricks_pkg.__all__)
    assert set(dir(databricks_pkg)) >= exported
    for name in databricks_pkg.__all__:
        assert getattr(databricks_pkg, name) is not None

    assert databricks_pkg.DatabricksTokenProvider is DatabricksTokenProvider
    assert databricks_pkg.DatabricksADKConfig is DatabricksADKConfig
    assert DatabricksSyncConfig.events_store_class is DatabricksEventQueueStore
    assert DatabricksSyncConfig.litestar_store_class is DatabricksLitestarStore
    assert DatabricksSyncConfig.adk_store_class is DatabricksSyncADKStore
    assert DatabricksSyncConfig.adk_memory_store_class is DatabricksSyncADKMemoryStore
    assert DatabricksSyncConfig.adk_artifact_store_class is DatabricksSyncADKArtifactStore
    assert DatabricksAsyncConfig.adk_store_class is DatabricksAsyncADKStore
    assert DatabricksAsyncConfig.adk_memory_store_class is DatabricksAsyncADKMemoryStore
    assert DatabricksAsyncConfig.adk_artifact_store_class is DatabricksAsyncADKArtifactStore

    missing_name = "NonExistentDatabricksSymbol"
    with pytest.raises(AttributeError):
        _ = getattr(databricks_pkg, missing_name)
