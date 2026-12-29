"""Litestar, event-queue, reconcile, and migration store contract tests for SQLSpec adapters."""

import asyncio
import contextlib
import re
import threading
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, cast

import pytest
from sqlspec.data_dictionary import VersionInfo
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner
from sqlspec.migrations.schema import DropStatement, SchemaTarget

from tests._support import enter_context, settle
from tests._support.sql import (
    InMemoryBigQueryEngine,
    RecordingAsyncConn,
    RecordingSyncConn,
    ScriptedAsyncDriver,
    ScriptedSyncDriver,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
    StoreFakeSpannerClient,
)
from tests._support.sql_adapters.oracle import StubAsyncOracleClient
from tests._support.sql_adapters.spanner import FakeAsyncSpannerClient
from vertebra.db.adapters.oracle import AsyncOracleDriver, OracleConfig
from vertebra.db.adapters.oracle.notify import AsyncOracleNotificationSource, OracleNotifyConfig
from vertebra.db.adapters.spanner import AsyncSpannerDriver, SpannerConfig, SyncSpannerDriver
from vertebra.db.driver import NotificationEvent
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncDriver,
    BigQueryEventQueueStore,
    BigQueryLitestarStore,
    BigQuerySyncConfig,
    BigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import reconcile as bigquery_reconcile
from vertebra.extensions.sqlspec.adapters.bigquery.core import bigquery_partition_clauses
from vertebra.extensions.sqlspec.adapters.databricks import (
    DatabricksAsyncConfig,
    DatabricksEventQueueStore,
    DatabricksLitestarStore,
    DatabricksSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.datafusion import reconcile as datafusion_reconcile
from vertebra.extensions.sqlspec.adapters.datafusion.config import DataFusionAsyncConfig, DataFusionSyncConfig
from vertebra.extensions.sqlspec.adapters.datafusion.events import DataFusionEventQueueStore
from vertebra.extensions.sqlspec.adapters.datafusion.litestar import DataFusionLitestarStore
from vertebra.extensions.sqlspec.adapters.db2 import reconcile as db2_reconcile
from vertebra.extensions.sqlspec.adapters.db2.config import DB2AsyncConfig, DB2SyncConfig
from vertebra.extensions.sqlspec.adapters.db2.driver import DB2AsyncDriver, DB2SyncDriver
from vertebra.extensions.sqlspec.adapters.db2.litestar import DB2LitestarStore
from vertebra.extensions.sqlspec.adapters.duckdb import (
    DuckDBAsyncConfig,
    DuckDBLitestarStore,
    DuckDBSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.duckdb import reconcile as duckdb_reconcile
from vertebra.extensions.sqlspec.adapters.mssql import (
    MSSQLAsyncConfig,
    MSSQLAsyncDriver,
    MSSQLSyncConfig,
    MSSQLSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.mssql import reconcile as mssql_reconcile
from vertebra.extensions.sqlspec.adapters.mysql import (
    MySQLAsyncConfig,
    MySQLAsyncDriver,
    MySQLSyncConfig,
    MySQLSyncDriver,
)
from vertebra.extensions.sqlspec.adapters.mysql import reconcile as mysql_reconcile
from vertebra.extensions.sqlspec.adapters.oracle import (
    OracleAsyncConfig,
    OracleAsyncEventsBackend,
    OracleEventQueueStore,
    OracleSyncConfig,
    OracleSyncEventsBackend,
)
from vertebra.extensions.sqlspec.adapters.spanner import (
    SpangresAsyncConfig,
    SpangresSyncConfig,
    SpannerAsyncConfig,
    SpannerEventQueueStore,
    SpannerEventsConfig,
    SpannerLitestarStore,
    SpannerSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.spanner import reconcile as spanner_reconcile
from vertebra.extensions.sqlspec.adapters.sqlite import (
    SQLiteAsyncConfig,
    SQLiteLitestarStore,
    SQLiteSyncConfig,
)
from vertebra.extensions.sqlspec.adapters.sqlite import reconcile as sqlite_reconcile
from vertebra.extensions.sqlspec.adapters.sybase.config import SybaseAsyncConfig, SybaseSyncConfig
from vertebra.extensions.sqlspec.adapters.sybase.events import SybaseEventQueueStore
from vertebra.extensions.sqlspec.adapters.sybase.litestar import SybaseLitestarStore
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional

_REQUIRES_DATAFUSION = pytest.mark.skipif(
    import_optional("datafusion") is None,
    reason="optional 'datafusion' package not installed",
)


async def test_bigquery_litestar_and_event_stores_contract(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async Litestar KV and EventQueue stores on BigQuery."""
    engine = InMemoryBigQueryEngine()
    core: Any = SimulatedAsyncCoreDriver(engine) if mode == "async" else SimulatedSyncCoreDriver(engine)
    cfg_cls: Any = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    cfg = cfg_cls(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core,
        extension_config={
            "litestar": {"session_table": "vertebra_kv_store"},
            "events": {"queue_table": "vertebra_event_queue"},
        },
    )
    if mode == "async":
        async with cfg.provide_session() as driver:
            assert isinstance(driver, BigQueryAsyncDriver)
            tables = await driver.data_dictionary.get_tables(driver)
            assert tables[0]["table_name"] == "metrics"

    kv_store = BigQueryLitestarStore(cfg)
    await kv_store.create_table()
    await kv_store.set("sess-k1", b"payload-1", expires_in=timedelta(seconds=300))
    assert await kv_store.exists("sess-k1") is True
    assert await kv_store.get("sess-k1") == b"payload-1"
    ttl = await kv_store.expires_in("sess-k1")
    assert ttl is not None and ttl > 0
    await kv_store.delete("sess-k1")
    assert await kv_store.get("sess-k1") is None
    await kv_store.set("ak-1", "async-val", expires_in=timedelta(seconds=120))
    assert await kv_store.get("ak-1") == b"async-val"
    await kv_store.delete_all()
    assert await kv_store.exists("ak-1") is False

    eq_store = BigQueryEventQueueStore(cfg)
    eq_ddls = eq_store.create_statements()
    assert any("PARTITION BY DATE(available_at)" in ddl and "CLUSTER BY" in ddl for ddl in eq_ddls)
    assert eq_store.drop_statements() == ["DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_event_queue`"]

    partition_clause, options_clause = bigquery_partition_clauses(
        "available_at", enabled=True, expiration_days=14, require_filter=True
    )
    assert "PARTITION BY DATE(available_at)" in partition_clause
    assert "partition_expiration_days = 14" in options_clause
    assert "require_partition_filter = TRUE" in options_clause
    if mode == "sync":
        part_cfg = BigQuerySyncConfig(
            project_id="proj-test",
            dataset_id="ds_test",
            connection_instance=SimulatedSyncCoreDriver(engine),
            extension_config={
                "events": {"with_partitioning": True, "require_partition_filter": True},
                "litestar": {"with_partitioning": True, "partition_expiration_days": 7},
            },
        )
        assert any(
            "PARTITION BY DATE(available_at)" in s and "CLUSTER BY" in s
            for s in BigQueryEventQueueStore(part_cfg).create_statements()
        )
        part_lit_store = BigQueryLitestarStore(part_cfg)
        part_lit_ddl = part_lit_store._table_ddl()
        assert "BYTES NOT NULL" in part_lit_ddl and "PARTITION BY DATE(expires_at)" in part_lit_ddl
        assert part_lit_store._drop_table_sql() == ["DROP TABLE IF EXISTS `proj-test`.`ds_test`.`litestar_session`"]
        await part_lit_store.create_table()
        await part_lit_store.set("sid-part", b"val-bytes", expires_in=timedelta(seconds=30))
        assert any("MERGE" in sql for sql, _ in engine.executed_sql)


async def test_bigquery_reconcile_and_downgrade_litestar_events(mode: Literal["sync", "async"]) -> None:
    """Verify GoogleSQL reconcile, non-transactional DDL, and reverse-order downgrade."""
    engine = InMemoryBigQueryEngine()
    commit_calls = 0

    core: Any = SimulatedAsyncCoreDriver(engine) if mode == "async" else SimulatedSyncCoreDriver(engine)
    if mode == "async":

        async def _commit_async() -> None:
            nonlocal commit_calls
            commit_calls += 1

        async def _script_async(sql: str, parameters: Any = None) -> list[dict[str, Any]]:
            engine.execute_sql(sql, parameters)
            return []

        core.commit = _commit_async
        core.execute_script = _script_async
    else:

        def _commit_sync() -> None:
            nonlocal commit_calls
            commit_calls += 1

        def _script_sync(sql: str, parameters: Any = None) -> list[dict[str, Any]]:
            engine.execute_sql(sql, parameters)
            return []

        core.commit = _commit_sync
        core.execute_script = _script_sync
    ext_cfg: dict[str, Any] = {"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}}
    cfg_cls: Any = BigQueryAsyncConfig if mode == "async" else BigQuerySyncConfig
    driver_cls: Any = BigQueryAsyncDriver if mode == "async" else BigQuerySyncDriver
    cfg = cfg_cls(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core,
        share_pool=False,
        extension_config=ext_cfg,
    )
    ctx = MigrationContext(config=cfg, driver=driver_cls(core))
    reconcile_fn: Any = bigquery_reconcile.reconcile
    downgrade_fn: Any = bigquery_reconcile.downgrade
    assert await settle(mode, reconcile_fn(ctx)) is None

    executed = [sql for sql, _ in engine.executed_sql]
    assert any(
        "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_sessions`" in s and "CLUSTER BY session_id" in s
        for s in executed
    )
    assert any(
        "CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_events`" in s
        and "CLUSTER BY channel, status, available_at" in s
        for s in executed
    )
    assert not any("CREATE INDEX" in s.upper() for s in executed)
    assert commit_calls == 0

    engine.executed_sql.clear()
    assert await settle(mode, downgrade_fn(ctx)) is None
    drop_sqls = [sql for sql, _ in engine.executed_sql if sql.startswith("DROP TABLE IF EXISTS")]
    assert drop_sqls == [
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_events`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_sessions`",
    ]


def test_bigquery_add_extension_migrations_runner_discovery_and_errors(tmp_path: Path) -> None:
    """Verify ``add_extension_migrations`` discovers BigQuery reconciler and emits additive ALTER."""
    migrations_dir = tmp_path / "bq_migrations"
    migrations_dir.mkdir()
    engine = InMemoryBigQueryEngine()

    class _RunnerSyncCore(SimulatedSyncCoreDriver):
        def execute_script(self, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
            self._engine.execute_sql(sql, parameters)
            return []

        def select(self, sql: str, parameters: Any = None, *, schema_type: type[Any] | None = None) -> list[Any]:
            upper = sql.upper()
            if "INFORMATION_SCHEMA.TABLES" in upper:
                self._engine.executed_sql.append((sql, dict(parameters) if isinstance(parameters, Mapping) else {}))
                return [
                    {
                        "table_catalog": "test-proj",
                        "table_schema": "app_ds",
                        "table_name": "vtb_sessions",
                        "table_type": "BASE TABLE",
                    }
                ]
            if (
                "INFORMATION_SCHEMA.COLUMNS" in upper
                and isinstance(parameters, Mapping)
                and parameters.get("table_name") == "vtb_sessions"
            ):
                self._engine.executed_sql.append((sql, dict(parameters)))
                return [
                    {"table_name": "vtb_sessions", "column_name": c, "data_type": t, "is_nullable": n}
                    for c, t, n in (
                        ("session_id", "STRING", "NO"),
                        ("data", "BYTES", "NO"),
                        ("expires_at", "TIMESTAMP", "YES"),
                        ("created_at", "TIMESTAMP", "NO"),
                    )
                ]
            return super().select(sql, parameters, schema_type=schema_type)

    core_sync = _RunnerSyncCore(engine)
    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        share_pool=False,
        migration_config={"script_location": str(migrations_dir)},
        extension_config={"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}},
    )
    for ext in ("litestar", "events"):
        cfg.add_extension_migrations(ext, "vertebra.extensions.sqlspec:adapters/bigquery", migration_mode="reconcile")
    commands = cfg.get_migration_commands()
    assert isinstance(commands.runner, SyncMigrationRunner)
    driver = BigQuerySyncDriver(core_sync)
    for desc in commands.extension_reconcilers:
        commands.runner.execute_reconciliation(driver, desc)

    executed = [sql for sql, _ in engine.executed_sql]
    assert any(
        "ALTER TABLE `test-proj`.`app_ds`.`vtb_sessions`" in s and "ADD COLUMN `updated_at` TIMESTAMP" in s
        for s in executed
    )
    assert any("CREATE TABLE IF NOT EXISTS `test-proj`.`app_ds`.`vtb_events`" in s for s in executed)


def _make_databricks_scripted_config(
    mode: Literal["sync", "async"],
    driver: Any,
    *,
    catalog: str | None = "main",
    schema: str | None = "analytics",
    extension_config: dict[str, Any] | None = None,
) -> Any:
    """Create a Databricks sync or async config yielding a scripted driver per session."""
    kwargs: dict[str, Any] = {
        "host": "adb-123.azuredatabricks.net",
        "http_path": "/sql/1.0/warehouses/wh1",
        "token": "test-token-placeholder",
        "catalog": catalog,
        "schema": schema,
        "driver_features": {},
        "extension_config": extension_config,
    }
    if mode == "sync":

        class _ScriptedSyncConfig(DatabricksSyncConfig):
            def provide_session(self, *args: Any, **kwargs: Any) -> Any:
                _ = args, kwargs
                return contextlib.nullcontext(driver)

        return _ScriptedSyncConfig(**kwargs)

    class _ScriptedAsyncConfig(DatabricksAsyncConfig):
        @contextlib.asynccontextmanager
        async def provide_session(self, *args: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
            _ = args, kwargs
            yield driver

    return _ScriptedAsyncConfig(**kwargs)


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
    driver = ScriptedSyncDriver()
    cfg = _make_databricks_scripted_config(
        "sync",
        driver,
        catalog=catalog,
        schema=schema,
        extension_config={"events": {"queue_table": queue_table}},
    )
    store = DatabricksEventQueueStore(cfg)
    assert store._index_ddl() is None
    assert store.companion_index_statement() is None
    assert store.get_companion_indexes() == []

    table_ddl = store._table_ddl()
    stmts = store.create_statements()
    assert stmts == [table_ddl]
    assert f"CREATE TABLE IF NOT EXISTS {expected_ref} (" in table_ddl
    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert isinstance(targets[0], SchemaTarget)
    assert targets[0].table_name == "events_q"
    assert targets[0].schema == expected_schema
    assert store.downgrade_drops() == [DropStatement(f"DROP TABLE IF EXISTS {expected_ref}")]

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
    store = DatabricksLitestarStore(_make_databricks_scripted_config("sync", ScriptedSyncDriver()))
    assert store._decode_binary(raw_value) == expected
    assert store._coerce_bytes(raw_value) == expected


async def test_databricks_litestar_store_crud_and_expiry() -> None:
    """DatabricksLitestarStore executes Delta MERGE INTO, hex decoding, expiry checks, and missing-table handling."""

    class _MissingTableError(Exception):
        error_class = "TABLE_OR_VIEW_NOT_FOUND"

    future_iso = (datetime.now(UTC) + timedelta(minutes=10)).isoformat()
    past_iso = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    driver = ScriptedAsyncDriver(
        one_results=[
            {"data": b"hello-session".hex(), "expires_at": future_iso},
            {"expires_at": future_iso},
            {"expires_at": future_iso},
            {"data": b"stale".hex(), "expires_at": past_iso},
        ],
        execute_results=[1, 1, 1, 1, 2, 1],
    )
    store = DatabricksLitestarStore(
        _make_databricks_scripted_config(
            "async", driver, extension_config={"litestar": {"session_table": "kv_sessions"}}
        )
    )
    assert store.get_companion_indexes() == []
    ddl = store._table_ddl()
    assert "CREATE TABLE IF NOT EXISTS `main`.`analytics`.`kv_sessions` (" in ddl
    assert (
        "session_id STRING NOT NULL, data BINARY NOT NULL, expires_at TIMESTAMP, PRIMARY KEY (session_id) NOT ENFORCED"
        in ddl
    )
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

    assert await store.get("sid-1", renew_for=timedelta(minutes=15)) == b"hello-session"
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

    missing_store = DatabricksLitestarStore(
        _make_databricks_scripted_config("async", ScriptedAsyncDriver(fail_with=_MissingTableError()))
    )
    assert await missing_store.get("sid-1") is None
    assert await missing_store.exists("sid-1") is False
    assert await missing_store.expires_in("sid-1") is None
    assert await missing_store.delete_expired() == 0


@_REQUIRES_DATAFUSION
def test_datafusion_event_queue_store_live() -> None:
    """Verify ``DataFusionEventQueueStore`` creates its table on a live in-process DataFusion session."""
    bare_cfg = DataFusionSyncConfig(extension_config={"events": {"queue_table": "df_events_bare"}})
    try:
        bare_store = DataFusionEventQueueStore(bare_cfg)
        assert bare_store.get_schema_targets()[0].table_name == "df_events_bare"
        with bare_cfg.provide_session() as driver:
            driver.execute(bare_store.create_statements()[0])
            tables = {t.get("table_name") for t in driver.data_dictionary.get_tables(driver)}
            assert "df_events_bare" in tables
    finally:
        bare_cfg.close()


@_REQUIRES_DATAFUSION
async def test_datafusion_litestar_store_crud_expiry_and_validation(mode: Literal["sync", "async"]) -> None:
    """Verify ``DataFusionLitestarStore`` live CRUD, expiry, renewal, and missing-table handling."""
    cfg_cls: Any = DataFusionAsyncConfig if mode == "async" else DataFusionSyncConfig
    cfg = cfg_cls(extension_config={"litestar": {"session_table": "df_sessions"}})
    try:
        store = DataFusionLitestarStore(cfg)
        assert await store.get("missing-before-create") is None
        assert await store.exists("missing-before-create") is False
        assert await store.expires_in("missing-before-create") is None
        assert await store.delete_expired() == 0

        await store.create_table()
        await store.set("k1", b"payload-1", expires_in=120)
        assert await store.get("k1") == b"payload-1"
        assert await store.exists("k1") is True
        remaining = await store.expires_in("k1")
        assert remaining is not None and 60 <= remaining <= 125

        await store.set("k1", b"payload-2", expires_in=120)
        assert await store.get("k1", renew_for=300) == b"payload-2"
        renewed = await store.expires_in("k1")
        assert renewed is not None and renewed > 200

        await store.set("k-expired", b"old", expires_in=-5)
        assert await store.exists("k-expired") is False
        assert await store.get("k-expired") is None

        await store.set("k-expired-2", b"old-2", expires_in=-5)
        assert await store.delete_expired() == 1
        await store.delete("k1")
        assert await store.get("k1") is None

        await store.set("k2", b"stay")
        await store.delete_all()
        assert await store.get("k2") is None
    finally:
        await settle(mode, cfg.close())


@_REQUIRES_DATAFUSION
async def test_datafusion_reconcile_and_downgrade_live(mode: Literal["sync", "async"]) -> None:
    """Verify ``reconcile``, ``downgrade``, and ``reconcile_schema`` on live DataFusion sessions."""
    assert datafusion_reconcile.down is datafusion_reconcile.downgrade
    cfg_cls: Any = DataFusionAsyncConfig if mode == "async" else DataFusionSyncConfig
    ext_cfg: dict[str, Any] = {
        "events": {"queue_table": "reconcile_events", "migration_mode": "reconcile"},
        "litestar": {"session_table": "reconcile_sessions", "migration_mode": "reconcile"},
    }
    cfg = cfg_cls(extension_config=ext_cfg)
    try:
        assert cfg.driver_features.get("autocommit") is True
        async with enter_context(mode, cfg.provide_session()) as driver:
            ctx = MigrationContext(config=cfg, driver=driver)
            await settle(mode, datafusion_reconcile.reconcile(ctx))
            tables = {t.get("table_name") for t in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert {"reconcile_events", "reconcile_sessions"}.issubset(tables)

            await settle(mode, datafusion_reconcile.downgrade(ctx))
            remaining = {t.get("table_name") for t in await settle(mode, driver.data_dictionary.get_tables(driver))}
            assert "reconcile_events" not in remaining
            assert "reconcile_sessions" not in remaining

            event_store = DataFusionEventQueueStore(cfg)
            if mode == "sync":
                event_store.reconcile_schema_sync(driver)
            else:
                await event_store.reconcile_schema_async(driver)
        await DataFusionLitestarStore(cfg).reconcile_schema()
    finally:
        await settle(mode, cfg.close())


class _StubDB2ConnBase:
    """Shared programmable Db2 connection state for store unit tests."""

    def _init_stub(
        self,
        *,
        select_rows: Sequence[Any] = (),
        select_queue: Sequence[Sequence[Any]] | None = None,
        index_rows: Sequence[Any] = (),
        rows_affected: int = 1,
        raise_on_select: Exception | None = None,
        raise_on_execute: Exception | None = None,
    ) -> None:
        self._default_rows = list(select_rows)
        self._select_queue = [list(batch) for batch in select_queue] if select_queue is not None else []
        self._index_rows = list(index_rows)
        self._rows_affected = rows_affected
        self._raise_on_select = raise_on_select
        self._raise_on_execute = raise_on_execute

    def _run_select(self, sql: str) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        if self._raise_on_select is not None:
            raise self._raise_on_select
        upper_sql = sql.upper()
        if "SYSCAT.INDEXES" in upper_sql:
            batch = list(self._index_rows)
        elif "SYSCAT." in upper_sql:
            batch = []
        else:
            batch = self._select_queue.pop(0) if self._select_queue else list(self._default_rows)
        if not batch:
            return [], ()
        cols = tuple(batch[0].keys())
        return [tuple(row[col] for col in cols) for row in batch], cols


class _StubSyncDB2Conn(_StubDB2ConnBase, RecordingSyncConn):
    """Programmable synchronous Db2 connection double for store unit tests."""

    def __init__(self, **kwargs: Any) -> None:
        RecordingSyncConn.__init__(self)
        self._init_stub(**kwargs)

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        if self._raise_on_execute is not None:
            raise self._raise_on_execute
        self.calls.append(("execute", sql, parameters))
        return self._rows_affected

    def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return self._run_select(sql)


class _StubAsyncDB2Conn(_StubDB2ConnBase, RecordingAsyncConn):
    """Programmable asynchronous Db2 connection double for store unit tests."""

    def __init__(self, **kwargs: Any) -> None:
        RecordingAsyncConn.__init__(self)
        self._init_stub(**kwargs)

    async def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
        _ = kwargs
        if self._raise_on_execute is not None:
            raise self._raise_on_execute
        self.calls.append(("execute", sql, parameters))
        return self._rows_affected

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return self._run_select(sql)


async def test_db2_litestar_store_queries_crud_and_quoted_identifiers() -> None:
    """Verify DB2LitestarStore query builders, UTC naive timestamp codec, CRUD, missing table, and mixed case."""

    class _Db2MissingTableError(Exception):
        sqlstate = "42704"
        sqlcode = -204

    url = "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"
    unqualified_store = DB2LitestarStore(
        DB2SyncConfig(connection_config={"url": url}, connection_instance=_StubSyncDB2Conn())
    )
    unqualified_indexes = unqualified_store.get_companion_indexes()
    assert unqualified_indexes[0].schema is None
    assert unqualified_indexes[0].ddl.startswith('CREATE INDEX "IX_LITESTAR_SESSION_EXP" ON')

    aware = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    encoded = unqualified_store._encode_expires_at(aware)
    assert encoded is not None and encoded.tzinfo is None
    assert unqualified_store._decode_expires_at(encoded) == aware
    assert unqualified_store._encode_expires_at(None) is None
    assert unqualified_store._decode_expires_at(None) is None

    del_sql, del_params = unqualified_store._delete_expired_query(aware)
    assert "CURRENT TIMESTAMP" not in del_sql
    assert del_params == (encoded,)

    future = datetime.now(UTC) + timedelta(minutes=5)
    sync_conn = _StubSyncDB2Conn(
        select_queue=[
            [{"DATA": b"session-bytes", "EXPIRES_AT": future.replace(tzinfo=None)}],
            [{"PRESENT": 1}],
            [{"EXPIRES_AT": future.replace(tzinfo=None)}],
        ]
    )
    sync_store = DB2LitestarStore(
        DB2SyncConfig(
            connection_config={"url": url},
            connection_instance=sync_conn,
            extension_config={"litestar": {"session_table": "app.vtb_sessions"}},
        )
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

    missing_err = _Db2MissingTableError("SQL0204N table not found SQLSTATE=42704")
    missing_store = DB2LitestarStore(
        DB2AsyncConfig(
            connection_config={"url": url},
            connection_instance=_StubAsyncDB2Conn(raise_on_select=missing_err, raise_on_execute=missing_err),
        )
    )
    assert await missing_store.get("missing") is None
    assert await missing_store.exists("missing") is False
    assert await missing_store.expires_in("missing") is None
    assert await missing_store.delete_expired() == 0

    quoted_store = DB2LitestarStore(
        DB2SyncConfig(
            connection_config={"url": url},
            connection_instance=_StubSyncDB2Conn(),
            extension_config={"litestar": {"session_table": '"MySchema"."MyTable"'}},
        )
    )
    ls_target = quoted_store.get_schema_targets()[0]
    assert (ls_target.schema, ls_target.table_name) == ("MySchema", "MyTable")
    ls_index = quoted_store.get_companion_indexes()[0]
    assert (ls_index.schema, ls_index.table) == ("MySchema", "MyTable")
    assert '"MySchema"."MyTable"' in ls_index.ddl


@pytest.mark.parametrize(
    ("query_kind", "expected_len", "dt_idx"),
    [
        ("get", 2, 1),
        ("exists", 2, 1),
        ("renew", 3, 1),
        ("set", 4, 3),
    ],
)
def test_db2_litestar_store_query_builders_use_naive_utc_params(
    query_kind: Literal["get", "exists", "renew", "set"],
    expected_len: int,
    dt_idx: int,
) -> None:
    """Verify DB2LitestarStore query builders bind naive UTC datetimes instead of CURRENT TIMESTAMP."""
    url = "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"
    store = DB2LitestarStore(DB2SyncConfig(connection_config={"url": url}, connection_instance=_StubSyncDB2Conn()))
    encoded = store._encode_expires_at(datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
    if query_kind == "get":
        sql, params = store._get_query("sid-1")
    elif query_kind == "exists":
        sql, params = store._exists_query("sid-1")
    elif query_kind == "renew":
        sql, params = store._renew_query("sid-1", encoded)
    else:
        sql, params = store._set_query("sid-1", b"payload", encoded)
    assert "CURRENT TIMESTAMP" not in sql
    assert len(params) == expected_len and isinstance(params[dt_idx], datetime) and params[dt_idx].tzinfo is None


async def test_db2_reconcile_and_downgrade_mode(mode: Literal["sync", "async"]) -> None:
    """Verify db2_reconcile handles valid sync and async contexts."""
    conn: Any = _StubAsyncDB2Conn() if mode == "async" else _StubSyncDB2Conn()
    cfg_cls: Any = DB2AsyncConfig if mode == "async" else DB2SyncConfig
    driver_cls: Any = DB2AsyncDriver if mode == "async" else DB2SyncDriver
    cfg = cfg_cls(
        connection_config={"url": "db2://db2inst1:test-token-placeholder@db2.internal:50000/appdb"},
        connection_instance=conn,
    )
    ctx = MigrationContext(config=cfg, driver=driver_cls(conn))
    reconcile_fn: Any = db2_reconcile.reconcile
    downgrade_fn: Any = db2_reconcile.downgrade
    assert await settle(mode, reconcile_fn(ctx)) is None
    assert await settle(mode, downgrade_fn(ctx)) is None


def test_spanner_event_payload_buffers_and_decoded_metadata() -> None:
    """Spanner may return JSON metadata as a buffer or a decoded mapping."""
    payload = {"event": "created", "items": [1, 2]}
    wire = SpannerEventQueueStore._encode_payload_bytes(payload)
    for raw in (wire, bytearray(wire), memoryview(wire), wire.decode(), payload):
        assert SpannerEventQueueStore._decode_payload_value(raw) == payload
    assert SpannerEventQueueStore._decode_payload_value(b"  ") == {}
    assert SpannerEventQueueStore._decode_payload_value(b"plain text") == "plain text"
    assert SpannerEventQueueStore._decode_payload_value(b"\xff") == b"\xff"


async def test_spanner_stores_kv_and_event_queue(mode: Literal["sync", "async"]) -> None:
    """Verify sync and async SQLSpec Spanner KV Store and EventQueue stores."""
    sp_cfg = SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id=f"stores-{mode}-db")
    core: Any = (
        AsyncSpannerDriver(sp_cfg, client=FakeAsyncSpannerClient(StoreFakeSpannerClient()))
        if mode == "async"
        else SyncSpannerDriver(sp_cfg, client=StoreFakeSpannerClient())
    )
    cfg_cls: Any = SpannerAsyncConfig if mode == "async" else SpannerSyncConfig
    config = cfg_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id=f"stores-{mode}-db",
        connection_instance=core,
        extension_config={"events": {"cleanup_on_ack": False}},
    )
    async with enter_context(mode, config.provide_session(transaction=False)) as autocommit_session:
        assert autocommit_session.is_read_only is False
    async with enter_context(mode, config.provide_session(transaction=False, read_only=True)) as ro_session:
        assert ro_session.is_read_only is True

    kv_store = SpannerLitestarStore(config)
    await kv_store.create_table()
    await kv_store.set("sess:abc", b"payload-bytes", expires_in=timedelta(seconds=120))
    assert await kv_store.exists("sess:abc") is True
    assert await kv_store.get("sess:abc") == b"payload-bytes"
    ttl_rem = await kv_store.expires_in("sess:abc")
    assert ttl_rem is not None and ttl_rem > 0
    await kv_store.delete("sess:abc")
    assert await kv_store.get("sess:abc") is None
    await kv_store.set("k1", "v1", expires_in=timedelta(seconds=60))
    assert await kv_store.get("k1") == b"v1"
    await kv_store.delete_all()

    eq_store = SpannerEventQueueStore(config)
    eq_ddls = eq_store.ddl_statements()
    assert "FARM_FINGERPRINT" in eq_ddls[0] and "ROW DELETION POLICY" in eq_ddls[0]
    assert "STORING" in eq_ddls[1]
    assert 0 <= eq_store.compute_shard_id("evt-123") < 16
    assert 0 <= kv_store.compute_shard_id("sess-1") < 16
    assert "BYTES(MAX)" in kv_store._table_ddl() and "ROW DELETION POLICY" in kv_store._table_ddl()
    if mode == "sync":
        pg_cfg = SpangresSyncConfig(
            project_id="proj-spanner",
            instance_id="inst-spanner",
            database_id="db-spanner",
            share_pool=False,
        )
        assert any(
            "TIMESTAMPTZ" in stmt and "TTL INTERVAL" in stmt
            for stmt in SpannerEventQueueStore(pg_cfg).create_statements()
        )
        pg_lit_ddl = SpannerLitestarStore(pg_cfg)._table_ddl()
        assert "BYTEA NOT NULL" in pg_lit_ddl and "TTL INTERVAL" in pg_lit_ddl
        eq_store.create_tables_sync()
        pub = eq_store.publish_sync("orders", {"order_id": "o-100"}, metadata={"attempt": 2})
        pending = eq_store.consume_sync("orders")
        assert len(pending) == 1
        assert pending[0]["event_id"] == pub["event_id"]
        assert pending[0]["payload"] == {"order_id": "o-100"}
        assert pending[0]["metadata"] == {"attempt": 2}
        assert eq_store.ack_sync(pub["event_id"]) is True
        assert eq_store.consume_sync("orders") == []
    else:
        await eq_store.create_tables()
        evt = await eq_store.publish("notifications", {"msg": "hi"})
        items = await eq_store.consume("notifications")
        assert len(items) == 1
        assert await eq_store.ack(evt["event_id"]) is True


class _ReconcileFakeSpannerClient(StoreFakeSpannerClient):
    """Recording Spanner fake tracking non-transactional DDL batches, commits, and catalog column types."""

    _COL_KEYS = (
        "table_name",
        "column_name",
        "ordinal_position",
        "is_nullable",
        "spanner_type",
        "is_generated",
        "generation_expression",
    )

    def __init__(self) -> None:
        super().__init__()
        self.commit_calls: int = 0
        self.ddl_batches: list[list[str]] = []
        self._table_columns: dict[str, list[dict[str, Any]]] = {}

    def commit(self) -> None:
        self.commit_calls += 1

    def update_ddl(self, statements: Sequence[str]) -> str:
        batch = [stmt.strip().rstrip(";") for stmt in statements if stmt.strip()]
        self.ddl_batches.append(batch)
        for stmt in batch:
            self._record_table_schema(stmt)
        return super().update_ddl(statements)

    def _record_table_schema(self, stmt: str) -> None:
        m_create = re.match(
            r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([A-Za-z0-9_]+)`?\s*\((.*)",
            stmt,
            re.IGNORECASE | re.DOTALL,
        )
        if m_create:
            tname, body = m_create.group(1), m_create.group(2)
            depth, end_pos = 1, len(body)
            for idx, ch in enumerate(body):
                depth += (ch == "(") - (ch == ")")
                if depth == 0:
                    end_pos = idx
                    break
            parts: list[str] = []
            cur_buf: list[str] = []
            pdepth = 0
            for ch in body[:end_pos]:
                pdepth += (ch == "(") - (ch == ")")
                if ch == "," and pdepth == 0:
                    parts.append("".join(cur_buf).strip())
                    cur_buf.clear()
                else:
                    cur_buf.append(ch)
            if cur_buf:
                parts.append("".join(cur_buf).strip())
            cols: list[dict[str, Any]] = []
            for part in parts:
                if not part or part.upper().lstrip().startswith(
                    ("PRIMARY KEY", "CONSTRAINT", "FOREIGN KEY", "CHECK", "UNIQUE")
                ):
                    continue
                tokens = part.split(None, 1)
                if len(tokens) < 2:
                    continue
                col_name, rest = tokens[0].strip('`"'), tokens[1]
                type_match = re.match(
                    r"(ARRAY\s*<[^>]+>(?:\([^)]*\))?|STRING\s*\([^)]*\)|BYTES\s*\([^)]*\)|VARCHAR\s*\([^)]*\)|"
                    r"DOUBLE\s+PRECISION|TOKENLIST|TIMESTAMPTZ|TIMESTAMP|INT64|BIGINT|FLOAT64|FLOAT32|REAL|BOOL|BOOLEAN|JSONB|JSON|BYTEA|TEXT)",
                    rest.strip(),
                    re.IGNORECASE,
                )
                dtype = re.sub(
                    r"\(\s*vector_length\s*=>\s*\d+\s*\)",
                    "",
                    type_match.group(1).upper() if type_match else "STRING(MAX)",
                    flags=re.IGNORECASE,
                )
                cols.append(
                    dict(
                        zip(
                            self._COL_KEYS,
                            (
                                tname,
                                col_name,
                                len(cols) + 1,
                                "NO" if re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE) else "YES",
                                dtype,
                                "ALWAYS" if re.search(r"\bAS\s*\(", rest, re.IGNORECASE) else "NEVER",
                                None,
                            ),
                            strict=True,
                        )
                    )
                )
            self._table_columns[tname] = cols
            return

        m_alter = re.match(
            r"^\s*ALTER\s+TABLE\s+`?([A-Za-z0-9_]+)`?\s+ADD\s+COLUMN\s+`?([A-Za-z0-9_]+)`?\s+(.+)$",
            stmt,
            re.IGNORECASE | re.DOTALL,
        )
        if m_alter:
            tname, col_name, rest = m_alter.group(1), m_alter.group(2), m_alter.group(3).strip()
            existing = self._table_columns.setdefault(tname, [])
            existing.append(
                dict(
                    zip(
                        self._COL_KEYS,
                        (
                            tname,
                            col_name,
                            len(existing) + 1,
                            "NO" if re.search(r"\bNOT\s+NULL\b", rest, re.IGNORECASE) else "YES",
                            rest.split()[0].upper(),
                            "NEVER",
                            None,
                        ),
                        strict=True,
                    )
                )
            )

    def _try_information_schema(self, sql: str, params_json: str | None) -> dict[str, Any] | None:
        if "INFORMATION_SCHEMA.COLUMNS" in sql.upper():
            params_map = self._decode_params_map(params_json)
            table_filter = str(params_map.get("table_name") or params_map.get("p2") or "")
            rows_out = [
                [col[k] for k in self._COL_KEYS]
                for tname, cols in self._table_columns.items()
                if not table_filter or tname.lower() == table_filter.lower()
                for col in cols
            ]
            return {"columns": list(self._COL_KEYS), "rows": rows_out}
        return super()._try_information_schema(sql, params_json)


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
async def test_spanner_reconcile_and_downgrade_litestar_events(
    dialect: Literal["googlesql", "spangres"],
    mode: Literal["sync", "async"],
) -> None:
    """Verify Spanner GoogleSQL and Spangres reconcile, idempotent companion indexes, and reverse-order drops."""
    client = _ReconcileFakeSpannerClient()
    reconcile_cfg = SpannerConfig(
        project_id="test-proj", instance_id="test-inst", database_id="reconcile-db", dialect=dialect
    )
    core: Any = (
        AsyncSpannerDriver(reconcile_cfg, client=FakeAsyncSpannerClient(client))
        if mode == "async"
        else SyncSpannerDriver(reconcile_cfg, client=client)
    )
    cfg_cls: Any = (
        (SpangresAsyncConfig if dialect == "spangres" else SpannerAsyncConfig)
        if mode == "async"
        else (SpangresSyncConfig if dialect == "spangres" else SpannerSyncConfig)
    )
    cfg = cfg_cls(
        project_id="test-proj",
        instance_id="test-inst",
        database_id="reconcile-db",
        connection_instance=core,
        share_pool=False,
        extension_config={"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}},
    )
    reconcile_fn: Any = spanner_reconcile.reconcile
    downgrade_fn: Any = spanner_reconcile.downgrade
    try:
        async with enter_context(mode, cfg.provide_session(transaction=False)) as driver:
            assert await settle(mode, reconcile_fn(MigrationContext(config=cfg, driver=driver))) is None
            executed = list(client.ddl_history)
            assert any("CREATE TABLE IF NOT EXISTS vtb_sessions" in s for s in executed)
            assert any("CREATE TABLE IF NOT EXISTS vtb_events" in s for s in executed)
            if dialect == "spangres":
                assert any(
                    "CREATE INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s
                    and "WHERE expires_at IS NOT NULL" in s
                    for s in executed
                )
                assert any(
                    "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "INCLUDE (" in s
                    for s in executed
                )
            else:
                assert any(
                    "CREATE NULL_FILTERED INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s for s in executed
                )
                assert any(
                    "CREATE INDEX IF NOT EXISTS idx_vtb_events_channel_status" in s and "STORING (" in s
                    for s in executed
                )
            assert client.commit_calls == 0

            client.ddl_batches.clear()
            assert await settle(mode, reconcile_fn(MigrationContext(config=cfg, driver=driver))) is None
            assert not any("CREATE INDEX" in stmt for batch in client.ddl_batches for stmt in batch)

            client.ddl_batches.clear()
            assert await settle(mode, downgrade_fn(MigrationContext(config=cfg, driver=driver))) is None

        drop_stmts = [stmt for batch in client.ddl_batches for stmt in batch if stmt.startswith("DROP ")]
        assert drop_stmts == [
            "DROP INDEX IF EXISTS idx_vtb_events_channel_status",
            "DROP TABLE IF EXISTS vtb_events",
            "DROP INDEX IF EXISTS idx_vtb_sessions_expires_at",
            "DROP TABLE IF EXISTS vtb_sessions",
        ]
    finally:
        await settle(mode, core.close())


def test_spanner_add_extension_migrations_runner_discovery_and_errors(tmp_path: Path) -> None:
    """Verify ``add_extension_migrations`` discovers Spanner reconciler and emits additive ALTER."""
    migrations_dir = tmp_path / "spanner_migrations"
    migrations_dir.mkdir()
    client = _ReconcileFakeSpannerClient()
    client.update_ddl(
        [
            (
                "CREATE TABLE vtb_sessions (shard_id INT64 NOT NULL, session_id STRING(256) NOT NULL, "
                "data BYTES(MAX) NOT NULL) PRIMARY KEY (shard_id, session_id)"
            )
        ]
    )
    core = SyncSpannerDriver(
        SpannerConfig(project_id="test-proj", instance_id="test-inst", database_id="runner-db"),
        client=client,
    )
    try:
        cfg = SpannerSyncConfig(
            project_id="test-proj",
            instance_id="test-inst",
            database_id="runner-db",
            connection_instance=core,
            share_pool=False,
            migration_config={"script_location": str(migrations_dir)},
            extension_config={"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}},
        )
        for ext in ("litestar", "events"):
            cfg.add_extension_migrations(
                ext, "vertebra.extensions.sqlspec:adapters/spanner", migration_mode="reconcile"
            )
        commands = cfg.get_migration_commands()
        assert isinstance(commands.runner, SyncMigrationRunner)
        with cfg.provide_session(transaction=False) as driver:
            for desc in commands.extension_reconcilers:
                commands.runner.execute_reconciliation(driver, desc)
            assert any(
                "ALTER TABLE `vtb_sessions`" in sql and "ADD COLUMN `expires_at` TIMESTAMP" in sql
                for sql in client.ddl_history
            )
            assert any(
                "CREATE NULL_FILTERED INDEX IF NOT EXISTS idx_vtb_sessions_expires_at" in s for s in client.ddl_history
            )
            assert any("CREATE TABLE IF NOT EXISTS vtb_events" in s for s in client.ddl_history)
    finally:
        core.close()


_SPANNER_EVENTS_OPTS_KWARGS: dict[str, Any] = {
    "project_id": "test-proj",
    "instance_id": "test-inst",
    "database_id": "events-opts-db",
    "share_pool": False,
}


def test_spanner_event_queue_table_and_index_options() -> None:
    """SpannerEventQueueStore exposes and renders trimmed GoogleSQL OPTIONS clauses."""
    assert {"table_options", "index_options"} <= set(SpannerEventsConfig.__optional_keys__)
    assert {"table_options", "index_options"} <= SpannerEventQueueStore.extension_config_options

    gsql_ddl = SpannerEventQueueStore(
        SpannerSyncConfig(
            **_SPANNER_EVENTS_OPTS_KWARGS,
            extension_config={
                "events": {
                    "queue_table": "vtb_events",
                    "table_options": "  version_retention_period = '1d'  ",
                    "index_options": "  null_filtered = true  ",
                }
            },
        )
    ).ddl_statements()
    assert gsql_ddl[0].endswith(
        "ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY)), OPTIONS (version_retention_period = '1d')"
    )
    assert gsql_ddl[1].endswith(
        "STORING (payload_json, metadata_json, created_at, expires_at) OPTIONS (null_filtered = true)"
    )


@pytest.mark.parametrize("cfg_cls", [SpannerSyncConfig, SpangresSyncConfig, SpangresAsyncConfig])
def test_spanner_event_queue_normalizes_blank_options(cfg_cls: type[Any]) -> None:
    """SpannerEventQueueStore strips whitespace-only table and index options across dialects."""
    blank_ddl = SpannerEventQueueStore(
        cfg_cls(
            **_SPANNER_EVENTS_OPTS_KWARGS,
            extension_config={
                "events": {"queue_table": "vtb_events", "table_options": "   ", "index_options": "\t\n "}
            },
        )
    ).ddl_statements()
    assert len(blank_ddl) == 2
    if cfg_cls is SpannerSyncConfig:
        assert blank_ddl[0].endswith("ROW DELETION POLICY (OLDER_THAN(expires_at, INTERVAL 0 DAY))")
        assert blank_ddl[1].endswith("STORING (payload_json, metadata_json, created_at, expires_at)")
    else:
        assert "OPTIONS" not in blank_ddl[0] and "OPTIONS" not in blank_ddl[1]


@pytest.mark.parametrize("cfg_cls", [SpangresSyncConfig, SpangresAsyncConfig])
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("table_options", "version_retention_period = '1d'"),
        ("index_options", "null_filtered = true"),
    ],
)
def test_spanner_event_queue_rejects_spangres_options(cfg_cls: type[Any], key: str, value: str) -> None:
    """SpannerEventQueueStore rejects GoogleSQL-only table and index options on Spangres configs."""
    with pytest.raises(ImproperConfigurationError, match=f"{key}.*spangres"):
        SpannerEventQueueStore(
            cfg_cls(
                **_SPANNER_EVENTS_OPTS_KWARGS,
                extension_config={"events": {"queue_table": "vtb_events", key: value}},
            )
        )


@pytest.mark.parametrize(
    ("key", "bad_val"),
    [
        ("table_options", 123),
        ("index_options", True),
        ("table_options", ["opt"]),
    ],
)
def test_spanner_event_queue_rejects_non_string_options(key: str, bad_val: Any) -> None:
    """SpannerEventQueueStore rejects non-string table and index option values."""
    with pytest.raises(ImproperConfigurationError, match=key):
        SpannerEventQueueStore(
            SpannerSyncConfig(**_SPANNER_EVENTS_OPTS_KWARGS, extension_config={"events": {key: bad_val}})
        )


async def test_sybase_event_queue_and_litestar_store_contracts(mode: Literal["sync", "async"]) -> None:
    """Verify SybaseEventQueueStore companion indexes, identifier sanitization, and SybaseLitestarStore CRUD."""
    now = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    url = "sybase://sa:test-token-placeholder@localhost:5000/app"
    cfg = SybaseSyncConfig(url, extension_config={"events": {"queue_table": "app.custom_events"}})
    store = SybaseEventQueueStore(cfg)
    assert len(store._index_name()) <= 28
    assert f"CREATE INDEX {store._index_name()} ON [app].[custom_events]" in store.create_statements()[1]

    unqualified_drops = SybaseEventQueueStore(
        SybaseSyncConfig(url, extension_config={"events": {"queue_table": "custom_events"}})
    ).downgrade_drops()
    assert (
        unqualified_drops[0].statement
        == "IF OBJECT_ID('[dbo].[custom_events]') IS NOT NULL DROP TABLE [dbo].[custom_events]"
    )

    class _SyncIndexDriver:
        def __init__(self, existing: list[dict[str, Any]]) -> None:
            self.scripts: list[str] = []
            self._existing = existing
            self.data_dictionary = self

        def get_indexes(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
            return list(self._existing)

        def execute_script(self, sql: str) -> None:
            self.scripts.append(sql)

    class _AsyncIndexDriver:
        def __init__(self, existing: list[dict[str, Any]]) -> None:
            self.scripts: list[str] = []
            self._existing = existing
            self.data_dictionary = self

        async def get_indexes(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
            return list(self._existing)

        async def execute_script(self, sql: str) -> None:
            self.scripts.append(sql)

    drv_cls: Any = _AsyncIndexDriver if mode == "async" else _SyncIndexDriver
    missing_drv = drv_cls([])
    present_drv = drv_cls([{"table_name": "custom_events", "index_name": store._index_name(), "schema_name": "app"}])
    if mode == "sync":
        store.reconcile_companion_objects_sync(missing_drv)
        store.reconcile_companion_objects_sync(present_drv)
    else:
        await store.reconcile_companion_objects_async(missing_drv)
        await store.reconcile_companion_objects_async(present_drv)
    assert len(missing_drv.scripts) == 1 and "dbo.sysindexes" in missing_drv.scripts[0]
    assert present_drv.scripts == []

    if mode == "sync":
        long_companions = SybaseLitestarStore(
            SybaseSyncConfig(url, extension_config={"litestar": {"session_table": "dbo.vtb_ext_syb_sessions_long"}})
        ).get_companion_indexes()
        assert len(long_companions) == 1 and len(long_companions[0].name) <= 28
        assert f"CREATE INDEX {long_companions[0].name} ON [dbo].[vtb_ext_syb_sessions_long]" in long_companions[0].ddl

        hyphen_store = SybaseEventQueueStore(SybaseSyncConfig(url))
        hyphen_store._table_name = "dbo.my-events"
        space_store = SybaseEventQueueStore(SybaseSyncConfig(url))
        space_store._table_name = "dbo.my events"
        assert hyphen_store._index_name() != space_store._index_name()

        class _ScriptAwareSyncConn(RecordingSyncConn):
            def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> int:
                _ = kwargs
                self.calls.append(("execute", sql, parameters))
                self.rowcount = 3
                return 3

            def execute_script(self, sql: str, **kwargs: Any) -> int:
                _ = kwargs
                self.calls.append(("execute_script", sql, None))
                return 0

        sync_conn = _ScriptAwareSyncConn(
            rows=[{"data": b"session-bytes", "expires_at": now + timedelta(minutes=30)}],
            columns=["data", "expires_at"],
        )
        ls = SybaseLitestarStore(
            SybaseSyncConfig(
                connection_instance=sync_conn, extension_config={"litestar": {"session_table": "app.vtb_sessions"}}
            )
        )
        assert ls._reconcile_after_create_table is True
        set_sql, set_params = ls._set_query("sid-1", b"payload", now)
        assert "IF EXISTS (SELECT 1 FROM [app].[vtb_sessions] WHERE session_id = ?)" in set_sql
        assert "UPDATE [app].[vtb_sessions] SET data = ?, expires_at = ?, updated_at = GETUTCDATE()" in set_sql
        assert "ELSE INSERT INTO [app].[vtb_sessions] (session_id, data, expires_at) VALUES (?, ?, ?)" in set_sql
        assert "MERGE" not in set_sql and len(set_params) == 7
        del_all_sql, del_all_params = ls._delete_all_query()
        assert del_all_sql.startswith("DELETE FROM ") and "TRUNCATE TABLE" not in del_all_sql and del_all_params == ()

        await ls.set("sid-1", b"payload", expires_in=60)
        assert await ls.get("sid-1", renew_for=120) == b"session-bytes"
        assert await ls.exists("sid-1") is True
        await ls.delete("sid-1")
        await ls.delete_all()
        assert await ls.delete_expired() == 3
    else:

        class _MissingTableAsyncConn(RecordingAsyncConn):
            async def _missing(self, *_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("Msg 208: dbo.missing_table not found. Specify owner.objectname")

            fetch_all = fetch_one = execute = _missing

        missing_store = SybaseLitestarStore(SybaseAsyncConfig(connection_instance=_MissingTableAsyncConn()))
        assert await missing_store.get("missing") is None
        assert await missing_store.exists("missing") is False
        assert await missing_store.expires_in("missing") is None
        assert await missing_store.delete_expired() == 0
        await missing_store.delete("missing")
        await missing_store.delete_all()


@pytest.mark.parametrize(
    "qtable",
    [
        "dbo.my-events",
        "dbo.my events",
        "dbo.o'brien;events",
        "dbo.123_events",
        "dbo.very_long_event_queue_table_name_for_sybase_ase",
    ],
)
def test_sybase_event_queue_sanitizes_index_names(qtable: str) -> None:
    """SybaseEventQueueStore derives stable, valid, at-most-28-char index identifiers."""
    store = SybaseEventQueueStore(SybaseSyncConfig("sybase://sa:test-token-placeholder@localhost:5000/app"))
    store._table_name = qtable
    idx_name = store._index_name()
    assert idx_name == store._index_name()
    assert len(idx_name) <= 28
    assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", idx_name) is not None


async def _list_live_tables(
    mode: Literal["sync", "async"], engine: Literal["sqlite", "duckdb"], driver: Any
) -> set[str]:
    """Return user table names without paying repeated information_schema view scans in DuckDB debug builds."""
    if engine == "duckdb":
        rows = await settle(mode, driver.select("SELECT table_name FROM duckdb_tables() WHERE NOT internal"))
        return {row["table_name"] for row in rows}
    return {row["table_name"] for row in await settle(mode, driver.data_dictionary.get_tables(driver))}


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_sqlite_and_duckdb_reconcile_and_downgrade_live_stores(
    tmp_path: Path,
    engine: Literal["sqlite", "duckdb"],
    mode: Literal["sync", "async"],
) -> None:
    """Run live SQLite/DuckDB reconcile -> companion indexes -> Litestar & Events CRUD -> downgrade."""
    ext_cfg: dict[str, Any] = (
        {
            "litestar": {"session_table": "vtb_sessions", "pragma_profile": True},
            "events": {"queue_table": "vtb_events", "pragma_profile": True},
        }
        if engine == "sqlite"
        else {"litestar": {"session_table": "vtb_sessions"}, "events": {"queue_table": "vtb_events"}}
    )
    if engine == "sqlite":
        cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
        cfg = cfg_cls(database=str(tmp_path / f"reconcile_{mode}.db"), extension_config=ext_cfg)
        reconcile_mod: Any = sqlite_reconcile
        lit_store_cls: type[Any] = SQLiteLitestarStore
    else:
        cfg_cls = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
        cfg = cfg_cls(database=f":memory:duck_reconcile_{mode}", threads=1, extension_config=ext_cfg)
        reconcile_mod = duckdb_reconcile
        lit_store_cls = DuckDBLitestarStore

    try:
        async with enter_context(mode, cfg.provide_session()) as driver:
            ctx = MigrationContext(config=cfg, driver=driver)
            assert await settle(mode, reconcile_mod.reconcile(ctx)) is None
            await settle(mode, driver.commit())

            if engine == "sqlite":
                fk_row = await settle(mode, driver.select_one("PRAGMA foreign_keys"))
                assert next(iter(fk_row.values())) == 1
            tables = await _list_live_tables(mode, engine, driver)
            assert {"vtb_sessions", "vtb_events"} <= tables

            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_sessions_expires_at;"))
            await settle(mode, driver.execute_script("DROP INDEX idx_vtb_events_channel_status;"))
            assert await settle(mode, reconcile_mod.reconcile(ctx)) is None
            await settle(mode, driver.commit())

            lit_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_sessions"))
            ev_idx = await settle(mode, driver.data_dictionary.get_indexes(driver, table="vtb_events"))
            assert any(
                row["index_name"] == "idx_vtb_sessions_expires_at"
                and (engine != "sqlite" or bool(row.get("is_partial")))
                for row in lit_idx
            )
            assert any(row["index_name"] == "idx_vtb_events_channel_status" for row in ev_idx)

            await settle(
                mode,
                driver.execute(
                    "INSERT INTO vtb_events (event_id, channel, payload_json, status) VALUES (?, ?, ?, ?)",
                    ("ev-1", "ch-a", '{"ok":true}', "pending"),
                ),
            )
            await settle(mode, driver.commit())
            assert await settle(
                mode, driver.select_one("SELECT channel, status FROM vtb_events WHERE event_id = ?", ("ev-1",))
            ) == {
                "channel": "ch-a",
                "status": "pending",
            }

        lit_store = lit_store_cls(cfg)
        await lit_store.set("sess-a", b"hello", expires_in=timedelta(seconds=60))
        if engine == "duckdb":
            assert await lit_store.exists("sess-a") is True
        assert await lit_store.get("sess-a") == b"hello"
        await lit_store.delete("sess-a")
        assert await lit_store.get("sess-a") is None

        async with enter_context(mode, cfg.provide_session()) as driver:
            assert await settle(mode, reconcile_mod.downgrade(MigrationContext(config=cfg, driver=driver))) is None
            await settle(mode, driver.commit())
            tables_after = await _list_live_tables(mode, engine, driver)
            assert "vtb_sessions" not in tables_after and "vtb_events" not in tables_after
    finally:
        await settle(mode, cfg.close())


@pytest.mark.parametrize("engine", ["sqlite", "duckdb"])
async def test_sqlite_and_duckdb_add_extension_migrations_runner_integration(
    tmp_path: Path,
    engine: Literal["sqlite", "duckdb"],
    mode: Literal["sync", "async"],
) -> None:
    """Verify `add_extension_migrations` discovers and runs SQLite/DuckDB reconcile/downgrade via MigrationCommands."""
    migrations_dir = tmp_path / f"{engine}_migrations"
    migrations_dir.mkdir()
    if engine == "sqlite":
        cfg_cls: type[Any] = SQLiteAsyncConfig if mode == "async" else SQLiteSyncConfig
        cfg = cfg_cls(database=":memory:", migration_config={"script_location": str(migrations_dir)})
    else:
        cfg_cls = DuckDBAsyncConfig if mode == "async" else DuckDBSyncConfig
        cfg = cfg_cls(
            database=f":memory:duck_runner_{mode}",
            threads=1,
            migration_config={"script_location": str(migrations_dir)},
        )
    target = f"vertebra.extensions.sqlspec:adapters/{engine}"
    cfg.add_extension_migrations(
        "litestar", target, settings={"session_table": "runner_sessions"}, migration_mode="reconcile"
    )
    cfg.add_extension_migrations(
        "events", target, settings={"queue_table": "runner_events"}, migration_mode="reconcile"
    )
    try:
        commands = cfg.get_migration_commands()
        assert [desc.name for desc in commands.extension_reconcilers] == ["litestar", "events"]
        await settle(mode, commands.upgrade())
        async with enter_context(mode, cfg.provide_session()) as driver:
            tables = await _list_live_tables(mode, engine, driver)
            assert {"runner_sessions", "runner_events"} <= tables
        await settle(mode, commands.downgrade("base"))
        async with enter_context(mode, cfg.provide_session()) as driver:
            tables_after = await _list_live_tables(mode, engine, driver)
            assert not ({"runner_sessions", "runner_events"} & tables_after)
    finally:
        await settle(mode, cfg.close())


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


def _mssql_catalog_result(
    existing_indexes: list[dict[str, Any]], sql: str, parameters: Any
) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
    lowered = sql.lower()
    if "from sys.tables" in lowered or "from information_schema.tables" in lowered:
        return [], ("schema_name", "table_name")
    if "from sys.indexes" in lowered:
        cols = ("schema_name", "table_name", "index_name", "type_desc", "is_unique", "is_primary")
        table_param = parameters[-1] if isinstance(parameters, (tuple, list)) and parameters else None
        matched = [row for row in existing_indexes if table_param is None or row["table_name"] == table_param]
        return [tuple(row[c] for c in cols) for row in matched], cols
    return [], ("value",)


_CatalogResolver = Callable[[list[dict[str, Any]], str, Any], tuple[list[tuple[Any, ...]], tuple[str, ...]]]


class _CatalogReconcileSyncConn(RecordingSyncConn):
    """Recording sync connection serving catalog table/index metadata for reconcile tests."""

    def __init__(
        self,
        resolver: _CatalogResolver,
        existing_indexes: list[dict[str, Any]] | None = None,
        *,
        scalar: Any = None,
    ) -> None:
        super().__init__(scalar=scalar)
        self._resolver = resolver
        self.existing_indexes = list(existing_indexes or [])

    def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return self._resolver(self.existing_indexes, sql, parameters)


class _CatalogReconcileAsyncConn(RecordingAsyncConn):
    """Recording async connection serving catalog table/index metadata for reconcile tests."""

    def __init__(
        self,
        resolver: _CatalogResolver,
        existing_indexes: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__()
        self._resolver = resolver
        self.existing_indexes = list(existing_indexes or [])

    async def execute_with_description(
        self, sql: str, parameters: Any = None, **kwargs: Any
    ) -> tuple[list[tuple[Any, ...]], tuple[str, ...]]:
        _ = kwargs
        self.calls.append(("execute_with_description", sql, parameters))
        return self._resolver(self.existing_indexes, sql, parameters)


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
        _CatalogReconcileAsyncConn(_mysql_catalog_result, existing_indexes=existing_indexes)
        if mode == "async"
        else _CatalogReconcileSyncConn(_mysql_catalog_result, existing_indexes=existing_indexes, scalar="8.4.3")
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


@pytest.mark.parametrize("index_already_present", [False, True])
async def test_mssql_reconcile_companion_index_metadata_and_downgrade(
    mode: Literal["sync", "async"],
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
    conn: Any = (
        _CatalogReconcileAsyncConn(_mssql_catalog_result, existing_indexes=existing_indexes)
        if mode == "async"
        else _CatalogReconcileSyncConn(_mssql_catalog_result, existing_indexes=existing_indexes)
    )
    cfg_cls: type[Any] = MSSQLAsyncConfig if mode == "async" else MSSQLSyncConfig
    driver_cls: type[Any] = MSSQLAsyncDriver if mode == "async" else MSSQLSyncDriver
    cfg = cfg_cls(
        url="mssql://sa:pw@127.0.0.1:1433/app",
        share_pool=False,
        connection_instance=conn,
        extension_config=ext_cfg,
    )
    ctx = MigrationContext(config=cfg, driver=driver_cls(conn))
    reconcile_fn: Any = mssql_reconcile.reconcile
    downgrade_fn: Any = mssql_reconcile.downgrade
    assert await settle(mode, reconcile_fn(ctx)) is None

    executed = [*conn.scripts, *(c[1] for c in conn.calls)]
    all_sql = "\n".join(executed)
    assert "CREATE TABLE [dbo].[vtb_sessions]" in all_sql
    assert "IF OBJECT_ID(N'[dbo].[vtb_events]', N'U') IS NULL BEGIN CREATE TABLE vtb_events" in all_sql
    assert any(
        "CREATE INDEX [IX_vtb_sessions_expires_at]" in s and "sys.indexes" in s and "CREATE TABLE" not in s
        for s in executed
    ) is (not index_already_present)
    assert any("CREATE INDEX idx_vtb_events_channel_status" in s and "sys.indexes" in s for s in executed) is (
        not index_already_present
    )

    conn.scripts.clear()
    conn.calls.clear()
    assert await settle(mode, downgrade_fn(ctx)) is None
    drop_sql = [c[1] for c in conn.calls if "DROP TABLE" in c[1]]
    assert len(drop_sql) == 2
    assert "[dbo].[vtb_events]" in drop_sql[0]
    assert "[dbo].[vtb_sessions]" in drop_sql[1]


def test_oracle_event_queue_store_native_backend_targets() -> None:
    """Verify OracleEventQueueStore validates and expands aq / txeventq native targets."""
    default_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq"}},
    )
    assert OracleEventQueueStore(default_cfg).native_backend_targets("poll_queue") == ()
    assert OracleEventQueueStore(default_cfg).native_backend_targets("aq") == ("SQLSPEC_EVENTS_QUEUE",)

    templated_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={
            "events": {
                "backend": "txeventq",
                "aq_queue": "vtb_q_{channel}",
                "aq_channels": ["orders", "alerts", "orders"],
            }
        },
    )
    assert OracleEventQueueStore(templated_cfg).native_backend_targets("txeventq") == (
        "VTB_Q_ORDERS",
        "VTB_Q_ALERTS",
    )

    missing_channels_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq", "aq_queue": "vtb_q_{channel}"}},
    )
    with pytest.raises(MigrationError, match="aq_channels"):
        OracleEventQueueStore(missing_channels_cfg).native_backend_targets("aq")

    qualified_queue_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq", "aq_queue": "schema.bad_queue"}},
    )
    with pytest.raises(MigrationError, match="bare unquoted"):
        OracleEventQueueStore(qualified_queue_cfg).native_backend_targets("aq")

    old_oracle_cfg = OracleSyncConfig(
        dsn="oracle://scott:tiger@localhost:1521/FREEPDB1",
        share_pool=False,
        extension_config={"events": {"backend": "aq"}},
    )
    old_oracle_cfg._oracle_version_cache.set(VersionInfo(19, 3, 0))
    with pytest.raises(MigrationError, match="Oracle 21c"):
        OracleEventQueueStore(old_oracle_cfg).native_backend_targets("aq")


class _InMemoryOracleEventTableState:
    """In-memory Oracle event queue table double for table-backed ack and nack tests."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.executed: list[tuple[str, dict[str, Any] | None]] = []

    def select_pending(self, channel: str) -> dict[str, Any] | None:
        now = datetime.now(UTC)
        for row in sorted(self.rows, key=lambda r: r["available_at"]):
            if row["channel"] == channel and row["status"] == "pending" and row["available_at"] <= now:
                return dict(row)
        return None

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
        self.executed.append((sql, params))
        bind = params or {}
        upper = sql.lstrip().upper()
        if upper.startswith("INSERT INTO"):
            now = datetime.now(UTC)
            self.rows.append(
                {
                    "event_id": bind["event_id"],
                    "channel": bind["channel"],
                    "payload_json": bind["payload_json"],
                    "metadata_json": bind["metadata_json"],
                    "status": "pending",
                    "attempts": 0,
                    "available_at": now,
                    "created_at": now,
                }
            )
            return 1
        if "SET STATUS = 'LEASED'" in upper:
            ev_id = bind["event_id"]
            for row in self.rows:
                if row["event_id"] == ev_id and row["status"] == "pending":
                    row["status"] = "leased"
                    row["attempts"] += 1
                    return 1
            return 0
        if "SET STATUS = 'ACKED'" in upper:
            ev_id = bind["event_id"]
            for row in self.rows:
                if row["event_id"] == ev_id:
                    row["status"] = "acked"
                    return 1
            return 0
        if "SET STATUS = 'PENDING'" in upper:
            ev_id = bind["event_id"]
            backoff = float(bind.get("backoff_seconds", 0.0))
            next_available = datetime.now(UTC) + timedelta(seconds=backoff)
            for row in self.rows:
                if row["event_id"] == ev_id:
                    row["status"] = "pending"
                    row["available_at"] = next_available
                    return 1
            return 0
        return 0


class _InMemoryOracleTableEventsConfig:
    """Sync or async config double providing sessions against `_InMemoryOracleEventTableState`."""

    def __init__(
        self,
        state: _InMemoryOracleEventTableState,
        extension_config: dict[str, Any] | None = None,
        *,
        asynchronous: bool = False,
    ) -> None:
        self._state = state
        self.extension_config: dict[str, Any] = extension_config or {}
        self._asynchronous = asynchronous

    def provide_session(self, *_args: Any, **_kwargs: Any) -> Any:
        state = self._state
        if not self._asynchronous:

            class _SyncDriver:
                def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                    state.executed.append((sql, params))
                    return state.select_pending((params or {})["channel"])

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                    return state.execute(sql, params)

                def commit(self) -> None:
                    state.commits += 1

                def rollback(self) -> None:
                    state.rollbacks += 1

            @contextlib.contextmanager
            def _sync_ctx() -> Iterator[_SyncDriver]:
                yield _SyncDriver()

            return _sync_ctx()

        class _AsyncDriver:
            async def select_one_or_none(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
                state.executed.append((sql, params))
                return state.select_pending((params or {})["channel"])

            async def execute(self, sql: str, params: dict[str, Any] | None = None) -> int:
                return state.execute(sql, params)

            async def commit(self) -> None:
                state.commits += 1

            async def rollback(self) -> None:
                state.rollbacks += 1

        @contextlib.asynccontextmanager
        async def _async_ctx() -> AsyncIterator[_AsyncDriver]:
            yield _AsyncDriver()

        return _async_ctx()


class _TxAQSyncSource:
    """Sync transactional AQ source double tracking commit, rollback, and publish_aq calls."""

    def __init__(self, *, transactional: bool = True, expose_publish: bool = False) -> None:
        self.queue: deque[NotificationEvent] = deque()
        self.commits = 0
        self.rollbacks = 0
        self.publish_calls: list[tuple[str, bytes | str]] = []
        self.publish_aq_calls: list[tuple[str, bytes | str]] = []
        self._transactional = transactional
        if transactional:
            self.session: Any = _SyncTxSession(self)
        if expose_publish:
            self.publish: Any = self._publish_impl

    def _enqueue(self, channel: str, payload: bytes | str) -> None:
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        self.queue.append(NotificationEvent(channel=channel, payload=raw))

    def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self.publish_calls.append((channel, payload))
        self._enqueue(channel, payload)

    def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        self.publish_aq_calls.append((queue_name, payload))
        self._enqueue(queue_name, payload)
        return "MSG0001"

    def subscribe(self, channels: Any) -> None:
        _ = channels

    def listen(self) -> Iterator[NotificationEvent]:
        while self.queue:
            yield self.queue.popleft()


class _SyncTxSession:
    """Sync transactional session double counting commit and rollback calls."""

    def __init__(self, owner: "_TxAQSyncSource") -> None:
        self._owner = owner

    def commit(self) -> None:
        self._owner.commits += 1

    def rollback(self) -> None:
        self._owner.rollbacks += 1


class _TxAQAsyncSource:
    """Async transactional AQ source double delegating to `_TxAQSyncSource`."""

    def __init__(self, *, transactional: bool = True, expose_publish: bool = False) -> None:
        self._sync = _TxAQSyncSource(transactional=False, expose_publish=False)
        if transactional:
            self.session: Any = _AsyncTxSession(self._sync)
        if expose_publish:
            self.publish: Any = self._publish_impl

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sync, name)

    async def _publish_impl(self, channel: str, payload: bytes | str) -> None:
        self._sync._publish_impl(channel, payload)

    async def publish_aq(self, queue_name: str, payload: bytes | str) -> str:
        return self._sync.publish_aq(queue_name, payload)

    async def subscribe(self, channels: Any) -> None:
        _ = channels

    async def listen(self) -> AsyncIterator[NotificationEvent]:
        while self._sync.queue:
            yield self._sync.queue.popleft()
            await asyncio.sleep(0)


class _AsyncTxSession:
    """Async transactional session double delegating to `_TxAQSyncSource`."""

    def __init__(self, owner: _TxAQSyncSource) -> None:
        self._owner = owner

    async def commit(self) -> None:
        self._owner.commits += 1

    async def rollback(self) -> None:
        self._owner.rollbacks += 1


async def test_oracle_table_events_ack_and_nack_transactional_redelivery(mode: Literal["sync", "async"]) -> None:
    """Table-backed nack resets status to pending without double-incrementing attempts or buffering locally."""
    state = _InMemoryOracleEventTableState()
    backoff_state = _InMemoryOracleEventTableState()
    is_async = mode == "async"
    backend_cls: type[Any] = OracleAsyncEventsBackend if is_async else OracleSyncEventsBackend

    cfg = _InMemoryOracleTableEventsConfig(state, asynchronous=is_async)
    worker_a = backend_cls(cfg)
    worker_b = backend_cls(cfg)
    try:
        event_id = await settle(mode, worker_a.publish("orders", {"order_id": 10}, {"trace": "t1"}))
        claimed_a = await settle(mode, worker_a.dequeue("orders", poll_interval=0.01))
        assert claimed_a is not None and claimed_a.event_id == event_id and claimed_a.attempts == 1
        assert state.rows[0]["status"] == "leased" and state.rows[0]["attempts"] == 1

        await settle(mode, worker_a.nack(event_id))
        assert not hasattr(worker_a, "_buffers")
        assert state.rows[0]["status"] == "pending" and state.rows[0]["attempts"] == 1
        await settle(mode, worker_a.nack(event_id))
        await settle(mode, worker_a.nack("unknown-event-id"))

        claimed_b = await settle(mode, worker_b.dequeue("orders", poll_interval=0.01))
        assert claimed_b is not None and claimed_b.event_id == event_id
        assert claimed_b.payload == {"order_id": 10} and claimed_b.metadata == {"trace": "t1"}
        assert claimed_b.attempts == 2
        assert state.rows[0]["status"] == "leased" and state.rows[0]["attempts"] == 2

        await settle(mode, worker_b.ack(event_id))
        assert state.rows[0]["status"] == "acked"
        await settle(mode, worker_b.ack("unknown-event-id"))
        assert state.rows[0]["status"] == "acked"
        assert await settle(mode, worker_a.dequeue("orders", poll_interval=0.0)) is None

        backoff_worker = backend_cls(
            _InMemoryOracleTableEventsConfig(
                backoff_state, extension_config={"events": {"retry_backoff_seconds": 5.0}}, asynchronous=is_async
            )
        )
        try:
            backoff_id = await settle(mode, backoff_worker.publish("orders", {"order_id": 20}))
            assert await settle(mode, backoff_worker.dequeue("orders", poll_interval=0.01)) is not None
            await settle(mode, backoff_worker.nack(backoff_id))
            assert backoff_state.rows[0]["status"] == "pending" and backoff_state.rows[0]["attempts"] == 1
            last_sql, last_params = backoff_state.executed[-1]
            assert "NUMTODSINTERVAL" in last_sql
            assert last_params is not None and last_params["backoff_seconds"] == 5.0
            assert await settle(mode, backoff_worker.dequeue("orders", poll_interval=0.0)) is None
        finally:
            await settle(mode, backoff_worker.shutdown())
    finally:
        await settle(mode, worker_a.shutdown())
        await settle(mode, worker_b.shutdown())


async def test_oracle_aq_events_ack_commit_and_nack_rollback_or_reenqueue(mode: Literal["sync", "async"]) -> None:
    """AQ ack commits transactional sessions; nack rolls back or re-enqueues with incremented attempts."""
    notify_cfg = OracleNotifyConfig(poll_timeout=0.05)
    cfg_cls: type[Any] = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    src_cls: type[Any] = _TxAQAsyncSource if mode == "async" else _TxAQSyncSource
    backend_cls: type[Any] = OracleAsyncEventsBackend if mode == "async" else OracleSyncEventsBackend
    cfg = cfg_cls(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)

    tx_source = src_cls(transactional=True, expose_publish=True)
    tx_backend = backend_cls(cfg, source=cast("Any", tx_source))
    try:
        ev1 = await settle(mode, tx_backend.publish("orders", {"step": 1}))
        msg1 = await settle(mode, tx_backend.dequeue("orders", poll_interval=0.2))
        assert msg1 is not None and msg1.event_id == ev1
        await settle(mode, tx_backend.ack("unknown-event-id"))
        await settle(mode, tx_backend.nack("unknown-event-id"))
        assert tx_source.commits == 0 and tx_source.rollbacks == 0

        await settle(mode, tx_backend.nack(ev1))
        assert tx_source.rollbacks == 1 and len(tx_source.publish_calls) == 1

        ev2 = await settle(mode, tx_backend.publish("orders", {"step": 2}))
        msg2 = await settle(mode, tx_backend.dequeue("orders", poll_interval=0.2))
        assert msg2 is not None and msg2.event_id == ev2
        await settle(mode, tx_backend.ack(ev2))
        assert tx_source.commits == 1
        await settle(mode, tx_backend.ack(ev2))
        assert tx_source.commits == 1
    finally:
        await settle(mode, tx_backend.shutdown())

    if mode == "sync":
        shared_source: Any = _TxAQSyncSource(transactional=False, expose_publish=True)
        src1, src2 = shared_source, shared_source
    else:
        c1, c2 = StubAsyncOracleClient(), StubAsyncOracleClient()
        c2._sync.aq_queues = c1._sync.aq_queues
        src1 = AsyncOracleNotificationSource(AsyncOracleDriver(OracleConfig(), client=c1), config=notify_cfg)
        src2 = AsyncOracleNotificationSource(AsyncOracleDriver(OracleConfig(), client=c2), config=notify_cfg)
    consumer1, consumer2 = backend_cls(cfg, source=cast("Any", src1)), backend_cls(cfg, source=cast("Any", src2))
    try:
        ev_aq = await settle(mode, consumer1.publish("orders", {"order_id": 42}, {"origin": "aq"}))
        first = await settle(mode, consumer1.dequeue("orders", poll_interval=0.2))
        assert first is not None and first.event_id == ev_aq and first.attempts == 1
        await settle(mode, consumer1.nack(ev_aq))
        assert not hasattr(consumer1, "_buffers")
    finally:
        await settle(mode, consumer1.shutdown())
    try:
        redelivered = await settle(mode, consumer2.dequeue("orders", poll_interval=0.2))
        assert redelivered is not None and redelivered.event_id == ev_aq
        assert redelivered.payload == {"order_id": 42} and redelivered.metadata == {"origin": "aq"}
        assert redelivered.attempts == 2
        await settle(mode, consumer2.ack(ev_aq))
    finally:
        await settle(mode, consumer2.shutdown())

    aq_only = src_cls(transactional=False, expose_publish=False)
    await settle(mode, aq_only.publish_aq("orders", '{"event_id": "aq-only-1", "payload": {"k": "v"}}'))
    aq_c1, aq_c2 = backend_cls(cfg, source=cast("Any", aq_only)), backend_cls(cfg, source=cast("Any", aq_only))
    try:
        d1 = await settle(mode, aq_c1.dequeue("orders", poll_interval=0.2))
        assert d1 is not None and d1.attempts == 1
        await settle(mode, aq_c1.nack(d1.event_id))
        if mode == "async":
            assert len(aq_only.publish_aq_calls) == 2
    finally:
        await settle(mode, aq_c1.shutdown())
    try:
        d2 = await settle(mode, aq_c2.dequeue("orders", poll_interval=0.2))
        assert d2 is not None and d2.event_id == "aq-only-1" and d2.attempts == 2
        await settle(mode, aq_c2.ack(d2.event_id))
    finally:
        await settle(mode, aq_c2.shutdown())


async def test_oracle_events_preserve_unacked_on_transient_failure_and_restart_pump(
    mode: Literal["sync", "async"],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify ack/nack preserve _unacked on transient failure and sync dequeue restarts finished pumps."""
    is_async = mode == "async"
    cfg_cls: type[Any] = OracleAsyncConfig if is_async else OracleSyncConfig
    src_cls: type[Any] = _TxAQAsyncSource if is_async else _TxAQSyncSource
    backend_cls: type[Any] = OracleAsyncEventsBackend if is_async else OracleSyncEventsBackend
    cfg = cfg_cls(dsn="oracle://scott:tiger@localhost:1521/FREEPDB1", share_pool=False)
    tx_source = src_cls(transactional=True, expose_publish=True)
    backend = backend_cls(cfg, source=cast("Any", tx_source))
    expected_commits = 0
    try:
        if not is_async:
            assert backend.dequeue("orders", poll_interval=0.05) is None
            keep_alive = threading.Event()
            alive_pump = threading.Thread(target=keep_alive.wait, args=(2.0,), daemon=True)
            alive_pump.start()
            with backend._cond:
                backend._pump_thread = alive_pump
                backend._pump_done = True
            try:
                ev_race = backend.publish("orders", {"step": "race"})
                msg_race = backend.dequeue("orders", poll_interval=0.2)
                assert msg_race is not None and msg_race.event_id == ev_race
                backend.ack(ev_race)
                expected_commits = 1
            finally:
                keep_alive.set()
                alive_pump.join(timeout=1.0)

        ev1 = await settle(mode, backend.publish("orders", {"step": 1}))
        msg1 = await settle(mode, backend.dequeue("orders", poll_interval=0.2))
        assert msg1 is not None and msg1.event_id == ev1

        orig_commit = tx_source.session.commit
        orig_rollback = tx_source.session.rollback
        fail_once = {"commit": True, "rollback": True}

        flaky_commit: Any
        flaky_rollback: Any
        if is_async:

            async def _flaky_commit_async() -> None:
                if fail_once["commit"]:
                    fail_once["commit"] = False
                    raise RuntimeError("transient commit error")
                await orig_commit()

            async def _flaky_rollback_async() -> None:
                if fail_once["rollback"]:
                    fail_once["rollback"] = False
                    raise RuntimeError("transient rollback error")
                await orig_rollback()

            flaky_commit, flaky_rollback = _flaky_commit_async, _flaky_rollback_async
        else:

            def _flaky_commit_sync() -> None:
                if fail_once["commit"]:
                    fail_once["commit"] = False
                    raise RuntimeError("transient commit error")
                orig_commit()

            def _flaky_rollback_sync() -> None:
                if fail_once["rollback"]:
                    fail_once["rollback"] = False
                    raise RuntimeError("transient rollback error")
                orig_rollback()

            flaky_commit, flaky_rollback = _flaky_commit_sync, _flaky_rollback_sync

        monkeypatch.setattr(tx_source.session, "commit", flaky_commit)
        with pytest.raises(RuntimeError, match="transient commit error"):
            await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits
        await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits + 1
        await settle(mode, backend.ack(ev1))
        assert tx_source.commits == expected_commits + 1

        ev2 = await settle(mode, backend.publish("orders", {"step": 2}))
        msg2 = await settle(mode, backend.dequeue("orders", poll_interval=0.2))
        assert msg2 is not None and msg2.event_id == ev2

        monkeypatch.setattr(tx_source.session, "rollback", flaky_rollback)
        with pytest.raises(RuntimeError, match="transient rollback error"):
            await settle(mode, backend.nack(ev2))
        assert tx_source.rollbacks == 0
        await settle(mode, backend.nack(ev2))
        assert tx_source.rollbacks == 1
    finally:
        await settle(mode, backend.shutdown())
