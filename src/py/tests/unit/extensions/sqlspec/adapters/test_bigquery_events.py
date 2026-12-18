"""Unit tests for Vertebra SQLSpec BigQuery event, reconcile, and migration stores."""

import asyncio
from collections.abc import Mapping, Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner

from tests.unit.extensions.sqlspec.adapters._doubles import (
    InMemoryBigQueryEngine,
    SimulatedAsyncCoreDriver,
    SimulatedSyncCoreDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import (
    BigQueryAsyncConfig,
    BigQueryAsyncDriver,
    BigQueryEventQueueStore,
    BigQueryLitestarStore,
    BigQuerySyncConfig,
    BigQuerySyncDriver,
)
from vertebra.extensions.sqlspec.adapters.bigquery import reconcile as bigquery_reconcile


def test_bigquery_sync_litestar_and_event_stores() -> None:
    """Verify synchronous Litestar KV and EventQueue stores on BigQuery."""
    engine = InMemoryBigQueryEngine()
    core_sync = SimulatedSyncCoreDriver(engine)
    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        extension_config={
            "litestar": {"session_table": "vertebra_kv_store"},
            "events": {"queue_table": "vertebra_event_queue"},
        },
    )

    kv_store = BigQueryLitestarStore(cfg)
    asyncio.run(kv_store.create_table())
    asyncio.run(kv_store.set("sess-k1", b"payload-1", expires_in=timedelta(seconds=300)))
    assert asyncio.run(kv_store.exists("sess-k1")) is True
    assert asyncio.run(kv_store.get("sess-k1")) == b"payload-1"
    ttl = asyncio.run(kv_store.expires_in("sess-k1"))
    assert ttl is not None and ttl > 0
    asyncio.run(kv_store.delete("sess-k1"))
    assert asyncio.run(kv_store.get("sess-k1")) is None

    eq_store = BigQueryEventQueueStore(cfg)
    eq_ddls = eq_store.create_statements()
    assert any("PARTITION BY DATE(available_at)" in ddl and "CLUSTER BY" in ddl for ddl in eq_ddls)
    assert eq_store.drop_statements() == ["DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vertebra_event_queue`"]


@pytest.mark.anyio
async def test_bigquery_async_config_driver_and_async_stores() -> None:
    """Verify BigQueryAsyncConfig, BigQueryAsyncDriver, and async sub-extension stores."""
    engine = InMemoryBigQueryEngine()
    core_async = SimulatedAsyncCoreDriver(engine)

    cfg = BigQueryAsyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_async,
        extension_config={
            "litestar": {"session_table": "vertebra_kv_store"},
            "events": {"queue_table": "vertebra_event_queue"},
        },
    )
    async with cfg.provide_session() as driver:
        assert isinstance(driver, BigQueryAsyncDriver)
        tables = await driver.data_dictionary.get_tables(driver)
        assert tables[0]["table_name"] == "metrics"

        kv = BigQueryLitestarStore(cfg)
        await kv.create_table()
        await kv.set("ak-1", "async-val", expires_in=timedelta(seconds=120))
        assert await kv.get("ak-1") == b"async-val"
        await kv.delete_all()
        assert await kv.exists("ak-1") is False

        eq = BigQueryEventQueueStore(cfg)
        assert any("PARTITION BY DATE(available_at)" in ddl for ddl in eq.create_statements())


@pytest.mark.anyio
@pytest.mark.parametrize("is_async_mode", [False, True], ids=["sync", "async"])
async def test_bigquery_reconcile_and_downgrade_litestar_events(is_async_mode: bool) -> None:
    """Verify GoogleSQL reconcile -> non-transactional DDL -> additive alter -> reverse-order downgrade."""
    engine = InMemoryBigQueryEngine()
    commit_calls = 0

    class _ReconcileSyncCore(SimulatedSyncCoreDriver):
        def commit(self) -> None:
            nonlocal commit_calls
            commit_calls += 1

        def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._engine.execute_sql(sql, parameters)
            return []

    class _ReconcileAsyncCore(SimulatedAsyncCoreDriver):
        async def commit(self) -> None:
            nonlocal commit_calls
            commit_calls += 1

        async def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._sync._engine.execute_sql(sql, parameters)
            return []

    ext_cfg: dict[str, Any] = {
        "litestar": {"session_table": "vtb_sessions"},
        "events": {"queue_table": "vtb_events"},
    }

    if is_async_mode:
        core_async = _ReconcileAsyncCore(engine)
        acfg = BigQueryAsyncConfig(
            project_id="test-proj",
            dataset_id="app_ds",
            connection_instance=core_async,
            share_pool=False,
            extension_config=ext_cfg,
        )
        adriver = BigQueryAsyncDriver(core_async)
        actx = MigrationContext(config=acfg, driver=adriver)
        awaitable = bigquery_reconcile.reconcile(actx)
        assert awaitable is not None
        await awaitable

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
        down_awaitable = bigquery_reconcile.downgrade(actx)
        assert down_awaitable is not None
        await down_awaitable
        drop_sqls = [sql for sql, _ in engine.executed_sql if sql.startswith("DROP TABLE IF EXISTS")]
        assert drop_sqls == [
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_events`",
            "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_sessions`",
        ]
        return

    core_sync = _ReconcileSyncCore(engine)
    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        share_pool=False,
        extension_config=ext_cfg,
    )
    sdriver = BigQuerySyncDriver(core_sync)
    sctx = MigrationContext(config=cfg, driver=sdriver)
    assert bigquery_reconcile.reconcile(sctx) is None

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
    assert bigquery_reconcile.downgrade(sctx) is None
    drop_sqls = [sql for sql, _ in engine.executed_sql if sql.startswith("DROP TABLE IF EXISTS")]
    assert drop_sqls == [
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_events`",
        "DROP TABLE IF EXISTS `test-proj`.`app_ds`.`vtb_sessions`",
    ]


def test_bigquery_add_extension_migrations_runner_discovery_and_errors(tmp_path: Path) -> None:
    """Verify ``add_extension_migrations`` discovers BigQuery reconciler, additive ALTER, and error contracts."""
    migrations_dir = tmp_path / "bq_migrations"
    migrations_dir.mkdir()
    engine = InMemoryBigQueryEngine()

    class _RunnerSyncCore(SimulatedSyncCoreDriver):
        def execute_script(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
        ) -> list[dict[str, Any]]:
            self._engine.execute_sql(sql, parameters)
            return []

        def select(
            self,
            sql: str,
            parameters: Mapping[str, Any] | Sequence[Any] | None = None,
            *,
            schema_type: type[Any] | None = None,
        ) -> list[Any]:
            _ = schema_type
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
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "session_id",
                        "data_type": "STRING",
                        "is_nullable": "NO",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "data",
                        "data_type": "BYTES",
                        "is_nullable": "NO",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "expires_at",
                        "data_type": "TIMESTAMP",
                        "is_nullable": "YES",
                    },
                    {
                        "table_name": "vtb_sessions",
                        "column_name": "created_at",
                        "data_type": "TIMESTAMP",
                        "is_nullable": "NO",
                    },
                ]
            return super().select(sql, parameters, schema_type=schema_type)

    core_sync = _RunnerSyncCore(engine)

    cfg = BigQuerySyncConfig(
        project_id="test-proj",
        dataset_id="app_ds",
        connection_instance=core_sync,
        share_pool=False,
        migration_config={"script_location": str(migrations_dir)},
        extension_config={
            "litestar": {"session_table": "vtb_sessions"},
            "events": {"queue_table": "vtb_events"},
        },
    )
    cfg.add_extension_migrations(
        "litestar",
        "vertebra.extensions.sqlspec:adapters/bigquery",
        migration_mode="reconcile",
    )
    cfg.add_extension_migrations(
        "events",
        "vertebra.extensions.sqlspec:adapters/bigquery",
        migration_mode="reconcile",
    )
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
