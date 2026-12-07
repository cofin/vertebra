"""Unit tests for MySQL sync and async pipelines and exit contracts."""

from __future__ import annotations

import importlib
from typing import Literal

import pytest

from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra._mysql import (
    MySQLWireTestServer,
)
from vertebra.db.adapters.mysql import (
    AsyncMySQLDriver,
    MySQLConfig,
    SyncMySQLDriver,
)


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncMySQLDriver", "vertebra.db.adapters.mysql", "vertebra.db.adapters.mysql._sync"),
        ("SyncMySQLDriver", "vertebra.db.adapters.mysql.driver", "vertebra.db.adapters.mysql._sync"),
        ("SyncMySQLDriver", "vertebra.db.adapters.mysql._sync", "vertebra.db.adapters.mysql._sync"),
        ("AsyncMySQLDriver", "vertebra.db.adapters.mysql", "vertebra.db.adapters.mysql._async"),
        ("AsyncMySQLDriver", "vertebra.db.adapters.mysql.driver", "vertebra.db.adapters.mysql._async"),
        ("AsyncMySQLDriver", "vertebra.db.adapters.mysql._async", "vertebra.db.adapters.mysql._async"),
        ("SyncMySQLPipeline", "vertebra.db.adapters.mysql", "vertebra.db.adapters.mysql.pipeline"),
        ("SyncMySQLPipeline", "vertebra.db.adapters.mysql.driver", "vertebra.db.adapters.mysql.pipeline"),
        ("SyncMySQLPipeline", "vertebra.db.adapters.mysql.pipeline", "vertebra.db.adapters.mysql.pipeline"),
        ("AsyncMySQLPipeline", "vertebra.db.adapters.mysql", "vertebra.db.adapters.mysql.pipeline"),
        ("AsyncMySQLPipeline", "vertebra.db.adapters.mysql.driver", "vertebra.db.adapters.mysql.pipeline"),
        ("AsyncMySQLPipeline", "vertebra.db.adapters.mysql.pipeline", "vertebra.db.adapters.mysql.pipeline"),
    ],
)
def test_mysql_driver_and_pipeline_resolution_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify MySQL sync/async driver and pipeline classes resolve identically across import paths."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_mysql_pipeline_exit_contract(
    mysql_server: MySQLWireTestServer,
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """MySQL pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="CREATE TABLE pipeline_exit (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)",
        insert="INSERT INTO pipeline_exit (id, label) VALUES (%s, %s)",
        select="SELECT id, label FROM pipeline_exit ORDER BY id",
    )
    config = MySQLConfig.from_url(mysql_server.dsn)
    if mode == "sync":
        driver = SyncMySQLDriver(config)
        try:
            run_sync_pipeline_exit(driver, scenario, sql)
        finally:
            driver.close()
        return
    async_driver = AsyncMySQLDriver(config)
    try:
        await run_async_pipeline_exit(async_driver, scenario, sql)
    finally:
        await async_driver.close()
