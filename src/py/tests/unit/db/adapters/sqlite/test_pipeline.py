"""Unit tests for SQLite sync and async pipeline exit contracts."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import pytest

from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_sqlite_pipeline_exit_contract(
    tmp_path: Path,
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """SQLite pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="CREATE TABLE pipeline_exit (id INTEGER PRIMARY KEY, label TEXT)",
        insert="INSERT INTO pipeline_exit VALUES (?, ?)",
        select="SELECT id, label FROM pipeline_exit ORDER BY id",
    )
    config = SQLiteConfig(database=tmp_path / f"pipe_{mode}_{scenario}.db")
    if mode == "sync":
        driver = SyncSQLiteDriver(config)
        observer = SyncSQLiteDriver(config)
        try:
            run_sync_pipeline_exit(driver, scenario, sql, observer=observer)
        finally:
            observer.close()
            driver.close()
        return
    async_driver = AsyncSQLiteDriver(config)
    async_observer = AsyncSQLiteDriver(config)
    try:
        await run_async_pipeline_exit(async_driver, scenario, sql, observer=async_observer)
    finally:
        await async_observer.close()
        await async_driver.close()
