"""Unit tests for consolidated synchronous and asynchronous SQL pipelines."""

from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from vertebra.db.adapters.bigquery.pipeline import AsyncBigQueryPipeline, SyncBigQueryPipeline
from vertebra.db.adapters.databricks.pipeline import AsyncDatabricksPipeline, SyncDatabricksPipeline
from vertebra.db.adapters.db2.pipeline import AsyncDB2Pipeline, SyncDB2Pipeline
from vertebra.db.adapters.duckdb.pipeline import AsyncDuckDBPipeline, SyncDuckDBPipeline
from vertebra.db.adapters.mssql.pipeline import AsyncMSSQLPipeline, SyncMSSQLPipeline
from vertebra.db.adapters.mysql.pipeline import AsyncMySQLPipeline, SyncMySQLPipeline
from vertebra.db.adapters.sqlite.pipeline import AsyncSQLitePipeline, SyncSQLitePipeline
from vertebra.db.adapters.sybase.pipeline import AsyncSybasePipeline, SyncSybasePipeline


class _RecordingSyncPipelineDriver:
    """Synchronous SQL driver stub recording transaction and savepoint events without sqlspec imports."""

    def __init__(self, *, fail_on_sql: str | None = None) -> None:
        self.in_transaction = False
        self.events: list[str] = []
        self.fail_on_sql = fail_on_sql

    def begin(self) -> None:
        """Start an outer transaction."""
        self.in_transaction = True
        self.events.append("BEGIN")

    def commit(self) -> None:
        """Commit the outer transaction."""
        self.in_transaction = False
        self.events.append("COMMIT")

    def rollback(self) -> None:
        """Roll back the outer transaction."""
        self.in_transaction = False
        self.events.append("ROLLBACK")

    def savepoint(self, name: str) -> str:
        """Record savepoint creation and return its name."""
        self.events.append(f"SAVEPOINT {name}")
        return name

    def release_savepoint(self, name: str) -> None:
        """Record savepoint release."""
        self.events.append(f"RELEASE {name}")

    def rollback_to_savepoint(self, name: str) -> None:
        """Record rollback to savepoint."""
        self.events.append(f"ROLLBACK_TO {name}")

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        """Record statement execution or raise when matching ``fail_on_sql``."""
        _ = parameters
        self.events.append(f"EXEC {sql}")
        if self.fail_on_sql is not None and self.fail_on_sql in sql:
            msg = f"boom: {sql}"
            raise RuntimeError(msg)
        return 1

    def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Record select execution and return a single row."""
        _ = parameters
        self.events.append(f"SELECT {sql}")
        return [{"sql": sql, "schema_type": schema_type}]

    def execute_pipeline(self, ops: list[tuple[str, str, Any]]) -> list[Any]:
        """Execute a batched SQLite-style pipeline operation list."""
        return [
            self.execute(sql, params) if kind == "execute" else self.select(sql, params) for kind, sql, params in ops
        ]


class _RecordingAsyncPipelineDriver:
    """Asynchronous SQL driver stub delegating state recording to ``_RecordingSyncPipelineDriver``."""

    def __init__(self, *, fail_on_sql: str | None = None) -> None:
        self._inner = _RecordingSyncPipelineDriver(fail_on_sql=fail_on_sql)

    @property
    def in_transaction(self) -> bool:
        """Return whether an outer transaction is active."""
        return self._inner.in_transaction

    @property
    def events(self) -> list[str]:
        """Return recorded transaction, savepoint, and SQL events."""
        return self._inner.events

    async def begin(self) -> None:
        """Start an outer transaction."""
        self._inner.begin()

    async def commit(self) -> None:
        """Commit the outer transaction."""
        self._inner.commit()

    async def rollback(self) -> None:
        """Roll back the outer transaction."""
        self._inner.rollback()

    async def savepoint(self, name: str) -> str:
        """Record savepoint creation and return its name."""
        return self._inner.savepoint(name)

    async def release_savepoint(self, name: str) -> None:
        """Record savepoint release."""
        self._inner.release_savepoint(name)

    async def rollback_to_savepoint(self, name: str) -> None:
        """Record rollback to savepoint."""
        self._inner.rollback_to_savepoint(name)

    async def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        """Record statement execution or raise when matching ``fail_on_sql``."""
        return self._inner.execute(sql, parameters)

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Record select execution and return a single row."""
        return self._inner.select(sql, parameters, schema_type=schema_type)

    async def execute_pipeline(self, ops: list[tuple[str, str, Any]]) -> list[Any]:
        """Execute a batched SQLite-style pipeline operation list."""
        return self._inner.execute_pipeline(ops)


@pytest.mark.parametrize("pipeline_cls", [SyncMySQLPipeline, SyncMSSQLPipeline])
def test_nested_sync_pipelines_generate_distinct_savepoints_and_isolate_rollback(
    pipeline_cls: type[Any],
) -> None:
    """Nested MySQL and MSSQL sync pipelines use distinct savepoint names and isolate inner rollbacks."""
    driver = _RecordingSyncPipelineDriver()
    driver.begin()

    with pipeline_cls(driver) as outer:
        outer.execute("INSERT outer_1")
        assert outer.results() == [1]

        with pytest.raises(RuntimeError, match="inner_abort"), pipeline_cls(driver) as inner:
            inner.execute("INSERT inner_1")
            assert inner.results() == [1]
            raise RuntimeError("inner_abort")

        outer.execute("INSERT outer_2")

    savepoints = [ev.split(" ", 1)[1] for ev in driver.events if ev.startswith("SAVEPOINT ")]
    assert len(savepoints) == 2
    assert savepoints[0] != savepoints[1]
    outer_sp, inner_sp = savepoints
    assert f"ROLLBACK_TO {inner_sp}" in driver.events
    assert f"ROLLBACK_TO {outer_sp}" not in driver.events
    assert f"RELEASE {outer_sp}" in driver.events
    assert driver.in_transaction is True


@pytest.mark.parametrize("pipeline_cls", [AsyncMySQLPipeline, AsyncMSSQLPipeline])
async def test_nested_async_pipelines_generate_distinct_savepoints_and_isolate_rollback(
    pipeline_cls: type[Any],
) -> None:
    """Nested MySQL and MSSQL async pipelines use distinct savepoint names and isolate inner rollbacks."""
    driver = _RecordingAsyncPipelineDriver()
    await driver.begin()

    async with pipeline_cls(driver) as outer:
        outer.execute("INSERT outer_1")
        assert await outer.results() == [1]

        with pytest.raises(RuntimeError, match="inner_abort"):
            async with pipeline_cls(driver) as inner:
                inner.execute("INSERT inner_1")
                assert await inner.results() == [1]
                raise RuntimeError("inner_abort")

        outer.execute("INSERT outer_2")

    savepoints = [ev.split(" ", 1)[1] for ev in driver.events if ev.startswith("SAVEPOINT ")]
    assert len(savepoints) == 2
    assert savepoints[0] != savepoints[1]
    outer_sp, inner_sp = savepoints
    assert f"ROLLBACK_TO {inner_sp}" in driver.events
    assert f"ROLLBACK_TO {outer_sp}" not in driver.events
    assert f"RELEASE {outer_sp}" in driver.events
    assert driver.in_transaction is True


@pytest.mark.parametrize(
    ("pipeline_cls", "kwargs"),
    [
        (SyncBigQueryPipeline, {"transaction": True}),
        (SyncDatabricksPipeline, {"transaction": True}),
        (SyncDB2Pipeline, {}),
        (SyncDuckDBPipeline, {}),
        (SyncMSSQLPipeline, {}),
        (SyncMySQLPipeline, {}),
        (SyncSQLitePipeline, {}),
        (SyncSybasePipeline, {}),
    ],
)
def test_consolidated_sync_pipelines_commit_and_rollback(
    pipeline_cls: type[Any],
    kwargs: dict[str, Any],
) -> None:
    """Consolidated sync SQL pipelines commit on clean exit and roll back on error."""
    driver = _RecordingSyncPipelineDriver()
    with pipeline_cls(driver, **kwargs) as pipe:
        pipe.execute("INSERT 1")
        pipe.select("SELECT 1")
        res = pipe.results()
    assert res[0] == 1
    assert res[1][0]["sql"] == "SELECT 1"
    assert driver.in_transaction is False
    assert driver.events[0] == "BEGIN"
    assert driver.events[-1] == "COMMIT"

    failing_driver = _RecordingSyncPipelineDriver(fail_on_sql="BAD")
    with pytest.raises(RuntimeError, match="boom"), pipeline_cls(failing_driver, **kwargs) as pipe:
        pipe.execute("INSERT ok")
        pipe.execute("BAD sql")
        pipe.results()
    assert failing_driver.in_transaction is False
    assert "ROLLBACK" in failing_driver.events
    assert "COMMIT" not in failing_driver.events


@pytest.mark.parametrize(
    ("pipeline_cls", "kwargs"),
    [
        (AsyncBigQueryPipeline, {"transaction": True}),
        (AsyncDatabricksPipeline, {"transaction": True}),
        (AsyncDB2Pipeline, {}),
        (AsyncDuckDBPipeline, {}),
        (AsyncMSSQLPipeline, {}),
        (AsyncMySQLPipeline, {}),
        (AsyncSQLitePipeline, {}),
        (AsyncSybasePipeline, {}),
    ],
)
async def test_consolidated_async_pipelines_commit_and_rollback(
    pipeline_cls: type[Any],
    kwargs: dict[str, Any],
) -> None:
    """Consolidated async SQL pipelines commit on clean exit and roll back on error."""
    driver = _RecordingAsyncPipelineDriver()
    async with pipeline_cls(driver, **kwargs) as pipe:
        pipe.execute("INSERT 1")
        pipe.select("SELECT 1")
        res = await pipe.results()
    assert res[0] == 1
    assert res[1][0]["sql"] == "SELECT 1"
    assert driver.in_transaction is False
    assert driver.events[0] == "BEGIN"
    assert driver.events[-1] == "COMMIT"

    failing_driver = _RecordingAsyncPipelineDriver(fail_on_sql="BAD")
    with pytest.raises(RuntimeError, match="boom"):
        async with pipeline_cls(failing_driver, **kwargs) as pipe:
            pipe.execute("INSERT ok")
            pipe.execute("BAD sql")
            await pipe.results()
    assert failing_driver.in_transaction is False
    assert "ROLLBACK" in failing_driver.events
    assert "COMMIT" not in failing_driver.events
