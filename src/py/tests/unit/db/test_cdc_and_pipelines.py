"""Regression tests for ChangeFeed lock-free spill I/O and consolidated SQL pipelines."""

import threading
from collections.abc import Mapping, Sequence
from typing import Any, cast

import pytest

from vertebra.db.adapters.bigquery.pipeline import AsyncBigQueryPipeline, SyncBigQueryPipeline
from vertebra.db.adapters.databricks.pipeline import AsyncDatabricksPipeline, SyncDatabricksPipeline
from vertebra.db.adapters.db2.pipeline import AsyncDB2Pipeline, SyncDB2Pipeline
from vertebra.db.adapters.duckdb.pipeline import AsyncDuckDBPipeline, SyncDuckDBPipeline
from vertebra.db.adapters.mssql.pipeline import AsyncMSSQLPipeline, SyncMSSQLPipeline
from vertebra.db.adapters.mysql.pipeline import AsyncMySQLPipeline, SyncMySQLPipeline
from vertebra.db.adapters.sqlite.pipeline import AsyncSQLitePipeline, SyncSQLitePipeline
from vertebra.db.adapters.sybase.pipeline import AsyncSybasePipeline, SyncSybasePipeline
from vertebra.db.cdc import CDCConfig, ChangeEvent, ChangeFeed


class _BlockingSpillStore:
    """In-memory spill store that blocks on put() until released or raises on failure."""

    def __init__(self, *, fail_with: Exception | None = None) -> None:
        self.put_started = threading.Event()
        self.allow_put_finish = threading.Event()
        self.fail_with = fail_with
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, data: bytes) -> None:
        """Record put start, wait for release, and store or raise."""
        self.put_started.set()
        if self.fail_with is not None:
            raise self.fail_with
        self.allow_put_finish.wait(timeout=5.0)
        self.objects[key] = data

    def get(self, key: str) -> bytes:
        """Return stored bytes for ``key``."""
        return self.objects[key]


class _FakeSyncSQLDriver:
    """Lightweight synchronous SQL driver stub recording transaction and savepoint events."""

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
        """Record select execution and return a deterministic single row."""
        self.events.append(f"SELECT {sql}")
        return [{"sql": sql, "schema_type": schema_type}]

    def execute_pipeline(self, ops: list[tuple[str, str, Any]]) -> list[Any]:
        """Execute a batched SQLite-style pipeline operation list."""
        out: list[Any] = []
        for kind, sql, params in ops:
            if kind == "execute":
                out.append(self.execute(sql, params))
            else:
                out.append(self.select(sql, params))
        return out


class _FakeAsyncSQLDriver:
    """Lightweight asynchronous SQL driver stub recording transaction and savepoint events."""

    def __init__(self, *, fail_on_sql: str | None = None) -> None:
        self.in_transaction = False
        self.events: list[str] = []
        self.fail_on_sql = fail_on_sql

    async def begin(self) -> None:
        """Start an outer transaction."""
        self.in_transaction = True
        self.events.append("BEGIN")

    async def commit(self) -> None:
        """Commit the outer transaction."""
        self.in_transaction = False
        self.events.append("COMMIT")

    async def rollback(self) -> None:
        """Roll back the outer transaction."""
        self.in_transaction = False
        self.events.append("ROLLBACK")

    async def savepoint(self, name: str) -> str:
        """Record savepoint creation and return its name."""
        self.events.append(f"SAVEPOINT {name}")
        return name

    async def release_savepoint(self, name: str) -> None:
        """Record savepoint release."""
        self.events.append(f"RELEASE {name}")

    async def rollback_to_savepoint(self, name: str) -> None:
        """Record rollback to savepoint."""
        self.events.append(f"ROLLBACK_TO {name}")

    async def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> int:
        """Record statement execution or raise when matching ``fail_on_sql``."""
        self.events.append(f"EXEC {sql}")
        if self.fail_on_sql is not None and self.fail_on_sql in sql:
            msg = f"boom: {sql}"
            raise RuntimeError(msg)
        return 1

    async def select(
        self,
        sql: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        schema_type: type[Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Record select execution and return a deterministic single row."""
        self.events.append(f"SELECT {sql}")
        return [{"sql": sql, "schema_type": schema_type}]

    async def execute_pipeline(self, ops: list[tuple[str, str, Any]]) -> list[Any]:
        """Execute a batched SQLite-style pipeline operation list."""
        out: list[Any] = []
        for kind, sql, params in ops:
            if kind == "execute":
                out.append(await self.execute(sql, params))
            else:
                out.append(await self.select(sql, params))
        return out


def test_change_feed_spill_put_runs_outside_id_lock() -> None:
    """Concurrent non-spilled publishes proceed without blocking while store.put() is in flight."""
    store = _BlockingSpillStore()
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    spilled_result: list[ChangeEvent] = []

    def _publish_spilled() -> None:
        _, evt = feed.publish_event("INSERT", {"blob": "x" * 128})
        spilled_result.append(evt)

    worker = threading.Thread(target=_publish_spilled)
    worker.start()
    assert store.put_started.wait(timeout=2.0)

    _, inline_evt = feed.publish_event("INSERT", {"k": 1})
    assert inline_evt.spilled is False
    assert inline_evt.event_id == 2
    assert [e.event_id for e in feed.replay_since(0)] == [2]

    store.allow_put_finish.set()
    worker.join(timeout=2.0)
    assert not worker.is_alive()
    assert len(spilled_result) == 1
    assert spilled_result[0].event_id == 1
    assert spilled_result[0].spilled is True
    assert {e.event_id for e in feed.replay_since(0)} == {1, 2}


def test_change_feed_failed_spill_put_does_not_pollute_history_or_listeners() -> None:
    """When store.put() fails, neither _history nor listeners observe the failed event."""
    store = _BlockingSpillStore(fail_with=OSError("object store unavailable"))
    feed = ChangeFeed(CDCConfig(spill_threshold_bytes=16), store=cast("Any", store))
    seen: list[ChangeEvent] = []
    feed.add_listener(seen.append)

    with pytest.raises(OSError, match="object store unavailable"):
        feed.publish_event("INSERT", {"blob": "y" * 128})

    assert seen == []
    assert feed.replay_since(0) == []


@pytest.mark.parametrize("pipeline_cls", [SyncMySQLPipeline, SyncMSSQLPipeline])
def test_nested_sync_pipelines_generate_distinct_savepoints_and_isolate_rollback(
    pipeline_cls: type[Any],
) -> None:
    """Nested MySQL and MSSQL sync pipelines use distinct savepoint names and isolate inner rollbacks."""
    driver = _FakeSyncSQLDriver()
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
    driver = _FakeAsyncSQLDriver()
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
    driver = _FakeSyncSQLDriver()
    with pipeline_cls(driver, **kwargs) as pipe:
        pipe.execute("INSERT 1")
        pipe.select("SELECT 1")
        res = pipe.results()
    assert res[0] == 1
    assert res[1][0]["sql"] == "SELECT 1"
    assert driver.in_transaction is False
    assert driver.events[0] == "BEGIN"
    assert driver.events[-1] == "COMMIT"

    failing_driver = _FakeSyncSQLDriver(fail_on_sql="BAD")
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
    driver = _FakeAsyncSQLDriver()
    async with pipeline_cls(driver, **kwargs) as pipe:
        pipe.execute("INSERT 1")
        pipe.select("SELECT 1")
        res = await pipe.results()
    assert res[0] == 1
    assert res[1][0]["sql"] == "SELECT 1"
    assert driver.in_transaction is False
    assert driver.events[0] == "BEGIN"
    assert driver.events[-1] == "COMMIT"

    failing_driver = _FakeAsyncSQLDriver(fail_on_sql="BAD")
    with pytest.raises(RuntimeError, match="boom"):
        async with pipeline_cls(failing_driver, **kwargs) as pipe:
            pipe.execute("INSERT ok")
            pipe.execute("BAD sql")
            await pipe.results()
    assert failing_driver.in_transaction is False
    assert "ROLLBACK" in failing_driver.events
    assert "COMMIT" not in failing_driver.events
