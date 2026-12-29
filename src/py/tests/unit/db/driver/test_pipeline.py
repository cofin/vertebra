"""Unit tests for consolidated synchronous and asynchronous SQL pipelines."""

from collections.abc import Mapping, Sequence
from typing import Any, Literal

import pytest

from tests._support.sql_adapters.mssql import LoopbackTdsServer
from tests._support.sql_adapters.oracle import StubAsyncOracleClient, StubSyncOracleClient
from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from vertebra._vertebra import IntegrityError
from vertebra.db import (
    AsyncPipeline,
    AsyncPipelineCapable,
    InterfaceError,
    SyncPipeline,
    SyncPipelineCapable,
)
from vertebra.db.adapters.bigquery.driver import AsyncBigQueryPipeline, SyncBigQueryPipeline
from vertebra.db.adapters.databricks.driver import AsyncDatabricksPipeline, SyncDatabricksPipeline
from vertebra.db.adapters.db2.driver import AsyncDB2Pipeline, SyncDB2Pipeline
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    DuckDBConfig,
    SyncDuckDBDriver,
)
from vertebra.db.adapters.duckdb.driver import AsyncDuckDBPipeline, SyncDuckDBPipeline
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    AsyncMSSQLPipeline,
    SyncMSSQLDriver,
    SyncMSSQLPipeline,
)
from vertebra.db.adapters.mysql.driver import AsyncMySQLPipeline, SyncMySQLPipeline
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePipeline,
    SyncOracleDriver,
    SyncOraclePipeline,
)
from vertebra.db.adapters.oracle import _native as _oracle
from vertebra.db.adapters.sqlite.driver import AsyncSQLitePipeline, SyncSQLitePipeline
from vertebra.db.adapters.sybase.driver import AsyncSybasePipeline, SyncSybasePipeline

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


class _PipelineAbortError(RuntimeError):
    """Sentinel error used to verify delayed-commit pipeline rollback."""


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


def _assert_mssql_pipeline_wire_contract(server: LoopbackTdsServer, scenario: PipelineExitScenario) -> None:
    """Verify TDS wire traffic and transaction requests for a pipeline exit scenario."""
    if scenario == "auto_flush":
        assert server.has_wire_text("auto")
        assert server.received_tx_requests == [5, 7]
    elif scenario == "tail_flush":
        assert server.has_wire_text("first")
        assert server.has_wire_text("tail")
        assert server.received_tx_requests == [5, 7]
    elif scenario == "caller_tx_rollback":
        assert server.has_wire_text("outer")
        assert server.has_wire_text("inner")
        assert server.has_wire_text("SAVE TRANSACTION [_vtb_pipe_")
        assert server.received_tx_requests == [5, 8]
    elif scenario == "exception_discard":
        assert server.has_wire_text("first")
        assert not server.has_wire_text("discarded")
        assert server.received_tx_requests == [5, 8]
    else:
        assert server.has_wire_text("outer_kept")
        assert server.has_wire_text("inner_flushed")
        assert not server.has_wire_text("inner_discarded")
        assert server.has_wire_text("SAVE TRANSACTION [_vtb_pipe_")
        assert server.has_wire_text("ROLLBACK TRANSACTION [_vtb_pipe_")
        assert server.received_tx_requests == [5, 7]


def _assert_oracle_pipeline_stub_contract(
    driver: SyncOracleDriver | AsyncOracleDriver,
    stub: StubSyncOracleClient | StubAsyncOracleClient,
    scenario: PipelineExitScenario,
) -> None:
    """Verify Oracle stub batch calls and transaction event log for a pipeline exit scenario."""
    batch_calls = [c for c in stub.calls if c[0] == "execute_pipeline_batch"]
    flushed_labels = {
        op[1][1]
        for _, payload in batch_calls
        for op in payload["operations"]
        if isinstance(op[1], (tuple, list)) and len(op[1]) >= 2
    }
    if scenario == "auto_flush":
        assert driver.transaction_events == ("BEGIN", "COMMIT")
        assert len(batch_calls) == 1
        assert flushed_labels == {"auto"}
    elif scenario == "tail_flush":
        assert driver.transaction_events == ("BEGIN", "COMMIT")
        assert len(batch_calls) == 2
        assert flushed_labels == {"first", "tail"}
    elif scenario == "caller_tx_rollback":
        assert driver.transaction_events == ("BEGIN", "SAVEPOINT _vtb_pipe_1", "ROLLBACK")
        assert len(batch_calls) == 1
        assert flushed_labels == {"inner"}
    elif scenario == "exception_discard":
        assert driver.transaction_events == ("BEGIN", "ROLLBACK")
        assert len(batch_calls) == 1
        assert flushed_labels == {"first"}
    else:
        assert driver.transaction_events == (
            "BEGIN",
            "SAVEPOINT _vtb_pipe_1",
            "ROLLBACK TO SAVEPOINT _vtb_pipe_1",
            "COMMIT",
        )
        assert len(batch_calls) == 1
        assert flushed_labels == {"inner_flushed"}


@pytest.mark.parametrize("engine", ["duckdb", "mssql", "oracle"])
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_pipeline_exit_contract(
    engine: Literal["duckdb", "mssql", "oracle"],
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """DuckDB, MSSQL, and Oracle pipelines honor flush, commit, discard, and caller transaction ownership."""
    if engine == "duckdb":
        pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
        sql = PipelineSql(
            create="CREATE TABLE pipeline_exit (id INTEGER PRIMARY KEY, label VARCHAR)",
            insert="INSERT INTO pipeline_exit VALUES (?, ?)",
            select="SELECT id, label FROM pipeline_exit ORDER BY id",
        )
        config = DuckDBConfig(path=":memory:", threads=1, pool_max_size=1)
        if mode == "sync":
            driver = SyncDuckDBDriver(config)
            try:
                run_sync_pipeline_exit(driver, scenario, sql)
            finally:
                driver.close()
            return
        async_driver = AsyncDuckDBDriver(config)
        try:
            await run_async_pipeline_exit(async_driver, scenario, sql)
        finally:
            await async_driver.close()
        return

    if engine == "mssql":
        mssql_sql = PipelineSql(
            create="",
            insert="INSERT INTO pipeline_exit (id, label) VALUES (?, ?)",
            select="",
        )
        server = LoopbackTdsServer()
        try:
            if mode == "sync":
                mssql_driver = SyncMSSQLDriver(server.dsn)
                try:
                    run_sync_pipeline_exit(mssql_driver, scenario, mssql_sql)
                finally:
                    mssql_driver.close()
            else:
                mssql_async_driver = AsyncMSSQLDriver(server.dsn)
                try:
                    await run_async_pipeline_exit(mssql_async_driver, scenario, mssql_sql)
                finally:
                    await mssql_async_driver.close()
            _assert_mssql_pipeline_wire_contract(server, scenario)
        finally:
            server.close()
        return

    oracle_sql = PipelineSql(
        create="",
        insert="INSERT INTO pipeline_exit (id, label) VALUES (:1, :2)",
        select="",
    )
    if mode == "sync":
        sync_stub = StubSyncOracleClient()
        with SyncOracleDriver(client=sync_stub) as ora_driver:
            run_sync_pipeline_exit(ora_driver, scenario, oracle_sql)
            _assert_oracle_pipeline_stub_contract(ora_driver, sync_stub, scenario)
        return
    async_stub = StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as ora_async_driver:
        await run_async_pipeline_exit(ora_async_driver, scenario, oracle_sql)
        _assert_oracle_pipeline_stub_contract(ora_async_driver, async_stub, scenario)


def test_sync_mssql_pipeline_commit_rollback_and_savepoint_nesting() -> None:
    """Verify `SyncMSSQLPipeline` delayed commit, rollback on error/unflushed queue, and nested savepoints."""
    server = LoopbackTdsServer()
    driver = SyncMSSQLDriver(server.dsn)
    try:
        assert isinstance(driver, SyncPipelineCapable)
        with driver.pipeline() as pipe:
            assert isinstance(pipe, SyncPipeline)
            assert isinstance(pipe, SyncMSSQLPipeline)
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
            pipe.select("SELECT_ITEMS")
            out = pipe.results()
        assert out == [1, [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]]
        in_tx = driver.in_transaction
        assert in_tx is False

        with pytest.raises(IntegrityError), driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
            pipe.execute("RAISE_DUP")
            pipe.results()
        in_tx = driver.in_transaction
        assert in_tx is False

        with pytest.raises(RuntimeError, match="abort after results"), driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (2, "beta"))
            pipe.results()
            raise RuntimeError("abort after results")
        in_tx = driver.in_transaction
        assert in_tx is False

        with driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (3, "gamma"))
            pipe.results()
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (4, "tail_auto_flushed"))
        in_tx = driver.in_transaction
        assert in_tx is False
        assert server.has_wire_text("tail_auto_flushed")

        with driver.transaction():
            in_tx = driver.in_transaction
            assert in_tx is True
            with driver.pipeline() as nested_pipe:
                nested_pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (5, "nested"))
                nested_res = nested_pipe.results()
            assert nested_res == [1]
            in_tx = driver.in_transaction
            assert in_tx is True
        in_tx = driver.in_transaction
        assert in_tx is False
    finally:
        driver.close()
        server.close()


async def test_async_mssql_pipeline_commit_rollback_and_savepoint_nesting() -> None:
    """Verify `AsyncMSSQLPipeline` delayed commit, rollback on error/unflushed queue, and nested savepoints."""
    server = LoopbackTdsServer()
    driver = AsyncMSSQLDriver(server.dsn)
    try:
        assert isinstance(driver, AsyncPipelineCapable)
        rows, cols = await driver.execute_with_description("SELECT_EMPTY")
        assert rows == []
        assert cols == ("id", "label")

        async with driver.pipeline() as pipe:
            assert isinstance(pipe, AsyncPipeline)
            assert isinstance(pipe, AsyncMSSQLPipeline)
            pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
            pipe.select("SELECT_ITEMS")
            out = await pipe.results()
        assert out == [1, [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]]
        in_tx = driver.in_transaction
        assert in_tx is False

        with pytest.raises(IntegrityError):
            async with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (1, "alpha"))
                pipe.execute("RAISE_DUP")
                await pipe.results()
        in_tx = driver.in_transaction
        assert in_tx is False

        with pytest.raises(RuntimeError, match="abort async after results"):
            async with driver.pipeline() as pipe:
                pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (2, "beta"))
                await pipe.results()
                raise RuntimeError("abort async after results")
        in_tx = driver.in_transaction
        assert in_tx is False

        async with driver.transaction():
            in_tx = driver.in_transaction
            assert in_tx is True
            async with driver.pipeline() as nested_pipe:
                nested_pipe.execute("INSERT INTO items (id, label) VALUES (?, ?)", (5, "nested"))
                nested_res = await nested_pipe.results()
            assert nested_res == [1]
            in_tx = driver.in_transaction
            assert in_tx is True
        in_tx = driver.in_transaction
        assert in_tx is False
    finally:
        await driver.close()
        server.close()


async def test_duckdb_delayed_commit_sync_and_async_pipelines() -> None:
    """`SyncDuckDBPipeline` and `AsyncDuckDBPipeline` batch operations, nest via savepoints, and roll back on error."""
    cfg = DuckDBConfig(path=":memory:", threads=1, pool_max_size=1)
    sync_driver = SyncDuckDBDriver(cfg)
    async_driver = AsyncDuckDBDriver(cfg)
    try:
        assert isinstance(sync_driver, SyncPipelineCapable)
        assert isinstance(async_driver, AsyncPipelineCapable)
        sync_driver.execute("CREATE TABLE pipe_items (id INTEGER PRIMARY KEY, label VARCHAR)")

        with sync_driver.pipeline() as pipe:
            assert isinstance(pipe, SyncDuckDBPipeline)
            pipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (1, "one"))
            pipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (2, "two"))
            pipe.select("SELECT id, label FROM pipe_items ORDER BY id")
            out = pipe.results()
        assert out == [1, 1, [{"id": 1, "label": "one"}, {"id": 2, "label": "two"}]]

        with sync_driver.transaction():
            sync_driver.execute("INSERT INTO pipe_items VALUES (3, 'outer_kept')")
            with pytest.raises(_PipelineAbortError), sync_driver.pipeline() as nested_pipe:
                nested_pipe.execute("INSERT INTO pipe_items VALUES (4, 'inner_aborted')")
                nested_pipe.results()
                raise _PipelineAbortError("abort inner pipeline")

        assert sync_driver.execute_tuples("SELECT id, label FROM pipe_items ORDER BY id") == [
            (1, "one"),
            (2, "two"),
            (3, "outer_kept"),
        ]

        await async_driver.execute("CREATE TABLE pipe_items (id INTEGER PRIMARY KEY, label VARCHAR)")
        async with async_driver.pipeline() as apipe:
            assert isinstance(apipe, AsyncDuckDBPipeline)
            apipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (10, "ten"))
            apipe.execute("INSERT INTO pipe_items VALUES (?, ?)", (20, "twenty"))
            apipe.select("SELECT id, label FROM pipe_items ORDER BY id")
            aout = await apipe.results()
        assert aout == [1, 1, [{"id": 10, "label": "ten"}, {"id": 20, "label": "twenty"}]]

        async with async_driver.transaction():
            await async_driver.execute("INSERT INTO pipe_items VALUES (30, 'async_outer_kept')")
            with pytest.raises(_PipelineAbortError):
                async with async_driver.pipeline() as anested_pipe:
                    anested_pipe.execute("INSERT INTO pipe_items VALUES (40, 'async_inner_aborted')")
                    await anested_pipe.results()
                    raise _PipelineAbortError("abort async inner pipeline")

        assert await async_driver.execute_tuples("SELECT id, label FROM pipe_items ORDER BY id") == [
            (10, "ten"),
            (20, "twenty"),
            (30, "async_outer_kept"),
        ]
    finally:
        sync_driver.close()
        await async_driver.close()


async def test_sync_and_async_oracle_pipeline_delayed_commit_on_clean_exit() -> None:
    """Verify SyncOraclePipeline and AsyncOraclePipeline hold transaction across results() and commit on exit."""
    row_res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("LABEL", "VARCHAR2")],
        [(1, "a")],
        rowcount=1,
    )
    outcomes = [
        _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
        _oracle.OraclePipelineOutcome("completed", row_res),
    ]

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_pipeline.append(outcomes)
    with SyncOracleDriver(client=sync_stub) as driver:
        assert isinstance(driver, SyncPipelineCapable)
        with driver.pipeline() as pipe:
            assert isinstance(pipe, SyncOraclePipeline)
            in_tx = driver.in_transaction
            assert in_tx is True
            with pytest.raises(InterfaceError, match="already active"):
                driver.pipeline()
            pipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "a"))
            pipe.select("SELECT id, label FROM items WHERE id = :1", (1,))
            res = pipe.results()
            assert res == [1, [{"id": 1, "label": "a"}]]
            in_tx = driver.in_transaction
            assert in_tx is True
            events = driver.transaction_events
            assert events == ("BEGIN",)
        in_tx = driver.in_transaction
        assert in_tx is False
        events = driver.transaction_events
        assert events == ("BEGIN", "COMMIT")

    async_stub = StubAsyncOracleClient()
    async_stub.queued_pipeline.append(outcomes)
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        assert isinstance(async_driver, AsyncPipelineCapable)
        async with async_driver.pipeline() as apipe:
            assert isinstance(apipe, AsyncOraclePipeline)
            async_in_tx = async_driver.in_transaction
            assert async_in_tx is True
            with pytest.raises(InterfaceError, match="already active"):
                async_driver.pipeline()
            apipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "a"))
            apipe.select("SELECT id, label FROM items WHERE id = :1", (1,))
            ares = await apipe.results()
            assert ares == [1, [{"id": 1, "label": "a"}]]
            async_in_tx = async_driver.in_transaction
            assert async_in_tx is True
            async_events = async_driver.transaction_events
            assert async_events == ("BEGIN",)
        async_in_tx = async_driver.in_transaction
        assert async_in_tx is False
        async_events = async_driver.transaction_events
        assert async_events == ("BEGIN", "COMMIT")


async def test_oracle_pipeline_rolls_back_when_caller_raises_after_results() -> None:
    """Verify raising after pipe.results() or exiting with unexecuted ops rolls back the batch."""
    row_res = _oracle.OracleQueryResult(
        [_oracle.OracleColumn("ID", "NUMBER"), _oracle.OracleColumn("LABEL", "VARCHAR2")],
        [(1, "transient")],
        rowcount=1,
    )
    outcomes = [
        _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
        _oracle.OraclePipelineOutcome("completed", row_res),
    ]

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_pipeline.append(outcomes)
    with SyncOracleDriver(client=sync_stub) as driver:
        with pytest.raises(ValueError, match="hydration failed"), driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "transient"))
            pipe.select("SELECT id, label FROM items WHERE id = :1", (1,))
            assert pipe.results() == [1, [{"id": 1, "label": "transient"}]]
            raise ValueError("hydration failed")
        assert driver.in_transaction is False
        assert driver.transaction_events == ("BEGIN", "ROLLBACK")

        with driver.pipeline() as pipe2:
            pipe2.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (2, "auto_flushed"))
        second_events: tuple[str, ...] = driver.transaction_events
        assert second_events == ("BEGIN", "ROLLBACK", "BEGIN", "COMMIT")
        batch_calls = [c for c in sync_stub.calls if c[0] == "execute_pipeline_batch"]
        assert len(batch_calls) == 2

    async_stub = StubAsyncOracleClient()
    async_stub.queued_pipeline.append(outcomes)
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        with pytest.raises(ValueError, match="hydration failed"):
            async with async_driver.pipeline() as apipe:
                apipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "transient"))
                apipe.select("SELECT id, label FROM items WHERE id = :1", (1,))
                assert await apipe.results() == [1, [{"id": 1, "label": "transient"}]]
                raise ValueError("hydration failed")
        assert async_driver.in_transaction is False
        assert async_driver.transaction_events == ("BEGIN", "ROLLBACK")


async def test_oracle_pipeline_nested_inside_transaction_uses_savepoint_without_release() -> None:
    """Verify nested pipeline inside transaction() uses SAVEPOINT _vtb_pipe_<n> without RELEASE SAVEPOINT."""
    sync_stub = StubSyncOracleClient()
    with SyncOracleDriver(client=sync_stub) as driver:
        with driver.transaction():
            with driver.pipeline() as pipe1:
                pipe1.execute("INSERT INTO items (id, label) VALUES (2, 'inner_ok')")
                assert pipe1.results() == [1]
            in_tx = driver.in_transaction
            assert in_tx is True
            assert list(driver.transaction_events) == ["BEGIN", "SAVEPOINT _vtb_pipe_1"]

            with pytest.raises(RuntimeError, match="inner abort"), driver.pipeline() as pipe2:
                pipe2.execute("INSERT INTO items (id, label) VALUES (3, 'inner_bad')")
                assert pipe2.results() == [1]
                raise RuntimeError("inner abort")
            in_tx = driver.in_transaction
            assert in_tx is True
            assert list(driver.transaction_events) == [
                "BEGIN",
                "SAVEPOINT _vtb_pipe_1",
                "SAVEPOINT _vtb_pipe_2",
                "ROLLBACK TO SAVEPOINT _vtb_pipe_2",
            ]
        in_tx = driver.in_transaction
        assert in_tx is False
        assert list(driver.transaction_events) == [
            "BEGIN",
            "SAVEPOINT _vtb_pipe_1",
            "SAVEPOINT _vtb_pipe_2",
            "ROLLBACK TO SAVEPOINT _vtb_pipe_2",
            "COMMIT",
        ]

    async_stub = StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as async_driver, async_driver.transaction():
        async with async_driver.pipeline() as apipe1:
            apipe1.execute("INSERT INTO items (id, label) VALUES (2, 'inner_ok')")
            assert await apipe1.results() == [1]
        with pytest.raises(RuntimeError, match="inner abort"):
            async with async_driver.pipeline() as apipe2:
                apipe2.execute("INSERT INTO items (id, label) VALUES (3, 'inner_bad')")
                assert await apipe2.results() == [1]
                raise RuntimeError("inner abort")
        assert async_driver.transaction_events == (
            "BEGIN",
            "SAVEPOINT _vtb_pipe_1",
            "SAVEPOINT _vtb_pipe_2",
            "ROLLBACK TO SAVEPOINT _vtb_pipe_2",
        )


async def test_oracle_pipeline_mid_batch_error_marks_subsequent_skipped_and_rolls_back() -> None:
    """Verify mid-batch ORA-00001 failure marks later steps 'skipped', raises IntegrityError, and rolls back."""
    dup_err = IntegrityError("ORA-00001: unique constraint violated")
    dup_err.sqlstate = "23505"
    dup_err.vendor_code = 1
    mid_batch = [
        _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
        _oracle.OraclePipelineOutcome("error", None, dup_err),
        _oracle.OraclePipelineOutcome("skipped", None, None),
    ]

    sync_stub = StubSyncOracleClient()
    sync_stub.queued_pipeline.append(mid_batch)
    with SyncOracleDriver(client=sync_stub) as driver:
        with pytest.raises(IntegrityError) as exc_info, driver.pipeline() as pipe:
            pipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "first"))
            pipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "duplicate"))
            pipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (2, "never_run"))
            pipe.results()
        assert exc_info.value.sqlstate == "23505"
        assert exc_info.value.vendor_code == 1
        assert tuple(o.status for o in driver.last_pipeline_outcomes) == ("completed", "error", "skipped")
        assert driver.transaction_events == ("BEGIN", "ROLLBACK")

    async_stub = StubAsyncOracleClient()
    async_stub.queued_pipeline.append(mid_batch)
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        with pytest.raises(IntegrityError) as aexc_info:
            async with async_driver.pipeline() as apipe:
                apipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "first"))
                apipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (1, "duplicate"))
                apipe.execute("INSERT INTO items (id, label) VALUES (:1, :2)", (2, "never_run"))
                await apipe.results()
        assert aexc_info.value.sqlstate == "23505"
        assert tuple(o.status for o in async_driver.last_pipeline_outcomes) == ("completed", "error", "skipped")
        assert async_driver.transaction_events == ("BEGIN", "ROLLBACK")
