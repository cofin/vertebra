"""Unit tests for Oracle sync and async pipelines and pipeline exit contracts."""

from __future__ import annotations

import importlib
from typing import Literal

import pytest

import vertebra._oracle as _oracle
from tests.unit.db._pipeline_contract import (
    PIPELINE_EXIT_SCENARIOS,
    PipelineExitScenario,
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from tests.unit.db.adapters.oracle._doubles import (
    _StubAsyncOracleClient,
    _StubSyncOracleClient,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    AsyncOraclePipeline,
    SyncOracleDriver,
    SyncOraclePipeline,
)
from vertebra.db.driver import (
    IntegrityError,
    InterfaceError,
    OperationalError,
    QueryCancelledError,
)
from vertebra.db.driver.capabilities import (
    AsyncPipelineCapable,
    SyncPipelineCapable,
)


@pytest.mark.anyio
async def test_sync_and_async_pipeline_delayed_commit_on_clean_exit() -> None:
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

    sync_stub = _StubSyncOracleClient()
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

    async_stub = _StubAsyncOracleClient()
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


@pytest.mark.anyio
async def test_pipeline_rolls_back_when_caller_raises_after_results() -> None:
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

    sync_stub = _StubSyncOracleClient()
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

    async_stub = _StubAsyncOracleClient()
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


@pytest.mark.anyio
async def test_pipeline_nested_inside_transaction_uses_oracle_savepoint_without_release() -> None:
    """Verify nested pipeline inside transaction() uses SAVEPOINT _vtb_pipe_<n> without RELEASE SAVEPOINT."""
    sync_stub = _StubSyncOracleClient()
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

    async_stub = _StubAsyncOracleClient()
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


@pytest.mark.anyio
async def test_pipeline_mid_batch_error_marks_subsequent_skipped_and_rolls_back() -> None:
    """Verify mid-batch ORA-00001 failure marks later steps 'skipped', raises IntegrityError, and rolls back."""
    dup_err = IntegrityError("ORA-00001: unique constraint violated")
    dup_err.sqlstate = "23505"
    dup_err.vendor_code = 1
    mid_batch = [
        _oracle.OraclePipelineOutcome("completed", _oracle.OracleQueryResult([], [], rowcount=1)),
        _oracle.OraclePipelineOutcome("error", None, dup_err),
        _oracle.OraclePipelineOutcome("skipped", None, None),
    ]

    sync_stub = _StubSyncOracleClient()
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

    async_stub = _StubAsyncOracleClient()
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


def _assert_oracle_pipeline_stub_contract(
    driver: SyncOracleDriver | AsyncOracleDriver,
    stub: _StubSyncOracleClient | _StubAsyncOracleClient,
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_oracle_pipeline_exit_contract(
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """Oracle pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="",
        insert="INSERT INTO pipeline_exit (id, label) VALUES (:1, :2)",
        select="",
    )
    if mode == "sync":
        sync_stub = _StubSyncOracleClient()
        with SyncOracleDriver(client=sync_stub) as driver:
            run_sync_pipeline_exit(driver, scenario, sql)
            _assert_oracle_pipeline_stub_contract(driver, sync_stub, scenario)
        return
    async_stub = _StubAsyncOracleClient()
    async with AsyncOracleDriver(client=async_stub) as async_driver:
        await run_async_pipeline_exit(async_driver, scenario, sql)
        _assert_oracle_pipeline_stub_contract(async_driver, async_stub, scenario)


def test_oracledb_crate_ttc_pipeline_capability_probe() -> None:
    """Verify ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED and QueryCancelledError availability."""
    assert _oracle.ORACLESQL_NATIVE_TTC_PIPELINE_SUPPORTED is False
    assert issubclass(QueryCancelledError, OperationalError)


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncOracleDriver", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle._sync"),
        ("SyncOracleDriver", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle._sync"),
        ("SyncOracleDriver", "vertebra.db.adapters.oracle._sync", "vertebra.db.adapters.oracle._sync"),
        ("AsyncOracleDriver", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle._async"),
        ("AsyncOracleDriver", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle._async"),
        ("AsyncOracleDriver", "vertebra.db.adapters.oracle._async", "vertebra.db.adapters.oracle._async"),
        ("SyncOraclePipeline", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.pipeline"),
        ("SyncOraclePipeline", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle.pipeline"),
        ("SyncOraclePipeline", "vertebra.db.adapters.oracle.pipeline", "vertebra.db.adapters.oracle.pipeline"),
        ("AsyncOraclePipeline", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle.pipeline"),
        ("AsyncOraclePipeline", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle.pipeline"),
        ("AsyncOraclePipeline", "vertebra.db.adapters.oracle.pipeline", "vertebra.db.adapters.oracle.pipeline"),
        ("SyncOraclePool", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle._sync"),
        ("SyncOraclePool", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle._sync"),
        ("SyncOraclePool", "vertebra.db.adapters.oracle._sync", "vertebra.db.adapters.oracle._sync"),
        ("AsyncOraclePool", "vertebra.db.adapters.oracle", "vertebra.db.adapters.oracle._async"),
        ("AsyncOraclePool", "vertebra.db.adapters.oracle.driver", "vertebra.db.adapters.oracle._async"),
        ("AsyncOraclePool", "vertebra.db.adapters.oracle._async", "vertebra.db.adapters.oracle._async"),
    ],
)
def test_oracle_driver_and_pipeline_resolution_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify Oracle sync/async driver, pool, and pipeline classes resolve identically across import paths."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)
