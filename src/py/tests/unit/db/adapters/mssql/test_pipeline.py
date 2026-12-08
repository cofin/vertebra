"""Unit tests for MSSQL sync and async pipelines and exit contracts."""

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
from tests.unit.db.adapters.mssql._doubles import _LoopbackTdsServer
from vertebra._vertebra import (
    IntegrityError,
)
from vertebra.db import (
    AsyncPipeline,
    AsyncPipelineCapable,
    SyncPipeline,
    SyncPipelineCapable,
)
from vertebra.db.adapters.mssql import (
    AsyncMSSQLDriver,
    AsyncMSSQLPipeline,
    SyncMSSQLDriver,
    SyncMSSQLPipeline,
)


def test_sync_mssql_pipeline_commit_rollback_and_savepoint_nesting() -> None:
    """Verify `SyncMSSQLPipeline` delayed commit, rollback on error/unflushed queue, and nested savepoints."""
    server = _LoopbackTdsServer()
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


@pytest.mark.anyio
async def test_async_mssql_pipeline_commit_rollback_and_savepoint_nesting() -> None:
    """Verify `AsyncMSSQLPipeline` delayed commit, rollback on error/unflushed queue, and nested savepoints."""
    server = _LoopbackTdsServer()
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


@pytest.mark.parametrize(
    ("symbol_name", "target_module", "expected_module"),
    [
        ("SyncMSSQLDriver", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql._sync"),
        ("SyncMSSQLDriver", "vertebra.db.adapters.mssql.driver", "vertebra.db.adapters.mssql._sync"),
        ("SyncMSSQLDriver", "vertebra.db.adapters.mssql._sync", "vertebra.db.adapters.mssql._sync"),
        ("AsyncMSSQLDriver", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql._async"),
        ("AsyncMSSQLDriver", "vertebra.db.adapters.mssql.driver", "vertebra.db.adapters.mssql._async"),
        ("AsyncMSSQLDriver", "vertebra.db.adapters.mssql._async", "vertebra.db.adapters.mssql._async"),
        ("SyncMSSQLPipeline", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.pipeline"),
        ("SyncMSSQLPipeline", "vertebra.db.adapters.mssql.pipeline", "vertebra.db.adapters.mssql.pipeline"),
        ("AsyncMSSQLPipeline", "vertebra.db.adapters.mssql", "vertebra.db.adapters.mssql.pipeline"),
        ("AsyncMSSQLPipeline", "vertebra.db.adapters.mssql.pipeline", "vertebra.db.adapters.mssql.pipeline"),
    ],
)
def test_mssql_driver_and_pipeline_resolution_identity(
    symbol_name: str,
    target_module: str,
    expected_module: str,
) -> None:
    """Verify SQL Server sync/async driver and pipeline classes resolve identically across import paths."""
    mod = importlib.import_module(target_module)
    exp_mod = importlib.import_module(expected_module)
    assert getattr(mod, symbol_name) is getattr(exp_mod, symbol_name)


def _assert_mssql_pipeline_wire_contract(server: _LoopbackTdsServer, scenario: PipelineExitScenario) -> None:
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


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", PIPELINE_EXIT_SCENARIOS)
async def test_mssql_pipeline_exit_contract(
    mode: Literal["sync", "async"],
    scenario: PipelineExitScenario,
) -> None:
    """MSSQL pipelines honor flush, commit, discard, and caller transaction ownership."""
    sql = PipelineSql(
        create="",
        insert="INSERT INTO pipeline_exit (id, label) VALUES (?, ?)",
        select="",
    )
    server = _LoopbackTdsServer()
    try:
        if mode == "sync":
            driver = SyncMSSQLDriver(server.dsn)
            try:
                run_sync_pipeline_exit(driver, scenario, sql)
            finally:
                driver.close()
        else:
            async_driver = AsyncMSSQLDriver(server.dsn)
            try:
                await run_async_pipeline_exit(async_driver, scenario, sql)
            finally:
                await async_driver.close()
        _assert_mssql_pipeline_wire_contract(server, scenario)
    finally:
        server.close()
