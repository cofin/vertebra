"""Unit tests for sync and async ``SyncPostgreSQLDriver.pipeline()`` / ``AsyncPostgreSQLDriver.pipeline()``."""

from __future__ import annotations

from typing import Literal

import pytest

from tests.unit.db._pipeline_contract import (
    PipelineSql,
    run_async_pipeline_exit,
    run_sync_pipeline_exit,
)
from tests.unit.db.postgres_ports import (
    FakeAsyncPostgresPool,
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from vertebra._vertebra import InterfaceError
from vertebra.db.adapters.postgres._async import AsyncPostgreSQLDriver
from vertebra.db.adapters.postgres._sync import SyncPostgreSQLDriver
from vertebra.db.adapters.postgres.config import PostgreSQLConfig
from vertebra.db.driver.capabilities import AsyncPipelineCapable, SyncPipelineCapable


@pytest.fixture
def anyio_backend() -> str:
    """Restrict async pipeline tests cleanly to asyncio."""
    return "asyncio"


def _seed_accounts_table(cluster: FakePostgresCluster) -> None:
    """Create a sample accounts table for pipeline batch tests."""
    cluster._conn.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER)")


def test_sync_pipeline_pooled_and_transactional_scopes() -> None:
    """Sync pipeline uses one pooled lease when idle and reuses the pinned tx connection when active."""
    cluster = FakePostgresCluster()
    _seed_accounts_table(cluster)
    pool = FakeSyncPostgresPool(cluster, max_size=1)
    drv = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    assert isinstance(drv, SyncPipelineCapable)

    pipe = drv.pipeline()
    assert len(pool.active) == 0
    with pipe as active:
        active.execute("INSERT INTO accounts (id, owner, balance) VALUES (%s, %s, %s)", (1, "ada", 100))
        active.execute(
            "INSERT INTO accounts (id, owner, balance) VALUES (%(id)s, %(owner)s, %(bal)s)",
            {"id": 2, "owner": "bob", "bal": 250},
        )
        active.select("SELECT id, owner, balance FROM accounts ORDER BY id")
        results = active.results()

    assert results == [1, 1, [{"id": 1, "owner": "ada", "balance": 100}, {"id": 2, "owner": "bob", "balance": 250}]]
    assert len(pool.active) == 0
    assert len(pool.idle) == 1

    with drv.transaction():
        assert len(pool.active) == 1
        drv.execute("UPDATE accounts SET balance = balance + 50 WHERE id = $1", (1,))
        with pytest.raises(RuntimeError), drv.pipeline() as tx_pipe:
            tx_pipe.execute("UPDATE accounts SET balance = balance + 500 WHERE id = $1", (1,))
            tx_pipe.results()
            raise RuntimeError("abort inner pipeline savepoint")
        with drv.pipeline() as tx_pipe_ok:
            tx_pipe_ok.select("SELECT balance FROM accounts WHERE id = $1", (1,))
            ok_results = tx_pipe_ok.results()
        assert ok_results == [[{"balance": 150}]]

    assert len(pool.active) == 0
    drv.close()


@pytest.mark.anyio
async def test_async_pipeline_pooled_and_transactional_scopes() -> None:
    """Async pipeline binds natively over a single lease or the active pinned transaction."""
    cluster = FakePostgresCluster()
    _seed_accounts_table(cluster)
    pool = FakeAsyncPostgresPool(cluster, max_size=1)
    drv = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=pool)
    assert isinstance(drv, AsyncPipelineCapable)

    pipe = drv.pipeline()
    assert pool.acquire_calls == 0
    async with pipe as active:
        active.execute("INSERT INTO accounts (id, owner, balance) VALUES ($1, $2, $3)", (1, "ada", 100))
        active.select("SELECT id, owner, balance FROM accounts WHERE id = $1", (1,))
        results = await active.results()

    assert results == [1, [{"id": 1, "owner": "ada", "balance": 100}]]
    assert pool.acquire_calls == 1
    assert len(pool.active) == 0
    assert len(pool.idle) == 1

    async with drv.transaction():
        assert pool.acquire_calls == 2
        with pytest.raises(RuntimeError):
            async with drv.pipeline() as inner:
                inner.execute("UPDATE accounts SET balance = 999 WHERE id = $1", (1,))
                await inner.results()
                raise RuntimeError("rollback savepoint only")
        async with drv.pipeline() as verify_pipe:
            verify_pipe.select("SELECT balance FROM accounts WHERE id = $1", (1,))
            verified = await verify_pipe.results()
        assert verified == [[{"balance": 100}]]
        assert pool.acquire_calls == 2

    assert len(pool.active) == 0
    await drv.close()


type PostgresPipelineExitScenario = Literal[
    "auto_flush",
    "tail_flush_single_sync_reject",
    "caller_tx_rollback",
    "exception_discard_single_sync",
    "caller_tx_exception_single_sync",
]

_POSTGRES_PIPELINE_EXIT_SCENARIOS: tuple[PostgresPipelineExitScenario, ...] = (
    "auto_flush",
    "tail_flush_single_sync_reject",
    "caller_tx_rollback",
    "exception_discard_single_sync",
    "caller_tx_exception_single_sync",
)

_POSTGRES_PIPELINE_SQL = PipelineSql(
    create="CREATE TABLE pipeline_exit (id INTEGER PRIMARY KEY, label TEXT)",
    insert="INSERT INTO pipeline_exit (id, label) VALUES ($1, $2)",
    select="SELECT id, label FROM pipeline_exit ORDER BY id",
)


def _run_sync_postgres_single_sync_scenario(
    driver: SyncPostgreSQLDriver,
    scenario: Literal[
        "tail_flush_single_sync_reject",
        "exception_discard_single_sync",
        "caller_tx_exception_single_sync",
    ],
    sql: PipelineSql,
) -> None:
    """Run single-Sync PostgreSQL pipeline exit scenarios that forbid post-results enqueue."""
    driver.execute(sql.create)
    if scenario == "tail_flush_single_sync_reject":
        with (
            pytest.raises(InterfaceError, match="Cannot enqueue pipeline operations after results"),
            driver.pipeline() as pipe,
        ):
            pipe.execute(sql.insert, (1, "first"))
            assert pipe.results() == [1]
            pipe.execute(sql.insert, (2, "tail"))
        assert driver.in_transaction is False
        assert driver.select(sql.select) == []
        return

    if scenario == "exception_discard_single_sync":
        with pytest.raises(RuntimeError, match="abort"), driver.pipeline() as pipe:
            pipe.execute(sql.insert, (1, "discarded"))
            raise RuntimeError("abort")
        assert driver.in_transaction is False
        assert driver.select(sql.select) == []
        with pytest.raises(RuntimeError, match="abort_after_flush"), driver.pipeline() as pipe:
            pipe.execute(sql.insert, (2, "flushed_then_aborted"))
            assert pipe.results() == [1]
            raise RuntimeError("abort_after_flush")
        assert driver.in_transaction is False
        assert driver.select(sql.select) == []
        return

    driver.begin()
    driver.execute(sql.insert, (1, "outer_kept"))
    with pytest.raises(RuntimeError, match="abort_inner"), driver.pipeline() as pipe:
        pipe.execute(sql.insert, (2, "inner_discarded"))
        raise RuntimeError("abort_inner")
    assert driver.in_transaction is True
    with pytest.raises(RuntimeError, match="abort_inner_flushed"), driver.pipeline() as pipe:
        pipe.execute(sql.insert, (3, "inner_flushed"))
        assert pipe.results() == [1]
        raise RuntimeError("abort_inner_flushed")
    assert driver.in_transaction is True
    driver.commit()
    assert driver.in_transaction is False
    assert driver.select(sql.select) == [{"id": 1, "label": "outer_kept"}]


async def _run_async_postgres_single_sync_scenario(
    driver: AsyncPostgreSQLDriver,
    scenario: Literal[
        "tail_flush_single_sync_reject",
        "exception_discard_single_sync",
        "caller_tx_exception_single_sync",
    ],
    sql: PipelineSql,
) -> None:
    """Run async single-Sync PostgreSQL pipeline exit scenarios that forbid post-results enqueue."""
    await driver.execute(sql.create)
    if scenario == "tail_flush_single_sync_reject":
        with pytest.raises(InterfaceError, match="Cannot enqueue pipeline operations after results"):
            async with driver.pipeline() as pipe:
                pipe.execute(sql.insert, (1, "first"))
                assert await pipe.results() == [1]
                pipe.execute(sql.insert, (2, "tail"))
        assert driver.in_transaction is False
        assert await driver.select(sql.select) == []
        return

    if scenario == "exception_discard_single_sync":
        with pytest.raises(RuntimeError, match="abort"):
            async with driver.pipeline() as pipe:
                pipe.execute(sql.insert, (1, "discarded"))
                raise RuntimeError("abort")
        assert driver.in_transaction is False
        assert await driver.select(sql.select) == []
        with pytest.raises(RuntimeError, match="abort_after_flush"):
            async with driver.pipeline() as pipe:
                pipe.execute(sql.insert, (2, "flushed_then_aborted"))
                assert await pipe.results() == [1]
                raise RuntimeError("abort_after_flush")
        assert driver.in_transaction is False
        assert await driver.select(sql.select) == []
        return

    await driver.begin()
    await driver.execute(sql.insert, (1, "outer_kept"))
    with pytest.raises(RuntimeError, match="abort_inner"):
        async with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (2, "inner_discarded"))
            raise RuntimeError("abort_inner")
    assert driver.in_transaction is True
    with pytest.raises(RuntimeError, match="abort_inner_flushed"):
        async with driver.pipeline() as pipe:
            pipe.execute(sql.insert, (3, "inner_flushed"))
            assert await pipe.results() == [1]
            raise RuntimeError("abort_inner_flushed")
    assert driver.in_transaction is True
    await driver.commit()
    assert driver.in_transaction is False
    assert await driver.select(sql.select) == [{"id": 1, "label": "outer_kept"}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", _POSTGRES_PIPELINE_EXIT_SCENARIOS)
async def test_postgres_pipeline_exit_contract(
    mode: Literal["sync", "async"],
    scenario: PostgresPipelineExitScenario,
) -> None:
    """PostgreSQL pipelines honor flush, commit, discard, single-Sync, and caller transaction ownership."""
    cluster = FakePostgresCluster()
    if mode == "sync":
        sync_pool = FakeSyncPostgresPool(cluster, max_size=1)
        sync_driver = SyncPostgreSQLDriver(PostgreSQLConfig(), pool=sync_pool)
        try:
            if scenario == "auto_flush" or scenario == "caller_tx_rollback":
                run_sync_pipeline_exit(sync_driver, scenario, _POSTGRES_PIPELINE_SQL)
            else:
                _run_sync_postgres_single_sync_scenario(sync_driver, scenario, _POSTGRES_PIPELINE_SQL)
        finally:
            assert len(sync_pool.active) == 0
            sync_driver.close()
        return

    async_pool = FakeAsyncPostgresPool(cluster, max_size=1)
    async_driver = AsyncPostgreSQLDriver(PostgreSQLConfig(), pool=async_pool)
    try:
        if scenario == "auto_flush" or scenario == "caller_tx_rollback":
            await run_async_pipeline_exit(async_driver, scenario, _POSTGRES_PIPELINE_SQL)
        else:
            await _run_async_postgres_single_sync_scenario(async_driver, scenario, _POSTGRES_PIPELINE_SQL)
    finally:
        assert len(async_pool.active) == 0
        await async_driver.close()
