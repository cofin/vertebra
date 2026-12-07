"""Unit tests for sync and async ``SyncPostgreSQLDriver.pipeline()`` / ``AsyncPostgreSQLDriver.pipeline()``."""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, Literal

import pytest

from tests.unit.db._doubles import settle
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

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


@pytest.fixture
def anyio_backend() -> str:
    """Restrict async pipeline tests cleanly to asyncio."""
    return "asyncio"


def _seed_accounts_table(cluster: FakePostgresCluster) -> None:
    """Create a sample accounts table for pipeline batch tests."""
    cluster._conn.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT, balance INTEGER)")


_POOL_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": FakeSyncPostgresPool,
    "async": FakeAsyncPostgresPool,
}
_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncPostgreSQLDriver,
    "async": AsyncPostgreSQLDriver,
}
_PIPELINE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncPipelineCapable,
    "async": AsyncPipelineCapable,
}


@contextlib.asynccontextmanager
async def _enter_cm(mode: Literal["sync", "async"], cm: Any) -> AsyncIterator[Any]:
    """Enter a sync or async context manager based strictly on ``mode``."""
    if mode == "async":
        async with cm as value:
            yield value
    else:
        with cm as value:
            yield value


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_pipeline_pooled_and_transactional_scopes(mode: Literal["sync", "async"]) -> None:
    """Sync and async pipelines use one pooled lease when idle and reuse the pinned tx connection when active."""
    cluster = FakePostgresCluster()
    _seed_accounts_table(cluster)
    pool = _POOL_CLASSES[mode](cluster, max_size=1)
    drv = _DRIVER_CLASSES[mode](PostgreSQLConfig(), pool=pool)
    assert isinstance(drv, _PIPELINE_PROTOCOLS[mode])

    pipe = drv.pipeline()
    assert pool.acquire_calls == 0
    assert len(pool.active) == 0
    async with _enter_cm(mode, pipe) as active:
        active.execute("INSERT INTO accounts (id, owner, balance) VALUES (%s, %s, %s)", (1, "ada", 100))
        active.execute(
            "INSERT INTO accounts (id, owner, balance) VALUES (%(id)s, %(owner)s, %(bal)s)",
            {"id": 2, "owner": "bob", "bal": 250},
        )
        active.select("SELECT id, owner, balance FROM accounts ORDER BY id")
        results = await settle(mode, active.results())

    assert results == [1, 1, [{"id": 1, "owner": "ada", "balance": 100}, {"id": 2, "owner": "bob", "balance": 250}]]
    assert pool.acquire_calls == 1
    assert len(pool.active) == 0
    assert len(pool.idle) == 1

    async with _enter_cm(mode, drv.transaction()):
        assert pool.acquire_calls == 2
        assert len(pool.active) == 1
        await settle(mode, drv.execute("UPDATE accounts SET balance = balance + 50 WHERE id = $1", (1,)))
        with pytest.raises(RuntimeError):
            async with _enter_cm(mode, drv.pipeline()) as tx_pipe:
                tx_pipe.execute("UPDATE accounts SET balance = balance + 500 WHERE id = $1", (1,))
                await settle(mode, tx_pipe.results())
                raise RuntimeError("abort inner pipeline savepoint")
        async with _enter_cm(mode, drv.pipeline()) as tx_pipe_ok:
            tx_pipe_ok.select("SELECT balance FROM accounts WHERE id = $1", (1,))
            ok_results = await settle(mode, tx_pipe_ok.results())
        assert ok_results == [[{"balance": 150}]]
        assert pool.acquire_calls == 2

    assert len(pool.active) == 0
    await settle(mode, drv.close())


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


async def _run_postgres_single_sync_scenario(
    mode: Literal["sync", "async"],
    driver: Any,
    scenario: Literal[
        "tail_flush_single_sync_reject",
        "exception_discard_single_sync",
        "caller_tx_exception_single_sync",
    ],
    sql: PipelineSql,
) -> None:
    """Run single-Sync PostgreSQL pipeline exit scenarios that forbid post-results enqueue."""
    await settle(mode, driver.execute(sql.create))
    if scenario == "tail_flush_single_sync_reject":
        with pytest.raises(InterfaceError, match="Cannot enqueue pipeline operations after results"):
            async with _enter_cm(mode, driver.pipeline()) as pipe:
                pipe.execute(sql.insert, (1, "first"))
                assert await settle(mode, pipe.results()) == [1]
                pipe.execute(sql.insert, (2, "tail"))
        assert driver.in_transaction is False
        assert await settle(mode, driver.select(sql.select)) == []
        return

    if scenario == "exception_discard_single_sync":
        with pytest.raises(RuntimeError, match="abort"):
            async with _enter_cm(mode, driver.pipeline()) as pipe:
                pipe.execute(sql.insert, (1, "discarded"))
                raise RuntimeError("abort")
        assert driver.in_transaction is False
        assert await settle(mode, driver.select(sql.select)) == []
        with pytest.raises(RuntimeError, match="abort_after_flush"):
            async with _enter_cm(mode, driver.pipeline()) as pipe:
                pipe.execute(sql.insert, (2, "flushed_then_aborted"))
                assert await settle(mode, pipe.results()) == [1]
                raise RuntimeError("abort_after_flush")
        assert driver.in_transaction is False
        assert await settle(mode, driver.select(sql.select)) == []
        return

    await settle(mode, driver.begin())
    await settle(mode, driver.execute(sql.insert, (1, "outer_kept")))
    with pytest.raises(RuntimeError, match="abort_inner"):
        async with _enter_cm(mode, driver.pipeline()) as pipe:
            pipe.execute(sql.insert, (2, "inner_discarded"))
            raise RuntimeError("abort_inner")
    assert driver.in_transaction is True
    with pytest.raises(RuntimeError, match="abort_inner_flushed"):
        async with _enter_cm(mode, driver.pipeline()) as pipe:
            pipe.execute(sql.insert, (3, "inner_flushed"))
            assert await settle(mode, pipe.results()) == [1]
            raise RuntimeError("abort_inner_flushed")
    assert driver.in_transaction is True
    await settle(mode, driver.commit())
    assert driver.in_transaction is False
    assert await settle(mode, driver.select(sql.select)) == [{"id": 1, "label": "outer_kept"}]


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("scenario", _POSTGRES_PIPELINE_EXIT_SCENARIOS)
async def test_postgres_pipeline_exit_contract(
    mode: Literal["sync", "async"],
    scenario: PostgresPipelineExitScenario,
) -> None:
    """PostgreSQL pipelines honor flush, commit, discard, single-Sync, and caller transaction ownership."""
    cluster = FakePostgresCluster()
    pool = _POOL_CLASSES[mode](cluster, max_size=1)
    driver = _DRIVER_CLASSES[mode](PostgreSQLConfig(), pool=pool)
    try:
        if scenario in ("auto_flush", "caller_tx_rollback"):
            if mode == "sync":
                run_sync_pipeline_exit(driver, scenario, _POSTGRES_PIPELINE_SQL)
            else:
                await run_async_pipeline_exit(driver, scenario, _POSTGRES_PIPELINE_SQL)
        else:
            await _run_postgres_single_sync_scenario(mode, driver, scenario, _POSTGRES_PIPELINE_SQL)
    finally:
        assert len(pool.active) == 0
        await settle(mode, driver.close())
