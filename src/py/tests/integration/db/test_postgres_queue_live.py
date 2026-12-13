"""Exercise native PostgreSQL queue statements against a disposable schema."""

import os
from typing import Any, Literal
from uuid import uuid4

import pytest

from tests.unit.db._doubles import settle
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    AsyncPostgresQueueStore,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
    SyncPostgresQueueStore,
)
from vertebra.db.driver.capabilities import QueueEntry

pytestmark = pytest.mark.driver_engine("postgres")


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_lifecycle(request: pytest.FixtureRequest, mode: Literal["sync", "async"]) -> None:
    """Check wire binding, fenced transitions, cleanup and permanent reservations."""
    dsn = os.getenv("VERTEBRA_CONFORMANCE_POSTGRES_DSN")
    if dsn:
        config = PostgreSQLConfig.from_url(dsn)
    elif os.getenv("VERTEBRA_CONFORMANCE_DOCKER") == "1":
        config = request.getfixturevalue("vtb_postgres_config")
    else:
        pytest.skip("Set VERTEBRA_CONFORMANCE_POSTGRES_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")
    schema = f"vtb_queue_{uuid4().hex}"
    driver: Any
    store: Any
    if mode == "sync":
        driver = SyncPostgreSQLDriver(config)
        store = SyncPostgresQueueStore(driver, table_name=f"{schema}.jobs")
    else:
        driver = AsyncPostgreSQLDriver(config)
        store = AsyncPostgresQueueStore(driver, table_name=f"{schema}.jobs")
    try:
        await settle(mode, driver.execute(f"CREATE SCHEMA {schema}"))
        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())
        entry = QueueEntry(job_id="job", queue="io", task_name="work", payload=b"data", headers={"key": "key"})
        assert await settle(mode, store.enqueue(entry)) == "job"
        assert await settle(mode, store.get_entry_by_key("key", queue="io")) == entry
        assert await settle(mode, store.reserve_identity("forever", job_id="job", task_name="work")) is None
        assert await settle(mode, store.reserve_unique_key("short", ttl_seconds=1))
        assert await settle(mode, store.acquire_lease("cron", owner_id="w1", ttl_seconds=60))
        assert not await settle(mode, store.release_lease("cron", owner_id="w2"))
        assert await settle(mode, store.release_lease("cron", owner_id="w1"))
        claimed = await settle(mode, store.claim(["io"], worker_id="w1"))
        assert [job.job_id for job in claimed] == ["job"]
        assert await settle(mode, store.heartbeat(["job"], worker_id="w1", lease_seconds=60)) == 1
        assert not await settle(mode, store.ack("job", attempt=1, worker_id="w2"))
        assert await settle(mode, store.nack("job", attempt=1, error="retry", retry_delay_s=100, worker_id="w1"))
        cutoff = 2**62
        assert await settle(mode, store.promote_scheduled(now_ms=cutoff)) == 1
        claimed_job = await settle(mode, store.claim_job("job", worker_id="w2", expected_attempt=2))
        assert claimed_job.worker_id == "w2"
        assert not await settle(mode, store.ack("job", attempt=1, worker_id="w1"))
        assert await settle(mode, store.ack("job", attempt=2, worker_id="w2"))
        assert await settle(mode, store.cleanup_terminal(before_ms=cutoff, limit=1)) == 1
        assert await settle(mode, store.get_entry("job")) is None
        assert not await settle(mode, store.release_unique_key("short"))
        assert (await settle(mode, store.get_reservation("forever"))).job_id == "job"
    finally:
        try:
            await settle(mode, driver.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        finally:
            await settle(mode, store.close() if mode == "sync" else store.aclose())
