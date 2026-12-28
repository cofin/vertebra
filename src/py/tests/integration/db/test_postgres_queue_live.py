"""Exercise native PostgreSQL queue statements against a disposable schema."""

import os
from typing import Any, Literal
from uuid import uuid4

import pytest

from tests._support import settle
from vertebra.db.adapters.postgres import (
    AsyncPostgreSQLDriver,
    AsyncPostgresQueueStore,
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
    SyncPostgresQueueStore,
)
from vertebra.db.driver.capabilities import QueueEntry

pytestmark = pytest.mark.driver_engine("postgres")


@pytest.fixture
def queue_config(request: pytest.FixtureRequest) -> PostgreSQLConfig:
    dsn = os.getenv("VERTEBRA_CONFORMANCE_POSTGRES_DSN")
    if dsn:
        return PostgreSQLConfig.from_url(dsn)
    if os.getenv("VERTEBRA_CONFORMANCE_DOCKER") == "1":
        version = os.getenv("VERTEBRA_CONFORMANCE_POSTGRES_VERSION", "").strip()
        fixture = (
            f"vtb_postgres_{version}_config"
            if version in {"14", "15", "16", "17", "18", "19"}
            else "vtb_postgres_config"
        )
        config: PostgreSQLConfig = request.getfixturevalue(fixture)
        return config
    pytest.skip("Set VERTEBRA_CONFORMANCE_POSTGRES_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_postgres_queue_lifecycle(queue_config: PostgreSQLConfig, mode: Literal["sync", "async"]) -> None:
    """Check wire binding, fenced transitions, cleanup and permanent reservations."""
    schema = f"vtb_queue_{uuid4().hex}"
    driver: Any
    store: Any
    if mode == "sync":
        driver = SyncPostgreSQLDriver(queue_config)
        store = SyncPostgresQueueStore(driver, table_name=f"{schema}.jobs")
    else:
        driver = AsyncPostgreSQLDriver(queue_config)
        store = AsyncPostgresQueueStore(driver, table_name=f"{schema}.jobs")
    try:
        await settle(mode, driver.execute(f"CREATE SCHEMA {schema}"))
        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())
        entry = QueueEntry(job_id="job", queue="io", task_name="work", payload=b"data", headers={"key": "key"})
        assert await settle(mode, store.enqueue(entry)) == "job"
        assert await settle(mode, store.get_entry_by_key("key", queue="io")) == entry
        assert await settle(mode, store.replace_payload("job", attempt=1, expected=b"wrong", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("job", attempt=1, expected=b"data", payload=b"v2")) is True
        assert (await settle(mode, store.get_entry("job"))).payload == b"v2"
        stats = await settle(mode, store.get_statistics("io"))
        assert stats["ready"] == 1 and stats["total"] == 1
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


def test_bounded_maintenance_skips_locked_jobs(queue_config: PostgreSQLConfig) -> None:
    """Expire and prune the next eligible job while another worker holds the first."""
    schema = f"vtb_queue_{uuid4().hex}"
    cutoff = 2**62
    with SyncPostgreSQLDriver(queue_config) as worker, SyncPostgreSQLDriver(queue_config) as maintenance:
        jobs = SyncPostgresQueueStore(worker, table_name=f"{schema}.jobs")
        sweep = SyncPostgresQueueStore(maintenance, table_name=jobs.table_name)
        worker.execute(f"CREATE SCHEMA {schema}")
        try:
            jobs.ensure_schema()
            for job_id, deadline in (("held", cutoff - 1), ("next", cutoff)):
                jobs.enqueue(
                    QueueEntry(job_id=job_id, queue="io", task_name="work", payload=b"", expires_at_ms=deadline)
                )
            assert jobs.claim_job("held", worker_id="w") is not None
            with maintenance.transaction():
                maintenance.execute("SET LOCAL lock_timeout = '500ms'")
                with worker.transaction():
                    assert jobs.ack("held", attempt=1, worker_id="w")
                    assert sweep.expire_overdue(now_ms=cutoff, limit=1) == 1
                assert sweep.get_entry_status("held") == "completed"
                assert sweep.get_entry_status("next") == "expired"
                with worker.transaction():
                    assert jobs.cleanup_terminal(before_ms=cutoff + 1, limit=1) == 1
                    assert sweep.cleanup_terminal(before_ms=cutoff + 1, limit=1) == 1
            assert jobs.get_entry("held") is None
            assert jobs.get_entry("next") is None
        finally:
            worker.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
