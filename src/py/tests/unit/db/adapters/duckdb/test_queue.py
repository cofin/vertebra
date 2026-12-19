"""End-to-end unit tests for synchronous and asynchronous DuckDB SQL queue stores."""

import time
from pathlib import Path
from typing import Any, Literal

import pytest

from tests.unit.db._doubles import settle
from vertebra._vertebra import SerializationFailure
from vertebra.db.adapters.duckdb import (
    AsyncDuckDBDriver,
    AsyncDuckDBQueueStore,
    DuckDBConfig,
    SyncDuckDBDriver,
    SyncDuckDBQueueStore,
)
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)


def _open_store(
    mode: Literal["sync", "async"],
    target: Literal["memory", "file"],
    tmp_path: Path,
    *,
    table_name: str = "vertebra_queue_jobs",
) -> tuple[Any, Any]:
    """Create a real DuckDB driver and queue store for the requested mode and storage target."""
    db_path = ":memory:" if target == "memory" else str(tmp_path / f"queue_{mode}.duckdb")
    config = DuckDBConfig(database=db_path)
    if mode == "sync":
        driver = SyncDuckDBDriver(config)
        return driver, SyncDuckDBQueueStore(driver, table_name=table_name)
    async_driver = AsyncDuckDBDriver(config)
    return async_driver, AsyncDuckDBQueueStore(async_driver, table_name=table_name)


async def _close_store(mode: Literal["sync", "async"], store: Any) -> None:
    """Close a sync or async queue store cleanly."""
    if mode == "sync":
        store.close()
    else:
        await store.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("target", ["memory", "file"])
async def test_duckdb_queue_store_core_lifecycle(
    mode: Literal["sync", "async"],
    target: Literal["memory", "file"],
    tmp_path: Path,
) -> None:
    """Verify schema idempotency, enqueue, claim, ack, nack, release, promote_scheduled, and metadata."""
    _, store = _open_store(mode, target, tmp_path)
    try:
        protocol_cls: Any = {"sync": SyncQueueStore, "async": AsyncQueueStore}[mode]
        release_cls: Any = {"sync": SyncQueueReleaseCapable, "async": AsyncQueueReleaseCapable}[mode]
        cancel_cls: Any = {"sync": SyncQueueCancelRequestCapable, "async": AsyncQueueCancelRequestCapable}[mode]
        assert isinstance(store, protocol_cls)
        assert isinstance(store, release_cls)
        assert isinstance(store, cancel_cls)

        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())

        assert await settle(mode, store.claim([], worker_id="w1")) == []
        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.claim(["default"], limit=0, worker_id="w1"))

        low = QueueEntry(
            job_id="job-low",
            queue="default",
            task_name="tasks.low",
            payload=b'{"kind": "low"}',
            priority=1,
            headers={"key": "idem-low"},
            metadata={"tenant": "acme", "nested": {"step": 1}},
        )
        high = QueueEntry(
            job_id="job-high",
            queue="default",
            task_name="tasks.high",
            payload=b'{"kind": "high"}',
            priority=10,
            max_attempts=2,
            headers={"idempotency_key": "idem-high"},
            metadata={"tenant": "globex", "tags": ["urgent"]},
        )
        assert await settle(mode, store.enqueue_many([low, high])) == ["job-low", "job-high"]

        by_key = await settle(mode, store.get_entry_by_key("idem-high", queue="default"))
        assert by_key is not None
        assert by_key.job_id == "job-high"
        assert by_key.metadata == {"tenant": "globex", "tags": ["urgent"]}

        claimed = await settle(mode, store.claim(["default"], limit=1, worker_id="worker-a", lease_seconds=30.0))
        assert len(claimed) == 1
        assert claimed[0].job_id == "job-high"
        assert claimed[0].worker_id == "worker-a"
        assert claimed[0].attempt == 1
        assert claimed[0].metadata == {"tenant": "globex", "tags": ["urgent"]}

        assert await settle(mode, store.release("job-high", attempt=1, worker_id="worker-a")) is True
        released_entry = await settle(mode, store.get_entry("job-high"))
        assert released_entry is not None
        assert released_entry.attempt == 1
        assert released_entry.worker_id is None

        reclaimed = await settle(mode, store.claim_job("job-high", worker_id="worker-b", expected_attempt=1))
        assert reclaimed is not None
        assert reclaimed.worker_id == "worker-b"
        assert reclaimed.attempt == 1

        assert (
            await settle(
                mode,
                store.claim_job("job-low", worker_id="worker-b", expected_attempt=99),
            )
            is None
        )

        assert (
            await settle(
                mode,
                store.nack("job-high", attempt=1, error="transient", retry_delay_s=0.0, worker_id="worker-b"),
            )
            is True
        )
        assert await settle(mode, store.promote_scheduled(limit=10, now_ms=int(time.time() * 1000) + 1000)) >= 1

        attempt_two = await settle(mode, store.claim_job("job-high", worker_id="worker-b", expected_attempt=2))
        assert attempt_two is not None
        assert attempt_two.attempt == 2
        assert (
            await settle(
                mode,
                store.nack("job-high", attempt=2, error="fatal", retry_delay_s=None, worker_id="worker-b"),
            )
            is True
        )
        assert await settle(mode, store.get_entry_status("job-high")) == "dead_letter"

        dead = await settle(mode, store.pop_dead_letter("job-high"))
        assert dead is not None
        assert dead.job_id == "job-high"
        assert dead.error == "fatal"
        assert await settle(mode, store.get_entry("job-high")) is None

        claimed_low = await settle(mode, store.claim(["default"], limit=1, worker_id="worker-c"))
        assert [item.job_id for item in claimed_low] == ["job-low"]
        assert await settle(mode, store.ack("job-low", attempt=1, worker_id="wrong-worker")) is False
        assert await settle(mode, store.ack("job-low", attempt=1, worker_id="worker-c")) is True
        assert await settle(mode, store.get_entry_status("job-low")) == "completed"

        future_ms = int(time.time() * 1000) + 60_000
        scheduled_entry = QueueEntry(
            job_id="job-sched",
            queue="default",
            task_name="tasks.later",
            payload=b"{}",
            scheduled_at_ms=future_ms,
        )
        await settle(mode, store.enqueue(scheduled_entry))
        delay = await settle(mode, store.next_due_delay(["default"]))
        assert delay is not None and delay > 0.0
        assert await settle(mode, store.claim(["default"], limit=5, worker_id="worker-c")) == []

        promoted = await settle(mode, store.promote_scheduled(limit=10, now_ms=future_ms + 1))
        assert promoted == 1
        due = await settle(mode, store.claim(["default"], limit=5, worker_id="worker-c"))
        assert [item.job_id for item in due] == ["job-sched"]
        assert await settle(mode, store.ack("job-sched", attempt=1, worker_id="worker-c")) is True

        listed = await settle(mode, store.list_entries("default", status="completed", limit=10))
        assert {item.job_id for item in listed} == {"job-low", "job-sched"}
        pruned = await settle(mode, store.cleanup_terminal(before_ms=int(time.time() * 1000) + 5000, limit=10))
        assert pruned == 2
    finally:
        await _close_store(mode, store)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("target", ["memory", "file"])
async def test_duckdb_queue_store_cancel_renew_lease_and_identity(
    mode: Literal["sync", "async"],
    target: Literal["memory", "file"],
    tmp_path: Path,
) -> None:
    """Verify request_cancel, renew_claims, acquire_lease, reserve_identity, and maintenance paths."""
    driver, store = _open_store(mode, target, tmp_path, table_name="custom_queue_jobs")
    try:
        await settle(mode, store.ensure_schema())

        await settle(
            mode,
            store.enqueue(QueueEntry(job_id="c1", queue="work", task_name="tasks.run", payload=b"1")),
        )
        await settle(
            mode,
            store.enqueue(QueueEntry(job_id="c2", queue="work", task_name="tasks.run", payload=b"2")),
        )
        claimed = await settle(mode, store.claim(["work"], limit=2, worker_id="w-main", lease_seconds=30.0))
        assert {item.job_id for item in claimed} == {"c1", "c2"}

        assert await settle(mode, store.request_cancel("c1")) is True
        assert await settle(mode, store.request_cancel("missing-job")) is False

        renewal = await settle(
            mode, store.renew_claims(["c1", "c2", "missing"], worker_id="w-main", lease_seconds=45.0)
        )
        assert renewal == QueueHeartbeatResult(
            touched_job_ids=frozenset({"c1", "c2"}),
            missed_job_ids=frozenset({"missing"}),
            cancel_requested_job_ids=frozenset({"c1"}),
        )

        assert await settle(mode, store.heartbeat(["c2"], worker_id="w-main", lease_seconds=60.0)) == 1
        assert await settle(mode, store.touch_heartbeats(["c2"], heartbeat_at_ms=123456)) == 1
        assert await settle(mode, store.null_heartbeats(["c2"])) == 1
        assert await settle(mode, store.assign_worker("c2", worker_id="w-handoff", attempt=1)) is True
        assert await settle(mode, store.interrupt_task("c2", error="stopped")) is True
        assert await settle(mode, store.get_entry_status("c2")) == "cancelled"

        assert await settle(mode, store.release("c1", attempt=1, worker_id="w-main")) is True
        reclaimed_c1 = await settle(mode, store.claim_job("c1", worker_id="w-next"))
        assert reclaimed_c1 is not None
        after_reclaim = await settle(
            mode,
            store.renew_claims(["c1"], worker_id="w-next", lease_seconds=30.0),
        )
        assert after_reclaim.cancel_requested_job_ids == frozenset()

        now_ms = int(time.time() * 1000)
        await settle(
            mode,
            driver.execute(
                "UPDATE custom_queue_jobs SET lease_until_ms = ? WHERE job_id = ?",
                (now_ms - 5000, "c1"),
            ),
        )
        assert await settle(mode, store.reap_stale()) == 1
        reaped = await settle(mode, store.get_entry("c1"))
        assert reaped is not None
        assert reaped.attempt == 2
        assert reaped.worker_id is None

        await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="exp-1",
                    queue="work",
                    task_name="tasks.exp",
                    payload=b"x",
                    expires_at_ms=now_ms - 10,
                )
            ),
        )
        assert await settle(mode, store.expire_overdue(now_ms=now_ms, limit=5)) == 1
        assert await settle(mode, store.get_entry_status("exp-1")) == "expired"
        assert await settle(mode, store.cancel("c1")) is True
        assert await settle(mode, store.get_entry_status("c1")) == "cancelled"

        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-2", ttl_seconds=60.0)) is False
        assert await settle(mode, store.release_lease("cron:digest", owner_id="node-2")) is False
        assert await settle(mode, store.release_lease("cron:digest", owner_id="node-1")) is True
        assert await settle(mode, store.acquire_lease("cron:digest", owner_id="node-2", ttl_seconds=60.0)) is True

        assert (
            await settle(
                mode,
                store.reserve_identity("order:42", job_id="j-42", task_name="tasks.order", ttl_seconds=60.0),
            )
            is None
        )
        existing = await settle(
            mode,
            store.reserve_identity("order:42", job_id="j-43", task_name="tasks.order", ttl_seconds=60.0),
        )
        assert isinstance(existing, QueueReservation)
        assert existing.key == "order:42"
        assert existing.job_id == "j-42"
        assert existing.task_name == "tasks.order"

        assert await settle(mode, store.reset_identity("order:42", expected_job_id="wrong")) is False
        assert await settle(mode, store.reset_identity("order:42", expected_job_id="j-42")) is True
        assert await settle(mode, store.get_reservation("order:42")) is None

        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is False
        assert await settle(mode, store.release_unique_key("uk-1")) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True
    finally:
        await _close_store(mode, store)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_duckdb_queue_store_claim_conflict_retry_reserve_race_and_cancel_task(
    mode: Literal["sync", "async"],
    tmp_path: Path,
) -> None:
    """Verify claim retries on DuckDB MVCC conflict, reserve_identity retries on empty read, and cancel_task."""
    driver, store = _open_store(mode, "memory", tmp_path)
    try:
        await settle(mode, store.ensure_schema())
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="d1", queue="default", task_name="t.a", payload=b"1"),
                    QueueEntry(job_id="d2", queue="default", task_name="t.b", payload=b"2"),
                ]
            ),
        )

        class _ConflictProxy:
            def __init__(self, inner: Any) -> None:
                self._inner = inner
                self.conflict_calls = 0
                self.force_empty_select = False

            def __getattr__(self, name: str) -> Any:
                return getattr(self._inner, name)

            def transaction(self) -> Any:
                return self._inner.transaction()

            def select(self, sql: str, parameters: Any = None) -> Any:
                if self.force_empty_select:
                    if mode == "sync":
                        return []

                    async def _empty() -> list[Any]:
                        return []

                    return _empty()
                if "UPDATE " in sql and self.conflict_calls == 0:
                    self.conflict_calls += 1
                    raise SerializationFailure("TransactionContext Error: Conflict on update")
                return self._inner.select(sql, parameters)

        proxy: Any = _ConflictProxy(driver)
        proxy_store: Any = SyncDuckDBQueueStore(proxy) if mode == "sync" else AsyncDuckDBQueueStore(proxy)
        claimed = await settle(mode, proxy_store.claim(["default"], limit=1, worker_id="w-1", lease_seconds=30.0))
        assert proxy.conflict_calls == 1
        assert [c.job_id for c in claimed] == ["d1"]

        assert await settle(mode, store.cancel_task("d1", include_running=False)) is False
        assert await settle(mode, store.get_entry_status("d1")) == "claimed"
        assert await settle(mode, store.cancel_task("d2", include_running=False)) is True
        assert await settle(mode, store.get_entry_status("d2")) == "cancelled"
        assert await settle(mode, store.cancel_task("d1", include_running=True)) is True
        assert await settle(mode, store.get_entry_status("d1")) == "cancelled"

        proxy.force_empty_select = True
        with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
            await settle(
                mode,
                proxy_store.reserve_identity("race-duck", job_id="j-race", task_name="t.race", ttl_seconds=60.0),
            )
    finally:
        await _close_store(mode, store)
