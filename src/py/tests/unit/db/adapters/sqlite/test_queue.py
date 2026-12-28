"""Unit tests for SyncSQLiteQueueStore, AsyncSQLiteQueueStore, and SQLiteQueueBackend."""

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest

from tests._support import settle
from vertebra.db.adapters.sqlite import AsyncSQLiteDriver, SQLiteConfig, SyncSQLiteDriver
from vertebra.db.adapters.sqlite.queue import AsyncSQLiteQueueStore, SyncSQLiteQueueStore
from vertebra.db.driver.capabilities import (
    AsyncQueueCancelRequestCapable,
    AsyncQueuePayloadCapable,
    AsyncQueueReleaseCapable,
    AsyncQueueStore,
    QueueEntry,
    QueueHeartbeatResult,
    QueueReservation,
    SyncQueueCancelRequestCapable,
    SyncQueuePayloadCapable,
    SyncQueueReleaseCapable,
    SyncQueueStore,
)
from vertebra.framework.queues.backends.sqlite import SQLiteQueueBackend
from vertebra.framework.queues.base import (
    QueueBackend,
    QueueBackendSettings,
    QueueConfig,
    TaskEnvelope,
    TaskResultRecord,
)

if TYPE_CHECKING:
    from pathlib import Path


_DRIVER_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncSQLiteDriver,
    "async": AsyncSQLiteDriver,
}

_STORE_CLASSES: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncSQLiteQueueStore,
    "async": AsyncSQLiteQueueStore,
}

_STORE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueStore,
    "async": AsyncQueueStore,
}

_RELEASE_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueReleaseCapable,
    "async": AsyncQueueReleaseCapable,
}

_CANCEL_PROTOCOLS: dict[Literal["sync", "async"], type[Any]] = {
    "sync": SyncQueueCancelRequestCapable,
    "async": AsyncQueueCancelRequestCapable,
}


def _make_envelope(
    task_id: str,
    task_name: str = "tasks.send",
    *,
    lane: Literal["cpu", "io", "agent"] = "io",
    max_retries: int = 3,
    scheduled_at: float | None = None,
    idempotency_key: str | None = None,
) -> TaskEnvelope:
    """Build a test TaskEnvelope with sensible defaults."""
    return TaskEnvelope(
        task_id=task_id,
        task_name=task_name,
        lane=lane,
        args=(task_id,),
        kwargs={"attempt_label": "initial"},
        attempt=1,
        max_retries=max_retries,
        enqueued_at=time.time(),
        scheduled_at=scheduled_at,
        idempotency_key=idempotency_key,
    )


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("use_file", [False, True], ids=["memory", "wal_file"])
async def test_sqlite_queue_store_schema_pragmas_and_protocols(
    mode: Literal["sync", "async"],
    use_file: bool,
    tmp_path: "Path",
) -> None:
    """Verify protocol conformance, WAL and busy_timeout pragmas, idempotent schema creation, and table validation."""
    cfg = SQLiteConfig(path=str(tmp_path / f"queue_{mode}.db")) if use_file else SQLiteConfig(path=":memory:")
    driver = _DRIVER_CLASSES[mode](cfg)
    store = _STORE_CLASSES[mode](driver)
    try:
        assert isinstance(store, _STORE_PROTOCOLS[mode])
        assert isinstance(store, _RELEASE_PROTOCOLS[mode])
        assert isinstance(store, _CANCEL_PROTOCOLS[mode])

        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())

        tables = await settle(
            mode,
            driver.select("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"),
        )
        table_names = {row["name"] for row in tables}
        assert {
            "vertebra_queue_jobs",
            "vertebra_queue_dlq",
            "vertebra_queue_leases",
            "vertebra_queue_unique_keys",
            "vertebra_queue_events",
        }.issubset(table_names)

        busy_rows = await settle(mode, driver.execute_tuples("PRAGMA busy_timeout"))
        assert int(busy_rows[0][0]) >= 5000

        if use_file:
            journal_rows = await settle(mode, driver.execute_tuples("PRAGMA journal_mode"))
            assert str(journal_rows[0][0]).lower() == "wal"

        with pytest.raises(ValueError, match="table_name"):
            _STORE_CLASSES[mode](driver, table_name="jobs; DROP TABLE users")
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_queue_store_priority_scheduling_expiration_and_ack_result(
    mode: Literal["sync", "async"],
) -> None:
    """Verify priority ordering, delayed scheduling promotion, expiration skipping, and fenced ack with result."""
    driver = _DRIVER_CLASSES[mode](SQLiteConfig(path=":memory:"))
    store = _STORE_CLASSES[mode](driver)
    try:
        await settle(mode, store.ensure_schema())
        now_ms = int(time.time() * 1000)

        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="low", queue="io", task_name="t.low", payload=b"low", priority=1),
                    QueueEntry(job_id="high-1", queue="io", task_name="t.high", payload=b"h1", priority=10),
                    QueueEntry(job_id="high-2", queue="io", task_name="t.high", payload=b"h2", priority=10),
                    QueueEntry(
                        job_id="expired",
                        queue="io",
                        task_name="t.exp",
                        payload=b"exp",
                        priority=99,
                        expires_at_ms=now_ms - 1000,
                    ),
                    QueueEntry(
                        job_id="future",
                        queue="io",
                        task_name="t.future",
                        payload=b"fut",
                        priority=50,
                        scheduled_at_ms=now_ms + 60_000,
                    ),
                    QueueEntry(
                        job_id="due-scheduled",
                        queue="io",
                        task_name="t.due",
                        payload=b"due",
                        priority=20,
                        scheduled_at_ms=now_ms - 500,
                    ),
                ]
            ),
        )

        delay = await settle(mode, store.next_due_delay(["io"]))
        assert delay is not None
        assert delay > 0.0

        claimed = await settle(mode, store.claim(["io"], limit=10, worker_id="w1", lease_seconds=30.0))
        assert [c.job_id for c in claimed] == ["due-scheduled", "high-1", "high-2", "low"]

        expired_task = await settle(mode, store.get_task("expired"))
        assert expired_task is not None
        assert expired_task["status"] == "expired"

        assert await settle(mode, store.ack("high-1", attempt=1, worker_id="wrong-worker", result=b"bad")) is False
        assert await settle(mode, store.ack("high-1", attempt=2, worker_id="w1", result=b"bad")) is False
        assert await settle(mode, store.ack("high-1", attempt=1, worker_id="w1", result=b'{"ok":true}')) is True
        assert await settle(mode, store.get_result("high-1")) == b'{"ok":true}'

        promoted = await settle(mode, store.promote_scheduled(limit=10, now_ms=now_ms + 120_000))
        assert promoted == 1
        claimed_future = await settle(mode, store.claim(["io"], limit=5, worker_id="w2", lease_seconds=30.0))
        assert [c.job_id for c in claimed_future] == ["future"]
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


async def test_sqlite_queue_store_concurrent_async_workers_never_double_claim(tmp_path: "Path") -> None:
    """Concurrent async workers against a shared WAL file database claim every job exactly once."""
    db_path = tmp_path / "concurrent_async.db"
    cfg = SQLiteConfig(path=str(db_path), busy_timeout_ms=5000)
    seed_driver = AsyncSQLiteDriver(cfg)
    seed_store = AsyncSQLiteQueueStore(seed_driver)
    worker_drivers = [AsyncSQLiteDriver(cfg) for _ in range(4)]
    worker_stores = [AsyncSQLiteQueueStore(drv) for drv in worker_drivers]
    try:
        await seed_store.ensure_schema()
        total_jobs = 40
        await seed_store.enqueue_many(
            [
                QueueEntry(job_id=f"job-{idx:02d}", queue="io", task_name="t.work", payload=b"x")
                for idx in range(total_jobs)
            ]
        )

        async def worker_loop(idx: int, store: AsyncSQLiteQueueStore) -> list[str]:
            claimed_ids: list[str] = []
            while True:
                batch = await store.claim(["io"], limit=2, worker_id=f"worker-{idx}", lease_seconds=30.0)
                if not batch:
                    break
                claimed_ids.extend(entry.job_id for entry in batch)
            return claimed_ids

        worker_results = await asyncio.gather(*(worker_loop(idx, store) for idx, store in enumerate(worker_stores)))
        all_claimed = [jid for chunk in worker_results for jid in chunk]
        assert len(all_claimed) == total_jobs
        assert len(set(all_claimed)) == total_jobs
    finally:
        for store in worker_stores:
            await store.aclose()
        await seed_store.aclose()


def test_sqlite_queue_store_concurrent_sync_threads_never_double_claim(tmp_path: "Path") -> None:
    """Concurrent threads against a shared WAL file database claim every job exactly once."""
    db_path = tmp_path / "concurrent_sync.db"
    cfg = SQLiteConfig(path=str(db_path), busy_timeout_ms=5000)
    seed_store = SyncSQLiteQueueStore(SyncSQLiteDriver(cfg))
    try:
        seed_store.ensure_schema()
        total_jobs = 32
        seed_store.enqueue_many(
            [
                QueueEntry(job_id=f"sync-{idx:02d}", queue="cpu", task_name="t.cpu", payload=b"y")
                for idx in range(total_jobs)
            ]
        )

        def run_worker(worker_idx: int) -> list[str]:
            worker_store = SyncSQLiteQueueStore(SyncSQLiteDriver(cfg))
            claimed_ids: list[str] = []
            try:
                while True:
                    batch = worker_store.claim(["cpu"], limit=2, worker_id=f"sync-w-{worker_idx}", lease_seconds=30.0)
                    if not batch:
                        break
                    claimed_ids.extend(entry.job_id for entry in batch)
                return claimed_ids
            finally:
                worker_store.close()

        with ThreadPoolExecutor(max_workers=4) as pool:
            chunks = list(pool.map(run_worker, range(4)))
        all_claimed = [jid for chunk in chunks for jid in chunk]
        assert len(all_claimed) == total_jobs
        assert len(set(all_claimed)) == total_jobs
    finally:
        seed_store.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_queue_store_nack_retry_dlq_heartbeat_and_reap_stale(
    mode: Literal["sync", "async"],
) -> None:
    """Verify nack retries vs dead-letter, DLQ replay, heartbeat renewal, cooperative cancel, and stale reaping."""
    driver = _DRIVER_CLASSES[mode](SQLiteConfig(path=":memory:"))
    store = _STORE_CLASSES[mode](driver)
    try:
        await settle(mode, store.ensure_schema())
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="retry-job", queue="io", task_name="t.retry", payload=b"payload-1", max_attempts=2)
            ),
        )
        claimed = await settle(mode, store.claim(["io"], limit=1, worker_id="w1", lease_seconds=5.0))
        assert len(claimed) == 1
        assert claimed[0].attempt == 1

        assert await settle(mode, store.heartbeat(["retry-job"], worker_id="w2", lease_seconds=60.0)) == 0
        assert await settle(mode, store.heartbeat(["retry-job"], worker_id="w1", lease_seconds=60.0)) == 1
        assert await settle(mode, store.request_cancel("retry-job")) is True
        hb_res = await settle(mode, store.renew_claims(["retry-job", "missing"], worker_id="w1", lease_seconds=60.0))
        assert hb_res.touched_job_ids == frozenset({"retry-job"})
        assert hb_res.missed_job_ids == frozenset({"missing"})
        assert hb_res.cancel_requested_job_ids == frozenset({"retry-job"})

        assert await settle(mode, store.release("retry-job", attempt=1, worker_id="w1")) is True
        reclaimed = await settle(mode, store.claim(["io"], limit=1, worker_id="w1", lease_seconds=5.0))
        assert reclaimed[0].attempt == 1

        assert (
            await settle(
                mode,
                store.nack("retry-job", attempt=1, error="transient", retry_delay_s=0.0, worker_id="w1"),
            )
            is True
        )
        assert await settle(mode, store.list_dlq()) == []

        attempt2 = await settle(mode, store.claim(["io"], limit=1, worker_id="w1", lease_seconds=5.0))
        assert len(attempt2) == 1
        assert attempt2[0].attempt == 2

        assert (
            await settle(
                mode,
                store.nack("retry-job", attempt=2, error="fatal boom", retry_delay_s=1.0, worker_id="w1"),
            )
            is True
        )
        dlq_rows = await settle(mode, store.list_dlq())
        assert len(dlq_rows) == 1
        assert dlq_rows[0]["task_id"] == "retry-job"
        assert dlq_rows[0]["error"] == "fatal boom"

        replayed_payload = await settle(mode, store.replay_dlq(dlq_rows[0]["dlq_id"]))
        assert replayed_payload == b"payload-1"
        assert await settle(mode, store.list_dlq()) == []
        replayed_claim = await settle(mode, store.claim(["io"], limit=1, worker_id="w3", lease_seconds=1.0))
        assert len(replayed_claim) == 1
        assert replayed_claim[0].attempt == 1

        future_ms = int(time.time() * 1000) + 120_000
        reaped = await settle(mode, store.reap_stale(now_ms=future_ms))
        assert reaped == 1
        task_after_reap = await settle(mode, store.get_task("retry-job"))
        assert task_after_reap is not None
        assert task_after_reap["status"] == "ready"
        assert task_after_reap["attempt"] == 2

        second_claim = await settle(mode, store.claim(["io"], limit=1, worker_id="w4", lease_seconds=1.0))
        assert second_claim[0].attempt == 2
        reaped_exhausted = await settle(mode, store.reap_stale(now_ms=future_ms + 120_000))
        assert reaped_exhausted == 1
        dlq_after_reap = await settle(mode, store.list_dlq())
        assert len(dlq_after_reap) == 1
        assert dlq_after_reap[0]["task_id"] == "retry-job"
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_queue_store_leases_idempotency_introspection_purge_and_events(
    mode: Literal["sync", "async"],
) -> None:
    """Verify cron leases, idempotency/forever keys, list_tasks pagination, stats, cancel, retry, purge, and events."""
    driver = _DRIVER_CLASSES[mode](SQLiteConfig(path=":memory:"))
    store = _STORE_CLASSES[mode](driver)
    try:
        await settle(mode, store.ensure_schema())

        assert await settle(mode, store.acquire_lease("cron:nightly", owner_id="node-a", ttl_seconds=30.0)) is True
        assert await settle(mode, store.acquire_lease("cron:nightly", owner_id="node-b", ttl_seconds=30.0)) is False
        assert await settle(mode, store.renew_lease("cron:nightly", owner_id="node-b", ttl_seconds=30.0)) is False
        assert await settle(mode, store.renew_lease("cron:nightly", owner_id="node-a", ttl_seconds=60.0)) is True
        assert await settle(mode, store.release_lease("cron:nightly", owner_id="node-b")) is False
        assert await settle(mode, store.release_lease("cron:nightly", owner_id="node-a")) is True
        assert await settle(mode, store.acquire_lease("cron:nightly", owner_id="node-b", ttl_seconds=30.0)) is True

        first_res = await settle(
            mode,
            store.reserve_identity("forever-key", job_id="job-idem", task_name="t.once", ttl_seconds=None),
        )
        assert first_res is None
        assert await settle(mode, store.has_identity("forever-key")) is True
        second_res = await settle(
            mode,
            store.reserve_identity("forever-key", job_id="job-other", task_name="t.once", ttl_seconds=None),
        )
        assert isinstance(second_res, QueueReservation)
        assert second_res.job_id == "job-idem"

        await settle(
            mode,
            store.reserve_identity("ttl-key", job_id="job-ttl", task_name="t.ttl", ttl_seconds=0.001),
        )
        assert await settle(mode, store.reset_identity("forever-key", expected_job_id="wrong")) is False

        assigned_1 = await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="job-idem",
                    queue="emails",
                    task_name="t.once",
                    payload=b"idem-payload",
                    headers={"idempotency_key": "forever-key", "lane": "io"},
                )
            ),
        )
        assigned_2 = await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="job-dup",
                    queue="emails",
                    task_name="t.once",
                    payload=b"dup-payload",
                    headers={"idempotency_key": "forever-key", "lane": "io"},
                )
            ),
        )
        assert assigned_1 == "job-idem"
        assert assigned_2 == "job-idem"
        by_key = await settle(mode, store.get_entry_by_key("forever-key"))
        assert by_key is not None
        assert by_key.job_id == "job-idem"

        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="job-a", queue="billing", task_name="t.bill", payload=b"a"),
                    QueueEntry(job_id="job-b", queue="billing", task_name="t.bill", payload=b"b"),
                    QueueEntry(job_id="job-c", queue="billing", task_name="t.other", payload=b"c"),
                ]
            ),
        )

        page_1, total = await settle(mode, store.list_tasks(queue="billing", task_name="t.bill", limit=1, offset=0))
        page_2, total_2 = await settle(mode, store.list_tasks(queue="billing", task_name="t.bill", limit=1, offset=1))
        assert total == 2
        assert total_2 == 2
        assert len(page_1) == 1
        assert len(page_2) == 1
        assert page_1[0]["task_id"] != page_2[0]["task_id"]

        key_rows, key_total = await settle(mode, store.list_tasks(key="forever-key"))
        assert key_total == 1
        assert key_rows[0]["task_id"] == "job-idem"

        claimed_b = await settle(mode, store.claim(["billing"], limit=1, worker_id="w1", lease_seconds=30.0))
        running_id = claimed_b[0].job_id
        assert await settle(mode, store.cancel_task(running_id, include_running=False)) is False
        assert await settle(mode, store.cancel_task(running_id, include_running=True)) is True

        retried_payload = await settle(mode, store.retry_task(running_id))
        assert retried_payload is not None
        retried_task = await settle(mode, store.get_task(running_id))
        assert retried_task is not None
        assert retried_task["status"] == "ready"
        assert await settle(mode, store.retry_task(running_id)) is None

        assert await settle(mode, store.cancel_task("job-c", include_running=False)) is True
        stats_all = await settle(mode, store.get_statistics())
        assert stats_all["cancelled"] == 1
        assert stats_all["ready"] == 3
        assert stats_all["total"] == 4
        stats_billing = await settle(mode, store.get_statistics(queue="billing"))
        assert stats_billing["total"] == 3

        purged = await settle(mode, store.purge_terminal())
        assert purged == 1
        assert await settle(mode, store.get_task("job-c")) is None
        assert await settle(mode, store.has_identity("forever-key")) is True
        assert await settle(mode, store.reset_identity("forever-key", expected_job_id="job-idem")) is True
        assert await settle(mode, store.has_identity("forever-key")) is False

        ev1 = await settle(mode, store.append_event("job-a", "enqueued", {"step": 1}))
        ev2 = await settle(mode, store.append_event("job-a", "started", "running"))
        ev3 = await settle(mode, store.append_event("job-b", "enqueued", b"raw"))
        assert [ev1["sequence"], ev2["sequence"], ev3["sequence"]] == [1, 2, 3]
        assert ev3["payload"] == b"raw"

        job_a_events = await settle(mode, store.list_events("job-a"))
        assert [ev["event_type"] for ev in job_a_events] == ["enqueued", "started"]
        after_1 = await settle(mode, store.list_events(after_sequence=1))
        assert [ev["sequence"] for ev in after_1] == [2, 3]
        filtered = await settle(mode, store.list_events(event_type="enqueued"))
        assert [ev["task_id"] for ev in filtered] == ["job-a", "job-b"]
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


async def test_sqlite_queue_backend_full_lifecycle_and_lazy_schema(tmp_path: "Path") -> None:
    """Verify SQLiteQueueBackend QueueBackend contract, lazy schema init, introspection, DLQ, and events."""
    db_file = tmp_path / "backend.db"
    backend = SQLiteQueueBackend(dsn=f"sqlite:///{db_file}", auto_create_schema=True)
    assert isinstance(backend, QueueBackend)
    try:
        env = _make_envelope("task-1", "emails.welcome", max_retries=2, idempotency_key="welcome:u1")
        enqueued = await backend.enqueue(env)
        assert enqueued.task_id == "task-1"

        dup = await backend.enqueue(
            _make_envelope("task-1-dup", "emails.welcome", max_retries=2, idempotency_key="welcome:u1")
        )
        assert dup.task_id == "task-1"

        dequeued = await backend.dequeue(["io"], batch_size=5)
        assert len(dequeued) == 1
        assert dequeued[0].task_id == "task-1"
        assert dequeued[0].receipt_handle == "task-1:1"

        assert await backend.ack(dequeued[0], result={"delivered": True}) is True
        result_rec = await backend.get_result("task-1")
        assert isinstance(result_rec, TaskResultRecord)
        assert result_rec.status == "completed"
        assert result_rec.result == {"delivered": True}

        fail_env = _make_envelope("task-fail", "billing.charge", max_retries=1)
        await backend.enqueue(fail_env)
        claimed_fail = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed_fail) == 1
        dlq_entry = await backend.nack(claimed_fail[0], error=RuntimeError("card declined"))
        assert dlq_entry is not None
        assert dlq_entry.dlq_id == "task-fail"
        assert dlq_entry.error_type == "RuntimeError"
        assert dlq_entry.error_message == "card declined"

        dlq_list = await backend.list_dlq()
        assert len(dlq_list) == 1
        assert dlq_list[0].envelope.task_id == "task-fail"

        replayed = await backend.replay_dlq("task-fail")
        assert replayed is not None
        assert replayed.task_id == "task-fail"
        assert replayed.attempt == 1
        assert await backend.list_dlq() == []

        lease = await backend.acquire_lease("cron:digest", "worker-a", 30.0, slot="2026-01-01T00:00")
        assert lease is not None
        assert await backend.acquire_lease("cron:digest", "worker-b", 30.0) is None
        renewed = await backend.renew_lease("cron:digest", "worker-a", 60.0)
        assert renewed is not None
        assert await backend.renew_lease("cron:digest", "worker-b", 60.0) is None
        assert await backend.release_lease("cron:digest", "worker-a") is True

        assert await backend.reserve_identity("id-key", "task-1", task_name="emails.welcome") is True
        assert await backend.reserve_identity("id-key", "task-2", task_name="emails.welcome") is False
        assert await backend.has_identity("id-key") is True
        assert await backend.reset_identity("id-key", expected_task_id="task-1") is True
        assert await backend.has_identity("id-key") is False

        ev = await backend.append_event("task-1", "completed", {"delivered": True})
        assert ev["sequence"] == 1
        events = await backend.list_events("task-1")
        assert len(events) == 1
        assert events[0]["event_type"] == "completed"

        rows, total = await backend.list_tasks(status="completed")
        assert total == 1
        assert rows[0]["task_id"] == "task-1"
        stats = await backend.get_statistics()
        assert stats["completed"] == 1
        assert stats["ready"] == 1

        assert await backend.cancel_task("task-fail") is True
        retried_env = await backend.retry_task("task-fail")
        assert retried_env is not None
        assert retried_env.task_id == "task-fail"

        purged = await backend.purge_terminal()
        assert purged == 1
        assert db_file.exists()
    finally:
        await backend.close()


async def test_sqlite_queue_backend_memory_sync_and_ownership_close(tmp_path: "Path") -> None:
    """Verify enqueue_sync shares in-memory DB, from_settings works, and close leaves caller resources open."""
    mem_backend = SQLiteQueueBackend()
    try:
        sync_env = _make_envelope("sync-mem-1", "t.sync", lane="cpu")
        mem_backend.enqueue_sync(sync_env)
        dequeued = await mem_backend.dequeue(["cpu"], batch_size=1)
        assert len(dequeued) == 1
        assert dequeued[0].task_id == "sync-mem-1"
    finally:
        await mem_backend.close()

    settings_db = tmp_path / "settings.db"
    settings_backend = SQLiteQueueBackend.from_settings(
        QueueConfig(backend_url=f"sqlite:///{settings_db}"),
    )
    try:
        await settings_backend.enqueue(_make_envelope("cfg-1", "t.cfg"))
        task = await settings_backend.get_task("cfg-1")
        assert task is not None
        assert settings_db.exists()
    finally:
        await settings_backend.close()

    cfg_obj_db = tmp_path / "cfg_obj.db"
    cfg_obj_backend = SQLiteQueueBackend(config=SQLiteConfig(path=str(cfg_obj_db)))
    try:
        await cfg_obj_backend.enqueue(_make_envelope("cfg-obj-1", "t.cfg"))
        assert (await cfg_obj_backend.get_task("cfg-obj-1")) is not None
        assert cfg_obj_db.exists()
    finally:
        await cfg_obj_backend.close()

    ext_driver = AsyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    ext_store = AsyncSQLiteQueueStore(ext_driver)
    store_backend = SQLiteQueueBackend(store=ext_store)
    await store_backend.enqueue(_make_envelope("ext-1", "t.ext"))
    await store_backend.close()
    assert ext_driver.closed is False
    still_there = await ext_store.get_task("ext-1")
    assert still_there is not None
    await ext_store.aclose()

    ext_sync_driver = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    ext_sync_store = SyncSQLiteQueueStore(ext_sync_driver)
    sync_store_backend = SQLiteQueueBackend(store=ext_sync_store)
    await sync_store_backend.enqueue(_make_envelope("ext-sync-1", "t.ext"))
    await sync_store_backend.close()
    assert ext_sync_driver.closed is False
    assert ext_sync_store.get_task("ext-sync-1") is not None
    ext_sync_store.close()

    drv_backend_driver = SyncSQLiteDriver(SQLiteConfig(path=":memory:"))
    drv_backend = SQLiteQueueBackend(driver=drv_backend_driver)
    await drv_backend.enqueue(_make_envelope("drv-1", "t.drv"))
    await drv_backend.close()
    assert drv_backend_driver.closed is False
    assert drv_backend_driver.select_one("SELECT COUNT(*) AS cnt FROM vertebra_queue_jobs")["cnt"] == 1
    drv_backend_driver.close()

    settings_obj = QueueBackendSettings(
        kind=cast("Any", "memory"),
        dsn=str(tmp_path / "raw_path.db"),
    )
    raw_backend = SQLiteQueueBackend.from_settings(settings_obj)
    try:
        await raw_backend.enqueue(_make_envelope("raw-1", "t.raw"))
        assert (await raw_backend.get_task("raw-1")) is not None
    finally:
        await raw_backend.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_queue_store_auxiliary_methods_and_validation(mode: Literal["sync", "async"]) -> None:
    """Verify assign_worker, touch/null heartbeats, interrupt_task, expire_overdue, unique keys, and bounds checks."""
    driver = _DRIVER_CLASSES[mode](SQLiteConfig(path=":memory:"))
    store = _STORE_CLASSES[mode](driver)
    try:
        await settle(mode, store.ensure_schema())
        now_ms = int(time.time() * 1000)

        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(job_id="aux-1", queue="io", task_name="t.aux", payload=b"1"),
                    QueueEntry(
                        job_id="aux-exp",
                        queue="io",
                        task_name="t.aux",
                        payload=b"2",
                        expires_at_ms=now_ms - 500,
                    ),
                ]
            ),
        )
        assert await settle(mode, store.expire_overdue(now_ms=now_ms, limit=10)) == 1
        exp_row = await settle(mode, store.get_task("aux-exp"))
        assert exp_row is not None
        assert exp_row["status"] == "expired"

        claimed = await settle(mode, store.claim(["io"], limit=1, worker_id="w1", lease_seconds=30.0))
        assert [c.job_id for c in claimed] == ["aux-1"]
        assert await settle(mode, store.assign_worker("aux-1", worker_id="w2", attempt=1)) is True
        assert await settle(mode, store.touch_heartbeats(["aux-1"], heartbeat_at_ms=now_ms + 100)) == 1
        hb_entry = await settle(mode, store.get_entry("aux-1"))
        assert hb_entry is not None
        assert hb_entry.worker_id == "w2"
        assert hb_entry.heartbeat_at_ms == now_ms + 100
        assert await settle(mode, store.null_heartbeats(["aux-1"])) == 1
        nulled_entry = await settle(mode, store.get_entry("aux-1"))
        assert nulled_entry is not None
        assert nulled_entry.heartbeat_at_ms is None

        assert await settle(mode, store.interrupt_task("aux-1", error="operator stop")) is True
        int_entry = await settle(mode, store.get_entry("aux-1"))
        assert int_entry is not None
        assert int_entry.error == "operator stop"

        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is False
        assert await settle(mode, store.release_unique_key("uk-1")) is True
        assert await settle(mode, store.reserve_unique_key("uk-1", ttl_seconds=60.0)) is True

        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.claim(["io"], limit=0, worker_id="w1"))
        with pytest.raises(ValueError, match="limit"):
            await settle(mode, store.list_entries(limit=-1))
        with pytest.raises(ValueError, match="offset"):
            await settle(mode, store.list_tasks(offset=-1))
        with pytest.raises(ValueError, match="older_than_seconds"):
            await settle(mode, store.purge_terminal(older_than_seconds=-5.0))
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_queue_store_metadata_persistence_and_migration(mode: Literal["sync", "async"]) -> None:
    """Verify SQLite queue stores persist nested JSON metadata, store NULL for empty metadata, and migrate legacy schemas."""
    driver = _DRIVER_CLASSES[mode](SQLiteConfig(path=":memory:"))
    store = _STORE_CLASSES[mode](driver)
    try:
        await settle(
            mode,
            driver.execute_script(
                """
                CREATE TABLE vertebra_queue_jobs (
                    task_id TEXT PRIMARY KEY,
                    lane TEXT NOT NULL,
                    queue TEXT NOT NULL,
                    task_name TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'ready',
                    payload BLOB NOT NULL,
                    idempotency_key TEXT,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    scheduled_at_ms INTEGER,
                    expires_at_ms INTEGER,
                    lease_until_ms INTEGER NOT NULL DEFAULT 0,
                    worker_id TEXT,
                    heartbeat_at_ms INTEGER,
                    result BLOB,
                    error TEXT,
                    headers TEXT,
                    cancel_requested INTEGER NOT NULL DEFAULT 0,
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL,
                    completed_at_ms INTEGER
                );
                """
            ),
        )
        await settle(mode, store.ensure_schema())
        await settle(mode, store.ensure_schema())

        columns = await settle(mode, driver.select("PRAGMA table_info(vertebra_queue_jobs)"))
        assert any(col["name"] == "metadata" for col in columns)

        nested_metadata = {
            "trace": {"id": "tr-488", "attempt_tags": ["fast", "sqlite"]},
            "count": 3,
            "enabled": True,
        }
        await settle(
            mode,
            store.enqueue(
                QueueEntry(
                    job_id="meta-single",
                    queue="default",
                    task_name="tasks.meta",
                    payload=b"{}",
                    headers={"idempotency_key": "idem-meta-488"},
                    metadata=nested_metadata,
                )
            ),
        )
        await settle(
            mode,
            store.enqueue_many(
                [
                    QueueEntry(
                        job_id="meta-batch",
                        queue="default",
                        task_name="tasks.meta_batch",
                        payload=b"{}",
                        metadata={"batch": {"index": 1}},
                    ),
                    QueueEntry(
                        job_id="meta-empty",
                        queue="default",
                        task_name="tasks.empty",
                        payload=b"{}",
                    ),
                ]
            ),
        )

        raw_empty = await settle(
            mode,
            driver.select_one("SELECT metadata FROM vertebra_queue_jobs WHERE task_id = ?", ("meta-empty",)),
        )
        assert raw_empty["metadata"] is None

        fetched_single = await settle(mode, store.get_entry("meta-single"))
        assert fetched_single is not None
        assert fetched_single.metadata == nested_metadata

        by_key = await settle(mode, store.get_entry_by_key("idem-meta-488", queue="default"))
        assert by_key is not None
        assert by_key.metadata == nested_metadata

        listed = await settle(mode, store.list_entries("default", limit=10))
        by_id = {entry.job_id: entry for entry in listed}
        assert by_id["meta-single"].metadata == nested_metadata
        assert by_id["meta-batch"].metadata == {"batch": {"index": 1}}
        assert by_id["meta-empty"].metadata == {}

        task_row = await settle(mode, store.get_task("meta-single"))
        assert task_row is not None
        assert task_row["metadata"] == nested_metadata

        empty_task_row = await settle(mode, store.get_task("meta-empty"))
        assert empty_task_row is not None
        assert empty_task_row["metadata"] == {}

        claimed = await settle(mode, store.claim(["default"], limit=10, worker_id="w-meta"))
        claimed_by_id = {entry.job_id: entry for entry in claimed}
        assert claimed_by_id["meta-single"].metadata == nested_metadata
        assert claimed_by_id["meta-batch"].metadata == {"batch": {"index": 1}}
        assert claimed_by_id["meta-empty"].metadata == {}
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())


async def test_sqlite_queue_backend_heartbeat_returns_result_and_cancel_requested(tmp_path: "Path") -> None:
    """Verify SQLiteQueueBackend.heartbeat returns QueueHeartbeatResult and cancel_task falls back cleanly."""
    backend = SQLiteQueueBackend(dsn=f"sqlite:///{tmp_path / 'hb_cancel.db'}", auto_create_schema=True)
    try:
        await backend.enqueue(_make_envelope("hb-cancel", "t.cancel"))
        await backend.enqueue(_make_envelope("hb-keep", "t.keep"))
        claimed = await backend.dequeue(["io"], batch_size=2)
        assert {env.task_id for env in claimed} == {"hb-cancel", "hb-keep"}
        env_by_id = {env.task_id: env for env in claimed}

        single_res = await backend.heartbeat(env_by_id["hb-cancel"])
        assert single_res == QueueHeartbeatResult(touched_job_ids=frozenset({"hb-cancel"}))

        store = await backend._ensure_ready()
        assert await store.request_cancel("hb-cancel") is True

        batch_res = await backend.heartbeat(["hb-cancel", "hb-keep", "hb-missing"])
        assert batch_res == QueueHeartbeatResult(
            touched_job_ids=frozenset({"hb-cancel", "hb-keep"}),
            missed_job_ids=frozenset({"hb-missing"}),
            cancel_requested_job_ids=frozenset({"hb-cancel"}),
        )

        assert await backend.cancel_task("hb-keep", include_running=False) is False
        assert await backend.cancel_task("hb-keep", include_running=True) is True
        keep_task = await backend.get_task("hb-keep")
        assert isinstance(keep_task, dict)
        assert keep_task["status"] == "cancelled"
    finally:
        await backend.close()


async def test_sqlite_queue_backend_request_cancel_initializes_schema(tmp_path: "Path") -> None:
    """Verify request_cancel lazily initializes the SQLite schema before querying the store."""
    backend = SQLiteQueueBackend(dsn=f"sqlite:///{tmp_path / 'req_cancel_init.db'}", auto_create_schema=True)
    try:
        schema_ready_before = backend._schema_ready
        assert schema_ready_before is False
        assert await backend.request_cancel("missing-before-init") is False
        assert backend._schema_ready is True

        await backend.enqueue(_make_envelope("req-cancel-1", "t.cancel"))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert await backend.request_cancel(claimed[0].task_id) is True

        hb = await backend.heartbeat(claimed[0])
        assert hb.cancel_requested_job_ids == frozenset({claimed[0].task_id})
    finally:
        await backend.close()


async def test_sqlite_queue_cancel_claimed_is_fenced_and_store_result_skips_non_completed_null(
    tmp_path: "Path",
) -> None:
    """Verify SQLite cancel_claimed enforces attempt/worker fencing and store_result preserves completed results."""
    backend = SQLiteQueueBackend(dsn=f"sqlite:///{tmp_path / 'fenced_cancel.db'}", auto_create_schema=True)
    try:
        await backend.enqueue(_make_envelope("sq-fence-1", "t.work"))
        claimed = (await backend.dequeue(["io"], batch_size=1))[0]
        store = await backend._ensure_ready()

        assert await store.cancel_claimed(claimed.task_id, attempt=claimed.attempt, worker_id="other-worker") is False
        assert (
            await store.cancel_claimed(claimed.task_id, attempt=claimed.attempt + 1, worker_id=backend.claim_id)
            is False
        )
        assert await store.cancel_claimed(claimed.task_id, attempt=claimed.attempt, worker_id=backend.claim_id) is True

        await backend.enqueue(_make_envelope("sq-fence-2", "t.work"))
        claimed2 = (await backend.dequeue(["io"], batch_size=1))[0]
        assert await backend.ack(claimed2, result={"ok": 7}) is True
        assert (
            await backend.store_result(
                TaskResultRecord(task_id=claimed2.task_id, status="cancelled", result=None, error="stale")
            )
            is False
        )
        res = await backend.get_result(claimed2.task_id)
        assert res is not None
        assert res.status == "completed"
        assert res.result == {"ok": 7}
    finally:
        await backend.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_sqlite_replace_payload_ready_only_expire_and_reserve_identity_exhaustion(
    mode: Literal["sync", "async"],
    tmp_path: "Path",
) -> None:
    """Verify SQLite replace_payload CAS, ready-only expire_overdue, and RuntimeError on exhausted reserve_identity."""
    cfg = SQLiteConfig(database=str(tmp_path / f"cas_{mode}.db"))
    if mode == "sync":
        driver: Any = SyncSQLiteDriver(cfg)
        store: Any = SyncSQLiteQueueStore(driver)
        assert isinstance(store, SyncQueuePayloadCapable)
    else:
        driver = AsyncSQLiteDriver(cfg)
        store = AsyncSQLiteQueueStore(driver)
        assert isinstance(store, AsyncQueuePayloadCapable)

    try:
        await settle(mode, store.ensure_schema())
        now_ms = int(time.time() * 1000)
        await settle(mode, store.enqueue(QueueEntry(job_id="sq-ready", queue="q1", task_name="t", payload=b"v1")))
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="sq-sched", queue="q1", task_name="t", payload=b"s1", scheduled_at_ms=now_ms + 60_000)
            ),
        )
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="sq-claim", queue="q2", task_name="t", payload=b"c1", expires_at_ms=now_ms + 60_000)
            ),
        )
        claimed = await settle(mode, store.claim(["q2"], limit=1, worker_id="w-1", lease_seconds=30.0))
        assert [c.job_id for c in claimed] == ["sq-claim"]
        await settle(
            mode,
            store.enqueue(
                QueueEntry(job_id="sq-exp", queue="q1", task_name="t", payload=b"e1", expires_at_ms=now_ms - 1000)
            ),
        )
        await settle(
            mode,
            driver.execute(
                f"UPDATE {store.table_name} SET expires_at_ms = ? WHERE task_id = ?",
                (now_ms - 1000, "sq-claim"),
            ),
        )

        assert await settle(mode, store.replace_payload("sq-ready", attempt=1, expected=b"bad", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("sq-ready", attempt=2, expected=b"v1", payload=b"v2")) is False
        assert await settle(mode, store.replace_payload("sq-ready", attempt=1, expected=b"v1", payload=b"v2")) is True
        assert (await settle(mode, store.get_entry("sq-ready"))).payload == b"v2"
        assert await settle(mode, store.replace_payload("sq-sched", attempt=1, expected=b"s1", payload=b"s2")) is True
        assert (await settle(mode, store.get_entry("sq-sched"))).payload == b"s2"
        assert await settle(mode, store.replace_payload("sq-claim", attempt=1, expected=b"c1", payload=b"c2")) is True
        assert (await settle(mode, store.get_entry("sq-claim"))).payload == b"c2"

        assert await settle(mode, store.expire_overdue(now_ms=now_ms)) == 1
        assert await settle(mode, store.get_entry_status("sq-exp")) == "expired"
        assert await settle(mode, store.get_entry_status("sq-claim")) == "claimed"

        if mode == "sync":

            class _ContendedSyncDriver:
                def select(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
                    return []

                def select_one_or_none(self, *_args: Any, **_kwargs: Any) -> None:
                    return None

            contended_store: Any = SyncSQLiteQueueStore(cast("Any", _ContendedSyncDriver()))
        else:

            class _ContendedAsyncDriver:
                async def select(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
                    return []

                async def select_one_or_none(self, *_args: Any, **_kwargs: Any) -> None:
                    return None

            contended_store = AsyncSQLiteQueueStore(cast("Any", _ContendedAsyncDriver()))

        with pytest.raises(RuntimeError, match="Failed to resolve identity reservation"):
            await settle(mode, contended_store.reserve_identity("contended-key", job_id="j-x", task_name="t"))
    finally:
        await settle(mode, store.close() if mode == "sync" else store.aclose())
