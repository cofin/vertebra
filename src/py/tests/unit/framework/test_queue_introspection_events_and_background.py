"""Unit tests for TaskExecutionContext, NonRetryableError, JobCancelledError, events, introspection, and cron."""

import asyncio
import concurrent.futures
import threading
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from tests._support.broker import StatefulAsyncQueueStore
from vertebra import Vertebra
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.framework.queues import (
    BackgroundResponse,
    CronExpression,
    CronLease,
    CronScheduler,
    DeadLetterEntry,
    JobCancelledError,
    MemoryQueueBackend,
    NonRetryableError,
    QueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueControlCapable,
    QueuedBackgroundTask,
    QueueEvent,
    QueueIdentityCapable,
    QueueIntrospectionCapable,
    QueuePlugin,
    QueuePurgeCapable,
    QueueService,
    ScheduleConfig,
    TaskEnvelope,
    TaskExecutionContext,
    TaskLane,
    TaskRetryPolicy,
    beat,
    format_sse_event,
    get_current_task_context,
    get_default_queue_service,
    job_cancelled,
    non_retryable,
    publish_task_event,
    publish_task_log,
    publish_task_progress,
    require_current_task_context,
    task,
)
from vertebra.framework.queues.backends.sql import _SqlQueueBackendBase
from vertebra.framework.queues.base import (
    QueueCancelTaskCapable,
    QueueGetTaskCapable,
    QueueHasIdentityCapable,
    QueueListTasksCapable,
    QueueReserveIdentityCapable,
    QueueResetIdentityCapable,
    QueueRetryTaskCapable,
    QueueStatisticsCapable,
    TaskRecord,
    TaskResultRecord,
)
from vertebra.framework.queues.events import QueueEventLog
from vertebra.framework.queues.service import execution
from vertebra.server.lanes import LaneConfig, WorkerRunner


async def test_task_execution_context_helpers_and_events_streaming() -> None:
    """Verify TaskExecutionContext helpers, strict mode outside tasks, list_events, stream_events, and SSE."""
    assert get_current_task_context() is None
    assert await publish_task_progress(1, 2) is None
    assert await publish_task_log("noop") is None
    assert await publish_task_event("custom") is None
    beat("noop")

    with pytest.raises(RuntimeError, match="No active TaskExecutionContext"):
        require_current_task_context()
    with pytest.raises(RuntimeError, match="No active TaskExecutionContext"):
        await publish_task_progress(1, 2, strict=True)

    service = QueueService(QueueConfig(backend_url="memory://"))
    observed_ctx: dict[str, Any] = {}

    @task(lane="io", queue="media")
    async def transcode(video_id: str, ctx: TaskExecutionContext) -> str:
        active = require_current_task_context()
        assert active is ctx
        observed_ctx["task_id"] = ctx.task_id
        observed_ctx["queue"] = ctx.queue
        observed_ctx["lane"] = ctx.lane
        ctx.beat("frame-1")
        beat("frame-2")
        observed_ctx["beat_detail"] = ctx.beat_detail
        await publish_task_progress(50, 100, message="halfway")
        await publish_task_log("encoding complete", level="info")
        await publish_task_event("artifact_ready", {"video_id": video_id})
        return f"done:{video_id}"

    service.register(transcode)
    env = await service.enqueue("transcode", "vid-42")

    streamed: list[QueueEvent] = []

    async def _consume() -> None:
        streamed.extend([evt async for evt in service.stream_events(env.task_id, replay=True, stop_on_terminal=True)])

    consumer = asyncio.create_task(_consume())
    await asyncio.sleep(0.01)
    assert await service.run_next() == "done:vid-42"
    await asyncio.wait_for(consumer, timeout=2.0)

    assert observed_ctx == {
        "task_id": env.task_id,
        "queue": "media",
        "lane": "io",
        "beat_detail": "frame-2",
    }

    event_types = [evt.event_type for evt in streamed]
    assert "enqueued" in event_types
    assert "started" in event_types
    assert "progress" in event_types
    assert "log" in event_types
    assert "artifact_ready" in event_types
    assert event_types[-1] == "completed"

    progress_evt = next(evt for evt in streamed if evt.event_type == "progress")
    assert progress_evt.payload["percent"] == 50.0
    sse_bytes = format_sse_event(progress_evt)
    assert b"event: progress\n" in sse_bytes
    assert b"data: " in sse_bytes
    assert sse_bytes.endswith(b"\n\n")

    listed = await service.list_events(env.task_id, event_type="artifact_ready")
    assert len(listed) == 1
    assert listed[0].payload == {"video_id": "vid-42"}
    await service.close()


async def test_sqlite_list_events_stream_events_and_global_monotonic_sequences(tmp_path: Path) -> None:
    """Verify SQLiteQueueBackend persists, lists, streams, and assigns globally monotonic event sequences."""
    db_file = tmp_path / "events.db"
    cfg = QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn=f"sqlite:///{db_file}"))
    svc_a = QueueService(cfg)
    svc_b = QueueService(cfg)

    @task(lane="io", queue="media")
    async def render_clip(clip_id: str, ctx: TaskExecutionContext) -> str:
        await ctx.progress(1, 2, message=f"clip:{clip_id}")
        await ctx.log("finished")
        return f"rendered:{clip_id}"

    svc_a.register(render_clip)
    svc_b.register(render_clip)

    env_a = await svc_a.enqueue("render_clip", "a")
    streamed: list[QueueEvent] = []

    async def _consume() -> None:
        streamed.extend([evt async for evt in svc_a.stream_events(env_a.task_id, replay=True, stop_on_terminal=True)])

    consumer = asyncio.create_task(_consume())
    await asyncio.sleep(0.01)
    assert await svc_a.run_next() == "rendered:a"
    await asyncio.wait_for(consumer, timeout=2.0)

    assert [evt.event_type for evt in streamed] == ["enqueued", "started", "progress", "log", "completed"]
    seqs_a = [evt.sequence for evt in streamed]
    assert seqs_a == sorted(seqs_a)
    assert len(set(seqs_a)) == len(seqs_a)

    listed_a = await svc_a.list_events(env_a.task_id)
    assert [evt.event_type for evt in listed_a] == ["enqueued", "started", "progress", "log", "completed"]
    assert [evt.sequence for evt in listed_a] == seqs_a
    progress_evt = next(evt for evt in listed_a if evt.event_type == "progress")
    assert progress_evt.payload["message"] == "clip:a"
    assert progress_evt.payload["percent"] == 50.0

    env_b = await svc_b.enqueue("render_clip", "b")
    assert await svc_b.run_next() == "rendered:b"
    listed_b = await svc_b.list_events(env_b.task_id)
    seqs_b = [evt.sequence for evt in listed_b]
    assert seqs_b == sorted(seqs_b)
    assert min(seqs_b) > max(seqs_a)

    replayed_b = [evt async for evt in svc_b.stream_events(env_b.task_id, replay=True, stop_on_terminal=True)]
    assert [evt.sequence for evt in replayed_b] == seqs_b

    await svc_a.close()
    await svc_b.close()


@pytest.mark.parametrize(
    "config",
    [
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")),
    ],
    ids=["memory", "sqlite"],
)
async def test_get_result_pending_vs_completed_none_across_backends(config: QueueConfig) -> None:
    """Verify pending tasks return None from get_result while completed None-returning tasks return a record."""
    service = QueueService(config)

    @task(lane="io")
    async def returns_none() -> None:
        return None

    service.register(returns_none)
    env = await service.enqueue("returns_none")

    assert await service.get_result(env.task_id) is None

    assert await service.run_next() is None
    result_rec = await service.get_result(env.task_id)
    assert result_rec is not None
    assert result_rec.status == "completed"
    assert result_rec.result is None
    assert result_rec.error is None

    backend_obj: Any = service.backend
    backend_res = await backend_obj.get_result(env.task_id)
    assert backend_res is not None
    assert backend_res.status == "completed"
    assert backend_res.result is None
    if hasattr(backend_obj, "store") and backend_obj.store is not None:
        raw_bytes = await backend_obj.store.get_result(env.task_id)
        assert raw_bytes == b"null"

    await service.close()


async def test_non_retryable_and_job_cancelled_settlement_semantics() -> None:
    """Verify NonRetryableError routes straight to DLQ without retries and JobCancelledError marks cancelled."""
    service = QueueService(QueueConfig(backend_url="memory://"))
    non_retry_attempts = 0
    cancel_attempts = 0

    @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=5, initial_backoff_seconds=0.0))
    async def fatal_job() -> None:
        nonlocal non_retry_attempts
        non_retry_attempts += 1
        raise non_retryable(ValueError("bad schema"))

    @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=5, initial_backoff_seconds=0.0))
    async def cancelled_job(ctx: TaskExecutionContext) -> None:
        nonlocal cancel_attempts
        cancel_attempts += 1
        ctx.mark_cancelled("user aborted")
        ctx.raise_if_cancelled()

    service.register(fatal_job)
    service.register(cancelled_job)

    fatal_env = await service.enqueue("fatal_job")
    with pytest.raises(NonRetryableError, match="bad schema"):
        await service.run_next()
    assert non_retry_attempts == 1

    dlq_entries = await service.list_dlq()
    assert len(dlq_entries) == 1
    assert dlq_entries[0].envelope.task_id == fatal_env.task_id
    fatal_record = await service.get_task(fatal_env.task_id)
    assert fatal_record is not None
    assert fatal_record.status == "dead_letter"

    cancel_env = await service.enqueue("cancelled_job")
    with pytest.raises(JobCancelledError, match="user aborted"):
        await service.run_next()
    assert cancel_attempts == 1

    assert len(await service.list_dlq()) == 1
    cancel_record = await service.get_task(cancel_env.task_id)
    assert cancel_record is not None
    assert cancel_record.status == "cancelled"

    wrapped_cancel = job_cancelled("stopped", task_id="t-1")
    assert wrapped_cancel.task_id == "t-1"
    await service.close()


@pytest.mark.parametrize(
    "config",
    [
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")),
    ],
    ids=["memory", "sqlite"],
)
async def test_introspection_control_dlq_replay_and_purge_across_backends(config: QueueConfig) -> None:
    """Verify get_task, get_result, list_tasks, get_statistics, cancel_task, retry_task, DLQ replay, and purge."""
    service = QueueService(config)
    should_fail = True

    @task(lane="io", queue="orders", retry_policy=TaskRetryPolicy(max_retries=1, initial_backoff_seconds=0.0))
    async def process_order(order_id: int) -> dict[str, int]:
        if should_fail and order_id == 2:
            msg = "gateway down"
            raise RuntimeError(msg)
        return {"order_id": order_id}

    service.register(process_order)

    env1 = await service.enqueue("process_order", 1)
    await service.enqueue("process_order", 2)
    env3 = await service.enqueue("process_order", 3)

    assert await service.cancel_task(env3.task_id) is True
    rec3 = await service.get_task(env3.task_id)
    assert rec3 is not None
    assert rec3.status == "cancelled"

    assert await service.run_next() == {"order_id": 1}
    with pytest.raises(RuntimeError, match="gateway down"):
        await service.run_next()

    page = await service.list_tasks(task_name="process_order", limit=2, offset=0)
    assert page.total == 3
    assert len(page.items) == 2
    assert page.has_more is True

    stats = await service.get_statistics()
    assert stats.completed == 1
    assert stats.dead_letter == 1
    assert stats.cancelled == 1
    assert stats.dlq == 1
    assert stats.total == 3

    res1 = await service.get_result(env1.task_id)
    assert res1 is not None
    assert res1.result == {"order_id": 1}

    should_fail = False
    dlq_list = await service.list_dlq()
    assert len(dlq_list) == 1
    replayed = await service.requeue_dlq(dlq_list[0].dlq_id)
    assert replayed is not None
    assert await service.run_next() == {"order_id": 2}

    retried = await service.retry_task(env3.task_id)
    assert retried is not None
    assert await service.run_next() == {"order_id": 3}

    purged = await service.purge_terminal(older_than_seconds=0.0)
    assert purged == 3
    after_stats = await service.get_statistics()
    assert after_stats.total == 0
    await service.close()


async def test_cancel_running_task_signals_local_context() -> None:
    """Verify cancel_task(..., include_running=True) signals and cancels an in-flight local task."""
    service = QueueService(QueueConfig(backend_url="memory://"))
    started = asyncio.Event()
    saw_cancel = asyncio.Event()

    @task(lane="io")
    async def long_job(ctx: TaskExecutionContext) -> str:
        started.set()
        try:
            await ctx.wait_cancelled()
            saw_cancel.set()
            ctx.raise_if_cancelled()
        except asyncio.CancelledError:
            saw_cancel.set()
            raise
        return "unreachable"

    service.register(long_job)
    env = await service.enqueue("long_job")
    claimed = (await service.backend.dequeue(["io"], batch_size=1))[0]

    runner_task = asyncio.create_task(service.process_envelope(claimed))
    await asyncio.wait_for(started.wait(), timeout=2.0)

    assert await service.cancel_task(env.task_id, include_running=True) is True
    with pytest.raises((asyncio.CancelledError, JobCancelledError)):
        await runner_task
    assert saw_cancel.is_set()
    await service.close()


async def test_queued_background_task_and_background_response() -> None:
    """Verify QueuedBackgroundTask async/sync execution, Task.defer(), service.defer(), and BackgroundResponse."""
    service = QueueService(QueueConfig(backend_url="memory://"))

    @task(lane="io")
    async def send_receipt(order_id: str) -> str:
        return f"receipt:{order_id}"

    service.register(send_receipt)
    bg_async = send_receipt.defer("ord-1", service=service)
    bg_sync = service.defer("send_receipt", "ord-2")
    assert isinstance(bg_async, QueuedBackgroundTask)
    assert bg_async.task_name == "send_receipt"

    response = BackgroundResponse(
        content={"accepted": True},
        background=[bg_async, bg_sync],
        status_code=202,
        headers={"X-Queued": "1"},
    )
    assert response.status_code == 202
    assert len(response.iter_tasks()) == 2

    env_a = await bg_async()
    env_b = bg_sync.run_sync()
    assert env_a.task_name == "send_receipt"
    assert env_b.task_name == "send_receipt"
    assert await service.drain_once() == ["receipt:ord-1", "receipt:ord-2"]
    await service.close()


async def test_cron_scheduler_aliases_question_mark_and_intervals() -> None:
    """Verify CronExpression aliases, '?' wildcard, ScheduleConfig, and interval/initial_delay/jitter ticks."""
    assert CronExpression.parse("@daily") == CronExpression.parse("0 0 * * *")
    assert CronExpression.parse("@hourly") == CronExpression.parse("0 * * * *")
    assert CronExpression.parse("@weekly") == CronExpression.parse("0 0 * * 0")
    assert CronExpression.parse("@monthly") == CronExpression.parse("0 0 1 * *")
    assert CronExpression.parse("30 6 ? * ?").matches(datetime(2026, 6, 15, 6, 30, tzinfo=UTC))

    service = QueueService(QueueConfig(backend_url="memory://"))

    @task(lane="io", interval=10.0, initial_delay=5.0, jitter=0.0)
    async def heartbeat_sync() -> str:
        return "beat"

    @task(lane="io")
    async def hourly_cleanup() -> str:
        return "clean"

    service.register(heartbeat_sync)
    service.register(hourly_cleanup)

    scheduler = CronScheduler(service, node_id="sched-1")
    scheduler.register_schedule("hourly_clean", ScheduleConfig(cron="@hourly"), hourly_cleanup)

    t0 = datetime(2026, 7, 1, 10, 0, 0, tzinfo=UTC).timestamp()
    assert await scheduler.tick(now=t0) == 1
    assert await scheduler.tick(now=t0 + 3.0) == 0
    assert await scheduler.tick(now=t0 + 5.0) == 1
    assert await scheduler.tick(now=t0 + 10.0) == 0
    assert await scheduler.tick(now=t0 + 15.0) == 1

    drained = await service.drain_once()
    assert drained == ["clean", "beat", "beat"]
    await service.close()


class _ClaimLossBackend(MemoryQueueBackend):
    """Memory backend whose heartbeat reports claim loss after the first check."""

    async def heartbeat(
        self,
        envelope_or_ids: TaskEnvelope | Sequence[str],
        *,
        lease_seconds: float | None = None,
    ) -> QueueHeartbeatResult:
        del lease_seconds
        task_ids = (envelope_or_ids.task_id,) if isinstance(envelope_or_ids, TaskEnvelope) else tuple(envelope_or_ids)
        return QueueHeartbeatResult(missed_job_ids=frozenset(task_ids))


async def test_worker_runner_periodic_purge_and_cancel_on_claim_loss() -> None:
    """Verify WorkerRunner purges terminal tasks periodically and cancels running tasks on heartbeat claim loss."""
    backend = _ClaimLossBackend()
    service = QueueService(backend=backend)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task(lane="io")
    async def quick_job() -> str:
        return "ok"

    @task(lane="io")
    async def slow_job(ctx: TaskExecutionContext) -> str:
        started.set()
        try:
            await ctx.wait_cancelled()
            cancelled.set()
            ctx.raise_if_cancelled()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "unreachable"

    service.register(quick_job)
    service.register(slow_job)

    await service.enqueue("quick_job")
    runner = WorkerRunner(
        [LaneConfig(queue_name="io", concurrency=2, lane_kind="io")],
        queue_service=service,
        heartbeat_interval_seconds=0.02,
        purge_interval_seconds=0.01,
        terminal_retention_seconds=0.0,
        cancel_on_claim_loss=True,
    )
    assert await runner.process_once() == 1
    assert (await service.get_statistics()).completed == 1

    await asyncio.sleep(0.02)
    assert await runner.process_once() == 0
    assert (await service.get_statistics()).total == 0

    await service.enqueue("slow_job")
    with pytest.raises((asyncio.CancelledError, JobCancelledError)):
        await runner.process_once()
    assert started.is_set()
    assert cancelled.is_set()
    await service.close()


async def test_queue_plugin_lifecycle_binds_and_resets_default_service() -> None:
    """Verify QueuePlugin binds default QueueService on startup, exposes get_running_service, and resets on shutdown."""
    plugin = QueuePlugin(
        QueueConfig(backend_url="memory://"),
        worker_placement="colocated",
        terminal_retention_seconds=3600.0,
        purge_interval_seconds=60.0,
        run_app_lifespan=True,
    )
    assert plugin.worker_placement == "colocated"
    assert plugin.terminal_retention_seconds == 3600.0
    assert plugin.purge_interval_seconds == 60.0
    assert plugin.run_app_lifespan is True

    app = Vertebra(plugins=[plugin])
    await app.startup()
    assert plugin.get_running_service() is plugin.service
    assert get_default_queue_service() is plugin.service
    await app.shutdown()
    assert get_default_queue_service() is None


class _MinimalQueueBackend:
    """Minimal QueueBackend stub implementing none of the optional capability protocols."""

    def __init__(self) -> None:
        self.items: list[TaskEnvelope] = []
        self.dlq: list[DeadLetterEntry] = []
        self.acked: list[str] = []

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        self.items.append(envelope)
        return envelope

    async def dequeue(
        self,
        lanes: Sequence[TaskLane],
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        del timeout_seconds
        claimed: list[TaskEnvelope] = []
        remaining: list[TaskEnvelope] = []
        for env in self.items:
            if len(claimed) < batch_size and env.lane in lanes:
                claimed.append(env)
            else:
                remaining.append(env)
        self.items = remaining
        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool:
        self.acked.append(envelope.task_id)
        return True

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        del delay_seconds
        if send_to_dlq:
            entry = DeadLetterEntry(
                dlq_id=envelope.task_id,
                envelope=envelope,
                error_type=type(error).__name__,
                error_message=str(error),
                failed_at=1.0,
            )
            self.dlq.append(entry)
            return entry
        self.items.append(envelope)
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        del now, batch_size
        return 0

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        return self.dlq[:limit]

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        for idx, entry in enumerate(self.dlq):
            if entry.dlq_id == dlq_id:
                popped = self.dlq.pop(idx)
                self.items.append(popped.envelope)
                return popped.envelope
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        del lease_key, owner_id, ttl_seconds, slot
        return None

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> CronLease | None:
        del lease_key, owner_id, ttl_seconds, slot
        return None

    async def close(self) -> None:
        return None


class _LegacyReleaseMinimalBackend(_MinimalQueueBackend):
    """Minimal QueueBackend exposing claim_id and legacy release_identity without QueueIdentityCapable."""

    def __init__(self, claim_id: str) -> None:
        super().__init__()
        self._claim_id = claim_id
        self.released_identities: list[tuple[str, str | None]] = []

    @property
    def claim_id(self) -> str:
        return self._claim_id

    async def release_identity(self, key: str, *, owner_id: str | None = None) -> bool:
        self.released_identities.append((key, owner_id))
        return True


@pytest.mark.parametrize(
    "config",
    [
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")),
    ],
    ids=["memory", "sqlite"],
)
async def test_introspection_and_purge_dispatch_on_capable_backends(config: QueueConfig) -> None:
    """Verify get_task, list_tasks, get_statistics, and purge_terminal dispatch via protocols."""
    service = QueueService(config)
    assert isinstance(service.backend, QueueIntrospectionCapable)
    assert isinstance(service.backend, QueuePurgeCapable)

    @task(lane="io", queue="billing")
    async def invoice_job(order_id: str) -> str:
        return f"invoiced:{order_id}"

    service.register(invoice_job)
    env = await service.enqueue("invoice_job", "ord-9")
    assert await service.run_next() == "invoiced:ord-9"

    record = await service.get_task(env.task_id)
    assert record is not None
    assert record.status == "completed"
    assert record.result == "invoiced:ord-9"

    page = await service.list_tasks(task_name="invoice_job", queue="billing")
    assert page.total == 1
    assert len(page.items) == 1
    assert page.items[0].task_id == env.task_id

    stats = await service.get_statistics(queue="billing")
    assert stats.completed == 1
    assert stats.total == 1

    purged = await service.purge_terminal(older_than_seconds=0.0)
    assert purged >= 1
    after_stats = await service.get_statistics(queue="billing")
    assert after_stats.total == 0
    await service.close()


async def test_minimal_queue_backend_fallbacks_and_claim_id_protocol() -> None:
    """Verify safe fallbacks on minimal QueueBackend stubs and _ClaimIdCapable worker_id resolution."""
    stub = _MinimalQueueBackend()
    assert isinstance(stub, QueueBackend)
    assert not isinstance(stub, QueueIntrospectionCapable)
    assert not isinstance(stub, QueueControlCapable)
    assert not isinstance(stub, QueuePurgeCapable)
    assert not isinstance(stub, QueueIdentityCapable)

    service = QueueService(QueueConfig(consumer_name="fallback-consumer"), backend=stub)
    observed_workers: list[str] = []

    @task(lane="io", queue="ops")
    async def ok_job(ctx: TaskExecutionContext) -> str:
        observed_workers.append(ctx.worker_id)
        return "done"

    @task(lane="io", queue="ops")
    async def fatal_job() -> str:
        raise non_retryable("fatal")

    service.register(ok_job)
    service.register(fatal_job)

    env_ok = await service.enqueue("ok_job")
    assert await service.run_next() == "done"
    assert observed_workers == ["fallback-consumer"]

    cached_rec = await service.get_task(env_ok.task_id)
    assert cached_rec is not None
    assert cached_rec.status == "completed"
    assert cached_rec.result == "done"

    empty_page = await service.list_tasks(task_name="ok_job")
    assert empty_page.items == ()
    assert empty_page.total == 0

    assert await service.purge_terminal(older_than_seconds=0.0) == 0
    assert await service.get_task(env_ok.task_id) is None

    env_fatal = await service.enqueue("fatal_job")
    assert await service.cancel_task(env_fatal.task_id) is False
    with pytest.raises(NonRetryableError):
        await service.run_next()

    stats = await service.get_statistics(queue="ops")
    assert stats.dead_letter == 1
    assert stats.dlq == 1
    assert stats.total == 1

    replayed = await service.retry_task(env_fatal.task_id)
    assert replayed is not None
    assert replayed.task_id == env_fatal.task_id
    await service.close()

    legacy_stub = _LegacyReleaseMinimalBackend(claim_id="custom-claim-7")
    assert not isinstance(legacy_stub, QueueIdentityCapable)
    legacy_service = QueueService(QueueConfig(consumer_name="ignored-consumer"), backend=legacy_stub)
    legacy_workers: list[str] = []

    @task(lane="io", unique_by="arguments", unique_until="terminal")
    async def unique_legacy_job(item: str, ctx: TaskExecutionContext) -> str:
        legacy_workers.append(ctx.worker_id)
        return item

    legacy_service.register(unique_legacy_job)
    env_legacy = await legacy_service.enqueue("unique_legacy_job", "alpha")
    assert await legacy_service.run_next() == "alpha"
    assert legacy_workers == ["custom-claim-7"]
    assert len(legacy_stub.released_identities) == 1
    assert legacy_stub.released_identities[0][1] == env_legacy.task_id
    await legacy_service.close()


class _PartialCapabilityBackend(_MinimalQueueBackend):
    """Third-party style backend implementing only a subset of optional capability methods."""

    def __init__(self) -> None:
        super().__init__()
        self.cancelled_ids: list[tuple[str, bool]] = []
        self.reserved: dict[str, str] = {}
        self.reset_calls: list[tuple[str, str | None]] = []

    async def get_task(self, task_id: str) -> TaskRecord | None:
        for env in self.items:
            if env.task_id == task_id:
                return TaskRecord(
                    task_id=env.task_id,
                    task_name=env.task_name,
                    status="ready",
                    lane=env.lane,
                    queue=env.queue,
                )
        return None

    async def cancel_task(self, task_id: str, include_running: bool = False) -> bool:
        self.cancelled_ids.append((task_id, include_running))
        before = len(self.items)
        self.items = [env for env in self.items if env.task_id != task_id]
        return len(self.items) < before

    async def reserve_identity(
        self,
        key: str,
        task_id: str,
        *,
        ttl_seconds: float | None = None,
    ) -> bool:
        del ttl_seconds
        if key in self.reserved:
            return False
        self.reserved[key] = task_id
        return True

    async def reset_identity(self, key: str, *, expected_task_id: str | None = None) -> bool:
        self.reset_calls.append((key, expected_task_id))
        if expected_task_id is not None and self.reserved.get(key) != expected_task_id:
            return False
        return self.reserved.pop(key, None) is not None


async def test_partial_capability_backend_dispatches_implemented_methods_and_falls_back() -> None:
    """Verify QueueService uses per-method capability protocols so partial backends work cleanly."""
    partial = _PartialCapabilityBackend()
    assert isinstance(partial, QueueGetTaskCapable)
    assert not isinstance(partial, QueueListTasksCapable)
    assert not isinstance(partial, QueueStatisticsCapable)
    assert not isinstance(partial, QueueIntrospectionCapable)
    assert isinstance(partial, QueueCancelTaskCapable)
    assert not isinstance(partial, QueueRetryTaskCapable)
    assert not isinstance(partial, QueueControlCapable)
    assert isinstance(partial, QueueReserveIdentityCapable)
    assert isinstance(partial, QueueResetIdentityCapable)
    assert not isinstance(partial, QueueHasIdentityCapable)
    assert not isinstance(partial, QueueIdentityCapable)

    service = QueueService(backend=partial)

    @task(lane="io", queue="partial", unique_by="arguments", unique_until="terminal")
    async def work(item: str) -> str:
        return f"done:{item}"

    @task(lane="io", queue="partial")
    async def boom() -> str:
        raise non_retryable("explode")

    service.register(work)
    service.register(boom)

    env = await service.enqueue("work", "a")
    assert len(partial.reserved) == 1
    inspected = await service.get_task(env.task_id)
    assert inspected is not None
    assert inspected.task_name == "work"
    assert inspected.status == "ready"

    assert (await service.list_tasks()).items == ()
    assert await service.cancel_task(env.task_id) is True
    assert partial.cancelled_ids == [(env.task_id, False)]
    assert len(partial.reset_calls) == 1
    assert partial.reserved == {}

    env_fail = await service.enqueue("boom")
    with pytest.raises(NonRetryableError):
        await service.run_next()
    stats = await service.get_statistics(queue="partial")
    assert stats.dlq == 1
    replayed = await service.retry_task(env_fail.task_id)
    assert replayed is not None
    assert replayed.task_id == env_fail.task_id
    await service.close()


class _RenewClaimsQueueStore(StatefulAsyncQueueStore):
    """Async store double supporting request_cancel and renew_claims with queued-only cancel."""

    def __init__(self) -> None:
        super().__init__()
        self.cancel_requested: set[str] = set()
        self.cancel_calls: list[str] = []
        self.request_cancel_calls: list[str] = []

    async def ack(self, job_id: str, *, attempt: int, worker_id: str | None = None) -> bool:
        acked = await super().ack(job_id, attempt=attempt, worker_id=worker_id)
        if acked:
            self.cancel_requested.discard(job_id)
        return acked

    async def release(
        self,
        job_id: str,
        *,
        attempt: int,
        worker_id: str | None = None,
        delay_seconds: float | None = None,
    ) -> bool:
        released = await super().release(job_id, attempt=attempt, worker_id=worker_id, delay_seconds=delay_seconds)
        if released:
            self.cancel_requested.discard(job_id)
        return released

    async def nack(
        self,
        job_id: str,
        *,
        attempt: int,
        error: str,
        retry_delay_s: float | None = None,
        worker_id: str | None = None,
    ) -> bool:
        nacked = await super().nack(
            job_id,
            attempt=attempt,
            error=error,
            retry_delay_s=retry_delay_s,
            worker_id=worker_id,
        )
        if nacked:
            self.cancel_requested.discard(job_id)
        return nacked

    async def cancel(self, job_id: str) -> bool:
        self.cancel_calls.append(job_id)
        item = self._rows.get(job_id)
        if item is None or item[1] != "ready":
            return False
        self._rows[job_id] = (item[0], "cancelled", None)
        return True

    async def request_cancel(self, job_id: str) -> bool:
        self.request_cancel_calls.append(job_id)
        item = self._rows.get(job_id)
        if item is None or item[1] != "claimed":
            return False
        self.cancel_requested.add(job_id)
        return True

    async def renew_claims(
        self,
        job_ids: Sequence[str],
        *,
        worker_id: str,
        lease_seconds: float,
    ) -> QueueHeartbeatResult:
        del lease_seconds
        touched: set[str] = set()
        missed: set[str] = set()
        cancelled: set[str] = set()
        for job_id in job_ids:
            if not job_id:
                continue
            item = self._rows.get(job_id)
            if item is not None and item[1] == "claimed" and item[2] == worker_id:
                touched.add(job_id)
                if job_id in self.cancel_requested:
                    cancelled.add(job_id)
            else:
                missed.add(job_id)
        return QueueHeartbeatResult(
            touched_job_ids=frozenset(touched),
            missed_job_ids=frozenset(missed),
            cancel_requested_job_ids=frozenset(cancelled),
        )


class _LegacyHeartbeatQueueStore(StatefulAsyncQueueStore):
    """Async store double exposing legacy heartbeat() -> int without renew_claims."""

    def __init__(self) -> None:
        super().__init__()
        self.cancel_calls: list[str] = []
        self.request_cancel_calls: list[str] = []

    async def cancel(self, job_id: str) -> bool:
        self.cancel_calls.append(job_id)
        item = self._rows.get(job_id)
        if item is None or item[1] != "ready":
            return False
        self._rows[job_id] = (item[0], "cancelled", None)
        return True

    async def request_cancel(self, job_id: str) -> bool:
        self.request_cancel_calls.append(job_id)
        item = self._rows.get(job_id)
        return item is not None and item[1] == "claimed"


class _NoCancelQueueStore:
    """Async store double exposing request_cancel without cancel or cancel_task."""

    def __init__(self) -> None:
        self._delegate = _LegacyHeartbeatQueueStore()
        self.cancel_calls = self._delegate.cancel_calls
        self.request_cancel_calls = self._delegate.request_cancel_calls

    async def enqueue(self, entry: Any) -> Any:
        return await self._delegate.enqueue(entry)

    async def claim(
        self,
        queues: Sequence[str],
        *,
        limit: int = 1,
        worker_id: str = "worker",
        lease_seconds: float = 30.0,
    ) -> list[Any]:
        return await self._delegate.claim(queues, limit=limit, worker_id=worker_id, lease_seconds=lease_seconds)

    async def request_cancel(self, job_id: str) -> bool:
        return await self._delegate.request_cancel(job_id)

    async def aclose(self) -> None:
        await self._delegate.aclose()


class _SqlHarnessBackend(_SqlQueueBackendBase[Any, Any]):
    """Concrete _SqlQueueBackendBase subclass for unit-testing shared SQL backend behavior."""

    def __init__(self, store: Any, *, config: QueueConfig | None = None) -> None:
        self._init_base(config or QueueConfig(consumer_name="sql-harness-worker"))
        self._claim_id = self._config.consumer_name
        self._store = store
        self._sync_store = None


def _build_backend_for_cancel_test(kind: str) -> MemoryQueueBackend | _SqlHarnessBackend:
    if kind == "memory":
        return MemoryQueueBackend(QueueConfig(consumer_name="mem-worker"))
    if kind == "sql_renew":
        return _SqlHarnessBackend(_RenewClaimsQueueStore())
    return _SqlHarnessBackend(_LegacyHeartbeatQueueStore())


@pytest.mark.parametrize("backend_kind", ["memory", "sql_renew", "sql_legacy"])
async def test_queue_backend_heartbeat_and_request_cancel_contract(backend_kind: str) -> None:
    """Verify heartbeat() returns QueueHeartbeatResult and request_cancel flags active tasks."""
    backend = _build_backend_for_cancel_test(backend_kind)
    try:
        await backend.enqueue(TaskEnvelope(task_id="hb-cancel", task_name="job.cancel", lane="io"))
        await backend.enqueue(TaskEnvelope(task_id="hb-keep", task_name="job.keep", lane="io"))
        claimed = await backend.dequeue(["io"], batch_size=2)
        env_by_id = {env.task_id: env for env in claimed}
        assert set(env_by_id) == {"hb-cancel", "hb-keep"}

        assert await backend.request_cancel("missing") is False
        single_res = await backend.heartbeat(env_by_id["hb-keep"])
        assert single_res == QueueHeartbeatResult(touched_job_ids=frozenset({"hb-keep"}))

        assert await backend.request_cancel("hb-cancel") is True
        batch_res = await backend.heartbeat(["hb-cancel", "hb-keep", "missing"])
        expected_cancelled = frozenset() if backend_kind == "sql_legacy" else frozenset({"hb-cancel"})
        assert batch_res == QueueHeartbeatResult(
            touched_job_ids=frozenset({"hb-cancel", "hb-keep"}),
            missed_job_ids=frozenset({"missing"}),
            cancel_requested_job_ids=expected_cancelled,
        )

        assert await backend.ack(env_by_id["hb-cancel"]) is True
        after_ack = await backend.heartbeat(["hb-cancel", "hb-keep"])
        if backend_kind == "sql_legacy":
            assert len(after_ack.touched_job_ids) == 1
            assert len(after_ack.missed_job_ids) == 1
            assert after_ack.touched_job_ids | after_ack.missed_job_ids == frozenset({"hb-cancel", "hb-keep"})
            assert await backend.heartbeat(env_by_id["hb-cancel"]) == QueueHeartbeatResult(
                missed_job_ids=frozenset({"hb-cancel"})
            )
            assert await backend.heartbeat(env_by_id["hb-keep"]) == QueueHeartbeatResult(
                touched_job_ids=frozenset({"hb-keep"})
            )
        else:
            assert after_ack == QueueHeartbeatResult(
                touched_job_ids=frozenset({"hb-keep"}),
                missed_job_ids=frozenset({"hb-cancel"}),
                cancel_requested_job_ids=frozenset(),
            )
    finally:
        await backend.close()


@pytest.mark.parametrize(
    (
        "claim_first",
        "include_running",
        "has_cancel",
        "expected_result",
        "expected_cancel_calls",
        "expected_request_cancel_calls",
    ),
    [
        (False, False, True, True, ["job-1"], []),
        (True, False, True, False, ["job-1"], []),
        (True, True, True, True, ["job-1"], ["job-1"]),
        (False, True, True, True, ["job-1"], []),
        (True, True, False, True, [], ["job-1"]),
        (True, False, False, False, [], []),
    ],
    ids=[
        "queued-include-running-false",
        "running-include-running-false-never-calls-request-cancel",
        "running-include-running-true-falls-through-to-request-cancel",
        "queued-include-running-true-cancels-without-request-cancel",
        "no-cancel-method-include-running-true-uses-request-cancel",
        "no-cancel-method-include-running-false-returns-false",
    ],
)
async def test_sql_queue_backend_cancel_task_routing(
    claim_first: bool,
    include_running: bool,
    has_cancel: bool,
    expected_result: bool,
    expected_cancel_calls: list[str],
    expected_request_cancel_calls: list[str],
) -> None:
    """Verify _SqlQueueBackendBase.cancel_task routes between store.cancel and store.request_cancel."""
    store: _LegacyHeartbeatQueueStore | _NoCancelQueueStore = (
        _LegacyHeartbeatQueueStore() if has_cancel else _NoCancelQueueStore()
    )
    backend = _SqlHarnessBackend(store)
    try:
        await backend.enqueue(TaskEnvelope(task_id="job-1", task_name="job.work", lane="io"))
        if claim_first:
            claimed = await backend.dequeue(["io"], batch_size=1)
            assert [env.task_id for env in claimed] == ["job-1"]

        result = await backend.cancel_task("job-1", include_running=include_running)
        assert result is expected_result
        assert store.cancel_calls == expected_cancel_calls
        assert store.request_cancel_calls == expected_request_cancel_calls
    finally:
        await backend.close()


async def test_sql_queue_backend_cancel_task_skips_unfenced_request_cancel_fallback() -> None:
    """When store.cancel_task returns False, _SqlQueueBackendBase.cancel_task does not call request_cancel."""

    class _CancelTaskStore(_LegacyHeartbeatQueueStore):
        def __init__(self) -> None:
            super().__init__()
            self.cancel_task_calls: list[tuple[str, bool]] = []

        async def cancel_task(self, job_id: str, *, include_running: bool = False) -> bool:
            self.cancel_task_calls.append((job_id, include_running))
            return False

    store = _CancelTaskStore()
    backend = _SqlHarnessBackend(store)
    try:
        assert await backend.cancel_task("job-1", include_running=True) is False
        assert store.cancel_task_calls == [("job-1", True)]
        assert store.request_cancel_calls == []
    finally:
        await backend.close()


@pytest.mark.parametrize("backend_kind", ["memory", "sql_renew"])
async def test_worker_runner_cancels_running_task_on_backend_request_cancel(backend_kind: str) -> None:
    """Verify WorkerRunner cancels a running task when heartbeat returns cancel_requested_job_ids."""
    backend = _build_backend_for_cancel_test(backend_kind)
    service = QueueService(backend=backend)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task(lane="io")
    async def wait_for_cancel(ctx: TaskExecutionContext) -> str:
        started.set()
        try:
            await ctx.wait_cancelled()
            cancelled.set()
            ctx.raise_if_cancelled()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "unreachable"

    service.register(wait_for_cancel)
    runner = WorkerRunner(
        [LaneConfig(queue_name="io", concurrency=1, lane_kind="io")],
        queue_service=service,
        heartbeat_interval_seconds=0.02,
        cancel_on_claim_loss=True,
    )
    try:
        env = await service.enqueue("wait_for_cancel")
        exec_future = asyncio.create_task(runner.process_once())
        await asyncio.wait_for(started.wait(), timeout=2.0)

        assert await backend.request_cancel(env.task_id) is True
        with pytest.raises((asyncio.CancelledError, JobCancelledError)):
            await asyncio.wait_for(exec_future, timeout=2.0)
        assert cancelled.is_set()
    finally:
        await runner.stop()
        await service.close()


@pytest.mark.parametrize("settlement", ["ack", "release", "nack", "reclaim"])
async def test_memory_queue_backend_clears_cancel_requested_on_settlement_and_reclaim(
    settlement: str,
) -> None:
    """Verify MemoryQueueBackend clears _cancel_requested on ack, nack, release, and reclaim."""
    cfg = QueueConfig(
        consumer_name="mem-worker",
        visibility_timeout_seconds=0.02 if settlement == "reclaim" else 30.0,
    )
    backend = MemoryQueueBackend(cfg)
    try:
        await backend.enqueue(TaskEnvelope(task_id="mem-1", task_name="job.mem", lane="io", max_retries=2))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        env = claimed[0]

        assert await backend.cancel_task(env.task_id, include_running=False) is False
        assert await backend.request_cancel(env.task_id) is True
        flagged = await backend.heartbeat(env)
        assert flagged.cancel_requested_job_ids == frozenset({env.task_id})

        if settlement == "ack":
            assert await backend.ack(env) is True
            assert await backend.heartbeat(env) == QueueHeartbeatResult(missed_job_ids=frozenset({env.task_id}))
        elif settlement == "release":
            assert await backend.release(env) is True
            reclaimed = await backend.dequeue(["io"], batch_size=1)
            assert len(reclaimed) == 1
            assert await backend.heartbeat(reclaimed[0]) == QueueHeartbeatResult(
                touched_job_ids=frozenset({env.task_id})
            )
        elif settlement == "nack":
            assert await backend.nack(env, error="retryable") is None
            reclaimed = await backend.dequeue(["io"], batch_size=1)
            assert len(reclaimed) == 1
            assert await backend.heartbeat(reclaimed[0]) == QueueHeartbeatResult(
                touched_job_ids=frozenset({env.task_id})
            )
        else:
            await asyncio.sleep(0.03)
            reclaimed = await backend.dequeue(["io"], batch_size=1)
            assert len(reclaimed) == 1
            assert await backend.heartbeat(env) == QueueHeartbeatResult(missed_job_ids=frozenset({env.task_id}))
            assert await backend.heartbeat(reclaimed[0]) == QueueHeartbeatResult(
                touched_job_ids=frozenset({env.task_id})
            )
    finally:
        await backend.close()


async def test_memory_queue_backend_cancel_task_include_running_marks_cancel_requested() -> None:
    """Verify MemoryQueueBackend.cancel_task(..., include_running=True) marks active tasks as cancel-requested."""
    backend = MemoryQueueBackend(QueueConfig(consumer_name="mem-worker"))
    try:
        await backend.enqueue(TaskEnvelope(task_id="mem-run", task_name="job.mem", lane="io"))
        claimed = await backend.dequeue(["io"], batch_size=1)
        assert len(claimed) == 1
        assert await backend.cancel_task("mem-run", include_running=False) is False
        assert "mem-run" not in backend._cancel_requested
        assert await backend.cancel_task("mem-run", include_running=True) is True
        assert "mem-run" in backend._cancel_requested
        rec = await backend.get_task("mem-run")
        assert rec is not None
        assert rec.status == "cancelled"
    finally:
        await backend.close()


async def test_queue_service_bounded_results_cache_and_event_log_thread_safety_and_batching() -> None:
    """Verify _results_cache stays bounded at cap and QueueEventLog handles 8-thread concurrency and batching."""
    service = QueueService(backend=MemoryQueueBackend(QueueConfig()), max_results_cache=10_000)
    try:
        now = time.time()
        for idx in range(12_000):
            await execution.persist_result(
                service,
                TaskResultRecord(
                    task_id=f"res-{idx}",
                    status="completed",
                    result=idx,
                    completed_at=now,
                ),
            )
        assert len(service._results_cache) == 10_000
        assert "res-0" not in service._results_cache
        assert "res-11999" in service._results_cache
    finally:
        await service.close()

    event_log = QueueEventLog(max_events=2048)
    barrier = threading.Barrier(8)

    def _worker(worker_idx: int) -> None:
        barrier.wait(timeout=5.0)
        for item_idx in range(100):
            event_log.emit_sync(
                f"task-{worker_idx}-{item_idx}",
                "progress",
                {"worker": worker_idx, "item": item_idx},
            )
            if item_idx % 20 == 0:
                asyncio.run(event_log.list_events(limit=25))

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(_worker, idx) for idx in range(8)]
        for fut in futures:
            fut.result()

    all_events = await event_log.list_events(limit=2048)
    assert len(all_events) == 800
    assert len({evt.sequence for evt in all_events}) == 800

    persisted_calls: list[tuple[str, str]] = []

    class _RecordingEventBackend:
        async def append_event(
            self,
            task_id: str,
            event_type: str,
            payload: dict[str, Any],
            *,
            event_id: str,
            sequence: int | None,
            created_at_ms: int,
        ) -> dict[str, Any]:
            persisted_calls.append((task_id, event_type))
            return {"sequence": len(persisted_calls)}

    disabled_log = QueueEventLog(backend=_RecordingEventBackend(), persist_events=False)
    await disabled_log.emit("t-skip", "started", {})
    assert persisted_calls == []

    batched_log = QueueEventLog(backend=_RecordingEventBackend(), persist_events=True, persist_batch_size=3)
    await batched_log.emit("t-b", "started", {})
    await batched_log.emit("t-b", "progress", {"step": 1})
    assert persisted_calls == []
    await batched_log.emit("t-b", "progress", {"step": 2})
    assert len(persisted_calls) == 3
    await batched_log.emit("t-b", "progress", {"step": 3})
    assert len(persisted_calls) == 3
    flushed = await batched_log.flush()
    assert flushed == 1
    assert len(persisted_calls) == 4


async def test_queue_event_log_flush_cancellation_requeues_and_aclose_flushes() -> None:
    """QueueEventLog.flush re-queues remaining events in order on cancellation, and aclose flushes them."""
    persisted: list[str] = []
    second_started = asyncio.Event()
    block_second = True

    class _GatedBackend:
        async def append_event(
            self,
            task_id: str,
            event_type: str,
            payload: dict[str, Any],
            *,
            event_id: str,
            sequence: int | None,
            created_at_ms: int,
        ) -> dict[str, Any]:
            del task_id, payload, event_id, sequence, created_at_ms
            if block_second and event_type == "e2":
                second_started.set()
                await asyncio.Event().wait()
            persisted.append(event_type)
            return {"sequence": len(persisted)}

    log = QueueEventLog(backend=_GatedBackend(), persist_events=True, persist_batch_size=10)
    await log.emit("t1", "e1", {})
    await log.emit("t1", "e2", {})
    await log.emit("t1", "e3", {})

    flush_task = asyncio.create_task(log.flush())
    await asyncio.wait_for(second_started.wait(), timeout=2.0)
    await log.emit("t1", "e4", {})
    flush_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await flush_task

    assert persisted == ["e1"]
    block_second = False
    await log.aclose()
    assert persisted == ["e1", "e2", "e3", "e4"]
