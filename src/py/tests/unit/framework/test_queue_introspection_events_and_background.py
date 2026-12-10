"""Unit tests for TaskExecutionContext, NonRetryableError, JobCancelledError, events, introspection, and cron."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from vertebra import Vertebra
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
)
from vertebra.server.lanes import LaneConfig, WorkerRunner


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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

    async def heartbeat(self, envelope: Any, *, lease_seconds: float | None = None) -> bool:
        del envelope, lease_seconds
        return False


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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


@pytest.mark.anyio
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
