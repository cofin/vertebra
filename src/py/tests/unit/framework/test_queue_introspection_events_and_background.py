"""Unit tests for TaskExecutionContext, NonRetryableError, JobCancelledError, events, introspection, and cron."""

import asyncio
import concurrent.futures
import inspect
import math
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import attrs
import msgspec
import pydantic
import pytest

from tests._support.broker import StatefulAsyncQueueStore
from vertebra import Vertebra
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.di import DIContext, DIRegistry, Provider, TypeDependency
from vertebra.framework.email import EmailConfig, EmailMessage, EmailPlugin, EmailReceipt, EmailService
from vertebra.framework.queues import (
    BackgroundResponse,
    CronExpression,
    CronLease,
    CronSchedule,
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
    QueueEventCapable,
    QueueIdentityCapable,
    QueueIntrospectionCapable,
    QueuePlugin,
    QueuePurgeCapable,
    QueueService,
    ScheduleConfig,
    SQLiteQueueBackend,
    Task,
    TaskDef,
    TaskEnvelope,
    TaskExecutionContext,
    TaskIdentityError,
    TaskIdentityTooLargeError,
    TaskLane,
    TaskResult,
    TaskRetryPolicy,
    arguments_identity,
    beat,
    clear_task_registry,
    discover_tasks,
    format_sse_event,
    get_current_task_context,
    get_default_queue_service,
    get_scheduled_tasks,
    get_task_registry,
    job_cancelled,
    load_task_modules,
    non_retryable,
    publish_task_event,
    publish_task_log,
    publish_task_progress,
    require_current_task_context,
    reset_default_queue_service,
    set_default_queue_service,
    task,
    task_identity,
)
from vertebra.framework.queues.backends.core import SharedQueueBackend
from vertebra.framework.queues.backends.duckdb import DuckDBQueueBackend
from vertebra.framework.queues.backends.oracle import OracleQueueBackend
from vertebra.framework.queues.backends.postgres import PostgreSQLQueueBackend
from vertebra.framework.queues.backends.redis import RedisQueueBackend
from vertebra.framework.queues.backends.spanner import SpannerQueueBackend
from vertebra.framework.queues.backends.sql import _SqlQueueBackendBase
from vertebra.framework.queues.backends.valkey import ValkeyQueueBackend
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
from vertebra.framework.queues.service import core as queue_service_core
from vertebra.framework.queues.service import execution, identity
from vertebra.framework.realtime.channels import ChannelBus
from vertebra.framework.routing.procedures import ProcedureRouter, mutation, query
from vertebra.framework.stores import KeyValueStore, NamespacedStore
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, LaneConfig, WorkerRunner
from vertebra.typing import ImproperConfigurationError, UnsupportedBackendError
from vertebra.utils.module_loader import import_string as real_import_string
from vertebra.utils.serializers import decode_json, encode_json_bytes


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


class _RecordingMemoryQueueBackend(MemoryQueueBackend):
    """Memory queue backend subclass that records close calls."""

    def __init__(self, config: QueueConfig | None = None) -> None:
        super().__init__(config)
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


class _GreetingPrefix:
    """Test DI value for declarative task injection."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix


@pytest.mark.parametrize(
    ("config", "state_key", "dependency_key"),
    [
        (None, QUEUE_SERVICE_STATE_KEY, "queue_service"),
        (QueueConfig(backend_url="memory://"), QUEUE_SERVICE_STATE_KEY, "queue_service"),
        (QueueBackendSettings(kind="memory"), "custom_queue_state", "custom_queue_dep"),
    ],
)
async def test_queue_plugin_registers_state_dependency_and_registry(
    config: QueueConfig | QueueBackendSettings | None,
    state_key: str,
    dependency_key: str,
) -> None:
    """QueuePlugin binds a memory QueueService by default and registers state, DI, and plugin lookup."""
    plugin = QueuePlugin(config, state_key=state_key, dependency_key=dependency_key)
    app = Vertebra(plugins=[plugin])

    service = app.state[state_key]
    assert service is plugin.service
    assert isinstance(service, QueueService)
    assert isinstance(service.backend, MemoryQueueBackend)
    assert dependency_key in app.dependencies
    assert dependency_key in app.dependency_registry.providers

    provider = app.dependency_registry.providers[dependency_key]
    assert isinstance(provider, Provider)
    assert provider.scope == "app"
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync(dependency_key) is service
    assert app.plugins.get(QueuePlugin) is plugin

    await app.shutdown()


async def test_queue_plugin_reuses_prebuilt_service_and_respects_existing_dependency() -> None:
    """QueuePlugin reuses a pre-built QueueService verbatim and preserves explicit dependency overrides."""
    prebuilt = QueueService(QueueConfig(backend_url="memory://"))
    override_service = QueueService(QueueConfig(backend_url="memory://"))

    def _override_queue() -> QueueService:
        return override_service

    plugin = QueuePlugin(queue_service=prebuilt)
    app = Vertebra(
        dependencies={"queue_service": Provider(_override_queue, sync_to_thread=False)},
        plugins=[plugin],
    )

    assert plugin.service is prebuilt
    assert app.state[QUEUE_SERVICE_STATE_KEY] is prebuilt
    assert app.dependencies["queue_service"].fn is _override_queue
    assert app.dependency_registry.providers["queue_service"].fn is _override_queue
    with (
        DIContext(app.dependency_registry, "request", parent=app.dependency_context, allow_lazy_seeds=True) as req_ctx,
        DIContext(app.dependency_registry, "handler", parent=req_ctx, allow_lazy_seeds=True) as ctx,
    ):
        assert ctx.solve_sync("queue_service") is override_service

    await app.shutdown()
    await override_service.close()


async def test_queue_plugin_shutdown_awaits_queue_service_close() -> None:
    """Application shutdown awaits QueueService.close registered by QueuePlugin."""
    backend = _RecordingMemoryQueueBackend(QueueConfig(backend_url="memory://"))
    service = QueueService(QueueConfig(backend_url="memory://"), backend=backend)
    app = Vertebra(plugins=[QueuePlugin(queue_service=service)])

    assert backend.close_calls == 0
    await app.shutdown()
    assert backend.close_calls == 1


async def test_queue_and_email_plugin_composition_enqueues_and_drains() -> None:
    """EmailPlugin automatically binds to QueuePlugin's QueueService and delivers queued emails."""
    queue_plugin = QueuePlugin()
    email_plugin = EmailPlugin(EmailConfig(default_from="noreply@vertebra.test"))
    app = Vertebra(plugins=[queue_plugin, email_plugin])

    queue_service = app.state[QUEUE_SERVICE_STATE_KEY]
    email_service = app.state["email_service"]

    assert isinstance(queue_service, QueueService)
    assert isinstance(email_service, EmailService)
    assert email_service.queue_service is queue_service
    assert app.dependency_context is not None
    assert app.dependency_context.solve_sync("queue_service") is queue_service
    assert app.dependency_context.solve_sync(QueueService) is queue_service
    assert app.dependency_context.solve_sync("email_service") is email_service
    assert app.dependency_context.solve_sync(EmailService) is email_service
    assert app.plugins.get(QueuePlugin) is queue_plugin
    assert app.plugins.get(EmailPlugin) is email_plugin

    envelope = await email_service.enqueue(
        EmailMessage(
            subject="Plugin Composed Email",
            to=("recipient@vertebra.test",),
            text_body="Delivered via QueuePlugin",
        )
    )
    assert envelope.task_name == "vertebra.email.send"
    assert len(email_service.outbox) == 0

    drained = await queue_service.drain_once(lanes=("io",))
    assert len(drained) == 1
    assert len(email_service.outbox) == 1
    assert email_service.outbox[0].subject == "Plugin Composed Email"
    assert email_service.outbox[0].from_email == "noreply@vertebra.test"

    await app.shutdown()


async def test_queue_plugin_declarative_tasks_inject_app_dependencies() -> None:
    """QueuePlugin(tasks=[...]) registers @task functions and binds app DI for task execution."""
    observed: list[str] = []

    @task(lane="io")
    async def format_greeting(user: str, cfg: TypeDependency[_GreetingPrefix]) -> str:
        rendered = f"{cfg.prefix}:{user}"
        observed.append(rendered)
        return rendered

    plugin = QueuePlugin(tasks=[format_greeting])
    app = Vertebra(
        dependencies={_GreetingPrefix: Provider.value(_GreetingPrefix("hello"), key=_GreetingPrefix, scope="app")},
        plugins=[plugin],
    )

    await plugin.service.enqueue("format_greeting", "alice")
    results = await plugin.service.drain_once(lanes=("io",))
    assert results == ["hello:alice"]
    assert observed == ["hello:alice"]
    await app.shutdown()


def test_queue_plugin_refuses_a_second_application() -> None:
    """A plugin that bound its service to one application's dependencies cannot be registered on another."""
    plugin = QueuePlugin()
    first = Vertebra(plugins=[plugin])
    assert plugin.service.di_registry is first.dependency_registry
    with pytest.raises(ImproperConfigurationError, match="one plugin per application"):
        Vertebra(plugins=[plugin])
    assert plugin.service.di_registry is first.dependency_registry


def test_queue_plugin_keeps_a_caller_bound_service() -> None:
    """A QueueService the caller bound to its own registry keeps that binding."""
    owner = Vertebra()
    service = QueueService(config=QueueConfig())
    service.bind_di(owner.dependency_registry, owner.dependency_context)
    Vertebra(plugins=[QueuePlugin(queue_service=service)])
    assert service.di_registry is owner.dependency_registry


@pytest.mark.parametrize(
    "config",
    [
        QueueBackendSettings(kind="memory"),
        QueueBackendSettings(kind=cast("Any", "MEMORY")),
        QueueConfig(backend_url=""),
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend_url="MEMORY://"),
    ],
)
def test_queue_service_build_backend_memory_variants(
    config: QueueConfig | QueueBackendSettings,
) -> None:
    """QueueService._build_backend constructs MemoryQueueBackend for memory kind and empty or memory URLs."""
    backend = QueueService._build_backend(config)
    assert type(backend) is MemoryQueueBackend


@pytest.mark.parametrize(
    ("kind", "expected_cls", "expects_kwarg"),
    [
        ("shm", SharedQueueBackend, True),
        ("SHM", SharedQueueBackend, True),
        ("redis", RedisQueueBackend, False),
        ("valkey", ValkeyQueueBackend, False),
        ("postgres", PostgreSQLQueueBackend, False),
        ("postgresql", PostgreSQLQueueBackend, False),
        ("PostgreSQL", PostgreSQLQueueBackend, False),
        ("oracle", OracleQueueBackend, False),
        ("duckdb", DuckDBQueueBackend, False),
        ("spanner", SpannerQueueBackend, False),
        ("spanner+googlesql", SpannerQueueBackend, False),
        ("spangres", SpannerQueueBackend, False),
        ("spanner+spangres", SpannerQueueBackend, False),
        ("Spanner+Spangres", SpannerQueueBackend, False),
    ],
)
def test_queue_service_build_backend_resolves_kind_aliases(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    expected_cls: type[Any],
    expects_kwarg: bool,
) -> None:
    """QueueService._build_backend resolves every QueueBackendSettings.kind alias case-insensitively."""
    captured: list[tuple[type[Any], tuple[Any, ...], dict[str, Any]]] = []
    sentinel = object()

    def _recording_import(dotted_path: str) -> Any:
        resolved = real_import_string(dotted_path)

        def _factory(*args: Any, **kwargs: Any) -> Any:
            captured.append((resolved, args, kwargs))
            return sentinel

        return _factory

    monkeypatch.setattr(queue_service_core, "import_string", _recording_import)
    config = QueueBackendSettings(kind=cast("Any", kind))
    result = QueueService._build_backend(config)

    assert result is sentinel
    assert len(captured) == 1
    resolved_cls, args, kwargs = captured[0]
    assert resolved_cls is expected_cls
    if expects_kwarg:
        assert args == ()
        assert kwargs == {"config": config}
    else:
        assert args == (config,)
        assert kwargs == {}


@pytest.mark.parametrize(
    ("backend_url", "expected_cls", "expects_kwarg"),
    [
        ("shm://test-ring", SharedQueueBackend, True),
        ("SHM://test-ring", SharedQueueBackend, True),
        ("redis://localhost:6379/0", RedisQueueBackend, False),
        ("rediss://localhost:6379/0", RedisQueueBackend, False),
        ("valkey://localhost:6379/0", ValkeyQueueBackend, False),
        ("valkeys://localhost:6379/0", ValkeyQueueBackend, False),
        ("postgres://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("postgresql://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("POSTGRESQL://user:pass@localhost/db", PostgreSQLQueueBackend, False),
        ("oracle://user:pass@localhost:1521/orcl", OracleQueueBackend, False),
        ("duckdb:///:memory:", DuckDBQueueBackend, False),
        ("spanner://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spanner+googlesql://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spangres://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
        ("spanner+spangres://projects/p/instances/i/databases/d", SpannerQueueBackend, False),
    ],
)
def test_queue_service_build_backend_resolves_scheme_aliases(
    monkeypatch: pytest.MonkeyPatch,
    backend_url: str,
    expected_cls: type[Any],
    expects_kwarg: bool,
) -> None:
    """QueueService._build_backend resolves every QueueConfig URL scheme alias."""
    captured: list[tuple[type[Any], tuple[Any, ...], dict[str, Any]]] = []
    sentinel = object()

    def _recording_import(dotted_path: str) -> Any:
        resolved = real_import_string(dotted_path)

        def _factory(*args: Any, **kwargs: Any) -> Any:
            captured.append((resolved, args, kwargs))
            return sentinel

        return _factory

    monkeypatch.setattr(queue_service_core, "import_string", _recording_import)
    config = QueueConfig(backend_url=backend_url)
    result = QueueService._build_backend(config)

    assert result is sentinel
    assert len(captured) == 1
    resolved_cls, args, kwargs = captured[0]
    assert resolved_cls is expected_cls
    if expects_kwarg:
        assert args == ()
        assert kwargs == {"config": config}
    else:
        assert args == (config,)
        assert kwargs == {}


@pytest.mark.parametrize(
    ("config", "expected_message"),
    [
        (QueueBackendSettings(kind=cast("Any", "kafka")), "Unsupported queue backend kind: 'kafka'"),
        (QueueBackendSettings(kind=cast("Any", "KAFKA")), "Unsupported queue backend kind: 'kafka'"),
        (QueueBackendSettings(kind=cast("Any", "rediss")), "Unsupported queue backend kind: 'rediss'"),
        (QueueConfig(backend_url="kafka://localhost:9092"), "Unsupported queue backend URL scheme: 'kafka'"),
        (QueueConfig(backend_url="KAFKA://localhost:9092"), "Unsupported queue backend URL scheme: 'kafka'"),
    ],
)
def test_queue_service_build_backend_rejects_unknown_kind_and_scheme(
    config: QueueConfig | QueueBackendSettings,
    expected_message: str,
) -> None:
    """QueueService._build_backend raises UnsupportedBackendError with exact text for unknown kinds and schemes."""
    with pytest.raises(UnsupportedBackendError) as exc_info:
        QueueService._build_backend(config)
    assert str(exc_info.value) == expected_message


async def test_queues_channels_stores_email_and_procedures() -> None:
    """Verify QueueService, ChannelsBackend, NamespacedStore, EmailService, and ProcedureRouter."""
    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    queue_backend = cast("SharedQueueBackend", qsvc.backend)

    async def compute_square(n: int) -> int:
        return n * n

    try:
        qsvc.register(task(lane="cpu")(compute_square))
        env = await qsvc.enqueue("compute_square", 9)
        assert env.lane == "cpu"
        assert await qsvc.drain_once() == [81]
    finally:
        await queue_backend.close()
        queue_backend.unlink()

    bus = ChannelBus(history=5)
    await bus.on_startup()
    await bus.publish(b"evt", ["orders"])
    assert await bus.get_history("orders") == [b"evt"]
    await bus.on_shutdown()

    kv = KeyValueStore()
    ns = NamespacedStore(kv, "tenant-a")
    await ns.set("token", b"xyz")
    assert await ns.get("token") == b"xyz"

    esvc = EmailService()
    receipt = await esvc.send(
        EmailMessage(subject="Welcome", to=("user@example.com",), from_email="noreply@example.com", text_body="Hello")
    )
    assert isinstance(receipt, EmailReceipt)
    assert receipt.message_id == "msg-1"
    assert len(esvc.outbox) == 1

    router = ProcedureRouter()

    @query()
    async def get_version() -> str:
        return "0.1.0"

    @mutation()
    def double_value(val: int) -> int:
        return val * 2

    router.register(get_version)
    router.register(double_value)
    assert await router.call("get_version") == "0.1.0"
    assert await router.call("double_value", 21) == 42


async def test_queue_and_email_backend_validation_and_policies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify UnsupportedBackendError enforcement, QueueService retries/cron, and EmailService dispatch."""
    with pytest.raises(UnsupportedBackendError, match="Unsupported queue backend URL scheme"):
        QueueService(QueueConfig(backend_url="amqp://localhost:5672"))

    qsvc = QueueService(QueueBackendSettings(kind="shm", dsn=f"shm://vtb-q-{uuid.uuid4().hex[:12]}"))
    backend = cast("SharedQueueBackend", qsvc.backend)
    try:
        attempts = 0

        async def flaky_task() -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 2:
                msg = "transient failure"
                raise RuntimeError(msg)
            return "success"

        qsvc.register(task(retry=TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.0))(flaky_task))
        await qsvc.enqueue("flaky_task")
        assert await qsvc.run_next() == "success"
        assert attempts == 2

        cron_ran = False

        def daily_report() -> str:
            nonlocal cron_ran
            cron_ran = True
            return "report_done"

        qsvc.register(task(cron=CronSchedule(expression="15 10 * * *"))(daily_report))
        due_results = await qsvc.run_due_schedules(minute=15, hour=10)
        assert due_results == ["report_done"]
        assert cron_ran is True

        not_due_results = await qsvc.run_due_schedules(minute=16, hour=10)
        assert not_due_results == []
    finally:
        await backend.close()
        backend.unlink()

    with pytest.raises(UnsupportedBackendError, match="Unsupported email backend"):
        EmailService(EmailConfig(backend=cast("Any", "unknown-provider")))

    mem_svc = EmailService(EmailConfig(backend="memory"))
    receipt = await mem_svc.send(
        EmailMessage(subject="Test", to=("user@example.com",), from_email="bot@example.com", text_body="Hello")
    )
    assert isinstance(receipt, EmailReceipt)
    assert receipt.message_id == "msg-1"
    assert len(mem_svc.outbox) == 1

    sent_messages: list[Any] = []

    class MockSMTP:
        def __init__(self, host: str, port: int, timeout: float = 10.0) -> None:
            self.host = host
            self.port = port
            self.timeout = timeout

        def __enter__(self) -> "MockSMTP":
            return self

        def __exit__(self, *args: Any) -> None:
            pass

        def ehlo(self) -> None:
            pass

        def noop(self) -> tuple[int, bytes]:
            return (250, b"ok")

        def quit(self) -> None:
            pass

        def send_message(self, msg: Any, **_kwargs: Any) -> dict[str, Any]:
            sent_messages.append(msg)
            return {}

    monkeypatch.setattr("smtplib.SMTP", MockSMTP)
    smtp_svc = EmailService(EmailConfig(backend="smtp", smtp_host="127.0.0.1", smtp_port=2525, use_starttls=False))
    smtp_receipt = await smtp_svc.send(
        EmailMessage(
            subject="Invoice",
            to=("client@example.com",),
            from_email="billing@example.com",
            text_body="Here is invoice",
            html_body="<p>Invoice</p>",
        )
    )
    assert isinstance(smtp_receipt, EmailReceipt)
    assert smtp_receipt.message_id.startswith("<") and smtp_receipt.message_id.endswith(">")
    assert len(sent_messages) == 1
    assert sent_messages[0]["Subject"] == "Invoice"


class _AppConfig:
    """Test DI service class for uniqueness identity tests."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix


_UNUSED_APP_CONFIG = _AppConfig("unused")


@pytest.fixture
def _isolate_global_registry() -> Iterator[None]:
    """Snapshot and restore global task registry around task API and discovery tests."""
    snapshot = get_task_registry()
    clear_task_registry()
    try:
        yield
    finally:
        clear_task_registry()
        for existing in snapshot.values():
            task(
                existing.name,
                lane=existing.lane,
                queue=existing.queue,
                priority=existing.priority,
                retry_policy=existing.retry_policy,
                cron=existing.cron,
                interval=existing.interval,
                timeout_seconds=existing.timeout_seconds,
                expires_in=existing.expires_in,
                key=existing.key,
                unique_by=existing.unique_by,
                unique_until=existing.unique_until,
                sync_to_thread=existing.sync_to_thread,
            )(existing.fn)


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_task_decorator_forms_direct_call_and_thread_offload() -> None:
    """Verify bare, named, and configured @task decorators return callable Task instances with TaskDef parity."""

    @task
    async def bare_async(x: int) -> int:
        return x + 1

    @task("custom.multiply", lane="cpu", queue="math", priority=5, retries=4, timeout=12.5)
    def sync_offload(a: int, b: int) -> tuple[int, int]:
        return a * b, threading.get_ident()

    @task(name="sync.inline", sync_to_thread=False)
    def sync_inline(val: str) -> tuple[str, int]:
        return val.upper(), threading.get_ident()

    assert isinstance(bare_async, Task)
    assert isinstance(bare_async.__vertebra_task__, TaskDef)
    assert bare_async.name == "bare_async"
    assert await bare_async(41) == 42

    caller_tid = threading.get_ident()
    product, worker_tid = await sync_offload(6, 7)
    assert product == 42
    assert worker_tid != caller_tid
    assert sync_offload.name == "custom.multiply"
    assert sync_offload.lane == "cpu"
    assert sync_offload.queue == "math"
    assert sync_offload.priority == 5
    assert sync_offload.retries == 4
    assert sync_offload.timeout == 12.5
    assert sync_offload.timeout_seconds == 12.5

    upper_val, inline_tid = await sync_inline("ok")
    assert upper_val == "OK"
    assert inline_tid == caller_tid

    registry = get_task_registry()
    assert {"bare_async", "custom.multiply", "sync.inline"} <= set(registry)


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_task_enqueue_aenqueue_enqueue_sync_using_and_wait() -> None:
    """Verify Task.enqueue, aenqueue, enqueue_sync, immutable using() clones, and TaskResult.wait()."""
    service = QueueService(QueueConfig(backend_url="memory://"))
    token = set_default_queue_service(service)
    try:
        assert get_default_queue_service() is service

        @task(lane="io", queue="default", priority=1)
        async def compute_label(item: str, key: str = "k") -> str:
            return f"{item}:{key}"

        res_async = await compute_label.enqueue("alpha", key="user-key")
        assert isinstance(res_async, TaskResult)
        assert res_async.id == res_async.task_id
        assert res_async.task_name == "compute_label"
        assert res_async.envelope.priority == 1
        assert res_async.envelope.queue == "default"

        cloned = compute_label.using(lane="cpu", queue="priority-q", priority=9, retries=5)
        assert compute_label.lane == "io"
        assert compute_label.priority == 1
        assert cloned.lane == "cpu"
        assert cloned.queue == "priority-q"
        assert cloned.priority == 9
        assert cloned.retries == 5

        res_cloned = await cloned.aenqueue("beta", key="override-arg")
        assert res_cloned.envelope.lane == "cpu"
        assert res_cloned.envelope.queue == "priority-q"
        assert res_cloned.envelope.priority == 9
        assert res_cloned.envelope.max_retries == 5

        res_sync = compute_label.enqueue_sync("gamma")
        assert res_sync.envelope.task_name == "compute_label"

        waiter = asyncio.create_task(res_async.wait(timeout=2.0, poll_interval=0.01))
        await asyncio.sleep(0.01)
        drained = await service.drain_once()
        assert len(drained) == 3
        assert await waiter == "alpha:user-key"
        assert res_async.status == "completed"
        assert res_async.result == "alpha:user-key"
        assert res_async.error is None
        assert res_async.record is not None

        assert await res_cloned.wait(timeout=1.0) == "beta:override-arg"
        assert await res_sync.wait(timeout=1.0) == "gamma:k"
    finally:
        reset_default_queue_service(token, clear_process_default=True)
        await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
def test_discover_tasks_and_load_task_modules(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify load_task_modules, discover_tasks, and get_scheduled_tasks discover nested @task modules."""
    pkg_root = tmp_path / "demo_jobs_pkg"
    (pkg_root / "jobs").mkdir(parents=True)
    (pkg_root / "billing").mkdir(parents=True)
    (pkg_root / "__init__.py").write_text("", encoding="utf-8")
    (pkg_root / "jobs" / "__init__.py").write_text("", encoding="utf-8")
    (pkg_root / "jobs" / "reports.py").write_text(
        "from vertebra.framework.queues import task\n"
        "@task('demo.daily_report', cron='@daily')\n"
        "async def daily_report() -> str:\n"
        "    return 'ok'\n",
        encoding="utf-8",
    )
    (pkg_root / "billing" / "__init__.py").write_text("", encoding="utf-8")
    (pkg_root / "billing" / "jobs.py").write_text(
        "from vertebra.framework.queues import task\n"
        "@task('demo.charge_card', interval=60.0)\n"
        "async def charge_card(amount: int) -> int:\n"
        "    return amount\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    discovered = discover_tasks("demo_jobs_pkg", subpackage="jobs")
    names = {item.name for item in discovered}
    assert names == {"demo.daily_report", "demo.charge_card"}

    scheduled = get_scheduled_tasks()
    assert {item.name for item in scheduled} == {"demo.daily_report", "demo.charge_card"}
    by_name = {item.name: item for item in scheduled}
    assert isinstance(by_name["demo.daily_report"].schedule, ScheduleConfig)
    assert by_name["demo.daily_report"].schedule.cron == "@daily"
    assert by_name["demo.charge_card"].schedule is not None
    assert by_name["demo.charge_card"].schedule.interval == 60.0

    reloaded = load_task_modules(["demo_jobs_pkg.jobs.reports"], force_reload=True)
    assert [item.name for item in reloaded] == ["demo.daily_report"]


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_unique_by_arguments_excludes_di_and_respects_unique_until() -> None:
    """Verify unique_by='arguments' excludes DI params, validates JSON, and enforces terminal vs forever."""
    registry = DIRegistry("queue-unique", [Provider.value(_AppConfig("v1"), key=_AppConfig, scope="app")])
    service = QueueService(QueueConfig(backend_url="memory://"), di_registry=registry)

    @task(lane="io", unique_by="arguments", unique_until="terminal")
    async def dedup_terminal(a: int, b: str = "x", cfg: TypeDependency[_AppConfig] = _UNUSED_APP_CONFIG) -> str:
        return f"{cfg.prefix}:{a}:{b}"

    @task(lane="io", unique_by="arguments", unique_until="forever")
    async def dedup_forever(item_id: int, cfg: TypeDependency[_AppConfig] = _UNUSED_APP_CONFIG) -> str:
        return f"{cfg.prefix}:{item_id}"

    @task(lane="io", unique_by="task", unique_until="terminal")
    async def dedup_singleton(step: str) -> str:
        return step

    service.register(dedup_terminal)
    service.register(dedup_forever)
    service.register(dedup_singleton)

    key_pos = arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (1,), {})
    key_kw = arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (), {"a": 1, "b": "x"})
    assert key_pos == key_kw
    assert key_pos.startswith("vtb:u:v1:arguments:")
    assert task_identity("dedup_singleton").startswith("vtb:u:v1:task:")

    with pytest.raises(TaskIdentityError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (math.nan,), {})
    with pytest.raises(TaskIdentityError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (math.inf,), {})
    with pytest.raises(TaskIdentityError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (-math.inf,), {})
    with pytest.raises(TaskIdentityError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, ({"nested": [math.nan]},), {})
    with pytest.raises(TaskIdentityError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (object(),), {})
    with pytest.raises(TaskIdentityTooLargeError):
        arguments_identity("dedup_terminal", dedup_terminal.payload_signature, (1, "a" * 200), {}, max_bytes=32)

    key_dict_a = arguments_identity("dedup_terminal", dedup_terminal.payload_signature, ({"z": 1, "a": 2},), {})
    key_dict_b = arguments_identity("dedup_terminal", dedup_terminal.payload_signature, ({"a": 2, "z": 1},), {})
    assert key_dict_a == key_dict_b

    e1 = await service.enqueue("dedup_terminal", 1)
    e2 = await service.enqueue("dedup_terminal", a=1, b="x")
    assert e1.task_id == e2.task_id
    assert await service.drain_once() == ["v1:1:x"]

    e3 = await service.enqueue("dedup_terminal", 1)
    assert e3.task_id != e1.task_id
    assert await service.drain_once() == ["v1:1:x"]

    f1 = await service.enqueue("dedup_forever", 7)
    assert await service.drain_once() == ["v1:7"]
    assert await service.purge_terminal() >= 1
    f2 = await service.enqueue("dedup_forever", item_id=7)
    assert f2.task_id == f1.task_id
    assert await service.drain_once() == []

    s1 = await service.enqueue("dedup_singleton", "first")
    s2 = await service.enqueue("dedup_singleton", "second")
    assert s1.task_id == s2.task_id
    assert await service.drain_once() == ["first"]
    await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_sqlite_backend_registration_and_legacy_envelope_decode() -> None:
    """Verify sqlite backend registration via QueueConfig/QueueBackendSettings and 12-element envelope compatibility."""
    service = QueueService(QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")))
    backend_obj: Any = service.backend
    assert isinstance(backend_obj, SQLiteQueueBackend)
    assert isinstance(backend_obj, QueueIntrospectionCapable)
    assert isinstance(backend_obj, QueueControlCapable)
    assert isinstance(backend_obj, QueuePurgeCapable)
    assert isinstance(backend_obj, QueueIdentityCapable)
    assert isinstance(backend_obj, QueueEventCapable)

    mem_backend: Any = MemoryQueueBackend()
    assert isinstance(mem_backend, QueueIntrospectionCapable)
    assert isinstance(mem_backend, QueueControlCapable)
    assert isinstance(mem_backend, QueuePurgeCapable)
    assert isinstance(mem_backend, QueueIdentityCapable)

    @task(lane="io", queue="emails", priority=3)
    async def send_welcome(user: str) -> dict[str, str]:
        return {"sent": user}

    service.register(send_welcome)
    res = await send_welcome.using(service=service).enqueue("alice")
    assert await service.run_next() == {"sent": "alice"}

    fetched = await service.get_task(res.task_id)
    assert fetched is not None
    assert fetched.status == "completed"
    assert fetched.result == {"sent": "alice"}

    stats = await service.get_statistics()
    assert stats.completed == 1
    assert stats.total == 1

    url_service = QueueService(QueueConfig(backend_url="sqlite:///:memory:"))
    assert isinstance(url_service.backend, SQLiteQueueBackend)
    await url_service.close()
    await service.close()

    legacy_12_tuple = [
        "tid-legacy",
        "legacy_task",
        "io",
        [1, 2],
        {"k": "v"},
        1,
        3,
        100.0,
        None,
        None,
        None,
        None,
    ]
    decoded = msgspec.convert(decode_json(encode_json_bytes(legacy_12_tuple)), type=TaskEnvelope)
    assert decoded.task_id == "tid-legacy"
    assert decoded.priority == 0
    assert decoded.queue is None
    assert decoded.expires_at is None
    assert TaskRetryPolicy().max_retries == 3


@pytest.mark.parametrize("cleanup", ["terminal", "sync_rollback", "async_rollback"])
@pytest.mark.usefixtures("_isolate_global_registry")
async def test_late_cleanup_preserves_the_current_identity_owner(cleanup: str) -> None:
    """A delayed cleanup from a previous attempt cannot evict a later owner."""
    service = QueueService(backend=MemoryQueueBackend())

    @task(unique_by="task")
    async def unique_work() -> None:
        pass

    try:
        service.register(unique_work)
        previous = await service.enqueue("unique_work", key="once")
        await service.run_next()
        current = await service.enqueue("unique_work", key="once")
        assert current.task_id != previous.task_id
        if cleanup == "terminal":
            await identity.release_terminal_identity(service, previous.task_id, envelope=previous)
        elif cleanup == "sync_rollback":
            identity.rollback_reservation_sync(service, "once", previous.task_id)
        else:
            await identity.rollback_reservation_async(service, "once", previous.task_id)
        duplicate = await service.enqueue("unique_work", key="once")
        assert duplicate.task_id == current.task_id
    finally:
        await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_cancellation_before_reservation_returns_releases_unqueued_identity() -> None:
    """A committed reservation must not prevent retry when its caller is cancelled."""
    reserved = asyncio.Event()

    class PausedBackend(MemoryQueueBackend):
        __slots__ = ()

        async def reserve_identity(self, key: str, task_id: str, *, ttl_seconds: float | None = None) -> bool:
            acquired = await super().reserve_identity(key, task_id, ttl_seconds=ttl_seconds)
            if not reserved.is_set():
                reserved.set()
                await asyncio.Event().wait()
            return acquired

    @task(unique_by="task")
    async def unique_work() -> int:
        return 42

    backend = PausedBackend()
    service = QueueService(backend=backend)
    try:
        service.register(unique_work)
        async with asyncio.timeout(5):
            producer = asyncio.create_task(service.enqueue("unique_work", key="once"))
            await reserved.wait()
            producer.cancel()
            with pytest.raises(asyncio.CancelledError):
                await producer
        assert not await backend.has_identity("once")
        await service.enqueue("unique_work", key="once")
        assert await service.run_next() == 42
    finally:
        await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_failed_sync_enqueue_releases_sqlite_reservation(monkeypatch: pytest.MonkeyPatch) -> None:
    """An insertion error cannot leave a permanent reservation for a missing job."""
    backend = SQLiteQueueBackend(dsn="sqlite:///:memory:")
    service = QueueService(backend=backend)

    @task(unique_by="task")
    async def unique_work() -> None:
        pass

    def fail_insert(self: SQLiteQueueBackend, envelope: TaskEnvelope) -> TaskEnvelope:
        msg = "insert failed"
        raise RuntimeError(msg)

    try:
        service.register(unique_work)
        with monkeypatch.context() as patch:
            patch.setattr(SQLiteQueueBackend, "enqueue_sync", fail_insert)
            with pytest.raises(RuntimeError, match="insert failed"):
                service.enqueue_sync("unique_work", key="once")
        assert not await backend.has_identity("once")
        accepted = service.enqueue_sync("unique_work", key="once")
        record = await service.get_task(accepted.task_id)
        assert record is not None
        assert record.task_id == accepted.task_id
    finally:
        await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_sql_service_persists_task_name_and_finds_reservations() -> None:
    """The SQL queue adapter binds the owner and task name required by the store."""
    store = StatefulAsyncQueueStore()
    service = QueueService(QueueBackendSettings(kind="postgres", store=store))

    @task(unique_by="task")
    async def unique_work() -> None:
        pass

    try:
        service.register(unique_work)
        envelope = await service.enqueue("unique_work", key="once")
        reservation = await store.get_reservation("once")
        assert reservation is not None
        assert (reservation.job_id, reservation.task_name) == (envelope.task_id, "unique_work")
        assert isinstance(service.backend, QueueIdentityCapable)
        assert await service.backend.has_identity("once")
    finally:
        await service.close()


@pytest.mark.usefixtures("_isolate_global_registry")
async def test_enqueue_sync_reserves_sqlite_identity_and_emits_enqueued_event(tmp_path: Path) -> None:
    """Verify enqueue_sync invokes sync backend identity reservation and records the enqueued event."""
    db_file = tmp_path / "sync_identity.db"
    cfg = QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn=f"sqlite:///{db_file}"))
    svc_a = QueueService(cfg)
    svc_b = QueueService(cfg)

    @task(lane="io", unique_by="arguments", unique_until="terminal")
    async def sync_unique_job(item: str) -> str:
        return f"done:{item}"

    svc_a.register(sync_unique_job)
    svc_b.register(sync_unique_job)

    env_a = svc_a.enqueue_sync("sync_unique_job", "order-1")
    events_a = await svc_a.list_events(env_a.task_id, event_type="enqueued")
    assert len(events_a) == 1
    assert events_a[0].task_name == "sync_unique_job"

    env_b = svc_b.enqueue_sync("sync_unique_job", "order-1")
    assert env_b.idempotency_key == env_a.idempotency_key
    stats = await svc_a.get_statistics()
    assert stats.total == 1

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
@pytest.mark.usefixtures("_isolate_global_registry")
async def test_protocol_backed_identity_and_control_dispatch(config: QueueConfig) -> None:
    """Verify uniqueness reservation, terminal reset, cancel_task, and retry_task dispatch via protocols."""
    service = QueueService(config)
    assert isinstance(service.backend, QueueIdentityCapable)
    assert isinstance(service.backend, QueueControlCapable)

    @task(lane="io", unique_by="arguments", unique_until="terminal")
    async def process_unique(item: str) -> str:
        return f"processed:{item}"

    service.register(process_unique)

    first = await service.enqueue("process_unique", "order-1")
    duplicate = await service.enqueue("process_unique", "order-1")
    assert duplicate.task_id == first.task_id
    assert duplicate.idempotency_key == first.idempotency_key

    assert await service.run_next() == "processed:order-1"

    second = await service.enqueue("process_unique", "order-1")
    assert second.task_id != first.task_id

    assert await service.cancel_task(second.task_id) is True
    cancelled_rec = await service.get_task(second.task_id)
    assert cancelled_rec is not None
    assert cancelled_rec.status == "cancelled"

    third = await service.enqueue("process_unique", "order-1")
    assert third.task_id != second.task_id
    assert await service.run_next() == "processed:order-1"

    retried = await service.retry_task(second.task_id)
    assert retried is not None
    assert await service.run_next() == "processed:order-1"
    await service.close()


@dataclass(frozen=True)
class _IdentityLeaf:
    """Nested dataclass for arguments_identity normalization tests."""

    z_value: float | Decimal
    a_label: str


@dataclass(frozen=True)
class _IdentityEnvelope:
    """Outer dataclass containing nested dataclasses, dicts, and lists."""

    meta: dict[str, Any]
    leaf: _IdentityLeaf
    items: list[_IdentityLeaf]


class _IdentityStruct(msgspec.Struct):
    """Msgspec Struct payload for arguments_identity normalization tests."""

    z_value: float | Decimal
    a_label: str
    optional: int | msgspec.UnsetType = msgspec.UNSET


@attrs.define
class _IdentityAttrs:
    """Attrs payload for arguments_identity normalization tests."""

    z_value: float | Decimal
    a_label: str


class _IdentityPydantic(pydantic.BaseModel):
    """Pydantic payload for arguments_identity normalization tests."""

    z_value: float | Decimal
    a_label: str


@pydantic.dataclasses.dataclass
class _IdentityPydanticDataclass:
    """Pydantic dataclass payload for arguments_identity normalization tests."""

    z_value: float | Decimal
    a_label: str


class _LegacyV1PydanticLike:
    """Synthetic v1-style object exposing only .dict()."""

    def dict(self) -> dict[str, Any]:
        """Return v1-style dictionary payload."""
        return {"a_label": "ok", "z_value": 1.5}


def _identity_target(payload: Any) -> None:
    """Signature holder for arguments_identity unit tests."""


_IDENTITY_SIGNATURE = inspect.signature(_identity_target)


def test_arguments_identity_normalizes_nested_dataclasses_and_structured_types() -> None:
    """Nested dataclasses, Structs, attrs, and Pydantic models normalize deterministically to dict-equivalent keys."""
    leaf = _IdentityLeaf(z_value=1.5, a_label="ok")
    dc_first = _IdentityEnvelope(meta={"b": 2, "a": 1}, leaf=leaf, items=[leaf])
    dc_reordered = _IdentityEnvelope(meta={"a": 1, "b": 2}, leaf=leaf, items=[leaf])
    equiv_dict = {
        "items": [{"a_label": "ok", "z_value": 1.5}],
        "leaf": {"a_label": "ok", "z_value": 1.5},
        "meta": {"a": 1, "b": 2},
    }

    key_first = arguments_identity("dc.task", _IDENTITY_SIGNATURE, (dc_first,), {})
    key_repeat = arguments_identity("dc.task", _IDENTITY_SIGNATURE, (dc_first,), {})
    key_reordered = arguments_identity("dc.task", _IDENTITY_SIGNATURE, (dc_reordered,), {})
    key_dict = arguments_identity("dc.task", _IDENTITY_SIGNATURE, (equiv_dict,), {})

    assert key_first == key_repeat == key_reordered == key_dict

    leaf_dict_key = arguments_identity("struct.task", _IDENTITY_SIGNATURE, ({"a_label": "ok", "z_value": 1.5},), {})
    assert (
        arguments_identity("struct.task", _IDENTITY_SIGNATURE, (_IdentityStruct(z_value=1.5, a_label="ok"),), {})
        == leaf_dict_key
    )
    assert (
        arguments_identity("struct.task", _IDENTITY_SIGNATURE, (_IdentityAttrs(z_value=1.5, a_label="ok"),), {})
        == leaf_dict_key
    )
    assert (
        arguments_identity("struct.task", _IDENTITY_SIGNATURE, (_IdentityPydantic(z_value=1.5, a_label="ok"),), {})
        == leaf_dict_key
    )
    assert (
        arguments_identity(
            "struct.task",
            _IDENTITY_SIGNATURE,
            (_IdentityPydanticDataclass(z_value=1.5, a_label="ok"),),
            {},
        )
        == leaf_dict_key
    )


@pytest.mark.parametrize(
    "bad_number",
    [
        pytest.param(math.nan, id="float-nan"),
        pytest.param(math.inf, id="float-inf"),
        pytest.param(-math.inf, id="float-neg-inf"),
        pytest.param(Decimal("NaN"), id="decimal-nan"),
        pytest.param(Decimal("Infinity"), id="decimal-inf"),
        pytest.param(Decimal("-Infinity"), id="decimal-neg-inf"),
    ],
)
@pytest.mark.parametrize(
    "wrap_payload",
    [
        pytest.param(lambda num: _IdentityLeaf(z_value=num, a_label="top"), id="dataclass-top"),
        pytest.param(
            lambda num: _IdentityEnvelope(
                meta={"ok": 1},
                leaf=_IdentityLeaf(z_value=num, a_label="nested"),
                items=[],
            ),
            id="dataclass-nested",
        ),
        pytest.param(
            lambda num: [_IdentityLeaf(z_value=num, a_label="in-list")],
            id="dataclass-in-list",
        ),
        pytest.param(
            lambda num: {"k": _IdentityLeaf(z_value=num, a_label="in-dict")},
            id="dataclass-in-dict",
        ),
        pytest.param(lambda num: _IdentityStruct(z_value=num, a_label="struct"), id="msgspec-struct"),
        pytest.param(lambda num: _IdentityAttrs(z_value=num, a_label="attrs"), id="attrs"),
        pytest.param(lambda num: _IdentityPydantic(z_value=num, a_label="pydantic"), id="pydantic"),
        pytest.param(
            lambda num: _IdentityPydanticDataclass(z_value=num, a_label="pydantic-dc"),
            id="pydantic-dataclass",
        ),
    ],
)
def test_arguments_identity_rejects_non_finite_values_in_structured_types(
    bad_number: float | Decimal,
    wrap_payload: Any,
) -> None:
    """Non-finite floats and Decimals inside dataclasses, Structs, attrs, or Pydantic models raise TaskIdentityError."""
    payload = wrap_payload(bad_number)
    with pytest.raises(TaskIdentityError):
        arguments_identity("dc.bad", _IDENTITY_SIGNATURE, (payload,), {})


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(_LegacyV1PydanticLike(), id="top-level"),
        pytest.param({"nested": _LegacyV1PydanticLike()}, id="nested-dict"),
    ],
)
def test_arguments_identity_rejects_v1_dict_only_objects(payload: Any) -> None:
    """Synthetic Pydantic v1-like objects exposing only .dict() raise TaskIdentityError."""
    with pytest.raises(TaskIdentityError):
        arguments_identity("v1.bad", _IDENTITY_SIGNATURE, (payload,), {})


class _AsyncOnlyTaskBackend(_MinimalQueueBackend):
    """Async-only QueueBackend subclass without enqueue_sync or sync_store."""

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        await asyncio.sleep(0)
        self.items.append(envelope)
        return envelope

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        del lease_key, owner_id
        return True


@pytest.mark.parametrize(
    "loop_mode",
    ["no_loop", "other_thread_loop", "caller_thread_loop"],
    ids=["no-loop", "other-thread-loop", "caller-thread-loop"],
)
@pytest.mark.usefixtures("_isolate_global_registry")
def test_task_enqueue_sync_on_async_only_backend(loop_mode: str) -> None:
    """Task.enqueue_sync succeeds on an async-only backend outside and alongside active asyncio loops."""
    backend = _AsyncOnlyTaskBackend()
    service = QueueService(backend=cast("Any", backend))

    @task(name=f"async_only.task.{loop_mode}", lane="io")
    async def compute_async(value: str) -> str:
        return f"ok:{value}"

    service.register(compute_async)
    bound_task = compute_async.using(service=service)

    if loop_mode == "no_loop":
        result = bound_task.enqueue_sync("alpha")
    elif loop_mode == "other_thread_loop":
        loop_ready = threading.Event()
        stop_loop = threading.Event()

        def _run_background_loop() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

            async def _keepalive() -> None:
                loop_ready.set()
                while not stop_loop.is_set():
                    await asyncio.sleep(0.01)

            try:
                loop.run_until_complete(_keepalive())
            finally:
                loop.close()

        thread = threading.Thread(target=_run_background_loop, daemon=True)
        thread.start()
        assert loop_ready.wait(timeout=5.0)
        try:
            result = bound_task.enqueue_sync("alpha")
        finally:
            stop_loop.set()
            thread.join(timeout=5.0)
    else:

        async def _call_inside_loop() -> TaskResult[str]:
            return bound_task.enqueue_sync("alpha")

        result = asyncio.run(_call_inside_loop())

    assert len(backend.items) == 1
    assert backend.items[0].task_id == result.task_id
    assert asyncio.run(service.run_next()) == "ok:alpha"
