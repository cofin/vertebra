"""Unit tests for distributed queue workers, retry/DLQ lifecycle, cron scheduler, and Django tasks."""

import asyncio
import logging
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, Literal, cast

import msgspec
import pytest
from litestar_queues import QueueConfig as LitestarQueueConfig
from litestar_queues import QueueService as LitestarQueueService
from litestar_queues import Worker as LitestarWorker
from litestar_queues import WorkerConfig as LitestarWorkerConfig
from litestar_queues import task as litestar_task
from litestar_queues.models import TaskRequest, TaskReservation

from tests._support.broker import (
    InMemoryAsyncNotificationSource,
    StatefulAsyncQueueStore,
    create_backend_by_url,
)
from vertebra import Vertebra
from vertebra.db.driver.capabilities import QueueHeartbeatResult
from vertebra.di import (
    Dependency,
    DIContext,
    DIRegistry,
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.extensions.django.management.commands.vertebra_worker import (
    Command as DjangoVertebraWorkerCommand,
)
from vertebra.extensions.django.tasks import TaskBackend as DjangoTaskBackend
from vertebra.extensions.litestar.queues.backend import StoreQueueBackend
from vertebra.framework.queues import (
    TASK_RELEASED,
    CronSchedule,
    JobCancelledError,
    MaintenanceSweepResult,
    MemoryQueueBackend,
    NonRetryableError,
    PostgreSQLQueueBackend,
    QueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueuePlugin,
    QueueService,
    SharedQueueBackend,
    TaskEnvelope,
    TaskExecutionContext,
    TaskReleasedError,
    TaskRetryPolicy,
    attach_queue_service,
    get_queue_service,
    queue_lifespan,
    task,
)
from vertebra.framework.queues.backends.sqlite import SQLiteQueueBackend
from vertebra.framework.queues.base import DeadLetterEntry, TaskResultRecord
from vertebra.framework.queues.events import get_current_task_context, require_current_task_context
from vertebra.framework.queues.runner import _detect_heartbeat_claim_loss
from vertebra.framework.queues.scheduler import CronExpression, CronScheduler, _get_zoneinfo
from vertebra.framework.queues.service import execution
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, LaneConfig, WorkerRunner
from vertebra.server.platform import LameDuckController
from vertebra.telemetry.otel import SpanExporter, TraceContext


@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "postgresql://localhost:5432/vtb",
        "oracle://localhost:1521/FREEPDB1",
    ],
)
async def test_queue_backends_fifo_and_lane_isolation(backend_url: str) -> None:
    """Verify FIFO ordering and lane isolation across all queue backends."""
    config = QueueConfig(backend_url=backend_url)
    backend = create_backend_by_url(backend_url, config)

    env_cpu = TaskEnvelope(
        task_id="cpu-1",
        task_name="compute",
        lane="cpu",
        args=(10,),
    )
    env_io1 = TaskEnvelope(
        task_id="io-1",
        task_name="fetch",
        lane="io",
        args=("https://example.com/1",),
    )
    env_io2 = TaskEnvelope(
        task_id="io-2",
        task_name="fetch",
        lane="io",
        args=("https://example.com/2",),
    )

    await backend.enqueue(env_cpu)
    await backend.enqueue(env_io1)
    await backend.enqueue(env_io2)

    claimed_cpu = await backend.dequeue(["cpu"], batch_size=10)
    assert len(claimed_cpu) == 1
    assert claimed_cpu[0].task_id == "cpu-1"
    await backend.ack(claimed_cpu[0])

    claimed_io = await backend.dequeue(["io"], batch_size=10)
    assert len(claimed_io) == 2
    assert [e.task_id for e in claimed_io] == ["io-1", "io-2"]
    for e in claimed_io:
        await backend.ack(e)

    empty_check = await backend.dequeue(["cpu", "io"], batch_size=10)
    assert len(empty_check) == 0
    await backend.close()


@pytest.mark.parametrize(
    "backend_url",
    [
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "postgresql://localhost:5432/vtb",
        "oracle://localhost:1521/FREEPDB1",
    ],
)
async def test_queue_backends_concurrent_workers_no_duplicate_delivery(backend_url: str) -> None:
    """Verify concurrent workers never receive duplicate task deliveries."""
    config = QueueConfig(backend_url=backend_url)
    backend = create_backend_by_url(backend_url, config)

    total_tasks = 40
    for i in range(total_tasks):
        env = TaskEnvelope(
            task_id=f"task-{i}",
            task_name="process_item",
            lane="io",
            args=(i,),
        )
        await backend.enqueue(env)

    delivered_ids: list[str] = []
    delivered_lock = asyncio.Lock()

    async def worker_loop() -> None:
        while True:
            async with delivered_lock:
                if len(delivered_ids) >= total_tasks:
                    break
            batch = await backend.dequeue(["io"], batch_size=5)
            if not batch:
                break
            for item in batch:
                async with delivered_lock:
                    delivered_ids.append(item.task_id)
                await backend.ack(item)

    workers = [asyncio.create_task(worker_loop()) for _ in range(4)]
    await asyncio.gather(*workers)

    assert len(delivered_ids) == total_tasks
    assert len(set(delivered_ids)) == total_tasks
    await backend.close()


@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "postgresql://localhost:5432/vtb",
        "oracle://localhost:1521/FREEPDB1",
    ],
)
async def test_queue_backends_visibility_timeout_reclaims_unacked_tasks(
    backend_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify unacknowledged tasks are reclaimed after visibility timeout elapses."""
    fake_now = [1_700_000_000.0]
    monkeypatch.setattr(time, "time", lambda: fake_now[0])

    config = QueueConfig(
        backend_url=backend_url,
        visibility_timeout_seconds=0.05,
        consumer_name="worker-a",
    )
    backend = create_backend_by_url(backend_url, config)

    env = TaskEnvelope(
        task_id="crash-task",
        task_name="flaky_op",
        lane="io",
        args=("val",),
    )
    await backend.enqueue(env)

    claimed_a = await backend.dequeue(["io"], batch_size=1)
    assert len(claimed_a) == 1
    assert claimed_a[0].task_id == "crash-task"
    assert claimed_a[0].attempt == 1

    fake_now[0] += 0.1

    if backend_url.startswith("memory"):
        backend_b = backend
    else:
        config_b = QueueConfig(
            backend_url=backend_url,
            visibility_timeout_seconds=0.05,
            consumer_name="worker-b",
        )
        backend_b = create_backend_by_url(backend_url, config_b)
        if hasattr(backend, "client") and hasattr(backend_b, "_client"):
            backend_b._client = backend.client
        if hasattr(backend, "_store") and hasattr(backend_b, "_store"):
            backend_b._store = backend._store

    claimed_b = await backend_b.dequeue(["io"], batch_size=1)
    assert len(claimed_b) == 1
    assert claimed_b[0].task_id == "crash-task"
    assert claimed_b[0].attempt == 2
    await backend_b.ack(claimed_b[0])

    await backend.close()
    if backend_b is not backend:
        await backend_b.close()


@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "postgresql://localhost:5432/vtb",
        "oracle://localhost:1521/FREEPDB1",
    ],
)
async def test_queue_backends_delayed_schedule_promotion(
    backend_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify delayed jobs are not visible until scheduled_at and then promoted."""
    fake_now = [1_700_000_000.0]
    monkeypatch.setattr(time, "time", lambda: fake_now[0])

    config = QueueConfig(backend_url=backend_url)
    backend = create_backend_by_url(backend_url, config)

    t0 = fake_now[0]
    env = TaskEnvelope(
        task_id="delayed-1",
        task_name="scheduled_job",
        lane="io",
        scheduled_at=t0 + 10.0,
    )
    await backend.enqueue(env)

    immediate = await backend.dequeue(["io"], batch_size=1)
    assert len(immediate) == 0

    fake_now[0] = t0 + 11.0
    promoted_count = await backend.promote_scheduled(now=fake_now[0])
    if "redis" in backend_url or "valkey" in backend_url or "memory" in backend_url:
        assert promoted_count >= 1

    promoted = await backend.dequeue(["io"], batch_size=1)
    assert len(promoted) == 1
    assert promoted[0].task_id == "delayed-1"
    await backend.ack(promoted[0])
    await backend.close()


@pytest.mark.parametrize(
    "backend_url",
    [
        "memory://",
        "redis://localhost:6379/0",
        "valkey://localhost:6379/0",
        "postgresql://localhost:5432/vtb",
        "oracle://localhost:1521/FREEPDB1",
    ],
)
async def test_queue_backends_retry_backoff_and_dlq_replay(
    backend_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify failing tasks retry with backoff, move to DLQ when exhausted, and can be replayed."""
    fake_now = [1_700_000_000.0]
    monkeypatch.setattr(time, "time", lambda: fake_now[0])

    config = QueueConfig(backend_url=backend_url)
    backend = create_backend_by_url(backend_url, config)

    qsvc = QueueService(config, backend=backend)
    attempts_recorded: list[int] = []

    async def failing_operation(x: int) -> int:
        attempts_recorded.append(len(attempts_recorded) + 1)
        if len(attempts_recorded) <= 2:
            msg = "transient failure"
            raise RuntimeError(msg)
        return x * 2

    qsvc.register(
        task(lane="io", retry_policy=TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.01))(failing_operation)
    )
    await qsvc.enqueue("failing_operation", 42)

    claimed1 = (await backend.dequeue(["io"], batch_size=1))[0]
    assert claimed1.attempt == 1

    with pytest.raises(RuntimeError, match="transient failure"):
        await qsvc.process_envelope(claimed1)

    fake_now[0] += 0.05

    claimed2 = (await backend.dequeue(["io"], batch_size=1))[0]
    assert claimed2.attempt == 2

    with pytest.raises(RuntimeError, match="transient failure"):
        await qsvc.process_envelope(claimed2)

    dlq_entries = await backend.list_dlq()
    assert len(dlq_entries) == 1
    assert dlq_entries[0].envelope.task_name == "failing_operation"
    assert dlq_entries[0].error_type == "RuntimeError"

    replayed = await backend.replay_dlq(dlq_entries[0].dlq_id)
    assert replayed is not None
    assert replayed.attempt == 1

    res = await qsvc.process_envelope(replayed)
    assert res == 84
    await backend.close()


async def test_distributed_cron_scheduler_leader_election_and_failover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify exactly one node enqueues cron tasks and failover is seamless without duplicates."""
    t0 = datetime(2026, 10, 22, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 10, 22, 12, 1, 0, tzinfo=UTC)
    fake_now = [t0.timestamp()]
    monkeypatch.setattr(time, "time", lambda: fake_now[0])

    backend = MemoryQueueBackend()
    qsvc = QueueService(backend=backend)

    def minutely_heartbeat() -> str:
        return "heartbeat"

    qsvc.register(
        task(lane="io", cron=CronSchedule(expression="* * * * *", timezone="America/New_York"))(minutely_heartbeat)
    )

    sched1 = CronScheduler(qsvc, node_id="node-1", lease_ttl_seconds=0.1)
    sched2 = CronScheduler(qsvc, node_id="node-2", lease_ttl_seconds=0.1)
    sched3 = CronScheduler(qsvc, node_id="node-3", lease_ttl_seconds=0.1)

    res1 = await sched1.tick(now=t0)
    res2 = await sched2.tick(now=t0)
    res3 = await sched3.tick(now=t0)

    assert res1 + res2 + res3 == 1
    assert res1 == 1
    assert res2 == 0
    assert res3 == 0

    fake_now[0] = t1.timestamp()

    res_failover_2 = await sched2.tick(now=t1)
    res_failover_3 = await sched3.tick(now=t1)

    assert res_failover_2 + res_failover_3 == 1
    assert res_failover_2 == 1
    assert res_failover_3 == 0

    claimed = await backend.dequeue(["io"], batch_size=10)
    assert len(claimed) == 2
    assert claimed[0].idempotency_key == "cron:minutely_heartbeat:2026-10-22T12:00"
    assert claimed[1].idempotency_key == "cron:minutely_heartbeat:2026-10-22T12:01"
    await backend.close()


async def test_multi_lane_worker_runner_lame_duck_drain_and_otel_spans() -> None:
    """Verify WorkerRunner drains in-flight jobs on lame-duck shutdown and exports spans."""
    backend = MemoryQueueBackend()
    qsvc = QueueService(backend=backend)
    lame_duck = LameDuckController()
    exporter = SpanExporter()

    completed_jobs: list[str] = []
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_cpu_job() -> str:
        started.set()
        await asyncio.wait_for(release.wait(), timeout=2.0)
        completed_jobs.append("cpu_done")
        return "cpu_done"

    qsvc.register(task(lane="cpu")(slow_cpu_job))

    root_trace = TraceContext.generate(sampled=True)
    token = TraceContext.set_current(root_trace)
    try:
        env = await qsvc.enqueue("slow_cpu_job")
        assert env.task_name == "slow_cpu_job"
    finally:
        old_ctx = getattr(token, "old_value", None)
        TraceContext.set_current(old_ctx if isinstance(old_ctx, TraceContext) else None)

    runner = WorkerRunner(
        [LaneConfig(queue_name="cpu", concurrency=2, drain_timeout_s=2.0, lane_kind="cpu")],
        queue_service=qsvc,
        lame_duck=lame_duck,
        span_exporter=exporter,
    )

    runner_task = runner.submit("cpu", runner.process_once)
    await asyncio.wait_for(started.wait(), timeout=2.0)

    lame_duck.enter_lame_duck()
    status_code, status_payload = lame_duck.readiness_status()
    assert status_code == 503
    assert status_payload["status"] == "lame_duck"

    stop_task = asyncio.create_task(runner.stop())
    release.set()
    await stop_task
    await runner_task

    assert completed_jobs == ["cpu_done"]

    spans = exporter.drain_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.name == "messaging.process slow_cpu_job"
    assert span.trace_id == root_trace.trace_id
    assert span.attributes["messaging.worker.lane"] == "cpu"
    assert span.attributes["status"] == "ok"
    assert span.status_code == 200
    await backend.close()


class _TrackingMemoryQueueBackend(MemoryQueueBackend):
    """MemoryQueueBackend recording ack and nack lifecycle events for teardown ordering assertions."""

    def __init__(self, events: list[str]) -> None:
        super().__init__()
        self._events = events

    async def ack(self, envelope: TaskEnvelope) -> None:
        self._events.append(f"ack:{envelope.task_id}")
        await super().ack(envelope)

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> DeadLetterEntry | None:
        self._events.append(f"nack:{envelope.task_id}")
        return await super().nack(envelope, error=error, delay_seconds=delay_seconds, send_to_dlq=send_to_dlq)


class _AppScopedClient:
    """Test double verifying app-scoped singleton identity across background tasks."""

    def __init__(self, instance_id: int) -> None:
        self.instance_id = instance_id


async def test_worker_runner_scoped_di_and_cron_scheduler_register() -> None:
    """Verify WorkerRunner per-task DI v3 resolution, generator teardown before ack, and CronScheduler.register."""
    events: list[str] = []

    async def get_db_session() -> AsyncIterator[dict[str, str]]:
        events.append("session-enter")
        session = {"id": "session-1"}
        try:
            yield session
        finally:
            events.append("session-closed")

    registry = DIRegistry("worker-scoped", [Provider(get_db_session, key="db_session", scope="request")])

    backend = _TrackingMemoryQueueBackend(events)
    qsvc = QueueService(backend=backend)

    invoked_with: list[dict[str, str]] = []

    async def task_with_di(db_session: NamedDependency[dict[str, str]]) -> str:
        events.append("task-body")
        invoked_with.append(db_session)
        return "done"

    qsvc.register(task(lane="io")(task_with_di))
    enqueued = await qsvc.enqueue("task_with_di")

    runner = WorkerRunner(
        [LaneConfig(queue_name="io", concurrency=2, lane_kind="io")],
        queue_service=qsvc,
        di_registry=registry,
    )
    assert runner.di_registry is registry
    assert runner.app_di_context is None

    processed = await runner.process_once()
    assert processed == 1
    assert len(invoked_with) == 1
    assert invoked_with[0] == {"id": "session-1"}
    assert events == ["session-enter", "task-body", "session-closed", f"ack:{enqueued.task_id}"]

    sched = CronScheduler(qsvc, node_id="sched-test", lease_ttl_seconds=10.0)
    sched.register("daily_sync", "0 0 * * *", "task_with_di")

    t_midnight = datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC)
    assert await sched.tick(now=t_midnight) == 1

    t_other = datetime(2026, 5, 1, 0, 1, 0, tzinfo=UTC)
    assert await sched.tick(now=t_other) == 0

    await qsvc.close()


@pytest.mark.parametrize("use_async_generator", [False, True])
async def test_queue_service_task_failure_lifo_generator_teardown_before_nack(
    use_async_generator: bool,
) -> None:
    """Verify failing tasks throw into generators in LIFO order before backend nack."""
    events: list[str] = []
    caught_errors: list[str] = []

    async def provide_outer_async() -> AsyncIterator[str]:
        events.append("outer-enter")
        try:
            yield "outer"
        except RuntimeError as exc:
            caught_errors.append(f"outer:{exc}")
            raise
        finally:
            events.append("outer-exit")

    async def provide_inner_async(outer: NamedDependency[str]) -> AsyncIterator[str]:
        events.append("inner-enter")
        try:
            yield f"{outer}+inner"
        except RuntimeError as exc:
            caught_errors.append(f"inner:{exc}")
            raise
        finally:
            events.append("inner-exit")

    def provide_outer() -> Iterator[str]:
        events.append("outer-enter")
        try:
            yield "outer"
        except RuntimeError as exc:
            caught_errors.append(f"outer:{exc}")
            raise
        finally:
            events.append("outer-exit")

    def provide_inner(outer: NamedDependency[str]) -> Iterator[str]:
        events.append("inner-enter")
        try:
            yield f"{outer}+inner"
        except RuntimeError as exc:
            caught_errors.append(f"inner:{exc}")
            raise
        finally:
            events.append("inner-exit")

    registry = DIRegistry(
        "worker-lifo",
        [
            Provider(provide_outer_async if use_async_generator else provide_outer, key="outer", scope="request"),
            Provider(provide_inner_async if use_async_generator else provide_inner, key="inner", scope="handler"),
        ],
    )
    backend = _TrackingMemoryQueueBackend(events)
    qsvc = QueueService(backend=backend, di_registry=registry)

    async def failing_task(inner: NamedDependency[str]) -> None:
        events.append(f"body:{inner}")
        msg = "task-failed"
        raise RuntimeError(msg)

    qsvc.register(task(lane="io", retry_policy=TaskRetryPolicy(max_retries=1))(failing_task))
    enqueued = await qsvc.enqueue("failing_task")
    claimed = (await backend.dequeue(["io"], batch_size=1))[0]

    with pytest.raises(RuntimeError, match="task-failed"):
        await qsvc.process_envelope(claimed)

    assert caught_errors == ["inner:task-failed", "outer:task-failed"]
    assert events == [
        "outer-enter",
        "inner-enter",
        "body:outer+inner",
        "inner-exit",
        "outer-exit",
        f"nack:{enqueued.task_id}",
    ]
    assert len(await backend.list_dlq()) == 1
    await qsvc.close()


@pytest.mark.parametrize("supply_app_context", [False, True])
async def test_worker_runner_shared_app_scope_initializes_once_across_tasks(
    supply_app_context: bool,
) -> None:
    """Verify WorkerRunner shares one app-scoped DIContext across multiple tasks and tears down cleanly."""
    init_count = 0
    closed_count = 0

    async def provide_client() -> AsyncIterator[_AppScopedClient]:
        nonlocal init_count, closed_count
        init_count += 1
        client = _AppScopedClient(init_count)
        try:
            yield client
        finally:
            closed_count += 1

    registry = DIRegistry("worker-shared-app", [Provider(provide_client, key=_AppScopedClient, scope="app")]).freeze()
    app_ctx = DIContext(registry, "app") if supply_app_context else None
    if app_ctx is not None:
        await app_ctx.__aenter__()

    backend = MemoryQueueBackend()
    qsvc = QueueService(backend=backend)
    seen_ids: list[tuple[int, int]] = []

    async def use_shared_client(seq: int, client: TypeDependency[_AppScopedClient]) -> int:
        seen_ids.append((seq, client.instance_id))
        return client.instance_id

    qsvc.register(task(lane="io")(use_shared_client))
    await qsvc.enqueue("use_shared_client", 1)
    await qsvc.enqueue("use_shared_client", 2)
    await qsvc.enqueue("use_shared_client", 3)

    runner = WorkerRunner(
        [LaneConfig(queue_name="io", concurrency=2, lane_kind="io")],
        queue_service=qsvc,
        di_registry=registry,
        app_di_context=app_ctx,
    )
    assert runner.di_registry is registry
    assert runner.app_di_context is app_ctx

    processed_first = await runner.process_once()
    processed_second = await runner.process_once()
    assert processed_first == 2
    assert processed_second == 1
    assert init_count == 1
    assert closed_count == 0
    assert sorted(seen_ids) == [(1, 1), (2, 1), (3, 1)]

    await qsvc.close()
    if app_ctx is not None:
        assert closed_count == 0
        await app_ctx.aclose()
    assert closed_count == 1


async def test_queue_service_task_envelope_and_task_id_seeds_and_asgi_lifespan() -> None:
    """Verify TaskEnvelope/task_id request seeds, DI override rejection at enqueue, and ASGI helpers forward DI v3."""
    registry = DIRegistry("queue-seeds", [Provider.value("job", key="prefix", scope="app")])
    app = SimpleNamespace(state={})
    qsvc = attach_queue_service(app, config=QueueConfig(backend_url="memory://"), di_registry=registry)
    assert qsvc.di_registry is registry
    assert qsvc.app_di_context is None

    recorded: list[tuple[str, str, str, str]] = []
    done = asyncio.Event()

    async def seeded_task(
        label: str,
        envelope: TaskEnvelope,
        task_id: NamedDependency[str],
        explicit_tid: Annotated[str, Dependency(key="task_id")],
        prefix: NamedDependency[str],
    ) -> str:
        recorded.append((label, envelope.task_id, task_id, f"{prefix}:{explicit_tid}"))
        done.set()
        return f"{prefix}:{label}"

    wrapped_task = task(lane="io")(seeded_task)
    qsvc.register(wrapped_task)
    env1 = await qsvc.enqueue("seeded_task", "first")
    with pytest.raises(TypeError, match="prefix"):
        await qsvc.enqueue("seeded_task", "second", prefix="override")

    async with queue_lifespan(
        app,
        lanes=[LaneConfig(queue_name="io", concurrency=2, lane_kind="io")],
        run_worker=True,
    ) as active_service:
        assert active_service is qsvc
        await asyncio.wait_for(done.wait(), timeout=2.0)

    direct_result = await wrapped_task("second", env1, env1.task_id, env1.task_id, prefix="override")
    assert direct_result == "override:second"

    by_label = {row[0]: row for row in recorded}
    assert by_label["first"] == ("first", env1.task_id, env1.task_id, f"job:{env1.task_id}")
    assert by_label["second"] == ("second", env1.task_id, env1.task_id, f"override:{env1.task_id}")


async def test_worker_runner_concurrent_batch_lane_alignment_and_periodic_reap() -> None:
    """WorkerRunner dispatches claimed tasks concurrently up to concurrency, aligns queue_name/lane metrics, and reaps periodically."""
    store = StatefulAsyncQueueStore()
    pg_backend = PostgreSQLQueueBackend(QueueBackendSettings(kind="postgres", store=store))
    qsvc = QueueService(backend=pg_backend)

    active_count = 0
    all_started = asyncio.Event()
    release_gate = asyncio.Event()

    async def barrier_task(idx: int) -> int:
        nonlocal active_count
        active_count += 1
        if active_count == 3:
            all_started.set()
        await release_gate.wait()
        return idx

    qsvc.register(task(name="barrier_task", lane="io")(barrier_task))
    for i in range(3):
        await qsvc.enqueue("barrier_task", i)

    runner = WorkerRunner(
        [LaneConfig(queue_name="default", concurrency=3, drain_timeout_s=2.0, lane_kind="io")],
        queue_service=qsvc,
        reap_interval_seconds=60.0,
    )

    batch_task = asyncio.create_task(runner.process_once())
    await asyncio.wait_for(all_started.wait(), timeout=1.0)
    assert runner.metrics["default"].in_flight == 3
    assert len(runner._in_flight) == 3

    stop_task = asyncio.create_task(runner.stop())
    await asyncio.sleep(0)
    assert not stop_task.done()
    release_gate.set()

    await stop_task
    processed = await batch_task
    assert processed == 3
    assert runner.metrics["default"].in_flight == 0
    assert runner.metrics["default"].processed_total == 3
    assert store.reap_calls == 1
    await pg_backend.close()


async def test_django_task_backend_list_arg_queues_filter_and_bad_import_dlq() -> None:
    """Django TaskBackend preserves list/tuple user args and vertebra_worker honors --queues and DLQs unimportable tasks."""
    backend = DjangoTaskBackend(
        alias="vtb_django_test",
        params={"QUEUES": ["default", "cpu", "agent"], "OPTIONS": {"BACKEND_URL": "memory://"}},
    )

    @backend.task("join_items")
    def join_items(items: list[str] | tuple[str, ...]) -> str:
        return ",".join(items)

    res_list = backend.enqueue(join_items, ["alpha", "beta", "gamma"])
    assert res_list.args == [["alpha", "beta", "gamma"]]
    assert await backend.arun_next() == "alpha,beta,gamma"

    res_tuple = await backend.aenqueue(join_items, ("x", "y"))
    assert len(res_tuple.args) == 1
    assert list(res_tuple.args[0]) == ["x", "y"]
    assert await backend.arun_next() == "x,y"

    await backend.queue_service.backend.enqueue(
        TaskEnvelope(
            task_id="bad-import-1",
            task_name="nonexistent_django_module_xyz.missing_callable",
            lane="io",
            max_retries=3,
        )
    )
    cmd = DjangoVertebraWorkerCommand()
    await cmd._run_async(
        backend=backend,
        queues=["default"],
        explicit_queues=True,
        concurrency=1,
        once=True,
        burst=False,
        di_registry=DIRegistry("django-worker-dlq", ()),
    )
    dlq_entries = await backend.queue_service.backend.list_dlq()
    assert len(dlq_entries) == 1
    assert dlq_entries[0].envelope.task_id == "bad-import-1"

    executed_lanes: list[str] = []

    def cpu_only_task() -> str:
        executed_lanes.append("cpu")
        return "cpu"

    def agent_only_task() -> str:
        executed_lanes.append("agent")
        return "agent"

    backend.queue_service.register(task(name="cpu_only_task", lane="cpu")(cpu_only_task))
    backend.queue_service.register(task(name="agent_only_task", lane="agent")(agent_only_task))
    await backend.queue_service.enqueue("cpu_only_task", lane="cpu")
    await backend.queue_service.enqueue("agent_only_task", lane="agent")

    await cmd._run_async(
        backend=backend,
        queues=["cpu"],
        explicit_queues=True,
        concurrency=1,
        once=False,
        burst=True,
        di_registry=DIRegistry("django-worker-dlq", ()),
    )
    assert executed_lanes == ["cpu"]
    remaining_agent = await backend.queue_service.backend.dequeue(["agent"], batch_size=5)
    assert len(remaining_agent) == 1
    assert remaining_agent[0].task_name == "agent_only_task"
    await backend.queue_service.close()


@litestar_task("vertebra_distributed_store_worker_echo")
async def _distributed_store_worker_echo(item: str) -> str:
    return f"echo:{item}"


async def test_store_queue_backend_stateful_store_worker_and_reservations() -> None:
    """Verify StoreQueueBackend over StatefulAsyncQueueStore executes real Worker batches and retains reservations."""
    store = StatefulAsyncQueueStore()
    notif = InMemoryAsyncNotificationSource()
    backend = StoreQueueBackend(store=store, notification_source=notif)
    service = LitestarQueueService(
        LitestarQueueConfig(worker=LitestarWorkerConfig(batch_size=10, max_concurrency=4)),
        queue_backend=backend,
    )
    worker = LitestarWorker(service)

    forever_id = uuid.uuid4()
    assert await backend.reserve_identity("dist-forever-1", task_id=forever_id, task_name="echo") is None
    res = await backend.has_identity("dist-forever-1")
    assert isinstance(res, TaskReservation)
    assert res.task_id == forever_id

    expires_at = datetime.now(UTC) + timedelta(minutes=5)
    batch = await backend.enqueue_many(
        [
            TaskRequest(
                task_name="vertebra_distributed_store_worker_echo",
                args=("first",),
                queue="billing",
                priority=8,
                expires_at=expires_at,
                key="dist-bill-1",
                execution_backend="local",
                execution_profile="standard",
                metadata={"region": "us"},
            ),
            TaskRequest(
                task_name="vertebra_distributed_store_worker_echo",
                args=("second",),
                queue="emails",
                priority=3,
                expires_at=expires_at,
                key="dist-email-1",
                execution_backend="local",
                execution_profile="fast",
                metadata={"region": "eu"},
            ),
        ]
    )
    assert len(batch) == 2

    processed = await worker.run_once()
    await worker.stop()
    assert processed == 2

    completed = await backend.list_completed_by_task("vertebra_distributed_store_worker_echo", limit=10)
    assert {item.id for item in completed} == {item.id for item in batch}
    assert {item.queue for item in completed} == {"billing", "emails"}

    by_key = await backend.get_task_by_key("dist-email-1")
    assert by_key is not None
    assert by_key.queue == "emails"
    assert by_key.status == "completed"
    assert by_key.execution_profile == "fast"
    assert by_key.metadata == {"region": "eu"}

    deleted = await backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=5), limit=10)
    assert deleted == 2
    retained = await backend.has_identity("dist-forever-1")
    assert isinstance(retained, TaskReservation)
    assert retained.task_id == forever_id
    await backend.close()


class _MinimalQueueBackend:
    """Custom queue backend that implements the required protocol only and omits ``on_drain``."""

    def __init__(self) -> None:
        self.items: list[TaskEnvelope] = []
        self.acked: list[str] = []
        self.nacked: list[str] = []
        self.closed = False

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        self.items.append(envelope)
        return envelope

    async def dequeue(
        self,
        lanes: Sequence[Any],
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        _ = (lanes, timeout_seconds)
        batch = self.items[:batch_size]
        del self.items[:batch_size]
        return batch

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
    ) -> Any:
        _ = (error, delay_seconds, send_to_dlq)
        self.nacked.append(envelope.task_id)

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        _ = (now, batch_size)
        return 0

    async def list_dlq(self, *, limit: int = 100) -> list[Any]:
        _ = limit
        return []

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        _ = dlq_id
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> Any:
        _ = (lease_key, owner_id, ttl_seconds, slot)

    async def renew_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> Any:
        _ = (lease_key, owner_id, ttl_seconds, slot)

    async def close(self) -> None:
        self.closed = True


class _FencedQueueBackend(_MinimalQueueBackend):
    """Queue backend whose ack and nack always report that the claim was lost."""

    async def ack(self, envelope: TaskEnvelope) -> bool:
        _ = envelope
        return False

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> Any:
        _ = (envelope, error, delay_seconds, send_to_dlq)


class _DrainRecordingQueueBackend(_MinimalQueueBackend):
    """Queue backend that appends ``on_drain`` and ``close`` calls to a shared event list."""

    def __init__(self, events: list[str], *, fail_on_drain: bool = False) -> None:
        super().__init__()
        self.events = events
        self.fail_on_drain = fail_on_drain

    async def on_drain(self) -> None:
        self.events.append("backend_on_drain")
        if self.fail_on_drain:
            msg = "backend drain failed"
            raise RuntimeError(msg)

    async def close(self) -> None:
        self.events.append("backend_close")
        await super().close()


@pytest.mark.parametrize(
    "release_mode",
    [
        pytest.param("raise", id="raise-task-released-error"),
        pytest.param("sentinel", id="return-task-released-sentinel"),
    ],
)
async def test_released_tasks_skip_ack_and_nack_and_count_as_released(release_mode: str) -> None:
    """Verify TaskReleasedError and TASK_RELEASED leave the claim unsettled and only bump released_total."""
    backend = _MinimalQueueBackend()
    queue_service = QueueService(backend=backend)

    @task(lane="io")
    async def release_job() -> Any:
        if release_mode == "raise":
            msg = "draining"
            raise TaskReleasedError(msg)
        return TASK_RELEASED

    queue_service.register(release_job)
    await queue_service.enqueue("release_job")
    envelope = (await backend.dequeue(["io"], batch_size=1))[0]

    runner = WorkerRunner(lanes=(LaneConfig(queue_name="io", concurrency=1),), queue_service=queue_service)
    assert await runner._process_envelope_guarded(envelope, lane_key="io") == 0

    assert backend.acked == []
    assert backend.nacked == []
    metrics = runner.metrics["io"]
    assert metrics.released_total == 1
    assert metrics.processed_total == 0
    assert metrics.failed_total == 0
    assert metrics.dlq_total == 0


async def test_worker_runner_fenced_ack_and_nack_skip_processed_and_dlq_counters() -> None:
    """Verify a lost claim does not count as processed on ack or as dead-lettered on nack."""
    queue_service = QueueService(backend=_FencedQueueBackend())

    @task(lane="io")
    async def ok_job() -> str:
        return "ok"

    @task(lane="io")
    async def fail_job() -> str:
        msg = "boom"
        raise RuntimeError(msg)

    queue_service.register(ok_job)
    queue_service.register(fail_job)
    ok_envelope = TaskEnvelope(task_id="f-ok", task_name="ok_job", lane="io", attempt=1, max_retries=1)
    fail_envelope = TaskEnvelope(task_id="f-fail", task_name="fail_job", lane="io", attempt=1, max_retries=1)

    runner = WorkerRunner(lanes=(LaneConfig(queue_name="io", concurrency=1),), queue_service=queue_service)
    assert await runner._process_envelope_guarded(ok_envelope, lane_key="io") == 0
    assert runner.metrics["io"].processed_total == 0

    with pytest.raises(RuntimeError, match="boom"):
        await runner._process_envelope_guarded(fail_envelope, lane_key="io")
    assert runner.metrics["io"].failed_total == 1
    assert runner.metrics["io"].dlq_total == 0


async def test_worker_runner_stop_accepts_backend_without_on_drain() -> None:
    """Verify a custom backend that omits on_drain still satisfies QueueBackend and stops cleanly."""
    backend = _MinimalQueueBackend()
    assert isinstance(backend, QueueBackend)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),), queue_service=QueueService(backend=backend)
    )

    await runner.stop()

    assert runner.lame_duck.is_lame_duck is True


async def test_worker_runner_runs_backend_then_config_on_drain_once_before_close() -> None:
    """Verify repeated stop() calls run the backend hook, then QueueConfig.on_drain, exactly once each."""
    events: list[str] = []
    backend = _DrainRecordingQueueBackend(events)

    async def config_on_drain() -> None:
        events.append("config_on_drain")

    queue_service = QueueService(backend=backend, config=QueueConfig(on_drain=config_on_drain))
    runner = WorkerRunner(lanes=(LaneConfig(queue_name="io", concurrency=1),), queue_service=queue_service)

    await runner.stop()
    await runner.stop()
    await backend.close()

    assert events == ["backend_on_drain", "config_on_drain", "backend_close"]


async def test_worker_runner_runs_backend_on_drain_once_when_also_passed_as_runner_hook() -> None:
    """Verify the backend hook is not repeated when the same callable is passed as WorkerRunner(on_drain=...)."""
    events: list[str] = []
    backend = _DrainRecordingQueueBackend(events)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=QueueService(backend=backend),
        on_drain=backend.on_drain,
    )

    await runner.stop()

    assert events == ["backend_on_drain"]


async def test_worker_runner_on_drain_failure_still_runs_later_hooks_and_waits_for_in_flight_jobs() -> None:
    """Verify a failing backend hook does not stop the runner hook or the wait for in-flight jobs."""
    events: list[str] = []

    def runner_on_drain() -> None:
        events.append("runner_on_drain")

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=QueueService(backend=_DrainRecordingQueueBackend(events, fail_on_drain=True)),
        on_drain=runner_on_drain,
    )
    gate = asyncio.Event()

    async def in_flight_job() -> None:
        events.append("job_waiting")
        await gate.wait()
        events.append("job_done")

    job = asyncio.create_task(in_flight_job())
    runner._in_flight.add(job)
    job.add_done_callback(runner._in_flight.discard)
    await asyncio.sleep(0)
    gate.set()

    await runner.stop()

    assert events[:3] == ["job_waiting", "backend_on_drain", "runner_on_drain"]
    assert "job_done" in events


async def test_worker_runner_concurrent_stop_waits_for_running_on_drain_hook() -> None:
    """Verify a second concurrent stop() call awaits the in-flight drain hook instead of returning early."""
    hook_started = asyncio.Event()
    allow_finish = asyncio.Event()
    events: list[str] = []

    async def slow_on_drain() -> None:
        events.append("hook_start")
        hook_started.set()
        await allow_finish.wait()
        events.append("hook_done")

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1, drain_timeout_s=2.0),),
        queue_service=QueueService(backend=_MinimalQueueBackend(), config=QueueConfig(on_drain=slow_on_drain)),
    )

    stop_first = asyncio.create_task(runner.stop())
    await hook_started.wait()
    stop_second = asyncio.create_task(runner.stop())
    await asyncio.sleep(0.02)
    assert not stop_second.done()

    allow_finish.set()
    await asyncio.gather(stop_first, stop_second)
    assert events == ["hook_start", "hook_done"]


async def test_worker_runner_stop_times_out_hanging_on_drain_hook() -> None:
    """Verify stop() bounds a hung on_drain hook to the lane drain timeout."""
    never = asyncio.Event()

    async def hanging_on_drain() -> None:
        await never.wait()

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1, drain_timeout_s=0.05),),
        queue_service=QueueService(backend=_MinimalQueueBackend(), config=QueueConfig(on_drain=hanging_on_drain)),
    )

    started = time.monotonic()
    await asyncio.wait_for(runner.stop(), timeout=1.0)
    assert (time.monotonic() - started) < 0.8


async def test_queue_service_cancellation_releases_claim_and_marks_outcome_cancelled() -> None:
    """Verify cancelling an executing task releases the backend claim and records cancelled status."""
    backend = MemoryQueueBackend()
    queue_service = QueueService(backend=backend)
    started = asyncio.Event()

    @task(lane="io")
    async def blocking_job() -> str:
        started.set()
        await asyncio.sleep(10.0)
        return "done"

    queue_service.register(blocking_job)
    await queue_service.enqueue("blocking_job")
    claimed = (await backend.dequeue(["io"], batch_size=1))[0]

    outcome = queue_service.new_envelope_outcome()
    exec_task = asyncio.create_task(queue_service.process_envelope_with_outcome(claimed, outcome=outcome))
    await started.wait()
    exec_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await exec_task

    assert outcome.status == "cancelled"
    reclaimed = await backend.dequeue(["io"], batch_size=1)
    assert len(reclaimed) == 1
    assert reclaimed[0].task_id == claimed.task_id
    assert reclaimed[0].attempt == 1


async def test_worker_runner_cancels_running_task_on_store_request_cancel(tmp_path: Path) -> None:
    """Verify WorkerRunner observes store.request_cancel via renew_claims and cancels the running task."""
    backend = SQLiteQueueBackend(dsn=f"sqlite:///{tmp_path / 'runner_cancel.db'}", auto_create_schema=True)
    queue_service = QueueService(backend=backend)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task(lane="io")
    async def long_running_job() -> str:
        started.set()
        try:
            await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "done"

    queue_service.register(long_running_job)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=queue_service,
        heartbeat_interval_seconds=0.02,
    )
    try:
        env = await queue_service.enqueue("long_running_job")
        runner_task = runner.submit("io", runner.process_once)
        await asyncio.wait_for(started.wait(), timeout=2.0)

        store = await backend._ensure_ready()
        assert await store.request_cancel(env.task_id) is True

        await asyncio.wait_for(cancelled.wait(), timeout=2.0)
        await runner.stop()
        with pytest.raises(asyncio.CancelledError):
            await runner_task

        task_row = await backend.get_task(env.task_id)
        assert isinstance(task_row, dict)
        assert task_row["status"] == "cancelled"
    finally:
        await runner.stop()
        await backend.close()


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (True, ("ok", "")),
        (False, ("claim_lost", "Worker lost visibility claim")),
        (1, ("ok", "")),
        (0, ("claim_lost", "Worker lost visibility claim")),
        (QueueHeartbeatResult(touched_job_ids=frozenset({"t-1"})), ("ok", "")),
        (QueueHeartbeatResult(missed_job_ids=frozenset({"t-1"})), ("claim_lost", "Worker lost visibility claim")),
        (
            QueueHeartbeatResult(touched_job_ids=frozenset({"t-1"}), cancel_requested_job_ids=frozenset({"t-1"})),
            ("cancel_requested", "Cancellation requested by backend"),
        ),
        (
            QueueHeartbeatResult(missed_job_ids=frozenset({"t-1"}), cancel_requested_job_ids=frozenset({"t-1"})),
            ("claim_lost", "Worker lost visibility claim"),
        ),
    ],
)
def test_detect_heartbeat_claim_loss_handles_all_return_shapes(
    result: Any,
    expected: tuple[Literal["ok", "claim_lost", "cancel_requested"], str],
) -> None:
    """Verify _detect_heartbeat_claim_loss distinguishes claim loss from explicit backend cancellation."""
    assert _detect_heartbeat_claim_loss(result, "t-1") == expected


async def test_worker_runner_prefers_store_renew_claims_over_heartbeat() -> None:
    """Verify WorkerRunner prefers store.renew_claims over store.heartbeat when both are present."""
    renew_calls: list[tuple[Sequence[str], str, float]] = []
    heartbeat_calls: list[tuple[Sequence[str], str, float]] = []

    class _DualHeartbeatStore(StatefulAsyncQueueStore):
        async def heartbeat(
            self,
            job_ids: Sequence[str],
            *,
            worker_id: str,
            lease_seconds: float,
        ) -> int:
            heartbeat_calls.append((tuple(job_ids), worker_id, lease_seconds))
            return len(job_ids)

        async def renew_claims(
            self,
            job_ids: Sequence[str],
            *,
            worker_id: str,
            lease_seconds: float,
        ) -> QueueHeartbeatResult:
            renew_calls.append((tuple(job_ids), worker_id, lease_seconds))
            return QueueHeartbeatResult(
                touched_job_ids=frozenset(job_ids),
                cancel_requested_job_ids=frozenset(job_ids),
            )

    store = _DualHeartbeatStore()
    backend = PostgreSQLQueueBackend(store=cast("Any", store))
    queue_service = QueueService(backend=backend)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task(lane="io")
    async def wait_for_cancel() -> str:
        started.set()
        try:
            await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return "done"

    queue_service.register(wait_for_cancel)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=queue_service,
        heartbeat_interval_seconds=0.02,
    )
    try:
        env = await queue_service.enqueue("wait_for_cancel")
        runner_task = runner.submit("io", runner.process_once)
        await asyncio.wait_for(started.wait(), timeout=2.0)
        await asyncio.wait_for(cancelled.wait(), timeout=2.0)
        await runner.stop()
        with pytest.raises(asyncio.CancelledError):
            await runner_task

        assert len(renew_calls) >= 1
        assert renew_calls[0][0] == (env.task_id,)
        assert heartbeat_calls == []
    finally:
        await runner.stop()
        await backend.close()


@pytest.mark.parametrize("count_only", [False, True])
async def test_worker_runner_batched_heartbeat_and_selective_cancellation(count_only: bool) -> None:
    """Verify WorkerRunner batches heartbeats across 4 concurrent tasks and cancels only the targeted task."""
    renew_calls: list[frozenset[str]] = []
    cancel_target_id: list[str] = []
    all_started = asyncio.Event()
    release_remaining = asyncio.Event()
    started_ids: set[str] = set()
    cancelled_ids: set[str] = set()
    completed_ids: set[str] = set()

    class _BatchedHeartbeatStore(StatefulAsyncQueueStore):
        async def renew_claims(
            self,
            job_ids: Sequence[str],
            *,
            worker_id: str,
            lease_seconds: float,
        ) -> Any:
            batch = frozenset(job_ids)
            renew_calls.append(batch)
            cancelled = frozenset(tid for tid in batch if tid in cancel_target_id)
            if count_only:
                return len(batch - cancelled)
            return QueueHeartbeatResult(
                touched_job_ids=batch,
                cancel_requested_job_ids=cancelled,
            )

    store = _BatchedHeartbeatStore()
    backend = PostgreSQLQueueBackend(store=cast("Any", store))
    queue_service = QueueService(backend=backend)

    target_cancelled = asyncio.Event()

    @task(lane="io")
    async def long_job(label: str) -> str:
        ctx = require_current_task_context()
        started_ids.add(ctx.task_id)
        if len(started_ids) == 4:
            all_started.set()
        try:
            await release_remaining.wait()
        except asyncio.CancelledError:
            cancelled_ids.add(ctx.task_id)
            if ctx.task_id in cancel_target_id:
                target_cancelled.set()
            raise
        completed_ids.add(ctx.task_id)
        return label

    queue_service.register(long_job)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=4),),
        queue_service=queue_service,
        heartbeat_interval_seconds=0.05,
    )
    try:
        envelopes = [await queue_service.enqueue("long_job", f"job-{idx}") for idx in range(4)]
        cancel_target_id.append(envelopes[1].task_id)
        process_task = asyncio.create_task(runner.process_once())
        await asyncio.wait_for(all_started.wait(), timeout=2.0)

        await asyncio.wait_for(target_cancelled.wait(), timeout=2.0)

        assert envelopes[1].task_id in cancelled_ids
        assert any(len(batch) == 4 for batch in renew_calls)

        release_remaining.set()
        with pytest.raises(asyncio.CancelledError):
            await process_task

        await runner.stop()
        assert runner._heartbeat_task is None
        assert runner._active_heartbeats == {}
        assert cancelled_ids == {envelopes[1].task_id}
        assert completed_ids == {envelopes[0].task_id, envelopes[2].task_id, envelopes[3].task_id}
    finally:
        await runner.stop()
        await backend.close()


async def test_worker_runner_scheduler_tick_gating_and_cached_cron_zoneinfo() -> None:
    """Verify WorkerRunner gates CronScheduler.tick() and CronExpression/ZoneInfo lookups are cached."""
    expr_a = CronExpression.parse("*/5 * * * *")
    expr_b = CronExpression.parse(" */5 * * * * ")
    assert expr_a is expr_b

    tz_a = _get_zoneinfo("America/New_York")
    tz_b = _get_zoneinfo("America/New_York")
    assert tz_a is tz_b
    assert expr_a.matches(datetime(2026, 10, 22, 12, 5, tzinfo=UTC), "America/New_York") is True

    lease_calls = 0
    poll_calls = 0
    polls_done = asyncio.Event()

    class _CountingLeaseBackend(MemoryQueueBackend):
        async def acquire_lease(
            self,
            lease_key: str,
            owner_id: str,
            ttl_seconds: float,
            *,
            slot: str | None = None,
        ) -> Any:
            nonlocal lease_calls
            lease_calls += 1
            return await super().acquire_lease(lease_key, owner_id, ttl_seconds, slot=slot)

        async def dequeue(
            self,
            lanes: Sequence[Literal["cpu", "io", "agent"]],
            *,
            batch_size: int = 1,
            timeout_seconds: float = 0.0,
        ) -> list[TaskEnvelope]:
            nonlocal poll_calls
            poll_calls += 1
            if poll_calls >= 5:
                polls_done.set()
            return await super().dequeue(lanes, batch_size=batch_size, timeout_seconds=timeout_seconds)

    backend = _CountingLeaseBackend(QueueConfig(backend_url="memory://"))
    queue_service = QueueService(backend=backend)

    @task(lane="io")
    def tick_job() -> str:
        return "ticked"

    queue_service.register(tick_job)
    scheduler = CronScheduler(queue_service)
    scheduler.register("five_min", "*/5 * * * *", "tick_job")

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=queue_service,
        scheduler=scheduler,
    )
    run_task = asyncio.create_task(runner.run(poll_interval_s=0.005))
    try:
        await asyncio.wait_for(polls_done.wait(), timeout=2.0)
        await runner.stop()
        await asyncio.wait_for(run_task, timeout=2.0)
        assert lease_calls == 1

        before_direct = lease_calls
        await scheduler.tick(now=datetime(2026, 10, 22, 12, 10, tzinfo=UTC))
        assert lease_calls == before_direct + 1
    finally:
        await runner.stop()
        await backend.close()


def test_cron_expression_matches_aware_to_utc_and_naive_with_non_utc() -> None:
    """CronExpression.matches converts aware datetimes to UTC and treats naive datetimes as UTC without shifting."""
    expr = CronExpression.parse("30 12 * * *")
    plus_two = timezone(timedelta(hours=2))
    assert _get_zoneinfo("UTC") is UTC
    assert expr.matches(datetime(2026, 10, 22, 14, 30, tzinfo=plus_two), "UTC") is True
    assert expr.matches(datetime(2026, 10, 22, 12, 30, tzinfo=plus_two), "UTC") is False
    assert expr.matches(datetime(2026, 10, 22, 12, 30), "America/New_York") is True
    assert expr.matches(datetime(2026, 10, 22, 16, 30), "America/New_York") is False


async def test_worker_runner_back_to_back_short_tasks_skip_spurious_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Clearing a pending heartbeat stop event for a back-to-back task does not emit a premature heartbeat."""
    backend = MemoryQueueBackend(QueueConfig(backend_url="memory://"))
    queue_service = QueueService(backend=backend)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=queue_service,
        heartbeat_interval_seconds=60.0,
    )
    sent = 0

    async def _count_heartbeat(_self: WorkerRunner) -> None:
        nonlocal sent
        sent += 1

    monkeypatch.setattr(WorkerRunner, "_send_batched_heartbeats", _count_heartbeat)
    loop = asyncio.get_running_loop()
    dummy_task = asyncio.create_task(asyncio.Event().wait())
    env1 = TaskEnvelope(task_id="short-1", task_name="t", lane="io")
    env2 = TaskEnvelope(task_id="short-2", task_name="t", lane="io")
    try:
        runner._active_heartbeats["short-1"] = (env1, dummy_task)
        runner._ensure_heartbeat_loop()
        tick1: asyncio.Future[None] = loop.create_future()
        loop.call_soon(tick1.set_result, None)
        await tick1

        stop_evt = runner._heartbeat_stop
        assert stop_evt is not None
        runner._active_heartbeats.pop("short-1")
        stop_evt.set()
        runner._active_heartbeats["short-2"] = (env2, dummy_task)
        runner._ensure_heartbeat_loop()

        for _ in range(3):
            tick: asyncio.Future[None] = loop.create_future()
            loop.call_soon(tick.set_result, None)
            await tick

        assert sent == 0
    finally:
        runner._active_heartbeats.clear()
        dummy_task.cancel()
        await asyncio.gather(dummy_task, return_exceptions=True)
        await runner.stop()
        await backend.close()


async def _build_two_worker_backends(
    backend_kind: str,
    tmp_path: Path,
) -> tuple[Any, Any, str | None]:
    if backend_kind == "memory":
        cfg = QueueConfig(backend_url="memory://", visibility_timeout_seconds=0.04, consumer_name="worker-a")
        shared = MemoryQueueBackend(cfg)
        return shared, shared, None
    if backend_kind == "sqlite":
        dsn = f"sqlite:///{tmp_path / f'fenced_{uuid.uuid4().hex[:8]}.db'}"
        b1 = SQLiteQueueBackend(
            QueueConfig(backend_url=dsn, visibility_timeout_seconds=0.04, consumer_name="worker-1"),
            dsn=dsn,
            auto_create_schema=True,
        )
        b2 = SQLiteQueueBackend(
            QueueConfig(backend_url=dsn, visibility_timeout_seconds=30.0, consumer_name="worker-2"),
            dsn=dsn,
            auto_create_schema=True,
        )
        await b1.ensure_schema()
        await b2.ensure_schema()
        return b1, b2, None
    ring_name = f"test-fenced-{uuid.uuid4().hex[:10]}"
    shm1 = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://{ring_name}", visibility_timeout_seconds=0.04, consumer_name="worker-1"),
        ring_name=ring_name,
    )
    shm2 = SharedQueueBackend(
        QueueConfig(backend_url=f"shm://{ring_name}", visibility_timeout_seconds=30.0, consumer_name="worker-2"),
        ring_name=ring_name,
    )
    return shm1, shm2, ring_name


@pytest.mark.parametrize("backend_kind", ["memory", "sqlite", "shm"])
@pytest.mark.parametrize("peer_state", ["reclaimed_active", "reclaimed_completed"])
async def test_worker_runner_lost_claim_fences_without_clobbering_reclaimed_or_completed_job(
    backend_kind: str,
    peer_state: str,
    tmp_path: Path,
) -> None:
    """Lost visibility claims unwind as fenced without cancelling reclaimed jobs, clobbering results, or releasing keys."""
    b1, b2, ring_name = await _build_two_worker_backends(backend_kind, tmp_path)
    svc1 = QueueService(backend=b1)
    svc2 = QueueService(backend=b2) if b2 is not b1 else svc1
    started = asyncio.Event()
    unwound = asyncio.Event()
    idem_key = f"idemp-{backend_kind}-{peer_state}"

    @task(lane="io", key=idem_key, unique_by="task", unique_until="terminal")
    async def slow_unique_job() -> dict[str, Any]:
        started.set()
        try:
            await asyncio.sleep(10.0)
        except (asyncio.CancelledError, JobCancelledError):
            unwound.set()
            raise
        return {"owner": "worker-1"}

    svc1.register(slow_unique_job)
    if svc2 is not svc1:
        svc2.register(slow_unique_job)

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=svc1,
        heartbeat_interval_seconds=0.05,
        heartbeat_miss_threshold=1,
        reap_interval_seconds=60.0,
    )
    try:
        enqueued = await svc1.enqueue("slow_unique_job")
        claimed1 = (await b1.dequeue(["io"], batch_size=1))[0]
        assert claimed1.task_id == enqueued.task_id

        outcome1 = svc1.new_envelope_outcome()
        exec_task = asyncio.create_task(svc1.process_envelope_with_outcome(claimed1, outcome=outcome1))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        await asyncio.sleep(0.06)
        if backend_kind == "sqlite":
            reaped = await b2.reap_stale(lease_seconds=0.04)
            assert reaped == 1
        reclaimed = await b2.dequeue(["io"], batch_size=1)
        assert len(reclaimed) == 1
        claimed2 = reclaimed[0]
        assert claimed2.task_id == enqueued.task_id

        if peer_state == "reclaimed_completed":
            assert await b2.ack(claimed2) is True
            await b2.astore_result(
                TaskResultRecord(
                    task_id=claimed2.task_id,
                    status="completed",
                    result={"owner": "worker-2", "value": 42},
                    completed_at=time.time(),
                )
            )

        runner._active_heartbeats[claimed1.task_id] = (claimed1, exec_task)
        await runner._send_batched_heartbeats()
        await asyncio.wait_for(unwound.wait(), timeout=2.0)
        with pytest.raises((asyncio.CancelledError, JobCancelledError)):
            await exec_task

        assert outcome1.status == "fenced"

        if peer_state == "reclaimed_active":
            assert await b2.has_identity(idem_key) is True
            if backend_kind == "memory":
                assert idem_key in svc1._active_identities
            active_task = await svc2.get_task(claimed2.task_id)
            assert active_task is not None
            assert active_task.status in {"running", "claimed", "in_flight"}
            assert await svc2.get_result(claimed2.task_id) is None
            assert await b2.ack(claimed2) is True
        else:
            task_after = await svc2.get_task(claimed2.task_id)
            assert task_after is not None
            assert task_after.status == "completed"
            result_after = await svc2.get_result(claimed2.task_id)
            assert result_after is not None
            assert result_after.status == "completed"
            assert result_after.result == {"owner": "worker-2", "value": 42}
    finally:
        runner._active_heartbeats.clear()
        await runner.stop()
        await svc1.close()
        if svc2 is not svc1:
            await svc2.close()
        if ring_name is not None:
            SharedQueueBackend(
                QueueConfig(backend_url=f"shm://{ring_name}"),
                ring_name=ring_name,
            ).unlink()


@pytest.mark.parametrize(
    "hb_result",
    [
        False,
        0,
        QueueHeartbeatResult(missed_job_ids=frozenset({"task-hb-loss"})),
    ],
    ids=["bool-false", "int-zero", "missed-job-id"],
)
@pytest.mark.parametrize("unwind_mode", ["cancelled_error", "job_cancelled_error"])
async def test_worker_runner_lost_claim_heartbeat_shapes_fence_without_settling(
    hb_result: Any,
    unwind_mode: str,
) -> None:
    """All claim-loss heartbeat shapes mark claim lost and unwind as fenced without cancelling or releasing identity."""
    backend = MemoryQueueBackend(QueueConfig(backend_url="memory://", visibility_timeout_seconds=0.02))
    service = QueueService(backend=backend)
    started = asyncio.Event()
    idem_key = f"idemp-hb-{unwind_mode}"

    @task(lane="io", key=idem_key, unique_by="task", unique_until="terminal")
    async def cooperative_job() -> str:
        ctx = require_current_task_context()
        started.set()
        if unwind_mode == "job_cancelled_error":
            await ctx.wait_cancelled()
            ctx.raise_if_cancelled()
        await asyncio.sleep(10.0)
        return "worker-1"

    service.register(cooperative_job)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=service,
        heartbeat_miss_threshold=1,
    )
    try:
        env = await service.enqueue("cooperative_job")
        claimed1 = (await backend.dequeue(["io"], batch_size=1))[0]
        outcome = service.new_envelope_outcome()
        exec_task = asyncio.create_task(service.process_envelope_with_outcome(claimed1, outcome=outcome))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        await asyncio.sleep(0.03)
        claimed2 = (await backend.dequeue(["io"], batch_size=1))[0]
        assert claimed2.task_id == env.task_id

        signal = (
            QueueHeartbeatResult(missed_job_ids=frozenset({claimed1.task_id}))
            if isinstance(hb_result, QueueHeartbeatResult)
            else hb_result
        )
        runner._active_heartbeats[claimed1.task_id] = (claimed1, exec_task)
        runner._apply_heartbeat_result(signal, claimed1.task_id, exec_task)

        with pytest.raises((asyncio.CancelledError, JobCancelledError)):
            await exec_task

        assert outcome.status == "fenced"
        assert idem_key in service._active_identities
        assert await backend.ack(claimed2) is True
    finally:
        runner._active_heartbeats.clear()
        await runner.stop()
        await service.close()


@pytest.mark.parametrize("exc_kind", ["non_retryable", "final_attempt", "stale_explicit_cancel"])
async def test_fenced_failure_and_stale_cancel_preserve_reclaimed_owner_and_identity(
    exc_kind: str,
    tmp_path: Path,
) -> None:
    """Fenced NonRetryableError, final-attempt failure, and stale explicit cancel never clobber a reclaimed job."""
    dsn = f"sqlite:///{tmp_path / f'fenced_fail_{exc_kind}.db'}"
    b1 = SQLiteQueueBackend(
        QueueConfig(backend_url=dsn, visibility_timeout_seconds=0.02, consumer_name="worker-1"),
        dsn=dsn,
        auto_create_schema=True,
    )
    b2 = SQLiteQueueBackend(
        QueueConfig(backend_url=dsn, visibility_timeout_seconds=30.0, consumer_name="worker-2"),
        dsn=dsn,
        auto_create_schema=True,
    )
    svc1 = QueueService(backend=b1)
    svc2 = QueueService(backend=b2)
    proceed = asyncio.Event()
    started = asyncio.Event()
    idem_key = f"idemp-fail-{exc_kind}"

    @task(
        lane="io",
        key=idem_key,
        unique_by="task",
        unique_until="terminal",
        retry_policy=TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.0),
    )
    async def failing_job() -> str:
        started.set()
        await proceed.wait()
        if exc_kind == "non_retryable":
            msg = "fatal"
            raise NonRetryableError(msg)
        if exc_kind == "stale_explicit_cancel":
            msg = "cancelled stale"
            raise JobCancelledError(msg)
        msg = "boom"
        raise RuntimeError(msg)

    svc1.register(failing_job)
    svc2.register(failing_job)
    try:
        env = await svc1.enqueue("failing_job")
        claimed1 = (await b1.dequeue(["io"], batch_size=1))[0]
        outcome = svc1.new_envelope_outcome()
        exec_task = asyncio.create_task(
            svc1.process_envelope_with_outcome(
                claimed1,
                outcome=outcome,
                _attempt_override=2 if exc_kind == "final_attempt" else None,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2.0)

        await asyncio.sleep(0.04)
        assert await b2.reap_stale(lease_seconds=0.02) == 1
        claimed2 = (await b2.dequeue(["io"], batch_size=1))[0]
        assert claimed2.task_id == env.task_id
        assert await b2.ack(claimed2, result={"winner": "worker-2"}) is True

        proceed.set()
        with pytest.raises((NonRetryableError, JobCancelledError, RuntimeError)):
            await exec_task

        assert outcome.status == "fenced"
        assert outcome.dead_lettered is False
        assert await b2.has_identity(idem_key) is True
        task_after = await svc2.get_task(env.task_id)
        assert task_after is not None
        assert task_after.status == "completed"
        result_after = await svc2.get_result(env.task_id)
        assert result_after is not None
        assert result_after.status == "completed"
        assert result_after.result == {"winner": "worker-2"}
    finally:
        await svc1.close()
        await svc2.close()


async def test_cancel_task_include_running_persists_result_avoids_cooperative_race_and_fences_stale_context() -> None:
    """QueueService.cancel_task awaits backend cancellation first, persists cancelled result, and fences stale local contexts."""
    backend = MemoryQueueBackend(QueueConfig(backend_url="memory://", visibility_timeout_seconds=30.0))
    service = QueueService(backend=backend)
    started = asyncio.Event()

    @task(lane="io")
    async def cooperative_waiter() -> str:
        ctx = require_current_task_context()
        started.set()
        await ctx.wait_cancelled()
        ctx.raise_if_cancelled()
        return "done"

    service.register(cooperative_waiter)
    try:
        env = await service.enqueue("cooperative_waiter")
        claimed = (await backend.dequeue(["io"], batch_size=1))[0]
        outcome = service.new_envelope_outcome()
        exec_task = asyncio.create_task(service.process_envelope_with_outcome(claimed, outcome=outcome))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        cancelled = await service.cancel_task(env.task_id, include_running=True)
        assert cancelled is True
        with pytest.raises((JobCancelledError, asyncio.CancelledError)):
            await exec_task

        assert outcome.status == "cancelled"
        res = await service.get_result(env.task_id)
        assert res is not None
        assert res.status == "cancelled"
        events = await service.list_events(env.task_id)
        assert sum(1 for evt in events if evt.event_type == "cancelled") == 1

        started.clear()
        env2 = await service.enqueue("cooperative_waiter")
        claimed2 = (await backend.dequeue(["io"], batch_size=1))[0]
        outcome2 = service.new_envelope_outcome()
        exec_task2 = asyncio.create_task(service.process_envelope_with_outcome(claimed2, outcome=outcome2))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        assert await backend.ack(claimed2) is True
        stale_cancelled = await service.cancel_task(env2.task_id, include_running=True)
        assert stale_cancelled is False
        with pytest.raises((JobCancelledError, asyncio.CancelledError)):
            await exec_task2
        assert outcome2.status == "fenced"
        events2 = await service.list_events(env2.task_id)
        assert all(evt.event_type != "cancelled" for evt in events2)
    finally:
        await service.close()


@pytest.mark.parametrize("unwind_case", ["non_retryable", "retryable_exception", "unrequested_cancel"])
async def test_fenced_unwind_skips_terminal_events_error_metrics_and_run_next_local_retry(
    unwind_case: str,
) -> None:
    """Fenced non-DLQ nack, unrequested cancel release, runner metrics, and run_next retries stay fenced."""
    backend = MemoryQueueBackend(QueueConfig(backend_url="memory://", visibility_timeout_seconds=0.02))
    service = QueueService(backend=backend)
    started = asyncio.Event()
    proceed = asyncio.Event()

    @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=3, initial_backoff_seconds=0.0))
    async def flaky_job() -> str:
        started.set()
        await proceed.wait()
        if unwind_case == "non_retryable":
            msg = "fatal"
            raise NonRetryableError(msg)
        msg = "transient"
        raise RuntimeError(msg)

    service.register(flaky_job)
    exporter = SpanExporter()
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=service,
        span_exporter=exporter,
    )
    try:
        env = await service.enqueue("flaky_job")
        claimed1 = (await backend.dequeue(["io"], batch_size=1))[0]
        guarded_task = asyncio.create_task(runner._process_envelope_guarded(claimed1, lane_key="io"))
        await asyncio.wait_for(started.wait(), timeout=2.0)

        await asyncio.sleep(0.03)
        claimed2 = (await backend.dequeue(["io"], batch_size=1))[0]
        assert claimed2.task_id == env.task_id

        if unwind_case == "unrequested_cancel":
            guarded_task.cancel()
        else:
            proceed.set()

        with pytest.raises((NonRetryableError, RuntimeError, asyncio.CancelledError)):
            await guarded_task

        events = await service.list_events(env.task_id)
        assert all(evt.event_type not in {"failed", "cancelled", "dead_lettered"} for evt in events)
        lane_metrics = runner.metrics.get("io")
        if unwind_case == "unrequested_cancel":
            assert lane_metrics is None or (lane_metrics.failed_total == 0 and lane_metrics.dlq_total == 0)
        else:
            assert lane_metrics is not None
            assert lane_metrics.failed_total == 1
            assert lane_metrics.dlq_total == 0
        spans = exporter.drain_spans()
        assert spans
        assert spans[-1].attributes["status"] == "fenced"
        assert spans[-1].status_code == 200
        assert await backend.ack(claimed2) is True

        if unwind_case == "retryable_exception":
            attempts = 0
            started.clear()
            proceed.clear()

            @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=3, initial_backoff_seconds=0.0))
            async def run_next_job() -> str:
                nonlocal attempts
                attempts += 1
                ctx = require_current_task_context()
                ctx.mark_claim_lost("lost claim mid-attempt")
                msg = "boom"
                raise RuntimeError(msg)

            service.register(run_next_job)
            await service.enqueue("run_next_job")
            with pytest.raises(RuntimeError, match="boom"):
                await service.run_next()
            assert attempts == 1
    finally:
        await runner.stop()
        await service.close()


@pytest.mark.parametrize(
    ("configured_threshold", "expected_threshold"),
    [
        (None, 2),
        (0, 1),
        (-3, 1),
        (3, 3),
    ],
)
async def test_worker_runner_heartbeat_miss_threshold_and_locked_handling(
    configured_threshold: int | None,
    expected_threshold: int,
) -> None:
    """Consecutive heartbeat misses cancel only at threshold, reset on touched, and ignore locked rows."""
    cfg = QueueConfig(
        backend_url="memory://",
        heartbeat_miss_threshold=2 if configured_threshold is None else configured_threshold,
    )
    assert cfg.heartbeat_miss_threshold == expected_threshold
    service = QueueService(config=cfg)
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=service,
    )
    assert runner.heartbeat_miss_threshold == expected_threshold

    async def _sleep() -> None:
        await asyncio.sleep(10.0)

    exec_task = asyncio.create_task(_sleep())
    try:
        env = TaskEnvelope(task_id="hb-thr-1", task_name="t", lane="io")
        runner._active_heartbeats[env.task_id] = (env, exec_task)
        assert _detect_heartbeat_claim_loss(
            QueueHeartbeatResult(locked_job_ids=frozenset({env.task_id})), env.task_id
        ) == (
            "locked",
            "",
        )

        if expected_threshold > 1:
            runner._apply_heartbeat_result(
                QueueHeartbeatResult(missed_job_ids=frozenset({env.task_id})),
                env.task_id,
                exec_task,
            )
            assert not exec_task.cancelling()
            runner._apply_heartbeat_result(
                QueueHeartbeatResult(locked_job_ids=frozenset({env.task_id})),
                env.task_id,
                exec_task,
            )
            assert runner._heartbeat_misses[env.task_id] == 1
            assert not exec_task.cancelling()
            runner._apply_heartbeat_result(
                QueueHeartbeatResult(touched_job_ids=frozenset({env.task_id})),
                env.task_id,
                exec_task,
            )
            assert env.task_id not in runner._heartbeat_misses

        for _ in range(expected_threshold - 1):
            runner._apply_heartbeat_result(
                QueueHeartbeatResult(missed_job_ids=frozenset({env.task_id})),
                env.task_id,
                exec_task,
            )
            assert not exec_task.cancelling()

        runner._apply_heartbeat_result(
            QueueHeartbeatResult(missed_job_ids=frozenset({env.task_id})),
            env.task_id,
            exec_task,
        )
        with pytest.raises(asyncio.CancelledError):
            await exec_task

        cancel_task = asyncio.create_task(_sleep())
        env2 = TaskEnvelope(task_id="hb-thr-2", task_name="t", lane="io")
        runner._active_heartbeats[env2.task_id] = (env2, cancel_task)
        runner._apply_heartbeat_result(
            QueueHeartbeatResult(cancel_requested_job_ids=frozenset({env2.task_id})),
            env2.task_id,
            cancel_task,
        )
        with pytest.raises(asyncio.CancelledError):
            await cancel_task
    finally:
        if not exec_task.done():
            exec_task.cancel()
            await asyncio.gather(exec_task, return_exceptions=True)
        runner._active_heartbeats.clear()
        await runner.stop()
        await service.close()


@pytest.mark.parametrize("failure_mode", ["runtime_error", "cancelled_error"])
async def test_worker_runner_teardown_exception_preserves_primary_error(
    failure_mode: Literal["runtime_error", "cancelled_error"],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Teardown errors in telemetry or metrics log warnings without replacing primary errors or cancellations."""
    service = QueueService(QueueConfig(backend_url="memory://"))
    started = asyncio.Event()

    @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=1, initial_backoff_seconds=0.0))
    async def guarded_job() -> None:
        started.set()
        if failure_mode == "cancelled_error":
            await asyncio.sleep(10.0)
        msg = "primary failure"
        raise RuntimeError(msg)

    service.register(guarded_job)

    class _ExplodingExporter(SpanExporter):
        def record_span(self, span: Any) -> None:
            _ = span
            msg = "span sink offline"
            raise OSError(msg)

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=service,
        span_exporter=_ExplodingExporter(),
    )
    try:
        await service.enqueue("guarded_job")
        claimed = (await service.backend.dequeue(["io"], batch_size=1))[0]
        with caplog.at_level(logging.WARNING, logger="vertebra.framework.queues.runner"):
            if failure_mode == "cancelled_error":
                t = asyncio.create_task(runner._process_envelope_guarded(claimed, lane_key="io"))
                await asyncio.wait_for(started.wait(), timeout=2.0)
                t.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await t
            else:
                with pytest.raises(RuntimeError, match="primary failure"):
                    await runner._process_envelope_guarded(claimed, lane_key="io")
        assert any("Failed to record telemetry span during task teardown" in rec.message for rec in caplog.records)
    finally:
        await runner.stop()
        await service.close()


@pytest.mark.parametrize(
    ("config_kwargs", "task_explicit", "call_override", "expected_retries", "expected_delay"),
    [
        (
            {"retry_policy": TaskRetryPolicy(max_retries=5, initial_backoff_seconds=4.0, jitter_ratio=0.0)},
            None,
            None,
            5,
            4.0,
        ),
        (
            {"retry_backoff": 2.5},
            None,
            None,
            3,
            2.5,
        ),
        (
            {"retry_policy": TaskRetryPolicy(max_retries=5, initial_backoff_seconds=4.0, jitter_ratio=0.0)},
            TaskRetryPolicy(max_retries=4, initial_backoff_seconds=1.5, jitter_ratio=0.0),
            None,
            4,
            1.5,
        ),
        (
            {"retry_policy": TaskRetryPolicy(max_retries=5, initial_backoff_seconds=4.0, jitter_ratio=0.0)},
            TaskRetryPolicy(max_retries=4, initial_backoff_seconds=1.5, jitter_ratio=0.0),
            TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.25, jitter_ratio=0.0),
            2,
            0.25,
        ),
    ],
)
async def test_queue_retry_policy_precedence_and_envelope_wire_compat(
    config_kwargs: dict[str, Any],
    task_explicit: TaskRetryPolicy | None,
    call_override: TaskRetryPolicy | None,
    expected_retries: int,
    expected_delay: float,
) -> None:
    """Retry policy resolves per-call > explicit @task > QueueConfig > default and keeps wire compatibility."""
    with pytest.raises(ValueError, match="retry_backoff"):
        QueueConfig(retry_backoff=-1.0)
    with pytest.raises(ValueError, match="retry_backoff"):
        QueueConfig(retry_backoff=cast("Any", True))

    legacy_wire = msgspec.json.encode(
        ["t1", "legacy", "io", [], {}, 1, 3, 0.0, None, None, None, None, 0, None, None, {}]
    )
    decoded_legacy = msgspec.json.decode(legacy_wire, type=TaskEnvelope)
    assert decoded_legacy.retry_policy is None

    cfg = QueueConfig(backend_url="memory://", **config_kwargs)
    recorded_delays: list[float | None] = []

    class _CapturingMemoryBackend(MemoryQueueBackend):
        async def nack_with_status(
            self,
            envelope: TaskEnvelope,
            *,
            error: Exception | str,
            delay_seconds: float | None = None,
            send_to_dlq: bool = False,
        ) -> tuple[bool, DeadLetterEntry | None]:
            recorded_delays.append(delay_seconds)
            return await super().nack_with_status(
                envelope,
                error=error,
                delay_seconds=delay_seconds,
                send_to_dlq=send_to_dlq,
            )

    service = QueueService(config=cfg, backend=_CapturingMemoryBackend(cfg))

    @task(lane="io", retry_policy=task_explicit)
    async def retry_target() -> None:
        msg = "transient failure"
        raise RuntimeError(msg)

    service.register(retry_target)
    try:
        bound = retry_target.using(service=service)
        if call_override is not None:
            bound = bound.using(retry_policy=call_override)
        result = await bound.enqueue()
        claimed = (await service.backend.dequeue(["io"], batch_size=1))[0]
        assert claimed.task_id == result.task_id
        assert claimed.max_retries == expected_retries

        with pytest.raises(RuntimeError, match="transient failure"):
            await service.process_envelope(claimed)
        assert recorded_delays and recorded_delays[0] is not None
        if "retry_backoff" in config_kwargs and task_explicit is None and call_override is None:
            assert recorded_delays[0] == pytest.approx(expected_delay, rel=0.1)
        else:
            assert recorded_delays[0] == pytest.approx(expected_delay)
    finally:
        await service.close()


@pytest.mark.parametrize("case", ["retry_default", "dlq_default", "non_retryable", "sanitized"])
async def test_queue_failure_logging_exc_info_and_error_sanitizer(
    case: Literal["retry_default", "dlq_default", "non_retryable", "sanitized"],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Failure logging emits WARNING/ERROR with exc_info control and error_sanitizer redacts sensitive text."""
    sanitizer = (lambda exc, env: f"redacted({type(exc).__name__}:{env.task_name})") if case == "sanitized" else None
    service = QueueService(QueueConfig(backend_url="memory://", error_sanitizer=sanitizer))

    @task(
        lane="io",
        retry_policy=TaskRetryPolicy(
            max_retries=2 if case in {"retry_default", "sanitized"} else 1,
            initial_backoff_seconds=0.0,
        ),
    )
    async def fail_job() -> None:
        if case == "non_retryable":
            msg = "bad input secret-token"
            raise NonRetryableError(msg)
        msg = "boom secret-token"
        raise RuntimeError(msg)

    service.register(fail_job)
    try:
        env = await service.enqueue("fail_job")
        claimed = (await service.backend.dequeue(["io"], batch_size=1))[0]
        with (
            caplog.at_level(logging.WARNING, logger="vertebra.framework.queues"),
            pytest.raises((NonRetryableError, RuntimeError)),
        ):
            await service.process_envelope(claimed)

        records = [rec for rec in caplog.records if "fail_job" in rec.getMessage()]
        assert len(records) == 1
        rec = records[0]
        if case == "retry_default":
            assert rec.levelno == logging.WARNING
            assert isinstance(rec.exc_info, tuple) and rec.exc_info[0] is RuntimeError
            assert getattr(rec, "queue_task_id", None) == env.task_id
        elif case == "dlq_default":
            assert rec.levelno == logging.ERROR
            assert isinstance(rec.exc_info, tuple) and rec.exc_info[0] is RuntimeError
            assert getattr(rec, "queue_task_dead_lettered", False) is True
        elif case == "non_retryable":
            assert rec.levelno == logging.ERROR
            assert rec.exc_info is None
        else:
            assert rec.levelno == logging.WARNING
            assert rec.exc_info is None
            assert "secret-token" not in rec.getMessage()
            assert "redacted(RuntimeError:fail_job)" in rec.getMessage()
            events = await service.list_events(env.task_id)
            assert all("secret-token" not in str(evt.payload) for evt in events)
            assert any("redacted(RuntimeError:fail_job)" in str(evt.payload) for evt in events)
    finally:
        await service.close()


@pytest.mark.parametrize("hook_mode", ["sync", "async", "raising"])
async def test_worker_runner_and_plugin_on_maintenance_complete_hook(
    hook_mode: Literal["sync", "async", "raising"],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Maintenance sweeps invoke on_maintenance_complete via QueueConfig/QueuePlugin and log callback failures."""
    seen: list[MaintenanceSweepResult] = []

    def _sync_hook(res: MaintenanceSweepResult) -> None:
        seen.append(res)

    async def _async_hook(res: MaintenanceSweepResult) -> None:
        seen.append(res)

    def _raising_hook(res: MaintenanceSweepResult) -> None:
        seen.append(res)
        msg = "hook exploded"
        raise RuntimeError(msg)

    hook: Any = {"sync": _sync_hook, "async": _async_hook, "raising": _raising_hook}[hook_mode]

    class _ReapStore:
        async def reap_stale(self) -> int:
            return 2

    class _ReapBackend(MemoryQueueBackend):
        @property
        def store(self) -> Any:
            return _ReapStore()

    cfg = QueueConfig(backend_url="memory://", on_maintenance_complete=hook)
    plugin = QueuePlugin(
        queue_service=QueueService(config=cfg, backend=_ReapBackend(cfg)),
        on_maintenance_complete=hook,
        terminal_retention_seconds=60.0,
        purge_interval_seconds=1.0,
    )
    assert plugin.on_maintenance_complete is hook
    assert plugin.service.config.on_maintenance_complete is hook

    plugin_from_cfg = QueuePlugin(config=QueueConfig(backend_url="memory://"), on_maintenance_complete=hook)
    assert plugin_from_cfg.service.config.on_maintenance_complete is hook
    await plugin_from_cfg.service.close()
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=plugin.service,
        reap_interval_seconds=0.0,
        purge_interval_seconds=1.0,
        terminal_retention_seconds=60.0,
    )
    try:
        with caplog.at_level(logging.WARNING, logger="vertebra.framework.queues.runner"):
            assert await runner._maybe_reap_stale(force=True) == 2
            assert await runner._maybe_purge_terminal(force=True) == 0
        assert [item.kind for item in seen] == ["reap_stale", "purge_terminal"]
        assert seen[0].count == 2
        assert seen[1].count == 0
        if hook_mode == "raising":
            assert sum(1 for rec in caplog.records if "on_maintenance_complete callback failed" in rec.message) == 2
    finally:
        await runner.stop()
        await plugin.service.close()


async def test_worker_runner_reap_stale_calls_backend_method_before_store() -> None:
    """WorkerRunner._maybe_reap_stale prefers backend.reap_stale() so visibility_timeout_seconds and _ensure_ready apply."""
    calls: list[str] = []

    class _InnerStore:
        async def reap_stale(self) -> int:
            calls.append("store")
            return 99

    class _BackendWithReap(MemoryQueueBackend):
        @property
        def store(self) -> Any:
            return _InnerStore()

        async def reap_stale(self) -> int:
            calls.append("backend")
            return 3

    cfg = QueueConfig(backend_url="memory://", visibility_timeout_seconds=12.5)
    service = QueueService(config=cfg, backend=_BackendWithReap(cfg))
    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        queue_service=service,
        reap_interval_seconds=0.0,
    )
    try:
        reaped = await runner._maybe_reap_stale(force=True)
        assert reaped == 3
        assert calls == ["backend"]
    finally:
        await runner.stop()
        await service.close()


@pytest.mark.parametrize(
    ("expr", "dt", "expected"),
    [
        ("0 9 * JAN MON", datetime(2026, 1, 5, 9, 0, tzinfo=UTC), True),
        ("0 9 * JAN MON", datetime(2026, 2, 2, 9, 0, tzinfo=UTC), False),
        ("30 14 * mar-may mon-fri", datetime(2026, 4, 15, 14, 30, tzinfo=UTC), True),
        ("30 14 * mar-may mon-fri", datetime(2026, 4, 18, 14, 30, tzinfo=UTC), False),
        ("0 0 * JAN,JUN,DEC SUN,SAT", datetime(2026, 6, 6, 0, 0, tzinfo=UTC), True),
        ("0 0 * JAN/6 SUN", datetime(2026, 7, 5, 0, 0, tzinfo=UTC), True),
    ],
)
def test_cron_expression_utc_tzdata_and_named_fields(expr: str, dt: datetime, expected: bool) -> None:
    """CronExpression resolves UTC/Etc/UTC directly, suggests tzdata on missing zones, and parses month/weekday names."""
    assert _get_zoneinfo("UTC") is UTC
    assert _get_zoneinfo("Etc/UTC") is UTC
    with pytest.raises(ValueError, match="tzdata"):
        _get_zoneinfo("Mars/Olympus_Mons")

    parsed = CronExpression.parse(expr)
    assert parsed.matches(dt, "Etc/UTC") is expected


class _TrackedMemoryBackend(MemoryQueueBackend):
    """MemoryQueueBackend recording close invocations for lifespan verification."""

    def __init__(self) -> None:
        super().__init__()
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()


@pytest.mark.parametrize("raise_on_body", [False, True])
async def test_asgi_queue_helpers_and_lifespan_cleanup(raise_on_body: bool) -> None:
    """ASGI queue helpers attach services and close the backend on both normal and raising exits."""
    app = SimpleNamespace(state=SimpleNamespace())
    backend = _TrackedMemoryBackend()
    service = QueueService(config=QueueConfig(), backend=backend)
    attached = attach_queue_service(app, service)
    assert attached is service
    assert get_queue_service(app) is service

    lanes = [LaneConfig(queue_name="default", concurrency=1, lane_kind="io")]
    if raise_on_body:
        with pytest.raises(RuntimeError, match="boom"):
            async with queue_lifespan(app, lanes=lanes, run_worker=True) as active:
                assert active is service
                await asyncio.sleep(0.02)
                msg = "boom"
                raise RuntimeError(msg)
    else:
        async with queue_lifespan(app, lanes=lanes, run_worker=True) as active:
            assert active is service
            await asyncio.sleep(0.02)

    assert backend.close_calls == 1


async def test_run_due_schedules_uses_the_calendar_for_weekdays() -> None:
    """Use an actual leap day and accept both cron spellings of Sunday."""
    service = QueueService(backend=MemoryQueueBackend())

    @task(cron=CronSchedule(expression="0 0 29 2 4"))
    async def leap_day() -> str:
        return "Thursday"

    @task(cron=CronSchedule(expression="@weekly"))
    async def weekly() -> str:
        return "Sunday"

    try:
        service.register(leap_day)
        service.register(weekly)
        with pytest.raises(ValueError, match="does not match"):
            await service.run_due_schedules(year=2024, month=2, day_of_month=29, day_of_week=3)
        with pytest.raises(ValueError, match="between 0 and 7"):
            await service.run_due_schedules(year=2024, month=2, day_of_month=29, day_of_week=11)
        assert await service.run_due_schedules(year=2024, month=2, day_of_month=29) == ["Thursday"]
        assert await service.run_due_schedules(year=2024, month=3, day_of_month=3, day_of_week=0) == ["Sunday"]
        assert await service.run_due_schedules(year=2024, month=3, day_of_month=10, day_of_week=7) == ["Sunday"]
    finally:
        await service.close()


class _WorkerAppConfig:
    """Test DI service class for worker execution and DI fast-path tests."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix


async def test_cancellation_while_logging_start_releases_the_claim() -> None:
    """A worker interrupted before invocation leaves the task available for another attempt."""
    started = asyncio.Event()

    class PausedBackend(MemoryQueueBackend):
        __slots__ = ()

        async def append_event(self, task_id: str, event_type: str, *args: Any, **kwargs: Any) -> None:
            if event_type == "started" and not started.is_set():
                started.set()
                await asyncio.Event().wait()

    @task
    async def queued_work() -> int:
        return 42

    service = QueueService(backend=PausedBackend())
    try:
        service.register(queued_work)
        envelope = await service.enqueue("queued_work")
        worker = asyncio.create_task(service.run_next())
        async with asyncio.timeout(5):
            await started.wait()
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker
        assert not service.mark_task_cancelled(envelope.task_id)
        assert await service.run_next() == 42
    finally:
        await service.close()


async def test_worker_execution_offloads_default_sync_task_to_thread() -> None:
    """Verify QueueService runs default sync @task in a worker thread unless sync_to_thread=False."""
    service = QueueService(QueueConfig(backend_url="memory://"))

    @task
    def default_sync_job(value: int) -> tuple[int, int]:
        return value * 2, threading.get_ident()

    @task(sync_to_thread=False)
    def inline_sync_job(value: int) -> tuple[int, int]:
        return value * 3, threading.get_ident()

    service.register(default_sync_job)
    service.register(inline_sync_job)

    loop_tid = threading.get_ident()
    await service.enqueue("default_sync_job", 21)
    doubled, worker_tid = await service.run_next()
    assert doubled == 42
    assert worker_tid != loop_tid

    await service.enqueue("inline_sync_job", 7)
    tripled, inline_tid = await service.run_next()
    assert tripled == 21
    assert inline_tid == loop_tid
    await service.close()


async def test_run_next_and_process_envelope_inject_di_with_generator_teardown() -> None:
    """Verify QueueService.run_next() and process_envelope() both inject DI providers and tear down generators."""
    events: list[str] = []

    def provide_sync_token() -> Iterator[str]:
        events.append("sync-enter")
        try:
            yield "tok-1"
        finally:
            events.append("sync-exit")

    async def provide_async_session(sync_tok: NamedDependency[str]) -> AsyncIterator[str]:
        events.append(f"async-enter:{sync_tok}")
        try:
            yield f"sess({sync_tok})"
        finally:
            events.append("async-exit")

    registry = DIRegistry(
        "queue-di",
        [
            Provider.value(_WorkerAppConfig("prod"), key=_WorkerAppConfig, scope="app"),
            Provider(provide_sync_token, key="sync_tok", scope="request"),
            Provider(provide_async_session, key="session", scope="handler"),
        ],
    )
    service = QueueService(QueueConfig(backend_url="memory://"), di_registry=registry)

    @task(lane="io")
    async def di_job(
        payload: str,
        cfg: TypeDependency[_WorkerAppConfig],
        session: NamedDependency[str],
        ctx: TaskExecutionContext,
        env: TaskEnvelope,
    ) -> str:
        events.append(f"body:{payload}")
        return f"{cfg.prefix}:{session}:{payload}:{ctx.task_id == env.task_id}"

    service.register(di_job)

    await service.enqueue("di_job", "via-run-next")
    res_run_next = await service.run_next()
    assert res_run_next == "prod:sess(tok-1):via-run-next:True"
    assert events == [
        "sync-enter",
        "async-enter:tok-1",
        "body:via-run-next",
        "async-exit",
        "sync-exit",
    ]

    events.clear()
    await service.enqueue("di_job", "via-process")
    drained = await service.drain_once()
    assert drained == ["prod:sess(tok-1):via-process:True"]
    assert events == [
        "sync-enter",
        "async-enter:tok-1",
        "body:via-process",
        "async-exit",
        "sync-exit",
    ]
    await service.close()


async def test_enqueue_rejects_di_parameter_overrides_while_direct_call_allows_them() -> None:
    """Verify enqueue and enqueue_sync reject caller-supplied DI parameters with TypeError."""
    service = QueueService(QueueConfig(backend_url="memory://"))

    @task(lane="io")
    async def guarded_task(
        user_id: int,
        cfg: TypeDependency[_WorkerAppConfig],
        token: NamedDependency[str],
        extra_dep: Annotated[str, Dependency(key="extra")],
        envelope: TaskEnvelope,
        ctx: TaskExecutionContext,
        _task_context: Any,
    ) -> str:
        return f"{user_id}:{cfg.prefix}:{token}:{extra_dep}:{envelope.task_id}:{ctx.task_id}:{_task_context}"

    service.register(guarded_task)
    assert guarded_task.dependency_parameter_names() == frozenset(
        {"cfg", "token", "extra_dep", "envelope", "ctx", "_task_context"}
    )
    assert list(guarded_task.payload_signature.parameters) == ["user_id"]

    with pytest.raises(TypeError, match="cfg"):
        await service.enqueue("guarded_task", 1, cfg=_WorkerAppConfig("fake"))
    with pytest.raises(TypeError, match="token"):
        service.enqueue_sync("guarded_task", 1, token="hack")
    with pytest.raises(TypeError, match="extra_dep"):
        await service.enqueue("guarded_task", 1, extra_dep="hack")
    with pytest.raises(TypeError, match="envelope"):
        await service.enqueue("guarded_task", 1, envelope="hack")
    with pytest.raises(TypeError, match="ctx"):
        await service.enqueue("guarded_task", 1, ctx="hack")
    with pytest.raises(TypeError, match="_task_context"):
        await service.enqueue("guarded_task", 1, _task_context="hack")
    with pytest.raises(TypeError):
        await service.enqueue("guarded_task", 1, _WorkerAppConfig("positional-override"))

    fake_env = TaskEnvelope(task_id="direct-1", task_name="guarded_task", lane="io")
    fake_ctx = TaskExecutionContext(task_id="direct-1", task_name="guarded_task")
    direct = await guarded_task(
        99,
        _WorkerAppConfig("test"),
        "tok",
        "ex",
        fake_env,
        fake_ctx,
        "raw-ctx",
    )
    assert direct == "99:test:tok:ex:direct-1:direct-1:raw-ctx"
    await service.close()


async def test_worker_runner_resolve_queue_service_auto_binds_app_di() -> None:
    """Verify WorkerRunner.resolve_queue_service automatically binds native Vertebra app DI onto QueueService."""
    qsvc = QueueService(QueueConfig(backend_url="memory://"))
    assert qsvc.di_registry is None

    app = Vertebra(
        dependencies={_WorkerAppConfig: Provider.value(_WorkerAppConfig("auto"), key=_WorkerAppConfig, scope="app")},
        state={QUEUE_SERVICE_STATE_KEY: qsvc},
    )

    resolved = WorkerRunner.resolve_queue_service(app)
    assert resolved is qsvc
    assert resolved.di_registry is app.dependency_registry
    assert resolved.app_di_context is app.dependency_context

    @task(lane="io")
    async def read_cfg(cfg: TypeDependency[_WorkerAppConfig]) -> str:
        return cfg.prefix

    qsvc.register(read_cfg)
    await qsvc.enqueue("read_cfg")
    assert await qsvc.run_next() == "auto"
    await app.shutdown()


@pytest.mark.parametrize(
    "config",
    [
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")),
    ],
    ids=["memory", "sqlite"],
)
async def test_run_next_retries_and_acks_with_fencing_across_backends(config: QueueConfig) -> None:
    """Verify deduplicated run_next retries transient failures and settles cleanly on success."""
    service = QueueService(config)
    attempts = 0

    @task(lane="io", retry_policy=TaskRetryPolicy(max_retries=2, initial_backoff_seconds=0.0))
    async def flaky_job(value: str) -> str:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg = "transient"
            raise RuntimeError(msg)
        return f"ok:{value}:{attempts}"

    service.register(flaky_job)
    env = await service.enqueue("flaky_job", "item")
    assert await service.run_next() == "ok:item:2"
    assert attempts == 2

    rec = await service.get_task(env.task_id)
    assert rec is not None
    assert rec.status == "completed"
    events = await service.list_events(env.task_id)
    event_types = [evt.event_type for evt in events]
    assert "failed" in event_types
    assert event_types[-1] == "completed"
    await service.close()


async def test_queue_service_zero_di_fast_path_cached_metadata_and_bind_di_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify 0-DI tasks skip DIContext allocation while DI tasks resolve normally and bind_di invalidates cache."""
    registry = DIRegistry("queue-fast-path", ())
    registry.register(
        Provider(lambda: _WorkerAppConfig("prod"), key=_WorkerAppConfig, scope="app", sync_to_thread=False)
    )
    registry.freeze()

    service = QueueService(backend=MemoryQueueBackend(QueueConfig()), di_registry=registry)
    seen_task_ids: list[str] = []

    @task(name="zero_di.fast", lane="io")
    async def zero_di_task(value: int) -> int:
        ctx = get_current_task_context()
        assert ctx is not None
        seen_task_ids.append(ctx.task_id)
        return value * 2

    @task(name="with_di.task", lane="io")
    async def di_task(value: int, cfg: TypeDependency[_WorkerAppConfig]) -> str:
        return f"{cfg.prefix}:{value}"

    service.register(zero_di_task)
    service.register(di_task)

    di_ctx_creations = 0

    class _CountingDIContext(DIContext):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            nonlocal di_ctx_creations
            di_ctx_creations += 1
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(execution, "DIContext", _CountingDIContext)

    env0 = await service.enqueue("zero_di.fast", 21)
    assert await service.run_next() == 42
    assert seen_task_ids == [env0.task_id]
    assert di_ctx_creations == 0
    assert len(service._task_inspection_cache) == 1

    await service.enqueue("with_di.task", 7)
    assert await service.run_next() == "prod:7"
    assert di_ctx_creations >= 1
    assert len(service._task_inspection_cache) == 2

    new_registry = DIRegistry("queue-rebind", ())
    new_registry.register(
        Provider(lambda: _WorkerAppConfig("staging"), key=_WorkerAppConfig, scope="app", sync_to_thread=False)
    )
    new_registry.freeze()
    service.bind_di(new_registry)
    assert service._task_inspection_cache == {}

    await service.enqueue("with_di.task", 9)
    assert await service.run_next() == "staging:9"
    await service.close()


async def test_worker_runner_scheduler_tick_failure_returns_zero_and_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Raising scheduler.tick() returns 0 and logs the exception with traceback."""

    class _FailingScheduler:
        def next_tick_interval(self, default: float) -> float:
            return default

        async def tick(self) -> int:
            raise RuntimeError("scheduler tick boom")

    runner = WorkerRunner(
        lanes=(LaneConfig(queue_name="io", concurrency=1),),
        scheduler=cast("Any", _FailingScheduler()),
    )

    with caplog.at_level(logging.ERROR, logger="vertebra.framework.queues.runner"):
        result = await runner._maybe_tick_scheduler()

    assert result == 0
    matching = [r for r in caplog.records if "WorkerRunner scheduler tick failed" in r.getMessage()]
    assert matching
    exc_info = matching[0].exc_info
    assert isinstance(exc_info, tuple)
    assert "scheduler tick boom" in str(exc_info[1])
