"""Unit tests for ergonomic callable @task, TaskResult, discovery, DI-in-tasks, uniqueness, and SQLite wiring."""

import asyncio
import inspect
import math
import threading
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, cast

import attrs
import msgspec
import pydantic
import pytest

from tests._support.broker import StatefulAsyncQueueStore
from vertebra import Vertebra
from vertebra.di import (
    Dependency,
    DIContext,
    DIRegistry,
    NamedDependency,
    Provider,
    TypeDependency,
)
from vertebra.framework.queues import (
    MemoryQueueBackend,
    QueueBackendSettings,
    QueueConfig,
    QueueControlCapable,
    QueueEventCapable,
    QueueIdentityCapable,
    QueueIntrospectionCapable,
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
    TaskResult,
    TaskRetryPolicy,
    arguments_identity,
    clear_task_registry,
    discover_tasks,
    get_default_queue_service,
    get_scheduled_tasks,
    get_task_registry,
    load_task_modules,
    reset_default_queue_service,
    set_default_queue_service,
    task,
    task_identity,
)
from vertebra.framework.queues.events import get_current_task_context
from vertebra.framework.queues.service import execution, identity
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY, WorkerRunner
from vertebra.utils.serializers import decode_json, encode_json_bytes


class _AppConfig:
    """Test DI service class for typed dependency injection."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix


_UNUSED_APP_CONFIG = _AppConfig("unused")


@pytest.fixture(autouse=True)
def _isolate_global_registry() -> Iterator[None]:
    """Snapshot and restore global task registry around each test."""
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
            Provider.value(_AppConfig("prod"), key=_AppConfig, scope="app"),
            Provider(provide_sync_token, key="sync_tok", scope="request"),
            Provider(provide_async_session, key="session", scope="handler"),
        ],
    )
    service = QueueService(QueueConfig(backend_url="memory://"), di_registry=registry)

    @task(lane="io")
    async def di_job(
        payload: str,
        cfg: TypeDependency[_AppConfig],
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
        cfg: TypeDependency[_AppConfig],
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
        await service.enqueue("guarded_task", 1, cfg=_AppConfig("fake"))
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
        await service.enqueue("guarded_task", 1, _AppConfig("positional-override"))

    fake_env = TaskEnvelope(task_id="direct-1", task_name="guarded_task", lane="io")
    fake_ctx = TaskExecutionContext(task_id="direct-1", task_name="guarded_task")
    direct = await guarded_task(
        99,
        _AppConfig("test"),
        "tok",
        "ex",
        fake_env,
        fake_ctx,
        "raw-ctx",
    )
    assert direct == "99:test:tok:ex:direct-1:direct-1:raw-ctx"
    await service.close()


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


async def test_worker_runner_resolve_queue_service_auto_binds_app_di() -> None:
    """Verify WorkerRunner.resolve_queue_service automatically binds native Vertebra app DI onto QueueService."""
    qsvc = QueueService(QueueConfig(backend_url="memory://"))
    assert qsvc.di_registry is None

    app = Vertebra(
        dependencies={_AppConfig: Provider.value(_AppConfig("auto"), key=_AppConfig, scope="app")},
        state={QUEUE_SERVICE_STATE_KEY: qsvc},
    )

    resolved = WorkerRunner.resolve_queue_service(app)
    assert resolved is qsvc
    assert resolved.di_registry is app.dependency_registry
    assert resolved.app_di_context is app.dependency_context

    @task(lane="io")
    async def read_cfg(cfg: TypeDependency[_AppConfig]) -> str:
        return cfg.prefix

    qsvc.register(read_cfg)
    await qsvc.enqueue("read_cfg")
    assert await qsvc.run_next() == "auto"
    await app.shutdown()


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


async def test_failed_sync_enqueue_releases_sqlite_reservation(monkeypatch: pytest.MonkeyPatch) -> None:
    """An insertion error cannot leave a permanent reservation for a missing job."""
    backend = SQLiteQueueBackend(dsn="sqlite:///:memory:")
    service = QueueService(backend=backend)

    @task(unique_by="task")
    async def unique_work() -> None:
        pass

    def fail_insert(self: SQLiteQueueBackend, envelope: TaskEnvelope) -> TaskEnvelope:
        raise RuntimeError("insert failed")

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


@pytest.mark.parametrize(
    "config",
    [
        QueueConfig(backend_url="memory://"),
        QueueConfig(backend=QueueBackendSettings(kind="sqlite", dsn="sqlite:///:memory:")),
    ],
    ids=["memory", "sqlite"],
)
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


class _AsyncOnlyTaskBackend:
    """Async-only QueueBackend implementation without enqueue_sync or sync_store."""

    def __init__(self) -> None:
        self.items: list[TaskEnvelope] = []

    async def enqueue(self, envelope: TaskEnvelope) -> TaskEnvelope:
        await asyncio.sleep(0)
        self.items.append(envelope)
        return envelope

    async def dequeue(
        self,
        lanes: Any,
        *,
        batch_size: int = 1,
        timeout_seconds: float = 0.0,
    ) -> list[TaskEnvelope]:
        del timeout_seconds
        claimed = [env for env in self.items if env.lane in lanes][:batch_size]
        claimed_ids = {env.task_id for env in claimed}
        self.items = [env for env in self.items if env.task_id not in claimed_ids]
        return claimed

    async def ack(self, envelope: TaskEnvelope) -> bool:
        del envelope
        return True

    async def nack(
        self,
        envelope: TaskEnvelope,
        *,
        error: Exception | str,
        delay_seconds: float | None = None,
        send_to_dlq: bool = False,
    ) -> Any:
        del envelope, error, delay_seconds, send_to_dlq
        return None

    async def promote_scheduled(self, *, now: float | None = None, batch_size: int = 100) -> int:
        del now, batch_size
        return 0

    async def list_dlq(self, *, limit: int = 100) -> list[Any]:
        del limit
        return []

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        del dlq_id
        return None

    async def acquire_lease(
        self,
        lease_key: str,
        owner_id: str,
        ttl_seconds: float,
        *,
        slot: str | None = None,
    ) -> bool:
        del lease_key, owner_id, ttl_seconds, slot
        return True

    async def release_lease(self, lease_key: str, owner_id: str) -> bool:
        del lease_key, owner_id
        return True

    async def close(self) -> None:
        return None


@pytest.mark.parametrize(
    "loop_mode",
    ["no_loop", "other_thread_loop", "caller_thread_loop"],
    ids=["no-loop", "other-thread-loop", "caller-thread-loop"],
)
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


async def test_queue_service_zero_di_fast_path_cached_metadata_and_bind_di_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify 0-DI tasks skip DIContext allocation while DI tasks resolve normally and bind_di invalidates cache."""
    registry = DIRegistry("queue-fast-path", ())
    registry.register(Provider(lambda: _AppConfig("prod"), key=_AppConfig, scope="app", sync_to_thread=False))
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
    async def di_task(value: int, cfg: TypeDependency[_AppConfig]) -> str:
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
    new_registry.register(Provider(lambda: _AppConfig("staging"), key=_AppConfig, scope="app", sync_to_thread=False))
    new_registry.freeze()
    service.bind_di(new_registry)
    assert service._task_inspection_cache == {}

    await service.enqueue("with_di.task", 9)
    assert await service.run_next() == "staging:9"
    await service.close()
