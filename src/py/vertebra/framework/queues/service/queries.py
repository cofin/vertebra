"""Read task state, retry jobs and purge terminal records."""

import contextlib
import inspect
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    QueueCancelTaskCapable,
    QueueGetTaskCapable,
    QueueListTasksCapable,
    QueuePurgeCapable,
    QueueRetryTaskCapable,
    QueueStatistics,
    QueueStatisticsCapable,
    TaskEnvelope,
    TaskLane,
    TaskListPage,
    TaskRecord,
    TaskResultRecord,
)
from vertebra.framework.queues.service import execution, identity
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.framework.queues.service.core import QueueService

__all__ = (
    "cancel_task",
    "coerce_statistics",
    "coerce_task_record",
    "get_result",
    "get_statistics",
    "get_task",
    "list_tasks",
    "purge_terminal",
    "replay_dlq",
    "retry_task",
)

_VALID_LANES: Final[frozenset[str]] = frozenset({"cpu", "io", "agent"})


async def get_task(service: "QueueService", task_id: str) -> TaskRecord | None:
    """Retrieve a ``TaskRecord`` snapshot for ``task_id`` from the backend or local result cache."""
    if isinstance(service._backend, QueueGetTaskCapable):
        raw = await service._backend.get_task(task_id)
        if raw is not None:
            return coerce_task_record(raw)
    cached = service._get_cached_result(task_id)
    if cached is not None:
        return TaskRecord(
            task_id=cached.task_id,
            task_name="",
            status=cached.status,
            completed_at=cached.completed_at or None,
            result=cached.result,
            error=cached.error,
        )
    return None


async def get_result(service: "QueueService", task_id: str) -> TaskResultRecord | None:
    """Retrieve a durable ``TaskResultRecord`` for ``task_id``, or ``None`` if absent."""
    aget_fn: Callable[..., Any] | None = getattr(service._backend, "aget_result", None)
    if callable(aget_fn):
        res = await aget_fn(task_id)
        if res is not None:
            return cast("TaskResultRecord", res)
    get_fn: Callable[..., Any] | None = getattr(service._backend, "get_result", None)
    if callable(get_fn):
        res = get_fn(task_id)
        if inspect.isawaitable(res):
            res = await res
        if res is not None:
            return cast("TaskResultRecord", res)
    return service._get_cached_result(task_id)


async def list_tasks(
    service: "QueueService",
    *,
    status: str | None = None,
    queue: str | None = None,
    lane: str | None = None,
    task_name: str | None = None,
    key: str | None = None,
    limit: int = 50,
    offset: int = 0,
) -> TaskListPage:
    """List tasks with optional filtering and pagination."""
    if isinstance(service._backend, QueueListTasksCapable):
        raw_res = await service._backend.list_tasks(
            status=status,
            queue=queue,
            lane=lane,
            task_name=task_name,
            key=key,
            limit=limit,
            offset=offset,
        )
        if isinstance(raw_res, TaskListPage):
            return raw_res
        raw_items, total = raw_res
        coerced = tuple(coerce_task_record(item) for item in raw_items)
        return TaskListPage(items=coerced, total=int(total), limit=limit, offset=offset)
    return TaskListPage(items=(), total=0, limit=limit, offset=offset)


async def get_statistics(service: "QueueService", *, queue: str | None = None) -> QueueStatistics:
    """Return aggregated status and dead-letter queue statistics."""
    if isinstance(service._backend, QueueStatisticsCapable):
        raw = await service._backend.get_statistics(queue=queue)
        if isinstance(raw, QueueStatistics):
            return raw
        if isinstance(raw, Mapping):
            return coerce_statistics(raw, queue=queue)
    dlq_entries = await service._backend.list_dlq(limit=10_000)
    dlq_count = sum(1 for entry in dlq_entries if queue is None or entry.envelope.queue == queue)
    return QueueStatistics(dead_letter=dlq_count, dlq=dlq_count, total=dlq_count, queue=queue)


async def cancel_task(service: "QueueService", task_id: str, *, include_running: bool = False) -> bool:
    """Cancel a queued task and optionally signal/cancel a locally running task."""
    reason = "Cancelled via QueueService.cancel_task"
    backend = service._backend
    is_cancel_capable = isinstance(backend, QueueCancelTaskCapable)
    backend_cancelled = False
    if isinstance(backend, QueueCancelTaskCapable):
        backend_cancelled = bool(await backend.cancel_task(task_id, include_running=include_running))

    ctx: Any = None
    running_task: Any = None
    if include_running:
        with service._state_lock:
            ctx = service._running_contexts.get(task_id)
            running_task = service._running_tasks.get(task_id)

    if is_cancel_capable:
        cancelled = backend_cancelled
        if include_running:
            if backend_cancelled:
                if ctx is not None:
                    ctx.mark_cancelled(reason, backend_cancelled=True)
                if running_task is not None and not running_task.done():
                    running_task.cancel()
            elif ctx is not None:
                ctx.mark_claim_lost("Task no longer owned during QueueService.cancel_task")
                if running_task is not None and not running_task.done():
                    running_task.cancel()
    else:
        cancelled = False
        if include_running:
            if ctx is not None:
                ctx.mark_cancelled(reason)
                cancelled = True
            if running_task is not None and not running_task.done():
                running_task.cancel()
                cancelled = True

    if cancelled:
        if backend_cancelled:
            await execution.persist_result(
                service,
                TaskResultRecord(
                    task_id=task_id,
                    status="cancelled",
                    error=reason,
                    completed_at=time.time(),
                ),
            )
        await identity.release_terminal_identity(service, task_id)
        await service._event_log.emit(
            task_id,
            "cancelled",
            {"include_running": include_running},
        )
    return cancelled


async def retry_task(service: "QueueService", task_id: str) -> TaskEnvelope | None:
    """Retry a dead-lettered, failed, cancelled, or expired task."""
    if isinstance(service._backend, QueueRetryTaskCapable):
        replayed = await service._backend.retry_task(task_id)
    else:
        replayed = await service._backend.replay_dlq(task_id)
    if replayed is not None:
        await service._event_log.emit(
            replayed.task_id,
            "retried",
            {"task_name": replayed.task_name},
            task_name=replayed.task_name,
            queue=replayed.queue,
            lane=replayed.lane,
            attempt=replayed.attempt,
        )
    return replayed


async def replay_dlq(service: "QueueService", dlq_id: str) -> TaskEnvelope | None:
    """Replay a dead-letter queue entry by re-enqueuing it onto its active lane."""
    replayed = await service._backend.replay_dlq(dlq_id)
    if replayed is not None:
        await service._event_log.emit(
            replayed.task_id,
            "retried",
            {"dlq_id": dlq_id},
            task_name=replayed.task_name,
            queue=replayed.queue,
            lane=replayed.lane,
            attempt=replayed.attempt,
        )
    return replayed


async def purge_terminal(
    service: "QueueService",
    *,
    older_than_seconds: float | None = None,
    limit: int | None = None,
) -> int:
    """Purge terminal task records older than ``older_than_seconds`` up to ``limit``."""
    now = time.time()
    cutoff = (now - older_than_seconds) if older_than_seconds is not None else (now + 1.0)
    with service._state_lock:
        for tid, rec in list(service._results_cache.items()):
            if rec.status in TERMINAL_STATUSES and rec.completed_at <= cutoff:
                service._results_cache.pop(tid, None)

    if isinstance(service._backend, QueuePurgeCapable):
        return int(await service._backend.purge_terminal(older_than_seconds=older_than_seconds, limit=limit))
    return 0


def coerce_task_record(raw: Any) -> TaskRecord:
    """Convert backend timestamps to seconds and unpack any stored envelope and result."""
    if isinstance(raw, TaskRecord):
        return raw
    lane_raw = str(raw.get("lane", "io"))
    lane: TaskLane = cast("TaskLane", lane_raw if lane_raw in _VALID_LANES else "io")
    raw_status = str(raw.get("status", "ready"))
    status_norm = "running" if raw_status in ("claimed", "in_flight") else raw_status

    env: TaskEnvelope | None = None
    raw_payload = raw.get("payload")
    if isinstance(raw_payload, (bytes, bytearray, memoryview, str)) and raw_payload:
        with contextlib.suppress(msgspec.DecodeError, msgspec.ValidationError):
            env = decode_json(raw_payload, type=TaskEnvelope)

    raw_result = raw.get("result")
    decoded_result: Any = raw_result
    if isinstance(raw_result, (bytes, bytearray, memoryview)):
        try:
            decoded_result = decode_json(raw_result)
        except msgspec.DecodeError:
            decoded_result = bytes(raw_result)

    created_ms = raw.get("created_at_ms")
    sched_ms = raw.get("scheduled_at_ms")
    exp_ms = raw.get("expires_at_ms")
    comp_ms = raw.get("completed_at_ms")

    enqueued_at = (
        float(created_ms) / 1000.0
        if created_ms is not None
        else float(raw.get("enqueued_at") or (env.enqueued_at if env is not None else 0.0))
    )
    scheduled_at = (
        float(sched_ms) / 1000.0
        if sched_ms is not None
        else (raw.get("scheduled_at") if raw.get("scheduled_at") is not None else (env.scheduled_at if env else None))
    )
    expires_at = (
        float(exp_ms) / 1000.0
        if exp_ms is not None
        else (raw.get("expires_at") if raw.get("expires_at") is not None else (env.expires_at if env else None))
    )
    completed_at = float(comp_ms) / 1000.0 if comp_ms is not None else raw.get("completed_at")

    return TaskRecord(
        task_id=str(raw["task_id"]),
        task_name=str(raw.get("task_name") or (env.task_name if env is not None else "")),
        status=status_norm,
        lane=lane,
        queue=raw.get("queue") if raw.get("queue") is not None else (env.queue if env is not None else None),
        priority=int(raw.get("priority") or (env.priority if env is not None else 0)),
        attempt=int(raw.get("attempt") or (env.attempt if env is not None else 1)),
        max_retries=int(raw.get("max_retries") or (env.max_retries if env is not None else 3)),
        enqueued_at=enqueued_at,
        scheduled_at=scheduled_at,
        expires_at=expires_at,
        completed_at=completed_at,
        idempotency_key=raw.get("idempotency_key") or (env.idempotency_key if env is not None else None),
        worker_id=raw.get("worker_id"),
        result=decoded_result,
        error=str(raw["error"]) if raw.get("error") is not None else None,
        envelope=env,
    )


def coerce_statistics(raw: Mapping[str, Any], *, queue: str | None) -> QueueStatistics:
    """Count claimed and in-flight tasks as running while retaining the raw status breakdown."""
    by_status: dict[str, int] = {}
    for k, v in raw.items():
        if k not in ("total", "dlq"):
            by_status[str(k)] = int(v)
    ready = int(raw.get("ready", 0))
    pending = int(raw.get("pending", 0))
    scheduled = int(raw.get("scheduled", 0))
    running = int(raw.get("running", 0)) + int(raw.get("claimed", 0)) + int(raw.get("in_flight", 0))
    completed = int(raw.get("completed", 0))
    failed = int(raw.get("failed", 0))
    dead_letter = int(raw.get("dead_letter", 0))
    cancelled = int(raw.get("cancelled", 0))
    expired = int(raw.get("expired", 0))
    dlq = int(raw.get("dlq", dead_letter))
    total = int(raw.get("total", sum(by_status.values())))
    return QueueStatistics(
        pending=pending,
        ready=ready,
        scheduled=scheduled,
        running=running,
        completed=completed,
        failed=failed,
        dead_letter=dead_letter,
        cancelled=cancelled,
        expired=expired,
        total=total,
        dlq=dlq,
        by_status=by_status,
        queue=queue,
    )
