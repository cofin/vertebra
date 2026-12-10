"""Multi-lane background task queue service, DI execution, introspection, events, and backend factory."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import threading
import time
import urllib.parse
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, runtime_checkable

import msgspec

from vertebra.db.driver.capabilities import QueueEntry
from vertebra.framework.di import DIContext, DIRegistrationError, MissingProviderError
from vertebra.framework.di._core import inspect_callable_bindings, unwrap_optional_type
from vertebra.framework.queues._identity import arguments_identity, task_identity
from vertebra.framework.queues.background import QueuedBackgroundTask
from vertebra.framework.queues.base import (
    TASK_RELEASED,
    TERMINAL_STATUSES,
    DeadLetterEntry,
    EnvelopeOutcome,
    JobCancelledError,
    NonRetryableError,
    QueueBackendSettings,
    QueueCancelTaskCapable,
    QueueConfig,
    QueueGetTaskCapable,
    QueueListTasksCapable,
    QueuePurgeCapable,
    QueueReserveIdentityCapable,
    QueueResetIdentityCapable,
    QueueRetryTaskCapable,
    QueueStatistics,
    QueueStatisticsCapable,
    TaskDef,
    TaskEnvelope,
    TaskLane,
    TaskListPage,
    TaskRecord,
    TaskReleasedError,
    TaskResultRecord,
    UniqueBy,
    UniqueUntil,
)
from vertebra.framework.queues.events import (
    QueueEvent,
    QueueEventLog,
    TaskExecutionContext,
    bind_task_context,
)
from vertebra.framework.queues.memory import MemoryQueueBackend
from vertebra.framework.queues.task import extract_task_dependency_parameter_names
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import decode_json, encode_json_bytes

if TYPE_CHECKING:
    from vertebra.framework.di import DependencyKey, DIRegistry
    from vertebra.framework.queues.base import QueueBackend
    from vertebra.framework.queues.scheduler import CronScheduler
    from vertebra.framework.queues.task import Task

__all__ = ("QueueService",)

_logger = logging.getLogger(__name__)
_VALID_LANES: Final[frozenset[str]] = frozenset({"cpu", "io", "agent"})


@runtime_checkable
class _ClaimIdCapable(Protocol):
    @property
    def claim_id(self) -> str | None: ...


class QueueService:
    """Multi-lane background task queue service supporting pluggable distributed backends."""

    __slots__ = (
        "_active_identities",
        "_app_di_context",
        "_backend",
        "_config",
        "_di_lock",
        "_di_registry",
        "_event_log",
        "_forever_identities",
        "_owned_app_di_contexts",
        "_results_cache",
        "_running_contexts",
        "_running_tasks",
        "_scheduler",
        "_task_registry_cache",
        "_tasks",
        "_unique_policies",
    )

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        backend: QueueBackend | None = None,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
        scheduler: CronScheduler | None = None,
        event_log: QueueEventLog | None = None,
    ) -> None:
        self._config: QueueConfig | QueueBackendSettings = config or QueueBackendSettings()
        self._tasks: dict[str, TaskDef] = {}
        self._backend: QueueBackend = backend or self._build_backend(self._config)
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock: threading.Lock = threading.Lock()
        self._task_registry_cache: dict[DIRegistry, tuple[int, bool, DIRegistry]] = {}
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}
        self._scheduler = scheduler
        self._event_log: QueueEventLog = event_log or QueueEventLog(backend=self._backend)
        self._running_contexts: dict[str, TaskExecutionContext] = {}
        self._running_tasks: dict[str, asyncio.Task[Any]] = {}
        self._results_cache: dict[str, TaskResultRecord] = {}
        self._active_identities: dict[str, TaskEnvelope] = {}
        self._forever_identities: dict[str, TaskEnvelope] = {}
        self._unique_policies: dict[str, tuple[str, UniqueUntil]] = {}

    @property
    def config(self) -> QueueConfig | QueueBackendSettings:
        """Active queue configuration or declarative backend settings."""
        return self._config

    @property
    def backend(self) -> QueueBackend:
        """Underlying active QueueBackend implementation."""
        return self._backend

    @property
    def registered_tasks(self) -> dict[str, TaskDef]:
        """Shallow copy of registered task definitions keyed by task name."""
        return dict(self._tasks)

    @property
    def di_registry(self) -> DIRegistry | None:
        """Bound dependency injection registry, or ``None`` if unset."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Bound application-scoped DIContext, or ``None`` if unset."""
        return self._app_di_context

    @property
    def scheduler(self) -> CronScheduler | None:
        """Bound CronScheduler instance, or ``None`` if unset."""
        return self._scheduler

    @property
    def event_log(self) -> QueueEventLog:
        """Active structured ``QueueEventLog`` for lifecycle, progress, and log events."""
        return self._event_log

    def register(self, task_def: TaskDef | Task[Any, Any]) -> TaskDef:
        """Register a ``TaskDef`` or callable ``Task`` with the queue service."""
        resolved = task_def if isinstance(task_def, TaskDef) else task_def.__vertebra_task__
        self._tasks[resolved.name] = resolved
        return resolved

    def bind_di(
        self,
        di_registry: DIRegistry | None,
        app_di_context: DIContext | None = None,
    ) -> None:
        """Bind application DI registry and root app scope context for task execution."""
        with self._di_lock:
            self._di_registry = di_registry
            self._app_di_context = app_di_context
            self._task_registry_cache.clear()

    def defer(
        self,
        task_or_name: Task[Any, Any] | TaskDef | str,
        *args: Any,
        **kwargs: Any,
    ) -> QueuedBackgroundTask:
        """Create a ``QueuedBackgroundTask`` bound to this ``QueueService``."""
        return QueuedBackgroundTask(task_or_name, *args, service=self, **kwargs)

    def enqueue_sync(
        self,
        task_name: str,
        *args: Any,
        lane: TaskLane | None = None,
        queue: str | None = None,
        priority: int | None = None,
        retries: int | None = None,
        delay_seconds: float | None = None,
        scheduled_at: float | None = None,
        expires_in: float | None = None,
        expires_at: float | None = None,
        idempotency_key: str | None = None,
        key: str | None = None,
        unique_by: UniqueBy | None = None,
        unique_until: UniqueUntil | None = None,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Synchronously enqueue a task by name with optional scheduling, priority, and uniqueness controls."""
        options: dict[str, Any] = {
            "lane": lane,
            "queue": queue,
            "priority": priority,
            "retries": retries,
            "delay_seconds": delay_seconds,
            "scheduled_at": scheduled_at,
            "expires_in": expires_in,
            "expires_at": expires_at,
            "idempotency_key": idempotency_key if idempotency_key is not None else key,
            "unique_by": unique_by,
            "unique_until": unique_until,
        }
        return self._enqueue_sync_with_options(task_name, args, kwargs, options=options)

    async def enqueue(
        self,
        task_name: str,
        *args: Any,
        lane: TaskLane | None = None,
        queue: str | None = None,
        priority: int | None = None,
        retries: int | None = None,
        delay_seconds: float | None = None,
        scheduled_at: float | None = None,
        expires_in: float | None = None,
        expires_at: float | None = None,
        idempotency_key: str | None = None,
        key: str | None = None,
        unique_by: UniqueBy | None = None,
        unique_until: UniqueUntil | None = None,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Enqueue a task by name with optional scheduling, priority, and uniqueness controls."""
        options: dict[str, Any] = {
            "lane": lane,
            "queue": queue,
            "priority": priority,
            "retries": retries,
            "delay_seconds": delay_seconds,
            "scheduled_at": scheduled_at,
            "expires_in": expires_in,
            "expires_at": expires_at,
            "idempotency_key": idempotency_key if idempotency_key is not None else key,
            "unique_by": unique_by,
            "unique_until": unique_until,
        }
        return await self._enqueue_with_options(task_name, args, kwargs, options=options)

    async def enqueue_delayed(
        self,
        delay_seconds: float,
        task_name: str,
        *args: Any,
        **kwargs: Any,
    ) -> TaskEnvelope:
        """Enqueue a task to be executed after delay_seconds elapses."""
        return await self.enqueue(task_name, *args, delay_seconds=delay_seconds, **kwargs)

    async def process_envelope(
        self,
        envelope: TaskEnvelope,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Execute callable bound to envelope, settling with ack or nack unless released."""
        return await self.process_envelope_with_outcome(
            envelope,
            di_registry=di_registry,
            app_di_context=app_di_context,
            outcome=None,
        )

    @staticmethod
    def new_envelope_outcome() -> EnvelopeOutcome:
        """Create a fresh EnvelopeOutcome holder for tracking envelope settlement."""
        return EnvelopeOutcome()

    async def process_envelope_with_outcome(
        self,
        envelope: TaskEnvelope,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
        outcome: EnvelopeOutcome | None = None,
        _attempt_override: int | None = None,
        _nack_on_retry: bool = True,
    ) -> Any:
        """Execute callable bound to envelope while recording settlement outcome metadata."""
        tdef = self._tasks[envelope.task_name]
        effective_attempt = _attempt_override if _attempt_override is not None else envelope.attempt
        exec_envelope = (
            msgspec.structs.replace(envelope, attempt=effective_attempt)
            if effective_attempt != envelope.attempt
            else envelope
        )
        task_ctx = self._create_execution_context(exec_envelope)
        self._running_contexts[envelope.task_id] = task_ctx
        current_async_task = asyncio.current_task()
        if current_async_task is not None:
            self._running_tasks[envelope.task_id] = current_async_task

        await self._event_log.emit(
            envelope.task_id,
            "started",
            {"attempt": effective_attempt},
            task_name=envelope.task_name,
            queue=envelope.queue,
            lane=envelope.lane,
            worker_id=task_ctx.worker_id,
            attempt=effective_attempt,
        )

        try:
            result = await self._invoke_task_body(
                tdef,
                exec_envelope,
                task_ctx,
                di_registry=di_registry,
                app_di_context=app_di_context,
            )
            if result is TASK_RELEASED:
                if outcome is not None:
                    outcome.status = "released"
                return TASK_RELEASED
            ack_res = await self._backend.ack(envelope)
            if ack_res is not False:
                await self._persist_result(
                    TaskResultRecord(
                        task_id=envelope.task_id,
                        status="completed",
                        result=result,
                        error=None,
                        completed_at=time.time(),
                    )
                )
                await self._release_terminal_identity(envelope.task_id, envelope=envelope)
                await self._event_log.emit(
                    envelope.task_id,
                    "completed",
                    {"status": "completed"},
                    task_name=envelope.task_name,
                    queue=envelope.queue,
                    lane=envelope.lane,
                    worker_id=task_ctx.worker_id,
                    attempt=effective_attempt,
                )
            if outcome is not None:
                outcome.status = "fenced" if ack_res is False else "acked"
        except TaskReleasedError:
            if outcome is not None:
                outcome.status = "released"
            return TASK_RELEASED
        except JobCancelledError as exc:
            await self._settle_job_cancelled(envelope, task_ctx, exc)
            if outcome is not None:
                outcome.status = "cancelled"
            raise
        except NonRetryableError as exc:
            dlq_entry = await self._backend.nack(
                envelope,
                error=exc,
                delay_seconds=None,
                send_to_dlq=True,
            )
            await self._persist_result(
                TaskResultRecord(
                    task_id=envelope.task_id,
                    status="dead_letter",
                    error=f"{type(exc).__name__}: {exc}",
                    completed_at=time.time(),
                )
            )
            await self._release_terminal_identity(envelope.task_id, envelope=envelope)
            await self._event_log.emit(
                envelope.task_id,
                "dead_lettered",
                {"error_type": type(exc).__name__, "error": str(exc), "non_retryable": True},
                task_name=envelope.task_name,
                queue=envelope.queue,
                lane=envelope.lane,
                worker_id=task_ctx.worker_id,
                attempt=effective_attempt,
            )
            if outcome is not None:
                outcome.status = "failed"
                outcome.dead_lettered = dlq_entry is not None
            raise
        except asyncio.CancelledError:
            if task_ctx.is_cancelled:
                await self._settle_job_cancelled(
                    envelope,
                    task_ctx,
                    JobCancelledError(task_ctx.cancel_reason or "Task cancelled", task_id=envelope.task_id),
                )
            else:
                release_fn = getattr(self._backend, "release", None)
                if callable(release_fn):
                    with contextlib.suppress(Exception, asyncio.CancelledError):
                        rel_res = release_fn(envelope)
                        if inspect.isawaitable(rel_res):
                            await asyncio.shield(rel_res)
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await asyncio.shield(
                        self._event_log.emit(
                            envelope.task_id,
                            "cancelled",
                            {"released": True},
                            task_name=envelope.task_name,
                            queue=envelope.queue,
                            lane=envelope.lane,
                            worker_id=task_ctx.worker_id,
                            attempt=effective_attempt,
                        )
                    )
            if outcome is not None:
                outcome.status = "cancelled"
            raise
        except Exception as exc:
            delay = tdef.retry_policy.compute_delay(effective_attempt)
            send_dlq = effective_attempt >= max(1, envelope.max_retries)
            retry_dlq_entry: DeadLetterEntry | None = None
            if send_dlq or _nack_on_retry:
                retry_dlq_entry = await self._backend.nack(
                    envelope,
                    error=exc,
                    delay_seconds=delay,
                    send_to_dlq=send_dlq,
                )
            if send_dlq or retry_dlq_entry is not None:
                await self._persist_result(
                    TaskResultRecord(
                        task_id=envelope.task_id,
                        status="dead_letter",
                        error=f"{type(exc).__name__}: {exc}",
                        completed_at=time.time(),
                    )
                )
                await self._release_terminal_identity(envelope.task_id, envelope=envelope)
                await self._event_log.emit(
                    envelope.task_id,
                    "dead_lettered",
                    {"error_type": type(exc).__name__, "error": str(exc)},
                    task_name=envelope.task_name,
                    queue=envelope.queue,
                    lane=envelope.lane,
                    worker_id=task_ctx.worker_id,
                    attempt=effective_attempt,
                )
            else:
                await self._event_log.emit(
                    envelope.task_id,
                    "failed",
                    {"error_type": type(exc).__name__, "error": str(exc), "retry_delay_seconds": delay},
                    task_name=envelope.task_name,
                    queue=envelope.queue,
                    lane=envelope.lane,
                    worker_id=task_ctx.worker_id,
                    attempt=effective_attempt,
                )
            if outcome is not None:
                outcome.status = "failed"
                outcome.dead_lettered = retry_dlq_entry is not None
            raise
        else:
            return result
        finally:
            self._running_contexts.pop(envelope.task_id, None)
            self._running_tasks.pop(envelope.task_id, None)

    async def drain_once(
        self,
        lanes: Sequence[TaskLane] | None = None,
        *,
        batch_size: int = 100,
    ) -> list[Any]:
        """Execute ready tasks across selected lanes in FIFO order and return results."""
        target_lanes = lanes or ("cpu", "io", "agent")
        await self._backend.promote_scheduled()
        envelopes = await self._backend.dequeue(target_lanes, batch_size=batch_size)
        results: list[Any] = []
        for env in envelopes:
            out = await self.process_envelope(env)
            results.append(out)
        return results

    async def run_next(
        self,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Pop and execute the next ready task across all lanes with full DI, context, and retry handling."""
        target_lanes: tuple[TaskLane, ...] = ("cpu", "io", "agent")
        await self._backend.promote_scheduled()
        envelopes = await self._backend.dequeue(target_lanes, batch_size=1)
        if not envelopes:
            return None
        envelope = envelopes[0]
        tdef = self._tasks[envelope.task_name]
        attempt = envelope.attempt
        max_attempts = max(1, envelope.max_retries)
        while True:
            outcome = self.new_envelope_outcome()
            try:
                return await self.process_envelope_with_outcome(
                    envelope,
                    di_registry=di_registry,
                    app_di_context=app_di_context,
                    outcome=outcome,
                    _attempt_override=attempt,
                    _nack_on_retry=False,
                )
            except (JobCancelledError, NonRetryableError, asyncio.CancelledError):
                raise
            except Exception:
                if outcome.dead_lettered or attempt >= max_attempts:
                    raise
                delay = tdef.retry_policy.compute_delay(attempt)
                if delay > 0:
                    await asyncio.sleep(delay)
                attempt += 1

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Retrieve a ``TaskRecord`` snapshot for ``task_id`` from the backend or local result cache."""
        if isinstance(self._backend, QueueGetTaskCapable):
            raw = await self._backend.get_task(task_id)
            if raw is not None:
                return self._coerce_task_record(raw)
        cached = self._results_cache.get(task_id)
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

    async def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` for ``task_id``, or ``None`` if absent."""
        aget_fn: Callable[..., Any] | None = getattr(self._backend, "aget_result", None)
        if callable(aget_fn):
            res = await aget_fn(task_id)
            if res is not None:
                return cast("TaskResultRecord", res)
        get_fn: Callable[..., Any] | None = getattr(self._backend, "get_result", None)
        if callable(get_fn):
            res = get_fn(task_id)
            if inspect.isawaitable(res):
                res = await res
            if res is not None:
                return cast("TaskResultRecord", res)
        return self._results_cache.get(task_id)

    async def list_tasks(
        self,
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
        if isinstance(self._backend, QueueListTasksCapable):
            raw_res = await self._backend.list_tasks(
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
            coerced = tuple(self._coerce_task_record(item) for item in raw_items)
            return TaskListPage(items=coerced, total=int(total), limit=limit, offset=offset)
        return TaskListPage(items=(), total=0, limit=limit, offset=offset)

    async def get_statistics(self, *, queue: str | None = None) -> QueueStatistics:
        """Return aggregated status and dead-letter queue statistics."""
        if isinstance(self._backend, QueueStatisticsCapable):
            raw = await self._backend.get_statistics(queue=queue)
            if isinstance(raw, QueueStatistics):
                return raw
            if isinstance(raw, Mapping):
                return self._coerce_statistics(raw, queue=queue)
        dlq_entries = await self._backend.list_dlq(limit=10_000)
        dlq_count = sum(1 for entry in dlq_entries if queue is None or entry.envelope.queue == queue)
        return QueueStatistics(dead_letter=dlq_count, dlq=dlq_count, total=dlq_count, queue=queue)

    def mark_task_cancelled(self, task_id: str, *, reason: str | None = None) -> bool:
        """Signal cooperative cancellation on a locally executing ``TaskExecutionContext``."""
        ctx = self._running_contexts.get(task_id)
        if ctx is None:
            return False
        ctx.mark_cancelled(reason=reason)
        return True

    async def cancel_task(self, task_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued task and optionally signal/cancel a locally running task."""
        cancelled = False
        if include_running:
            ctx = self._running_contexts.get(task_id)
            if ctx is not None:
                ctx.mark_cancelled("Cancelled via QueueService.cancel_task")
                cancelled = True
            running_task = self._running_tasks.get(task_id)
            if running_task is not None and not running_task.done():
                running_task.cancel()
                cancelled = True

        if isinstance(self._backend, QueueCancelTaskCapable):
            backend_cancelled = bool(await self._backend.cancel_task(task_id, include_running=include_running))
            cancelled = cancelled or backend_cancelled

        if cancelled:
            await self._release_terminal_identity(task_id)
            await self._event_log.emit(
                task_id,
                "cancelled",
                {"include_running": include_running},
            )
        return cancelled

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Retry a dead-lettered, failed, cancelled, or expired task."""
        if isinstance(self._backend, QueueRetryTaskCapable):
            replayed = await self._backend.retry_task(task_id)
        else:
            replayed = await self._backend.replay_dlq(task_id)
        if replayed is not None:
            await self._event_log.emit(
                replayed.task_id,
                "retried",
                {"task_name": replayed.task_name},
                task_name=replayed.task_name,
                queue=replayed.queue,
                lane=replayed.lane,
                attempt=replayed.attempt,
            )
        return replayed

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter queue entries up to ``limit``."""
        return await self._backend.list_dlq(limit=limit)

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter queue entry by re-enqueuing it onto its active lane."""
        replayed = await self._backend.replay_dlq(dlq_id)
        if replayed is not None:
            await self._event_log.emit(
                replayed.task_id,
                "retried",
                {"dlq_id": dlq_id},
                task_name=replayed.task_name,
                queue=replayed.queue,
                lane=replayed.lane,
                attempt=replayed.attempt,
            )
        return replayed

    async def requeue_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Alias for ``replay_dlq``."""
        return await self.replay_dlq(dlq_id)

    async def purge_terminal(
        self,
        *,
        older_than_seconds: float | None = None,
        limit: int | None = None,
    ) -> int:
        """Purge terminal task records older than ``older_than_seconds`` up to ``limit``."""
        now = time.time()
        cutoff = (now - older_than_seconds) if older_than_seconds is not None else (now + 1.0)
        for tid, rec in list(self._results_cache.items()):
            if rec.status in TERMINAL_STATUSES and rec.completed_at <= cutoff:
                self._results_cache.pop(tid, None)

        if isinstance(self._backend, QueuePurgeCapable):
            return int(await self._backend.purge_terminal(older_than_seconds=older_than_seconds, limit=limit))
        return 0

    async def list_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        limit: int = 100,
    ) -> list[QueueEvent]:
        """List structured task lifecycle events ordered by ascending sequence."""
        return await self._event_log.list_events(
            task_id,
            event_type=event_type,
            after_sequence=after_sequence,
            limit=limit,
        )

    def stream_events(
        self,
        task_id: str | None = None,
        *,
        event_type: str | None = None,
        after_sequence: int | None = None,
        replay: bool = True,
        stop_on_terminal: bool = False,
        max_events: int | None = None,
    ) -> AsyncIterator[QueueEvent]:
        """Stream matching historical and live ``QueueEvent`` objects."""
        return self._event_log.stream_events(
            task_id,
            event_type=event_type,
            after_sequence=after_sequence,
            replay=replay,
            stop_on_terminal=stop_on_terminal,
            max_events=max_events,
        )

    async def run_due_schedules(
        self,
        *,
        minute: int = 0,
        hour: int = 0,
        day_of_month: int = 1,
        month: int = 1,
        day_of_week: int = 0,
    ) -> list[Any]:
        """Enqueue and execute all registered cron tasks matching the specified timestamp components.

        The first call binds a ``CronScheduler`` to the service when none is configured, so repeated calls
        keep one node identity and re-acquire the leader lease they already hold.
        """
        del day_of_week
        if self._scheduler is None:
            scheduler_cls = import_string("vertebra.framework.queues.scheduler.CronScheduler")
            self._scheduler = scheduler_cls(self)
        sched = self._scheduler
        target_dt = datetime(2026, month, day_of_month, hour, minute, 0, tzinfo=UTC)
        count = await sched.tick(now=target_dt)
        if count == 0:
            return []
        return await self.drain_once(batch_size=count)

    async def close(self) -> None:
        """Close event streams, service-owned DI contexts, and underlying backend resources."""
        self._event_log.close()
        with self._di_lock:
            owned_contexts = list(self._owned_app_di_contexts.values())
            self._owned_app_di_contexts.clear()
        first_exc: BaseException | None = None
        try:
            for ctx in reversed(owned_contexts):
                try:
                    await ctx.aclose()
                except BaseException as exc:
                    _logger.debug("QueueService DI context close raised exception", exc_info=True)
                    if first_exc is None:
                        first_exc = exc
        finally:
            await self._backend.close()
        if first_exc is not None:
            raise first_exc

    def _prepare_envelope(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> tuple[TaskEnvelope, UniqueBy | None, UniqueUntil]:
        if task_name not in self._tasks:
            msg = f"Task {task_name!r} is not registered"
            raise KeyError(msg)
        tdef = self._tasks[task_name]
        di_plugins = self._di_registry.di_plugins if self._di_registry is not None else ()
        di_params = extract_task_dependency_parameter_names(tdef.fn, di_plugins=di_plugins)
        forbidden = sorted(k for k in kwargs if k in di_params)
        if forbidden:
            msg = (
                f"Task {task_name!r} does not accept dependency-injected parameter(s) at enqueue time: "
                f"{', '.join(forbidden)}"
            )
            raise TypeError(msg)

        payload_sig: inspect.Signature | None = None
        if di_params:
            payload_sig = self._build_payload_signature(tdef.fn, di_params)
            if args:
                bound = payload_sig.bind(*args, **kwargs)
                has_positional_special = any(
                    p.kind in {inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.POSITIONAL_ONLY}
                    for p in payload_sig.parameters.values()
                )
                if not has_positional_special:
                    converted_kwargs: dict[str, Any] = {}
                    for pname, pval in bound.arguments.items():
                        if payload_sig.parameters[pname].kind is inspect.Parameter.VAR_KEYWORD:
                            converted_kwargs.update(pval)
                        else:
                            converted_kwargs[pname] = pval
                    args = ()
                    kwargs = converted_kwargs

        effective_unique_by: UniqueBy | None = (
            options["unique_by"] if options.get("unique_by") is not None else tdef.unique_by
        )
        effective_unique_until: UniqueUntil = (
            options["unique_until"] if options.get("unique_until") is not None else tdef.unique_until
        )
        resolved_key: str | None = options.get("idempotency_key") or tdef.key
        if resolved_key is None and effective_unique_by == "task":
            resolved_key = task_identity(task_name)
        elif resolved_key is None and effective_unique_by == "arguments":
            if payload_sig is None:
                payload_sig = self._build_payload_signature(tdef.fn, di_params)
            resolved_key = arguments_identity(task_name, payload_sig, args, kwargs)

        now = time.time()
        delay_seconds = options.get("delay_seconds")
        scheduled_at = options.get("scheduled_at")
        computed_sched = scheduled_at or (now + delay_seconds if delay_seconds and delay_seconds > 0 else None)

        expires_at = options.get("expires_at")
        expires_in = options.get("expires_in")
        if expires_at is None:
            eff_expires_in = expires_in if expires_in is not None else tdef.expires_in
            if eff_expires_in is not None:
                expires_at = now + float(eff_expires_in)

        active_trace = TraceContext.current()
        resolved_lane: TaskLane = options.get("lane") or tdef.lane
        resolved_queue: str | None = options["queue"] if options.get("queue") is not None else tdef.queue
        resolved_priority: int = int(options["priority"]) if options.get("priority") is not None else tdef.priority
        resolved_retries: int = (
            int(options["retries"]) if options.get("retries") is not None else tdef.retry_policy.max_retries
        )

        envelope = TaskEnvelope(
            task_id=uuid.uuid4().hex,
            task_name=task_name,
            lane=resolved_lane,
            args=args,
            kwargs=dict(kwargs),
            attempt=1,
            max_retries=resolved_retries,
            enqueued_at=now,
            scheduled_at=computed_sched,
            idempotency_key=resolved_key,
            traceparent=active_trace.format() if active_trace else None,
            priority=resolved_priority,
            queue=resolved_queue,
            expires_at=expires_at,
        )
        return envelope, effective_unique_by, effective_unique_until

    def _enqueue_sync_with_options(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> TaskEnvelope:
        envelope, unique_by, unique_until = self._prepare_envelope(task_name, args, kwargs, options=options)
        reserved_key: str | None = None
        if envelope.idempotency_key is not None:
            existing, acquired = self._reserve_identity_sync(envelope, unique_by=unique_by, unique_until=unique_until)
            if existing is not None:
                return existing
            if acquired:
                reserved_key = envelope.idempotency_key

        sync_fn = getattr(self._backend, "enqueue_sync", None)
        if callable(sync_fn):
            try:
                enqueued = cast("TaskEnvelope", sync_fn(envelope))
            except BaseException:
                if reserved_key is not None:
                    self._rollback_reservation_sync(reserved_key, envelope.task_id)
                raise
            self._record_identity_sync(enqueued, unique_by=unique_by, unique_until=unique_until)
            self._event_log.emit_sync(
                enqueued.task_id,
                "enqueued",
                {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
                task_name=enqueued.task_name,
                queue=enqueued.queue,
                lane=enqueued.lane,
                attempt=enqueued.attempt,
            )
            return enqueued
        store = getattr(self._backend, "sync_store", None) or getattr(self._backend, "store", None)
        store_enqueue = getattr(store, "enqueue", None) if store is not None else None
        if callable(store_enqueue) and not inspect.iscoroutinefunction(store_enqueue):
            sched_ms = int(envelope.scheduled_at * 1000) if envelope.scheduled_at is not None else None
            exp_ms = int(envelope.expires_at * 1000) if envelope.expires_at is not None else None
            headers_dict: dict[str, str] = {}
            if envelope.idempotency_key:
                headers_dict["idempotency_key"] = envelope.idempotency_key
            if envelope.queue:
                headers_dict["lane"] = envelope.lane
                headers_dict["queue"] = envelope.queue
            entry = QueueEntry(
                job_id=envelope.task_id,
                queue=envelope.queue or envelope.lane,
                task_name=envelope.task_name,
                payload=encode_json_bytes(envelope),
                attempt=envelope.attempt,
                max_attempts=envelope.max_retries,
                scheduled_at_ms=sched_ms,
                headers=headers_dict,
                priority=envelope.priority,
                expires_at_ms=exp_ms,
            )
            try:
                store_enqueue(entry)
            except BaseException:
                if reserved_key is not None:
                    self._rollback_reservation_sync(reserved_key, envelope.task_id)
                raise
            self._record_identity_sync(envelope, unique_by=unique_by, unique_until=unique_until)
            self._event_log.emit_sync(
                envelope.task_id,
                "enqueued",
                {"lane": envelope.lane, "queue": envelope.queue, "priority": envelope.priority},
                task_name=envelope.task_name,
                queue=envelope.queue,
                lane=envelope.lane,
                attempt=envelope.attempt,
            )
            return envelope
        if reserved_key is not None:
            self._rollback_reservation_sync(reserved_key, envelope.task_id)
        msg = f"Queue backend {type(self._backend).__name__} does not support synchronous enqueue"
        raise UnsupportedBackendError(msg)

    async def _enqueue_with_options(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> TaskEnvelope:
        envelope, unique_by, unique_until = self._prepare_envelope(task_name, args, kwargs, options=options)
        reserved_key: str | None = None
        if envelope.idempotency_key is not None:
            existing, acquired = await self._reserve_identity_async(
                envelope, unique_by=unique_by, unique_until=unique_until
            )
            if existing is not None:
                return existing
            if acquired:
                reserved_key = envelope.idempotency_key

        try:
            enqueued = await self._backend.enqueue(envelope)
        except BaseException:
            if reserved_key is not None:
                await self._rollback_reservation_async(reserved_key, envelope.task_id)
            raise
        self._record_identity_sync(enqueued, unique_by=unique_by, unique_until=unique_until)
        await self._event_log.emit(
            enqueued.task_id,
            "enqueued",
            {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
            task_name=enqueued.task_name,
            queue=enqueued.queue,
            lane=enqueued.lane,
            attempt=enqueued.attempt,
        )
        return enqueued

    def _check_local_identity_sync(
        self,
        envelope: TaskEnvelope,
        *,
        unique_by: UniqueBy | None,
        unique_until: UniqueUntil,
    ) -> TaskEnvelope | None:
        key = envelope.idempotency_key
        if key is None:
            return None
        if key in self._forever_identities:
            return self._forever_identities[key]
        if (unique_by is not None or unique_until == "forever") and key in self._active_identities:
            return self._active_identities[key]
        return None

    def _reserve_identity_sync(
        self,
        envelope: TaskEnvelope,
        *,
        unique_by: UniqueBy | None,
        unique_until: UniqueUntil,
    ) -> tuple[TaskEnvelope | None, bool]:
        existing = self._check_local_identity_sync(envelope, unique_by=unique_by, unique_until=unique_until)
        if existing is not None:
            return existing, False
        key = envelope.idempotency_key
        if key is None or (unique_by is None and unique_until != "forever"):
            return None, False
        reserve_sync_fn: Callable[..., Any] | None = getattr(self._backend, "reserve_identity_sync", None)
        if callable(reserve_sync_fn):
            acquired = bool(reserve_sync_fn(key, envelope.task_id, ttl_seconds=None))
            if not acquired:
                return self._resolve_existing_owner_sync(key, envelope), False
            return None, True
        reserve_fn: Callable[..., Any] | None = getattr(self._backend, "reserve_identity", None)
        if callable(reserve_fn) and not inspect.iscoroutinefunction(reserve_fn):
            acquired = bool(reserve_fn(key, envelope.task_id, ttl_seconds=None))
            if not acquired:
                return self._resolve_existing_owner_sync(key, envelope), False
            return None, True
        store = getattr(self._backend, "sync_store", None) or getattr(self._backend, "store", None)
        store_reserve: Callable[..., Any] | None = (
            getattr(store, "reserve_identity", None) if store is not None else None
        )
        if callable(store_reserve) and not inspect.iscoroutinefunction(store_reserve):
            existing_res = store_reserve(key, job_id=envelope.task_id, ttl_seconds=None)
            acquired = existing_res is None or existing_res is True
            if not acquired:
                owner_id = getattr(existing_res, "job_id", None)
                if isinstance(owner_id, str) and owner_id:
                    return msgspec.structs.replace(envelope, task_id=owner_id), False
                return self._resolve_existing_owner_sync(key, envelope), False
            return None, True
        return None, False

    async def _reserve_identity_async(
        self,
        envelope: TaskEnvelope,
        *,
        unique_by: UniqueBy | None,
        unique_until: UniqueUntil,
    ) -> tuple[TaskEnvelope | None, bool]:
        existing = self._check_local_identity_sync(envelope, unique_by=unique_by, unique_until=unique_until)
        if existing is not None:
            return existing, False
        key = envelope.idempotency_key
        if key is None or (unique_by is None and unique_until != "forever"):
            return None, False
        if isinstance(self._backend, QueueReserveIdentityCapable):
            acquired = await self._backend.reserve_identity(key, envelope.task_id, ttl_seconds=None)
            if not acquired:
                return await self._resolve_existing_owner_async(key, envelope), False
            return None, True
        return None, False

    def _resolve_existing_owner_sync(self, key: str, envelope: TaskEnvelope) -> TaskEnvelope:
        cached = self._forever_identities.get(key) or self._active_identities.get(key)
        if cached is not None:
            return cached
        store = getattr(self._backend, "sync_store", None) or getattr(self._backend, "store", None)
        get_res = getattr(store, "get_reservation", None) if store is not None else None
        if callable(get_res) and not inspect.iscoroutinefunction(get_res):
            owner_id = getattr(get_res(key), "job_id", None)
            if isinstance(owner_id, str) and owner_id:
                return msgspec.structs.replace(envelope, task_id=owner_id)
        return envelope

    async def _resolve_existing_owner_async(self, key: str, envelope: TaskEnvelope) -> TaskEnvelope:
        cached = self._forever_identities.get(key) or self._active_identities.get(key)
        if cached is not None:
            return cached
        store = getattr(self._backend, "store", None)
        get_res = getattr(self._backend, "get_reservation", None) or (
            getattr(store, "get_reservation", None) if store is not None else None
        )
        if callable(get_res):
            res = get_res(key)
            if inspect.isawaitable(res):
                res = await res
            owner_id = getattr(res, "job_id", None)
            if isinstance(owner_id, str) and owner_id:
                return msgspec.structs.replace(envelope, task_id=owner_id)
        return envelope

    def _rollback_reservation_sync(self, key: str, task_id: str) -> None:
        self._active_identities.pop(key, None)
        reset_sync = getattr(self._backend, "reset_identity_sync", None)
        if callable(reset_sync):
            try:
                reset_sync(key, expected_task_id=task_id)
            except Exception:
                _logger.exception("Failed to roll back identity %r for task %r", key, task_id)
            return
        release_sync = getattr(self._backend, "release_identity_sync", None)
        if callable(release_sync):
            try:
                release_sync(key, owner_id=task_id)
            except Exception:
                _logger.exception("Failed to roll back identity %r for task %r", key, task_id)
            return
        store = getattr(self._backend, "sync_store", None) or getattr(self._backend, "store", None)
        store_release = getattr(store, "release_identity", None) if store is not None else None
        if callable(store_release) and not inspect.iscoroutinefunction(store_release):
            try:
                store_release(key, job_id=task_id)
            except Exception:
                _logger.exception("Failed to roll back identity %r for task %r", key, task_id)

    async def _rollback_reservation_async(self, key: str, task_id: str) -> None:
        self._active_identities.pop(key, None)
        await self._reset_backend_identity_async(key, task_id)

    def _record_identity_sync(
        self,
        envelope: TaskEnvelope,
        *,
        unique_by: UniqueBy | None,
        unique_until: UniqueUntil,
    ) -> None:
        key = envelope.idempotency_key
        if key is None or (unique_by is None and unique_until != "forever"):
            return
        if unique_until == "forever":
            self._forever_identities[key] = envelope
        else:
            self._active_identities[key] = envelope
        self._unique_policies[envelope.task_id] = (key, unique_until)

    async def _release_terminal_identity(
        self,
        task_id: str,
        *,
        envelope: TaskEnvelope | None = None,
    ) -> None:
        policy = self._unique_policies.pop(task_id, None)
        if policy is not None:
            key, unique_until = policy
        elif envelope is not None and envelope.idempotency_key is not None:
            tdef = self._tasks.get(envelope.task_name)
            unique_until = tdef.unique_until if tdef is not None else "terminal"
            key = envelope.idempotency_key
        else:
            return
        if unique_until == "forever":
            return
        self._active_identities.pop(key, None)
        await self._reset_backend_identity_async(key, task_id)

    async def _reset_backend_identity_async(self, key: str, task_id: str) -> None:
        if isinstance(self._backend, QueueResetIdentityCapable):
            try:
                await self._backend.reset_identity(key, expected_task_id=task_id)
            except Exception:
                _logger.exception(
                    "Failed to reset terminal identity %r for task %r",
                    key,
                    task_id,
                )
            return
        release_fn: Callable[..., Any] | None = getattr(self._backend, "release_identity", None)
        if callable(release_fn):
            try:
                await release_fn(key, owner_id=task_id)
            except Exception:
                _logger.exception(
                    "Failed to release terminal identity %r for task %r",
                    key,
                    task_id,
                )

    def _create_execution_context(self, envelope: TaskEnvelope) -> TaskExecutionContext:
        claim_id = self._backend.claim_id if isinstance(self._backend, _ClaimIdCapable) else None
        worker_id = str(claim_id or self._config.consumer_name)
        return TaskExecutionContext(
            task_id=envelope.task_id,
            task_name=envelope.task_name,
            lane=envelope.lane,
            queue=envelope.queue,
            worker_id=worker_id,
            attempt=envelope.attempt,
            max_retries=envelope.max_retries,
            event_log=self._event_log,
        )

    async def _invoke_task_body(
        self,
        tdef: TaskDef,
        envelope: TaskEnvelope,
        task_ctx: TaskExecutionContext,
        *,
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        eff_app_ctx = app_di_context if app_di_context is not None else self._app_di_context
        eff_registry = di_registry if di_registry is not None else self._di_registry
        if eff_registry is None and eff_app_ctx is not None:
            eff_registry = eff_app_ctx.registry

        with bind_task_context(task_ctx):
            if eff_registry is not None:
                task_registry = self._get_task_registry(eff_registry)
                parent_app_ctx = eff_app_ctx
                if (
                    parent_app_ctx is None
                    and "app" in task_registry.scopes
                    and any(provider.scope == "app" for provider in task_registry.providers.values())
                ):
                    parent_app_ctx = self._get_or_create_owned_app_context(task_registry)

                request_seeds: dict[DependencyKey, Any] = {}
                for seed_key, seed_val in (
                    (TaskEnvelope, envelope),
                    (TaskExecutionContext, task_ctx),
                    ("task_id", envelope.task_id),
                    ("_task_context", task_ctx),
                ):
                    provider = task_registry.providers.get(seed_key)
                    if provider is not None and provider.is_seed and provider.scope == "request":
                        request_seeds[seed_key] = seed_val

                if "request" in task_registry.scopes and "handler" in task_registry.scopes:
                    async with (
                        DIContext(
                            task_registry,
                            "request",
                            parent=parent_app_ctx,
                            seeds=request_seeds,
                            allow_lazy_seeds=True,
                        ) as request_ctx,
                        DIContext(
                            task_registry,
                            "handler",
                            parent=request_ctx,
                            allow_lazy_seeds=True,
                        ) as handler_ctx,
                    ):
                        resolved_kwargs = await self._resolve_task_kwargs(
                            tdef.fn, envelope, task_ctx, task_registry, handler_ctx
                        )
                        return await self._call_task_callable(tdef, envelope.args, resolved_kwargs)
                if "request" in task_registry.scopes:
                    async with DIContext(
                        task_registry,
                        "request",
                        parent=parent_app_ctx,
                        seeds=request_seeds,
                        allow_lazy_seeds=True,
                    ) as request_ctx:
                        resolved_kwargs = await self._resolve_task_kwargs(
                            tdef.fn, envelope, task_ctx, task_registry, request_ctx
                        )
                        return await self._call_task_callable(tdef, envelope.args, resolved_kwargs)
                innermost_scope = task_registry.scopes[-1]
                if parent_app_ctx is not None and parent_app_ctx.scope == innermost_scope:
                    resolved_kwargs = await self._resolve_task_kwargs(
                        tdef.fn, envelope, task_ctx, task_registry, parent_app_ctx
                    )
                    return await self._call_task_callable(tdef, envelope.args, resolved_kwargs)
                async with DIContext(
                    task_registry,
                    innermost_scope,
                    parent=parent_app_ctx,
                    allow_lazy_seeds=True,
                ) as active_ctx:
                    resolved_kwargs = await self._resolve_task_kwargs(
                        tdef.fn, envelope, task_ctx, task_registry, active_ctx
                    )
                    return await self._call_task_callable(tdef, envelope.args, resolved_kwargs)

            resolved_kwargs = self._inject_runtime_context_kwargs(tdef.fn, envelope, task_ctx)
            return await self._call_task_callable(tdef, envelope.args, resolved_kwargs)

    @staticmethod
    async def _call_task_callable(
        tdef: TaskDef,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        if inspect.iscoroutinefunction(tdef.fn):
            return await tdef.fn(*args, **kwargs)
        if tdef.sync_to_thread is not False:
            result = await asyncio.to_thread(tdef.fn, *args, **kwargs)
        else:
            result = tdef.fn(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result

    async def _settle_job_cancelled(
        self,
        envelope: TaskEnvelope,
        task_ctx: TaskExecutionContext,
        exc: JobCancelledError,
    ) -> None:
        backend_settled = False
        if isinstance(self._backend, QueueCancelTaskCapable):
            try:
                backend_settled = bool(await self._backend.cancel_task(envelope.task_id, include_running=True))
            except Exception:
                _logger.exception(
                    "Failed to cancel task %r in queue backend",
                    envelope.task_id,
                )
        if not backend_settled:
            try:
                await self._backend.ack(envelope)
            except Exception:
                _logger.exception(
                    "Failed to acknowledge cancelled task %r in queue backend",
                    envelope.task_id,
                )
        await self._persist_result(
            TaskResultRecord(
                task_id=envelope.task_id,
                status="cancelled",
                error=str(exc),
                completed_at=time.time(),
            )
        )
        await self._release_terminal_identity(envelope.task_id, envelope=envelope)
        await self._event_log.emit(
            envelope.task_id,
            "cancelled",
            {"reason": str(exc)},
            task_name=envelope.task_name,
            queue=envelope.queue,
            lane=envelope.lane,
            worker_id=task_ctx.worker_id,
            attempt=envelope.attempt,
        )

    async def _persist_result(self, record: TaskResultRecord) -> None:
        self._results_cache[record.task_id] = record
        astore_fn: Callable[..., Any] | None = getattr(self._backend, "astore_result", None)
        if callable(astore_fn):
            try:
                await astore_fn(record)
            except Exception:
                _logger.exception(
                    "Failed to persist result for task %r via astore_result",
                    record.task_id,
                )
            else:
                return
        store_fn: Callable[..., Any] | None = getattr(self._backend, "store_result", None)
        if callable(store_fn):
            try:
                res = store_fn(record)
                if inspect.isawaitable(res):
                    await res
            except Exception:
                _logger.exception(
                    "Failed to persist result for task %r via store_result",
                    record.task_id,
                )

    def _get_task_registry(self, registry: DIRegistry) -> DIRegistry:
        """Return a cached frozen registry containing request-scope TaskEnvelope, context, and task_id seeds."""
        if (
            registry.is_frozen
            and TaskEnvelope in registry.providers
            and TaskExecutionContext in registry.providers
            and "task_id" in registry.providers
            and "_task_context" in registry.providers
        ):
            return registry

        provider_count = len(registry.providers)
        is_frozen = registry.is_frozen
        with self._di_lock:
            cached = self._task_registry_cache.get(registry)
            if cached is not None and cached[0] == provider_count and cached[1] == is_frozen:
                return cached[2]

            derived = registry.merge()
            if "request" in derived.scopes:
                for seed_key in (TaskEnvelope, TaskExecutionContext, "task_id", "_task_context"):
                    if seed_key not in derived.providers:
                        derived.register_seed(seed_key, scope="request")
            derived.freeze()
            self._task_registry_cache[registry] = (provider_count, is_frozen, derived)
            return derived

    def _get_or_create_owned_app_context(self, task_registry: DIRegistry) -> DIContext:
        """Lazily create and cache a service-owned app-scoped DIContext for task_registry."""
        with self._di_lock:
            existing = self._owned_app_di_contexts.get(task_registry)
            if existing is not None:
                return existing
            created = DIContext(task_registry, "app", allow_lazy_seeds=True)
            self._owned_app_di_contexts[task_registry] = created
            return created

    def _inject_runtime_context_kwargs(
        self,
        fn: Callable[..., Any],
        envelope: TaskEnvelope,
        task_ctx: TaskExecutionContext,
    ) -> dict[str, Any]:
        resolved_kwargs = dict(envelope.kwargs)
        bindings = inspect_callable_bindings(fn)
        for binding in bindings:
            if binding.is_variadic or binding.name in resolved_kwargs:
                continue
            candidate = unwrap_optional_type(binding.annotation)
            if candidate is TaskEnvelope:
                resolved_kwargs[binding.name] = envelope
            elif candidate is TaskExecutionContext or binding.name == "_task_context":
                resolved_kwargs[binding.name] = task_ctx
        return resolved_kwargs

    async def _resolve_task_kwargs(
        self,
        fn: Callable[..., Any],
        envelope: TaskEnvelope,
        task_ctx: TaskExecutionContext,
        task_registry: DIRegistry,
        active_ctx: DIContext,
    ) -> dict[str, Any]:
        """Resolve explicit Dependency markers and typed TaskEnvelope/TaskExecutionContext seeds."""
        bindings = task_registry.resolve_callable_bindings(fn)
        resolved_kwargs = dict(envelope.kwargs)
        num_pos = len(envelope.args)
        saw_variadic = False
        payload_idx = 0
        for binding in bindings:
            if binding.is_variadic:
                saw_variadic = True
                continue
            candidate = unwrap_optional_type(binding.annotation)
            is_runtime_seed = (
                candidate is TaskEnvelope or candidate is TaskExecutionContext or binding.name == "_task_context"
            )
            if binding.marker is None and not is_runtime_seed:
                if not saw_variadic and payload_idx < num_pos:
                    payload_idx += 1
                    continue
                payload_idx += 1
                continue
            if binding.name in resolved_kwargs:
                continue

            dep_key: DependencyKey | None = None
            if binding.marker is not None:
                dep_key = binding.dependency_key
                if dep_key is None:
                    if binding.has_default:
                        continue
                    msg = (
                        f"Task {envelope.task_name!r} parameter {binding.name!r} "
                        "declares a TypeDependency marker without a concrete type annotation"
                    )
                    raise DIRegistrationError(msg)
                if dep_key not in task_registry.providers:
                    if binding.has_default:
                        continue
                    raise MissingProviderError(
                        dep_key,
                        consumer=f"task {envelope.task_name!r} parameter {binding.name!r}",
                    )
            elif candidate is TaskEnvelope:
                if TaskEnvelope in task_registry.providers:
                    dep_key = TaskEnvelope
                else:
                    resolved_kwargs[binding.name] = envelope
                    continue
            elif candidate is TaskExecutionContext or binding.name == "_task_context":
                if TaskExecutionContext in task_registry.providers:
                    dep_key = TaskExecutionContext
                else:
                    resolved_kwargs[binding.name] = task_ctx
                    continue

            if dep_key is not None:
                resolved_kwargs[binding.name] = await active_ctx.solve(dep_key)
        return resolved_kwargs

    @staticmethod
    def _build_backend(config: QueueConfig | QueueBackendSettings) -> QueueBackend:
        """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
        effective_config: QueueConfig | QueueBackendSettings = config
        if isinstance(effective_config, QueueConfig) and effective_config.backend is not None:
            effective_config = effective_config.backend

        if isinstance(effective_config, QueueBackendSettings):
            key = effective_config.kind.lower()
            if key == "memory":
                return MemoryQueueBackend(QueueConfig(backend_url="memory://"))
            import_path = _QUEUE_BACKEND_KIND_PATHS.get(key)
            if import_path is None:
                msg = f"Unsupported queue backend kind: {key!r}"
                raise UnsupportedBackendError(msg)
        else:
            key = urllib.parse.urlparse(effective_config.backend_url).scheme.lower()
            if key in ("", "memory"):
                return MemoryQueueBackend(effective_config)
            import_path = _QUEUE_BACKEND_SCHEME_PATHS.get(key)
            if import_path is None:
                msg = f"Unsupported queue backend URL scheme: {key!r}"
                raise UnsupportedBackendError(msg)

        backend_cls = import_string(import_path)
        backend = backend_cls(config=effective_config) if key == "shm" else backend_cls(effective_config)
        return cast("QueueBackend", backend)

    @staticmethod
    def _build_payload_signature(fn: Callable[..., Any], di_params: frozenset[str]) -> inspect.Signature:
        sig = inspect.signature(fn)
        params = [param for name, param in sig.parameters.items() if name not in di_params]
        return sig.replace(parameters=params)

    @staticmethod
    def _coerce_task_record(raw: Any) -> TaskRecord:
        if isinstance(raw, TaskRecord):
            return raw
        lane_raw = str(raw.get("lane", "io"))
        lane: TaskLane = cast("TaskLane", lane_raw if lane_raw in _VALID_LANES else "io")
        raw_status = str(raw.get("status", "ready"))
        status_norm = "running" if raw_status in ("claimed", "in_flight") else raw_status

        env: TaskEnvelope | None = None
        raw_payload = raw.get("payload")
        if isinstance(raw_payload, (bytes, bytearray)) and raw_payload:
            with contextlib.suppress(msgspec.DecodeError, msgspec.ValidationError):
                env = msgspec.convert(decode_json(bytes(raw_payload)), type=TaskEnvelope)
        elif isinstance(raw_payload, str) and raw_payload:
            with contextlib.suppress(msgspec.DecodeError, msgspec.ValidationError):
                env = msgspec.convert(decode_json(raw_payload.encode("utf-8")), type=TaskEnvelope)

        raw_result = raw.get("result")
        decoded_result: Any = raw_result
        if isinstance(raw_result, (bytes, bytearray)):
            try:
                decoded_result = decode_json(bytes(raw_result))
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
            else (
                raw.get("scheduled_at") if raw.get("scheduled_at") is not None else (env.scheduled_at if env else None)
            )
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

    @staticmethod
    def _coerce_statistics(raw: Mapping[str, Any], *, queue: str | None) -> QueueStatistics:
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


_QUEUE_BACKEND_KIND_PATHS: Final[dict[str, str]] = {
    "shm": "vertebra.framework.queues.backends.SharedQueueBackend",
    "sqlite": "vertebra.framework.queues.sqlite.SQLiteQueueBackend",
    "redis": "vertebra.framework.queues.redis.RedisQueueBackend",
    "valkey": "vertebra.framework.queues.valkey.ValkeyQueueBackend",
    "postgres": "vertebra.framework.queues.postgres.PostgreSQLQueueBackend",
    "postgresql": "vertebra.framework.queues.postgres.PostgreSQLQueueBackend",
    "oracle": "vertebra.framework.queues.oracle.OracleQueueBackend",
    "spanner": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spanner+googlesql": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spangres": "vertebra.framework.queues.spanner.SpannerQueueBackend",
    "spanner+spangres": "vertebra.framework.queues.spanner.SpannerQueueBackend",
}

_QUEUE_BACKEND_SCHEME_PATHS: Final[dict[str, str]] = {
    **_QUEUE_BACKEND_KIND_PATHS,
    "rediss": "vertebra.framework.queues.redis.RedisQueueBackend",
    "valkeys": "vertebra.framework.queues.valkey.ValkeyQueueBackend",
}
