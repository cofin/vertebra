"""Coordinate task registration, queue operations and worker lifetimes."""

import asyncio
import collections
import concurrent.futures
import contextlib
import inspect
import logging
import threading
import time
import urllib.parse
import uuid
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

import msgspec

from vertebra.di import DIContext
from vertebra.framework.queues.backends.memory import MemoryQueueBackend
from vertebra.framework.queues.backends.sql import envelope_to_queue_entry
from vertebra.framework.queues.background import QueuedBackgroundTask
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    DeadLetterEntry,
    EnvelopeOutcome,
    QueueBackendSettings,
    QueueCancelTaskCapable,
    QueueConfig,
    QueueGetTaskCapable,
    QueueListTasksCapable,
    QueuePurgeCapable,
    QueueRetryTaskCapable,
    QueueStatistics,
    QueueStatisticsCapable,
    TaskDef,
    TaskEnvelope,
    TaskLane,
    TaskListPage,
    TaskRecord,
    TaskResultRecord,
    TaskRetryPolicy,
    UniqueBy,
    UniqueUntil,
    resolve_queue_retry_policy,
)
from vertebra.framework.queues.events import QueueEvent, QueueEventLog, TaskExecutionContext
from vertebra.framework.queues.identity import arguments_identity, task_identity
from vertebra.framework.queues.service import execution, identity
from vertebra.telemetry.otel import TraceContext
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import import_string
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from vertebra.di import DIRegistry
    from vertebra.framework.queues.base import QueueBackend
    from vertebra.framework.queues.scheduler import CronScheduler
    from vertebra.framework.queues.tasks import Task

__all__ = (
    "QueueService",
    "build_backend",
    "coerce_statistics",
    "coerce_task_record",
    "enqueue_sync_with_options",
    "enqueue_with_options",
    "prepare_envelope",
)

_logger = logging.getLogger(__name__)
_VALID_LANES: Final[frozenset[str]] = frozenset({"cpu", "io", "agent"})
_QUEUE_BACKEND_KIND_PATHS: Final[dict[str, str]] = {
    "shm": "vertebra.framework.queues.backends.core.SharedQueueBackend",
    "sqlite": "vertebra.framework.queues.backends.sqlite.SQLiteQueueBackend",
    "duckdb": "vertebra.framework.queues.backends.duckdb.DuckDBQueueBackend",
    "mongodb": "vertebra.framework.queues.backends.mongodb.MongoDBQueueBackend",
    "redis": "vertebra.framework.queues.backends.redis.RedisQueueBackend",
    "valkey": "vertebra.framework.queues.backends.valkey.ValkeyQueueBackend",
    "postgres": "vertebra.framework.queues.backends.postgres.PostgreSQLQueueBackend",
    "postgresql": "vertebra.framework.queues.backends.postgres.PostgreSQLQueueBackend",
    "mysql": "vertebra.framework.queues.backends.mysql.MySQLQueueBackend",
    "mariadb": "vertebra.framework.queues.backends.mysql.MySQLQueueBackend",
    "mssql": "vertebra.framework.queues.backends.mssql.MSSQLQueueBackend",
    "sqlserver": "vertebra.framework.queues.backends.mssql.MSSQLQueueBackend",
    "oracle": "vertebra.framework.queues.backends.oracle.OracleQueueBackend",
    "spanner": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spanner+googlesql": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spangres": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
    "spanner+spangres": "vertebra.framework.queues.backends.spanner.SpannerQueueBackend",
}
_QUEUE_BACKEND_SCHEME_PATHS: Final[dict[str, str]] = {
    **_QUEUE_BACKEND_KIND_PATHS,
    "mongodb+srv": "vertebra.framework.queues.backends.mongodb.MongoDBQueueBackend",
    "rediss": "vertebra.framework.queues.backends.redis.RedisQueueBackend",
    "valkeys": "vertebra.framework.queues.backends.valkey.ValkeyQueueBackend",
}


class QueueService:
    """Multi-lane background task queue service supporting pluggable distributed backends."""

    __slots__ = (
        "_active_identities",
        "_app_di_context",
        "_backend",
        "_cancel_task_backend",
        "_config",
        "_di_lock",
        "_di_registry",
        "_event_log",
        "_forever_identities",
        "_get_stats_backend",
        "_get_task_backend",
        "_identity_lock",
        "_list_tasks_backend",
        "_max_results_cache",
        "_min_task_interval_seconds",
        "_owned_app_di_contexts",
        "_purge_backend",
        "_results_cache",
        "_retry_task_backend",
        "_running_contexts",
        "_running_tasks",
        "_scheduler",
        "_state_lock",
        "_task_inspection_cache",
        "_task_registry_cache",
        "_tasks",
        "_unique_policies",
    )

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        backend: "QueueBackend | None" = None,
        di_registry: "DIRegistry | None" = None,
        app_di_context: DIContext | None = None,
        scheduler: "CronScheduler | None" = None,
        event_log: QueueEventLog | None = None,
        max_results_cache: int = 10_000,
    ) -> None:
        self._config: QueueConfig | QueueBackendSettings = config or QueueBackendSettings()
        self._tasks: dict[str, TaskDef] = {}
        self._min_task_interval_seconds: float | None = None
        self._backend: QueueBackend = backend or self._build_backend(self._config)
        self._get_task_backend: QueueGetTaskCapable | None = (
            self._backend if isinstance(self._backend, QueueGetTaskCapable) else None
        )
        self._list_tasks_backend: QueueListTasksCapable | None = (
            self._backend if isinstance(self._backend, QueueListTasksCapable) else None
        )
        self._get_stats_backend: QueueStatisticsCapable | None = (
            self._backend if isinstance(self._backend, QueueStatisticsCapable) else None
        )
        self._cancel_task_backend: QueueCancelTaskCapable | None = (
            self._backend if isinstance(self._backend, QueueCancelTaskCapable) else None
        )
        self._retry_task_backend: QueueRetryTaskCapable | None = (
            self._backend if isinstance(self._backend, QueueRetryTaskCapable) else None
        )
        self._purge_backend: QueuePurgeCapable | None = (
            self._backend if isinstance(self._backend, QueuePurgeCapable) else None
        )
        self._di_registry: DIRegistry | None = di_registry
        self._app_di_context: DIContext | None = app_di_context
        self._di_lock: threading.Lock = threading.Lock()
        self._task_registry_cache: dict[DIRegistry, tuple[int, bool, DIRegistry]] = {}
        self._task_inspection_cache: dict[tuple[Any, tuple[int, ...]], Any] = {}
        self._owned_app_di_contexts: dict[DIRegistry, DIContext] = {}
        self._scheduler = scheduler
        self._event_log: QueueEventLog = event_log or QueueEventLog(backend=self._backend)
        self._state_lock: threading.Lock = threading.Lock()
        self._running_contexts: dict[str, TaskExecutionContext] = {}
        self._running_tasks: dict[str, asyncio.Task[Any]] = {}
        self._max_results_cache: int = max(1, max_results_cache)
        self._results_cache: collections.OrderedDict[str, TaskResultRecord] = collections.OrderedDict()
        self._identity_lock = threading.Lock()
        self._active_identities: dict[str, TaskEnvelope] = {}
        self._forever_identities: dict[str, TaskEnvelope] = {}
        self._unique_policies: dict[str, tuple[str, UniqueUntil]] = {}

    @property
    def config(self) -> QueueConfig | QueueBackendSettings:
        """Active queue configuration or declarative backend settings."""
        return self._config

    @property
    def backend(self) -> "QueueBackend":
        """Underlying active QueueBackend implementation."""
        return self._backend

    @property
    def registered_tasks(self) -> dict[str, TaskDef]:
        """Shallow copy of registered task definitions keyed by task name."""
        with self._di_lock:
            return dict(self._tasks)

    @property
    def di_registry(self) -> "DIRegistry | None":
        """Bound dependency injection registry, or ``None`` if unset."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Bound application-scoped DIContext, or ``None`` if unset."""
        return self._app_di_context

    @property
    def scheduler(self) -> "CronScheduler | None":
        """Bound CronScheduler instance, or ``None`` if unset."""
        return self._scheduler

    @property
    def event_log(self) -> QueueEventLog:
        """Active structured ``QueueEventLog`` for lifecycle, progress, and log events."""
        return self._event_log

    @property
    def max_results_cache(self) -> int:
        """Maximum number of task results retained in the local LRU cache."""
        return self._max_results_cache

    def register(self, task_def: "TaskDef | Task[Any, Any]") -> TaskDef:
        """Register a ``TaskDef`` or callable ``Task`` with the queue service."""
        resolved = task_def if isinstance(task_def, TaskDef) else task_def.__vertebra_task__
        with self._di_lock:
            previous = self._tasks.get(resolved.name)
            self._tasks[resolved.name] = resolved
            self._task_inspection_cache.clear()
            if (
                previous is not None
                and previous.interval_seconds is not None
                and previous.interval_seconds == self._min_task_interval_seconds
            ):
                intervals = [
                    item.interval_seconds for item in self._tasks.values() if item.interval_seconds is not None
                ]
                self._min_task_interval_seconds = min(intervals) if intervals else None
            elif resolved.interval_seconds is not None and (
                self._min_task_interval_seconds is None or resolved.interval_seconds < self._min_task_interval_seconds
            ):
                self._min_task_interval_seconds = resolved.interval_seconds
        return resolved

    def bind_di(
        self,
        di_registry: "DIRegistry | None",
        app_di_context: DIContext | None = None,
    ) -> None:
        """Bind application DI registry and root app scope context for task execution."""
        with self._di_lock:
            self._di_registry = di_registry
            self._app_di_context = app_di_context
            self._task_registry_cache.clear()
            self._task_inspection_cache.clear()

    def defer(
        self,
        task_or_name: "Task[Any, Any] | TaskDef | str",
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
        retry_policy: TaskRetryPolicy | None = None,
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
            "retry_policy": retry_policy,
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
        retry_policy: TaskRetryPolicy | None = None,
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
            "retry_policy": retry_policy,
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
        di_registry: "DIRegistry | None" = None,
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
        di_registry: "DIRegistry | None" = None,
        app_di_context: DIContext | None = None,
        outcome: EnvelopeOutcome | None = None,
        _attempt_override: int | None = None,
        _nack_on_retry: bool = True,
    ) -> Any:
        """Execute callable bound to envelope while recording settlement outcome metadata."""
        return await execution.process_envelope_with_outcome(
            self,
            envelope,
            di_registry=di_registry,
            app_di_context=app_di_context,
            outcome=outcome,
            _attempt_override=_attempt_override,
            _nack_on_retry=_nack_on_retry,
        )

    async def drain_once(
        self,
        lanes: Sequence[TaskLane] | None = None,
        *,
        batch_size: int = 100,
    ) -> list[Any]:
        """Execute ready tasks across selected lanes in FIFO order and return results."""
        return await execution.drain_once(self, lanes, batch_size=batch_size)

    async def run_next(
        self,
        *,
        di_registry: "DIRegistry | None" = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Pop and execute the next ready task across all lanes with full DI, context, and retry handling."""
        return await execution.run_next(self, di_registry=di_registry, app_di_context=app_di_context)

    async def get_task(self, task_id: str) -> TaskRecord | None:
        """Retrieve a ``TaskRecord`` snapshot for ``task_id`` from the backend or local result cache."""
        if self._get_task_backend is not None:
            raw = await self._get_task_backend.get_task(task_id)
            if raw is not None:
                return coerce_task_record(raw)
        cached = self._get_cached_result(task_id)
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
        return self._get_cached_result(task_id)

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
        if self._list_tasks_backend is not None:
            raw_res = await self._list_tasks_backend.list_tasks(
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

    async def get_statistics(self, *, queue: str | None = None) -> QueueStatistics:
        """Return aggregated status and dead-letter queue statistics."""
        if self._get_stats_backend is not None:
            raw = await self._get_stats_backend.get_statistics(queue=queue)
            if isinstance(raw, QueueStatistics):
                return raw
            if isinstance(raw, Mapping):
                return coerce_statistics(raw, queue=queue)
        dlq_entries = await self._backend.list_dlq(limit=10_000)
        dlq_count = sum(1 for entry in dlq_entries if queue is None or entry.envelope.queue == queue)
        return QueueStatistics(dead_letter=dlq_count, dlq=dlq_count, total=dlq_count, queue=queue)

    def mark_task_cancelled(self, task_id: str, *, reason: str | None = None) -> bool:
        """Signal cooperative cancellation on a locally executing ``TaskExecutionContext``."""
        with self._state_lock:
            ctx = self._running_contexts.get(task_id)
        if ctx is None:
            return False
        ctx.mark_cancelled(reason=reason)
        return True

    def mark_task_claim_lost(self, task_id: str, *, reason: str | None = None) -> bool:
        """Signal visibility claim loss on a locally executing ``TaskExecutionContext``."""
        with self._state_lock:
            ctx = self._running_contexts.get(task_id)
        if ctx is None:
            return False
        ctx.mark_claim_lost(reason=reason)
        return True

    async def cancel_task(self, task_id: str, *, include_running: bool = False) -> bool:
        """Cancel a queued task and optionally signal/cancel a locally running task."""
        reason = "Cancelled via QueueService.cancel_task"
        cancel_backend = self._cancel_task_backend
        is_cancel_capable = cancel_backend is not None
        backend_cancelled = False
        if cancel_backend is not None:
            backend_cancelled = bool(await cancel_backend.cancel_task(task_id, include_running=include_running))
        ctx: Any = None
        running_task: Any = None
        if include_running:
            with self._state_lock:
                ctx = self._running_contexts.get(task_id)
                running_task = self._running_tasks.get(task_id)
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
                    self,
                    TaskResultRecord(
                        task_id=task_id,
                        status="cancelled",
                        error=reason,
                        completed_at=time.time(),
                    ),
                )
            await identity.release_terminal_identity(self, task_id)
            await self._event_log.emit(
                task_id,
                "cancelled",
                {"include_running": include_running},
            )
        return cancelled

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Retry a dead-lettered, failed, cancelled, or expired task."""
        if self._retry_task_backend is not None:
            replayed = await self._retry_task_backend.retry_task(task_id)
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
        with self._state_lock:
            for tid, rec in list(self._results_cache.items()):
                if rec.status in TERMINAL_STATUSES and rec.completed_at <= cutoff:
                    self._results_cache.pop(tid, None)
        if self._purge_backend is not None:
            return int(await self._purge_backend.purge_terminal(older_than_seconds=older_than_seconds, limit=limit))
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
        day_of_week: int | None = None,
        year: int | None = None,
    ) -> list[Any]:
        """Run schedules for a UTC minute, defaulting to January 1 at midnight this year.

        The date determines the weekday. If supplied, ``day_of_week`` must match
        the date using cron numbering from Sunday (0 or 7) through Saturday (6).
        """
        if year is None:
            year = datetime.now(UTC).year
        target = datetime(year, month, day_of_month, hour, minute, tzinfo=UTC)
        if day_of_week is not None:
            if not 0 <= day_of_week <= 7:
                msg = "day_of_week must be between 0 and 7"
                raise ValueError(msg)
            if day_of_week % 7 != target.isoweekday() % 7:
                msg = f"{target.date()} does not match day_of_week={day_of_week}"
                raise ValueError(msg)
        if self._scheduler is None:
            scheduler_cls = import_string("vertebra.framework.queues.scheduler.CronScheduler")
            self._scheduler = scheduler_cls(self)
        count = await self._scheduler.tick(now=target)
        if count == 0:
            return []
        return await self.drain_once(batch_size=count)

    async def close(self) -> None:
        """Flush and close event streams, service-owned DI contexts, and underlying backend resources."""
        first_exc: BaseException | None = None
        try:
            await self._event_log.aclose()
        except BaseException as exc:
            _logger.debug("QueueService event log close raised exception", exc_info=True)
            first_exc = exc
        with self._di_lock:
            owned_contexts = list(self._owned_app_di_contexts.values())
            self._owned_app_di_contexts.clear()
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

    def _cache_result(self, record: TaskResultRecord) -> None:
        """Store ``record`` in the bounded LRU local results cache."""
        with self._state_lock:
            self._results_cache[record.task_id] = record
            self._results_cache.move_to_end(record.task_id)
            while len(self._results_cache) > self._max_results_cache:
                self._results_cache.popitem(last=False)

    def _get_cached_result(self, task_id: str) -> TaskResultRecord | None:
        """Fetch ``task_id`` from the bounded LRU local results cache, refreshing recency."""
        with self._state_lock:
            rec = self._results_cache.get(task_id)
            if rec is not None:
                self._results_cache.move_to_end(task_id)
            return rec

    def _enqueue_sync_with_options(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> TaskEnvelope:
        return enqueue_sync_with_options(self, task_name, args, kwargs, options=options)

    async def _enqueue_with_options(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> TaskEnvelope:
        return await enqueue_with_options(self, task_name, args, kwargs, options=options)

    @staticmethod
    def _build_backend(config: QueueConfig | QueueBackendSettings) -> "QueueBackend":
        """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
        return build_backend(config)

    @staticmethod
    def _coerce_task_record(raw: Any) -> TaskRecord:
        return coerce_task_record(raw)


def prepare_envelope(
    service: QueueService,
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> tuple[TaskEnvelope, UniqueBy | None, UniqueUntil]:
    """Bind user arguments separately from injected dependencies and resolve task options."""
    if task_name not in service._tasks:
        msg = f"Task {task_name!r} is not registered"
        raise KeyError(msg)
    tdef = service._tasks[task_name]
    di_plugins = service._di_registry.di_plugins if service._di_registry is not None else ()
    meta = identity.get_task_inspection_meta(service, tdef.fn, di_plugins)
    di_params = meta.di_params
    forbidden = sorted(k for k in kwargs if k in di_params)
    if forbidden:
        msg = (
            f"Task {task_name!r} does not accept dependency-injected parameter(s) at enqueue time: "
            f"{', '.join(forbidden)}"
        )
        raise TypeError(msg)
    payload_sig = meta.payload_sig
    if di_params and args:
        bound = payload_sig.bind(*args, **kwargs)
        if not meta.has_positional_special:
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
    options_retry_policy: TaskRetryPolicy | None = options.get("retry_policy")
    queue_retry_policy = resolve_queue_retry_policy(service._config)
    if options.get("retries") is not None:
        resolved_retries = int(options["retries"])
    elif options_retry_policy is not None:
        resolved_retries = options_retry_policy.max_retries
    elif tdef.explicit_retry_policy or tdef.explicit_max_retries:
        resolved_retries = tdef.retry_policy.max_retries
    elif queue_retry_policy is not None:
        resolved_retries = queue_retry_policy.max_retries
    else:
        resolved_retries = tdef.retry_policy.max_retries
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
        retry_policy=options_retry_policy,
    )
    return envelope, effective_unique_by, effective_unique_until


def enqueue_sync_with_options(
    service: QueueService,
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> TaskEnvelope:
    """Return the existing owner or enqueue synchronously and undo the reservation on failure."""
    envelope, unique_by, unique_until = prepare_envelope(service, task_name, args, kwargs, options=options)
    reserved_key: str | None = None
    if envelope.idempotency_key is not None:
        existing, acquired = identity.reserve_identity_sync(
            service, envelope, unique_by=unique_by, unique_until=unique_until
        )
        if existing is not None:
            return existing
        if acquired:
            reserved_key = envelope.idempotency_key
    try:
        sync_fn = getattr(service._backend, "enqueue_sync", None)
        if callable(sync_fn):
            enqueued = cast("TaskEnvelope", sync_fn(envelope))
        else:
            enqueued = _enqueue_via_store(service._backend, envelope)
    except BaseException:
        if reserved_key is not None:
            identity.rollback_reservation_sync(service, reserved_key, envelope.task_id)
        raise
    identity.record_identity_sync(service, enqueued, unique_by=unique_by, unique_until=unique_until)
    service._event_log.emit_sync(
        enqueued.task_id,
        "enqueued",
        {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
        task_name=enqueued.task_name,
        queue=enqueued.queue,
        lane=enqueued.lane,
        attempt=enqueued.attempt,
    )
    return enqueued


async def enqueue_with_options(
    service: QueueService,
    task_name: str,
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
) -> TaskEnvelope:
    """Return the existing owner or enqueue and undo the reservation on failure or cancellation."""
    envelope, unique_by, unique_until = prepare_envelope(service, task_name, args, kwargs, options=options)
    reserved_key: str | None = None
    if envelope.idempotency_key is not None:
        existing, acquired = await identity.reserve_identity_async(
            service, envelope, unique_by=unique_by, unique_until=unique_until
        )
        if existing is not None:
            return existing
        if acquired:
            reserved_key = envelope.idempotency_key
    try:
        enqueued = await service._backend.enqueue(envelope)
    except BaseException:
        if reserved_key is not None:
            await identity.rollback_reservation_async(service, reserved_key, envelope.task_id)
        raise
    identity.record_identity_sync(service, enqueued, unique_by=unique_by, unique_until=unique_until)
    await service._event_log.emit(
        enqueued.task_id,
        "enqueued",
        {"lane": enqueued.lane, "queue": enqueued.queue, "priority": enqueued.priority},
        task_name=enqueued.task_name,
        queue=enqueued.queue,
        lane=enqueued.lane,
        attempt=enqueued.attempt,
    )
    return enqueued


def build_backend(config: QueueConfig | QueueBackendSettings) -> "QueueBackend":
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


def _run_enqueue_coro_sync(
    enqueue_fn: Callable[[TaskEnvelope], Any],
    envelope: TaskEnvelope,
) -> TaskEnvelope:
    """Run an async backend enqueue on a dedicated event loop, offloading if a loop is active."""

    async def _invoke() -> TaskEnvelope:
        result = enqueue_fn(envelope)
        if inspect.isawaitable(result):
            resolved = await result
            return envelope if resolved is None else cast("TaskEnvelope", resolved)
        return envelope if result is None else cast("TaskEnvelope", result)

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return run_async(_invoke())
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(run_async, _invoke()).result()


def _enqueue_via_store(backend: "QueueBackend", envelope: TaskEnvelope) -> TaskEnvelope:
    """Delegate synchronous inserts to a native store or bridge an async-only backend."""
    for store_attr in ("sync_store", "_sync_store", "store"):
        store = getattr(backend, store_attr, None)
        enqueue = getattr(store, "enqueue", None) if store is not None else None
        if callable(enqueue) and not inspect.iscoroutinefunction(enqueue):
            enqueue(envelope_to_queue_entry(envelope))
            return envelope
    async_enqueue = getattr(backend, "enqueue", None)
    if callable(async_enqueue):
        return _run_enqueue_coro_sync(async_enqueue, envelope)
    msg = f"Queue backend {type(backend).__name__} does not support synchronous enqueue"
    raise UnsupportedBackendError(msg)
