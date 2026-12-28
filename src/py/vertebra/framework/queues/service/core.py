"""Coordinate task registration, queue operations and worker lifetimes."""

import collections
import logging
import threading
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from vertebra.di import DIContext
from vertebra.framework.queues.background import QueuedBackgroundTask
from vertebra.framework.queues.base import (
    DeadLetterEntry,
    EnvelopeOutcome,
    QueueBackendSettings,
    QueueConfig,
    QueueStatistics,
    TaskDef,
    TaskEnvelope,
    TaskLane,
    TaskListPage,
    TaskRecord,
    TaskResultRecord,
    TaskRetryPolicy,
    UniqueBy,
    UniqueUntil,
)
from vertebra.framework.queues.events import QueueEvent, QueueEventLog, TaskExecutionContext
from vertebra.framework.queues.service import enqueue, execution, queries
from vertebra.utils.module_loader import import_string

if TYPE_CHECKING:
    import asyncio

    from vertebra.di import DIRegistry
    from vertebra.framework.queues.base import QueueBackend
    from vertebra.framework.queues.scheduler import CronScheduler
    from vertebra.framework.queues.task import Task

__all__ = ("QueueService",)

_logger = logging.getLogger(__name__)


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
        "_identity_lock",
        "_max_results_cache",
        "_min_task_interval_seconds",
        "_owned_app_di_contexts",
        "_results_cache",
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
        return await queries.get_task(self, task_id)

    async def get_result(self, task_id: str) -> TaskResultRecord | None:
        """Retrieve a durable ``TaskResultRecord`` for ``task_id``, or ``None`` if absent."""
        return await queries.get_result(self, task_id)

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
        return await queries.list_tasks(
            self, status=status, queue=queue, lane=lane, task_name=task_name, key=key, limit=limit, offset=offset
        )

    async def get_statistics(self, *, queue: str | None = None) -> QueueStatistics:
        """Return aggregated status and dead-letter queue statistics."""
        return await queries.get_statistics(self, queue=queue)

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
        return await queries.cancel_task(self, task_id, include_running=include_running)

    async def retry_task(self, task_id: str) -> TaskEnvelope | None:
        """Retry a dead-lettered, failed, cancelled, or expired task."""
        return await queries.retry_task(self, task_id)

    async def list_dlq(self, *, limit: int = 100) -> list[DeadLetterEntry]:
        """List dead-letter queue entries up to ``limit``."""
        return await self._backend.list_dlq(limit=limit)

    async def replay_dlq(self, dlq_id: str) -> TaskEnvelope | None:
        """Replay a dead-letter queue entry by re-enqueuing it onto its active lane."""
        return await queries.replay_dlq(self, dlq_id)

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
        return await queries.purge_terminal(self, older_than_seconds=older_than_seconds, limit=limit)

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
        return enqueue.enqueue_sync_with_options(self, task_name, args, kwargs, options=options)

    async def _enqueue_with_options(
        self,
        task_name: str,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
        *,
        options: Mapping[str, Any],
    ) -> TaskEnvelope:
        return await enqueue.enqueue_with_options(self, task_name, args, kwargs, options=options)

    @staticmethod
    def _build_backend(config: QueueConfig | QueueBackendSettings) -> "QueueBackend":
        """Construct matching QueueBackend based on QueueBackendSettings or QueueConfig."""
        return enqueue.build_backend(config)

    @staticmethod
    def _coerce_task_record(raw: Any) -> TaskRecord:
        return queries.coerce_task_record(raw)
