"""Ergonomic callable @task decorator, Task[P, T], TaskResult[T], ScheduleConfig, and task discovery."""

import asyncio
import contextlib
import contextvars
import importlib
import inspect
import pkgutil
import sys
import threading
import time
import types
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Protocol, cast, overload

import msgspec

from vertebra.di.core import inspect_callable_bindings, unwrap_optional_type
from vertebra.framework.queues.background import QueuedBackgroundTask
from vertebra.framework.queues.base import (
    TERMINAL_STATUSES,
    CronSchedule,
    JobCancelledError,
    TaskDef,
    TaskEnvelope,
    TaskLane,
    TaskRecord,
    TaskRetryPolicy,
    UniqueBy,
    UniqueUntil,
)
from vertebra.framework.queues.events import TaskExecutionContext
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework.queues.service import QueueService

__all__ = (
    "ScheduleConfig",
    "Task",
    "TaskResult",
    "clear_task_registry",
    "discover_tasks",
    "get_default_queue_service",
    "get_scheduled_tasks",
    "get_task_registry",
    "load_task_modules",
    "reset_default_queue_service",
    "set_default_queue_service",
    "task",
)

_UNSET: Final[Any] = object()

_TASK_REGISTRY: "dict[str, Task[Any, Any]]" = {}
_TASK_REGISTRY_LOCK = threading.RLock()

_DEFAULT_QUEUE_SERVICE_VAR: "contextvars.ContextVar[QueueService | None]" = contextvars.ContextVar(
    "vertebra_default_queue_service",
    default=None,
)
_PROCESS_DEFAULT_QUEUE_SERVICE: "QueueService | None" = None
_DEFAULT_SERVICE_LOCK = threading.Lock()


class ScheduleConfig(msgspec.Struct, frozen=True, gc=False, kw_only=True, cache_hash=True):
    """Declarative cron or interval schedule configuration attached to a task."""

    cron: str | None = None
    interval: float | None = None
    timezone: str = "UTC"
    initial_delay: float = 0.0
    jitter: float = 0.0

    @property
    def interval_seconds(self) -> float | None:
        """Interval duration in seconds, or ``None`` when using cron scheduling."""
        return self.interval

    @property
    def initial_delay_seconds(self) -> float:
        """Initial delay in seconds before the first interval dispatch."""
        return self.initial_delay

    @property
    def jitter_seconds(self) -> float:
        """Maximum random jitter in seconds added to each dispatch."""
        return self.jitter


class TaskResult[T]:
    """Handle returned by ``Task.enqueue`` / ``Task.aenqueue`` / ``Task.enqueue_sync`` for tracking execution."""

    __slots__ = ("_envelope", "_record", "_service")

    def __init__(
        self,
        envelope: TaskEnvelope,
        service: "QueueService",
        *,
        record: TaskRecord | None = None,
    ) -> None:
        self._envelope = envelope
        self._service = service
        self._record = record

    @property
    def id(self) -> str:
        """Unique task identifier (alias for ``task_id``)."""
        return self._envelope.task_id

    @property
    def task_id(self) -> str:
        """Unique task identifier."""
        return self._envelope.task_id

    @property
    def task_name(self) -> str:
        """Registered task name."""
        return self._envelope.task_name

    @property
    def envelope(self) -> TaskEnvelope:
        """Wire-level ``TaskEnvelope`` submitted to the queue backend."""
        return self._envelope

    @property
    def record(self) -> TaskRecord | None:
        """Most recently fetched ``TaskRecord`` snapshot, if refreshed."""
        return self._record

    @property
    def status(self) -> str:
        """Latest known lifecycle status string."""
        if self._record is not None:
            return self._record.status
        return "scheduled" if self._envelope.scheduled_at is not None else "ready"

    @property
    def result(self) -> T | None:
        """Decoded task return value once completed and refreshed."""
        if self._record is None:
            return None
        return cast("T | None", self._record.result)

    @property
    def error(self) -> str | None:
        """Formatted error string when the task failed or was dead-lettered."""
        if self._record is None:
            return None
        return self._record.error

    async def refresh(self) -> TaskRecord | None:
        """Refresh task status, result, and error state from the bound ``QueueService``."""
        record = await self._service.get_task(self.task_id)
        result_rec = await self._service.get_result(self.task_id)
        if record is not None and result_rec is not None:
            record = msgspec.structs.replace(
                record,
                status=result_rec.status if record.status not in TERMINAL_STATUSES else record.status,
                result=result_rec.result if result_rec.result is not None else record.result,
                error=result_rec.error if result_rec.error is not None else record.error,
                completed_at=result_rec.completed_at or record.completed_at,
            )
        elif record is None and result_rec is not None:
            record = TaskRecord(
                task_id=self.task_id,
                task_name=self.task_name,
                status=result_rec.status,
                lane=self._envelope.lane,
                queue=self._envelope.queue,
                priority=self._envelope.priority,
                attempt=self._envelope.attempt,
                max_retries=self._envelope.max_retries,
                enqueued_at=self._envelope.enqueued_at,
                scheduled_at=self._envelope.scheduled_at,
                expires_at=self._envelope.expires_at,
                completed_at=result_rec.completed_at or None,
                idempotency_key=self._envelope.idempotency_key,
                result=result_rec.result,
                error=result_rec.error,
                envelope=self._envelope,
            )
        self._record = record
        return record

    async def wait(
        self,
        *,
        timeout: float | None = None,
        poll_interval: float = 0.05,
    ) -> T:
        """Poll until the task reaches a terminal state and return its result or raise on failure."""
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        sleep_step = max(0.001, poll_interval)
        while True:
            rec = await self.refresh()
            if rec is not None and rec.status in TERMINAL_STATUSES:
                if rec.status == "completed":
                    return cast("T", rec.result)
                if rec.status == "cancelled":
                    raise JobCancelledError(
                        rec.error or f"Task {self.task_id!r} was cancelled",
                        task_id=self.task_id,
                    )
                msg = rec.error or f"Task {self.task_id!r} ended with status {rec.status!r}"
                raise RuntimeError(msg)
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    msg = f"Timed out waiting for task {self.task_id!r}"
                    raise TimeoutError(msg)
                await asyncio.sleep(min(sleep_step, remaining))
            else:
                await asyncio.sleep(sleep_step)

    async def cancel(self, *, include_running: bool = False) -> bool:
        """Request cancellation of this task through the bound ``QueueService``."""
        cancelled = await self._service.cancel_task(self.task_id, include_running=include_running)
        if cancelled:
            await self.refresh()
        return cancelled


class Task[**P, T]:
    """Ergonomic callable task wrapper exposing enqueue, clone, defer, and ``TaskDef`` metadata."""

    __slots__ = (
        "__name__",
        "__qualname__",
        "__wrapped__",
        "_bound_service",
        "_definition",
        "_delay_seconds",
        "_expires_at",
        "_fn",
        "_idempotency_key",
        "_retries_override",
        "_retry_policy_override",
        "_schedule",
        "_scheduled_at",
        "_signature",
    )

    def __init__(
        self,
        definition: TaskDef,
        *,
        schedule: ScheduleConfig | None = None,
        delay_seconds: float | None = None,
        scheduled_at: float | None = None,
        expires_at: float | None = None,
        idempotency_key: str | None = None,
        bound_service: "QueueService | None" = None,
        retry_policy_override: TaskRetryPolicy | None = None,
        retries_override: int | None = None,
    ) -> None:
        self._definition = definition
        self._fn = definition.fn
        self._schedule = schedule
        self._delay_seconds = delay_seconds
        self._scheduled_at = scheduled_at
        self._expires_at = expires_at
        self._idempotency_key = idempotency_key
        self._bound_service = bound_service
        self._retry_policy_override = retry_policy_override
        self._retries_override = retries_override
        self._signature = inspect.signature(definition.fn)
        self.__wrapped__ = definition.fn
        self.__name__ = getattr(definition.fn, "__name__", definition.name)
        self.__qualname__ = getattr(definition.fn, "__qualname__", definition.name)

    @property
    def __vertebra_task__(self) -> TaskDef:
        """Underlying ``TaskDef`` descriptor for plugin and service registration compatibility."""
        return self._definition

    @property
    def definition(self) -> TaskDef:
        """Underlying immutable ``TaskDef`` value object."""
        return self._definition

    @property
    def name(self) -> str:
        """Registered task name."""
        return self._definition.name

    @property
    def fn(self) -> Callable[..., Any]:
        """Wrapped Python callable."""
        return self._fn

    @property
    def function(self) -> Callable[..., Any]:
        """Alias for ``fn``."""
        return self._fn

    @property
    def lane(self) -> TaskLane:
        """Execution lane (`'cpu'`, `'io'`, or `'agent'`)."""
        return self._definition.lane

    @property
    def queue(self) -> str | None:
        """Optional logical queue name."""
        return self._definition.queue

    @property
    def priority(self) -> int:
        """Task priority (higher values are claimed first)."""
        return self._definition.priority

    @property
    def retry_policy(self) -> TaskRetryPolicy:
        """Retry and backoff policy."""
        return self._definition.retry_policy

    @property
    def retries(self) -> int:
        """Maximum retry attempts configured on ``retry_policy``."""
        return self._definition.retry_policy.max_retries

    @property
    def cron(self) -> CronSchedule | None:
        """Optional cron schedule descriptor."""
        return self._definition.cron

    @property
    def schedule(self) -> ScheduleConfig | None:
        """Optional unified cron or interval ``ScheduleConfig``."""
        return self._schedule

    @property
    def interval(self) -> float | None:
        """Optional interval in seconds for periodic execution."""
        return self._definition.interval_seconds

    @property
    def timeout_seconds(self) -> float:
        """Execution timeout in seconds."""
        return self._definition.timeout_seconds

    @property
    def timeout(self) -> float:
        """Alias for ``timeout_seconds``."""
        return self._definition.timeout_seconds

    @property
    def expires_in(self) -> float | None:
        """Optional relative expiration duration in seconds."""
        return self._definition.expires_in

    @property
    def key(self) -> str | None:
        """Optional static idempotency key."""
        return self._idempotency_key if self._idempotency_key is not None else self._definition.key

    @property
    def unique_by(self) -> UniqueBy | None:
        """Optional uniqueness strategy (`'task'` or `'arguments'`)."""
        return self._definition.unique_by

    @property
    def unique_until(self) -> UniqueUntil:
        """Uniqueness retention scope (`'terminal'` or `'forever'`)."""
        return self._definition.unique_until

    @property
    def sync_to_thread(self) -> bool | None:
        """Whether synchronous callables run in a worker thread."""
        return self._definition.sync_to_thread

    @property
    def signature(self) -> inspect.Signature:
        """Original callable signature including DI and context parameters."""
        return self._signature

    @property
    def payload_signature(self) -> inspect.Signature:
        """Callable signature with DI-marked and runtime-context parameters stripped."""
        excluded = self.dependency_parameter_names()
        params = [param for name, param in self._signature.parameters.items() if name not in excluded]
        return self._signature.replace(parameters=params)

    @property
    def bound_service(self) -> "QueueService | None":
        """Explicitly bound ``QueueService`` on this task clone, if set."""
        return self._bound_service

    def dependency_parameter_names(self, di_plugins: Sequence[Any] = ()) -> frozenset[str]:
        """Return parameter names resolved by DI or runtime task context rather than caller payloads."""
        return extract_task_dependency_parameter_names(self._fn, di_plugins=di_plugins)

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        """Invoke the underlying task directly, offloading sync callables unless ``sync_to_thread=False``."""
        if inspect.iscoroutinefunction(self._fn):
            return cast("T", await self._fn(*args, **kwargs))
        if self._definition.sync_to_thread is False:
            res = self._fn(*args, **kwargs)
            if inspect.isawaitable(res):
                return cast("T", await res)
            return cast("T", res)
        res = await asyncio.to_thread(self._fn, *args, **kwargs)
        if inspect.isawaitable(res):
            return cast("T", await res)
        return cast("T", res)

    def using(
        self,
        *,
        queue: str | None = _UNSET,
        lane: TaskLane = _UNSET,
        priority: int = _UNSET,
        retries: int | None = _UNSET,
        retry_policy: TaskRetryPolicy = _UNSET,
        delay_seconds: float | None = _UNSET,
        run_after: datetime | timedelta | float | int | None = _UNSET,
        scheduled_at: datetime | float | int | None = _UNSET,
        expires_in: float | int | timedelta | None = _UNSET,
        expires_at: datetime | float | int | None = _UNSET,
        idempotency_key: str | None = _UNSET,
        key: str | None = _UNSET,
        unique_by: UniqueBy | None = _UNSET,
        unique_until: UniqueUntil = _UNSET,
        timeout_seconds: float = _UNSET,
        sync_to_thread: bool | None = _UNSET,
        service: "QueueService | None" = _UNSET,
    ) -> "Task[P, T]":
        """Return an immutable clone of this task with per-call enqueue or execution overrides."""
        cur = self._definition
        new_retry_policy = cur.retry_policy if retry_policy is _UNSET else retry_policy
        new_retry_policy_override = self._retry_policy_override if retry_policy is _UNSET else retry_policy
        new_retries_override = self._retries_override
        new_explicit_retry_policy = cur.explicit_retry_policy or (retry_policy is not _UNSET)
        new_explicit_max_retries = cur.explicit_max_retries or (retries is not _UNSET and retries is not None)
        if retries is not _UNSET and retries is not None:
            new_retry_policy = msgspec.structs.replace(new_retry_policy, max_retries=retries)
            new_retries_override = retries
            if new_retry_policy_override is not None:
                new_retry_policy_override = msgspec.structs.replace(new_retry_policy_override, max_retries=retries)

        new_expires_in = cur.expires_in if expires_in is _UNSET else _to_seconds(expires_in)
        new_key = cur.key if key is _UNSET else key
        new_definition = msgspec.structs.replace(
            cur,
            lane=cur.lane if lane is _UNSET else lane,
            queue=cur.queue if queue is _UNSET else queue,
            priority=cur.priority if priority is _UNSET else priority,
            retry_policy=new_retry_policy,
            timeout_seconds=cur.timeout_seconds if timeout_seconds is _UNSET else timeout_seconds,
            expires_in=new_expires_in,
            key=new_key,
            unique_by=cur.unique_by if unique_by is _UNSET else unique_by,
            unique_until=cur.unique_until if unique_until is _UNSET else unique_until,
            sync_to_thread=cur.sync_to_thread if sync_to_thread is _UNSET else sync_to_thread,
            explicit_retry_policy=new_explicit_retry_policy,
            explicit_max_retries=new_explicit_max_retries,
        )

        new_delay = self._delay_seconds if delay_seconds is _UNSET else delay_seconds
        new_sched = self._scheduled_at
        if scheduled_at is not _UNSET:
            new_sched = _to_epoch(scheduled_at)
        if run_after is not _UNSET:
            if run_after is None:
                new_sched = None
            elif isinstance(run_after, timedelta):
                new_delay = run_after.total_seconds()
            else:
                new_sched = _to_epoch(run_after)

        new_expires_at = self._expires_at if expires_at is _UNSET else _to_epoch(expires_at)
        new_idem = self._idempotency_key
        if idempotency_key is not _UNSET:
            new_idem = idempotency_key
        elif key is not _UNSET:
            new_idem = key

        new_service = self._bound_service if service is _UNSET else service
        return Task(
            new_definition,
            schedule=self._schedule,
            delay_seconds=new_delay,
            scheduled_at=new_sched,
            expires_at=new_expires_at,
            idempotency_key=new_idem,
            bound_service=new_service,
            retry_policy_override=new_retry_policy_override,
            retries_override=new_retries_override,
        )

    async def enqueue(self, *args: Any, **kwargs: Any) -> TaskResult[T]:
        """Enqueue this task asynchronously on its bound or default ``QueueService``."""
        svc = self._resolve_service()
        if self.name not in svc.registered_tasks:
            svc.register(self)
        envelope = await svc._enqueue_with_options(
            self.name,
            args,
            kwargs,
            options=self._build_enqueue_options(),
        )
        return TaskResult(envelope, svc)

    async def aenqueue(self, *args: Any, **kwargs: Any) -> TaskResult[T]:
        """Asynchronous alias for ``enqueue``."""
        return await self.enqueue(*args, **kwargs)

    def enqueue_sync(self, *args: Any, **kwargs: Any) -> TaskResult[T]:
        """Enqueue this task synchronously on its bound or default ``QueueService``."""
        svc = self._resolve_service()
        if self.name not in svc.registered_tasks:
            svc.register(self)
        envelope = svc._enqueue_sync_with_options(
            self.name,
            args,
            kwargs,
            options=self._build_enqueue_options(),
        )
        return TaskResult(envelope, svc)

    def defer(
        self,
        *args: Any,
        service: "QueueService | None" = None,
        **kwargs: Any,
    ) -> QueuedBackgroundTask:
        """Create a ``QueuedBackgroundTask`` that enqueues this task after an HTTP response completes."""
        return QueuedBackgroundTask(
            self,
            *args,
            service=service if service is not None else self._bound_service,
            enqueue_options=self._build_enqueue_options(),
            **kwargs,
        )

    def _resolve_service(self) -> "QueueService":
        if self._bound_service is not None:
            return self._bound_service
        default_svc = get_default_queue_service()
        if default_svc is not None:
            return default_svc
        msg = (
            f"No QueueService bound for task {self.name!r}; call set_default_queue_service(service), "
            "configure QueuePlugin(), or use task.using(service=service)"
        )
        raise RuntimeError(msg)

    def _build_enqueue_options(self) -> dict[str, Any]:
        opts: dict[str, Any] = {
            "lane": self._definition.lane,
            "queue": self._definition.queue,
            "priority": self._definition.priority,
            "unique_by": self._definition.unique_by,
            "unique_until": self._definition.unique_until,
        }
        if self._retry_policy_override is not None:
            opts["retry_policy"] = self._retry_policy_override
        if self._retries_override is not None:
            opts["retries"] = self._retries_override
        elif self._definition.explicit_retry_policy or self._definition.explicit_max_retries:
            opts["retries"] = self._definition.retry_policy.max_retries
        if self._delay_seconds is not None:
            opts["delay_seconds"] = self._delay_seconds
        if self._scheduled_at is not None:
            opts["scheduled_at"] = self._scheduled_at
        if self._expires_at is not None:
            opts["expires_at"] = self._expires_at
        elif self._definition.expires_in is not None:
            opts["expires_in"] = self._definition.expires_in
        effective_key = self.key
        if effective_key is not None:
            opts["idempotency_key"] = effective_key
        return opts


class _TaskDecorator(Protocol):
    """Typed callable protocol returned by parameterized ``@task(...)`` invocations."""

    @overload
    def __call__[**P, T](self, fn: Callable[P, Awaitable[T]], /) -> Task[P, T]: ...

    @overload
    def __call__[**P, T](self, fn: Callable[P, T], /) -> Task[P, T]: ...


@overload
def task[**P, T](
    fn_or_name: Callable[P, Awaitable[T]],
    /,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    queue: str | None = None,
    priority: int = 0,
    retries: int | None = None,
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | str | None = None,
    interval: float | int | timedelta | None = None,
    timezone: str = "UTC",
    initial_delay: float | int | timedelta = 0.0,
    jitter: float | int | timedelta = 0.0,
    timeout_seconds: float = 300.0,
    timeout: float | int | timedelta | None = None,
    expires_in: float | int | timedelta | None = None,
    key: str | None = None,
    unique_by: UniqueBy | None = None,
    unique_until: UniqueUntil = "terminal",
    sync_to_thread: bool | None = None,
) -> Task[P, T]: ...


@overload
def task[**P, T](
    fn_or_name: Callable[P, T],
    /,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    queue: str | None = None,
    priority: int = 0,
    retries: int | None = None,
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | str | None = None,
    interval: float | int | timedelta | None = None,
    timezone: str = "UTC",
    initial_delay: float | int | timedelta = 0.0,
    jitter: float | int | timedelta = 0.0,
    timeout_seconds: float = 300.0,
    timeout: float | int | timedelta | None = None,
    expires_in: float | int | timedelta | None = None,
    key: str | None = None,
    unique_by: UniqueBy | None = None,
    unique_until: UniqueUntil = "terminal",
    sync_to_thread: bool | None = None,
) -> Task[P, T]: ...


@overload
def task(
    fn_or_name: str | None = None,
    /,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    queue: str | None = None,
    priority: int = 0,
    retries: int | None = None,
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | str | None = None,
    interval: float | int | timedelta | None = None,
    timezone: str = "UTC",
    initial_delay: float | int | timedelta = 0.0,
    jitter: float | int | timedelta = 0.0,
    timeout_seconds: float = 300.0,
    timeout: float | int | timedelta | None = None,
    expires_in: float | int | timedelta | None = None,
    key: str | None = None,
    unique_by: UniqueBy | None = None,
    unique_until: UniqueUntil = "terminal",
    sync_to_thread: bool | None = None,
) -> _TaskDecorator: ...


def task(
    fn_or_name: Callable[..., Any] | str | None = None,
    /,
    *,
    name: str | None = None,
    lane: TaskLane = "io",
    queue: str | None = None,
    priority: int = 0,
    retries: int | None = None,
    retry_policy: TaskRetryPolicy | None = None,
    retry: TaskRetryPolicy | None = None,
    cron: CronSchedule | str | None = None,
    interval: float | int | timedelta | None = None,
    timezone: str = "UTC",
    initial_delay: float | int | timedelta = 0.0,
    jitter: float | int | timedelta = 0.0,
    timeout_seconds: float = 300.0,
    timeout: float | int | timedelta | None = None,
    expires_in: float | int | timedelta | None = None,
    key: str | None = None,
    unique_by: UniqueBy | None = None,
    unique_until: UniqueUntil = "terminal",
    sync_to_thread: bool | None = None,
) -> Task[Any, Any] | _TaskDecorator:
    """Decorator registering a callable as an ergonomic, directly-callable ``Task[P, T]``."""
    resolved_name = name
    direct_fn: Callable[..., Any] | None = None
    if isinstance(fn_or_name, str):
        resolved_name = fn_or_name
    elif callable(fn_or_name):
        direct_fn = fn_or_name

    has_explicit_retry_policy = retry_policy is not None or retry is not None
    has_explicit_max_retries = retries is not None
    base_retry = retry_policy or retry or TaskRetryPolicy()
    if retries is not None:
        base_retry = msgspec.structs.replace(base_retry, max_retries=retries)

    effective_timeout = _to_seconds(timeout) if timeout is not None else float(timeout_seconds)
    if effective_timeout is None:
        effective_timeout = 300.0
    effective_expires_in = _to_seconds(expires_in)
    effective_interval = _to_seconds(interval)
    effective_initial_delay = _to_seconds(initial_delay) or 0.0
    effective_jitter = _to_seconds(jitter) or 0.0

    cron_obj: CronSchedule | None = None
    if isinstance(cron, CronSchedule):
        cron_obj = cron
    elif isinstance(cron, str):
        cron_obj = CronSchedule(expression=cron, timezone=timezone)

    schedule_cfg: ScheduleConfig | None = None
    if cron_obj is not None or effective_interval is not None:
        schedule_cfg = ScheduleConfig(
            cron=cron_obj.expression if cron_obj is not None else None,
            interval=effective_interval,
            timezone=cron_obj.timezone if cron_obj is not None else timezone,
            initial_delay=effective_initial_delay,
            jitter=effective_jitter,
        )

    def _decorator(target: Callable[..., Any]) -> Task[Any, Any]:
        task_name = str(resolved_name or getattr(target, "__name__", repr(target)))
        definition = TaskDef(
            name=task_name,
            fn=target,
            lane=lane,
            retry_policy=base_retry,
            cron=cron_obj,
            timeout_seconds=effective_timeout,
            queue=queue,
            priority=priority,
            expires_in=effective_expires_in,
            key=key,
            unique_by=unique_by,
            unique_until=unique_until,
            sync_to_thread=sync_to_thread,
            interval_seconds=effective_interval,
            initial_delay_seconds=effective_initial_delay,
            jitter_seconds=effective_jitter,
            explicit_retry_policy=has_explicit_retry_policy,
            explicit_max_retries=has_explicit_max_retries,
        )
        wrapped: Task[Any, Any] = Task(definition, schedule=schedule_cfg)
        with _TASK_REGISTRY_LOCK:
            _TASK_REGISTRY[task_name] = wrapped
        return wrapped

    if direct_fn is not None:
        return _decorator(direct_fn)
    return cast("_TaskDecorator", _decorator)


def get_task_registry() -> dict[str, Task[Any, Any]]:
    """Return a shallow copy of the global ``@task`` registry keyed by task name."""
    with _TASK_REGISTRY_LOCK:
        return dict(_TASK_REGISTRY)


def get_scheduled_tasks() -> list[Task[Any, Any]]:
    """Return all registered tasks that declare a cron or interval schedule."""
    with _TASK_REGISTRY_LOCK:
        return [
            item
            for item in _TASK_REGISTRY.values()
            if item.schedule is not None or item.cron is not None or item.interval is not None
        ]


def clear_task_registry() -> None:
    """Remove all entries from the global ``@task`` registry."""
    with _TASK_REGISTRY_LOCK:
        _TASK_REGISTRY.clear()


def load_task_modules(modules: Sequence[str], *, force_reload: bool = False) -> list[Task[Any, Any]]:
    """Import (or reload) dotted task modules and return discovered ``Task`` instances."""
    discovered: dict[str, Task[Any, Any]] = {}
    for module_name in modules:
        mod = _import_or_reload(module_name, force_reload=force_reload)
        for found in _collect_module_tasks(mod):
            discovered[found.name] = found
    return list(discovered.values())


def discover_tasks(
    package: str | types.ModuleType,
    *,
    subpackage: str = "jobs",
    force_reload: bool = False,
) -> list[Task[Any, Any]]:
    """Discover and import ``@task`` definitions from ``package`` and its ``subpackage`` modules."""
    root_mod = _import_or_reload(package, force_reload=force_reload) if isinstance(package, str) else package
    discovered: dict[str, Task[Any, Any]] = {}
    module_names: list[str] = []

    if subpackage:
        direct_target = f"{root_mod.__name__}.{subpackage}"
        with contextlib.suppress(ModuleNotFoundError):
            target_mod = _import_or_reload(direct_target, force_reload=force_reload)
            for found in _collect_module_tasks(target_mod):
                discovered[found.name] = found
            target_path = getattr(target_mod, "__path__", None)
            if target_path is not None:
                module_names.extend(
                    mod_info.name for mod_info in pkgutil.walk_packages(target_path, prefix=f"{target_mod.__name__}.")
                )

        root_path = getattr(root_mod, "__path__", None)
        if root_path is not None:
            suffix = f".{subpackage}"
            for mod_info in pkgutil.walk_packages(root_path, prefix=f"{root_mod.__name__}."):
                if mod_info.name == direct_target or mod_info.name.startswith(f"{direct_target}."):
                    continue
                if mod_info.name.endswith(suffix) or f"{suffix}." in mod_info.name:
                    module_names.append(mod_info.name)
    else:
        for found in _collect_module_tasks(root_mod):
            discovered[found.name] = found
        root_path = getattr(root_mod, "__path__", None)
        if root_path is not None:
            module_names.extend(
                mod_info.name for mod_info in pkgutil.walk_packages(root_path, prefix=f"{root_mod.__name__}.")
            )

    for mod_name in dict.fromkeys(module_names):
        mod = _import_or_reload(mod_name, force_reload=force_reload)
        for found in _collect_module_tasks(mod):
            discovered[found.name] = found

    return list(discovered.values())


def set_default_queue_service(
    service: "QueueService | None",
    *,
    process_default: bool = True,
) -> "contextvars.Token[QueueService | None]":
    """Bind the default ``QueueService`` in the current ContextVar and optional process fallback."""
    global _PROCESS_DEFAULT_QUEUE_SERVICE
    token = _DEFAULT_QUEUE_SERVICE_VAR.set(service)
    if process_default:
        with _DEFAULT_SERVICE_LOCK:
            _PROCESS_DEFAULT_QUEUE_SERVICE = service
    return token


def reset_default_queue_service(
    token: "contextvars.Token[QueueService | None]",
    *,
    clear_process_default: bool = False,
) -> None:
    """Restore the previous ContextVar default ``QueueService`` binding."""
    global _PROCESS_DEFAULT_QUEUE_SERVICE
    _DEFAULT_QUEUE_SERVICE_VAR.reset(token)
    if clear_process_default:
        with _DEFAULT_SERVICE_LOCK:
            _PROCESS_DEFAULT_QUEUE_SERVICE = None


def get_default_queue_service() -> "QueueService | None":
    """Return the active ContextVar or process-level default ``QueueService``, if bound."""
    ctx_service = _DEFAULT_QUEUE_SERVICE_VAR.get()
    if ctx_service is not None:
        return ctx_service
    with _DEFAULT_SERVICE_LOCK:
        return _PROCESS_DEFAULT_QUEUE_SERVICE


def extract_task_dependency_parameter_names(
    fn: Callable[..., Any],
    *,
    di_plugins: Sequence[Any] = (),
) -> frozenset[str]:
    """Return parameter names of ``fn`` that are injected by DI or task execution runtime."""
    bindings = inspect_callable_bindings(fn, di_plugins=di_plugins)
    excluded: set[str] = set()
    for binding in bindings:
        if binding.is_variadic:
            continue
        if binding.marker is not None or binding.name == "_task_context":
            excluded.add(binding.name)
            continue
        candidate = unwrap_optional_type(binding.annotation)
        if candidate is TaskEnvelope or candidate is TaskExecutionContext:
            excluded.add(binding.name)
    return frozenset(excluded)


def _import_or_reload(module_name: str, *, force_reload: bool) -> types.ModuleType:
    if force_reload and module_name in sys.modules:
        return importlib.reload(sys.modules[module_name])
    return cast("types.ModuleType", ensure_module(module_name))


def _collect_module_tasks(module: types.ModuleType) -> list[Task[Any, Any]]:
    return [attr for attr in vars(module).values() if isinstance(attr, Task)]


def _to_seconds(value: float | int | timedelta | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value.total_seconds()
    return float(value)


def _to_epoch(value: datetime | float | int | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.timestamp()
    return float(value)
