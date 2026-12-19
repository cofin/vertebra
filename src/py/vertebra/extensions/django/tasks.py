"""Django 6.0+ django.tasks compatible TaskBackend."""

import asyncio
import concurrent.futures
import inspect
import threading
import traceback
import weakref
from collections import OrderedDict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import msgspec

from vertebra.framework.queues import QueueConfig, QueueService, TaskDef
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import Callable

    from django.tasks import TaskResult, TaskResultStatus
    from django.tasks.backends.base import BaseTaskBackend as _BaseTaskBackend
    from django.tasks.base import TaskError

    from vertebra.framework.di import DIContext, DIRegistry
    from vertebra.framework.queues.base import TaskLane

__all__ = ("DEFAULT_MAX_ALIASES", "DEFAULT_MAX_RESULTS", "TaskBackend", "clear_shared_results")

DEFAULT_MAX_ALIASES: int = 256
DEFAULT_MAX_RESULTS: int = 10_000

_tasks_backend_mod = import_optional("django.tasks.backends.base")
if not TYPE_CHECKING:
    _BaseTaskBackend = _tasks_backend_mod.BaseTaskBackend if _tasks_backend_mod is not None else object


class TaskBackend(_BaseTaskBackend):
    """Vertebra background task backend for Django 6.0+."""

    supports_defer = True
    supports_async_task = True
    supports_get_result = True
    supports_priority = True

    def __init__(self, alias: str = "default", params: dict[str, Any] | None = None) -> None:
        """Initialize the task backend with bounded LRU result tracking and optional persistence."""
        if _tasks_backend_mod is None:
            ensure_module("django.tasks.backends.base", package="django")
        params_dict = dict(params or {})
        super().__init__(alias=alias, params=params_dict)
        self._di_registry: DIRegistry | None = self.options.get("di_registry")
        self._app_di_context: DIContext | None = self.options.get("app_di_context")
        raw_max = self.options.get("MAX_RESULTS", self.options.get("max_results", DEFAULT_MAX_RESULTS))
        self._max_results: int = max(1, int(raw_max))
        raw_max_aliases = self.options.get("MAX_ALIASES", self.options.get("max_aliases", DEFAULT_MAX_ALIASES))
        self._max_aliases: int = max(1, int(raw_max_aliases))
        self._result_store: Any = self.options.get("result_store")
        if "queue_service" in self.options:
            self._queue_service: QueueService = self.options["queue_service"]
        else:
            backend_url = self.options.get("BACKEND_URL", "memory://")
            self._queue_service = QueueService(
                QueueConfig(backend_url=backend_url),
                di_registry=self._di_registry,
                app_di_context=self._app_di_context,
            )
        self._registered_callables: dict[str, Callable[..., Any]] = {}
        self._closed: bool = False
        with _RESULTS_LOCK:
            results = _SHARED_RESULTS.get(alias)
            if results is None:
                results = OrderedDict()
                _SHARED_RESULTS[alias] = results
            else:
                _SHARED_RESULTS.move_to_end(alias)
            _ALIAS_REFCOUNTS[alias] = _ALIAS_REFCOUNTS.get(alias, 0) + 1
            self._results: OrderedDict[str, _TaskRecord] = results
            self._evict_aliases_locked(protected_alias=alias)
        self._finalizer = weakref.finalize(self, _release_alias, alias)

    @property
    def queue_service(self) -> QueueService:
        """Underlying ``QueueService``."""
        return self._queue_service

    @property
    def di_registry(self) -> "DIRegistry | None":
        """Bound DI registry when configured."""
        return self._di_registry

    @property
    def app_di_context(self) -> "DIContext | None":
        """Bound application DI context when configured."""
        return self._app_di_context

    @property
    def max_results(self) -> int:
        """Maximum number of in-memory task result records retained per alias."""
        return self._max_results

    @property
    def max_aliases(self) -> int:
        """Maximum number of alias buckets retained in shared in-memory results."""
        return self._max_aliases

    def task(self, name: str) -> "Callable[[Callable[..., Any]], Callable[..., Any]]":
        """Decorator to register a callable for testing or manual dispatch."""
        self._ensure_open()

        def decorator(fn: "Callable[..., Any]") -> "Callable[..., Any]":
            self._ensure_open()
            self._registered_callables[name] = fn
            self._queue_service.register(TaskDef(name=name, fn=fn, lane="io"))
            return fn

        return decorator

    def enqueue(
        self,
        task: Any,
        *args: Any,
        **kwargs: Any,
    ) -> "TaskResult[Any, Any]":
        """Queue up a task to be executed synchronously."""
        self._ensure_open()
        prepared = self._prepare_enqueue(task, args, kwargs)
        envelope = self._queue_service.enqueue_sync(
            prepared.task_name,
            *prepared.args,
            lane=prepared.lane,
            scheduled_at=prepared.scheduled_at,
            **prepared.kwargs,
        )
        return self._finalize_enqueue(prepared, envelope.task_id)

    async def aenqueue(
        self,
        task: Any,
        *args: Any,
        **kwargs: Any,
    ) -> "TaskResult[Any, Any]":
        """Queue up a task to be executed asynchronously."""
        self._ensure_open()
        prepared = self._prepare_enqueue(task, args, kwargs)
        envelope = await self._queue_service.enqueue(
            prepared.task_name,
            *prepared.args,
            lane=prepared.lane,
            scheduled_at=prepared.scheduled_at,
            **prepared.kwargs,
        )
        return self._finalize_enqueue(prepared, envelope.task_id)

    def get_result(self, result_id: str) -> "TaskResult[Any, Any]":
        """Retrieve a task result by id."""
        _, _, tasks_exc_mod = _ensure_django_tasks()
        record = self._lookup_record(result_id, touch=True)
        if record is None:
            msg = f"Task result {result_id!r} does not exist."
            raise tasks_exc_mod.TaskResultDoesNotExist(msg)
        return self._build_result(record)

    def get_task_queue_name(self, task_id: str) -> str | None:
        """Return the Django ``queue_name`` recorded for ``task_id``, if tracked."""
        record = self._lookup_record(task_id)
        return record.queue_name if record is not None else None

    def get_task_priority(self, task_id: str) -> int | None:
        """Return the Django task ``priority`` recorded for ``task_id``, if tracked."""
        record = self._lookup_record(task_id)
        return record.priority if record is not None else None

    async def aget_result(self, result_id: str) -> "TaskResult[Any, Any]":
        """Retrieve a task result by id asynchronously."""
        return self.get_result(result_id)

    def update_task_running(self, task_id: str, *, worker_id: str = "worker") -> None:
        """Mark task as running with tracking metadata."""
        self._ensure_open()
        tasks_mod, _, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            self._ensure_open()
            results = _SHARED_RESULTS.get(self.alias)
            record = results.get(task_id) if results is not None else None
            if results is not None and record is not None:
                record.status = tasks_mod.TaskResultStatus.RUNNING
                now = datetime.now(UTC)
                record.started_at = record.started_at or now
                record.last_attempted_at = now
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                results.move_to_end(task_id)
                _SHARED_RESULTS.move_to_end(self.alias)
                self._results = results
                updated = record
        if updated is not None:
            self._persist_record(updated)

    def update_task_success(self, task_id: str, *, result: Any, worker_id: str = "worker") -> None:
        """Mark task as successfully finished with return value."""
        self._ensure_open()
        tasks_mod, _, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            self._ensure_open()
            results = _SHARED_RESULTS.get(self.alias)
            record = results.get(task_id) if results is not None else None
            if results is not None and record is not None:
                record.status = tasks_mod.TaskResultStatus.SUCCESSFUL
                now = datetime.now(UTC)
                record.finished_at = now
                record.last_attempted_at = now
                record.return_value = result
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                results.move_to_end(task_id)
                _SHARED_RESULTS.move_to_end(self.alias)
                self._results = results
                updated = record
        if updated is not None:
            self._persist_record(updated)

    def update_task_failed(
        self,
        task_id: str,
        *,
        error: BaseException,
        traceback_str: str,
        worker_id: str = "worker",
    ) -> None:
        """Mark task as failed with error details."""
        self._ensure_open()
        tasks_mod, tasks_base_mod, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            self._ensure_open()
            results = _SHARED_RESULTS.get(self.alias)
            record = results.get(task_id) if results is not None else None
            if results is not None and record is not None:
                record.status = tasks_mod.TaskResultStatus.FAILED
                now = datetime.now(UTC)
                record.finished_at = now
                record.last_attempted_at = now
                exc_path = f"{type(error).__module__}.{type(error).__qualname__}"
                record.errors.append(tasks_base_mod.TaskError(exception_class_path=exc_path, traceback=traceback_str))
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                results.move_to_end(task_id)
                _SHARED_RESULTS.move_to_end(self.alias)
                self._results = results
                updated = record
        if updated is not None:
            self._persist_record(updated)

    def run_next(
        self,
        *,
        worker_id: str = "worker",
        di_registry: "DIRegistry | None" = None,
        app_di_context: "DIContext | None" = None,
    ) -> Any:
        """Synchronously execute the next queued task and record its result."""
        self._ensure_open()
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return run_async(
                self.arun_next(
                    worker_id=worker_id,
                    di_registry=di_registry,
                    app_di_context=app_di_context,
                )
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(
                run_async,
                self.arun_next(
                    worker_id=worker_id,
                    di_registry=di_registry,
                    app_di_context=app_di_context,
                ),
            ).result()

    async def arun_next(
        self,
        *,
        worker_id: str = "worker",
        di_registry: "DIRegistry | None" = None,
        app_di_context: "DIContext | None" = None,
    ) -> Any:
        """Asynchronously execute the next queued task and record its result."""
        self._ensure_open()
        envelopes = await self._queue_service.backend.dequeue(["cpu", "io", "agent"], batch_size=1)
        if not envelopes:
            return None
        env = envelopes[0]
        self.update_task_running(env.task_id, worker_id=worker_id)
        eff_registry = di_registry if di_registry is not None else self._di_registry
        eff_app_ctx = app_di_context if app_di_context is not None else self._app_di_context
        try:
            res = await self._queue_service.process_envelope(
                env,
                di_registry=eff_registry,
                app_di_context=eff_app_ctx,
            )
            self.update_task_success(env.task_id, result=res, worker_id=worker_id)
        except Exception as exc:
            self.update_task_failed(
                env.task_id,
                error=exc,
                traceback_str=traceback.format_exc(),
                worker_id=worker_id,
            )
            raise
        else:
            return res

    def close(self) -> None:
        """Release this backend's alias reference and evict unused dynamic alias buckets."""
        with _RESULTS_LOCK:
            if self._closed:
                return
            self._closed = True
            self._finalizer()

    def _ensure_open(self) -> None:
        """Raise ``RuntimeError`` when this backend has been closed."""
        if self._closed:
            msg = f"TaskBackend {self.alias!r} is closed."
            raise RuntimeError(msg)

    def _evict_aliases_locked(self, *, protected_alias: str) -> None:
        """Evict least-recently-used aliases until ``_SHARED_RESULTS`` stays within ``self._max_aliases``."""
        while len(_SHARED_RESULTS) > self._max_aliases:
            victim = _select_eviction_candidate(protected_alias)
            if victim is None:
                break
            _evict_alias_bucket_locked(victim)

    def _store_record(self, record: "_TaskRecord") -> None:
        """Insert or update ``record`` in the bounded LRU result map and persist externally if configured."""
        self._ensure_open()
        with _RESULTS_LOCK:
            self._ensure_open()
            results = _SHARED_RESULTS.get(self.alias)
            if results is None:
                results = OrderedDict()
                _SHARED_RESULTS[self.alias] = results
            else:
                _SHARED_RESULTS.move_to_end(self.alias)
            self._results = results
            results[record.id] = record
            results.move_to_end(record.id)
            while len(results) > self._max_results:
                results.popitem(last=False)
            self._evict_aliases_locked(protected_alias=self.alias)
        self._persist_record(record)

    def _persist_record(self, record: "_TaskRecord") -> None:
        """Persist ``record`` to an attached ``result_store`` or queue backend hook when supported."""
        targets = (self._result_store, self._queue_service.backend)
        for target in targets:
            if target is None:
                continue
            for method_name in ("store_result", "save_result", "set_result"):
                hook = getattr(target, method_name, None)
                if callable(hook) and not inspect.iscoroutinefunction(hook):
                    hook(record.id, record)
                    return

    def _load_persisted_record(self, result_id: str) -> "_TaskRecord | None":
        """Fetch a persisted task record from an attached ``result_store`` or queue backend hook."""
        targets = (self._result_store, self._queue_service.backend)
        for target in targets:
            if target is None:
                continue
            hook = getattr(target, "get_result", None)
            if callable(hook) and not inspect.iscoroutinefunction(hook):
                found = hook(result_id)
                if isinstance(found, _TaskRecord):
                    return found
        return None

    @staticmethod
    def _resolve_lane(queue_name: str) -> "TaskLane":
        """Map a Django queue name onto a Vertebra execution lane."""
        if queue_name == "cpu":
            return "cpu"
        if queue_name == "agent":
            return "agent"
        return "io"

    def _prepare_enqueue(
        self,
        task: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> "_PreparedEnqueue":
        """Validate ``task``, register it if needed, and resolve enqueue parameters."""
        _, tasks_base_mod, _ = _ensure_django_tasks()
        if hasattr(task, "validate_task") or hasattr(task, "func"):
            self.validate_task(task)

        if (
            isinstance(task, tasks_base_mod.Task)
            and len(args) == 2
            and isinstance(args[0], (tuple, list))
            and isinstance(args[1], dict)
            and not kwargs
        ):
            resolved_args = list(args[0])
            resolved_kwargs = dict(args[1])
        else:
            resolved_args = list(args)
            resolved_kwargs = dict(kwargs)

        now = datetime.now(UTC)

        task_name, func, queue_name, priority, run_after = self._resolve_task_metadata(task)
        sched_time = run_after.timestamp() if run_after else None
        lane = self._resolve_lane(queue_name)

        if func is not None and task_name not in self._queue_service.registered_tasks:
            self._queue_service.register(TaskDef(name=task_name, fn=func, lane=lane))

        return _PreparedEnqueue(
            task=task,
            task_name=task_name,
            args=resolved_args,
            kwargs=resolved_kwargs,
            queue_name=queue_name,
            priority=priority,
            lane=lane,
            scheduled_at=sched_time,
            enqueued_at=now,
        )

    def _finalize_enqueue(self, prepared: "_PreparedEnqueue", task_id: str) -> "TaskResult[Any, Any]":
        """Store a newly enqueued task record and return its Django ``TaskResult``."""
        tasks_mod, _, _ = _ensure_django_tasks()
        record = _TaskRecord(
            task=prepared.task,
            id=task_id,
            status=tasks_mod.TaskResultStatus.READY,
            enqueued_at=prepared.enqueued_at,
            args=prepared.args,
            kwargs=prepared.kwargs,
            queue_name=prepared.queue_name,
            priority=int(prepared.priority),
            backend=self.alias,
        )
        self._store_record(record)
        return self._build_result(record)

    def _lookup_record(self, task_id: str, *, touch: bool = False) -> "_TaskRecord | None":
        """Return the tracked or persisted ``_TaskRecord`` for ``task_id``, if present."""
        with _RESULTS_LOCK:
            results = _SHARED_RESULTS.get(self.alias)
            if results is None:
                record = None
            else:
                _SHARED_RESULTS.move_to_end(self.alias)
                self._results = results
                record = results.get(task_id)
                if record is not None and touch:
                    results.move_to_end(task_id)
                self._evict_aliases_locked(protected_alias=self.alias)
        if record is None:
            record = self._load_persisted_record(task_id)
        return record

    def _resolve_task_metadata(
        self,
        task: Any,
    ) -> "tuple[str, Callable[..., Any] | None, str, int, datetime | None]":
        if hasattr(task, "module_path"):
            return (
                task.module_path,
                getattr(task, "func", None),
                str(getattr(task, "queue_name", "default") or "default"),
                int(getattr(task, "priority", 0) or 0),
                getattr(task, "run_after", None),
            )
        if callable(task):
            for reg_name, reg_fn in self._registered_callables.items():
                if reg_fn is task:
                    return (reg_name, task, "default", 0, None)
            fallback_name = getattr(task, "__name__", str(task))
            return (fallback_name, task, "default", 0, None)
        task_name = str(task)
        func = self._registered_callables.get(task_name)
        return (task_name, func, "default", 0, None)

    def _build_result(self, record: "_TaskRecord") -> "TaskResult[Any, Any]":
        tasks_mod, _, _ = _ensure_django_tasks()
        result: TaskResult[Any, Any] = tasks_mod.TaskResult(
            task=record.task,
            id=record.id,
            status=record.status,
            enqueued_at=record.enqueued_at,
            started_at=record.started_at,
            finished_at=record.finished_at,
            last_attempted_at=record.last_attempted_at,
            args=record.args,
            kwargs=record.kwargs,
            backend=record.backend,
            errors=record.errors,
            worker_ids=record.worker_ids,
        )
        if record.status == tasks_mod.TaskResultStatus.SUCCESSFUL:
            object.__setattr__(result, "_return_value", record.return_value)
        return result


def clear_shared_results(alias: str | None = None) -> None:
    """Clear tracked shared task results for ``alias`` or for all aliases."""
    with _RESULTS_LOCK:
        if alias is None:
            for bucket in _SHARED_RESULTS.values():
                bucket.clear()
            _SHARED_RESULTS.clear()
            return
        _evict_alias_bucket_locked(alias)


_SHARED_RESULTS: "OrderedDict[str, OrderedDict[str, _TaskRecord]]" = OrderedDict()
_ALIAS_REFCOUNTS: dict[str, int] = {}
_RESULTS_LOCK = threading.RLock()


def _evict_alias_bucket_locked(alias: str) -> None:
    """Pop and clear the shared result bucket for ``alias`` under ``_RESULTS_LOCK``."""
    if alias in _SHARED_RESULTS:
        _SHARED_RESULTS.pop(alias).clear()


def _select_eviction_candidate(protected_alias: str) -> str | None:
    """Select the next alias key to evict from ``_SHARED_RESULTS`` under ``_RESULTS_LOCK``."""
    for alias in _SHARED_RESULTS:
        if alias != protected_alias and alias != "default" and _ALIAS_REFCOUNTS.get(alias, 0) <= 0:
            return alias
    if protected_alias != "default" and "default" in _SHARED_RESULTS and _ALIAS_REFCOUNTS.get("default", 0) <= 0:
        return "default"
    for alias in _SHARED_RESULTS:
        if alias != protected_alias and alias != "default":
            return alias
    for alias in _SHARED_RESULTS:
        if alias != protected_alias:
            return alias
    return None


def _release_alias(alias: str) -> None:
    """Decrement active backend refcount for ``alias`` and evict unused dynamic aliases."""
    with _RESULTS_LOCK:
        remaining = _ALIAS_REFCOUNTS.get(alias, 0) - 1
        if remaining > 0:
            _ALIAS_REFCOUNTS[alias] = remaining
            return
        _ALIAS_REFCOUNTS.pop(alias, None)
        if alias != "default":
            _evict_alias_bucket_locked(alias)


class _TaskRecord(msgspec.Struct, kw_only=True):
    task: Any
    id: str
    status: "TaskResultStatus"
    enqueued_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    last_attempted_at: datetime | None = None
    args: list[Any] = msgspec.field(default_factory=list)
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)
    queue_name: str = "default"
    priority: int = 0
    backend: str = "default"
    errors: "list[TaskError]" = msgspec.field(default_factory=list)
    worker_ids: list[str] = msgspec.field(default_factory=list)
    return_value: Any = None


class _PreparedEnqueue(msgspec.Struct, frozen=True):
    task: Any
    task_name: str
    args: list[Any]
    kwargs: dict[str, Any]
    queue_name: str
    priority: int
    lane: "TaskLane"
    scheduled_at: float | None
    enqueued_at: datetime


def __getattr__(name: str) -> Any:
    """Lazily resolve optional Django task base classes on demand."""
    if name == "BaseTaskBackend":
        return ensure_module("django.tasks.backends.base", package="django").BaseTaskBackend
    if name in {"TaskResult", "TaskResultStatus"}:
        return getattr(ensure_module("django.tasks", package="django"), name)
    if name in {"DjangoTask", "TaskError"}:
        attr = "Task" if name == "DjangoTask" else name
        return getattr(ensure_module("django.tasks.base", package="django"), attr)
    if name == "TaskResultDoesNotExist":
        return ensure_module("django.tasks.exceptions", package="django").TaskResultDoesNotExist
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def _ensure_django_tasks() -> tuple[Any, Any, Any]:
    """Import and return ``(django.tasks, django.tasks.base, django.tasks.exceptions)``."""
    return (
        ensure_module("django.tasks", package="django"),
        ensure_module("django.tasks.base", package="django"),
        ensure_module("django.tasks.exceptions", package="django"),
    )
