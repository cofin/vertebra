"""Django 6.0+ django.tasks compatible TaskBackend."""

from __future__ import annotations

import asyncio
import concurrent.futures
import inspect
import threading
import traceback
from collections import OrderedDict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.framework.queues import QueueConfig, QueueService, TaskDef
from vertebra.utils.module_loader import ensure_module, import_optional

_tasks_backend_mod = import_optional("django.tasks.backends.base")

if TYPE_CHECKING:
    from collections.abc import Callable

    from django.tasks import TaskResult, TaskResultStatus
    from django.tasks.backends.base import BaseTaskBackend as _BaseTaskBackend
    from django.tasks.base import TaskError

    from vertebra.framework.di import DIContext, DIRegistry
    from vertebra.framework.queues.base import TaskLane
else:
    _BaseTaskBackend = _tasks_backend_mod.BaseTaskBackend if _tasks_backend_mod is not None else object

__all__ = ("DEFAULT_MAX_RESULTS", "TaskBackend")

DEFAULT_MAX_RESULTS: int = 10_000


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


def _accepts_kwarg(fn: Callable[..., Any], name: str) -> bool:
    """Return True when ``fn`` explicitly declares a parameter named ``name``."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return name in sig.parameters


_SHARED_RESULTS: dict[str, OrderedDict[str, _TaskRecord]] = {}
_RESULTS_LOCK = threading.Lock()


class _TaskRecord(msgspec.Struct, kw_only=True):
    task: Any
    id: str
    status: TaskResultStatus
    enqueued_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    last_attempted_at: datetime | None = None
    args: list[Any] = msgspec.field(default_factory=list)
    kwargs: dict[str, Any] = msgspec.field(default_factory=dict)
    queue_name: str = "default"
    priority: int = 0
    backend: str = "default"
    errors: list[TaskError] = msgspec.field(default_factory=list)
    worker_ids: list[str] = msgspec.field(default_factory=list)
    return_value: Any = None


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
        self._enqueue_sync_accepts_priority = _accepts_kwarg(self._queue_service.enqueue_sync, "priority")
        self._enqueue_async_accepts_priority = _accepts_kwarg(self._queue_service.enqueue, "priority")
        self._registered_callables: dict[str, Callable[..., Any]] = {}
        with _RESULTS_LOCK:
            if alias not in _SHARED_RESULTS:
                _SHARED_RESULTS[alias] = OrderedDict()
            self._results: OrderedDict[str, _TaskRecord] = _SHARED_RESULTS[alias]

    @property
    def queue_service(self) -> QueueService:
        """Return the underlying QueueService."""
        return self._queue_service

    @property
    def di_registry(self) -> DIRegistry | None:
        """Return the bound DI registry if configured."""
        return self._di_registry

    @property
    def app_di_context(self) -> DIContext | None:
        """Return the bound application DI context if configured."""
        return self._app_di_context

    @property
    def max_results(self) -> int:
        """Return the maximum number of in-memory task result records retained per alias."""
        return self._max_results

    def task(self, name: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator to register a callable for testing or manual dispatch."""

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            self._registered_callables[name] = fn
            self._queue_service.register(TaskDef(name=name, fn=fn, lane="io"))
            return fn

        return decorator

    def _store_record(self, record: _TaskRecord) -> None:
        """Insert or update ``record`` in the bounded LRU result map and persist externally if configured."""
        with _RESULTS_LOCK:
            self._results[record.id] = record
            self._results.move_to_end(record.id)
            while len(self._results) > self._max_results:
                self._results.popitem(last=False)
        self._persist_record(record)

    def _persist_record(self, record: _TaskRecord) -> None:
        """Persist ``record`` to an attached ``result_store`` or queue backend hook when supported."""
        targets = (self._result_store, getattr(self._queue_service, "backend", None))
        for target in targets:
            if target is None:
                continue
            for method_name in ("store_result", "save_result", "set_result"):
                hook = getattr(target, method_name, None)
                if callable(hook) and not inspect.iscoroutinefunction(hook):
                    hook(record.id, record)
                    return

    def _load_persisted_record(self, result_id: str) -> _TaskRecord | None:
        """Fetch a persisted task record from an attached ``result_store`` or queue backend hook."""
        targets = (self._result_store, getattr(self._queue_service, "backend", None))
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
    def _resolve_lane(queue_name: str) -> TaskLane:
        """Map a Django queue name onto a Vertebra execution lane."""
        if queue_name in ("cpu", "io", "agent"):
            return cast("TaskLane", queue_name)
        return "io"

    def enqueue(
        self,
        task: Any,
        *args: Any,
        **kwargs: Any,
    ) -> TaskResult[Any, Any]:
        """Queue up a task to be executed synchronously."""
        tasks_mod, tasks_base_mod, _ = _ensure_django_tasks()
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

        enqueue_opts: dict[str, Any] = {"lane": lane, "scheduled_at": sched_time}
        if self._enqueue_sync_accepts_priority:
            enqueue_opts["priority"] = priority
        envelope = self._queue_service.enqueue_sync(
            task_name,
            *resolved_args,
            **enqueue_opts,
            **resolved_kwargs,
        )
        task_id = envelope.task_id

        record = _TaskRecord(
            task=task,
            id=task_id,
            status=tasks_mod.TaskResultStatus.READY,
            enqueued_at=now,
            args=resolved_args,
            kwargs=resolved_kwargs,
            queue_name=queue_name,
            priority=int(priority),
            backend=self.alias,
        )
        self._store_record(record)
        return self._build_result(record)

    async def aenqueue(
        self,
        task: Any,
        *args: Any,
        **kwargs: Any,
    ) -> TaskResult[Any, Any]:
        """Queue up a task to be executed asynchronously."""
        tasks_mod, tasks_base_mod, _ = _ensure_django_tasks()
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

        enqueue_opts: dict[str, Any] = {"lane": lane, "scheduled_at": sched_time}
        if self._enqueue_async_accepts_priority:
            enqueue_opts["priority"] = priority
        envelope = await self._queue_service.enqueue(
            task_name,
            *resolved_args,
            **enqueue_opts,
            **resolved_kwargs,
        )
        task_id = envelope.task_id

        record = _TaskRecord(
            task=task,
            id=task_id,
            status=tasks_mod.TaskResultStatus.READY,
            enqueued_at=now,
            args=resolved_args,
            kwargs=resolved_kwargs,
            queue_name=queue_name,
            priority=int(priority),
            backend=self.alias,
        )
        self._store_record(record)
        return self._build_result(record)

    def get_result(self, result_id: str) -> TaskResult[Any, Any]:
        """Retrieve a task result by id."""
        _, _, tasks_exc_mod = _ensure_django_tasks()
        with _RESULTS_LOCK:
            record = self._results.get(result_id)
            if record is not None:
                self._results.move_to_end(result_id)
        if record is None:
            record = self._load_persisted_record(result_id)
        if record is None:
            msg = f"Task result {result_id!r} does not exist."
            raise tasks_exc_mod.TaskResultDoesNotExist(msg)
        return self._build_result(record)

    def get_task_queue_name(self, task_id: str) -> str | None:
        """Return the Django ``queue_name`` recorded for ``task_id``, if tracked."""
        with _RESULTS_LOCK:
            record = self._results.get(task_id)
        if record is None:
            record = self._load_persisted_record(task_id)
        return record.queue_name if record is not None else None

    def get_task_priority(self, task_id: str) -> int | None:
        """Return the Django task ``priority`` recorded for ``task_id``, if tracked."""
        with _RESULTS_LOCK:
            record = self._results.get(task_id)
        if record is None:
            record = self._load_persisted_record(task_id)
        return record.priority if record is not None else None

    async def aget_result(self, result_id: str) -> TaskResult[Any, Any]:
        """Retrieve a task result by id asynchronously."""
        return self.get_result(result_id)

    def update_task_running(self, task_id: str, *, worker_id: str = "worker") -> None:
        """Mark task as running with tracking metadata."""
        tasks_mod, _, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            record = self._results.get(task_id)
            if record is not None:
                record.status = tasks_mod.TaskResultStatus.RUNNING
                now = datetime.now(UTC)
                record.started_at = record.started_at or now
                record.last_attempted_at = now
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                self._results.move_to_end(task_id)
                updated = record
        if updated is not None:
            self._persist_record(updated)

    def update_task_success(self, task_id: str, *, result: Any, worker_id: str = "worker") -> None:
        """Mark task as successfully finished with return value."""
        tasks_mod, _, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            record = self._results.get(task_id)
            if record is not None:
                record.status = tasks_mod.TaskResultStatus.SUCCESSFUL
                now = datetime.now(UTC)
                record.finished_at = now
                record.last_attempted_at = now
                record.return_value = result
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                self._results.move_to_end(task_id)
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
        tasks_mod, tasks_base_mod, _ = _ensure_django_tasks()
        updated: _TaskRecord | None = None
        with _RESULTS_LOCK:
            record = self._results.get(task_id)
            if record is not None:
                record.status = tasks_mod.TaskResultStatus.FAILED
                now = datetime.now(UTC)
                record.finished_at = now
                record.last_attempted_at = now
                exc_path = f"{type(error).__module__}.{type(error).__qualname__}"
                record.errors.append(tasks_base_mod.TaskError(exception_class_path=exc_path, traceback=traceback_str))
                if worker_id not in record.worker_ids:
                    record.worker_ids.append(worker_id)
                self._results.move_to_end(task_id)
                updated = record
        if updated is not None:
            self._persist_record(updated)

    def run_next(
        self,
        *,
        worker_id: str = "worker",
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Synchronously execute the next queued task and record its result."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(
                self.arun_next(
                    worker_id=worker_id,
                    di_registry=di_registry,
                    app_di_context=app_di_context,
                )
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(
                asyncio.run,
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
        di_registry: DIRegistry | None = None,
        app_di_context: DIContext | None = None,
    ) -> Any:
        """Asynchronously execute the next queued task and record its result."""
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
            return res
        except Exception as exc:
            self.update_task_failed(
                env.task_id,
                error=exc,
                traceback_str=traceback.format_exc(),
                worker_id=worker_id,
            )
            raise

    def _resolve_task_metadata(
        self,
        task: Any,
    ) -> tuple[str, Callable[..., Any] | None, str, int, datetime | None]:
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

    def _build_result(self, record: _TaskRecord) -> TaskResult[Any, Any]:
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
