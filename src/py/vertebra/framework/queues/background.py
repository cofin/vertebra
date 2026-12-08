"""Deferred background task wrappers and response envelopes for HTTP handlers."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

import msgspec

from vertebra.framework.queues.base import TaskDef, TaskEnvelope
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from vertebra.framework.queues.service import QueueService

__all__ = (
    "BackgroundResponse",
    "QueuedBackgroundTask",
)


class QueuedBackgroundTask:
    """Callable wrapper that enqueues a registered task onto a ``QueueService`` after a response."""

    __slots__ = ("_args", "_enqueue_options", "_kwargs", "_service", "_task")

    def __init__(
        self,
        task: Any,
        *args: Any,
        service: QueueService | None = None,
        enqueue_options: Mapping[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        """Bind a task target, payload arguments, optional service, and enqueue overrides."""
        self._task = task
        self._args = args
        self._kwargs = dict(kwargs)
        self._service = service
        self._enqueue_options = dict(enqueue_options or {})

    @property
    def task(self) -> Any:
        """Underlying ``Task``, ``TaskDef``, or task name string."""
        return self._task

    @property
    def task_name(self) -> str:
        """Resolved registered task name."""
        if isinstance(self._task, str):
            return self._task
        if isinstance(self._task, TaskDef):
            return self._task.name
        task_meta = getattr(self._task, "__vertebra_task__", None)
        if isinstance(task_meta, TaskDef):
            return task_meta.name
        name = getattr(self._task, "name", None)
        if isinstance(name, str) and name:
            return name
        msg = f"Cannot resolve task name from {self._task!r}"
        raise TypeError(msg)

    @property
    def args(self) -> tuple[Any, ...]:
        """Positional arguments forwarded when enqueueing."""
        return self._args

    @property
    def kwargs(self) -> dict[str, Any]:
        """Keyword arguments forwarded when enqueueing."""
        return dict(self._kwargs)

    @property
    def service(self) -> QueueService | None:
        """Explicitly bound ``QueueService``, if any."""
        return self._service

    @property
    def enqueue_options(self) -> dict[str, Any]:
        """Copy of explicit enqueue metadata overrides."""
        return dict(self._enqueue_options)

    async def __call__(self) -> TaskEnvelope:
        """Enqueue the deferred task asynchronously and return the resulting ``TaskEnvelope``."""
        svc = self._resolve_service()
        self._ensure_registered(svc)
        return await svc.enqueue(
            self.task_name,
            *self._args,
            **self._enqueue_options,
            **self._kwargs,
        )

    def run_sync(self) -> TaskEnvelope:
        """Enqueue the deferred task synchronously and return the resulting ``TaskEnvelope``."""
        svc = self._resolve_service()
        self._ensure_registered(svc)
        return svc.enqueue_sync(
            self.task_name,
            *self._args,
            **self._enqueue_options,
            **self._kwargs,
        )

    def _resolve_service(self) -> QueueService:
        if self._service is not None:
            return self._service
        bound = getattr(self._task, "bound_service", None)
        if bound is not None:
            return cast("QueueService", bound)
        task_mod = ensure_module("vertebra.framework.queues.task")
        default_svc: QueueService | None = task_mod.get_default_queue_service()
        if default_svc is not None:
            return default_svc
        msg = (
            f"No QueueService available to enqueue deferred task {self.task_name!r}; "
            "pass service=... or bind a default QueueService via QueuePlugin / set_default_queue_service()"
        )
        raise RuntimeError(msg)

    def _ensure_registered(self, service: QueueService) -> None:
        name = self.task_name
        if name in service.registered_tasks:
            return
        if isinstance(self._task, TaskDef):
            service.register(self._task)
            return
        task_meta = getattr(self._task, "__vertebra_task__", None)
        if isinstance(task_meta, TaskDef):
            service.register(task_meta)


class BackgroundResponse(msgspec.Struct, frozen=True, kw_only=True):
    """Response container pairing HTTP response content with one or more deferred background tasks."""

    content: Any
    background: QueuedBackgroundTask | Sequence[QueuedBackgroundTask | Callable[[], Any]] | Callable[[], Any]
    status_code: int | None = None
    headers: dict[str, str] | None = None

    def iter_tasks(self) -> tuple[QueuedBackgroundTask | Callable[[], Any], ...]:
        """Normalize the ``background`` field into a tuple of executable background tasks."""
        bg = self.background
        if isinstance(bg, Sequence):
            return tuple(bg)
        return (bg,)
