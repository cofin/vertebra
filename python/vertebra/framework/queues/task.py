"""Public re-export module for task definitions, schedules, and registry helpers."""

import sys
import types
from typing import TYPE_CHECKING, Any

from vertebra.framework.queues.tasks import (
    ScheduleConfig,
    Task,
    TaskResult,
    clear_task_registry,
    discover_tasks,
    get_default_queue_service,
    get_scheduled_tasks,
    get_task_registry,
    load_task_modules,
    reset_default_queue_service,
    set_default_queue_service,
    task,
)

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


class _CallableTaskModule(types.ModuleType):
    """Module proxy keeping ``vertebra.framework.queues.task`` callable when imported as a submodule."""

    __wrapped__ = staticmethod(task)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Forward decorator calls to ``vertebra.framework.queues.tasks.task``."""
        return task(*args, **kwargs)


if not TYPE_CHECKING:
    sys.modules[__name__].__class__ = _CallableTaskModule
