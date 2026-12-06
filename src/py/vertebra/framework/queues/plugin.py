"""Application initialization plugin for Vertebra background task queues."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from vertebra.framework._plugins import InitPlugin
from vertebra.framework.di import Provider
from vertebra.framework.queues.base import QueueConfig, TaskDef
from vertebra.framework.queues.service import QueueService
from vertebra.server.lanes import QUEUE_SERVICE_STATE_KEY
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from vertebra.framework._app import Vertebra
    from vertebra.framework._config import AppConfig
    from vertebra.framework.di import DIRegistry
    from vertebra.framework.queues.base import QueueBackendSettings

__all__ = ("QueuePlugin",)


class QueuePlugin(InitPlugin):
    """Init plugin wiring a QueueService into application state, DI, task registration, and shutdown hooks.

    One plugin instance serves one application: the service runs tasks with that application's
    dependencies and is closed when it shuts down.
    """

    __slots__ = ("_bound_registry", "_dependency_key", "_service", "_state_key")

    def __init__(
        self,
        config: QueueConfig | QueueBackendSettings | None = None,
        *,
        queue_service: QueueService | None = None,
        tasks: Sequence[TaskDef | Any] = (),
        state_key: str = QUEUE_SERVICE_STATE_KEY,
        dependency_key: str = "queue_service",
    ) -> None:
        """Initialize the queue plugin with config, optional task definitions, or a pre-built QueueService."""
        if queue_service is not None:
            self._service = queue_service
        else:
            resolved_config: QueueConfig | QueueBackendSettings = config if config is not None else QueueConfig()
            self._service = QueueService(config=resolved_config)
        for item in tasks:
            if isinstance(item, TaskDef):
                self._service.register(item)
            else:
                task_meta = getattr(item, "__vertebra_task__", None)
                if isinstance(task_meta, TaskDef):
                    self._service.register(task_meta)
                else:
                    msg = f"QueuePlugin tasks must be TaskDef instances created via @task, got {item!r}"
                    raise TypeError(msg)
        self._state_key = state_key
        self._dependency_key = dependency_key
        self._bound_registry: DIRegistry | None = None

    @property
    def service(self) -> QueueService:
        """Return the managed QueueService instance."""
        return self._service

    def on_app_init(self, app_config: AppConfig) -> AppConfig:
        """Attach the queue service to app state, dependencies, DI runtime binding, and shutdown lifecycle."""
        service = self._service
        app_config.state[self._state_key] = service
        app_config.state["queue_plugin"] = self
        app_config.dependencies.setdefault(
            QueueService,
            Provider.value(service, key=QueueService, scope="app"),
        )
        app_config.dependencies.setdefault(
            self._dependency_key,
            Provider.value(service, key=self._dependency_key, scope="app"),
        )
        app_config.on_app_ready.append(self._bind_app_di)
        app_config.on_shutdown.append(service.close)
        return app_config

    def _bind_app_di(self, app: Vertebra) -> None:
        """Attach the application's frozen DIRegistry and app DIContext onto QueueService if unset.

        A service the caller bound to its own registry is left as it is.

        Raises:
            ImproperConfigurationError: If this plugin already bound its service to another application.
        """
        if self._service.di_registry is None:
            self._service.bind_di(app.dependency_registry, app.dependency_context)
            self._bound_registry = app.dependency_registry
        elif self._bound_registry is not None and self._bound_registry is not app.dependency_registry:
            msg = "QueuePlugin instance is already bound to another application; create one plugin per application"
            raise ImproperConfigurationError(msg)
