"""Application initialization plugin for Vertebra background task queues."""

from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal

import msgspec

from vertebra.di import Provider
from vertebra.framework.plugins import InitPlugin
from vertebra.framework.queues.base import (
    QUEUE_SERVICE_STATE_KEY,
    MaintenanceSweepResult,
    QueueConfig,
    TaskDef,
)
from vertebra.framework.queues.service import QueueService
from vertebra.framework.queues.tasks import (
    get_task_registry,
    load_task_modules,
    reset_default_queue_service,
    set_default_queue_service,
)
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    import contextvars

    from vertebra.di import DIRegistry
    from vertebra.framework.app import Vertebra
    from vertebra.framework.config import AppConfig
    from vertebra.framework.queues.base import QueueBackendSettings

__all__ = ("QueuePlugin",)

type WorkerPlacement = Literal["external", "colocated", "embedded"]


class QueuePlugin(InitPlugin):
    """Init plugin wiring a QueueService into application state, DI, task discovery, and lifecycle hooks.

    One plugin instance serves one application: the service runs tasks with that application's
    dependencies and is closed when it shuts down.
    """

    __slots__ = (
        "_attached",
        "_auto_register_tasks",
        "_bound_registry",
        "_default_service_token",
        "_dependency_key",
        "_on_maintenance_complete",
        "_purge_interval_seconds",
        "_run_app_lifespan",
        "_running_service",
        "_service",
        "_state_key",
        "_task_modules",
        "_terminal_retention_seconds",
        "_worker_placement",
    )

    def __init__(
        self,
        config: "QueueConfig | QueueBackendSettings | None" = None,
        *,
        queue_service: QueueService | None = None,
        tasks: Sequence[TaskDef | Any] = (),
        task_modules: Sequence[str] = (),
        auto_register_tasks: bool = True,
        worker_placement: WorkerPlacement = "external",
        terminal_retention_seconds: float | None = None,
        purge_interval_seconds: float | None = None,
        on_maintenance_complete: Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None = None,
        run_app_lifespan: bool = True,
        state_key: str = QUEUE_SERVICE_STATE_KEY,
        dependency_key: str = "queue_service",
    ) -> None:
        """Initialize the queue plugin with config, task discovery, retention, and lifespan options."""
        if queue_service is not None:
            self._service = queue_service
        else:
            resolved_config: QueueConfig | QueueBackendSettings = config if config is not None else QueueConfig()
            if on_maintenance_complete is not None and resolved_config.on_maintenance_complete is None:
                resolved_config = msgspec.structs.replace(
                    resolved_config,
                    on_maintenance_complete=on_maintenance_complete,
                )
            self._service = QueueService(config=resolved_config)

        self._task_modules: tuple[str, ...] = tuple(task_modules)
        self._auto_register_tasks = auto_register_tasks
        self._worker_placement: WorkerPlacement = worker_placement
        self._terminal_retention_seconds = terminal_retention_seconds
        self._purge_interval_seconds = purge_interval_seconds
        self._on_maintenance_complete = (
            on_maintenance_complete
            if on_maintenance_complete is not None
            else getattr(self._service.config, "on_maintenance_complete", None)
        )
        self._run_app_lifespan = run_app_lifespan
        self._state_key = state_key
        self._dependency_key = dependency_key
        self._attached = False
        self._bound_registry: DIRegistry | None = None
        self._running_service: QueueService | None = None
        self._default_service_token: contextvars.Token[QueueService | None] | None = None

        if self._task_modules:
            for loaded in load_task_modules(self._task_modules):
                self._service.register(loaded)

        for item in tasks:
            if isinstance(item, TaskDef):
                self._service.register(item)
            else:
                task_meta = getattr(item, "__vertebra_task__", None)
                if isinstance(task_meta, TaskDef):
                    self._service.register(task_meta)
                else:
                    msg = f"QueuePlugin tasks must be TaskDef or Task instances created via @task, got {item!r}"
                    raise TypeError(msg)

        if self._auto_register_tasks:
            self._sync_global_registry()

    @property
    def service(self) -> QueueService:
        """Managed QueueService instance."""
        return self._service

    @property
    def task_modules(self) -> tuple[str, ...]:
        """Configured dotted module paths imported for task discovery."""
        return self._task_modules

    @property
    def auto_register_tasks(self) -> bool:
        """Whether tasks from the global ``@task`` registry are auto-registered onto the service."""
        return self._auto_register_tasks

    @property
    def worker_placement(self) -> WorkerPlacement:
        """Configured worker deployment mode."""
        return self._worker_placement

    @property
    def terminal_retention_seconds(self) -> float | None:
        """Optional retention age in seconds before terminal task records are purged."""
        return self._terminal_retention_seconds

    @property
    def purge_interval_seconds(self) -> float | None:
        """Optional interval in seconds between periodic terminal purge sweeps."""
        return self._purge_interval_seconds

    @property
    def on_maintenance_complete(self) -> Callable[[MaintenanceSweepResult], Awaitable[None] | None] | None:
        """Optional callback invoked after periodic stale-reap or terminal-purge sweeps."""
        return self._on_maintenance_complete

    @property
    def run_app_lifespan(self) -> bool:
        """Whether ``vtb run --worker-only`` and ``vtb run --oneshot-job`` enter native application startup/shutdown hooks."""
        return self._run_app_lifespan

    def get_running_service(self) -> QueueService:
        """Return the active running ``QueueService`` instance bound to this plugin."""
        return self._running_service if self._running_service is not None else self._service

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Attach the queue service to app state, dependencies, DI runtime binding, and lifecycle hooks.

        Raises:
            ImproperConfigurationError: If this plugin instance is already attached to another application.
        """
        if self._attached and app_config.state.get("queue_plugin") is not self:
            msg = "QueuePlugin instance is already bound to another application; create one plugin per application"
            raise ImproperConfigurationError(msg)
        if self._auto_register_tasks:
            self._sync_global_registry()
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
        if self._bind_app_di not in app_config.on_app_ready:
            app_config.on_app_ready.append(self._bind_app_di)
        if self._on_startup not in app_config.on_startup:
            app_config.on_startup.append(self._on_startup)
        if self._on_shutdown not in app_config.on_shutdown:
            app_config.on_shutdown.append(self._on_shutdown)
        self._attached = True
        return app_config

    def _sync_global_registry(self) -> None:
        existing = self._service.registered_tasks
        for name, registered_task in get_task_registry().items():
            if name not in existing:
                self._service.register(registered_task)

    def _bind_app_di(self, app: "Vertebra") -> None:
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

    async def _on_startup(self) -> None:
        if self._auto_register_tasks:
            self._sync_global_registry()
        self._running_service = self._service
        self._default_service_token = set_default_queue_service(self._service, process_default=True)

    async def _on_shutdown(self) -> None:
        token = self._default_service_token
        self._default_service_token = None
        if token is not None:
            try:
                reset_default_queue_service(token, clear_process_default=True)
            except ValueError:
                set_default_queue_service(None, process_default=True)
        self._running_service = None
        await self._service.close()
