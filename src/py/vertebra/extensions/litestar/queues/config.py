"""Configuration helpers for Vertebra queue backends."""

import contextlib
import inspect
from typing import TYPE_CHECKING, Any

from vertebra.extensions.litestar.channels import ChannelsBackend
from vertebra.extensions.litestar.queues.backend import StoreQueueBackendConfig
from vertebra.extensions.litestar.queues.shm_backend import SharedQueueBackendConfig
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import timedelta

    from vertebra.db.driver.capabilities import AsyncNotificationSource, AsyncQueueStore

try:
    from litestar_queues.config import QueueConfig, WorkerConfig
    from litestar_queues.events import (
        EventDeliveryConfig,
        EventHistoryConfig,
        EventStreamConfig,
        QueueEventsConfig,
    )
except ImportError as exc:
    raise MissingDependencyError(
        "litestar-queues",
        install_package="litestar-queues",
    ) from exc


def create_sqlspec_queue_config(
    sqlspec_config: Any = None,
    *,
    sqlspec: Any = None,
    channels_backend: Any = None,
    queue_table_name: str = "queue_task",
    event_history_table_name: str = "queue_task_event_history",
    task_reservation_table_name: str = "queue_task_reservation",
    maintenance_table_name: str = "queue_maintenance",
    maintenance_coordination: str = "table",
    native_uuid_id: bool = False,
    worker_wakeups: Any = None,
    manage_schema: bool = False,
    migration_mode: str = "reconcile",
    terminal_ttl: float | None = None,
    heartbeat_pool_config: Any = None,
    event_history_extra_columns: tuple[Any, ...] = (),
    column_map: "Mapping[str, str] | None" = None,
    native_json_columns: "Iterable[str] | None" = None,
    queue_store_class: Any = None,
    events_store_class: Any = None,
    worker: WorkerConfig | None = None,
    delivery: EventDeliveryConfig | None = None,
    stream: EventStreamConfig | None = None,
    history: EventHistoryConfig | None = None,
    execution_backend: Any = "local",
    execution_backends: "Sequence[Any] | Mapping[str, Any] | None" = None,
    **kwargs: Any,
) -> QueueConfig:
    """Create a QueueConfig backed by SQLSpec persistence and ChannelsBackend events."""
    ensure_module(
        "litestar_queues",
        package="litestar-queues",
    )
    sqlspec_backend_mod = ensure_module(
        "litestar_queues.backends.sqlspec",
        package="litestar-queues",
    )
    events_mod = ensure_module(
        "litestar_queues.events",
        package="litestar-queues",
    )

    resolved_channels = channels_backend if channels_backend is not None else ChannelsBackend()
    resolved_delivery = (
        delivery
        if delivery is not None
        else events_mod.EventDeliveryConfig(publish_task_channel=True, publish_global_lifecycle=True)
    )

    events_config = events_mod.QueueEventsConfig(
        channels=resolved_channels,
        delivery=resolved_delivery,
        stream=stream,
        history=history,
    )

    if sqlspec_config is not None:
        if queue_store_class is not None:
            with contextlib.suppress(AttributeError, TypeError):
                sqlspec_config.queue_store_class = queue_store_class
        if events_store_class is not None:
            with contextlib.suppress(AttributeError, TypeError):
                sqlspec_config.events_store_class = events_store_class

    backend_kwargs: dict[str, Any] = {
        "sqlspec_config": sqlspec_config,
        "queue_table_name": queue_table_name,
        "event_history_table_name": event_history_table_name,
        "task_reservation_table_name": task_reservation_table_name,
        "maintenance_table_name": maintenance_table_name,
        "maintenance_coordination": maintenance_coordination,
        "worker_wakeups": worker_wakeups,
        "manage_schema": manage_schema,
        "migration_mode": migration_mode,
        "event_history_extra_columns": event_history_extra_columns,
    }
    config_params = inspect.signature(sqlspec_backend_mod.SQLSpecBackendConfig).parameters
    if "native_uuid_id" in config_params:
        backend_kwargs["native_uuid_id"] = native_uuid_id
    elif native_uuid_id:
        msg = "Installed litestar-queues SQLSpecBackendConfig does not support native_uuid_id"
        raise TypeError(msg)
    if sqlspec is not None:
        backend_kwargs["sqlspec"] = sqlspec
    if terminal_ttl is not None:
        backend_kwargs["terminal_ttl"] = terminal_ttl
    if heartbeat_pool_config is not None:
        backend_kwargs["heartbeat_pool_config"] = heartbeat_pool_config
    if column_map is not None:
        backend_kwargs["column_map"] = dict(column_map)
    if native_json_columns is not None:
        if isinstance(native_json_columns, (str, bytes, bytearray)):
            msg = "native_json_columns must be an iterable of column names, not a bare string or bytes"
            raise TypeError(msg)
        backend_kwargs["native_json_columns"] = frozenset(native_json_columns)

    backend_config = sqlspec_backend_mod.SQLSpecBackendConfig(**backend_kwargs)

    resolved_worker = worker if worker is not None else WorkerConfig()
    queue_kwargs: dict[str, Any] = dict(kwargs)
    if execution_backends is not None:
        queue_kwargs["execution_backends"] = execution_backends

    return QueueConfig(
        queue_backend=backend_config,
        execution_backend=execution_backend,
        worker=resolved_worker,
        events=events_config,
        **queue_kwargs,
    )


def create_shm_queue_config(
    *,
    min_wakeup_timeout: float = 0.005,
    max_wakeup_timeout: float = 30.0,
    worker: WorkerConfig | None = None,
    events: QueueEventsConfig | None = None,
    task_dependency_provider: Any = None,
    **kwargs: Any,
) -> QueueConfig:
    """Create a QueueConfig using Vertebra SharedQueueBackend and SharedExecutionBackend."""
    ensure_module(
        "litestar_queues",
        package="litestar-queues",
    )

    backend_config = SharedQueueBackendConfig(
        min_wakeup_timeout=min_wakeup_timeout,
        max_wakeup_timeout=max_wakeup_timeout,
    )
    resolved_worker = worker if worker is not None else WorkerConfig()

    return QueueConfig(
        queue_backend=backend_config,
        execution_backend="vertebra.extensions.litestar.queues.backend.SharedExecutionBackend",
        worker=resolved_worker,
        events=events,
        task_dependency_provider=task_dependency_provider,
        **kwargs,
    )


def create_store_queue_config(
    store: "AsyncQueueStore",
    *,
    notification_source: "AsyncNotificationSource | None" = None,
    terminal_ttl: "timedelta | None" = None,
    worker: WorkerConfig | None = None,
    events: QueueEventsConfig | None = None,
    task_dependency_provider: Any = None,
    **kwargs: Any,
) -> QueueConfig:
    """Create a QueueConfig backed by StoreQueueBackendConfig."""
    ensure_module(
        "litestar_queues",
        package="litestar-queues",
    )

    backend_config = StoreQueueBackendConfig(
        store=store,
        notification_source=notification_source,
        terminal_ttl=terminal_ttl,
    )
    resolved_worker = worker if worker is not None else WorkerConfig()

    return QueueConfig(
        queue_backend=backend_config,
        worker=resolved_worker,
        events=events,
        task_dependency_provider=task_dependency_provider,
        **kwargs,
    )
