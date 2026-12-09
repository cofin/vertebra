"""Vertebra litestar-queues integration package."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.litestar.queues.backend import (
        DITaskDependencyProvider,
        SharedExecutionBackend,
        SharedQueueBackend,
        SharedQueueBackendConfig,
        StoreQueueBackend,
        StoreQueueBackendConfig,
    )
    from vertebra.extensions.litestar.queues.config import (
        create_shm_queue_config,
        create_sqlspec_queue_config,
        create_store_queue_config,
    )

__all__ = (
    "DITaskDependencyProvider",
    "SharedExecutionBackend",
    "SharedQueueBackend",
    "SharedQueueBackendConfig",
    "StoreQueueBackend",
    "StoreQueueBackendConfig",
    "create_shm_queue_config",
    "create_sqlspec_queue_config",
    "create_store_queue_config",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "DITaskDependencyProvider": (
        "vertebra.extensions.litestar.queues.backend",
        "DITaskDependencyProvider",
    ),
    "SharedExecutionBackend": ("vertebra.extensions.litestar.queues.backend", "SharedExecutionBackend"),
    "SharedQueueBackend": ("vertebra.extensions.litestar.queues.backend", "SharedQueueBackend"),
    "SharedQueueBackendConfig": ("vertebra.extensions.litestar.queues.backend", "SharedQueueBackendConfig"),
    "StoreQueueBackend": ("vertebra.extensions.litestar.queues.backend", "StoreQueueBackend"),
    "StoreQueueBackendConfig": ("vertebra.extensions.litestar.queues.backend", "StoreQueueBackendConfig"),
    "create_shm_queue_config": ("vertebra.extensions.litestar.queues.config", "create_shm_queue_config"),
    "create_sqlspec_queue_config": ("vertebra.extensions.litestar.queues.config", "create_sqlspec_queue_config"),
    "create_store_queue_config": ("vertebra.extensions.litestar.queues.config", "create_store_queue_config"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
