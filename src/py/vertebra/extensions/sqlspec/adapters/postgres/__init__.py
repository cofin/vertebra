"""PostgreSQL SQLSpec adapter package with PEP 562 lazy exports."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.postgres.config import (
        PostgresAsyncConfig,
        PostgresAsyncConnectionContext,
        PostgresAsyncSessionContext,
        PostgresConnectionParams,
        PostgresDriverFeatures,
        PostgresPoolParams,
        PostgresSyncConfig,
        PostgresSyncConnectionContext,
        PostgresSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.postgres.driver import (
        PostgresAsyncDataDictionary,
        PostgresAsyncDriver,
        PostgresSyncDataDictionary,
        PostgresSyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.postgres.events import (
        PostgresAsyncEventsBackend,
        PostgresEventQueueStore,
        PostgresSyncEventsBackend,
    )
    from vertebra.extensions.sqlspec.adapters.postgres.litestar import PostgresLitestarStore

__all__ = (
    "PostgresAsyncConfig",
    "PostgresAsyncConnectionContext",
    "PostgresAsyncDataDictionary",
    "PostgresAsyncDriver",
    "PostgresAsyncEventsBackend",
    "PostgresAsyncSessionContext",
    "PostgresConnectionParams",
    "PostgresDriverFeatures",
    "PostgresEventQueueStore",
    "PostgresLitestarStore",
    "PostgresPoolParams",
    "PostgresSyncConfig",
    "PostgresSyncConnectionContext",
    "PostgresSyncDataDictionary",
    "PostgresSyncDriver",
    "PostgresSyncEventsBackend",
    "PostgresSyncSessionContext",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        ".config": (
            "PostgresAsyncConfig",
            "PostgresAsyncConnectionContext",
            "PostgresAsyncSessionContext",
            "PostgresConnectionParams",
            "PostgresDriverFeatures",
            "PostgresPoolParams",
            "PostgresSyncConfig",
            "PostgresSyncConnectionContext",
            "PostgresSyncSessionContext",
        ),
        ".driver": (
            "PostgresAsyncDataDictionary",
            "PostgresAsyncDriver",
            "PostgresSyncDataDictionary",
            "PostgresSyncDriver",
        ),
        ".events": ("PostgresAsyncEventsBackend", "PostgresEventQueueStore", "PostgresSyncEventsBackend"),
        ".litestar": ("PostgresLitestarStore",),
    },
)
