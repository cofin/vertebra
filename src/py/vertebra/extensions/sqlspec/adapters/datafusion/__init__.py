"""Apache DataFusion SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING, Final

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.datafusion._typing import (
        DataFusionAsyncConnectionContext,
        DataFusionAsyncSessionContext,
        DataFusionConnectionParams,
        DataFusionDriverFeatures,
        DataFusionPoolParams,
        DataFusionSyncConnectionContext,
        DataFusionSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.datafusion.adk import (
        DataFusionADKConfig,
        DataFusionAsyncADKArtifactStore,
        DataFusionAsyncADKMemoryStore,
        DataFusionAsyncADKStore,
        DataFusionSyncADKArtifactStore,
        DataFusionSyncADKMemoryStore,
        DataFusionSyncADKStore,
    )
    from vertebra.extensions.sqlspec.adapters.datafusion.config import DataFusionAsyncConfig, DataFusionSyncConfig
    from vertebra.extensions.sqlspec.adapters.datafusion.core import (
        build_connection_config,
        build_statement_config,
        coerce_table_registrations,
        default_statement_config,
        driver_profile,
        map_datafusion_exception,
    )
    from vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary import (
        DataFusionAsyncDataDictionary,
        DataFusionSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.datafusion.driver import DataFusionAsyncDriver, DataFusionSyncDriver
    from vertebra.extensions.sqlspec.adapters.datafusion.events import DataFusionEventQueueStore
    from vertebra.extensions.sqlspec.adapters.datafusion.litestar import DataFusionLitestarStore

__all__ = (
    "DataFusionADKConfig",
    "DataFusionAsyncADKArtifactStore",
    "DataFusionAsyncADKMemoryStore",
    "DataFusionAsyncADKStore",
    "DataFusionAsyncConfig",
    "DataFusionAsyncConnectionContext",
    "DataFusionAsyncDataDictionary",
    "DataFusionAsyncDriver",
    "DataFusionAsyncSessionContext",
    "DataFusionConnectionParams",
    "DataFusionDriverFeatures",
    "DataFusionEventQueueStore",
    "DataFusionLitestarStore",
    "DataFusionPoolParams",
    "DataFusionSyncADKArtifactStore",
    "DataFusionSyncADKMemoryStore",
    "DataFusionSyncADKStore",
    "DataFusionSyncConfig",
    "DataFusionSyncConnectionContext",
    "DataFusionSyncDataDictionary",
    "DataFusionSyncDriver",
    "DataFusionSyncSessionContext",
    "build_connection_config",
    "build_statement_config",
    "coerce_table_registrations",
    "default_statement_config",
    "driver_profile",
    "map_datafusion_exception",
)

_EXPORT_MAP: Final[dict[str, tuple[str, str]]] = {
    "DataFusionADKConfig": ("vertebra.extensions.sqlspec.adapters.datafusion.adk", "DataFusionADKConfig"),
    "DataFusionAsyncADKArtifactStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionAsyncADKArtifactStore",
    ),
    "DataFusionAsyncADKMemoryStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionAsyncADKMemoryStore",
    ),
    "DataFusionAsyncADKStore": ("vertebra.extensions.sqlspec.adapters.datafusion.adk", "DataFusionAsyncADKStore"),
    "DataFusionAsyncConfig": ("vertebra.extensions.sqlspec.adapters.datafusion.config", "DataFusionAsyncConfig"),
    "DataFusionAsyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionAsyncConnectionContext",
    ),
    "DataFusionAsyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary",
        "DataFusionAsyncDataDictionary",
    ),
    "DataFusionAsyncDriver": ("vertebra.extensions.sqlspec.adapters.datafusion.driver", "DataFusionAsyncDriver"),
    "DataFusionAsyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionAsyncSessionContext",
    ),
    "DataFusionConnectionParams": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionConnectionParams",
    ),
    "DataFusionDriverFeatures": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionDriverFeatures",
    ),
    "DataFusionEventQueueStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.events",
        "DataFusionEventQueueStore",
    ),
    "DataFusionLitestarStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.litestar",
        "DataFusionLitestarStore",
    ),
    "DataFusionPoolParams": ("vertebra.extensions.sqlspec.adapters.datafusion._typing", "DataFusionPoolParams"),
    "DataFusionSyncADKArtifactStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionSyncADKArtifactStore",
    ),
    "DataFusionSyncADKMemoryStore": (
        "vertebra.extensions.sqlspec.adapters.datafusion.adk",
        "DataFusionSyncADKMemoryStore",
    ),
    "DataFusionSyncADKStore": ("vertebra.extensions.sqlspec.adapters.datafusion.adk", "DataFusionSyncADKStore"),
    "DataFusionSyncConfig": ("vertebra.extensions.sqlspec.adapters.datafusion.config", "DataFusionSyncConfig"),
    "DataFusionSyncConnectionContext": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionSyncConnectionContext",
    ),
    "DataFusionSyncDataDictionary": (
        "vertebra.extensions.sqlspec.adapters.datafusion.data_dictionary",
        "DataFusionSyncDataDictionary",
    ),
    "DataFusionSyncDriver": ("vertebra.extensions.sqlspec.adapters.datafusion.driver", "DataFusionSyncDriver"),
    "DataFusionSyncSessionContext": (
        "vertebra.extensions.sqlspec.adapters.datafusion._typing",
        "DataFusionSyncSessionContext",
    ),
    "build_connection_config": ("vertebra.extensions.sqlspec.adapters.datafusion.core", "build_connection_config"),
    "build_statement_config": ("vertebra.extensions.sqlspec.adapters.datafusion.core", "build_statement_config"),
    "coerce_table_registrations": (
        "vertebra.extensions.sqlspec.adapters.datafusion.core",
        "coerce_table_registrations",
    ),
    "default_statement_config": ("vertebra.extensions.sqlspec.adapters.datafusion.core", "default_statement_config"),
    "driver_profile": ("vertebra.extensions.sqlspec.adapters.datafusion.core", "driver_profile"),
    "map_datafusion_exception": ("vertebra.extensions.sqlspec.adapters.datafusion.core", "map_datafusion_exception"),
}


__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
