"""Apache DataFusion SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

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

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "._typing": (
            "DataFusionAsyncConnectionContext",
            "DataFusionAsyncSessionContext",
            "DataFusionConnectionParams",
            "DataFusionDriverFeatures",
            "DataFusionPoolParams",
            "DataFusionSyncConnectionContext",
            "DataFusionSyncSessionContext",
        ),
        ".config": ("DataFusionAsyncConfig", "DataFusionSyncConfig"),
        ".core": (
            "build_connection_config",
            "build_statement_config",
            "coerce_table_registrations",
            "default_statement_config",
            "driver_profile",
            "map_datafusion_exception",
        ),
        ".data_dictionary": ("DataFusionAsyncDataDictionary", "DataFusionSyncDataDictionary"),
        ".driver": ("DataFusionAsyncDriver", "DataFusionSyncDriver"),
        ".events": ("DataFusionEventQueueStore",),
        ".litestar": ("DataFusionLitestarStore",),
    },
)
