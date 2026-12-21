"""Lazy PEP 562 public exports for the Vertebra BigQuery SQLSpec adapter, Events, Litestar, and reconcile."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.bigquery._typing import (
        BigQueryAsyncConnectionContext,
        BigQueryAsyncSessionContext,
        BigQueryConnectionParams,
        BigQueryDriverFeatures,
        BigQueryPoolParams,
        BigQuerySyncConnectionContext,
        BigQuerySyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.config import (
        BigQueryAsyncConfig,
        BigQuerySyncConfig,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.core import (
        BIGQUERY_STATEMENT_CONFIG,
        BigQueryConnection,
        BigQueryConnectionQueryJob,
        build_profile,
        build_statement_config,
        default_statement_config,
        driver_profile,
        map_bigquery_exception,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.data_dictionary import (
        BigQueryAsyncDataDictionary,
        BigQueryMetadataScope,
        BigQuerySyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.driver import (
        BigQueryAsyncDriver,
        BigQuerySyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.events import (
        BigQueryEventQueueStore,
        BigQueryEventsConfig,
    )
    from vertebra.extensions.sqlspec.adapters.bigquery.litestar import (
        BigQueryLitestarConfig,
        BigQueryLitestarStore,
    )

__all__ = (
    "BIGQUERY_STATEMENT_CONFIG",
    "BigQueryAsyncConfig",
    "BigQueryAsyncConnectionContext",
    "BigQueryAsyncDataDictionary",
    "BigQueryAsyncDriver",
    "BigQueryAsyncSessionContext",
    "BigQueryConnection",
    "BigQueryConnectionParams",
    "BigQueryConnectionQueryJob",
    "BigQueryDriverFeatures",
    "BigQueryEventQueueStore",
    "BigQueryEventsConfig",
    "BigQueryLitestarConfig",
    "BigQueryLitestarStore",
    "BigQueryMetadataScope",
    "BigQueryPoolParams",
    "BigQuerySyncConfig",
    "BigQuerySyncConnectionContext",
    "BigQuerySyncDataDictionary",
    "BigQuerySyncDriver",
    "BigQuerySyncSessionContext",
    "build_profile",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "map_bigquery_exception",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "._typing": (
            "BigQueryAsyncConnectionContext",
            "BigQueryAsyncSessionContext",
            "BigQueryConnectionParams",
            "BigQueryDriverFeatures",
            "BigQueryPoolParams",
            "BigQuerySyncConnectionContext",
            "BigQuerySyncSessionContext",
        ),
        ".config": ("BigQueryAsyncConfig", "BigQuerySyncConfig"),
        ".core": (
            "BIGQUERY_STATEMENT_CONFIG",
            "BigQueryConnection",
            "BigQueryConnectionQueryJob",
            "build_profile",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "map_bigquery_exception",
        ),
        ".data_dictionary": ("BigQueryAsyncDataDictionary", "BigQueryMetadataScope", "BigQuerySyncDataDictionary"),
        ".driver": ("BigQueryAsyncDriver", "BigQuerySyncDriver"),
        ".events": ("BigQueryEventQueueStore", "BigQueryEventsConfig"),
        ".litestar": ("BigQueryLitestarConfig", "BigQueryLitestarStore"),
    },
)
