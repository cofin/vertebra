"""DuckDB SQLSpec adapter package exports with PEP 562 lazy loading for Events, Litestar, and reconcile."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.duckdb.config import (
        DuckDBAsyncConfig,
        DuckDBAsyncConnectionContext,
        DuckDBAsyncSessionContext,
        DuckDBConnectionParams,
        DuckDBDriverFeatures,
        DuckDBPoolParams,
        DuckDBSyncConfig,
        DuckDBSyncConnectionContext,
        DuckDBSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.duckdb.core import (
        ARROW_MIN_ROWS,
        DUCKDB_COPY_FILENAME_FOLLOWS_QUERY,
        build_connection_config,
        build_duckdb_copy_sql,
        build_profile,
        build_statement_config,
        collect_rows,
        default_statement_config,
        description_has_arrow_divergent_types,
        driver_profile,
        duckdb_copy_filename_follows_query,
        map_duckdb_exception,
        order_duckdb_copy_parameters,
    )
    from vertebra.extensions.sqlspec.adapters.duckdb.driver import (
        DuckDBAsyncDataDictionary,
        DuckDBAsyncDriver,
        DuckDBSyncDataDictionary,
        DuckDBSyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.duckdb.events import DuckDBEventQueueStore
    from vertebra.extensions.sqlspec.adapters.duckdb.litestar import DuckDBLitestarStore

__all__ = (
    "ARROW_MIN_ROWS",
    "DUCKDB_COPY_FILENAME_FOLLOWS_QUERY",
    "DuckDBAsyncConfig",
    "DuckDBAsyncConnectionContext",
    "DuckDBAsyncDataDictionary",
    "DuckDBAsyncDriver",
    "DuckDBAsyncSessionContext",
    "DuckDBConnectionParams",
    "DuckDBDriverFeatures",
    "DuckDBEventQueueStore",
    "DuckDBLitestarStore",
    "DuckDBPoolParams",
    "DuckDBSyncConfig",
    "DuckDBSyncConnectionContext",
    "DuckDBSyncDataDictionary",
    "DuckDBSyncDriver",
    "DuckDBSyncSessionContext",
    "build_connection_config",
    "build_duckdb_copy_sql",
    "build_profile",
    "build_statement_config",
    "collect_rows",
    "default_statement_config",
    "description_has_arrow_divergent_types",
    "driver_profile",
    "duckdb_copy_filename_follows_query",
    "map_duckdb_exception",
    "order_duckdb_copy_parameters",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        ".config": (
            "DuckDBAsyncConfig",
            "DuckDBAsyncConnectionContext",
            "DuckDBAsyncSessionContext",
            "DuckDBConnectionParams",
            "DuckDBDriverFeatures",
            "DuckDBPoolParams",
            "DuckDBSyncConfig",
            "DuckDBSyncConnectionContext",
            "DuckDBSyncSessionContext",
        ),
        ".core": (
            "ARROW_MIN_ROWS",
            "DUCKDB_COPY_FILENAME_FOLLOWS_QUERY",
            "build_connection_config",
            "build_duckdb_copy_sql",
            "build_profile",
            "build_statement_config",
            "collect_rows",
            "default_statement_config",
            "description_has_arrow_divergent_types",
            "driver_profile",
            "duckdb_copy_filename_follows_query",
            "map_duckdb_exception",
            "order_duckdb_copy_parameters",
        ),
        ".driver": (
            "DuckDBAsyncDataDictionary",
            "DuckDBAsyncDriver",
            "DuckDBSyncDataDictionary",
            "DuckDBSyncDriver",
        ),
        ".events": ("DuckDBEventQueueStore",),
        ".litestar": ("DuckDBLitestarStore",),
    },
)
