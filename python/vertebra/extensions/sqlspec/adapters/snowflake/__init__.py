"""Vertebra Snowflake SQL SQLSpec adapter package with PEP 562 lazy attribute loading."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.db.adapters.snowflake.auth import SnowflakeTokenProvider
    from vertebra.extensions.sqlspec.adapters.snowflake.config import (
        SnowflakeAsyncConfig,
        SnowflakeAsyncConnectionContext,
        SnowflakeAsyncSessionContext,
        SnowflakeConnectionParams,
        SnowflakeDriverFeatures,
        SnowflakePoolParams,
        SnowflakeSyncConfig,
        SnowflakeSyncConnectionContext,
        SnowflakeSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.snowflake.core import (
        build_connection_config,
        build_snowflake_schema_target,
        build_statement_config,
        default_statement_config,
        driver_profile,
        is_snowflake_table_missing,
        map_snowflake_exception,
        qualify_snowflake_table,
        quote_snowflake_identifier,
        snowflake_row_value,
        split_snowflake_table_name,
    )
    from vertebra.extensions.sqlspec.adapters.snowflake.data_dictionary import (
        SnowflakeAsyncDataDictionary,
        SnowflakeSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.snowflake.driver import SnowflakeAsyncDriver, SnowflakeSyncDriver
    from vertebra.extensions.sqlspec.adapters.snowflake.events import SnowflakeEventQueueStore
    from vertebra.extensions.sqlspec.adapters.snowflake.litestar import SnowflakeLitestarStore

__all__ = (
    "SnowflakeAsyncConfig",
    "SnowflakeAsyncConnectionContext",
    "SnowflakeAsyncDataDictionary",
    "SnowflakeAsyncDriver",
    "SnowflakeAsyncSessionContext",
    "SnowflakeConnectionParams",
    "SnowflakeDriverFeatures",
    "SnowflakeEventQueueStore",
    "SnowflakeLitestarStore",
    "SnowflakePoolParams",
    "SnowflakeSyncConfig",
    "SnowflakeSyncConnectionContext",
    "SnowflakeSyncDataDictionary",
    "SnowflakeSyncDriver",
    "SnowflakeSyncSessionContext",
    "SnowflakeTokenProvider",
    "build_connection_config",
    "build_snowflake_schema_target",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "is_snowflake_table_missing",
    "map_snowflake_exception",
    "qualify_snowflake_table",
    "quote_snowflake_identifier",
    "snowflake_row_value",
    "split_snowflake_table_name",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "vertebra.db.adapters.snowflake.auth": ("SnowflakeTokenProvider",),
        ".config": (
            "SnowflakeAsyncConfig",
            "SnowflakeAsyncConnectionContext",
            "SnowflakeAsyncSessionContext",
            "SnowflakeConnectionParams",
            "SnowflakeDriverFeatures",
            "SnowflakePoolParams",
            "SnowflakeSyncConfig",
            "SnowflakeSyncConnectionContext",
            "SnowflakeSyncSessionContext",
        ),
        ".core": (
            "build_connection_config",
            "build_snowflake_schema_target",
            "build_statement_config",
            "default_statement_config",
            "driver_profile",
            "is_snowflake_table_missing",
            "map_snowflake_exception",
            "qualify_snowflake_table",
            "quote_snowflake_identifier",
            "snowflake_row_value",
            "split_snowflake_table_name",
        ),
        ".data_dictionary": ("SnowflakeAsyncDataDictionary", "SnowflakeSyncDataDictionary"),
        ".driver": ("SnowflakeAsyncDriver", "SnowflakeSyncDriver"),
        ".events": ("SnowflakeEventQueueStore",),
        ".litestar": ("SnowflakeLitestarStore",),
    },
)
