"""Pure-Rust Snowflake SQL sync and async drivers, token providers, and zero-copy Arrow cursors."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.snowflake.auth import SnowflakeTokenProvider
    from vertebra.db.adapters.snowflake.config import SNOWFLAKE_DIALECT_TAG, SnowflakeConfig
    from vertebra.db.adapters.snowflake.core import SnowflakeCore
    from vertebra.db.adapters.snowflake.driver import (
        AsyncSnowflakeDriver,
        AsyncSnowflakePipeline,
        SyncSnowflakeDriver,
        SyncSnowflakePipeline,
    )

__all__ = (
    "SNOWFLAKE_DIALECT_TAG",
    "AsyncSnowflakeDriver",
    "AsyncSnowflakePipeline",
    "SnowflakeConfig",
    "SnowflakeCore",
    "SnowflakeTokenProvider",
    "SyncSnowflakeDriver",
    "SyncSnowflakePipeline",
)

__lazy_modules__ = [
    "vertebra.db.adapters.snowflake.auth",
    "vertebra.db.adapters.snowflake.config",
    "vertebra.db.adapters.snowflake.core",
    "vertebra.db.adapters.snowflake.driver",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "SNOWFLAKE_DIALECT_TAG": ("vertebra.db.adapters.snowflake.config", "SNOWFLAKE_DIALECT_TAG"),
    "AsyncSnowflakeDriver": ("vertebra.db.adapters.snowflake.driver", "AsyncSnowflakeDriver"),
    "AsyncSnowflakePipeline": ("vertebra.db.adapters.snowflake.driver", "AsyncSnowflakePipeline"),
    "SnowflakeConfig": ("vertebra.db.adapters.snowflake.config", "SnowflakeConfig"),
    "SnowflakeCore": ("vertebra.db.adapters.snowflake.core", "SnowflakeCore"),
    "SnowflakeTokenProvider": ("vertebra.db.adapters.snowflake.auth", "SnowflakeTokenProvider"),
    "SyncSnowflakeDriver": ("vertebra.db.adapters.snowflake.driver", "SyncSnowflakeDriver"),
    "SyncSnowflakePipeline": ("vertebra.db.adapters.snowflake.driver", "SyncSnowflakePipeline"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
