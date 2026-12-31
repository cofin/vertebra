"""Template-method SQLSpec dispatch bases and shared configuration wrappers over Vertebra drivers."""

from vertebra.extensions.sqlspec.driver.base import BaseAsyncDriver, BaseSyncDriver
from vertebra.extensions.sqlspec.driver.config import AsyncAdapterConfig, LazyStoreAttr, SyncAdapterConfig
from vertebra.extensions.sqlspec.driver.contexts import InitializedConnections
from vertebra.extensions.sqlspec.driver.helpers import callable_accepts_param, map_native_database_exception
from vertebra.extensions.sqlspec.statement import build_cached_statement_config, native_statement_config

__all__ = (
    "AsyncAdapterConfig",
    "BaseAsyncDriver",
    "BaseSyncDriver",
    "InitializedConnections",
    "LazyStoreAttr",
    "SyncAdapterConfig",
    "build_cached_statement_config",
    "callable_accepts_param",
    "map_native_database_exception",
    "native_statement_config",
)
