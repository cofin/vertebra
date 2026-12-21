"""Oracle SQLSpec adapter package with PEP 562 lazy exports."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.oracle._typing import (
        OracleAsyncConnectionContext,
        OracleAsyncSessionContext,
        OracleAsyncSessionlessTransactionContext,
        OracleConnectionParams,
        OracleDriverFeatures,
        OraclePoolParams,
        OracleSyncConnectionContext,
        OracleSyncSessionContext,
        OracleSyncSessionlessTransactionContext,
    )
    from vertebra.extensions.sqlspec.adapters.oracle.config import OracleAsyncConfig, OracleSyncConfig
    from vertebra.extensions.sqlspec.adapters.oracle.core import (
        OracleSessionContextConfig,
        build_duality_etag_update_sql,
        extract_duality_view_etag,
        inject_duality_view_etag,
    )
    from vertebra.extensions.sqlspec.adapters.oracle.data_dictionary import (
        OracleAsyncDataDictionary,
        OracleSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.oracle.driver import OracleAsyncDriver, OracleSyncDriver
    from vertebra.extensions.sqlspec.adapters.oracle.events import (
        OracleAsyncEventsBackend,
        OracleEventQueueStore,
        OracleSyncEventsBackend,
    )
    from vertebra.extensions.sqlspec.adapters.oracle.litestar import OracleLitestarStore

__all__ = (
    "OracleAsyncConfig",
    "OracleAsyncConnectionContext",
    "OracleAsyncDataDictionary",
    "OracleAsyncDriver",
    "OracleAsyncEventsBackend",
    "OracleAsyncSessionContext",
    "OracleAsyncSessionlessTransactionContext",
    "OracleConnectionParams",
    "OracleDriverFeatures",
    "OracleEventQueueStore",
    "OracleLitestarStore",
    "OraclePoolParams",
    "OracleSessionContextConfig",
    "OracleSyncConfig",
    "OracleSyncConnectionContext",
    "OracleSyncDataDictionary",
    "OracleSyncDriver",
    "OracleSyncEventsBackend",
    "OracleSyncSessionContext",
    "OracleSyncSessionlessTransactionContext",
    "build_duality_etag_update_sql",
    "extract_duality_view_etag",
    "inject_duality_view_etag",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "._typing": (
            "OracleAsyncConnectionContext",
            "OracleAsyncSessionContext",
            "OracleAsyncSessionlessTransactionContext",
            "OracleConnectionParams",
            "OracleDriverFeatures",
            "OraclePoolParams",
            "OracleSyncConnectionContext",
            "OracleSyncSessionContext",
            "OracleSyncSessionlessTransactionContext",
        ),
        ".config": ("OracleAsyncConfig", "OracleSyncConfig"),
        ".core": (
            "OracleSessionContextConfig",
            "build_duality_etag_update_sql",
            "extract_duality_view_etag",
            "inject_duality_view_etag",
        ),
        ".data_dictionary": ("OracleAsyncDataDictionary", "OracleSyncDataDictionary"),
        ".driver": ("OracleAsyncDriver", "OracleSyncDriver"),
        ".events": ("OracleAsyncEventsBackend", "OracleEventQueueStore", "OracleSyncEventsBackend"),
        ".litestar": ("OracleLitestarStore",),
    },
)
