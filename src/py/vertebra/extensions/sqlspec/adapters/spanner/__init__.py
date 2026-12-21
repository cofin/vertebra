"""Lazy PEP 562 public exports for the Vertebra Cloud Spanner SQLSpec adapter, Events, Litestar, and reconcile."""

from typing import TYPE_CHECKING

from vertebra.extensions.sqlspec.adapters import lazy_exports_from_submodules

if TYPE_CHECKING:
    from vertebra.extensions.sqlspec.adapters.spanner._typing import (
        SpannerAsyncConnectionContext,
        SpannerAsyncSessionContext,
        SpannerConnectionParams,
        SpannerDriverFeatures,
        SpannerPoolParams,
        SpannerSyncConnectionContext,
        SpannerSyncSessionContext,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.config import (
        SpangresAsyncConfig,
        SpangresSyncConfig,
        SpannerAsyncConfig,
        SpannerSyncConfig,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.core import (
        ADAPTER_NAME,
        DEFAULT_SPANNER_SCOPES,
        SpannerConnection,
        SpannerConnectionBatch,
        default_statement_config,
        encode_spanner_batch_parameters,
        encode_spanner_parameters,
        encode_typed_spanner_value,
        farm_fingerprint_shard,
        is_spanner_table_missing,
        map_spanner_exception,
        normalize_spanner_dialect,
        parse_utc_timestamp,
        positive_int_or_none,
        resolve_spanner_config,
        resolve_storage_backend,
        sqlspec_dialect_name,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.data_dictionary import (
        SpannerAsyncDataDictionary,
        SpannerSyncDataDictionary,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.driver import (
        SpannerAsyncDriver,
        SpannerSyncDriver,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.events import (
        SpannerEventQueueStore,
        SpannerEventsConfig,
    )
    from vertebra.extensions.sqlspec.adapters.spanner.litestar import (
        SpannerLitestarConfig,
        SpannerLitestarStore,
    )

__all__ = (
    "ADAPTER_NAME",
    "DEFAULT_SPANNER_SCOPES",
    "SpangresAsyncConfig",
    "SpangresSyncConfig",
    "SpannerAsyncConfig",
    "SpannerAsyncConnectionContext",
    "SpannerAsyncDataDictionary",
    "SpannerAsyncDriver",
    "SpannerAsyncSessionContext",
    "SpannerConnection",
    "SpannerConnectionBatch",
    "SpannerConnectionParams",
    "SpannerDriverFeatures",
    "SpannerEventQueueStore",
    "SpannerEventsConfig",
    "SpannerLitestarConfig",
    "SpannerLitestarStore",
    "SpannerPoolParams",
    "SpannerSyncConfig",
    "SpannerSyncConnectionContext",
    "SpannerSyncDataDictionary",
    "SpannerSyncDriver",
    "SpannerSyncSessionContext",
    "default_statement_config",
    "encode_spanner_batch_parameters",
    "encode_spanner_parameters",
    "encode_typed_spanner_value",
    "farm_fingerprint_shard",
    "is_spanner_table_missing",
    "map_spanner_exception",
    "normalize_spanner_dialect",
    "parse_utc_timestamp",
    "positive_int_or_none",
    "resolve_spanner_config",
    "resolve_storage_backend",
    "sqlspec_dialect_name",
)

__getattr__, __dir__ = lazy_exports_from_submodules(
    __name__,
    __all__,
    {
        "._typing": (
            "SpannerAsyncConnectionContext",
            "SpannerAsyncSessionContext",
            "SpannerConnectionParams",
            "SpannerDriverFeatures",
            "SpannerPoolParams",
            "SpannerSyncConnectionContext",
            "SpannerSyncSessionContext",
        ),
        ".config": ("SpangresAsyncConfig", "SpangresSyncConfig", "SpannerAsyncConfig", "SpannerSyncConfig"),
        ".core": (
            "ADAPTER_NAME",
            "DEFAULT_SPANNER_SCOPES",
            "SpannerConnection",
            "SpannerConnectionBatch",
            "default_statement_config",
            "encode_spanner_batch_parameters",
            "encode_spanner_parameters",
            "encode_typed_spanner_value",
            "farm_fingerprint_shard",
            "is_spanner_table_missing",
            "map_spanner_exception",
            "normalize_spanner_dialect",
            "parse_utc_timestamp",
            "positive_int_or_none",
            "resolve_spanner_config",
            "resolve_storage_backend",
            "sqlspec_dialect_name",
        ),
        ".data_dictionary": ("SpannerAsyncDataDictionary", "SpannerSyncDataDictionary"),
        ".driver": ("SpannerAsyncDriver", "SpannerSyncDriver"),
        ".events": ("SpannerEventQueueStore", "SpannerEventsConfig"),
        ".litestar": ("SpannerLitestarConfig", "SpannerLitestarStore"),
    },
)
