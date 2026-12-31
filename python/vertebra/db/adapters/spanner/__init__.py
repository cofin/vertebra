"""Pure-Rust Google Cloud Spanner v1 sync and async drivers across GoogleSQL and Spangres dialects."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.db.adapters.spanner.change_stream import (
        AsyncSpannerChangeStreamSource,
        SpannerChangeStreamRecord,
        SpannerChildPartition,
        SyncSpannerChangeStreamSource,
    )
    from vertebra.db.adapters.spanner.config import (
        DEFAULT_SPANNER_ENDPOINT,
        SPANGRES_DIALECT_TAG,
        SPANNER_GOOGLESQL_DIALECT_TAG,
        SpannerConfig,
    )
    from vertebra.db.adapters.spanner.core import SpannerCore
    from vertebra.db.adapters.spanner.driver import (
        AsyncSpannerDriver,
        SyncSpannerDriver,
    )
    from vertebra.db.adapters.spanner.embeddings import SpannerEmbeddingPushdown
    from vertebra.db.adapters.spanner.mutations import (
        Mutation,
        MutationGroup,
        StalenessBound,
    )
    from vertebra.db.adapters.spanner.pipeline import (
        AsyncSpannerPipeline,
        SyncSpannerPipeline,
    )
    from vertebra.db.adapters.spanner.queue import (
        AsyncSpannerQueueStore,
        SyncSpannerQueueStore,
    )
    from vertebra.db.adapters.spanner.tools import SpannerToolProvider
    from vertebra.db.adapters.spanner.transactions import (
        AsyncSpannerSnapshot,
        AsyncSpannerTransaction,
        SyncSpannerSnapshot,
        SyncSpannerTransaction,
    )

__all__ = (
    "DEFAULT_SPANNER_ENDPOINT",
    "SPANGRES_DIALECT_TAG",
    "SPANNER_GOOGLESQL_DIALECT_TAG",
    "AsyncSpannerChangeStreamSource",
    "AsyncSpannerDriver",
    "AsyncSpannerPipeline",
    "AsyncSpannerQueueStore",
    "AsyncSpannerSnapshot",
    "AsyncSpannerTransaction",
    "Mutation",
    "MutationGroup",
    "SpannerChangeStreamRecord",
    "SpannerChildPartition",
    "SpannerConfig",
    "SpannerCore",
    "SpannerEmbeddingPushdown",
    "SpannerToolProvider",
    "StalenessBound",
    "SyncSpannerChangeStreamSource",
    "SyncSpannerDriver",
    "SyncSpannerPipeline",
    "SyncSpannerQueueStore",
    "SyncSpannerSnapshot",
    "SyncSpannerTransaction",
)

__lazy_modules__ = [
    "vertebra.db.adapters.spanner.tools",
    "vertebra.db.adapters.spanner.embeddings",
    "vertebra.db.adapters.spanner.change_stream",
    "vertebra.db.adapters.spanner.config",
    "vertebra.db.adapters.spanner.core",
    "vertebra.db.adapters.spanner.mutations",
    "vertebra.db.adapters.spanner.queue",
    "vertebra.db.adapters.spanner.transactions",
    "vertebra.db.adapters.spanner.driver",
    "vertebra.db.adapters.spanner.pipeline",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "SpannerToolProvider": ("vertebra.db.adapters.spanner.tools", "SpannerToolProvider"),
    "SpannerEmbeddingPushdown": ("vertebra.db.adapters.spanner.embeddings", "SpannerEmbeddingPushdown"),
    "AsyncSpannerChangeStreamSource": ("vertebra.db.adapters.spanner.change_stream", "AsyncSpannerChangeStreamSource"),
    "AsyncSpannerDriver": ("vertebra.db.adapters.spanner.driver", "AsyncSpannerDriver"),
    "AsyncSpannerPipeline": ("vertebra.db.adapters.spanner.pipeline", "AsyncSpannerPipeline"),
    "AsyncSpannerQueueStore": ("vertebra.db.adapters.spanner.queue", "AsyncSpannerQueueStore"),
    "AsyncSpannerSnapshot": ("vertebra.db.adapters.spanner.transactions", "AsyncSpannerSnapshot"),
    "AsyncSpannerTransaction": ("vertebra.db.adapters.spanner.transactions", "AsyncSpannerTransaction"),
    "DEFAULT_SPANNER_ENDPOINT": ("vertebra.db.adapters.spanner.config", "DEFAULT_SPANNER_ENDPOINT"),
    "Mutation": ("vertebra.db.adapters.spanner.mutations", "Mutation"),
    "MutationGroup": ("vertebra.db.adapters.spanner.mutations", "MutationGroup"),
    "SPANGRES_DIALECT_TAG": ("vertebra.db.adapters.spanner.config", "SPANGRES_DIALECT_TAG"),
    "SPANNER_GOOGLESQL_DIALECT_TAG": ("vertebra.db.adapters.spanner.config", "SPANNER_GOOGLESQL_DIALECT_TAG"),
    "SpannerChangeStreamRecord": ("vertebra.db.adapters.spanner.change_stream", "SpannerChangeStreamRecord"),
    "SpannerChildPartition": ("vertebra.db.adapters.spanner.change_stream", "SpannerChildPartition"),
    "SpannerConfig": ("vertebra.db.adapters.spanner.config", "SpannerConfig"),
    "SpannerCore": ("vertebra.db.adapters.spanner.core", "SpannerCore"),
    "StalenessBound": ("vertebra.db.adapters.spanner.mutations", "StalenessBound"),
    "SyncSpannerChangeStreamSource": ("vertebra.db.adapters.spanner.change_stream", "SyncSpannerChangeStreamSource"),
    "SyncSpannerDriver": ("vertebra.db.adapters.spanner.driver", "SyncSpannerDriver"),
    "SyncSpannerPipeline": ("vertebra.db.adapters.spanner.pipeline", "SyncSpannerPipeline"),
    "SyncSpannerQueueStore": ("vertebra.db.adapters.spanner.queue", "SyncSpannerQueueStore"),
    "SyncSpannerSnapshot": ("vertebra.db.adapters.spanner.transactions", "SyncSpannerSnapshot"),
    "SyncSpannerTransaction": ("vertebra.db.adapters.spanner.transactions", "SyncSpannerTransaction"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
