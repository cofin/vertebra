"""BigQuery ADK session, memory (VECTOR_SEARCH/SEARCH), and ObjectRef->ArtifactReference stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.bigquery.adk.artifact import (
    BigQueryAsyncADKArtifactStore,
    BigQuerySyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.bigquery.adk.memory import (
    BigQueryAsyncADKMemoryStore,
    BigQuerySyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.bigquery.adk.session import (
    BigQueryAsyncADKStore,
    BigQuerySyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "BigQueryADKConfig",
    "BigQueryADKRetentionConfig",
    "BigQueryAsyncADKArtifactStore",
    "BigQueryAsyncADKMemoryStore",
    "BigQueryAsyncADKStore",
    "BigQuerySyncADKArtifactStore",
    "BigQuerySyncADKMemoryStore",
    "BigQuerySyncADKStore",
)


class BigQueryADKRetentionConfig(TypedDict, total=False):
    """BigQuery-specific ADK retention settings."""

    event_ttl_seconds: NotRequired[int]
    """Event partition retention in seconds."""


class BigQueryADKConfig(ADKConfig, total=False):
    """Typed extension configuration for BigQuery ADK stores."""

    retention: NotRequired[BigQueryADKRetentionConfig]
    """BigQuery event partition retention settings."""
    session_lookup_window_days: NotRequired[int]
    """Days of session partitions scanned by lookup and list queries."""
    memory_retention_days: NotRequired[int]
    """Retention window in days for partitioned ADK memory tables."""
    partition_by_day: NotRequired[bool]
    """Enable daily BigQuery time-based partitioning on ADK tables."""
    require_partition_filter: NotRequired[bool]
    """Require partition filter predicates in generated BigQuery table DDL and queries."""
    with_partitioning: NotRequired[bool]
    """Enable BigQuery time-based table partitioning on ADK tables."""
    partition_expiration_days: NotRequired[int]
    """Partition retention window in days when partitioning is enabled."""
    lookup_window_days: NotRequired[int]
    """Default lookback window in days when querying partitioned ADK tables."""
    vector_dimensions: NotRequired[int]
    """Embedding dimensionality for ADK memory vector similarity columns."""
    vector_index_type: NotRequired[str]
    """BigQuery vector index algorithm name for memory embeddings."""
