"""Cloud Spanner synchronous and asynchronous ADK session, memory, and artifact stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, NotRequired, TypedDict

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.spanner.adk.artifact import (
    SpannerAsyncADKArtifactStore,
    SpannerSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.spanner.adk.memory import (
    SpannerAsyncADKMemoryStore,
    SpannerSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.spanner.adk.session import (
    SpannerAsyncADKStore,
    SpannerSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

__all__ = (
    "SpannerADKConfig",
    "SpannerADKRetentionConfig",
    "SpannerAsyncADKArtifactStore",
    "SpannerAsyncADKMemoryStore",
    "SpannerAsyncADKStore",
    "SpannerSyncADKArtifactStore",
    "SpannerSyncADKMemoryStore",
    "SpannerSyncADKStore",
)

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")


class SpannerADKRetentionConfig(TypedDict, total=False):
    """Cloud Spanner ADK row-deletion retention policy settings."""

    session_ttl_seconds: NotRequired[int]
    """Session row retention in seconds."""
    event_ttl_seconds: NotRequired[int]
    """Event row retention in seconds."""
    memory_ttl_seconds: NotRequired[int]
    """Memory row retention in seconds."""
    artifact_ttl_seconds: NotRequired[int]
    """Artifact row retention in seconds."""


class SpannerADKConfig(ADKConfig, total=False):
    """Typed ADK extension configuration keys honored by Cloud Spanner stores."""

    shard_count: NotRequired[int]
    """Generated shard count for hot-key mitigation."""
    session_table_options: NotRequired[str]
    """Raw Spanner OPTIONS clause content for the ADK session table."""
    events_table_options: NotRequired[str]
    """Raw Spanner OPTIONS clause content for the ADK events table."""
    memory_table_options: NotRequired[str]
    """Raw Spanner OPTIONS clause content for the ADK memory table."""
    expires_index_options: NotRequired[str]
    """Raw Spanner OPTIONS clause content for expiration indexes."""
    retention: NotRequired[SpannerADKRetentionConfig]
    """Cloud Spanner row-deletion retention policy settings."""
    use_fts: NotRequired[bool]
    """Enable Cloud Spanner full-text search indexes for memory retrieval."""
    vector_index_type: NotRequired[str]
    """Cloud Spanner vector index type for ADK memory embeddings."""
    vector_dimensions: NotRequired[int | None]
    """Embedding dimensionality for ADK memory vector similarity columns."""
    vector_distance_type: NotRequired[str]
    """Distance metric for the memory vector index ('COSINE', 'EUCLIDEAN', 'DOT_PRODUCT')."""
    vector_index_enabled: NotRequired[bool]
    """Whether to emit CREATE VECTOR INDEX for the memory table."""
    scann_tree_depth: NotRequired[int]
    """ScaNN tree depth for the memory vector index (2 or 3)."""
    scann_num_leaves: NotRequired[int]
    """Number of ScaNN index tree leaves for Cloud Spanner vector search."""
    scann_quantizer: NotRequired[str]
    """Quantizer configuration string for Cloud Spanner ScaNN indexes."""
    enable_hybrid_search: NotRequired[bool]
    """Enable SQL Reciprocal Rank Fusion when both embedding and FTS query are supplied."""
    enable_memory_graph: NotRequired[bool]
    """Emit CREATE OR REPLACE PROPERTY GRAPH over the ADK memory table."""
    memory_graph_name: NotRequired[str]
    """Name of the Spanner Property Graph created over the ADK memory table."""
