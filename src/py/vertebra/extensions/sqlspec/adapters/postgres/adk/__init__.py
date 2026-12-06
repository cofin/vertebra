"""PostgreSQL ADK session, vector/FTS memory, and artifact metadata stores."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, NotRequired

from sqlspec.config import ADKConfig

from vertebra.extensions.sqlspec.adapters.postgres.adk.artifact import (
    PostgresAsyncADKArtifactStore,
    PostgresSyncADKArtifactStore,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk.memory import (
    PostgresAsyncADKMemoryStore,
    PostgresSyncADKMemoryStore,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk.memory import (
    _row_to_stored_memory as _row_to_stored_memory,
)
from vertebra.extensions.sqlspec.adapters.postgres.adk.session import (
    PostgresAsyncADKStore,
    PostgresSyncADKStore,
)
from vertebra.utils.module_loader import ensure_module

if not TYPE_CHECKING:
    ensure_module("sqlspec.extensions.adk.memory.store", package="google-adk")

__all__ = (
    "PostgresADKConfig",
    "PostgresAsyncADKArtifactStore",
    "PostgresAsyncADKMemoryStore",
    "PostgresAsyncADKStore",
    "PostgresSyncADKArtifactStore",
    "PostgresSyncADKMemoryStore",
    "PostgresSyncADKStore",
)


class PostgresADKConfig(ADKConfig, total=False):
    """PostgreSQL-specific ADK extension settings under ``extension_config['adk']``."""

    enable_event_generated_columns: NotRequired[bool]
    """Create PostgreSQL generated columns and indexes for common ADK event JSON paths."""

    enable_covering_indexes: NotRequired[bool]
    """Add PostgreSQL INCLUDE columns to ADK event replay indexes."""

    fillfactor: NotRequired[int]
    """Table fillfactor (10-100). Defaults to 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Optional event-table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Optional event-table autovacuum analyze scale factor."""

    vector_index_type: NotRequired[Literal["hnsw", "ivfflat", "scann"]]
    """Vector index algorithm for memory embeddings (``'hnsw'``, ``'ivfflat'``, ``'scann'``)."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors stored in pgvector ``VECTOR(N)`` columns."""

    enable_bm25: NotRequired[bool]
    """Enable native BM25 full-text indexing via ``pg_textsearch``."""

    scann_num_leaves: NotRequired[int]
    """Number of partition leaves (clusters) for ScaNN tree quantization."""

    scann_quantizer: NotRequired[str]
    """Quantization method for ScaNN index (``'SQ8'``, ``'FP32'``, ``'AH'``)."""
