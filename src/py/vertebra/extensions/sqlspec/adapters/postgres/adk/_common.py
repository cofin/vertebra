"""Shared constants for PostgreSQL ADK session and memory stores."""

from __future__ import annotations

from typing import Final

__all__ = ("POSTGRES_ADK_EXTENSION_OPTIONS",)

POSTGRES_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "enable_event_generated_columns",
        "enable_covering_indexes",
        "fillfactor",
        "autovacuum_vacuum_scale_factor",
        "autovacuum_analyze_scale_factor",
        "vector_index_type",
        "vector_dimensions",
        "enable_bm25",
        "scann_num_leaves",
        "scann_quantizer",
    }
)
