"""Shared constants for PostgreSQL ADK session and memory stores."""

from __future__ import annotations

from typing import Final

from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect

__all__ = (
    "POSTGRES_ADK_DIALECT",
    "POSTGRES_ADK_EXTENSION_OPTIONS",
)

POSTGRES_ADK_DIALECT: Final = ADKSQLDialect("dollar", drop_semicolon=True)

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
