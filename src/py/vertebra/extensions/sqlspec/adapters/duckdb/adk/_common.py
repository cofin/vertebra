"""Shared constants and identifier helpers for DuckDB ADK stores."""

from __future__ import annotations

from typing import Final

from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.extensions.sqlspec.adapters.duckdb.core import (
    format_duckdb_identifier,
    split_schema_and_table,
)

__all__ = (
    "DUCKDB_ADK_DIALECT",
    "DUCKDB_ADK_EXTENSION_OPTIONS",
    "duckdb_index_name",
)

DUCKDB_ADK_DIALECT: Final = ADKSQLDialect(
    "qmark", include_zero_offset=True, delete_events_explicitly=True, delete_returning_clause=" RETURNING 1 AS deleted"
)

DUCKDB_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "artifact_enabled",
        "enable_event_generated_column_indexes",
        "enable_event_generated_columns",
        "enable_vector",
        "fts_options",
        "memory_fts_options",
        "memory_retention_days",
        "use_fts",
        "vector_dimensions",
    }
)


def duckdb_index_name(table_name: str, suffix: str) -> str:
    """Build a quoted DuckDB index identifier derived from a table name and suffix."""
    _, bare_name = split_schema_and_table(table_name)
    return format_duckdb_identifier(f"idx_{bare_name}_{suffix}")
