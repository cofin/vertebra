"""Shared constants, dialect helpers, TTL policies, and JSON helpers for Cloud Spanner ADK stores."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Final, Literal

from vertebra.extensions.sqlspec._adk import resolve_json_codecs
from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.extensions.sqlspec.adapters.spanner.core import normalize_spanner_dialect
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "SPANNER_ADK_DIALECT",
    "SPANNER_ADK_EXTENSION_OPTIONS",
    "config_dialect",
    "encode_json_text",
    "json_expr",
    "resolve_spanner_json_codecs",
    "retention_ttl_days",
    "row_deletion_suffix",
)

SPANNER_ADK_DIALECT: Final = ADKSQLDialect(
    "at",
    include_zero_offset=True,
    named_params=True,
    delete_events_explicitly=True,
    drop_state_tables=False,
    select_one_suffix=" LIMIT 1",
)

SPANNER_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "enable_hybrid_search",
        "enable_memory_graph",
        "events_table_options",
        "expires_index_options",
        "memory_graph_name",
        "memory_table_options",
        "retention",
        "scann_num_leaves",
        "scann_quantizer",
        "scann_tree_depth",
        "session_table_options",
        "shard_count",
        "use_fts",
        "vector_dimensions",
        "vector_distance_type",
        "vector_index_enabled",
        "vector_index_type",
    }
)


def config_dialect(config: Any) -> Literal["googlesql", "spangres"]:
    """Resolve the normalized Cloud Spanner SQL dialect from a config instance."""
    return normalize_spanner_dialect(
        getattr(config, "spanner_dialect", None) or getattr(config, "dialect", "googlesql")
    )


def resolve_spanner_json_codecs(config: Any) -> tuple[Callable[[Any], str], Callable[[str], Any]]:
    """Resolve JSON serializer and deserializer callables for Spanner ADK stores."""
    return resolve_json_codecs(config, default_serializer=encode_json, default_deserializer=decode_json)


def retention_ttl_days(adk: Mapping[str, Any], key: str) -> int | None:
    """Convert a positive retention TTL in seconds into whole days (minimum 1 day)."""
    retention = adk.get("retention")
    if not isinstance(retention, Mapping):
        return None
    raw = retention.get(key)
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        return None
    return max(1, (raw + 86_399) // 86_400)


def row_deletion_suffix(
    dialect: Literal["googlesql", "spangres"],
    ttl_days: int | None,
    column: str,
) -> str:
    """Build a Cloud Spanner row-deletion policy DDL suffix for GoogleSQL or Spangres."""
    if ttl_days is None or ttl_days < 0:
        return ""
    if dialect == "spangres":
        return f" TTL INTERVAL '{ttl_days} days' ON {column}"
    return f", ROW DELETION POLICY (OLDER_THAN({column}, INTERVAL {ttl_days} DAY))"


def encode_json_text(value: Any, *, serializer: Callable[[Any], str] = encode_json) -> str:
    """Serialize a Python value into a JSON text string for Spanner parameter bindings."""
    if value is None:
        return "{}"
    if isinstance(value, str):
        return value
    return serializer(value)


def json_expr(param_name: str, dialect: Literal["googlesql", "spangres"]) -> str:
    """Wrap a named parameter in the dialect-appropriate Spanner JSON/JSONB expression."""
    if dialect == "spangres":
        return f"CAST(@{param_name} AS JSONB)"
    return f"PARSE_JSON(@{param_name})"
