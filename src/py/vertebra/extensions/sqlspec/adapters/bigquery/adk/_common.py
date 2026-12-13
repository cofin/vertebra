"""Shared constants, partition settings, and JSON helpers for BigQuery ADK stores."""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any, Final

from vertebra.extensions.sqlspec._adk import adk_settings
from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.extensions.sqlspec.adapters.bigquery.core import positive_int_or_none
from vertebra.utils.serializers import encode_json

__all__ = (
    "BIGQUERY_ADK_DIALECT",
    "BIGQUERY_ADK_EXTENSION_OPTIONS",
    "encode_json_text",
    "partition_filter_clause",
    "partition_settings",
)

BIGQUERY_ADK_DIALECT: Final = ADKSQLDialect(
    "at",
    include_zero_offset=True,
    named_params=True,
    metadata_key_column="`key`",
    delete_events_explicitly=True,
    drop_state_tables=False,
    select_one_suffix=" LIMIT 1",
)

BIGQUERY_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "lookup_window_days",
        "memory_retention_days",
        "partition_by_day",
        "partition_expiration_days",
        "require_partition_filter",
        "retention",
        "session_lookup_window_days",
        "vector_dimensions",
        "vector_index_type",
        "with_partitioning",
    }
)


def partition_settings(config: Any) -> tuple[bool, int | None, bool, int | None]:
    """Extract BigQuery ADK partitioning, expiration, filter requirement, and lookup window settings."""
    adk = adk_settings(config)
    with_partitioning = (
        bool(adk["partition_by_day"]) if "partition_by_day" in adk else bool(adk.get("with_partitioning", True))
    )
    expiration_days = positive_int_or_none(adk.get("partition_expiration_days"), "partition_expiration_days")
    if expiration_days is None:
        retention = adk.get("retention")
        if isinstance(retention, Mapping):
            ttl_seconds = retention.get("event_ttl_seconds")
            if isinstance(ttl_seconds, int) and not isinstance(ttl_seconds, bool) and ttl_seconds > 0:
                expiration_days = max(1, math.ceil(ttl_seconds / 86400))
    require_filter = bool(adk.get("require_partition_filter", False))
    raw_window = (
        adk.get("session_lookup_window_days")
        if adk.get("session_lookup_window_days") is not None
        else adk.get("lookup_window_days")
    )
    lookup_window_days = positive_int_or_none(raw_window, "session_lookup_window_days")
    return with_partitioning, expiration_days, require_filter, lookup_window_days


def partition_filter_clause(column: str, *, require_filter: bool, alias: str | None = None) -> str:
    """Return a BigQuery partition-filter predicate fragment when partition filtering is required."""
    if not require_filter:
        return ""
    qualified = f"{alias}.{column}" if alias else column
    return f" AND {qualified} IS NOT NULL"


def encode_json_text(value: Any, *, serializer: Any = None) -> str:
    """Serialize a Python value into a UTF-8 JSON string for BigQuery ``PARSE_JSON`` bindings."""
    if value is None:
        return "{}"
    if isinstance(value, str):
        return value
    dumper = serializer if callable(serializer) else encode_json
    encoded = dumper(value)
    if isinstance(encoded, str):
        return encoded
    if isinstance(encoded, (bytes, bytearray, memoryview)):
        return str(encoded, "utf-8")
    return str(encoded)
