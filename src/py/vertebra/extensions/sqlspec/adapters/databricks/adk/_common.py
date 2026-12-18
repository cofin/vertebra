"""Shared constants, JSON codec resolvers, and DDL helpers for Databricks ADK stores."""

import math
from collections.abc import Sequence
from typing import Any, Final

from vertebra.extensions.sqlspec.adapters.databricks.core import (
    qualify_databricks_table,
    quote_databricks_identifier,
)
from vertebra.extensions.sqlspec.adk import resolve_json_codecs
from vertebra.extensions.sqlspec.adk._common import ADKSQLDialect
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "DATABRICKS_ADK_DIALECT",
    "DATABRICKS_ADK_EXTENSION_OPTIONS",
    "cosine_similarity",
    "drop_if_exists_sql",
    "encode_json_text",
    "resolve_databricks_json_codecs",
)

DATABRICKS_ADK_DIALECT: Final = ADKSQLDialect(
    "qmark",
    limit_style="limit_offset",
    delete_events_explicitly=True,
    metadata_key_column="`key`",
    select_one_suffix=" LIMIT 1",
)

DATABRICKS_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "artifact_storage_uri",
        "memory_retention_days",
    }
)


def resolve_databricks_json_codecs(config: Any) -> tuple[Any, Any]:
    """Resolve JSON serializer and deserializer callables for Databricks ADK stores."""
    return resolve_json_codecs(config, default_serializer=encode_json, default_deserializer=decode_json)


def encode_json_text(value: Any, *, serializer: Any = None) -> str:
    """Serialize a Python value into a UTF-8 JSON string for Databricks ``STRING`` columns."""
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


def drop_if_exists_sql(table_name: str, *, config: Any = None) -> str:
    """Return a backtick-quoted Databricks ``DROP TABLE IF EXISTS`` DDL statement."""
    table_ref = (
        qualify_databricks_table(config, table_name) if config is not None else quote_databricks_identifier(table_name)
    )
    return f"DROP TABLE IF EXISTS {table_ref}"


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    """Compute cosine similarity between two numeric vectors, returning ``0.0`` on empty or zero-norm inputs."""
    if len(left) != len(right) or not left:
        return 0.0
    dot = 0.0
    norm_left = 0.0
    norm_right = 0.0
    for a, b in zip(left, right, strict=True):
        fa = float(a)
        fb = float(b)
        dot += fa * fb
        norm_left += fa * fa
        norm_right += fb * fb
    denom = math.sqrt(norm_left) * math.sqrt(norm_right)
    return dot / denom if denom > 0.0 else 0.0
