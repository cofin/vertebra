"""Shared option constants and helpers for MySQL and MariaDB ADK stores."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final

from vertebra.extensions.sqlspec._adk import resolve_json_codecs
from vertebra.extensions.sqlspec._adk._exec import ADKSQLDialect
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "MYSQL_ADK_DIALECT",
    "MYSQL_ADK_EXTENSION_OPTIONS",
    "index_name",
    "naive_utc",
    "resolve_mysql_json_codecs",
)

MYSQL_ADK_DIALECT: Final = ADKSQLDialect("qmark", include_zero_offset=True, metadata_key_column="`key`")

MYSQL_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "app_state_table_options",
        "artifact_table_options",
        "enable_covering_indexes",
        "enable_event_generated_columns",
        "enable_vector_index",
        "events_table_options",
        "memory_retention_days",
        "memory_table_options",
        "server_version",
        "session_table_options",
        "use_fts",
        "use_vector_type",
        "user_state_table_options",
        "vector_dimensions",
    }
)


def resolve_mysql_json_codecs(config: Any) -> tuple[Any, Any]:
    """Resolve optional JSON serializer and deserializer callables from driver features."""
    return resolve_json_codecs(config, default_serializer=encode_json, default_deserializer=decode_json)


def naive_utc(value: datetime) -> datetime:
    """Convert an aware datetime into a naive UTC datetime for MySQL timestamp binding."""
    if value.tzinfo is None:
        return value
    return value.astimezone(UTC).replace(tzinfo=None)


def index_name(table: str, suffix: str) -> str:
    """Derive an index identifier from the bare table name."""
    _, bare_table = _split_table(table)
    return f"idx_{bare_table}_{suffix}"


def _split_table(table: str) -> tuple[str | None, str]:
    """Split an optionally schema-qualified table name into ``(schema, bare_table)``."""
    if "." in table:
        schema_name, bare_table = table.split(".", 1)
        return schema_name, bare_table
    return None, table
