"""Shared constants, JSON codecs, and DDL helpers for Apache DataFusion ADK stores."""

from collections.abc import Callable
from typing import Any, Final

from sqlspec.migrations.schema import SchemaTarget

from vertebra.extensions.sqlspec.adapters.datafusion.core import (
    quote_datafusion_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.adk._common import ADKSQLDialect, resolve_json_codecs
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "DATAFUSION_ADK_DIALECT",
    "DATAFUSION_ADK_EXTENSION_OPTIONS",
    "build_datafusion_schema_target",
    "drop_if_exists_sql",
    "resolve_datafusion_json_codecs",
)

DATAFUSION_ADK_DIALECT: Final = ADKSQLDialect(
    "dollar",
    limit_style="limit_offset",
    metadata_key_column='"key"',
    delete_events_explicitly=True,
)

DATAFUSION_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})


def resolve_datafusion_json_codecs(config: Any) -> tuple[Callable[[Any], str], Callable[[str], Any]]:
    """Resolve DataFusion ADK JSON serializer and deserializer codecs from `config`."""
    return resolve_json_codecs(
        config,
        default_serializer=encode_json,
        default_deserializer=decode_json,
    )


def drop_if_exists_sql(table_name: str) -> str:
    """Build a DataFusion `DROP TABLE IF EXISTS` statement for `table_name`."""
    return f"DROP TABLE IF EXISTS {quote_datafusion_identifier(table_name)}"


def build_datafusion_schema_target(table_name: str, ddl: str) -> SchemaTarget:
    """Construct a `SchemaTarget` from DataFusion DDL parsed with SQLGlot `'postgres'` dialect."""
    if "." in table_name:
        schema_name, bare_table = split_schema_and_table(table_name)
        return SchemaTarget.from_ddl(bare_table, ddl, schema=schema_name, dialect="postgres")
    bare_table = table_name.strip('"')
    return SchemaTarget.from_ddl(bare_table, ddl, dialect="postgres")
