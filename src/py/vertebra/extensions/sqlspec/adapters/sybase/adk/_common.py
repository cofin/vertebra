"""Shared dialect constants, index reconciliation, and DDL helpers for Sybase ADK stores."""

import logging
from typing import TYPE_CHECKING, Any, Final

from vertebra.extensions.sqlspec.adapters.sybase.core import (
    escape_sql_literal,
    quote_bracket_identifier,
    split_schema_and_table,
    sybase_row_value,
    sybase_table_ref,
)
from vertebra.extensions.sqlspec.adk._common import ADKSQLDialect, resolve_json_codecs
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "JSON_COLUMN_TYPE",
    "SYBASE_ADK_DIALECT",
    "SYBASE_ADK_EXTENSION_OPTIONS",
    "drop_if_exists_sql",
    "existing_index_names_async",
    "existing_index_names_sync",
    "missing_index_ddls",
    "resolve_sybase_json_codecs",
    "wrap_create_table_sql",
)

SYBASE_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="limit_offset", metadata_key_column="[key]")
SYBASE_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})
JSON_COLUMN_TYPE: Final[str] = "TEXT"

_SYBASE_DEFAULT_SCHEMA: Final[str] = "dbo"
_logger = logging.getLogger(__name__)


def resolve_sybase_json_codecs(config: Any) -> tuple[Any, Any]:
    """Resolve JSON serializer and deserializer callables for Sybase ADK stores."""
    serializer, deserializer = resolve_json_codecs(config)
    if serializer is not None or deserializer is not None:
        return serializer or encode_json, deserializer or decode_json
    statement_config = getattr(config, "statement_config", None)
    param_cfg = getattr(statement_config, "parameter_config", None)
    return (
        getattr(param_cfg, "json_serializer", None) or encode_json,
        getattr(param_cfg, "json_deserializer", None) or decode_json,
    )


def wrap_create_table_sql(table_name: str, create_sql: str) -> str:
    """Wrap an ASE ``CREATE TABLE`` statement inside an idempotent ``IF OBJECT_ID`` guard."""
    ref = sybase_table_ref(table_name)
    return f"IF OBJECT_ID('{escape_sql_literal(ref)}') IS NULL EXECUTE('{escape_sql_literal(create_sql)}')"


def drop_if_exists_sql(table_name: str) -> str:
    """Build an idempotent SAP ASE ``DROP TABLE`` statement guarded by ``OBJECT_ID``."""
    ref = sybase_table_ref(table_name)
    return f"IF OBJECT_ID('{escape_sql_literal(ref)}') IS NOT NULL DROP TABLE {ref}"


def missing_index_ddls(index_specs: "Sequence[tuple[str, str, str]]", existing: set[str]) -> list[str]:
    """Return ``CREATE INDEX`` statements for index specs not present in ``existing``."""
    return [
        _create_index_sql(idx_table, idx_name, cols)
        for idx_name, idx_table, cols in index_specs
        if _bare_index_name(idx_name) not in existing
    ]


def existing_index_names_sync(driver: Any, index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    """Inspect existing SAP ASE index names synchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = dd.get_indexes(driver, schema=schema_name)
        except Exception:
            _logger.debug("Sync Sybase index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


async def existing_index_names_async(driver: Any, index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    """Inspect existing SAP ASE index names asynchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = await dd.get_indexes(driver, schema=schema_name)
        except Exception:
            _logger.debug("Async Sybase index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


def _bare_index_name(name: str) -> str:
    return name.rsplit(".", 1)[-1].casefold()


def _index_schemas(index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    return {split_schema_and_table(tbl)[0] for _, tbl, _ in index_specs} or {_SYBASE_DEFAULT_SCHEMA}


def _collect_index_names(rows: "Sequence[Any]", existing: set[str]) -> None:
    for row in rows:
        idx_name = sybase_row_value(row, "index_name")
        if idx_name:
            existing.add(_bare_index_name(str(idx_name)))


def _create_index_sql(table: str, index_name: str, columns: str) -> str:
    return f"CREATE INDEX {quote_bracket_identifier(index_name)} ON {sybase_table_ref(table)} ({columns})"
