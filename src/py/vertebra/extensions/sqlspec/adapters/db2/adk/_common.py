"""Shared dialect, JSON codec, index reconciliation, and DDL helpers for IBM Db2 ADK stores."""

import logging
from typing import TYPE_CHECKING, Any, Final

from vertebra.extensions.sqlspec.adapters.db2.core import (
    db2_naive_utc,
    db2_row_value,
    db2_table_ref,
    escape_sql_literal,
    quote_db2_identifier,
    split_db2_table_name,
)
from vertebra.extensions.sqlspec.adk import resolve_json_codecs
from vertebra.extensions.sqlspec.adk._common import ADKSQLDialect
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "DB2_ADK_DIALECT",
    "DB2_ADK_EXTENSION_OPTIONS",
    "JSON_COLUMN_TYPE",
    "create_table_if_not_exists_sql",
    "db2_naive_utc",
    "drop_if_exists_sql",
    "existing_index_names_async",
    "existing_index_names_sync",
    "missing_index_ddls",
    "resolve_db2_json_codecs",
)

DB2_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="offset_fetch")
DB2_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset({"memory_retention_days"})
JSON_COLUMN_TYPE: Final[str] = "CLOB(1M)"

_logger = logging.getLogger(__name__)


def resolve_db2_json_codecs(config: Any) -> tuple[Any, Any]:
    """Resolve JSON serializer and deserializer callables for IBM Db2 ADK stores."""
    serializer, deserializer = resolve_json_codecs(config)
    if serializer is not None or deserializer is not None:
        return serializer or encode_json, deserializer or decode_json
    statement_config = getattr(config, "statement_config", None)
    param_cfg = getattr(statement_config, "parameter_config", None)
    return (
        getattr(param_cfg, "json_serializer", None) or encode_json,
        getattr(param_cfg, "json_deserializer", None) or decode_json,
    )


def create_table_if_not_exists_sql(ddl: str) -> str:
    """Wrap a Db2 ``CREATE TABLE`` statement inside a SQLSTATE ``42710`` continue handler."""
    return (
        "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42710' BEGIN END; "
        f"EXECUTE IMMEDIATE '{escape_sql_literal(ddl)}'; END"
    )


def drop_if_exists_sql(table: str) -> str:
    """Build an idempotent Db2 ``DROP TABLE`` statement guarded by SQLSTATE ``42704``."""
    ref = db2_table_ref(table)
    return (
        "BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '42704' BEGIN END; "
        f"EXECUTE IMMEDIATE 'DROP TABLE {escape_sql_literal(ref)}'; END"
    )


def missing_index_ddls(index_specs: "Sequence[tuple[str, str, str]]", existing: set[str]) -> list[str]:
    """Return ``CREATE INDEX`` statements for index specs not present in ``existing``."""
    return [
        _create_index_sql(idx_table, idx_name, cols)
        for idx_name, idx_table, cols in index_specs
        if _bare_index_name(idx_name) not in existing
    ]


def existing_index_names_sync(driver: Any, index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    """Inspect existing IBM Db2 index names synchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = dd.get_indexes(driver) if schema_name is None else dd.get_indexes(driver, schema=schema_name)
        except Exception:
            _logger.debug("Sync DB2 index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


async def existing_index_names_async(driver: Any, index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    """Inspect existing IBM Db2 index names asynchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = (
                await dd.get_indexes(driver)
                if schema_name is None
                else await dd.get_indexes(driver, schema=schema_name)
            )
        except Exception:
            _logger.debug("Async DB2 index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


def _bare_index_name(name: str) -> str:
    return name.rsplit(".", 1)[-1].upper()


def _index_schemas(index_specs: "Sequence[tuple[str, str, str]]") -> list[str | None]:
    schemas: list[str | None] = []
    seen: set[str | None] = set()
    for _, tbl, _ in index_specs:
        schema_name, _ = split_db2_table_name(tbl)
        if schema_name not in seen:
            seen.add(schema_name)
            schemas.append(schema_name)
    return schemas or [None]


def _collect_index_names(rows: "Sequence[Any]", existing: set[str]) -> None:
    for row in rows:
        idx_name = db2_row_value(row, "index_name")
        if idx_name:
            existing.add(_bare_index_name(str(idx_name)))


def _create_index_sql(table: str, index_name: str, columns: str) -> str:
    schema_name, _ = split_db2_table_name(table)
    quoted_index = quote_db2_identifier(index_name.upper())
    index_ref = f"{quote_db2_identifier(schema_name)}.{quoted_index}" if schema_name is not None else quoted_index
    return f"CREATE INDEX {index_ref} ON {db2_table_ref(table)} ({columns})"
