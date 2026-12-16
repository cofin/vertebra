"""Shared JSON type detection, index reconciliation, and DDL helpers for MSSQL ADK stores."""

import logging
from typing import TYPE_CHECKING, Any, Final

from vertebra.extensions.sqlspec.adapters.mssql.core import (
    escape_sql_literal,
    mssql_row_value,
    mssql_table_ref,
    quote_bracket_identifier,
    split_schema_and_table,
)
from vertebra.extensions.sqlspec.adk import adk_settings, resolve_json_codecs
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from collections.abc import Sequence

from vertebra.extensions.sqlspec.adk._common import ADKSQLDialect

__all__ = (
    "JSON_FALLBACK_TYPE",
    "MSSQL_ADK_DIALECT",
    "MSSQL_ADK_EXTENSION_OPTIONS",
    "detect_json_type_async",
    "detect_json_type_sync",
    "drop_if_exists_sql",
    "existing_index_names_async",
    "existing_index_names_sync",
    "missing_index_ddls",
    "resolve_json_init",
    "resolve_mssql_json_codecs",
    "resolve_vector_config",
)

MSSQL_ADK_DIALECT: Final = ADKSQLDialect("qmark", limit_style="tsql_offset_fetch", metadata_key_column="[key]")

JSON_FALLBACK_TYPE: Final[str] = "NVARCHAR(MAX)"
_logger = logging.getLogger(__name__)
MSSQL_ADK_EXTENSION_OPTIONS: Final[frozenset[str]] = frozenset(
    {
        "json_type",
        "memory_retention_days",
        "native_json",
        "use_fts",
        "vector_dimensions",
        "vector_distance_type",
    }
)
_MAX_VECTOR_DIMENSIONS: Final[int] = 1998
_VECTOR_DISTANCE_TYPES: Final[frozenset[str]] = frozenset({"cosine", "euclidean", "dot"})


def resolve_vector_config(config: Any) -> tuple[int | None, str]:
    """Resolve and validate ``(vector_dimensions, vector_distance_type)`` from ADK config."""
    adk_cfg = adk_settings(config)
    raw_dimensions = adk_cfg.get("vector_dimensions")
    dimensions: int | None = None
    if raw_dimensions is not None:
        if (
            isinstance(raw_dimensions, bool)
            or not isinstance(raw_dimensions, int)
            or raw_dimensions <= 0
            or raw_dimensions > _MAX_VECTOR_DIMENSIONS
        ):
            msg = (
                f"MSSQL ADK vector_dimensions must be an integer between 1 and {_MAX_VECTOR_DIMENSIONS}, "
                f"got {raw_dimensions!r}"
            )
            raise ImproperConfigurationError(msg)
        dimensions = raw_dimensions

    raw_metric = adk_cfg.get("vector_distance_type")
    if raw_metric is None:
        return dimensions, "cosine"
    if not isinstance(raw_metric, str) or not raw_metric.strip():
        msg = f"Unsupported MSSQL ADK vector_distance_type: {raw_metric!r}; expected 'cosine', 'euclidean', or 'dot'"
        raise ImproperConfigurationError(msg)
    normalized_metric = raw_metric.strip().lower()
    if normalized_metric not in _VECTOR_DISTANCE_TYPES:
        msg = f"Unsupported MSSQL ADK vector_distance_type: {raw_metric!r}; expected 'cosine', 'euclidean', or 'dot'"
        raise ImproperConfigurationError(msg)
    return dimensions, normalized_metric


def resolve_json_init(config: Any) -> tuple[bool | None, str | None]:
    """Resolve initial ``(native_json, json_column_type)`` settings from ADK config."""
    adk_cfg = adk_settings(config)
    raw_native = adk_cfg.get("native_json")
    native_json: bool | None = raw_native if isinstance(raw_native, bool) else None
    raw_json_type = adk_cfg.get("json_type")
    if isinstance(raw_json_type, str) and raw_json_type.strip():
        normalized = raw_json_type.strip().upper()
        if normalized == _JSON_NATIVE_TYPE:
            return native_json, _JSON_NATIVE_TYPE
        if normalized in {JSON_FALLBACK_TYPE, "NVARCHAR", "TEXT"}:
            return native_json, JSON_FALLBACK_TYPE
        msg = f"Unsupported MSSQL ADK json_type: {raw_json_type!r}; expected 'JSON' or 'NVARCHAR(MAX)'"
        raise ImproperConfigurationError(msg)
    return native_json, _configured_json_type(native_json)


def resolve_mssql_json_codecs(config: Any) -> tuple[Any, Any]:
    """Resolve JSON serializer and deserializer callables for MSSQL ADK stores."""
    serializer, deserializer = resolve_json_codecs(config)
    if serializer is not None or deserializer is not None:
        return serializer or encode_json, deserializer or decode_json
    statement_config = getattr(config, "statement_config", None)
    param_cfg = getattr(statement_config, "parameter_config", None)
    return (
        getattr(param_cfg, "json_serializer", None) or encode_json,
        getattr(param_cfg, "json_deserializer", None) or decode_json,
    )


def missing_index_ddls(index_specs: "Sequence[tuple[str, str, str]]", existing: set[str]) -> list[str]:
    """Return ``CREATE INDEX`` statements for index specs not present in ``existing``."""
    return [
        _create_index_sql(idx_table, idx_name, cols)
        for idx_name, idx_table, cols in index_specs
        if _bare_index_name(idx_name) not in existing
    ]


def existing_index_names_sync(driver: Any, index_specs: list[tuple[str, str, str]]) -> set[str]:
    """Inspect existing SQL Server index names synchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = dd.get_indexes(driver, schema=schema_name)
        except Exception:
            _logger.debug("Sync MSSQL index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


async def existing_index_names_async(driver: Any, index_specs: list[tuple[str, str, str]]) -> set[str]:
    """Inspect existing SQL Server index names asynchronously via ``DataDictionary``."""
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return set()
    existing: set[str] = set()
    for schema_name in _index_schemas(index_specs):
        try:
            rows = await dd.get_indexes(driver, schema=schema_name)
        except Exception:
            _logger.debug("Async MSSQL index inspection failed for schema %r", schema_name, exc_info=True)
            rows = []
        _collect_index_names(rows, existing)
    return existing


def detect_json_type_sync(driver: Any, native_json: bool | None) -> str:
    """Detect whether to use native ``JSON`` or ``NVARCHAR(MAX)`` synchronously."""
    configured = _configured_json_type(native_json)
    if configured is not None:
        return configured
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return JSON_FALLBACK_TYPE
    try:
        version_info = dd.get_version(driver)
    except Exception:
        _logger.debug("Sync MSSQL version detection failed", exc_info=True)
        return JSON_FALLBACK_TYPE
    return _json_type_from_version(version_info)


async def detect_json_type_async(driver: Any, native_json: bool | None) -> str:
    """Detect whether to use native ``JSON`` or ``NVARCHAR(MAX)`` asynchronously."""
    configured = _configured_json_type(native_json)
    if configured is not None:
        return configured
    dd = getattr(driver, "data_dictionary", None)
    if dd is None:
        return JSON_FALLBACK_TYPE
    try:
        version_info = await dd.get_version(driver)
    except Exception:
        _logger.debug("Async MSSQL version detection failed", exc_info=True)
        return JSON_FALLBACK_TYPE
    return _json_type_from_version(version_info)


def drop_if_exists_sql(table: str) -> str:
    """Build an idempotent T-SQL ``DROP TABLE`` statement guarded by ``OBJECT_ID``."""
    ref = mssql_table_ref(table)
    return f"IF OBJECT_ID(N'{escape_sql_literal(ref)}', N'U') IS NOT NULL DROP TABLE {ref};"


_MSSQL_DEFAULT_SCHEMA: Final[str] = "dbo"
_JSON_NATIVE_TYPE: Final[str] = "JSON"


def _configured_json_type(native_json: bool | None) -> str | None:
    if native_json is True:
        return _JSON_NATIVE_TYPE
    if native_json is False:
        return JSON_FALLBACK_TYPE
    return None


def _bare_index_name(name: str) -> str:
    return name.rsplit(".", 1)[-1].casefold()


def _index_schemas(index_specs: "Sequence[tuple[str, str, str]]") -> set[str]:
    return {split_schema_and_table(tbl)[0] for _, tbl, _ in index_specs} or {_MSSQL_DEFAULT_SCHEMA}


def _collect_index_names(rows: "Sequence[Any]", existing: set[str]) -> None:
    for row in rows:
        idx_name = mssql_row_value(row, "index_name")
        if idx_name:
            existing.add(_bare_index_name(str(idx_name)))


def _json_type_from_version(version_info: Any) -> str:
    if (
        version_info is not None
        and callable(getattr(version_info, "supports_native_json", None))
        and version_info.supports_native_json()
    ):
        return _JSON_NATIVE_TYPE
    return JSON_FALLBACK_TYPE


def _create_index_sql(table: str, index_name: str, columns: str) -> str:
    return f"CREATE INDEX {quote_bracket_identifier(index_name)} ON {mssql_table_ref(table)} ({columns})"
