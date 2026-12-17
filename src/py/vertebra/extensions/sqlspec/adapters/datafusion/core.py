"""Apache DataFusion SQLSpec core statement configuration, config normalization, and error helpers."""

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from sqlspec.core import DriverParameterProfile, ParameterStyle, StatementConfig
from sqlspec.exceptions import (
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    NotFoundError,
    OperationCancelledError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)
from sqlspec.utils.text import quote_identifier, split_qualified_identifier
from sqlspec.utils.type_converters import build_decimal_converter, build_uuid_coercions, time_iso_convert

from vertebra.db.adapters.datafusion.config import DataFusionConfig, TableRegistration
from vertebra.db.adapters.datafusion.core import DataFusionCore
from vertebra.db.driver import ConnectionFailure, NotSupportedError, QueryCancelledError, SerializationFailure
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

if TYPE_CHECKING:
    from vertebra.db.adapters.datafusion.driver import DataFusionEngine

__all__ = (
    "build_connection_config",
    "build_statement_config",
    "coerce_table_registrations",
    "datafusion_ensure_utc",
    "datafusion_json_dict",
    "datafusion_row_value",
    "default_statement_config",
    "driver_profile",
    "enable_information_schema",
    "escape_sql_literal",
    "is_datafusion_table_missing",
    "map_datafusion_exception",
    "quote_datafusion_identifier",
    "split_schema_and_table",
)

_TIME_TO_ISO = time_iso_convert
_DECIMAL_TO_STRING = build_decimal_converter(mode="string")
_IGNORED_CONNECTION_KEYS: Final[frozenset[str]] = frozenset({"share_pool", "min_size", "max_size", "driver"})
_VALID_TABLE_FORMATS: Final[frozenset[str]] = frozenset(
    {"parquet", "vortex", "arrow", "csv", "ndjson", "duckdb", "postgres", "oracle", "bigquery", "spanner"}
)
_SUFFIX_FORMAT_MAP: Final[dict[str, Literal["parquet", "csv", "ndjson", "arrow"]]] = {
    ".parquet": "parquet",
    ".pq": "parquet",
    ".csv": "csv",
    ".tsv": "csv",
    ".ndjson": "ndjson",
    ".jsonl": "ndjson",
    ".json": "ndjson",
    ".arrow": "arrow",
    ".ipc": "arrow",
    ".feather": "arrow",
}


def _identity(value: Any) -> Any:
    return value


def driver_profile() -> DriverParameterProfile:
    """Create the Apache DataFusion `DriverParameterProfile` using `$1` over PostgreSQL AST parsing."""
    return DriverParameterProfile(
        name="vertebra_datafusion",
        default_style=ParameterStyle.NUMERIC,
        supported_styles={
            ParameterStyle.NUMERIC,
            ParameterStyle.QMARK,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_DOLLAR,
            ParameterStyle.NAMED_PYFORMAT,
        },
        default_execution_style=ParameterStyle.NUMERIC,
        supported_execution_styles={ParameterStyle.NUMERIC},
        has_native_list_expansion=False,
        preserve_parameter_format=False,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions={
            bool: _identity,
            datetime: _TIME_TO_ISO,
            date: _TIME_TO_ISO,
            Decimal: _DECIMAL_TO_STRING,
            **build_uuid_coercions(),
        },
        default_dialect="postgres",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Construct an isolated DataFusion `StatementConfig` targeting SQLGlot dialect `'postgres'`."""
    return build_cached_statement_config(
        "postgres",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default DataFusion `StatementConfig`."""
    return build_statement_config()


def build_connection_config(
    *,
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> DataFusionConfig:
    """Translate SQLSpec connection settings into a Vertebra `DataFusionConfig`."""
    raw: dict[str, Any] = dict(connection_config or {})
    if overrides:
        raw.update({k: v for k, v in overrides.items() if v is not None})

    nested_extra = raw.pop("extra", None)
    if nested_extra is not None:
        if not isinstance(nested_extra, Mapping):
            msg = f"DataFusion 'extra' must be a mapping, got {type(nested_extra).__name__}"
            raise ImproperConfigurationError(msg)
        for key, value in nested_extra.items():
            if value is not None:
                raw.setdefault(str(key), value)

    raw_url = raw.pop("url", None)
    raw_dsn = raw.pop("dsn", None)
    resolved_url = raw_url if raw_url is not None else raw_dsn

    for ignored in _IGNORED_CONNECTION_KEYS:
        raw.pop(ignored, None)

    allowed_fields = frozenset(DataFusionConfig.__struct_fields__)
    unknown = sorted(key for key in raw if key not in allowed_fields)
    if unknown:
        msg = f"Unsupported DataFusion pool/connection parameter(s): {', '.join(unknown)}"
        raise ImproperConfigurationError(msg)

    if isinstance(resolved_url, str) and resolved_url.strip():
        return DataFusionConfig.from_url(resolved_url.strip(), **raw)
    if resolved_url is not None and not isinstance(resolved_url, str):
        msg = f"DataFusion URL must be a string, got {type(resolved_url).__name__}"
        raise ImproperConfigurationError(msg)
    return DataFusionConfig(**raw)


def enable_information_schema(engine: "DataFusionEngine") -> None:
    """Enable DataFusion's `information_schema` catalog on `engine`'s active `SessionContext`."""
    engine._ensure_context().sql("SET datafusion.catalog.information_schema = true").collect()


def coerce_table_registrations(
    tables: Sequence[TableRegistration | Mapping[str, Any]]
    | Mapping[str, str | TableRegistration | Mapping[str, Any]]
    | None,
) -> tuple[TableRegistration, ...]:
    """Normalize table registrations from mappings or sequences into validated `TableRegistration` structs."""
    if tables is None:
        return ()

    if isinstance(tables, Mapping):
        return tuple(_coerce_mapping_table_entry(str(name), entry) for name, entry in tables.items())

    raw_tables: Any = tables
    if isinstance(raw_tables, (str, bytes, bytearray)):
        msg = "DataFusion 'tables' must be a sequence or mapping of table registrations"
        raise ImproperConfigurationError(msg)

    return tuple(_coerce_sequence_table_entry(entry) for entry in tables)


def quote_datafusion_identifier(identifier: str) -> str:
    """Quote a DataFusion table or schema-qualified identifier safely with double quotes."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "DataFusion identifier must not be empty"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"')
    if not parts:
        msg = "DataFusion identifier must not be empty"
        raise ImproperConfigurationError(msg)
    return ".".join(quote_identifier(part) for part in parts)


def split_schema_and_table(identifier: str, *, default_schema: str = "public") -> tuple[str, str]:
    """Split an optionally qualified DataFusion table name into `(schema, bare_table)`."""
    parts = split_qualified_identifier(identifier.strip(), quote_chars='"')
    if len(parts) == 1:
        return default_schema, parts[0]
    if len(parts) == 2:
        return parts[0], parts[1]
    if not parts:
        msg = "DataFusion table name must not be empty"
        raise ImproperConfigurationError(msg)
    msg = f"DataFusion table name must have at most two parts (schema.table), got {identifier!r}"
    raise ImproperConfigurationError(msg)


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a DataFusion SQL string literal."""
    return value.replace("'", "''")


def datafusion_ensure_utc(value: datetime | str) -> datetime:
    """Coerce a naive/aware datetime or ISO-8601 string to a UTC-aware `datetime`."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def datafusion_json_dict(raw: Any, deserializer: Callable[[str], Any] = decode_json) -> dict[str, Any]:
    """Decode a DataFusion JSON column payload into a dictionary."""
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, (bytes, bytearray, memoryview)):
        raw = bytes(raw).decode("utf-8")
    if not isinstance(raw, str) or not raw:
        return {}
    parsed = deserializer(raw)
    return dict(parsed) if isinstance(parsed, Mapping) else {}


def datafusion_row_value(row: Any, column: str, index: int = 0) -> Any:
    """Extract a column from a mapping or tuple/sequence DataFusion row."""
    if isinstance(row, Mapping):
        if column in row:
            return row[column]
        col_lower = column.lower()
        for key, value in row.items():
            if str(key).lower() == col_lower:
                return value
        return None
    if isinstance(row, (tuple, list)):
        return row[index] if index < len(row) else None
    return getattr(row, column, None)


def is_datafusion_table_missing(exc: BaseException) -> bool:
    """Return True when `exc` indicates a missing DataFusion table or schema."""
    lower = str(exc).lower()
    if "table" in lower and ("not found" in lower or "does not exist" in lower or "doesn't exist" in lower):
        return True
    return "schema" in lower and "does not exist" in lower


def map_datafusion_exception(exc: BaseException) -> Exception | None:
    """Map native DataFusion and Vertebra errors onto the SQLSpec exception hierarchy."""
    if isinstance(exc, SQLSpecError):
        return None
    msg = str(exc)

    if isinstance(exc, NotSupportedError):
        return _attach_cause(DialectNotSupportedError(msg), exc)
    if isinstance(exc, QueryCancelledError):
        return _attach_cause(OperationCancelledError(msg), exc)
    if isinstance(exc, SerializationFailure):
        return _attach_cause(SerializationConflictError(msg), exc)
    if isinstance(exc, ConnectionFailure):
        return _attach_cause(DatabaseConnectionError(msg), exc)

    lower = msg.lower()
    if is_datafusion_table_missing(exc):
        return _attach_cause(NotFoundError(msg), exc)
    if (
        "sql parser error" in lower
        or "parser error" in lower
        or "invalid sql" in lower
        or "no field named" in lower
        or "schema error" in lower
    ):
        return _attach_cause(SQLParsingError(msg), exc)
    if "arrow error" in lower or "cannot cast" in lower or "type error" in lower:
        return _attach_cause(DataError(msg), exc)
    if "already exists" in lower:
        return _attach_cause(UniqueViolationError(msg), exc)
    if "not implemented" in lower or "unsupported" in lower:
        return _attach_cause(DialectNotSupportedError(msg), exc)
    if "cancelled" in lower:
        return _attach_cause(OperationCancelledError(msg), exc)
    return None


def _attach_cause(mapped: SQLSpecError, original: BaseException) -> SQLSpecError:
    mapped.__cause__ = original
    return mapped


def _infer_table_format(uri: str) -> Literal["parquet", "csv", "ndjson", "arrow"]:
    cleaned = uri.strip()
    if cleaned.lower().startswith("arrow://"):
        return "arrow"
    path_part = cleaned.split("?", 1)[0].split("#", 1)[0]
    suffix = Path(path_part).suffix.lower()
    return _SUFFIX_FORMAT_MAP.get(suffix, "parquet")


def _validate_registration(reg: TableRegistration) -> TableRegistration:
    if not reg.name.strip():
        msg = "DataFusion table registration 'name' must not be empty"
        raise ImproperConfigurationError(msg)
    if not reg.uri.strip():
        msg = f"DataFusion table registration {reg.name!r} 'uri' must not be empty"
        raise ImproperConfigurationError(msg)
    if reg.format not in _VALID_TABLE_FORMATS:
        msg = f"Unsupported DataFusion source format {reg.format!r} for table {reg.name!r}"
        raise ImproperConfigurationError(msg)
    if reg.format in ("parquet", "csv", "ndjson"):
        DataFusionCore.validate_table_registration(reg)
    return reg


def _coerce_mapping_table_entry(name: str, entry: Any) -> TableRegistration:
    if isinstance(entry, TableRegistration):
        reg = entry if entry.name == name else TableRegistration(name=name, uri=entry.uri, format=entry.format)
        return _validate_registration(reg)
    if isinstance(entry, str):
        fmt = _infer_table_format(entry)
        return _validate_registration(TableRegistration(name=name, uri=entry, format=fmt))
    if isinstance(entry, Mapping):
        raw_uri = entry.get("uri")
        if not isinstance(raw_uri, str) or not raw_uri.strip():
            msg = f"DataFusion table registration {name!r} requires a non-empty string 'uri'"
            raise ImproperConfigurationError(msg)
        resolved_name = str(entry.get("name") or name)
        raw_fmt = entry.get("format")
        fmt_str = str(raw_fmt).lower() if raw_fmt is not None else _infer_table_format(raw_uri)
        if fmt_str not in _VALID_TABLE_FORMATS:
            msg = f"Unsupported DataFusion source format {fmt_str!r} for table {resolved_name!r}"
            raise ImproperConfigurationError(msg)
        return _validate_registration(TableRegistration(name=resolved_name, uri=raw_uri, format=cast("Any", fmt_str)))
    msg = f"Unsupported DataFusion table registration entry for {name!r}: {type(entry).__name__}"
    raise ImproperConfigurationError(msg)


def _coerce_sequence_table_entry(entry: Any) -> TableRegistration:
    if isinstance(entry, TableRegistration):
        return _validate_registration(entry)
    if isinstance(entry, Mapping):
        raw_name = entry.get("name")
        if not isinstance(raw_name, str) or not raw_name.strip():
            msg = "DataFusion table registration mapping requires a non-empty string 'name'"
            raise ImproperConfigurationError(msg)
        return _coerce_mapping_table_entry(raw_name, entry)
    msg = f"Unsupported DataFusion table registration entry: {type(entry).__name__}"
    raise ImproperConfigurationError(msg)
