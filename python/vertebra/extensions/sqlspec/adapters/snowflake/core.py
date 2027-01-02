"""Snowflake SQL SQLSpec core statement compilation, identifier, and error helpers."""

from collections.abc import Callable, Mapping
from typing import Any, Final

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
)
from sqlspec.core.type_converter import build_uuid_coercions
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    IntegrityError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier

from vertebra.db.adapters.snowflake.config import SnowflakeConfig
from vertebra.db.driver import (
    ConnectionFailure,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.db.driver import (
    OperationalError as DriverOperationalError,
)
from vertebra.extensions.sqlspec.statement import (
    DeclaredJsonCoercer,
    build_cached_statement_config,
    coerce_declared_json,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "build_connection_config",
    "build_snowflake_schema_target",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "is_snowflake_table_missing",
    "map_snowflake_exception",
    "qualify_snowflake_table",
    "quote_snowflake_identifier",
    "snowflake_row_value",
    "split_snowflake_table_name",
)

_SNOWFLAKE_ALIAS_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("username", "user"),
    ("private_key", "private_key_pem"),
    ("private_key_file", "private_key_path"),
)
_DROPPED_CONNECTION_KEYS: Final[tuple[str, ...]] = ("share_pool", "min_size", "max_size", "driver")
_TABLE_MISSING_MARKERS: Final[tuple[str, ...]] = (
    "002003",
    "42s02",
    "does not exist or not authorized",
    "object does not exist",
    "table does not exist",
)
_SYNTAX_400_MARKERS: Final[tuple[str, ...]] = ("syntax error", "unexpected", "parse", "compilation error")
_MAX_IDENTIFIER_PARTS: Final[int] = 3


def driver_profile() -> DriverParameterProfile:
    """Build the Snowflake SQL parameter profile targeting ``ParameterStyle.QMARK``."""
    return DriverParameterProfile(
        name="vertebra_snowflake",
        default_style=ParameterStyle.QMARK,
        supported_styles={
            ParameterStyle.QMARK,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_PYFORMAT,
            ParameterStyle.NUMERIC,
        },
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=False,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=build_uuid_coercions(native=False),
        default_dialect="snowflake",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``snowflake`` statement configuration with optional JSON codecs."""
    coercer = coerce_declared_json if json_serializer is None else DeclaredJsonCoercer(json_serializer)
    return build_cached_statement_config(
        "snowflake",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
        declared_json_coercer=coercer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default Snowflake ``StatementConfig``."""
    return build_statement_config()


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> SnowflakeConfig:
    """Build an immutable ``SnowflakeConfig`` from SQLSpec connection settings and URLs."""
    _ = driver_features
    merged: dict[str, Any] = {}
    if isinstance(connection_config, Mapping):
        merged.update(connection_config)
    if isinstance(overrides, Mapping):
        merged.update(overrides)

    if "extra" in merged:
        raw_extra = merged.pop("extra")
        if raw_extra is not None:
            if not isinstance(raw_extra, Mapping):
                msg = "Snowflake 'extra' parameter must be a mapping"
                raise ImproperConfigurationError(msg)
            for extra_key, extra_val in raw_extra.items():
                merged.setdefault(str(extra_key), extra_val)

    for alias, target in _SNOWFLAKE_ALIAS_MAP:
        if alias in merged:
            alias_val = merged.pop(alias)
            if target not in merged:
                merged[target] = alias_val

    raw_url = merged.pop("url", None)
    raw_dsn = merged.pop("dsn", None)
    url = raw_url or raw_dsn

    for dropped_key in _DROPPED_CONNECTION_KEYS:
        merged.pop(dropped_key, None)

    raw_ca_pem = merged.get("ca_pem")
    if isinstance(raw_ca_pem, str):
        merged["ca_pem"] = raw_ca_pem.encode("utf-8")

    allowed_fields = set(SnowflakeConfig.__struct_fields__)
    unknown_keys = sorted(k for k in merged if k not in allowed_fields)
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported Snowflake pool/connection parameter(s): {joined}"
        raise ImproperConfigurationError(msg)

    cfg_kwargs = dict(merged)
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return SnowflakeConfig.from_url(url.strip(), **cfg_kwargs)
    return SnowflakeConfig(**cfg_kwargs)


def quote_snowflake_identifier(identifier: str) -> str:
    """Quote a Snowflake SQL identifier or dotted path using ANSI double quotes per segment."""
    if _contains_control_chars(identifier):
        msg = f"Invalid Snowflake identifier containing control characters: {identifier!r}"
        raise ImproperConfigurationError(msg)
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Snowflake identifier must not be empty"
        raise ImproperConfigurationError(msg)
    if _has_empty_unquoted_segment(cleaned):
        msg = f"Invalid Snowflake identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=False)
    if not parts or any(not part.strip() for part in parts):
        msg = f"Invalid Snowflake identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    return ".".join(f'"{part.replace(chr(34), chr(34) * 2)}"' for part in parts)


def split_snowflake_table_name(identifier: str) -> tuple[str | None, str | None, str]:
    """Split a 1-, 2-, or 3-part Snowflake table name into ``(database, schema, table)``."""
    if _contains_control_chars(identifier):
        msg = f"Invalid Snowflake table identifier containing control characters: {identifier!r}"
        raise ImproperConfigurationError(msg)
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Snowflake table name must not be empty"
        raise ImproperConfigurationError(msg)
    if _has_empty_unquoted_segment(cleaned):
        msg = f"Invalid Snowflake table identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=False)
    if not parts or len(parts) > _MAX_IDENTIFIER_PARTS or any(not part.strip() for part in parts):
        msg = f"Snowflake table identifier must have 1 to 3 parts, got {identifier!r}"
        raise ImproperConfigurationError(msg)
    if len(parts) == 1:
        return None, None, parts[0]
    if len(parts) == 2:
        return None, parts[0], parts[1]
    return parts[0], parts[1], parts[2]


def build_snowflake_schema_target(
    qualified_table: str,
    ddl: str,
    *,
    dialect: str = "snowflake",
) -> SchemaTarget:
    """Build a ``SchemaTarget`` preserving ``database.schema`` for 3-part Snowflake tables."""
    target = SchemaTarget.from_ddl(qualified_table, ddl, dialect=dialect)
    database, schema, _ = split_snowflake_table_name(qualified_table)
    if database is not None and schema is not None:
        return SchemaTarget(
            table_name=target.table_name,
            create_table=target.create_table,
            schema=f"{database}.{schema}",
            create_statement=target.create_statement,
            constraint_columns=target.constraint_columns,
            unsafe_add_columns=target.unsafe_add_columns,
        )
    return target


def qualify_snowflake_table(config: Any, table_name: str) -> str:
    """Return a double-quoted Snowflake table reference inheriting database/schema defaults from ``config``."""
    database, schema, table = split_snowflake_table_name(table_name)
    source = getattr(config, "driver_config", config)
    if isinstance(source, Mapping):
        default_database = source.get("database")
        default_schema = source.get("schema")
    else:
        default_database = getattr(source, "database", None)
        default_schema = getattr(source, "schema", None)

    if database is None and isinstance(default_database, str) and default_database.strip():
        database = default_database.strip()
    if schema is None and isinstance(default_schema, str) and default_schema.strip():
        schema = default_schema.strip()

    if database is not None and schema is not None:
        segments: tuple[str, ...] = (database, schema, table)
    elif schema is not None:
        segments = (schema, table)
    else:
        segments = (table,)
    return ".".join(f'"{segment.replace(chr(34), chr(34) * 2)}"' for segment in segments)


def snowflake_row_value(row: Any, column: str, index: int = 0) -> Any:
    """Extract a field from a mapping, sequence, or object row with case-insensitive fallback."""
    if isinstance(row, Mapping):
        if column in row:
            return row[column]
        upper_col = column.upper()
        if upper_col in row:
            return row[upper_col]
        lower_col = column.lower()
        for key, value in row.items():
            if str(key).lower() == lower_col:
                return value
        return None
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, column, None)


def is_snowflake_table_missing(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` reports a missing Snowflake table or view."""
    sqlstate = getattr(exc, "sqlstate", None)
    error_code = getattr(exc, "error_code", None)
    combined = f"{sqlstate or ''} {error_code or ''} {exc}".lower()
    return any(marker in combined for marker in _TABLE_MISSING_MARKERS)


def map_snowflake_exception(exc: BaseException) -> Exception | None:
    """Map Snowflake REST v2, SQLSTATE, and native Vertebra errors to SQLSpec exceptions."""
    if isinstance(exc, SQLSpecError):
        return None
    if isinstance(exc, NotSupportedError):
        return DialectNotSupportedError(f"Snowflake operation not supported. Original error: {exc}")
    if isinstance(exc, QueryCancelledError):
        return OperationCancelledError(f"Snowflake query cancelled. Original error: {exc}")
    if isinstance(exc, SerializationFailure):
        return SerializationConflictError(f"Snowflake serialization conflict. Original error: {exc}")
    if isinstance(exc, ConnectionFailure):
        return DatabaseConnectionError(f"Snowflake connection failure. Original error: {exc}")

    error_code = _extract_error_code(exc)
    if error_code is not None:
        mapped_code = _map_snowflake_code(error_code, exc)
        if mapped_code is not None:
            return mapped_code

    sqlstate = _extract_sqlstate(exc)
    if sqlstate is not None:
        mapped_state = _map_sqlstate(sqlstate, exc)
        if mapped_state is not None:
            return mapped_state

    upper_msg = str(exc).upper()
    if isinstance(exc, DriverOperationalError) and ("TIMEOUT" in upper_msg or "TIMED OUT" in upper_msg):
        return QueryTimeoutError(f"Snowflake query timeout. Original error: {exc}")
    if "001003" in upper_msg or "SQL COMPILATION ERROR" in upper_msg:
        return SQLParsingError(f"Snowflake SQL compilation error. Original error: {exc}")
    if "002003" in upper_msg or "DOES NOT EXIST OR NOT AUTHORIZED" in upper_msg:
        return NotFoundError(f"Snowflake object not found. Original error: {exc}")
    if "003001" in upper_msg or "INSUFFICIENT PRIVILEGES" in upper_msg:
        return PermissionDeniedError(f"Snowflake insufficient privileges. Original error: {exc}")
    if "000604" in upper_msg or "STATEMENT REACHED ITS STATEMENT OR WAREHOUSE TIMEOUT" in upper_msg:
        return QueryTimeoutError(f"Snowflake query timeout. Original error: {exc}")
    if "390112" in upper_msg or "390114" in upper_msg or "SESSION NO LONGER EXISTS" in upper_msg:
        return DatabaseConnectionError(f"Snowflake session expired. Original error: {exc}")

    status_code = _extract_http_status(exc)
    if status_code is not None:
        return _map_http_status(status_code, exc)
    return None


def _contains_control_chars(value: str) -> bool:
    """Return ``True`` when ``value`` contains ASCII NUL or control characters."""
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)


def _has_empty_unquoted_segment(identifier: str) -> bool:
    """Return ``True`` when ``identifier`` has an empty segment outside double quotes or an unclosed quote."""
    in_quotes = False
    segment_has_chars = False
    quoted_has_non_space = False
    index = 0
    length = len(identifier)
    while index < length:
        ch = identifier[index]
        if in_quotes:
            if ch == '"':
                if index + 1 < length and identifier[index + 1] == '"':
                    quoted_has_non_space = True
                    index += 2
                    continue
                in_quotes = False
                if quoted_has_non_space:
                    segment_has_chars = True
                index += 1
                continue
            if not ch.isspace():
                quoted_has_non_space = True
            index += 1
            continue
        if ch == ".":
            if not segment_has_chars:
                return True
            segment_has_chars = False
            index += 1
            continue
        if ch == '"' and not segment_has_chars:
            in_quotes = True
            quoted_has_non_space = False
            index += 1
            continue
        if not ch.isspace():
            segment_has_chars = True
        index += 1
    return in_quotes or not segment_has_chars


def _extract_sqlstate(exc: BaseException) -> str | None:
    """Extract an uppercase 5-character SQLSTATE from ``exc`` when present."""
    raw = getattr(exc, "sqlstate", None) or getattr(exc, "sql_state", None)
    if isinstance(raw, str):
        cleaned = raw.strip().upper()
        if cleaned:
            return cleaned
    return None


def _extract_error_code(exc: BaseException) -> str | None:
    """Extract a Snowflake vendor error code from ``exc`` when present."""
    for attr in ("error_code", "errno", "vendor_code"):
        raw = getattr(exc, attr, None)
        if isinstance(raw, int) and not isinstance(raw, bool):
            return f"{raw:06d}"
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def _map_sqlstate(sqlstate: str, exc: BaseException) -> SQLSpecError | None:
    """Map standard SQLSTATE codes returned by Snowflake to SQLSpec exceptions."""
    if sqlstate == "23505":
        return UniqueViolationError(f"Snowflake unique violation. Original error: {exc}")
    if sqlstate == "23503":
        return ForeignKeyViolationError(f"Snowflake foreign key violation. Original error: {exc}")
    if sqlstate == "23502":
        return NotNullViolationError(f"Snowflake not-null violation. Original error: {exc}")
    if sqlstate in {"23513", "23514"}:
        return CheckViolationError(f"Snowflake check constraint violation. Original error: {exc}")
    if sqlstate == "42S02":
        return NotFoundError(f"Snowflake object not found. Original error: {exc}")
    if sqlstate == "42000":
        return SQLParsingError(f"Snowflake SQL syntax or access error. Original error: {exc}")
    if sqlstate in {"HYT00", "HYT01"}:
        return QueryTimeoutError(f"Snowflake statement timed out. Original error: {exc}")
    if sqlstate == "57014":
        return OperationCancelledError(f"Snowflake statement cancelled or timed out. Original error: {exc}")
    if sqlstate.startswith("08"):
        return DatabaseConnectionError(f"Snowflake connection error. Original error: {exc}")
    if sqlstate.startswith("28"):
        return PermissionDeniedError(f"Snowflake authentication or authorization failure. Original error: {exc}")
    if sqlstate.startswith("22"):
        return DataError(f"Snowflake data error. Original error: {exc}")
    return None


def _map_snowflake_code(code: str, exc: BaseException) -> SQLSpecError | None:
    """Map Snowflake numeric error codes to SQLSpec exceptions."""
    if code == "001003":
        return SQLParsingError(f"Snowflake syntax error. Original error: {exc}")
    if code == "002003":
        return NotFoundError(f"Snowflake object not found. Original error: {exc}")
    if code == "003001":
        return PermissionDeniedError(f"Snowflake permission denied. Original error: {exc}")
    if code == "000604":
        return QueryTimeoutError(f"Snowflake statement timeout. Original error: {exc}")
    if code == "100072":
        return NotNullViolationError(f"Snowflake NULL value in non-nullable column. Original error: {exc}")
    if code in {"390112", "390114"}:
        return DatabaseConnectionError(f"Snowflake session expired. Original error: {exc}")
    return None


def _extract_http_status(exc: BaseException) -> int | None:
    """Extract an integer HTTP status code from exception attributes when present."""
    for attr in ("status_code", "http_status"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and not isinstance(val, bool):
            return val
    return None


def _map_http_status(status_code: int, exc: BaseException) -> SQLSpecError | None:
    """Map an HTTP status code from Snowflake REST APIs to a SQLSpec exception."""
    if status_code in {401, 403}:
        return PermissionDeniedError(f"Snowflake HTTP {status_code}: permission denied. Original error: {exc}")
    if status_code == 404:
        return NotFoundError(f"Snowflake HTTP 404: resource not found. Original error: {exc}")
    if status_code in {408, 504}:
        return QueryTimeoutError(f"Snowflake HTTP {status_code}: request timeout. Original error: {exc}")
    if status_code == 409:
        return IntegrityError(f"Snowflake HTTP 409: conflict. Original error: {exc}")
    if status_code == 429:
        return OperationalError(f"Snowflake HTTP 429: rate limited. Original error: {exc}")
    if status_code in {400, 422}:
        lower = str(exc).lower()
        if any(marker in lower for marker in _SYNTAX_400_MARKERS):
            return SQLParsingError(f"Snowflake HTTP {status_code}: SQL parsing error. Original error: {exc}")
        return DataError(f"Snowflake HTTP {status_code}: bad request. Original error: {exc}")
    return None
