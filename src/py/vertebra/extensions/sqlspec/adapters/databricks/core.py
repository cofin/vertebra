"""Databricks SQL SQLSpec core statement compilation, identifier, and error helpers."""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Final, cast

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DialectNotSupportedError,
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
)
from sqlspec.migrations.schema import SchemaTarget
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_converters import build_uuid_coercions

from vertebra.db.adapters.databricks.config import DatabricksConfig
from vertebra.db.driver import (
    ConnectionFailure,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.extensions.sqlspec.storage import ObjectStoreBackend
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "build_connection_config",
    "build_databricks_schema_target",
    "build_statement_config",
    "databricks_ensure_utc",
    "databricks_json_dict",
    "databricks_row_value",
    "default_statement_config",
    "driver_profile",
    "is_databricks_table_missing",
    "map_databricks_exception",
    "qualify_databricks_table",
    "quote_databricks_identifier",
    "resolve_storage_backend",
    "split_databricks_table_name",
)

_DATABRICKS_ALIAS_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("server_hostname", "host"),
    ("access_token", "token"),
    ("credentials_provider", "token_provider"),
)
_DROPPED_CONNECTION_KEYS: Final[tuple[str, ...]] = ("share_pool", "min_size", "max_size", "driver")
_TABLE_MISSING_MARKERS: Final[tuple[str, ...]] = (
    "table_or_view_not_found",
    "cannot be found",
    "does not exist",
)
_ERROR_CLASS_MAP: Final[tuple[tuple[tuple[str, ...], type[SQLSpecError], str], ...]] = (
    (("PARSE_SYNTAX_ERROR", "SYNTAX_ERROR"), SQLParsingError, "SQL syntax error"),
    (("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND"), NotFoundError, "catalog object not found"),
    (("UNAUTHORIZED", "PERMISSION_DENIED"), PermissionDeniedError, "permission denied"),
    (("CONCURRENT_APPEND", "DELTA_CONCURRENT_"), SerializationConflictError, "Delta concurrency conflict"),
    (("CHECK_CONSTRAINT_VIOLATION",), CheckViolationError, "check constraint violation"),
    (("NOT_NULL_CONSTRAINT_VIOLATION",), NotNullViolationError, "not-null constraint violation"),
    (("INVALID_SESSION", "SESSION_EXPIRED"), DatabaseConnectionError, "session invalid or expired"),
    (("TIMEOUT", "TIMED_OUT"), QueryTimeoutError, "query timeout"),
)
_SYNTAX_400_MARKERS: Final[tuple[str, ...]] = ("syntax", "parse", "unexpected token", "mismatched input")
_MAX_IDENTIFIER_PARTS: Final[int] = 3


def driver_profile() -> DriverParameterProfile:
    """Build the Databricks SQL parameter profile targeting `ParameterStyle.QMARK`."""
    return DriverParameterProfile(
        name="vertebra_databricks",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON, ParameterStyle.NAMED_PYFORMAT},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=False,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=False,
        json_serializer_strategy="helper",
        custom_type_coercions=build_uuid_coercions(native=False),
        default_dialect="databricks",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``databricks`` statement configuration with optional JSON codecs."""
    return build_cached_statement_config(
        "databricks",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default Databricks `StatementConfig`."""
    return build_statement_config()


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> DatabricksConfig:
    """Build an immutable `DatabricksConfig` from SQLSpec connection settings and URLs."""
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
                msg = "Databricks 'extra' parameter must be a mapping"
                raise ImproperConfigurationError(msg)
            for extra_key, extra_val in raw_extra.items():
                merged.setdefault(str(extra_key), extra_val)

    for alias, target in _DATABRICKS_ALIAS_MAP:
        if alias in merged:
            alias_val = merged.pop(alias)
            if target not in merged:
                merged[target] = alias_val

    raw_url = merged.pop("url", None)
    raw_dsn = merged.pop("dsn", None)
    url = raw_url or raw_dsn

    for dropped_key in _DROPPED_CONNECTION_KEYS:
        merged.pop(dropped_key, None)

    allowed_fields = set(DatabricksConfig.__struct_fields__)
    unknown_keys = sorted(k for k in merged if k not in allowed_fields)
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported Databricks pool/connection parameter(s): {joined}"
        raise ImproperConfigurationError(msg)

    cfg_kwargs = dict(merged)
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return DatabricksConfig.from_url(url.strip(), **cfg_kwargs)
    return DatabricksConfig(**cfg_kwargs)


def _contains_control_chars(value: str) -> bool:
    """Return ``True`` when `value` contains ASCII NUL or control characters."""
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)


def _has_empty_unquoted_segment(identifier: str) -> bool:
    """Return ``True`` when `identifier` has an empty segment outside backtick quotes or an unclosed quote."""
    in_quotes = False
    segment_has_chars = False
    quoted_has_non_space = False
    index = 0
    length = len(identifier)
    while index < length:
        ch = identifier[index]
        if in_quotes:
            if ch == "`":
                if index + 1 < length and identifier[index + 1] == "`":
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
        if ch == "`" and not segment_has_chars:
            in_quotes = True
            quoted_has_non_space = False
            index += 1
            continue
        if not ch.isspace():
            segment_has_chars = True
        index += 1
    return in_quotes or not segment_has_chars


def quote_databricks_identifier(identifier: str) -> str:
    """Quote a Databricks SQL identifier or dotted path using backticks per segment."""
    if _contains_control_chars(identifier):
        msg = f"Invalid Databricks identifier containing control characters: {identifier!r}"
        raise ImproperConfigurationError(msg)
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Databricks identifier must not be empty"
        raise ImproperConfigurationError(msg)
    if _has_empty_unquoted_segment(cleaned):
        msg = f"Invalid Databricks identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars="`", allow_bracket_quotes=False)
    if not parts or any(not part.strip() for part in parts):
        msg = f"Invalid Databricks identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    return ".".join(f"`{part.replace('`', '``')}`" for part in parts)


def split_databricks_table_name(identifier: str) -> tuple[str | None, str | None, str]:
    """Split a 1-, 2-, or 3-part Databricks table name into ``(catalog, schema, table)``."""
    if _contains_control_chars(identifier):
        msg = f"Invalid Databricks table identifier containing control characters: {identifier!r}"
        raise ImproperConfigurationError(msg)
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Databricks table name must not be empty"
        raise ImproperConfigurationError(msg)
    if _has_empty_unquoted_segment(cleaned):
        msg = f"Invalid Databricks table identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars="`", allow_bracket_quotes=False)
    if not parts or len(parts) > _MAX_IDENTIFIER_PARTS or any(not part.strip() for part in parts):
        msg = f"Databricks table identifier must have 1 to 3 parts, got {identifier!r}"
        raise ImproperConfigurationError(msg)
    if len(parts) == 1:
        return None, None, parts[0]
    if len(parts) == 2:
        return None, parts[0], parts[1]
    return parts[0], parts[1], parts[2]


def build_databricks_schema_target(
    qualified_table: str,
    ddl: str,
    *,
    dialect: str = "databricks",
) -> SchemaTarget:
    """Build a ``SchemaTarget`` preserving ``catalog.schema`` for 3-part Unity Catalog tables."""
    target = SchemaTarget.from_ddl(qualified_table, ddl, dialect=dialect)
    catalog, schema, _ = split_databricks_table_name(qualified_table)
    if catalog is not None and schema is not None:
        return SchemaTarget(
            table_name=target.table_name,
            create_table=target.create_table,
            schema=f"{catalog}.{schema}",
            create_statement=target.create_statement,
            constraint_columns=target.constraint_columns,
            unsafe_add_columns=target.unsafe_add_columns,
        )
    return target


def qualify_databricks_table(config: Any, table_name: str) -> str:
    """Return a backtick-quoted Databricks table reference inheriting catalog/schema defaults from `config`."""
    catalog, schema, table = split_databricks_table_name(table_name)
    source = getattr(config, "driver_config", config)
    if isinstance(source, Mapping):
        default_catalog = source.get("catalog")
        default_schema = source.get("schema")
    else:
        default_catalog = getattr(source, "catalog", None)
        default_schema = getattr(source, "schema", None)

    if catalog is None and isinstance(default_catalog, str) and default_catalog.strip():
        catalog = default_catalog.strip()
    if schema is None and isinstance(default_schema, str) and default_schema.strip():
        schema = default_schema.strip()

    if catalog is not None and schema is not None:
        segments: tuple[str, ...] = (catalog, schema, table)
    elif schema is not None:
        segments = (schema, table)
    else:
        segments = (table,)
    return ".".join(f"`{segment.replace('`', '``')}`" for segment in segments)


def databricks_ensure_utc(value: datetime | str) -> datetime:
    """Normalize a Databricks datetime or ISO-8601 string into a UTC-aware `datetime`."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    cleaned = value.strip()
    if cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    parsed = datetime.fromisoformat(cleaned)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def databricks_json_dict(raw: Any, deserializer: Callable[[str], Any] = decode_json) -> dict[str, Any]:
    """Decode a JSON string, bytes, or mapping payload from Databricks into a `dict[str, Any]`."""
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, bytearray):
        raw = bytes(raw)
    if isinstance(raw, memoryview):
        raw = raw.tobytes()
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return {}
        decoded = deserializer(stripped)
        return dict(decoded) if isinstance(decoded, Mapping) else {}
    return {}


def databricks_row_value(row: Any, column: str, index: int = 0) -> Any:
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


def is_databricks_table_missing(exc: BaseException) -> bool:
    """Return `True` when `exc` reports a missing Databricks table or view."""
    error_class = getattr(exc, "error_class", None)
    combined = f"{error_class or ''} {exc}".lower()
    return any(marker in combined for marker in _TABLE_MISSING_MARKERS)


def resolve_storage_backend(
    storage_backend: ObjectStoreBackend | str | None = None,
    driver_features: Mapping[str, Any] | None = None,
    *,
    artifact_storage_uri: str | None = None,
) -> ObjectStoreBackend | None:
    """Resolve an ``ObjectStoreBackend`` instance from explicit arguments, features, or URI."""
    candidate: Any = storage_backend
    if candidate is None and driver_features is not None:
        candidate = driver_features.get("storage_backend")
    if candidate is None and artifact_storage_uri:
        candidate = artifact_storage_uri
    if candidate is None:
        return None
    if isinstance(candidate, ObjectStoreBackend):
        return candidate
    if isinstance(candidate, str):
        return ObjectStoreBackend(candidate)
    if hasattr(candidate, "read_bytes_sync") or hasattr(candidate, "write_bytes_sync"):
        return cast("ObjectStoreBackend", candidate)
    msg = f"Unsupported Databricks storage backend configuration: {candidate!r}"
    raise ImproperConfigurationError(msg)


def map_databricks_exception(exc: BaseException) -> Exception | None:
    """Map Databricks REST, Thrift, and native Vertebra errors to SQLSpec exceptions."""
    if isinstance(exc, SQLSpecError):
        return None
    if isinstance(exc, NotSupportedError):
        return DialectNotSupportedError(f"Databricks operation not supported. Original error: {exc}")
    if isinstance(exc, QueryCancelledError):
        return OperationCancelledError(f"Databricks query cancelled. Original error: {exc}")
    if isinstance(exc, SerializationFailure):
        return SerializationConflictError(f"Databricks serialization conflict. Original error: {exc}")
    if isinstance(exc, ConnectionFailure):
        return DatabaseConnectionError(f"Databricks connection failure. Original error: {exc}")

    error_class = getattr(exc, "error_class", None)
    error_code = getattr(exc, "error_code", None)
    upper_text = f"{error_class or ''} {error_code or ''} {exc}".upper()
    for markers, err_cls, desc in _ERROR_CLASS_MAP:
        if any(marker in upper_text for marker in markers):
            return err_cls(f"Databricks {desc}. Original error: {exc}")

    status_code = _extract_http_status(exc)
    if status_code is not None:
        return _map_http_status(status_code, exc)
    return None


def _extract_http_status(exc: BaseException) -> int | None:
    """Extract an integer HTTP status code from exception attributes when present."""
    for attr in ("status_code", "http_status"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and not isinstance(val, bool):
            return val
    return None


def _map_http_status(status_code: int, exc: BaseException) -> SQLSpecError | None:
    """Map an HTTP status code from Databricks REST APIs to a SQLSpec exception."""
    if status_code in {401, 403}:
        return PermissionDeniedError(f"Databricks HTTP {status_code}: permission denied. Original error: {exc}")
    if status_code == 404:
        return NotFoundError(f"Databricks HTTP 404: resource not found. Original error: {exc}")
    if status_code in {408, 504}:
        return QueryTimeoutError(f"Databricks HTTP {status_code}: request timeout. Original error: {exc}")
    if status_code == 409:
        return IntegrityError(f"Databricks HTTP 409: conflict. Original error: {exc}")
    if status_code == 429:
        return OperationalError(f"Databricks HTTP 429: rate limited. Original error: {exc}")
    if status_code == 400:
        lower = str(exc).lower()
        if any(marker in lower for marker in _SYNTAX_400_MARKERS):
            return SQLParsingError(f"Databricks HTTP 400: SQL parsing error. Original error: {exc}")
        return DataError(f"Databricks HTTP 400: bad request. Original error: {exc}")
    return None
