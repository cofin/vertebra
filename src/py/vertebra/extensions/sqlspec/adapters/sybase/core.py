"""SAP ASE / Sybase (TDS 5.0) SQLSpec core statement compilation, coercion, and error helpers."""

import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Final

from sqlspec.core import DriverParameterProfile, ParameterStyle, StatementConfig
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DeadlockError,
    DialectNotSupportedError,
    ForeignKeyViolationError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_converters import build_uuid_coercions

from vertebra._vertebra import ConnectionFailure as NativeConnectionFailure
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import NotSupportedError as NativeNotSupportedError
from vertebra._vertebra import QueryCancelledError as NativeQueryCancelledError
from vertebra._vertebra import SerializationFailure as NativeSerializationFailure
from vertebra.db.adapters.sybase.config import SybaseConfig
from vertebra.db.adapters.sybase.core import SybaseCore
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "SYBASE_TABLE_NOT_FOUND_ERROR",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "escape_sql_literal",
    "extract_sybase_error_number",
    "is_sybase_table_missing",
    "map_sybase_exception",
    "quote_bracket_identifier",
    "rewrite_sybase_placeholders",
    "split_schema_and_table",
    "sybase_ensure_utc",
    "sybase_json_dict",
    "sybase_row_value",
    "sybase_table_ref",
)

SYBASE_TABLE_NOT_FOUND_ERROR: Final[int] = 208
_SYBASE_CONSTRAINT_547: Final[int] = 547
_MAX_QUALIFIED_PARTS: Final[int] = 2
_MSG_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bMsg\s+([-]?\d+)\b")
_PAREN_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"\(([-]?\d+)(?:,|\))")

_ERROR_CODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    2601: (UniqueViolationError, "unique constraint violation"),
    2627: (UniqueViolationError, "unique constraint violation"),
    546: (ForeignKeyViolationError, "foreign key constraint violation"),
    548: (CheckViolationError, "check constraint violation"),
    233: (NotNullViolationError, "not-null constraint violation"),
    515: (NotNullViolationError, "not-null constraint violation"),
    1205: (DeadlockError, "deadlock detected"),
    1222: (QueryTimeoutError, "lock request timeout exceeded"),
    12205: (QueryTimeoutError, "lock wait timeout exceeded"),
    -2: (QueryTimeoutError, "query timeout"),
    3906: (TransactionError, "transaction error"),
    207: (NotFoundError, "invalid column name"),
    208: (NotFoundError, "object not found"),
    102: (SQLParsingError, "SQL syntax error"),
    105: (SQLParsingError, "unclosed quotation mark"),
    156: (SQLParsingError, "incorrect syntax near keyword"),
    11021: (SQLParsingError, "SQL parsing error"),
    4002: (PermissionDeniedError, "login failed"),
    18456: (PermissionDeniedError, "permission denied"),
    4060: (DatabaseConnectionError, "database connection error"),
    20002: (DatabaseConnectionError, "server connection failed"),
    20009: (DatabaseConnectionError, "unable to connect to server"),
    1105: (OperationalError, "segment space exhausted"),
    2762: (OperationalError, "statement not allowed in multi-statement transaction"),
}

_SYBASE_ALIAS_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("uid", "user"),
    ("pwd", "password"),
    ("db", "database"),
    ("statement_cache_size", "statement_cache_capacity"),
)


def driver_profile() -> DriverParameterProfile:
    """Build the SAP ASE / Sybase parameter profile targeting ``ParameterStyle.QMARK``."""
    return DriverParameterProfile(
        name="vertebra_sybase",
        default_style=ParameterStyle.QMARK,
        supported_styles={
            ParameterStyle.QMARK,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_PYFORMAT,
            ParameterStyle.POSITIONAL_PYFORMAT,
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
        default_dialect="sybase",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``sybase`` statement configuration with optional JSON codecs."""
    return build_cached_statement_config(
        "sybase",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default SAP ASE / Sybase ``StatementConfig``."""
    return build_statement_config()


def rewrite_sybase_placeholders(sql: str) -> tuple[str, int]:
    """Rewrite positional and named SQL placeholders to TDS 5.0 ``?`` via ``SybaseCore``."""
    return SybaseCore.rewrite_placeholders(sql)


def quote_bracket_identifier(identifier: str) -> str:
    """Quote a Sybase ASE identifier segment using square brackets."""
    cleaned = identifier.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].replace("]]", "]")
    elif cleaned.startswith('"') and cleaned.endswith('"'):
        cleaned = cleaned[1:-1].replace('""', '"')
    return f"[{cleaned.replace(']', ']]')}]"


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a Sybase ASE string literal."""
    return value.replace("'", "''")


def split_schema_and_table(identifier: str, *, default_schema: str = "dbo") -> tuple[str, str]:
    """Split a Sybase ASE table name into unquoted ``(schema, table)`` components."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    if not parts:
        return default_schema, cleaned
    if len(parts) > _MAX_QUALIFIED_PARTS:
        msg = f"Sybase table name must have at most {_MAX_QUALIFIED_PARTS} parts (schema.table), got: {identifier!r}"
        raise ValueError(msg)
    if len(parts) == 1:
        return default_schema, parts[0]
    return parts[0], parts[1]


def sybase_table_ref(table_name: str, *, default_schema: str = "dbo") -> str:
    """Return a bracket-quoted ``[schema].[table]`` Sybase ASE reference."""
    schema_name, bare_table = split_schema_and_table(table_name, default_schema=default_schema)
    return f"{quote_bracket_identifier(schema_name)}.{quote_bracket_identifier(bare_table)}"


def sybase_row_value(row: Any, column: str, index: int = 0) -> Any:
    """Extract a field from a mapping or sequence row accommodating Sybase column casing."""
    if isinstance(row, Mapping):
        if column in row:
            return row[column]
        upper_key = column.upper()
        if upper_key in row:
            return row[upper_key]
        lower_key = column.lower()
        for k, v in row.items():
            if str(k).lower() == lower_key:
                return v
        return None
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, column, None)


def sybase_json_dict(raw: Any, deserializer: Callable[[str], Any] = decode_json) -> dict[str, Any]:
    """Decode a JSON string, bytes, or mapping payload from Sybase ASE into a ``dict[str, Any]``."""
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


def sybase_ensure_utc(value: datetime | str) -> datetime:
    """Normalize a ``datetime`` or ISO-8601 string from Sybase ASE into a UTC-aware ``datetime``."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def extract_sybase_error_number(exc: BaseException | None) -> int | None:
    """Extract numeric SAP ASE error code from driver attributes, args, or TDS error text."""
    if exc is None:
        return None
    for attr in ("errno", "number", "error_code"):
        val = getattr(exc, attr, None)
        if isinstance(val, int) and not isinstance(val, bool) and val != 0:
            return val
    if exc.args:
        first_arg = exc.args[0]
        if isinstance(first_arg, int) and not isinstance(first_arg, bool) and first_arg != 0:
            return first_arg
        if isinstance(first_arg, tuple) and first_arg:
            nested = first_arg[0]
            if isinstance(nested, int) and not isinstance(nested, bool) and nested != 0:
                return nested
    text = str(exc)
    msg_matches = _MSG_ERROR_NUMBER_PATTERN.findall(text)
    if msg_matches:
        return int(msg_matches[0])
    paren_matches = _PAREN_ERROR_NUMBER_PATTERN.findall(text)
    if paren_matches:
        return int(paren_matches[0])
    return None


def is_sybase_table_missing(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` represents SAP ASE error 208 (missing table or object)."""
    if extract_sybase_error_number(exc) == SYBASE_TABLE_NOT_FOUND_ERROR:
        return True
    lower = str(exc).lower()
    return "not found" in lower and ("specify owner.objectname" in lower or "sysobjects" in lower)


def map_sybase_exception(exc: BaseException) -> Exception | None:
    """Map native Vertebra and SAP ASE error numbers into SQLSpec exceptions."""
    if isinstance(exc, SQLSpecError):
        return None
    if isinstance(exc, NativeNotSupportedError):
        return DialectNotSupportedError(f"Sybase unsupported operation. Original error: {exc}")
    if isinstance(exc, NativeQueryCancelledError):
        return OperationCancelledError(f"Sybase query cancelled. Original error: {exc}")
    if isinstance(exc, NativeSerializationFailure):
        return SerializationConflictError(f"Sybase serialization conflict. Original error: {exc}")
    if isinstance(exc, NativeConnectionFailure):
        return DatabaseConnectionError(f"Sybase connection failure. Original error: {exc}")
    if isinstance(exc, NativeNotFoundError):
        return NotFoundError(f"Sybase record or object not found. Original error: {exc}")

    err_no = extract_sybase_error_number(exc)
    if err_no == _SYBASE_CONSTRAINT_547:
        if "CHECK" in str(exc).upper():
            return CheckViolationError(f"Sybase error 547: check constraint violation. Original error: {exc}")
        return ForeignKeyViolationError(f"Sybase error 547: foreign key constraint violation. Original error: {exc}")
    if err_no is not None and err_no in _ERROR_CODE_MAP:
        err_cls, desc = _ERROR_CODE_MAP[err_no]
        return err_cls(f"Sybase error {err_no}: {desc}. Original error: {exc}")
    return None


def _parse_server_host_port(server_value: str) -> tuple[str, int | None]:
    raw = server_value.strip()
    if raw.startswith("[") and "]:" in raw:
        host_part, port_part = raw[1:].split("]:", 1)
        try:
            return host_part.strip(), int(port_part.strip())
        except ValueError:
            return host_part.strip(), None
    if raw.count(":") == 1:
        host_part, port_part = raw.split(":", 1)
        try:
            return host_part.strip(), int(port_part.strip())
        except ValueError:
            return raw, None
    return raw, None


def _normalize_sybase_aliases(merged: dict[str, Any]) -> None:
    raw_server = merged.pop("server", None)
    raw_address = merged.pop("address", None)
    server_val = raw_server if raw_server is not None else raw_address
    if isinstance(server_val, str) and server_val.strip() and "host" not in merged:
        parsed_host, parsed_port = _parse_server_host_port(server_val)
        if parsed_host:
            merged["host"] = parsed_host
        if parsed_port is not None and "port" not in merged:
            merged["port"] = parsed_port

    for alias, target in _SYBASE_ALIAS_MAP:
        if alias in merged:
            alias_val = merged.pop(alias)
            if target not in merged:
                merged[target] = alias_val

    if "connect_timeout_ms" not in merged:
        for timeout_key in ("timeout", "connect_timeout"):
            val = merged.pop(timeout_key, None)
            if val is not None:
                merged["connect_timeout_ms"] = max(1, int(float(val) * 1000))
                break
    merged.pop("timeout", None)
    merged.pop("connect_timeout", None)


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> SybaseConfig:
    """Build an immutable ``SybaseConfig`` from SQLSpec connection settings and URLs."""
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
                msg = "Sybase 'extra' parameter must be a mapping"
                raise ImproperConfigurationError(msg)
            for extra_key, extra_val in raw_extra.items():
                merged.setdefault(str(extra_key), extra_val)

    raw_url = merged.pop("url", None)
    raw_dsn = merged.pop("dsn", None)
    raw_conninfo = merged.pop("conninfo", None)
    raw_conn_str = merged.pop("connection_string", None)
    url = raw_url or raw_dsn or raw_conninfo or raw_conn_str

    _normalize_sybase_aliases(merged)
    merged.pop("share_pool", None)
    merged.pop("driver", None)

    allowed_fields = set(SybaseConfig.__struct_fields__)
    unknown_keys = sorted(k for k in merged if k not in allowed_fields)
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported Sybase pool/connection parameter(s): {joined}"
        raise ImproperConfigurationError(msg)

    cfg_kwargs = dict(merged)
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return SybaseConfig.from_url(url.strip(), **cfg_kwargs)
    return SybaseConfig(**cfg_kwargs)
