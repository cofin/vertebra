"""IBM Db2 LUW (DRDA) SQLSpec core statement compilation, coercion, and error helpers."""

import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any, Final

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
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
    UniqueViolationError,
)
from sqlspec.utils.config_tools import parse_odbc_connection_string
from sqlspec.utils.type_converters import build_uuid_coercions

from vertebra._vertebra import (
    ConnectionFailure,
    NotSupportedError,
    QueryCancelledError,
    SerializationFailure,
)
from vertebra.db.adapters.db2.config import DB2Config
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "build_connection_config",
    "build_statement_config",
    "db2_ensure_utc",
    "db2_json_dict",
    "db2_naive_utc",
    "db2_row_value",
    "db2_table_ref",
    "default_statement_config",
    "driver_profile",
    "escape_sql_literal",
    "extract_db2_sqlcode",
    "extract_db2_sqlstate",
    "is_db2_table_missing",
    "map_db2_exception",
    "quote_db2_identifier",
    "split_db2_table_name",
)

_SQLSTATE_LENGTH: Final[int] = 5
_MAX_IDENTIFIER_SEGMENTS: Final[int] = 2
_SQLSTATE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bSQLSTATE=([0-9A-Z]{5})\b", re.IGNORECASE)
_SQLCODE_MSG_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bSQL(\d{4,5})N\b", re.IGNORECASE)
_SQLCODE_KV_PATTERN: Final[re.Pattern[str]] = re.compile(r"\bSQLCODE=(-?\d+)\b", re.IGNORECASE)
_REASON_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r'\breason\s+code\s+"?(\d+)"?', re.IGNORECASE)

_ODBC_KEY_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("database", "database"),
    ("hostname", "host"),
    ("port", "port"),
    ("uid", "user"),
    ("pwd", "password"),
    ("security", "security"),
    ("currentschema", "current_schema"),
)
_DB2_ALIAS_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("hostname", "host"),
    ("dsn", "url"),
    ("username", "user"),
    ("uid", "user"),
    ("pwd", "password"),
    ("db", "database"),
    ("dbname", "database"),
    ("min_size", "pool_min_size"),
    ("max_size", "pool_max_size"),
)
_FK_SQLCODES: Final[frozenset[int]] = frozenset({-530, -531, -532})
_CHECK_SQLSTATES: Final[frozenset[str]] = frozenset({"23513", "23514"})
_LOCK_OR_SERIALIZATION_SQLCODES: Final[frozenset[int]] = frozenset({-911, -913})
_SQLSTATE_CLASS_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "42": (SQLParsingError, "SQL syntax or access rule error"),
    "08": (DatabaseConnectionError, "connection exception"),
    "28": (PermissionDeniedError, "invalid authorization specification"),
    "22": (DataError, "data exception"),
    "57": (OperationalError, "resource not available or operator intervention"),
}


def driver_profile() -> DriverParameterProfile:
    """Build the IBM Db2 parameter profile targeting ``ParameterStyle.QMARK``."""
    return DriverParameterProfile(
        name="vertebra_db2",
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
        default_dialect="db2",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``db2`` statement configuration with optional JSON codecs."""
    return build_cached_statement_config(
        "db2",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default IBM Db2 ``StatementConfig``."""
    return build_statement_config()


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> DB2Config:
    """Build an immutable ``DB2Config`` from SQLSpec settings, URLs, and ODBC strings."""
    _ = driver_features
    merged = _extract_and_normalize_db2_mapping(connection_config)
    merged.update(_extract_and_normalize_db2_mapping(overrides))
    _merge_odbc_connection_string(merged)

    url = merged.pop("url", None)

    merged.pop("driver", None)
    merged.pop("share_pool", None)

    allowed_fields = set(DB2Config.__struct_fields__)
    unknown_keys = sorted(k for k in merged if k not in allowed_fields)
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported DB2 pool/connection parameter(s): {joined}"
        raise ImproperConfigurationError(msg)

    cfg_kwargs = dict(merged)
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return DB2Config.from_url(url.strip(), **cfg_kwargs)
    return DB2Config(**cfg_kwargs)


def quote_db2_identifier(identifier: str) -> str:
    """Quote an IBM Db2 identifier segment using ANSI double quotes."""
    cleaned = identifier.strip()
    if cleaned.startswith('"') and cleaned.endswith('"') and len(cleaned) >= 2:
        cleaned = cleaned[1:-1].replace('""', '"')
    escaped = cleaned.replace('"', '""')
    return f'"{escaped}"'


def split_db2_table_name(identifier: str) -> tuple[str | None, str]:
    """Split a Db2 table name into ``(schema, table)``, upper-folding unquoted segments."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise ImproperConfigurationError(msg)
    segments = _split_db2_segments(cleaned)
    if not segments:
        msg = "Table name must not be empty"
        raise ImproperConfigurationError(msg)
    if len(segments) > _MAX_IDENTIFIER_SEGMENTS:
        msg = f"Db2 table name must have at most 2 dot-separated segments: {identifier!r}"
        raise ImproperConfigurationError(msg)
    if len(segments) == 1:
        return None, segments[0]
    return segments[0], segments[1]


def db2_table_ref(table_name: str) -> str:
    """Return a double-quoted Db2 table reference preserving schema qualification."""
    schema_name, bare_table = split_db2_table_name(table_name)
    if schema_name is not None:
        return f"{quote_db2_identifier(schema_name)}.{quote_db2_identifier(bare_table)}"
    return quote_db2_identifier(bare_table)


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a Db2 SQL string literal."""
    return value.replace("'", "''")


def db2_ensure_utc(value: datetime | str) -> datetime:
    """Normalize a ``datetime`` or ISO-8601 string into a UTC-aware ``datetime``."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def db2_naive_utc(value: datetime | str) -> datetime:
    """Convert a ``datetime`` or ISO-8601 string into a naive UTC ``datetime`` for Db2 ``TIMESTAMP``."""
    return db2_ensure_utc(value).replace(tzinfo=None)


def db2_json_dict(raw: Any, deserializer: Callable[[str], Any] = decode_json) -> dict[str, Any]:
    """Decode a JSON string, bytes, or mapping payload from Db2 into ``dict[str, Any]``."""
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


def db2_row_value(row: Any, column: str, index: int = 0) -> Any:
    """Extract a field from a dict-like or sequence-like row handling Db2 identifier casing."""
    if isinstance(row, Mapping):
        if column in row:
            return row[column]
        upper_col = column.upper()
        if upper_col in row:
            return row[upper_col]
        lower_col = column.lower()
        for k, v in row.items():
            if str(k).lower() == lower_col:
                return v
        return None
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, column, None)


def extract_db2_sqlstate(exc: BaseException | None) -> str | None:
    """Extract a 5-character SQLSTATE code from a Db2 exception attribute or message."""
    if exc is None:
        return None
    val = getattr(exc, "sqlstate", None)
    if isinstance(val, str):
        stripped = val.strip().upper()
        if len(stripped) == _SQLSTATE_LENGTH:
            return stripped
    match = _SQLSTATE_PATTERN.search(str(exc))
    if match is not None:
        return match.group(1).upper()
    return None


def extract_db2_sqlcode(exc: BaseException | None) -> int | None:
    """Extract a numeric Db2 SQLCODE from exception attributes or ``SQLnnnnN`` message text."""
    if exc is None:
        return None
    val = getattr(exc, "sqlcode", None)
    if isinstance(val, int) and not isinstance(val, bool) and val != 0:
        return val
    msg = str(exc)
    msg_match = _SQLCODE_MSG_PATTERN.search(msg)
    if msg_match is not None:
        return -int(msg_match.group(1))
    kv_match = _SQLCODE_KV_PATTERN.search(msg)
    if kv_match is not None:
        code = int(kv_match.group(1))
        if code != 0:
            return code
    return None


def is_db2_table_missing(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` indicates Db2 SQL0204N / SQLSTATE 42704 undefined object."""
    if extract_db2_sqlstate(exc) == "42704":
        return True
    if extract_db2_sqlcode(exc) == -204:
        return True
    return "sql0204n" in str(exc).lower()


def map_db2_exception(exc: BaseException) -> Exception | None:
    """Map Db2 SQLSTATEs, SQLCODEs, and native Vertebra errors to SQLSpec exceptions."""
    if isinstance(exc, SQLSpecError):
        return None
    if isinstance(exc, NotSupportedError):
        return DialectNotSupportedError(f"Db2 operation not supported. Original error: {exc}")
    if isinstance(exc, QueryCancelledError):
        return OperationCancelledError(f"Db2 query cancelled. Original error: {exc}")
    if isinstance(exc, SerializationFailure):
        return SerializationConflictError(f"Db2 serialization conflict. Original error: {exc}")
    if isinstance(exc, ConnectionFailure):
        return DatabaseConnectionError(f"Db2 connection failure. Original error: {exc}")

    sqlstate = extract_db2_sqlstate(exc)
    sqlcode = extract_db2_sqlcode(exc)

    if sqlstate == "23505" or sqlcode == -803:
        return UniqueViolationError(f"Db2 unique constraint violation. Original error: {exc}")
    if sqlstate == "23503" or sqlcode in _FK_SQLCODES:
        return ForeignKeyViolationError(f"Db2 foreign key constraint violation. Original error: {exc}")
    if sqlstate == "23502" or sqlcode == -407:
        return NotNullViolationError(f"Db2 not-null constraint violation. Original error: {exc}")
    if sqlstate in _CHECK_SQLSTATES or sqlcode == -545:
        return CheckViolationError(f"Db2 check constraint violation. Original error: {exc}")
    if sqlstate == "40P01":
        return DeadlockError(f"Db2 deadlock detected (SQLSTATE 40P01). Original error: {exc}")
    if sqlstate == "40001" or sqlcode in _LOCK_OR_SERIALIZATION_SQLCODES:
        return _map_db2_lock_or_serialization_error(exc)
    if sqlcode == -30081:
        return DatabaseConnectionError(f"Db2 communication error (SQL30081N). Original error: {exc}")
    if sqlcode == -30082:
        return PermissionDeniedError(f"Db2 security or authentication error (SQL30082N). Original error: {exc}")
    if sqlstate == "57014" or sqlcode == -952:
        return QueryTimeoutError(f"Db2 query timeout or interrupt. Original error: {exc}")
    if sqlstate == "42704" or sqlcode == -204:
        return NotFoundError(f"Db2 undefined object or name. Original error: {exc}")

    if sqlstate is not None:
        prefix = sqlstate[:2]
        if prefix in _SQLSTATE_CLASS_MAP:
            err_cls, desc = _SQLSTATE_CLASS_MAP[prefix]
            return err_cls(f"Db2 SQLSTATE {sqlstate}: {desc}. Original error: {exc}")
    return None


def _map_db2_lock_or_serialization_error(exc: BaseException) -> SQLSpecError:
    """Classify Db2 SQL0911N / 40001 / 40P01 errors by deadlock or lock-timeout reason code."""
    match = _REASON_CODE_PATTERN.search(str(exc))
    if match is not None:
        reason = match.group(1)
        if reason == "2":
            return DeadlockError(f"Db2 deadlock detected (reason code 2). Original error: {exc}")
        if reason == "68":
            return QueryTimeoutError(f"Db2 lock wait timeout (reason code 68). Original error: {exc}")
    return SerializationConflictError(f"Db2 serialization conflict. Original error: {exc}")


def _split_db2_segments(identifier: str) -> list[str]:
    """Split a dot-qualified Db2 identifier, preserving quoted case and upper-folding unquoted parts."""
    segments: list[str] = []
    idx = 0
    length = len(identifier)
    expect_segment = False
    while idx < length:
        while idx < length and identifier[idx].isspace():
            idx += 1
        if idx >= length:
            break
        if identifier[idx] == '"':
            idx += 1
            chars: list[str] = []
            closed = False
            while idx < length:
                ch = identifier[idx]
                if ch == '"':
                    if idx + 1 < length and identifier[idx + 1] == '"':
                        chars.append('"')
                        idx += 2
                        continue
                    closed = True
                    idx += 1
                    break
                chars.append(ch)
                idx += 1
            if not closed:
                msg = f"Unterminated quoted Db2 identifier: {identifier!r}"
                raise ImproperConfigurationError(msg)
            segment = "".join(chars)
            if not segment:
                msg = f"Empty quoted Db2 identifier segment in: {identifier!r}"
                raise ImproperConfigurationError(msg)
            segments.append(segment)
            expect_segment = False
            while idx < length and identifier[idx].isspace():
                idx += 1
            if idx < length:
                if identifier[idx] != ".":
                    msg = f"Unexpected character in Db2 identifier: {identifier!r}"
                    raise ImproperConfigurationError(msg)
                idx += 1
                expect_segment = True
        else:
            start = idx
            while idx < length and identifier[idx] != ".":
                idx += 1
            part = identifier[start:idx].strip()
            if not part:
                msg = f"Empty Db2 identifier segment in: {identifier!r}"
                raise ImproperConfigurationError(msg)
            segments.append(part.upper())
            expect_segment = False
            if idx < length and identifier[idx] == ".":
                idx += 1
                expect_segment = True
    if expect_segment:
        msg = f"Trailing dot in Db2 identifier: {identifier!r}"
        raise ImproperConfigurationError(msg)
    return segments


def _extract_and_normalize_db2_mapping(source: Mapping[str, Any] | None) -> dict[str, Any]:
    """Copy a Db2 config mapping, flatten ``extra``, and normalize aliases independently."""
    if not isinstance(source, Mapping):
        return {}
    normalized: dict[str, Any] = dict(source)
    if "extra" in normalized:
        raw_extra = normalized.pop("extra")
        if raw_extra is not None:
            if not isinstance(raw_extra, Mapping):
                msg = "DB2 'extra' parameter must be a mapping"
                raise ImproperConfigurationError(msg)
            for extra_key, extra_val in raw_extra.items():
                normalized.setdefault(str(extra_key), extra_val)
    _normalize_db2_aliases_and_options(normalized)
    return normalized


def _normalize_db2_aliases_and_options(merged: dict[str, Any]) -> None:
    """Normalize Db2 parameter aliases, timeouts, and PEM certificate values in ``merged``."""
    for alias, target in _DB2_ALIAS_MAP:
        if alias in merged:
            alias_val = merged.pop(alias)
            if target not in merged or (merged[target] is None and alias_val is not None):
                merged[target] = alias_val

    if "connect_timeout" in merged:
        raw_timeout = merged.pop("connect_timeout")
        if raw_timeout is not None and "connect_timeout_ms" not in merged:
            if isinstance(raw_timeout, bool):
                msg = f"DB2 connect_timeout must be numeric, got {raw_timeout!r}"
                raise ImproperConfigurationError(msg)
            try:
                timeout_sec = float(raw_timeout)
            except (TypeError, ValueError) as exc:
                msg = f"DB2 connect_timeout must be numeric, got {raw_timeout!r}"
                raise ImproperConfigurationError(msg) from exc
            merged["connect_timeout_ms"] = max(1, int(timeout_sec * 1000))

    if "ssl_server_certificate" in merged:
        raw_cert = merged.pop("ssl_server_certificate")
        if raw_cert is not None and "ca_pem" not in merged:
            merged["ca_pem"] = raw_cert.encode("utf-8") if isinstance(raw_cert, str) else raw_cert

    raw_ca_pem = merged.get("ca_pem")
    if isinstance(raw_ca_pem, str):
        merged["ca_pem"] = raw_ca_pem.encode("utf-8")


def _merge_odbc_connection_string(merged: dict[str, Any]) -> None:
    """Parse an optional ODBC ``connection_string`` entry and merge defaults into ``merged``."""
    odbc_str = merged.pop("connection_string", None)
    if not isinstance(odbc_str, str) or not odbc_str.strip():
        return
    odbc_parsed: dict[str, str] = {}
    for raw_key, raw_val in parse_odbc_connection_string(odbc_str):
        odbc_parsed[raw_key.strip().lower()] = raw_val
    for odbc_key, target in _ODBC_KEY_MAP:
        if odbc_key in odbc_parsed and target not in merged:
            value: Any = odbc_parsed[odbc_key]
            if target == "port":
                try:
                    value = int(str(value).strip())
                except ValueError as exc:
                    msg = f"Invalid PORT in Db2 ODBC connection string: {value!r}"
                    raise ImproperConfigurationError(msg) from exc
            merged[target] = value
