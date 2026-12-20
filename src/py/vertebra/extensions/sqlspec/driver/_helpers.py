"""Shared SQLSpec driver and adapter helpers for exception mapping, signatures, identifiers, and codecs."""

import functools
import inspect
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlsplit

from vertebra._vertebra import (
    BigQueryError,
    BigQueryRowError,
    ConnectionFailure,
    DatabaseError,
    GoogleCloudAuthError,
    GoogleCloudError,
    NotSupportedError,
    PoolExhaustedError,
    ProgrammingError,
    QueryCancelledError,
    SerializationFailure,
    SpannerAbortedError,
    SpannerError,
)
from vertebra._vertebra import DataError as NativeDataError
from vertebra._vertebra import IntegrityError as NativeIntegrityError
from vertebra._vertebra import NotFoundError as NativeNotFoundError
from vertebra._vertebra import OperationalError as NativeOperationalError
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import MissingDependencyError
from vertebra.utils.serializers import decode_json, encode_json

try:
    from sqlspec.core import DriverParameterProfile, StatementConfig
    from sqlspec.exceptions import (
        CheckViolationError,
        ConnectionTimeoutError,
        DatabaseConnectionError,
        DataError,
        DeadlockError,
        DialectNotSupportedError,
        ForeignKeyViolationError,
        IntegrityError,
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
except ImportError as exc:
    raise MissingDependencyError("sqlspec", install_package="sqlspec") from exc

__all__ = (
    "URL_ALIAS_KEYS",
    "build_adapter_statement_config",
    "callable_accepts_param",
    "collect_rows",
    "ensure_utc",
    "escape_sql_literal",
    "extract_row_value",
    "extract_url_alias",
    "format_table_ref",
    "is_google_api_exception",
    "is_table_missing_error",
    "map_native_database_exception",
    "parse_bool_option",
    "parse_server_host_port",
    "parse_url_query_params",
    "parse_utc_timestamp",
    "pop_case_insensitive",
    "positive_int_or_none",
    "quote_backtick_identifier",
    "quote_bracket_identifier",
    "quote_double_identifier",
    "resolve_json_codecs",
    "split_qualified_identifier",
    "split_schema_and_table",
)

URL_ALIAS_KEYS: tuple[str, ...] = ("url", "dsn", "conninfo", "connection_string")


def is_google_api_exception(exc: BaseException) -> bool:
    """Return whether ``exc`` originates from ``google.api_core`` or ``google.cloud`` without importing them."""
    return any(cls.__module__.startswith(("google.api_core", "google.cloud")) for cls in type(exc).__mro__)


def map_native_database_exception(exc: BaseException) -> Exception | None:
    """Map Vertebra native ``DatabaseError`` / ``GoogleCloudError`` exceptions to ``sqlspec.exceptions.*``."""
    if isinstance(exc, SQLSpecError):
        return None
    if not isinstance(exc, (DatabaseError, GoogleCloudError)) and not is_google_api_exception(exc):
        return None

    message = str(exc)
    lower = message.lower()
    sqlstate = str(getattr(exc, "sqlstate", "") or "").upper()
    code_attr = getattr(exc, "code", None)
    code_str = str(code_attr if code_attr is not None else "").upper()

    if (
        isinstance(exc, GoogleCloudAuthError)
        or sqlstate in {"42501", "28000", "28P01"}
        or any(
            token in lower
            for token in ("permission denied", "unauthenticated", "forbidden", "access denied", "ora-01031")
        )
    ):
        return PermissionDeniedError(message)

    if isinstance(exc, QueryCancelledError) or any(
        token in lower for token in ("cancelled", "canceled", "query was interrupted", "57014")
    ):
        return OperationCancelledError(message)

    if (
        isinstance(exc, (SpannerAbortedError, SerializationFailure))
        or sqlstate in {"40001", "40P01"}
        or any(token in lower for token in ("deadlock", "serialization", "ora-00060", "ora-08177", "aborted"))
    ):
        if "deadlock" in lower or sqlstate == "40P01" or "ora-00060" in lower or "1213" in lower:
            return DeadlockError(message)
        return SerializationConflictError(message)

    if isinstance(exc, NativeIntegrityError) or sqlstate.startswith("23"):
        if (
            "unique" in lower
            or "duplicate" in lower
            or sqlstate == "23505"
            or "ora-00001" in lower
            or "1062" in lower
        ):
            return UniqueViolationError(message)
        if (
            "foreign key" in lower
            or sqlstate == "23503"
            or "ora-02291" in lower
            or "ora-02292" in lower
            or "1451" in lower
            or "1452" in lower
        ):
            return ForeignKeyViolationError(message)
        if "check constraint" in lower or sqlstate == "23514":
            return CheckViolationError(message)
        if "not null" in lower or "not-null" in lower or sqlstate == "23502":
            return NotNullViolationError(message)
        return IntegrityError(message)

    if isinstance(exc, (ConnectionFailure, PoolExhaustedError)) or sqlstate.startswith("08"):
        if "timeout" in lower or "timed out" in lower or "ora-12170" in lower:
            return ConnectionTimeoutError(message)
        return DatabaseConnectionError(message)

    if isinstance(exc, (NativeDataError, NativeNotFoundError, BigQueryRowError)) or sqlstate.startswith("22"):
        return DataError(message)

    if isinstance(exc, NotSupportedError):
        return DialectNotSupportedError(message)

    if isinstance(exc, NativeOperationalError) or "timeout" in lower or "deadline" in lower:
        if any(token in lower for token in ("timeout", "timed out", "deadline", "1205", "57014")):
            return QueryTimeoutError(message)
        if "deadlock" in lower:
            return DeadlockError(message)
        if any(token in lower for token in ("connection", "refused", "unreachable", "reset by peer")):
            return DatabaseConnectionError(message)
        return OperationalError(message)

    if isinstance(exc, ProgrammingError) or any(
        token in lower for token in ("syntax", "parse error", "no such table", "does not exist", "undefined")
    ):
        return SQLParsingError(message)

    if isinstance(exc, (BigQueryError, SpannerError, GoogleCloudError)) or is_google_api_exception(exc):
        if "ALREADY_EXISTS" in code_str or "already exists" in lower:
            return UniqueViolationError(message)
        if "DEADLINE_EXCEEDED" in code_str or "timeout" in lower:
            return QueryTimeoutError(message)
        if "PERMISSION_DENIED" in code_str or "UNAUTHENTICATED" in code_str:
            return PermissionDeniedError(message)
        if "ABORTED" in code_str:
            return SerializationConflictError(message)
        if "CANCELLED" in code_str:
            return OperationCancelledError(message)
        return OperationalError(message)

    return OperationalError(message)


def callable_accepts_param(
    fn: Callable[..., Any],
    param_name: str,
    *,
    allow_var_keyword: bool = False,
    on_error: bool = False,
) -> bool:
    """Return whether ``fn`` accepts ``param_name`` using a cached signature inspection.

    Args:
        fn: Target callable or bound method.
        param_name: Keyword parameter name to check.
        allow_var_keyword: When ``True``, ``**kwargs`` parameters satisfy the check.
        on_error: Fallback boolean returned when ``inspect.signature`` raises ``TypeError`` or ``ValueError``.

    Returns:
        ``True`` if ``fn`` accepts ``param_name`` under the configured rules.
    """
    key = getattr(fn, "__func__", fn)
    try:
        return _fn_accepts_param_cached(key, param_name, allow_var_keyword, on_error)
    except TypeError:
        return _inspect_accepts_param(fn, param_name, allow_var_keyword, on_error)


def ensure_utc(value: Any) -> datetime:
    """Normalize a ``datetime`` or ISO-8601 timestamp string into a UTC-aware ``datetime``."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str):
        normalized = value.strip()
        if normalized.endswith(("Z", "z")):
            normalized = f"{normalized[:-1]}+00:00"
        parsed = datetime.fromisoformat(normalized)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    msg = f"Expected datetime or ISO-8601 string, got {type(value).__name__}"
    raise TypeError(msg)


def parse_utc_timestamp(value: Any) -> datetime:
    """Parse a ``datetime``, ISO-8601 string, or numeric epoch timestamp into UTC."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return datetime.fromtimestamp(float(value), tz=UTC)
    return ensure_utc(value)


def extract_row_value(row: Any, key: str, index: int = 0) -> Any:
    """Extract a single column value from a mapping, sequence, or scalar row."""
    if isinstance(row, Mapping):
        if key in row:
            return row[key]
        lowered = key.lower()
        for col_name, col_val in row.items():
            if isinstance(col_name, str) and col_name.lower() == lowered:
                return col_val
        values = tuple(row.values())
        return values[index] if index < len(values) else None
    if isinstance(row, Sequence) and not isinstance(row, (str, bytes, bytearray)):
        return row[index] if index < len(row) else None
    return row


def collect_rows(
    fetched_data: list[Any] | None,
    description: Sequence[Any] | None,
) -> tuple[list[Any], list[str]]:
    """Collect fetched rows and column names from a DB-API cursor description."""
    if not description:
        return [], []
    column_names = [col[0] for col in description]
    return list(fetched_data) if fetched_data is not None else [], column_names


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a SQL string literal."""
    return value.replace("'", "''")


def quote_double_identifier(identifier: str) -> str:
    """Quote a SQL identifier with double quotes, escaping embedded double quotes."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "SQL identifier cannot be empty"
        raise ValueError(msg)
    return f'"{cleaned.replace(chr(34), chr(34) * 2)}"'


def quote_bracket_identifier(identifier: str) -> str:
    """Quote a T-SQL / Sybase identifier with square brackets, escaping closing brackets."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "SQL identifier cannot be empty"
        raise ValueError(msg)
    return f"[{cleaned.replace(']', ']]')}]"


def quote_backtick_identifier(identifier: str) -> str:
    """Quote a MySQL / BigQuery / Databricks identifier with backticks, escaping embedded backticks."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "SQL identifier cannot be empty"
        raise ValueError(msg)
    return f"`{cleaned.replace('`', '``')}`"


def split_qualified_identifier(identifier: str) -> tuple[str, ...]:
    """Split a dotted SQL identifier into non-empty stripped segments."""
    parts = tuple(part.strip() for part in identifier.strip().split("."))
    if not parts or any(not part for part in parts):
        msg = f"Invalid SQL identifier: {identifier!r}"
        raise ValueError(msg)
    return parts


def split_schema_and_table(
    identifier: str,
    *,
    default_schema: str | None = None,
) -> tuple[str | None, str]:
    """Split an optionally schema-qualified table identifier into ``(schema, table)``."""
    parts = split_qualified_identifier(identifier)
    if len(parts) == 1:
        return default_schema, parts[0]
    if len(parts) == 2:
        return parts[0], parts[1]
    msg = f"Expected table or schema.table identifier, got {identifier!r}"
    raise ValueError(msg)


def format_table_ref(
    table_name: str,
    *,
    quote_fn: Callable[[str], str],
    default_schema: str | None = None,
) -> str:
    """Format a table or schema-qualified table reference using ``quote_fn``."""
    schema, table = split_schema_and_table(table_name, default_schema=default_schema)
    if schema:
        return f"{quote_fn(schema)}.{quote_fn(table)}"
    return quote_fn(table)


def positive_int_or_none(value: Any, name: str) -> int | None:
    """Validate an optional strictly positive integer option."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        msg = f"{name} must be a positive integer, got {value!r}"
        raise ValueError(msg)
    return value


def resolve_json_codecs(
    driver_features: Mapping[str, Any] | None = None,
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> tuple[Callable[[Any], str], Callable[[str], Any]]:
    """Resolve JSON serializer and deserializer callables from explicit overrides, features, or Vertebra defaults."""
    features = driver_features or {}
    ser = json_serializer or features.get("json_serializer") or encode_json
    deser = json_deserializer or features.get("json_deserializer") or decode_json
    return ser, deser


def build_adapter_statement_config(
    dialect: str,
    profile_factory: Callable[[], DriverParameterProfile],
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
    custom_type_coercions: Mapping[type, Callable[[Any], Any]] | None = None,
    output_transformer: Callable[[str, Any], tuple[str, Any]] | None = None,
    enable_validation: bool = True,
) -> StatementConfig:
    """Build a cached adapter ``StatementConfig`` delegating to ``build_cached_statement_config``."""
    return build_cached_statement_config(
        dialect,
        profile_factory,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
        custom_type_coercions=custom_type_coercions,
        output_transformer=output_transformer,
        enable_validation=enable_validation,
    )


def extract_url_alias(
    mapping: Mapping[str, Any] | None,
    aliases: tuple[str, ...] = URL_ALIAS_KEYS,
) -> str | None:
    """Return the first non-empty string URL value present under ``aliases`` in ``mapping``."""
    if not mapping:
        return None
    for alias in aliases:
        candidate = mapping.get(alias)
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


def parse_url_query_params(url: Any) -> dict[str, str]:
    """Parse query parameters from a URL string into a flat single-value mapping."""
    if not isinstance(url, str) or "?" not in url:
        return {}
    parsed = urlsplit(url)
    return {key: values[-1] for key, values in parse_qs(parsed.query, keep_blank_values=True).items() if values}


def parse_server_host_port(server_value: str) -> tuple[str, int | None]:
    """Parse ``host:port`` or ``host,port`` server strings into ``(host, port)``."""
    cleaned = server_value.strip()
    for sep in (",", ":"):
        if sep in cleaned:
            host, raw_port = cleaned.rsplit(sep, 1)
            if raw_port.strip().isdigit():
                return host.strip(), int(raw_port.strip())
    return cleaned, None


def parse_bool_option(value: Any) -> bool | None:
    """Parse boolean connection options from ``bool``, numeric flags, or common truthy/falsy strings."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"1", "true", "yes", "on", "y"}:
            return True
        if lowered in {"0", "false", "no", "off", "n"}:
            return False
    return None


def pop_case_insensitive(mapping: dict[str, Any], target_key: str) -> tuple[bool, Any]:
    """Pop the first key matching ``target_key`` case-insensitively from ``mapping``."""
    if target_key in mapping:
        return True, mapping.pop(target_key)
    lowered = target_key.lower()
    for existing in list(mapping):
        if existing.lower() == lowered:
            return True, mapping.pop(existing)
    return False, None


def is_table_missing_error(
    exc: BaseException,
    *,
    codes: Collection[str | int] = (),
    tokens: Collection[str] = (),
) -> bool:
    """Return whether ``exc`` indicates a missing table/relation via error codes or message tokens."""
    sqlstate = str(getattr(exc, "sqlstate", "") or "").upper()
    code_attr = getattr(exc, "code", None)
    errno_attr = getattr(exc, "errno", None)
    if codes:
        for code in codes:
            if isinstance(code, int) and code in (code_attr, errno_attr):
                return True
            if isinstance(code, str) and (sqlstate == code.upper() or str(code_attr or "").upper() == code.upper()):
                return True
    lowered = str(exc).lower()
    return any(token in lowered for token in tokens)


def _inspect_accepts_param(
    fn: Any,
    param_name: str,
    allow_var_keyword: bool,
    on_error: bool,
) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return on_error
    if param_name in params:
        return True
    if allow_var_keyword:
        return any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values())
    return False


@functools.lru_cache(maxsize=256)
def _fn_accepts_param_cached(
    func: Any,
    param_name: str,
    allow_var_keyword: bool,
    on_error: bool,
) -> bool:
    return _inspect_accepts_param(func, param_name, allow_var_keyword, on_error)
