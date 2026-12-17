"""SQL Server (T-SQL) SQLSpec core statement compilation, coercion, and error helpers."""

import math
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Final, Literal
from urllib.parse import parse_qsl, urlparse

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
)
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    IntegrityError,
    NotNullViolationError,
    OperationalError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)
from sqlspec.utils.config_tools import parse_odbc_connection_string
from sqlspec.utils.text import split_qualified_identifier
from sqlspec.utils.type_converters import build_uuid_coercions

from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.mssql.core import MSSQLCore
from vertebra.db.cloud import AzureEntraTokenProvider
from vertebra.db.rls import TenantPredicate, TenantScopeConfig
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json
from vertebra.utils.text import validate_identifier

__all__ = (
    "MSSQL_TABLE_NOT_FOUND_ERROR",
    "build_connection_config",
    "build_mssql_scope_where",
    "build_session_context_sql",
    "build_statement_config",
    "build_tenant_predicate_sql",
    "cosine_similarity",
    "default_statement_config",
    "driver_profile",
    "escape_mssql_like",
    "escape_sql_literal",
    "extract_mssql_error_number",
    "extract_mssql_sqlstate",
    "is_mssql_table_missing",
    "map_mssql_exception",
    "mssql_constraint_ref",
    "mssql_ensure_utc",
    "mssql_json_dict",
    "mssql_row_value",
    "mssql_table_ref",
    "mssql_vector_distance_sql",
    "mssql_vector_literal",
    "quote_bracket_identifier",
    "rewrite_mssql_placeholders",
    "split_schema_and_table",
)

MSSQL_TABLE_NOT_FOUND_ERROR: Final[int] = 208
_MAX_SESSION_CONTEXT_KEY_LEN: Final[int] = 128
_VECTOR_DISTANCE_METRICS: Final[frozenset[str]] = frozenset({"cosine", "euclidean", "dot"})
_DEFAULT_TENANT_SCOPE: Final[TenantScopeConfig] = TenantScopeConfig()


def driver_profile() -> DriverParameterProfile:
    """Build the SQL Server parameter profile targeting `ParameterStyle.QMARK` for `@P1..@Pn` rewrite."""
    return DriverParameterProfile(
        name="vertebra_mssql",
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
        default_dialect="tsql",
        extras={"json_serializer": encode_json, "json_deserializer": decode_json},
    )


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``tsql`` statement configuration with optional JSON codecs."""
    return build_cached_statement_config(
        "tsql",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
    )


def default_statement_config() -> StatementConfig:
    """Return a fresh default SQL Server `StatementConfig`."""
    return build_statement_config()


def rewrite_mssql_placeholders(sql: str) -> tuple[str, int]:
    """Rewrite `?` and `$1..$n` placeholders into T-SQL `@P1..@Pn` via `MSSQLCore`."""
    return MSSQLCore.rewrite_placeholders(sql)


def quote_bracket_identifier(identifier: str) -> str:
    """Quote a T-SQL identifier segment using square brackets."""
    cleaned = identifier.strip()
    if (cleaned.startswith("[") and cleaned.endswith("]")) or (cleaned.startswith('"') and cleaned.endswith('"')):
        cleaned = cleaned[1:-1].replace("]]", "]").replace('""', '"')
    return f"[{cleaned.replace(']', ']]')}]"


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a T-SQL string literal."""
    return value.replace("'", "''")


def split_schema_and_table(identifier: str, *, default_schema: str = "dbo") -> tuple[str, str]:
    """Split a T-SQL table name into unquoted `(schema, table)` components."""
    cleaned = identifier.strip()
    if not cleaned:
        msg = "Table name must not be empty"
        raise ImproperConfigurationError(msg)
    parts = split_qualified_identifier(cleaned, quote_chars='"', allow_bracket_quotes=True)
    if not parts:
        return default_schema, cleaned
    if len(parts) == 1:
        return default_schema, parts[0]
    return parts[-2], parts[-1]


def mssql_table_ref(table_name: str, *, default_schema: str = "dbo") -> str:
    """Return a bracket-quoted `[schema].[table]` T-SQL reference."""
    schema_name, bare_table = split_schema_and_table(table_name, default_schema=default_schema)
    return f"{quote_bracket_identifier(schema_name)}.{quote_bracket_identifier(bare_table)}"


def mssql_constraint_ref(prefix: str, table_name: str, suffix: str) -> str:
    """Build a deterministic bracket-quoted T-SQL constraint identifier."""
    _, bare_table = split_schema_and_table(table_name)
    return quote_bracket_identifier(f"{prefix}_{bare_table}_{suffix}")


def mssql_row_value(row: Any, key: str, index: int = 0) -> Any:
    """Extract a field from a dict-like or sequence-like row preserving SQL Server casing differences."""
    if isinstance(row, Mapping):
        if key in row:
            return row[key]
        upper_key = key.upper()
        if upper_key in row:
            return row[upper_key]
        lower_key = key.lower()
        for k, v in row.items():
            if str(k).lower() == lower_key:
                return v
        return None
    if isinstance(row, (list, tuple)) and len(row) > index:
        return row[index]
    return getattr(row, key, None)


def mssql_json_dict(value: Any, *, deserializer: Callable[[str], Any] = decode_json) -> dict[str, Any]:
    """Decode a JSON string, bytes, or dict payload from SQL Server into a `dict[str, Any]`."""
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, bytearray):
        value = bytes(value)
    if isinstance(value, memoryview):
        value = value.tobytes()
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return {}
        decoded = deserializer(stripped)
        return dict(decoded) if isinstance(decoded, Mapping) else {}
    return {}


def mssql_ensure_utc(value: Any) -> datetime:
    """Normalize a datetime or ISO-8601 value from SQL Server into a UTC-aware `datetime`."""
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    return datetime.now(UTC)


def extract_mssql_error_number(exc: BaseException | None) -> int | None:
    """Extract numeric SQL Server error code from driver attributes or TDS error text."""
    if exc is None:
        return None
    for attr in ("number", "error_code", "errno"):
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
    matches = _ERROR_NUMBER_PATTERN.findall(str(exc))
    if not matches:
        return None
    last_match = matches[-1]
    return int(last_match[0] or last_match[1])


def extract_mssql_sqlstate(exc: BaseException | None) -> str | None:
    """Extract a 5-character SQLSTATE code from a SQL Server exception."""
    if exc is None:
        return None
    val = getattr(exc, "sqlstate", None)
    if isinstance(val, str) and val.strip():
        return val.strip().upper()
    if hasattr(exc, "args") and len(exc.args) > 1:
        second = exc.args[1]
        if isinstance(second, str) and len(second.strip()) == _SQLSTATE_LENGTH:
            return second.strip().upper()
    msg = str(exc).upper()
    for code in _ODBC_SQLSTATE_MAP:
        if code in msg:
            return code
    return None


def is_mssql_table_missing(exc: BaseException) -> bool:
    """Return `True` when `exc` represents SQL Server error 208 ('Invalid object name')."""
    if extract_mssql_error_number(exc) == MSSQL_TABLE_NOT_FOUND_ERROR:
        return True
    return "invalid object name" in str(exc).lower()


def map_mssql_exception(exc: BaseException) -> SQLSpecError | None:
    """Map SQL Server error numbers (`2601`, `2627`, `547`, `1205`, `208`, etc.) to SQLSpec exceptions."""
    sqlstate = extract_mssql_sqlstate(exc)
    if sqlstate is not None and sqlstate in _ODBC_SQLSTATE_MAP:
        err_cls, desc = _ODBC_SQLSTATE_MAP[sqlstate]
        if sqlstate in {"08S01", "08001"} and "timeout" in str(exc).lower():
            return ConnectionTimeoutError(f"SQL Server SQLSTATE {sqlstate}: {desc}. Original error: {exc}")
        return err_cls(f"SQL Server SQLSTATE {sqlstate}: {desc}. Original error: {exc}")

    err_no = extract_mssql_error_number(exc)
    if err_no == _MSSQL_CONSTRAINT_547:
        msg = str(exc).lower()
        if "check constraint" in msg:
            return CheckViolationError(f"SQL Server error 547: check constraint violation. Original error: {exc}")
        return ForeignKeyViolationError(
            f"SQL Server error 547: foreign key constraint violation. Original error: {exc}"
        )
    if err_no is not None and err_no in _ERROR_CODE_MAP:
        err_cls, desc = _ERROR_CODE_MAP[err_no]
        return err_cls(f"SQL Server error {err_no}: {desc}. Original error: {exc}")

    lower = str(exc).lower()
    if "unique key constraint" in lower or "duplicate key" in lower:
        return UniqueViolationError(f"SQL Server unique constraint violation. Original error: {exc}")
    if "cannot insert the value null" in lower or "does not allow nulls" in lower:
        return NotNullViolationError(f"SQL Server not-null constraint violation. Original error: {exc}")
    if "check constraint" in lower:
        return CheckViolationError(f"SQL Server check constraint violation. Original error: {exc}")
    if "foreign key constraint" in lower:
        return ForeignKeyViolationError(f"SQL Server foreign key constraint violation. Original error: {exc}")
    if "deadlock" in lower:
        return DeadlockError(f"SQL Server deadlock detected. Original error: {exc}")
    if "invalid object name" in lower:
        return SQLParsingError(f"SQL Server invalid object name. Original error: {exc}")
    exc_name = type(exc).__name__
    if exc_name == "IntegrityError":
        return IntegrityError(f"SQL Server integrity error. Original error: {exc}")
    return None


def build_mssql_scope_where(
    app_name: str,
    user_id: str,
    scope_filter: Literal["all", "user", "app"],
) -> tuple[str, tuple[Any, ...]]:
    """Build SQL Server memory scope filter predicate and ordered positional bind values."""
    if scope_filter == "all":
        return "app_name = ? AND ((scope = N'user' AND user_id = ?) OR scope = N'app')", (app_name, user_id)
    if scope_filter == "user":
        return "app_name = ? AND scope = N'user' AND user_id = ?", (app_name, user_id)
    return "app_name = ? AND scope = N'app'", (app_name,)


def escape_mssql_like(value: str) -> str:
    """Escape wildcard characters for T-SQL `LIKE ... ESCAPE N'\\\\'` queries."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_").replace("[", "\\[")


def _validate_session_context_key(setting_name: str) -> str:
    """Validate a SQL Server ``sp_set_session_context`` key against length, emptiness, and NUL bytes."""
    if (
        not setting_name
        or not setting_name.strip()
        or len(setting_name) > _MAX_SESSION_CONTEXT_KEY_LEN
        or "\x00" in setting_name
    ):
        msg = "MSSQL session context setting_name must be a non-empty string <= 128 chars without NUL bytes"
        raise ImproperConfigurationError(msg)
    return setting_name


def build_session_context_sql(
    tenant_value: str,
    config: TenantScopeConfig = _DEFAULT_TENANT_SCOPE,
    *,
    read_only: bool = True,
) -> tuple[str, tuple[str, str, int]]:
    """Build a bound ``EXEC sys.sp_set_session_context`` statement for MSSQL tenant isolation."""
    key = _validate_session_context_key(config.setting_name)
    return (
        "EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?",
        (key, tenant_value, 1 if read_only else 0),
    )


def build_tenant_predicate_sql(
    predicate: TenantPredicate,
    *,
    placeholder: str = "?",
    use_session_context: bool = False,
) -> str:
    """Render a validated T-SQL tenant predicate using a bind placeholder or ``SESSION_CONTEXT``."""
    if not use_session_context:
        return predicate.to_sql_fragment(placeholder=placeholder)
    key = _validate_session_context_key(predicate.config.setting_name)
    session_expr = f"SESSION_CONTEXT(N'{escape_sql_literal(key)}')"
    if predicate.config.parameter_cast:
        session_expr = f"CAST({session_expr} AS {predicate.config.parameter_cast})"
    return f"{predicate.column_reference()} = {session_expr}"


def mssql_vector_literal(embedding: Sequence[float]) -> str:
    """Format a finite numeric float sequence as a SQL Server ``VECTOR`` JSON array literal."""
    if isinstance(embedding, (str, bytes, bytearray)) or len(embedding) == 0:
        msg = "MSSQL vector embedding must be a non-empty sequence of finite numbers"
        raise ImproperConfigurationError(msg)
    values: list[float] = []
    for raw in embedding:
        if isinstance(raw, bool):
            msg = f"MSSQL vector embedding element must be a finite number, got {raw!r}"
            raise ImproperConfigurationError(msg)
        try:
            val = float(raw)
        except (TypeError, ValueError) as exc:
            msg = f"MSSQL vector embedding element must be a finite number, got {raw!r}"
            raise ImproperConfigurationError(msg) from exc
        if not math.isfinite(val):
            msg = f"MSSQL vector embedding element must be finite, got {raw!r}"
            raise ImproperConfigurationError(msg)
        values.append(val)
    return encode_json(values)


def mssql_vector_distance_sql(
    column: str,
    placeholder: str = "?",
    *,
    metric: Literal["cosine", "euclidean", "dot"] = "cosine",
    dimensions: int | None = None,
) -> str:
    """Build a SQL Server 2025 ``VECTOR_DISTANCE`` expression with validated column, metric, and type."""
    cleaned_col = column.strip()
    parts = split_qualified_identifier(cleaned_col, quote_chars='"', allow_bracket_quotes=True) if cleaned_col else []
    if not parts or any(not part for part in parts):
        msg = f"Invalid SQL Server vector column identifier: {column!r}"
        raise ImproperConfigurationError(msg)
    for part in parts:
        try:
            validate_identifier(part, "column", allow_dots=False)
        except ValueError as exc:
            raise ImproperConfigurationError(str(exc)) from exc

    cleaned_placeholder = placeholder.strip()
    if not cleaned_placeholder:
        msg = "MSSQL vector distance placeholder must not be empty"
        raise ImproperConfigurationError(msg)

    normalized_metric = metric.strip().lower()
    if normalized_metric not in _VECTOR_DISTANCE_METRICS:
        msg = f"Unsupported SQL Server vector distance metric: {metric!r}; expected 'cosine', 'euclidean', or 'dot'"
        raise ImproperConfigurationError(msg)

    if dimensions is not None:
        if isinstance(dimensions, bool) or dimensions <= 0:
            msg = f"SQL Server vector dimensions must be a positive integer, got {dimensions!r}"
            raise ImproperConfigurationError(msg)
        vector_type = f"VECTOR({dimensions})"
    else:
        vector_type = "VECTOR"
    return f"VECTOR_DISTANCE('{normalized_metric}', {cleaned_col}, CAST({cleaned_placeholder} AS {vector_type}))"


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    """Compute cosine similarity between two equal-length float vectors."""
    if len(left) != len(right) or not left:
        return 0.0
    dot = 0.0
    norm_left = 0.0
    norm_right = 0.0
    for a, b in zip(left, right, strict=False):
        dot += a * b
        norm_left += a * a
        norm_right += b * b
    denom = math.sqrt(norm_left) * math.sqrt(norm_right)
    return dot / denom if denom > 0.0 else 0.0


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> MSSQLConfig:
    """Build an immutable `MSSQLConfig` from SQLSpec connection settings, URLs, and ODBC strings."""
    merged: dict[str, Any] = {}
    if isinstance(connection_config, Mapping):
        merged.update(connection_config)
    if isinstance(overrides, Mapping):
        merged.update(overrides)

    if "extra" in merged:
        raw_extra = merged.pop("extra")
        if raw_extra is not None:
            if not isinstance(raw_extra, Mapping):
                msg = "MSSQL 'extra' parameter must be a mapping"
                raise ImproperConfigurationError(msg)
            for extra_key, extra_val in raw_extra.items():
                merged.setdefault(str(extra_key), extra_val)

    odbc_parsed = _merge_odbc_connection_string(merged)

    raw_url = merged.pop("url", None)
    raw_dsn = merged.pop("dsn", None)
    url = raw_url or raw_dsn
    url_query_params = _parse_url_query_params(url)

    _extract_entra_auth_config(merged, odbc_parsed, url_query_params)

    _normalize_mssql_aliases_and_timeouts(merged)
    _apply_mssql_driver_features(merged, driver_features)

    merged.pop("driver", None)
    merged.pop("share_pool", None)

    allowed_fields = set(MSSQLConfig.__struct_fields__)
    unknown_keys = sorted(k for k in merged if k not in allowed_fields)
    if unknown_keys:
        joined = ", ".join(unknown_keys)
        msg = f"Unsupported MSSQL pool/connection parameter(s): {joined}"
        raise ImproperConfigurationError(msg)

    cfg_kwargs = dict(merged)
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return MSSQLConfig.from_url(url.strip(), **cfg_kwargs)
    return MSSQLConfig(**cfg_kwargs)


_ERROR_NUMBER_PATTERN: Final[re.Pattern[str]] = re.compile(r"(?:\(([-]?\d+)(?:,|\))|\bMsg\s+([-]?\d+)\b)")
_MSSQL_CONSTRAINT_547: Final[int] = 547
_SQLSTATE_LENGTH: Final[int] = 5
_ODBC_SQLSTATE_MAP: Final[dict[str, tuple[type[SQLSpecError], str]]] = {
    "08S01": (DatabaseConnectionError, "communication link failure"),
    "08001": (DatabaseConnectionError, "unable to connect to data source"),
    "HYT00": (QueryTimeoutError, "query timeout expired"),
    "HY008": (QueryTimeoutError, "operation canceled"),
}
_ERROR_CODE_MAP: Final[dict[int, tuple[type[SQLSpecError], str]]] = {
    220: (DataError, "arithmetic overflow error"),
    258: (QueryTimeoutError, "timeout waiting for latch"),
    2601: (UniqueViolationError, "unique constraint violation"),
    2627: (UniqueViolationError, "unique constraint violation"),
    3617: (QueryTimeoutError, "query canceled by user or attention event"),
    3930: (TransactionError, "current transaction cannot be committed"),
    515: (NotNullViolationError, "not-null constraint violation"),
    18456: (PermissionDeniedError, "permission denied"),
    229: (PermissionDeniedError, "permission denied"),
    230: (PermissionDeniedError, "permission denied"),
    262: (PermissionDeniedError, "permission denied"),
    4060: (DatabaseConnectionError, "database connection error"),
    53: (DatabaseConnectionError, "database connection error"),
    1205: (DeadlockError, "deadlock detected"),
    3960: (SerializationConflictError, "snapshot isolation conflict"),
    -2: (QueryTimeoutError, "query timeout"),
    1222: (QueryTimeoutError, "lock request time out period exceeded"),
    102: (SQLParsingError, "SQL syntax error"),
    105: (SQLParsingError, "unclosed quotation mark"),
    156: (SQLParsingError, "incorrect syntax near keyword"),
    207: (SQLParsingError, "invalid column name"),
    208: (SQLParsingError, "invalid object name"),
    241: (DataError, "data conversion error"),
    242: (DataError, "datetime conversion out of range"),
    245: (DataError, "data conversion error"),
    2628: (DataError, "string or binary data would be truncated"),
    8114: (DataError, "data conversion error"),
    8115: (DataError, "arithmetic overflow error"),
    8152: (DataError, "string or binary data would be truncated"),
    1105: (OperationalError, "operational error"),
    20003: (QueryTimeoutError, "query timeout expired"),
    20002: (DatabaseConnectionError, "server connection failed"),
    20009: (DatabaseConnectionError, "unable to connect: host unreachable or server down"),
    20047: (DatabaseConnectionError, "connection closed or broken"),
}
_ENTRA_PROVIDER_FIELD_KEYS: Final[tuple[str, ...]] = (
    "tenant_id",
    "client_id",
    "client_secret",
    "federated_token_file",
    "authority_host",
    "token_endpoint",
    "imds_endpoint",
    "scope",
)
_ENTRA_AUTH_MODE_KEYS: Final[tuple[str, ...]] = ("fedauth", "authentication")
_SUPPORTED_ENTRA_AUTH_MODES: Final[frozenset[str]] = frozenset(
    {
        "activedirectoryserviceprincipal",
        "activedirectoryworkloadidentity",
        "activedirectorymanagedidentity",
        "activedirectorymsi",
        "activedirectorydefault",
        "activedirectoryinteractive",
    }
)
_ODBC_KEY_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("database", "database"),
    ("db", "database"),
    ("uid", "user"),
    ("user", "user"),
    ("username", "user"),
    ("pwd", "password"),
    ("password", "password"),
    ("hostnameincertificate", "server_name"),
    ("hostname_in_certificate", "server_name"),
    ("encrypt", "encryption"),
    ("encryption", "encryption"),
    ("app", "application_name"),
    ("appname", "application_name"),
    ("applicationname", "application_name"),
    ("application name", "application_name"),
)
_MSSQL_ALIAS_MAP: Final[tuple[tuple[str, str], ...]] = (
    ("db", "database"),
    ("uid", "user"),
    ("username", "user"),
    ("pwd", "password"),
    ("encrypt", "encryption"),
    ("hostname_in_certificate", "server_name"),
    ("hostnameincertificate", "server_name"),
    ("appname", "application_name"),
    ("trust", "trust_server_certificate"),
    ("trustservercertificate", "trust_server_certificate"),
    ("min_size", "pool_min_size"),
    ("max_size", "pool_max_size"),
)


def _parse_bool_option(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return None


def _parse_server_host_port(server_value: str) -> tuple[str, int | None]:
    raw = server_value.strip()
    if raw.lower().startswith("tcp:"):
        raw = raw[4:]
    if "," in raw:
        host_part, port_part = raw.rsplit(",", 1)
        try:
            return host_part.strip(), int(port_part.strip())
        except ValueError:
            return host_part.strip(), None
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


def _merge_odbc_connection_string(merged: dict[str, Any]) -> dict[str, str]:
    """Parse an optional ODBC `connection_string` entry, merge defaults into `merged`, and return parsed keys."""
    odbc_str = merged.pop("connection_string", None)
    if not isinstance(odbc_str, str) or not odbc_str.strip():
        return {}
    odbc_parsed: dict[str, str] = {}
    for raw_key, raw_val in parse_odbc_connection_string(odbc_str):
        odbc_parsed[raw_key.strip().lower()] = raw_val
    server_raw = odbc_parsed.get("server") or odbc_parsed.get("address") or odbc_parsed.get("addr")
    if server_raw:
        parsed_host, parsed_port = _parse_server_host_port(server_raw)
        if parsed_host and "host" not in merged:
            merged["host"] = parsed_host
        if parsed_port is not None and "port" not in merged:
            merged["port"] = parsed_port
    for odbc_key, target in _ODBC_KEY_MAP:
        if odbc_key in odbc_parsed and target not in merged:
            merged[target] = odbc_parsed[odbc_key]
    trust_val = odbc_parsed.get("trustservercertificate") or odbc_parsed.get("trust")
    if trust_val is not None and "trust_server_certificate" not in merged:
        parsed_trust = _parse_bool_option(trust_val)
        if parsed_trust is None:
            msg = f"Unsupported MSSQL trust_server_certificate value: {trust_val!r}"
            raise ImproperConfigurationError(msg)
        merged["trust_server_certificate"] = parsed_trust
    intent_val = odbc_parsed.get("applicationintent") or odbc_parsed.get("application_intent")
    if intent_val is not None and "read_only_intent" not in merged:
        merged["read_only_intent"] = _parse_application_intent(intent_val)
    return odbc_parsed


def _normalize_mssql_aliases_and_timeouts(merged: dict[str, Any]) -> None:
    """Normalize MSSQL parameter aliases, TLS/pool options, and timeout seconds to milliseconds."""
    raw_server = merged.pop("server", None)
    raw_address = merged.pop("address", None)
    raw_addr = merged.pop("addr", None)
    server_val = raw_server or raw_address or raw_addr
    if isinstance(server_val, str) and server_val.strip() and "host" not in merged:
        parsed_host, parsed_port = _parse_server_host_port(server_val)
        if parsed_host:
            merged["host"] = parsed_host
        if parsed_port is not None and "port" not in merged:
            merged["port"] = parsed_port

    for alias, target in _MSSQL_ALIAS_MAP:
        if alias in merged:
            alias_val = merged.pop(alias)
            if target not in merged:
                merged[target] = alias_val

    raw_intent_snake = merged.pop("application_intent", None)
    raw_intent_flat = merged.pop("applicationintent", None)
    raw_intent = raw_intent_snake if raw_intent_snake is not None else raw_intent_flat
    if raw_intent is not None and "read_only_intent" not in merged:
        merged["read_only_intent"] = _parse_application_intent(raw_intent)

    if "encryption" in merged:
        merged["encryption"] = _normalize_encryption_option(merged["encryption"])

    if "trust_server_certificate" in merged:
        raw_trust = merged["trust_server_certificate"]
        parsed_trust = _parse_bool_option(raw_trust)
        if parsed_trust is None:
            msg = f"Unsupported MSSQL trust_server_certificate value: {raw_trust!r}"
            raise ImproperConfigurationError(msg)
        merged["trust_server_certificate"] = parsed_trust

    for pool_size_key in ("pool_min_size", "pool_max_size"):
        if pool_size_key in merged:
            raw_size = merged[pool_size_key]
            if isinstance(raw_size, bool) or not isinstance(raw_size, int):
                msg = f"MSSQL {pool_size_key} must be an integer, got {raw_size!r}"
                raise ImproperConfigurationError(msg)

    if "connect_timeout_ms" not in merged:
        for timeout_key in ("connect_timeout", "login_timeout", "connection_timeout"):
            val = merged.pop(timeout_key, None)
            if val is not None:
                merged["connect_timeout_ms"] = max(1, int(float(val) * 1000))
                break
    for stale_timeout in ("connect_timeout", "login_timeout", "connection_timeout"):
        merged.pop(stale_timeout, None)

    if "query_timeout_ms" not in merged:
        for q_key in ("command_timeout", "timeout"):
            val = merged.pop(q_key, None)
            if val is not None:
                merged["query_timeout_ms"] = max(1, int(float(val) * 1000))
                break
    merged.pop("command_timeout", None)
    merged.pop("timeout", None)


def _apply_mssql_driver_features(merged: dict[str, Any], driver_features: Mapping[str, Any] | None) -> None:
    """Apply Cloud SQL and connector retry defaults from `driver_features` into `merged`."""
    if not isinstance(driver_features, Mapping):
        return
    if "cloud_sql_instance" not in merged:
        if driver_features.get("cloud_sql_instance"):
            merged["cloud_sql_instance"] = driver_features["cloud_sql_instance"]
        if driver_features.get("cloudsql_ip_type") and "cloudsql_ip_type" not in merged:
            merged["cloudsql_ip_type"] = str(driver_features["cloudsql_ip_type"])
        if driver_features.get("cloudsql_auth_type") and "cloudsql_auth_type" not in merged:
            merged["cloudsql_auth_type"] = str(driver_features["cloudsql_auth_type"])
        if driver_features.get("enable_iam_auth") and "cloudsql_auth_type" not in merged:
            merged["cloudsql_auth_type"] = "IAM"
    for retry_key in ("connector_retry_count", "connector_retry_delay", "connector_retry_max_delay"):
        if retry_key in driver_features and retry_key not in merged:
            merged[retry_key] = driver_features[retry_key]


def _pop_case_insensitive(mapping: dict[str, Any], target_key: str) -> tuple[bool, Any]:
    """Pop all case-variants of `target_key` from `mapping` and return `(found, value)`."""
    found = False
    value: Any = None
    matching_keys = [k for k in mapping if str(k).strip().lower() == target_key]
    for key in matching_keys:
        found = True
        value = mapping.pop(key)
    return found, value


def _parse_url_query_params(url: Any) -> dict[str, str]:
    """Extract lowercase-keyed query parameters from a URL or DSN string when present."""
    if not isinstance(url, str):
        return {}
    cleaned = url.strip()
    if not cleaned:
        return {}
    parsed = urlparse(cleaned)
    if not parsed.query:
        return {}
    return {key.strip().lower(): value for key, value in parse_qsl(parsed.query, keep_blank_values=True)}


def _extract_entra_auth_config(
    merged: dict[str, Any],
    odbc_parsed: Mapping[str, str] | None = None,
    url_query_params: Mapping[str, str] | None = None,
) -> None:
    """Validate Entra modes, reject ROPC, and forward non-ROPC credentials to `aad_token` or `token_provider`."""
    odbc_map = odbc_parsed or {}
    url_map = url_query_params or {}

    provider_kwargs: dict[str, Any] = {}
    for key in _ENTRA_PROVIDER_FIELD_KEYS:
        if key in odbc_map:
            provider_kwargs[key] = odbc_map[key]
        if key in url_map:
            provider_kwargs[key] = url_map[key]
        found, val = _pop_case_insensitive(merged, key)
        if found:
            if val is not None:
                provider_kwargs[key] = val
            else:
                provider_kwargs.pop(key, None)

    auth_modes: dict[str, Any] = {}
    for key in _ENTRA_AUTH_MODE_KEYS:
        if key in odbc_map:
            auth_modes[key] = odbc_map[key]
        if key in url_map:
            auth_modes[key] = url_map[key]
        found, val = _pop_case_insensitive(merged, key)
        if found:
            if val is not None:
                auth_modes[key] = val
            else:
                auth_modes.pop(key, None)

    odbc_aad = odbc_map.get("aad_token")
    odbc_access = odbc_map.get("access_token")
    odbc_token = odbc_aad if odbc_aad is not None else odbc_access
    url_aad = url_map.get("aad_token")
    url_access = url_map.get("access_token")
    url_token = url_aad if url_aad is not None else url_access
    found_aad, merged_aad = _pop_case_insensitive(merged, "aad_token")
    found_access, merged_access = _pop_case_insensitive(merged, "access_token")
    if found_aad and merged_aad is not None:
        resolved_token: Any = merged_aad
    elif found_access and merged_access is not None:
        resolved_token = merged_access
    elif found_aad or found_access:
        resolved_token = None
    elif url_token is not None:
        resolved_token = url_token
    else:
        resolved_token = odbc_token

    normalized_modes: dict[str, str] = {}
    entra_auth_requested = False
    sql_password_requested = False
    for key, raw_mode in auth_modes.items():
        if not isinstance(raw_mode, str):
            msg = f"MSSQL {key} must be a string, got {raw_mode!r}"
            raise ImproperConfigurationError(msg)
        normalized = raw_mode.strip().lower().replace("_", "").replace("-", "").replace(" ", "")
        if normalized == "activedirectorypassword":
            msg = (
                "MSSQL authentication='ActiveDirectoryPassword' (Microsoft Entra ID ROPC username/password "
                "grant) is unsupported. Pass AzureEntraTokenProvider via token_provider= using client "
                "credentials, Workload Identity, Managed Identity/IMDS, or a custom fetcher instead."
            )
            raise ImproperConfigurationError(msg)
        if key == "authentication" and normalized == "sqlpassword":
            sql_password_requested = True
        elif normalized in _SUPPORTED_ENTRA_AUTH_MODES:
            entra_auth_requested = True
        else:
            msg = (
                f"Unsupported MSSQL {key}={raw_mode!r}; expected ActiveDirectoryServicePrincipal, "
                "ActiveDirectoryWorkloadIdentity, ActiveDirectoryManagedIdentity, "
                "ActiveDirectoryDefault, or ActiveDirectoryInteractive "
                "(ActiveDirectoryPassword ROPC is unsupported)"
            )
            raise ImproperConfigurationError(msg)
        normalized_modes[key] = normalized

    if len(set(normalized_modes.values())) > 1:
        msg = f"Conflicting MSSQL authentication and fedauth modes: {auth_modes!r}"
        raise ImproperConfigurationError(msg)

    if sql_password_requested and (provider_kwargs or resolved_token is not None):
        msg = "MSSQL authentication='SqlPassword' cannot be combined with Microsoft Entra credential parameters"
        raise ImproperConfigurationError(msg)

    if resolved_token is not None and not isinstance(resolved_token, str):
        msg = f"MSSQL aad_token must be a string, got {resolved_token!r}"
        raise ImproperConfigurationError(msg)

    if merged.get("token_provider") is None:
        if resolved_token is not None:
            merged["aad_token"] = resolved_token
        elif found_aad or found_access:
            merged["aad_token"] = None
        if entra_auth_requested or provider_kwargs:
            merged["token_provider"] = AzureEntraTokenProvider(**provider_kwargs)


def _normalize_encryption_option(value: Any) -> str:
    """Normalize boolean or string MSSQL `encrypt`/`encryption` values for `MSSQLConfig`."""
    if isinstance(value, bool):
        return "required" if value else "off"
    if isinstance(value, str):
        stripped = value.strip()
        lowered = stripped.lower()
        if lowered == "1":
            return "required"
        if lowered == "0":
            return "off"
        return stripped
    msg = f"Unsupported MSSQL encryption value: {value!r}; expected bool or str"
    raise ImproperConfigurationError(msg)


def _parse_application_intent(value: Any) -> bool:
    """Convert an MSSQL `application_intent` string into `read_only_intent` boolean."""
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"readonly", "read_only"}:
            return True
        if lowered in {"readwrite", "read_write"}:
            return False
    msg = f"Unsupported MSSQL application_intent value: {value!r}; expected 'ReadOnly' or 'ReadWrite'"
    raise ImproperConfigurationError(msg)
