"""MySQL and MariaDB SQLSpec core statement compilation, coercion, and error helpers."""

import re
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
    TypedParameter,
)
from sqlspec.core.type_converter import build_decimal_converter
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
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)

from vertebra.db.adapters.mysql.config import MySQLConfig
from vertebra.extensions.sqlspec.driver._helpers import (
    URL_ALIAS_KEYS,
    extract_url_alias,
)
from vertebra.extensions.sqlspec.statement import build_cached_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "MYSQL_TABLE_NOT_FOUND_ERRNO",
    "build_connection_config",
    "build_statement_config",
    "default_statement_config",
    "driver_profile",
    "is_mysql_table_missing",
    "map_mysql_exception",
    "mysql_index_options",
    "mysql_table_options",
)

MYSQL_TABLE_NOT_FOUND_ERRNO = 1146


def driver_profile() -> DriverParameterProfile:
    """Build the MySQL driver parameter profile using `ParameterStyle.QMARK` (`?`) execution."""
    decimal_converter = build_decimal_converter(mode="string")
    coercions: dict[type, Callable[[Any], Any]] = {
        bool: int,
        datetime: _coerce_mysql_datetime,
        TypedParameter: _unwrap_typed_parameter,
        type(None): _identity,
    }
    return DriverParameterProfile(
        name="vertebra_mysql",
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
        custom_type_coercions=coercions,
        default_dialect="mysql",
        extras={
            "json_serializer": encode_json,
            "json_deserializer": decode_json,
            "decimal_converter": decimal_converter,
        },
    )


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Serialize non-string declared JSON and JSONB values for MySQL parameter binding."""
    _ = declared_type
    if value is None or isinstance(value, str):
        return value
    return encode_json(value)


def build_statement_config(
    *,
    json_serializer: Callable[[Any], str] | None = None,
    json_deserializer: Callable[[str], Any] | None = None,
) -> StatementConfig:
    """Build a ``mysql`` statement configuration with optional JSON codecs."""
    coercer = (
        _coerce_declared_json
        if json_serializer is None
        else lambda value, _declared_type: value if value is None or isinstance(value, str) else json_serializer(value)
    )
    return build_cached_statement_config(
        "mysql",
        driver_profile,
        json_serializer=json_serializer,
        json_deserializer=json_deserializer,
        declared_json_coercer=coercer,
    )


def default_statement_config() -> StatementConfig:
    """Return the default `ParameterStyle.QMARK` MySQL statement configuration."""
    return build_statement_config()


def map_mysql_exception(exc: BaseException) -> Exception | None:
    """Map native MySQL or MariaDB errors onto `sqlspec.exceptions.*` preserving causes."""
    if isinstance(exc, SQLSpecError):
        return exc
    errno, sqlstate = _extract_errno_and_sqlstate(exc)
    msg = str(exc)

    target: type[SQLSpecError] | None = None
    if errno is not None:
        target = _ERRNO_MAP.get(errno)
        if target is None and 1064 <= errno < 1100:
            target = SQLParsingError

    if target is None and sqlstate:
        if sqlstate == "23505":
            target = UniqueViolationError
        elif sqlstate == "23503":
            target = ForeignKeyViolationError
        elif sqlstate == "23502":
            target = NotNullViolationError
        elif sqlstate == "23514":
            target = CheckViolationError
        elif sqlstate == "40001":
            target = DeadlockError
        elif sqlstate.startswith("23"):
            target = IntegrityError
        elif sqlstate.startswith("28"):
            target = PermissionDeniedError
        elif sqlstate.startswith("40"):
            target = TransactionError
        elif sqlstate.startswith("42"):
            target = SQLParsingError
        elif sqlstate.startswith("08"):
            target = DatabaseConnectionError
        elif sqlstate.startswith("22"):
            target = DataError

    if target is None:
        cls_name = type(exc).__name__
        if cls_name == "IntegrityError":
            target = IntegrityError
        elif cls_name in {"SerializationFailure", "DeadlockError"}:
            target = DeadlockError
        elif cls_name == "QueryCancelledError":
            target = OperationCancelledError
        elif cls_name == "ConnectionFailure":
            target = DatabaseConnectionError
        elif cls_name == "ProgrammingError":
            target = SQLParsingError
        elif cls_name == "DataError":
            target = DataError
        elif cls_name == "OperationalError":
            target = OperationalError

    if target is None:
        return None
    mapped = target(f"MySQL error [{sqlstate or errno}]: {msg}" if (sqlstate or errno) else msg)
    mapped.__cause__ = exc
    return mapped


def is_mysql_table_missing(exc: BaseException) -> bool:
    """Return whether an exception represents a missing MySQL or MariaDB table (`1146` / `42S02`)."""
    errno, sqlstate = _extract_errno_and_sqlstate(exc)
    if errno == MYSQL_TABLE_NOT_FOUND_ERRNO or sqlstate == "42S02":
        return True
    lower = str(exc).lower()
    return "doesn't exist" in lower or "does not exist" in lower or "unknown table" in lower


def mysql_table_options(config_section: Mapping[str, Any], key: str = "table_options") -> str:
    """Extract and validate raw MySQL DDL table options from extension configuration."""
    value = config_section.get(key)
    if value is None:
        return ""
    if not isinstance(value, str):
        msg = f"MySQL extension config '{key}' must be a string"
        raise ImproperConfigurationError(msg)
    cleaned = value.strip()
    return f" {cleaned}" if cleaned else ""


def mysql_index_options(config_section: Mapping[str, Any], key: str = "index_options") -> str:
    """Extract and validate raw MySQL inline index options from extension configuration."""
    return mysql_table_options(config_section, key=key)


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> MySQLConfig:
    """Build an immutable `MySQLConfig` from SQLSpec `connection_config` and keyword overrides."""
    merged: dict[str, Any] = {}
    if isinstance(connection_config, Mapping):
        merged.update(connection_config)
    if isinstance(overrides, Mapping):
        merged.update(overrides)

    url = extract_url_alias(overrides) or extract_url_alias(connection_config)
    for alias in URL_ALIAS_KEYS:
        merged.pop(alias, None)

    if isinstance(driver_features, Mapping):
        if "cloud_sql_instance" not in merged and driver_features.get("cloud_sql_instance"):
            merged["cloud_sql_instance"] = driver_features["cloud_sql_instance"]
        if "enable_iam_auth" in driver_features and "enable_iam_auth" not in merged:
            merged["enable_iam_auth"] = bool(driver_features["enable_iam_auth"])
        for retry_key in ("connector_retry_count", "connector_retry_delay", "connector_retry_max_delay"):
            if retry_key in driver_features and retry_key not in merged:
                merged[retry_key] = driver_features[retry_key]

    if "connect_timeout" not in merged and "timeout" in merged:
        merged["connect_timeout"] = merged.pop("timeout")
    else:
        merged.pop("timeout", None)

    for ignored_key in (
        "pool_recycle_seconds",
        "health_check_interval",
        "connection_validation_sql",
        "driver_features",
    ):
        merged.pop(ignored_key, None)

    allowed_fields = set(MySQLConfig.__struct_fields__)
    cfg_kwargs = {k: v for k, v in merged.items() if k in allowed_fields}
    if broker is not None and "broker" not in cfg_kwargs:
        cfg_kwargs["broker"] = broker

    if isinstance(url, str) and url.strip():
        return MySQLConfig.from_url(url.strip(), **cfg_kwargs)
    return MySQLConfig(**cfg_kwargs)


_SERVER_ERR_RE = re.compile(r"ERROR\s+(\d+)\s+\(([0-9A-Z]{5})\):")
_ERRNO_GROUPS: tuple[tuple[type[SQLSpecError], tuple[int, ...]], ...] = (
    (UniqueViolationError, (1062, 1169, 1586)),
    (ForeignKeyViolationError, (1216, 1217, 1451, 1452)),
    (NotNullViolationError, (1048, 1364)),
    (CheckViolationError, (3819, 4025)),
    (PermissionDeniedError, (1044, 1045, 1142)),
    (DeadlockError, (1213,)),
    (QueryTimeoutError, (1205, 1969, 3024)),
    (OperationCancelledError, (1317,)),
    (ConnectionTimeoutError, (2013,)),
    (
        DatabaseConnectionError,
        (
            1040,
            1042,
            1043,
            1047,
            1053,
            1152,
            1153,
            1154,
            1155,
            1156,
            1157,
            1158,
            1159,
            1160,
            1161,
            2002,
            2003,
            2004,
            2005,
            2006,
            2026,
            2055,
            4031,
        ),
    ),
    (DataError, (1264, 1265, 1292, 1366, 1406, 1411, 1690, 3140, 3141, 3142, 3143)),
    (SQLParsingError, (1049, 1050, 1051, 1054, 1064, 1146, 1305)),
    (OperationalError, (1061, 1091)),
)
_ERRNO_MAP: dict[int, type[SQLSpecError]] = {code: err_cls for err_cls, codes in _ERRNO_GROUPS for code in codes}


def _identity(value: Any) -> Any:
    """Return ``value`` unchanged for null type coercion."""
    return value


def _coerce_mysql_datetime(value: datetime) -> datetime:
    """Strip timezone metadata from aware `datetime` values for MySQL bind compatibility."""
    if value.tzinfo is not None:
        return value.replace(tzinfo=None)
    return value


def _unwrap_typed_parameter(value: TypedParameter) -> Any:
    """Unwrap nested `TypedParameter` wrappers and apply MySQL scalar coercions."""
    unwrapped: Any = value
    while isinstance(unwrapped, TypedParameter):
        unwrapped = unwrapped.value
    if isinstance(unwrapped, bool):
        return int(unwrapped)
    if isinstance(unwrapped, datetime) and unwrapped.tzinfo is not None:
        return unwrapped.replace(tzinfo=None)
    return unwrapped


def _extract_errno_and_sqlstate(exc: BaseException) -> tuple[int | None, str | None]:
    errno: int | None = None
    sqlstate: str | None = None
    raw_errno = getattr(exc, "vendor_code", None)
    if raw_errno is None:
        raw_errno = getattr(exc, "errno", None)
    if isinstance(raw_errno, int):
        errno = raw_errno
    args = getattr(exc, "args", ())
    if errno is None and args and isinstance(args[0], int):
        errno = int(args[0])
    raw_state = getattr(exc, "sqlstate", None)
    if isinstance(raw_state, str) and raw_state:
        sqlstate = raw_state
    if errno is None:
        match = _SERVER_ERR_RE.search(str(exc))
        if match is not None:
            errno = int(match.group(1))
            if sqlstate is None:
                sqlstate = match.group(2)
    return errno, sqlstate
