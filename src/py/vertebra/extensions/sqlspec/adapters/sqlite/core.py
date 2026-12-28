"""SQLite adapter core helpers for statement config, bind formatting, PRAGMAs, and metadata shaping."""

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from sqlspec.core import (
    DriverParameterProfile,
    ParameterStyle,
    StatementConfig,
)
from sqlspec.core.type_converter import build_decimal_converter, build_uuid_coercions
from sqlspec.data_dictionary.dialects.sqlite import list_sqlite_available_features, resolve_sqlite_json_type
from sqlspec.data_dictionary.dialects.sqlite.config import (
    format_sqlite_schema_prefix,
    normalize_sqlite_schema_name,
    sqlite_check_constraints,
    sqlite_constraint_metadata,
    sqlite_generated_expressions,
    sqlite_object_ddl_result,
    sqlite_schema_ddl_results,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    IntegrityError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    SQLParsingError,
    UniqueViolationError,
)

from vertebra.db.adapters.sqlite.config import SQLiteConfig
from vertebra.extensions.sqlspec.driver._helpers import ensure_utc
from vertebra.extensions.sqlspec.statement import native_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "JULIAN_EPOCH",
    "SECONDS_PER_DAY",
    "SQLITE_TABLE_NOT_FOUND_TEXT",
    "apply_pragmas_async",
    "apply_pragmas_sync",
    "build_connection_config",
    "datetime_to_julian",
    "default_statement_config",
    "driver_profile",
    "extension_pragma_statements",
    "format_sqlite_schema_prefix",
    "julian_to_datetime",
    "list_sqlite_available_features",
    "map_sqlite_exception",
    "native_statement_config",
    "normalize_sqlite_schema_name",
    "render_pragmas",
    "resolve_sqlite_json_type",
    "sqlite_check_constraints",
    "sqlite_constraint_metadata",
    "sqlite_generated_expressions",
    "sqlite_object_ddl_result",
    "sqlite_schema_ddl_results",
)

JULIAN_EPOCH = 2440587.5
SECONDS_PER_DAY = 86400.0
SQLITE_TABLE_NOT_FOUND_TEXT = "no such table"


def driver_profile() -> DriverParameterProfile:
    """Build the SQLite driver parameter profile accepting `?` and `:name` input and executing as `?`."""
    decimal_converter = build_decimal_converter(mode="string")
    return DriverParameterProfile(
        name="vertebra_sqlite",
        default_style=ParameterStyle.QMARK,
        supported_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_style=ParameterStyle.QMARK,
        supported_execution_styles={ParameterStyle.QMARK},
        has_native_list_expansion=False,
        preserve_parameter_format=True,
        needs_static_script_compilation=False,
        allow_mixed_parameter_styles=False,
        preserve_original_params_for_many=True,
        json_serializer_strategy="helper",
        custom_type_coercions={
            **build_uuid_coercions(native=False),
            type(None): _identity,
        },
        extras={
            "json_serializer": encode_json,
            "json_deserializer": decode_json,
            "decimal_converter": decimal_converter,
        },
    )


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Serialize non-string declared JSON and JSONB values for SQLite parameter binding."""
    _ = declared_type
    if value is None or isinstance(value, str):
        return value
    return encode_json(value)


def default_statement_config() -> StatementConfig:
    """Return the default SQLite `StatementConfig` accepting `?` and `:name` input and executing as `?`."""
    return native_statement_config(
        "sqlite",
        ParameterStyle.QMARK,
        supported_styles=(ParameterStyle.QMARK, ParameterStyle.NAMED_COLON),
        supported_execution_styles=(ParameterStyle.QMARK,),
        declared_json_coercer=_coerce_declared_json,
    )


def datetime_to_julian(dt: datetime | None) -> float | None:
    """Convert an aware or naive UTC `datetime` to SQLite Julian Day float."""
    if dt is None:
        return None
    epoch_seconds = (ensure_utc(dt) - _EPOCH_UNIX).total_seconds()
    return JULIAN_EPOCH + (epoch_seconds / SECONDS_PER_DAY)


def julian_to_datetime(julian: float | int | str | None) -> datetime | None:
    """Convert a SQLite Julian Day number or ISO string back into a UTC `datetime`."""
    if julian is None:
        return None
    if isinstance(julian, str):
        stripped = julian.strip()
        try:
            julian_num = float(stripped)
        except ValueError:
            return ensure_utc(stripped)
        return datetime.fromtimestamp((julian_num - JULIAN_EPOCH) * SECONDS_PER_DAY, tz=UTC)
    return datetime.fromtimestamp((float(julian) - JULIAN_EPOCH) * SECONDS_PER_DAY, tz=UTC)


def render_pragmas(pragmas: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Validate and format a mapping of SQLite PRAGMA names to normalized `(name, value)` pairs."""
    rendered: list[tuple[str, str]] = []
    for raw_name, raw_value in pragmas.items():
        name = str(raw_name).strip()
        if not _PRAGMA_NAME_PATTERN.match(name):
            msg = f"Invalid SQLite PRAGMA name: {raw_name!r}"
            raise ImproperConfigurationError(msg)
        if isinstance(raw_value, bool):
            formatted = "ON" if raw_value else "OFF"
        elif isinstance(raw_value, int):
            formatted = str(raw_value)
        elif isinstance(raw_value, str):
            formatted = raw_value.strip()
            if not _PRAGMA_VALUE_PATTERN.match(formatted):
                msg = f"Invalid SQLite PRAGMA value for {name}: {raw_value!r}"
                raise ImproperConfigurationError(msg)
        else:
            msg = f"Unsupported SQLite PRAGMA value type for {name}: {type(raw_value).__name__}"
            raise ImproperConfigurationError(msg)
        rendered.append((name, formatted))
    return rendered


def extension_pragma_statements(config: Any, section: str) -> list[str]:
    """Build SQLite PRAGMA statements from an extension configuration section."""
    ext_cfg = getattr(config, "extension_config", {})
    section_cfg = ext_cfg.get(section, {}) if isinstance(ext_cfg, Mapping) else {}
    if not isinstance(section_cfg, Mapping):
        return []
    use_profile = bool(section_cfg.get("pragma_profile", False))
    overrides = section_cfg.get("pragma_overrides")
    statements: list[str] = []
    seen_names: set[str] = set()
    if overrides is not None:
        if not isinstance(overrides, Mapping):
            msg = f"extension_config['{section}']['pragma_overrides'] must be a mapping of PRAGMA names to values"
            raise ImproperConfigurationError(msg)
        override_pairs = render_pragmas(overrides)
        for name, _val in override_pairs:
            seen_names.add(name.lower())
        if use_profile:
            for prof_name, prof_val in _EXTENSION_PRAGMA_PROFILE:
                if prof_name.lower() not in seen_names:
                    statements.append(f"PRAGMA {prof_name} = {prof_val}")
        for name, val in override_pairs:
            statements.append(f"PRAGMA {name} = {val}")
        return statements
    if use_profile:
        for prof_name, prof_val in _EXTENSION_PRAGMA_PROFILE:
            statements.append(f"PRAGMA {prof_name} = {prof_val}")
    return statements


def apply_pragmas_sync(driver: Any, statements: Sequence[str]) -> None:
    """Execute SQLite PRAGMA statements sequentially via a synchronous driver."""
    for statement in statements:
        driver.execute(statement)


async def apply_pragmas_async(driver: Any, statements: Sequence[str]) -> None:
    """Execute SQLite PRAGMA statements sequentially via an asynchronous driver."""
    for statement in statements:
        await driver.execute(statement)


def build_connection_config(
    connection_config: Mapping[str, Any] | None = None,
    driver_features: Mapping[str, Any] | None = None,
    broker: Any = None,
    overrides: Mapping[str, Any] | None = None,
) -> SQLiteConfig:
    """Construct a native `SQLiteConfig` from SQLSpec connection parameters and shared `:memory:` URIs."""
    merged: dict[str, Any] = {}
    if isinstance(connection_config, Mapping):
        merged.update(connection_config)
    if isinstance(overrides, Mapping):
        merged.update(overrides)

    url = merged.pop("url", None) or merged.pop("dsn", None)
    database = merged.pop("database", None)
    path = merged.pop("path", None)
    uri_flag = bool(merged.pop("uri", False))
    timeout = merged.pop("timeout", None)
    enable_foreign_keys = merged.pop("enable_foreign_keys", None)
    enable_optimizations = merged.pop("enable_optimizations", None)
    pragmas = merged.pop("pragmas", None)
    if isinstance(driver_features, Mapping) and pragmas is None:
        pragmas = driver_features.get("pragmas")
    if isinstance(pragmas, Mapping):
        render_pragmas(pragmas)

    for ignored_key in (
        "detect_types",
        "isolation_level",
        "check_same_thread",
        "factory",
        "cached_statements",
        "autocommit",
        "pool_recycle_seconds",
        "health_check_interval",
        "extra",
    ):
        merged.pop(ignored_key, None)

    if timeout is not None and "busy_timeout_ms" not in merged:
        merged["busy_timeout_ms"] = int(float(timeout) * 1000)
    if enable_foreign_keys is not None and "foreign_keys" not in merged:
        merged["foreign_keys"] = bool(enable_foreign_keys)
    if enable_optimizations is not None and "wal_mode" not in merged:
        merged["wal_mode"] = bool(enable_optimizations)
    if broker is not None and "broker" not in merged:
        merged["broker"] = broker

    if url:
        return SQLiteConfig.from_url(str(url), **merged)

    target = path if path is not None else database
    if target is not None:
        target_str = str(target)
        if uri_flag and not target_str.startswith("file:") and target_str != ":memory:":
            target_str = f"file:{target_str}"
        merged["path"] = target_str
        merged["database"] = target_str
    return SQLiteConfig(**merged)


def map_sqlite_exception(exc: BaseException) -> Exception | None:
    """Map SQLite extended messages and error strings onto SQLSpec exception subclasses."""
    msg = str(exc)
    lower = msg.lower()
    if (
        "unique constraint failed" in lower
        or "sqlite_constraint_unique" in lower
        or "sqlite_constraint_primarykey" in lower
    ):
        return UniqueViolationError(msg)
    if "foreign key constraint failed" in lower or "sqlite_constraint_foreignkey" in lower:
        return ForeignKeyViolationError(msg)
    if "not null constraint failed" in lower or "sqlite_constraint_notnull" in lower:
        return NotNullViolationError(msg)
    if "check constraint failed" in lower or "sqlite_constraint_check" in lower:
        return CheckViolationError(msg)
    if "constraint failed" in lower:
        return IntegrityError(msg)
    if "sqlite_interrupt" in lower or "interrupted" in lower:
        return OperationCancelledError(msg)
    if (
        "database is locked" in lower
        or "database table is locked" in lower
        or "sqlite_busy" in lower
        or "sqlite_locked" in lower
    ):
        return OperationalError(msg)
    if "readonly" in lower or "attempt to write a readonly database" in lower:
        return PermissionDeniedError(msg)
    if "unable to open database" in lower or "sqlite_cantopen" in lower:
        return DatabaseConnectionError(msg)
    if "datatype mismatch" in lower:
        return DataError(msg)
    if (
        "syntax error" in lower
        or "no such table" in lower
        or "no such column" in lower
        or "unknown parameter name" in lower
    ):
        return SQLParsingError(msg)
    if "deadlock" in lower:
        return DeadlockError(msg)
    return None


def _identity(value: Any) -> Any:
    """Return ``value`` unchanged for null type coercion."""
    return value


_PRAGMA_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PRAGMA_VALUE_PATTERN = re.compile(r"^[A-Za-z0-9_.\-]+$")
_EXTENSION_PRAGMA_PROFILE: tuple[tuple[str, str], ...] = (
    ("foreign_keys", "ON"),
    ("cache_size", "-64000"),
    ("mmap_size", "30000000"),
    ("journal_size_limit", "67108864"),
)
_EPOCH_UNIX = datetime(1970, 1, 1, tzinfo=UTC)
