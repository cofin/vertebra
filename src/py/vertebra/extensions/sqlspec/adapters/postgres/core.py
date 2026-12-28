"""PostgreSQL SQLSpec core helpers, exception mapping, compilation, and DDL tuning utilities."""

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Final

from sqlspec.core import ParameterStyle, StatementConfig
from sqlspec.core.parameters import TypedParameter
from sqlspec.exceptions import (
    CheckViolationError,
    DeadlockError,
    ForeignKeyViolationError,
    NotNullViolationError,
    SerializationConflictError,
    SQLParsingError,
    UniqueViolationError,
)

from vertebra.db.adapters.postgres.types import PgJSON
from vertebra.extensions.sqlspec.driver._helpers import (
    ensure_utc,
    map_native_database_exception,
)
from vertebra.extensions.sqlspec.statement import native_statement_config
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "POSTGRES_JSON_FALLBACK",
    "build_postgres_statement_config",
    "coerce_postgres_json_casts",
    "compile_postgres_numeric_transport",
    "is_pg_table_missing",
    "is_pg_unique_violation",
    "map_native_database_exception",
    "map_postgres_exception",
    "native_statement_config",
    "pg_ensure_utc",
    "pg_identifier",
    "pg_index_name",
    "pg_json_dumps",
    "pg_json_loads",
    "pg_row_value",
    "pg_table_ref",
    "postgres_storage_params_sql",
    "validate_pg_table_name",
)

POSTGRES_JSON_FALLBACK: Final[str] = "JSONB"
_PG_INDEX_SANITIZE_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")


def pg_identifier(name: str, label: str = "identifier") -> str:
    """Validate and double-quote a single PostgreSQL identifier."""
    candidate = name.strip()
    if not candidate or not _PG_IDENT_RE.fullmatch(candidate):
        msg = f"Invalid PostgreSQL {label}: {name!r}"
        raise ImproperConfigurationError(msg)
    escaped = candidate.replace('"', '""')
    return f'"{escaped}"'


def validate_pg_table_name(table_name: str, label: str = "table name") -> tuple[str, ...]:
    """Validate an unqualified or schema-qualified PostgreSQL table name."""
    parts = [part.strip() for part in table_name.split(".")]
    if not parts or len(parts) > 2 or any(not part for part in parts):
        msg = f"Invalid PostgreSQL {label}: {table_name!r}"
        raise ImproperConfigurationError(msg)
    for part in parts:
        pg_identifier(part, label)
    return tuple(parts)


def pg_table_ref(table_name: str, label: str = "table name") -> str:
    r"""Format a validated PostgreSQL table identifier as `\"schema\".\"table\"` or `\"table\"`."""
    parts = validate_pg_table_name(table_name, label)
    return ".".join(pg_identifier(part, label) for part in parts)


def pg_index_name(prefix: str, table_name: str, suffix: str) -> str:
    """Build a bounded, valid PostgreSQL index name from table parts."""
    parts = validate_pg_table_name(table_name)
    bare = parts[-1].lower()
    raw = f"{prefix}_{bare}_{suffix}"
    clean = _PG_INDEX_SANITIZE_RE.sub("_", raw)
    return clean[:63]


def build_postgres_statement_config(statement_config: StatementConfig | None = None) -> StatementConfig:
    """Construct the canonical PostgreSQL `StatementConfig` compiling to `$1..$N` numeric binds."""
    if statement_config is not None:
        return statement_config
    return native_statement_config(
        "postgres",
        ParameterStyle.NUMERIC,
        default_style=ParameterStyle.NUMERIC,
        supported_styles=(
            ParameterStyle.NUMERIC,
            ParameterStyle.NAMED_COLON,
            ParameterStyle.QMARK,
            ParameterStyle.POSITIONAL_PYFORMAT,
            ParameterStyle.NAMED_PYFORMAT,
        ),
        supported_execution_styles=(ParameterStyle.NUMERIC,),
        preserve_parameter_format=False,
        allow_mixed_parameter_styles=True,
        type_coercion_map={TypedParameter: _unwrap_typed_parameter},
        declared_json_coercer=_coerce_declared_json,
    )


def coerce_postgres_json_casts(
    parameters: Any,
    parameter_casts: Mapping[int, str] | None,
    *,
    is_many: bool = False,
) -> Any:
    """Wrap positional bind values targeted by SQL ``::json`` or ``::jsonb`` casts in ``PgJSON``."""
    if not parameter_casts or not parameters:
        return parameters
    json_positions = {
        idx for idx, cast_type in parameter_casts.items() if str(cast_type).strip().upper() in _PG_JSON_CAST_TYPES
    }
    if not json_positions:
        return parameters
    if is_many:
        if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray)):
            return [_coerce_pg_json_row(row, json_positions) for row in parameters]
        return parameters
    return _coerce_pg_json_row(parameters, json_positions)


def compile_postgres_numeric_transport(
    driver: Any,
    statement: Any,
    parameters: tuple[Any, ...] | list[Any] = (),
    statement_config: StatementConfig | None = None,
    kwargs: dict[str, Any] | None = None,
) -> tuple[Any, str, Any]:
    """Prepare and compile a SQLSpec statement to PostgreSQL `$N` binds preserving filters and transformers."""
    explicit_cfg = statement_config or getattr(statement, "statement_config", None) or driver.statement_config
    prepared = driver.prepare_statement(
        statement,
        parameters,
        statement_config=explicit_cfg,
        kwargs=kwargs,
    )
    compiled_sql, bound = prepared.compile()
    processed_state = (
        prepared.get_processed_state() if callable(getattr(prepared, "get_processed_state", None)) else None
    )
    parameter_casts = getattr(processed_state, "parameter_casts", None)
    if parameter_casts:
        bound = coerce_postgres_json_casts(bound, parameter_casts, is_many=bool(getattr(prepared, "is_many", False)))
    return prepared, compiled_sql, bound


def map_postgres_exception(exc: BaseException) -> Exception | None:
    """Map native PostgreSQL SQLSTATE codes and errors onto Vertebra `DatabaseError` subclasses."""
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    message = str(exc)
    if sqlstate == "23505":
        return UniqueViolationError(message)
    if sqlstate == "23503":
        return ForeignKeyViolationError(message)
    if sqlstate == "23502":
        return NotNullViolationError(message)
    if sqlstate == "23514":
        return CheckViolationError(message)
    if sqlstate == "40P01":
        return DeadlockError(message)
    if sqlstate == "40001":
        return SerializationConflictError(message)
    if sqlstate in {"42P01", "42703", "42601", "3F000"}:
        return SQLParsingError(message)
    return map_native_database_exception(exc)


def is_pg_table_missing(exc: BaseException) -> bool:
    """Return True when an exception indicates a missing PostgreSQL relation (`42P01`)."""
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    if sqlstate == "42P01":
        return True
    lowered = str(exc).lower()
    return "does not exist" in lowered and ("relation" in lowered or "table" in lowered)


def is_pg_unique_violation(exc: BaseException) -> bool:
    """Return True when an exception represents a PostgreSQL unique constraint violation (`23505`)."""
    if isinstance(exc, UniqueViolationError):
        return True
    sqlstate = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    return sqlstate == "23505"


def pg_row_value(row: Any, key: str, index: int = 0) -> Any:
    """Read a column value by case-insensitive mapping key or positional tuple index."""
    if isinstance(row, Mapping):
        if key in row:
            return row[key]
        lowered = key.lower()
        for col_name, value in row.items():
            if str(col_name).lower() == lowered:
                return value
        return None
    if isinstance(row, Sequence) and not isinstance(row, (str, bytes, bytearray)):
        if 0 <= index < len(row):
            return row[index]
        return None
    return getattr(row, key, None)


def pg_ensure_utc(value: Any) -> datetime:
    """Normalize a database timestamp or ISO string into a timezone-aware UTC `datetime`."""
    if isinstance(value, (datetime, str)):
        return ensure_utc(value)
    return datetime.now(UTC)


def pg_json_dumps(value: Any, *, serializer: Any = None) -> str:
    """Serialize Python JSON payloads into UTF-8 text via msgspec or a configured codec."""
    if serializer is not None:
        encoded = serializer(value)
        return encoded.decode("utf-8") if isinstance(encoded, (bytes, bytearray)) else str(encoded)
    return encode_json(value)


def pg_json_loads(value: Any, *, deserializer: Any = None) -> Any:
    """Decode JSONB column text, bytes, memoryviews, or pre-decoded Python objects."""
    if value is None:
        return None
    if isinstance(value, (dict, list, bool, int, float)):
        return value
    raw = bytes(value).decode("utf-8") if isinstance(value, (bytes, bytearray, memoryview)) else str(value)
    if deserializer is not None:
        return deserializer(raw)
    return decode_json(raw)


def postgres_storage_params_sql(
    settings: Mapping[str, Any] | None,
    *,
    default_fillfactor: int | None = None,
    default_vacuum_scale: float | None = None,
    default_analyze_scale: float | None = None,
    include_autovacuum: bool = False,
) -> str:
    """Build a PostgreSQL `WITH (...)` table storage parameter clause from extension config."""
    source = settings if isinstance(settings, Mapping) else {}
    clauses: list[str] = []
    defaults_int = {"fillfactor": default_fillfactor}
    for key, sql_key, low, high in _PG_STORAGE_INT_OPTIONS:
        raw_val = source.get(key, defaults_int.get(key))
        if raw_val is None or isinstance(raw_val, bool):
            continue
        int_val = int(raw_val)
        if int_val < low or int_val > high:
            msg = f"PostgreSQL storage option {key!r} must be between {low} and {high}, got {raw_val!r}"
            raise ImproperConfigurationError(msg)
        clauses.append(f"{sql_key} = {int_val}")

    if include_autovacuum:
        defaults_float = {
            "autovacuum_vacuum_scale_factor": default_vacuum_scale,
            "autovacuum_analyze_scale_factor": default_analyze_scale,
        }
        for key, sql_key, min_val, max_val in _PG_STORAGE_FLOAT_OPTIONS:
            raw_val = source.get(key, defaults_float.get(key))
            if raw_val is None or isinstance(raw_val, bool):
                continue
            float_val = float(raw_val)
            if float_val < min_val or float_val > max_val:
                msg = f"PostgreSQL storage option {key!r} must be between {min_val} and {max_val}, got {raw_val!r}"
                raise ImproperConfigurationError(msg)
            clauses.append(f"{sql_key} = {float_val:g}")

    if not clauses:
        return ""
    return " WITH (" + ", ".join(clauses) + ")"


_PG_IDENT_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
_PG_STORAGE_INT_OPTIONS: Final[tuple[tuple[str, str, int, int], ...]] = (("fillfactor", "fillfactor", 10, 100),)
_PG_STORAGE_FLOAT_OPTIONS: Final[tuple[tuple[str, str, float, float], ...]] = (
    ("autovacuum_vacuum_scale_factor", "autovacuum_vacuum_scale_factor", 0.0, 1.0),
    ("autovacuum_analyze_scale_factor", "autovacuum_analyze_scale_factor", 0.0, 1.0),
)


_PG_JSON_CAST_TYPES: Final[frozenset[str]] = frozenset({"JSON", "JSONB"})


def _coerce_pg_json_value(value: Any) -> Any:
    """Wrap Python JSON containers and scalars in ``PgJSON`` while keeping SQL NULL and raw strings intact."""
    if value is None or isinstance(value, (PgJSON, str)):
        return value
    if isinstance(value, (dict, list, tuple, bool, int, float)):
        return PgJSON(value)
    return value


def _coerce_pg_json_row(row: Any, json_positions: set[int]) -> Any:
    """Apply ``PgJSON`` wrapping to 1-indexed JSON/JSONB cast positions within a positional parameter row."""
    if not isinstance(row, (list, tuple)):
        return row
    row_len = len(row)
    updated: list[Any] | None = None
    for pos in json_positions:
        if pos < 1 or pos > row_len:
            continue
        original = row[pos - 1]
        coerced = _coerce_pg_json_value(original)
        if coerced is not original:
            if updated is None:
                updated = list(row)
            updated[pos - 1] = coerced
    if updated is None:
        return row
    return tuple(updated) if isinstance(row, tuple) else updated


def _coerce_declared_json(value: Any, declared_type: str) -> Any:
    """Wrap declared ``json`` or ``jsonb`` parameter values in ``PgJSON`` while preserving raw JSON strings."""
    _ = declared_type
    return _coerce_pg_json_value(value)


def _unwrap_pg_json(value: PgJSON) -> Any:
    """Return the underlying Python payload carried by a ``PgJSON`` wrapper."""
    return value.value


def _unwrap_typed_parameter(value: TypedParameter) -> Any:
    """Unwrap nested ``TypedParameter`` wrappers, preserving JSON and JSONB semantic hints via ``PgJSON``."""
    semantic = str(getattr(value, "semantic_name", None) or "").strip().lower()
    unwrapped: Any = value
    while isinstance(unwrapped, TypedParameter):
        if not semantic:
            semantic = str(getattr(unwrapped, "semantic_name", None) or "").strip().lower()
        unwrapped = unwrapped.value
    if semantic in {"json", "jsonb"}:
        return _coerce_pg_json_value(unwrapped)
    return unwrapped


def _register_postgres_param_wrappers() -> None:
    """Register ``PgJSON`` with SQLSpec's declared-parameter wrapper registry when supported."""
    declared_mod = import_optional("sqlspec.core.parameters._declared")
    register_fn = getattr(declared_mod, "register_param_wrapper", None)
    if callable(register_fn):
        register_fn(("json", "jsonb"), PgJSON, unwrap=_unwrap_pg_json)


_register_postgres_param_wrappers()
