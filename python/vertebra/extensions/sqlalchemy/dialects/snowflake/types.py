"""Snowflake SQL type definitions, JSON path processors, and metadata type resolution helpers."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy.sql import sqltypes
from sqlalchemy.types import TypeEngine, UserDefinedType

from vertebra.extensions.sqlalchemy.dialects.base import quote_googlesql_string_literal

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.type_api import _BindProcessorType, _LiteralProcessorType

__all__ = (
    "ARRAY",
    "NUMBER",
    "OBJECT",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_NTZ",
    "TIMESTAMP_TZ",
    "VARIANT",
    "SnowflakeJSONIndexType",
    "SnowflakeJSONIntIndexType",
    "SnowflakeJSONPathType",
    "SnowflakeJSONStrIndexType",
    "parse_optional_int",
    "resolve_snowflake_type",
)


class VARIANT(UserDefinedType[Any]):
    """Snowflake semi-structured VARIANT column type."""

    __visit_name__ = "VARIANT"
    cache_ok: bool | None = True


class OBJECT(UserDefinedType[dict[str, Any]]):
    """Snowflake semi-structured OBJECT key-value mapping column type."""

    __visit_name__ = "OBJECT"
    cache_ok: bool | None = True

    @property
    def python_type(self) -> type[dict[str, Any]]:
        """Return dict as the Python representation for OBJECT."""
        return dict


class ARRAY(UserDefinedType[list[Any]]):
    """Snowflake semi-structured ARRAY column type."""

    __visit_name__ = "ARRAY"
    cache_ok: bool | None = True

    @property
    def python_type(self) -> type[list[Any]]:
        """Return list as the Python representation for ARRAY."""
        return list


class TIMESTAMP_NTZ(sqltypes.DateTime):
    """Snowflake TIMESTAMP_NTZ (timestamp without time zone) column type."""

    __visit_name__ = "TIMESTAMP_NTZ"
    cache_ok: bool | None = True

    def __init__(self, precision: int | None = None) -> None:
        """Initialize TIMESTAMP_NTZ with optional fractional seconds precision (0..=9)."""
        super().__init__(timezone=False)
        self.precision = precision


class TIMESTAMP_LTZ(sqltypes.DateTime):
    """Snowflake TIMESTAMP_LTZ (timestamp with local time zone) column type."""

    __visit_name__ = "TIMESTAMP_LTZ"
    cache_ok: bool | None = True

    def __init__(self, precision: int | None = None) -> None:
        """Initialize TIMESTAMP_LTZ with optional fractional seconds precision (0..=9)."""
        super().__init__(timezone=True)
        self.precision = precision


class TIMESTAMP_TZ(sqltypes.DateTime):
    """Snowflake TIMESTAMP_TZ (timestamp with explicit time zone offset) column type."""

    __visit_name__ = "TIMESTAMP_TZ"
    cache_ok: bool | None = True

    def __init__(self, precision: int | None = None) -> None:
        """Initialize TIMESTAMP_TZ with optional fractional seconds precision (0..=9)."""
        super().__init__(timezone=True)
        self.precision = precision


class NUMBER(sqltypes.Numeric[Any]):
    """Snowflake fixed-point NUMBER(precision, scale) column type."""

    __visit_name__ = "NUMBER"
    cache_ok: bool | None = True


class SnowflakeJSONFormatMixin:
    """Format JSON subscript keys and paths for Snowflake ``GET_PATH`` expressions."""

    def bind_processor(self, dialect: "Dialect") -> "_BindProcessorType[Any]":
        """Return a bind processor converting JSON subscript paths to Snowflake path strings."""
        super_proc = cast("Any", self).string_bind_processor(dialect)

        def process(value: Any) -> Any:
            if value is None:
                return None
            formatted = _format_snowflake_path(value)
            if super_proc is not None:
                return super_proc(formatted)
            return formatted

        return process

    def literal_processor(self, dialect: "Dialect") -> "_LiteralProcessorType[Any]":
        """Return a literal processor rendering Snowflake path string literals."""
        _ = dialect

        def process(value: Any) -> str:
            return quote_googlesql_string_literal(_format_snowflake_path(value))

        return process


class SnowflakeJSONIndexType(SnowflakeJSONFormatMixin, sqltypes.JSON.JSONIndexType):
    """Snowflake JSON index type formatting scalar subscript keys."""


class SnowflakeJSONIntIndexType(SnowflakeJSONFormatMixin, sqltypes.JSON.JSONIntIndexType):
    """Snowflake JSON integer index type formatting array indices."""


class SnowflakeJSONStrIndexType(SnowflakeJSONFormatMixin, sqltypes.JSON.JSONStrIndexType):
    """Snowflake JSON string index type formatting object keys."""


class SnowflakeJSONPathType(SnowflakeJSONFormatMixin, sqltypes.JSON.JSONPathType):
    """Snowflake JSON path type formatting nested path tuples."""


def parse_optional_int(value: Any) -> int | None:
    """Parse an integer value from an INFORMATION_SCHEMA metadata column."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text_val = str(value).strip()
    if text_val.lstrip("+-").isdigit():
        return int(text_val)
    return None


def resolve_snowflake_type(
    ischema_names: Mapping[str, Any],
    raw_type: str,
    *,
    char_max_len: Any = None,
    numeric_precision: Any = None,
    numeric_scale: Any = None,
) -> TypeEngine[Any]:
    """Parse a Snowflake SQL type specification string into a SQLAlchemy TypeEngine."""
    dtype = raw_type.strip()
    base = dtype.split("(", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""

    if base in {"FIXED", "NUMBER", "DECIMAL", "NUMERIC"}:
        if args_str:
            num_parts = [part.strip() for part in args_str.split(",") if part.strip()]
            precision = parse_optional_int(num_parts[0])
            scale = parse_optional_int(num_parts[1]) if len(num_parts) > 1 else None
            if precision is not None:
                return NUMBER(precision=precision, scale=scale)
        parsed_precision = parse_optional_int(numeric_precision)
        parsed_scale = parse_optional_int(numeric_scale)
        if parsed_precision is not None:
            return NUMBER(precision=parsed_precision, scale=parsed_scale)
        return NUMBER()

    if base in {"VARCHAR", "CHAR", "CHARACTER", "STRING", "TEXT", "NVARCHAR", "NVARCHAR2", "NCHAR"}:
        str_cls = ischema_names.get(base, sqltypes.VARCHAR)
        length = parse_optional_int(args_str) if args_str else parse_optional_int(char_max_len)
        if length is not None:
            return cast("TypeEngine[Any]", str_cls(length=length))
        return cast("TypeEngine[Any]", str_cls())

    if base in {"TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ"}:
        ts_cls = ischema_names.get(base, TIMESTAMP_NTZ)
        precision = parse_optional_int(args_str) if args_str else None
        if precision is not None:
            return cast("TypeEngine[Any]", ts_cls(precision=precision))
        return cast("TypeEngine[Any]", ts_cls())

    if base in {"BINARY", "VARBINARY"}:
        length = parse_optional_int(args_str) if args_str else None
        if length is not None:
            return sqltypes.LargeBinary(length=length)
        return sqltypes.LargeBinary()

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


def _format_snowflake_path(value: Any) -> str:
    """Format a scalar key, integer index, or path sequence into a Snowflake ``GET_PATH`` string."""
    if isinstance(value, (list, tuple)):
        parts: list[str] = []
        for elem in value:
            if isinstance(elem, int):
                parts.append(f"[{elem}]")
            else:
                segment = str(elem)
                escaped = segment.replace("'", "''")
                if parts:
                    parts.append(f"['{escaped}']" if "." in segment or " " in segment else f".{segment}")
                else:
                    parts.append(f"['{escaped}']" if "." in segment or " " in segment else segment)
        return "".join(parts)
    if isinstance(value, int):
        return f"[{value}]"
    return str(value)
