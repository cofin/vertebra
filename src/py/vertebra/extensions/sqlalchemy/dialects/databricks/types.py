"""Databricks SQL type definitions, JSONPath processors, and complex-type parsing helpers."""

import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy.sql import sqltypes
from sqlalchemy.types import TypeEngine, UserDefinedType

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.type_api import _BindProcessorType, _LiteralProcessorType

__all__ = (
    "MAP",
    "STRUCT",
    "TIMESTAMP_NTZ",
    "TINYINT",
    "VARIANT",
    "DatabricksJSONIndexType",
    "DatabricksJSONIntIndexType",
    "DatabricksJSONPathType",
    "DatabricksJSONStrIndexType",
    "build_json_path",
    "parse_optional_int",
    "quote_databricks_string_literal",
    "resolve_databricks_type",
    "split_struct_field",
    "split_top_level_databricks",
)

_SIMPLE_JSON_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class TINYINT(sqltypes.Integer):
    """Databricks SQL 1-byte signed integer column type."""

    __visit_name__ = "TINYINT"
    cache_ok: bool | None = True


class TIMESTAMP_NTZ(sqltypes.DateTime):  # noqa: N801
    """Databricks SQL timestamp without time zone column type."""

    __visit_name__ = "TIMESTAMP_NTZ"
    cache_ok: bool | None = True


class VARIANT(UserDefinedType[Any]):
    """Databricks SQL semi-structured VARIANT column type."""

    __visit_name__ = "VARIANT"
    cache_ok: bool | None = True


class MAP(UserDefinedType[dict[Any, Any]]):
    """Databricks SQL MAP<key_type, value_type> column type."""

    __visit_name__ = "MAP"
    cache_ok: bool | None = True

    def __init__(self, key_type: Any, value_type: Any) -> None:
        """Initialize MAP with SQLAlchemy key and value types."""
        self.key_type = sqltypes.to_instance(key_type)
        self.value_type = sqltypes.to_instance(value_type)

    @property
    def python_type(self) -> type[dict[Any, Any]]:
        """Return dict as the Python representation for MAP."""
        return dict


class STRUCT(UserDefinedType[dict[str, Any]]):
    """Databricks SQL STRUCT<field_name: field_type, ...> column type."""

    __visit_name__ = "STRUCT"
    cache_ok: bool | None = True

    def __init__(self, fields: Sequence[tuple[str, Any]] = ()) -> None:
        """Initialize STRUCT with ordered ``(name, type)`` field pairs."""
        self.fields = tuple((str(name), sqltypes.to_instance(field_type)) for name, field_type in fields)

    @property
    def python_type(self) -> type[dict[str, Any]]:
        """Return dict as the Python representation for STRUCT."""
        return dict


class DatabricksJSONFormatMixin:
    """Format JSON subscript indices and paths into Databricks JSONPath bind and literal values."""

    def bind_processor(self, dialect: "Dialect") -> "_BindProcessorType[Any]":
        """Return a bind processor converting JSON subscript values to Databricks JSONPath strings."""
        super_proc = cast("Any", self).string_bind_processor(dialect)

        def process(value: Any) -> Any:
            if value is None:
                return None
            formatted = build_json_path(value)
            if super_proc is not None:
                return super_proc(formatted)
            return formatted

        return process

    def literal_processor(self, dialect: "Dialect") -> "_LiteralProcessorType[Any]":
        """Return a literal processor rendering Databricks JSONPath SQL string literals."""
        _ = dialect

        def process(value: Any) -> str:
            return quote_databricks_string_literal(build_json_path(value))

        return process


class DatabricksJSONIndexType(DatabricksJSONFormatMixin, sqltypes.JSON.JSONIndexType):
    """Databricks JSON index type formatting scalar subscript keys as JSONPath."""


class DatabricksJSONIntIndexType(DatabricksJSONFormatMixin, sqltypes.JSON.JSONIntIndexType):
    """Databricks JSON integer index type formatting array indices as JSONPath."""


class DatabricksJSONStrIndexType(DatabricksJSONFormatMixin, sqltypes.JSON.JSONStrIndexType):
    """Databricks JSON string index type formatting object keys as JSONPath."""


class DatabricksJSONPathType(DatabricksJSONFormatMixin, sqltypes.JSON.JSONPathType):
    """Databricks JSON path type formatting nested path tuples as JSONPath."""


def quote_databricks_string_literal(value: str) -> str:
    """Format a Python string as a Databricks SQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def build_json_path(path_value: Any) -> str:
    """Build an unquoted Databricks JSONPath string from a key, index, or path sequence."""
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def split_top_level_databricks(expr: str) -> list[str]:
    """Split a Databricks complex-type expression on top-level commas outside brackets and backticks."""
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_quotes = False
    index = 0
    length = len(expr)
    while index < length:
        ch = expr[index]
        if ch == "`":
            buf.append(ch)
            if in_quotes and index + 1 < length and expr[index + 1] == "`":
                buf.append("`")
                index += 2
                continue
            in_quotes = not in_quotes
        elif not in_quotes and ch in {"(", "<"}:
            depth += 1
            buf.append(ch)
        elif not in_quotes and ch in {")", ">"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif not in_quotes and ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf.clear()
        else:
            buf.append(ch)
        index += 1
    trailing = "".join(buf).strip()
    if trailing:
        parts.append(trailing)
    return parts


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


def split_struct_field(expr: str) -> tuple[str, str] | None:
    """Split a Databricks ``STRUCT`` field definition into ``(field_name, raw_type)``."""
    cleaned = expr.strip()
    if not cleaned:
        return None
    length = len(cleaned)
    if cleaned[0] == "`":
        index = 1
        name_chars: list[str] = []
        closed = False
        while index < length:
            ch = cleaned[index]
            if ch == "`":
                if index + 1 < length and cleaned[index + 1] == "`":
                    name_chars.append("`")
                    index += 2
                    continue
                closed = True
                index += 1
                break
            name_chars.append(ch)
            index += 1
        if not closed:
            return None
        field_name = "".join(name_chars)
        remainder = cleaned[index:].strip()
        if not field_name or not remainder:
            return None
        if remainder.startswith(":"):
            raw_type = remainder[1:].strip()
            return (field_name, raw_type) if raw_type else None
        return field_name, remainder
    colon_idx = cleaned.find(":")
    if colon_idx != -1:
        before_colon = cleaned[:colon_idx].strip()
        after_colon = cleaned[colon_idx + 1 :].strip()
        if before_colon and not any(ch.isspace() for ch in before_colon):
            return (before_colon, after_colon) if after_colon else None
    tokens = cleaned.split(None, 1)
    if len(tokens) == 2:
        return tokens[0].strip(), tokens[1].strip()
    return None


def resolve_databricks_type(
    ischema_names: Mapping[str, Any],
    raw_type: str,
    *,
    char_max_len: Any = None,
    numeric_precision: Any = None,
    numeric_scale: Any = None,
) -> TypeEngine[Any]:
    """Parse a Databricks SQL type specification string into a SQLAlchemy TypeEngine."""
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and dtype.endswith(">"):
        inner_type = resolve_databricks_type(ischema_names, dtype[6:-1])
        return sqltypes.ARRAY(inner_type)
    if upper.startswith("MAP<") and dtype.endswith(">"):
        map_parts = split_top_level_databricks(dtype[4:-1].strip())
        if len(map_parts) == 2:
            return MAP(
                resolve_databricks_type(ischema_names, map_parts[0]),
                resolve_databricks_type(ischema_names, map_parts[1]),
            )
        return MAP(sqltypes.NullType(), sqltypes.NullType())
    if upper.startswith("STRUCT<") and dtype.endswith(">"):
        inner = dtype[7:-1].strip()
        if not inner:
            return STRUCT(())
        fields: list[tuple[str, TypeEngine[Any]]] = []
        for item in split_top_level_databricks(inner):
            parsed_field = split_struct_field(item)
            if parsed_field is not None:
                field_name, field_type = parsed_field
                fields.append((field_name, resolve_databricks_type(ischema_names, field_type)))
        return STRUCT(fields)
    if upper == "ARRAY":
        return sqltypes.ARRAY(sqltypes.NullType())
    if upper == "MAP":
        return MAP(sqltypes.NullType(), sqltypes.NullType())
    if upper == "STRUCT":
        return STRUCT(())

    base = dtype.split("(", 1)[0].split("<", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""

    if base in {"DECIMAL", "NUMERIC"}:
        if args_str:
            num_parts = [part.strip() for part in args_str.split(",") if part.strip()]
            precision = parse_optional_int(num_parts[0])
            scale = parse_optional_int(num_parts[1]) if len(num_parts) > 1 else None
            if precision is not None:
                return sqltypes.DECIMAL(precision=precision, scale=scale)
        parsed_precision = parse_optional_int(numeric_precision)
        parsed_scale = parse_optional_int(numeric_scale)
        if parsed_precision is not None:
            return sqltypes.DECIMAL(precision=parsed_precision, scale=parsed_scale)
        return sqltypes.DECIMAL()

    if base in {"VARCHAR", "CHAR"}:
        str_cls = ischema_names.get(base, sqltypes.String)
        length = parse_optional_int(args_str) if args_str else parse_optional_int(char_max_len)
        if length is not None:
            return cast("TypeEngine[Any]", str_cls(length=length))
        return cast("TypeEngine[Any]", str_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


def _format_json_path_segment(segment: Any) -> str:
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


_resolve_databricks_type = resolve_databricks_type
_split_struct_field = split_struct_field
_split_top_level_databricks = split_top_level_databricks
