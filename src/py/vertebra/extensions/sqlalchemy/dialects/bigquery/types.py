"""Google BigQuery SQLAlchemy type definitions, literal processors, and schema type resolution."""

import re
from collections.abc import Mapping, Sequence
from typing import Any, Final, cast

from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine, UserDefinedType

from vertebra.extensions.sqlalchemy.types import BigQueryGeography

__all__ = (
    "BIGQUERY_COLSPECS",
    "BIGQUERY_ISCHEMA_NAMES",
    "BigQueryArray",
    "BigQueryBinary",
    "BigQueryDate",
    "BigQueryDateTime",
    "BigQueryJSONIndexType",
    "BigQueryJSONIntIndexType",
    "BigQueryJSONPathType",
    "BigQueryJSONStrIndexType",
    "BigQueryString",
    "BigQueryStruct",
    "BigQueryTime",
    "BigQueryTimestamp",
    "build_json_path",
    "format_json_path",
    "quote_bq_string_literal",
    "resolve_bigquery_type",
)

_SIMPLE_JSON_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def quote_bq_string_literal(value: str) -> str:
    """Format a Python string as a BigQuery Standard SQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def build_json_path(path_value: Any) -> str:
    """Build an unquoted BigQuery JSONPath string from a key, index, or path sequence."""
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def format_json_path(path_value: Any) -> str:
    """Format a scalar key, integer index, or sequence path as a BigQuery JSONPath literal."""
    return quote_bq_string_literal(build_json_path(path_value))


class BigQueryString(sqltypes.String):
    """BigQuery Standard SQL string literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor quoting strings for BigQuery Standard SQL."""
        _ = dialect
        return quote_bq_string_literal


class BigQueryBinary(sqltypes._Binary):
    """BigQuery Standard SQL bytes literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor emitting Python bytes repr literals."""
        _ = dialect
        return self._process_bytes_literal

    @staticmethod
    def _process_bytes_literal(value: bytes | bytearray | memoryview) -> str:
        return repr(bytes(value))


class BigQueryDate(sqltypes.Date):
    """BigQuery Standard SQL DATE literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor rendering ``DATE '...'`` literals."""
        _ = dialect
        return lambda value: f"DATE {quote_bq_string_literal(str(value))}"


class BigQueryDateTime(sqltypes.DateTime):
    """BigQuery Standard SQL DATETIME literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor rendering ``DATETIME '...'`` literals."""
        _ = dialect
        return lambda value: f"DATETIME {quote_bq_string_literal(str(value))}"


class BigQueryTime(sqltypes.Time):
    """BigQuery Standard SQL TIME literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor rendering ``TIME '...'`` literals."""
        _ = dialect
        return lambda value: f"TIME {quote_bq_string_literal(str(value))}"


class BigQueryTimestamp(sqltypes.TIMESTAMP):
    """BigQuery Standard SQL TIMESTAMP literal processor."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor rendering ``TIMESTAMP '...'`` literals."""
        _ = dialect
        return lambda value: f"TIMESTAMP {quote_bq_string_literal(str(value))}"


class BigQueryArray(sqltypes.ARRAY[Any]):
    """BigQuery Standard SQL ARRAY literal processor supporting NULL elements."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor rendering ``[elem, ...]`` with ``NULL`` for ``None`` items."""
        item_processor = self.item_type._cached_literal_processor(dialect)
        if item_processor is None:
            msg = f"Cannot render literal values for ARRAY item type {self.item_type!r}"
            raise NotImplementedError(msg)

        def _process_array_literal(value: Sequence[Any]) -> str:
            return "[" + ", ".join("NULL" if item is None else item_processor(item) for item in value) + "]"

        return _process_array_literal


class BigQueryJSONIndexType(sqltypes.JSON.JSONIndexType):
    """BigQuery JSONPath literal processor for generic JSON index expressions."""

    __visit_name__ = "json_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor formatting BigQuery JSONPath literals."""
        _ = dialect
        return format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        """Return a string literal processor for BigQuery Standard SQL."""
        _ = dialect
        return quote_bq_string_literal


class BigQueryJSONIntIndexType(sqltypes.JSON.JSONIntIndexType):
    """BigQuery JSONPath literal processor for integer JSON array index expressions."""

    __visit_name__ = "json_int_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor formatting BigQuery JSONPath literals."""
        _ = dialect
        return format_json_path


class BigQueryJSONStrIndexType(sqltypes.JSON.JSONStrIndexType):
    """BigQuery JSONPath literal processor for string JSON object key expressions."""

    __visit_name__ = "json_str_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor formatting BigQuery JSONPath literals."""
        _ = dialect
        return format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        """Return a string literal processor for BigQuery Standard SQL."""
        _ = dialect
        return quote_bq_string_literal


class BigQueryJSONPathType(sqltypes.JSON.JSONPathType):
    """BigQuery JSONPath bind and literal processor for nested JSON paths."""

    __visit_name__ = "json_path"

    def bind_processor(self, dialect: Dialect) -> Any:
        """Return a bind processor converting path sequences to JSONPath strings."""
        _ = dialect
        return build_json_path

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return a literal processor formatting BigQuery JSONPath literals."""
        _ = dialect
        return format_json_path


class BigQueryStruct(UserDefinedType[Any]):
    """Reflected BigQuery ``STRUCT<...>`` user-defined column type."""

    __visit_name__ = "STRUCT"
    cache_ok = True

    def __init__(self, fields: Sequence[tuple[str, Any]] = ()) -> None:
        """Initialize the BigQuery STRUCT with ordered ``(name, type)`` field pairs."""
        self.fields = tuple(fields)

    def get_col_spec(self, **kw: Any) -> str:
        """Return the base ``STRUCT<>`` column specification."""
        _ = kw
        return "STRUCT<>"


BIGQUERY_ISCHEMA_NAMES: Final[dict[str, Any]] = {
    "INT64": sqltypes.BIGINT,
    "INTEGER": sqltypes.BIGINT,
    "FLOAT64": sqltypes.FLOAT,
    "FLOAT": sqltypes.FLOAT,
    "BOOL": sqltypes.BOOLEAN,
    "BOOLEAN": sqltypes.BOOLEAN,
    "STRING": sqltypes.String,
    "BYTES": sqltypes.LargeBinary,
    "NUMERIC": sqltypes.NUMERIC,
    "BIGNUMERIC": sqltypes.NUMERIC,
    "DATE": sqltypes.DATE,
    "DATETIME": sqltypes.DATETIME,
    "TIME": sqltypes.TIME,
    "TIMESTAMP": sqltypes.TIMESTAMP,
    "JSON": sqltypes.JSON,
    "GEOGRAPHY": BigQueryGeography,
    "RECORD": BigQueryStruct,
    "STRUCT": BigQueryStruct,
}

BIGQUERY_COLSPECS: Final[dict[type[TypeEngine[Any]], type[TypeEngine[Any]]]] = {
    sqltypes.String: BigQueryString,
    sqltypes._Binary: BigQueryBinary,
    sqltypes.Date: BigQueryDate,
    sqltypes.DateTime: BigQueryDateTime,
    sqltypes.Time: BigQueryTime,
    sqltypes.TIMESTAMP: BigQueryTimestamp,
    sqltypes.ARRAY: BigQueryArray,
    sqltypes.Enum: sqltypes.Enum,
    sqltypes.JSON.JSONIndexType: BigQueryJSONIndexType,
    sqltypes.JSON.JSONIntIndexType: BigQueryJSONIntIndexType,
    sqltypes.JSON.JSONStrIndexType: BigQueryJSONStrIndexType,
    sqltypes.JSON.JSONPathType: BigQueryJSONPathType,
}


def resolve_bigquery_type(ischema_names: Mapping[str, Any], raw_type: str) -> TypeEngine[Any]:
    """Resolve a BigQuery INFORMATION_SCHEMA ``data_type`` string into a SQLAlchemy type."""
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and dtype.endswith(">"):
        inner_type = resolve_bigquery_type(ischema_names, dtype[6:-1])
        return sqltypes.ARRAY(inner_type)
    if upper.startswith("STRUCT<") and dtype.endswith(">"):
        inner = dtype[7:-1].strip()
        if not inner:
            return BigQueryStruct(())
        fields: list[tuple[str, TypeEngine[Any]]] = []
        for item in _split_top_level_bq(inner):
            tokens = item.strip().split(None, 1)
            if len(tokens) == 2:
                field_name = tokens[0].strip("`")
                fields.append((field_name, resolve_bigquery_type(ischema_names, tokens[1])))
        return BigQueryStruct(fields)

    base = dtype.split("(", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""
    if base in {"NUMERIC", "BIGNUMERIC", "DECIMAL"}:
        if args_str:
            num_parts = [p.strip() for p in args_str.split(",") if p.strip()]
            precision = int(num_parts[0])
            scale = int(num_parts[1]) if len(num_parts) > 1 else None
            return sqltypes.NUMERIC(precision=precision, scale=scale)
        return sqltypes.NUMERIC()
    if base in {"STRING", "BYTES"}:
        col_cls = ischema_names[base]
        if args_str.isdigit():
            return cast("TypeEngine[Any]", col_cls(length=int(args_str)))
        return cast("TypeEngine[Any]", col_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


def _format_json_path_segment(segment: Any) -> str:
    """Format a single JSON path key or array index for BigQuery JSONPath."""
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def _split_top_level_bq(expr: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    for ch in expr:
        if ch in {"(", "<"}:
            depth += 1
            buf.append(ch)
        elif ch in {")", ">"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf.clear()
        else:
            buf.append(ch)
    trailing = "".join(buf).strip()
    if trailing:
        parts.append(trailing)
    return parts
