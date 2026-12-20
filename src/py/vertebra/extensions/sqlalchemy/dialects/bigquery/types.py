"""Google BigQuery SQLAlchemy type definitions, literal processors, and schema type resolution."""

from collections.abc import Mapping, Sequence
from typing import Any, Final, cast

from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine, UserDefinedType

from vertebra.extensions.sqlalchemy.dialects._base import (
    _GoogleSQLArray,
    _GoogleSQLBinary,
    _GoogleSQLDate,
    _GoogleSQLJSONIndexType,
    _GoogleSQLJSONIntIndexType,
    _GoogleSQLJSONPathType,
    _GoogleSQLJSONStrIndexType,
    _GoogleSQLString,
    build_googlesql_json_path,
    format_googlesql_json_path,
    quote_googlesql_string_literal,
    split_top_level_commas,
)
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

quote_bq_string_literal = quote_googlesql_string_literal
build_json_path = build_googlesql_json_path
format_json_path = format_googlesql_json_path


class BigQueryString(_GoogleSQLString):
    """BigQuery Standard SQL string literal processor."""


class BigQueryBinary(_GoogleSQLBinary):
    """BigQuery Standard SQL bytes literal processor."""


class BigQueryDate(_GoogleSQLDate):
    """BigQuery Standard SQL DATE literal processor."""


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


class BigQueryArray(_GoogleSQLArray):
    """BigQuery Standard SQL ARRAY literal processor supporting NULL elements."""


class BigQueryJSONIndexType(_GoogleSQLJSONIndexType):
    """BigQuery JSONPath literal processor for generic JSON index expressions."""


class BigQueryJSONIntIndexType(_GoogleSQLJSONIntIndexType):
    """BigQuery JSONPath literal processor for integer JSON array index expressions."""


class BigQueryJSONStrIndexType(_GoogleSQLJSONStrIndexType):
    """BigQuery JSONPath literal processor for string JSON object key expressions."""


class BigQueryJSONPathType(_GoogleSQLJSONPathType):
    """BigQuery JSONPath bind and literal processor for nested JSON paths."""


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
        for item in split_top_level_commas(inner):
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
