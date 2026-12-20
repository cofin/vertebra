"""Cloud Spanner SQLAlchemy type definitions, literal formatting, and INFORMATION_SCHEMA type resolution."""

import datetime
from collections.abc import Mapping
from typing import Any, cast

from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine

from vertebra.extensions.sqlalchemy.dialects._base import (
    _GoogleSQLArray,
    _GoogleSQLBinary,
    _GoogleSQLDate,
    _GoogleSQLJSONIndexType,
    _GoogleSQLJSONIntIndexType,
    _GoogleSQLJSONPathType,
    _GoogleSQLJSONStrIndexType,
    _GoogleSQLString,
    quote_googlesql_string_literal,
)

__all__ = (
    "SpannerArray",
    "SpannerBinary",
    "SpannerDate",
    "SpannerDateTime",
    "SpannerJSONIndexType",
    "SpannerJSONIntIndexType",
    "SpannerJSONPathType",
    "SpannerJSONStrIndexType",
    "SpannerString",
    "SpannerTimestamp",
    "quote_spanner_string_literal",
    "resolve_spanner_type",
)

quote_spanner_string_literal = quote_googlesql_string_literal


def _format_spanner_timestamp(value: Any) -> str:
    rendered = value.isoformat() if isinstance(value, datetime.datetime) else str(value)
    return f"TIMESTAMP {quote_spanner_string_literal(rendered)}"


class SpannerString(_GoogleSQLString):
    """Cloud Spanner String type rendering GoogleSQL escaped single-quoted string literals."""


class SpannerBinary(_GoogleSQLBinary):
    """Cloud Spanner Binary type rendering bytes, bytearray, and memoryview literals cleanly."""


class SpannerDate(_GoogleSQLDate):
    """Cloud Spanner Date type rendering GoogleSQL DATE literals."""


class SpannerDateTime(sqltypes.DateTime):
    """Cloud Spanner DateTime type rendering GoogleSQL TIMESTAMP literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner TIMESTAMP literals."""
        _ = dialect
        return _format_spanner_timestamp


class SpannerTimestamp(sqltypes.TIMESTAMP):
    """Cloud Spanner TIMESTAMP type rendering GoogleSQL TIMESTAMP literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner TIMESTAMP literals."""
        _ = dialect
        return _format_spanner_timestamp


class SpannerArray(_GoogleSQLArray):
    """Cloud Spanner ARRAY type rendering bracketed GoogleSQL array literals."""


class SpannerJSONIndexType(_GoogleSQLJSONIndexType):
    """Cloud Spanner JSON index type rendering GoogleSQL JSONPath expressions."""


class SpannerJSONIntIndexType(_GoogleSQLJSONIntIndexType):
    """Cloud Spanner JSON integer index type rendering GoogleSQL JSONPath array lookups."""


class SpannerJSONStrIndexType(_GoogleSQLJSONStrIndexType):
    """Cloud Spanner JSON string index type rendering GoogleSQL JSONPath key lookups."""


class SpannerJSONPathType(_GoogleSQLJSONPathType):
    """Cloud Spanner JSON path type converting path tuples into GoogleSQL JSONPath strings."""


def resolve_spanner_type(ischema_names: Mapping[str, Any], raw_type: str) -> TypeEngine[Any]:
    """Parse a Cloud Spanner GoogleSQL INFORMATION_SCHEMA type string into a SQLAlchemy TypeEngine."""
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and ">" in dtype:
        end_idx = dtype.rfind(">")
        inner_type = resolve_spanner_type(ischema_names, dtype[6:end_idx])
        return sqltypes.ARRAY(inner_type)

    base = dtype.split("(", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""
    if base in {"STRING", "BYTES"}:
        col_cls = ischema_names[base]
        if args_str.isdigit():
            return cast("TypeEngine[Any]", col_cls(length=int(args_str)))
        return cast("TypeEngine[Any]", col_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())
