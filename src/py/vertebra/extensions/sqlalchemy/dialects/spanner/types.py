"""Cloud Spanner SQLAlchemy type definitions, literal formatting, and INFORMATION_SCHEMA type resolution."""

import datetime
import re
from collections.abc import Mapping, Sequence
from typing import Any, cast

from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.type_api import TypeEngine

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

_SIMPLE_JSON_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SpannerString(sqltypes.String):
    """Cloud Spanner String type rendering GoogleSQL escaped single-quoted string literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner GoogleSQL strings."""
        _ = dialect
        return quote_spanner_string_literal


class SpannerBinary(sqltypes._Binary):
    """Cloud Spanner Binary type rendering bytes, bytearray, and memoryview literals cleanly."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner GoogleSQL byte literals."""
        _ = dialect
        return self._process_bytes_literal

    @staticmethod
    def _process_bytes_literal(value: bytes | bytearray | memoryview) -> str:
        return repr(bytes(value))


class SpannerDate(sqltypes.Date):
    """Cloud Spanner Date type rendering GoogleSQL DATE literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner DATE literals."""
        _ = dialect
        return lambda value: f"DATE {quote_spanner_string_literal(str(value))}"


class SpannerDateTime(sqltypes.DateTime):
    """Cloud Spanner DateTime type rendering GoogleSQL TIMESTAMP literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner TIMESTAMP literals."""
        _ = dialect
        return lambda value: (
            f"TIMESTAMP {quote_spanner_string_literal(value.isoformat() if isinstance(value, datetime.datetime) else str(value))}"
        )


class SpannerTimestamp(sqltypes.TIMESTAMP):
    """Cloud Spanner TIMESTAMP type rendering GoogleSQL TIMESTAMP literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner TIMESTAMP literals."""
        _ = dialect
        return lambda value: (
            f"TIMESTAMP {quote_spanner_string_literal(value.isoformat() if isinstance(value, datetime.datetime) else str(value))}"
        )


class SpannerArray(sqltypes.ARRAY[Any]):
    """Cloud Spanner ARRAY type rendering bracketed GoogleSQL array literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for Cloud Spanner ARRAY literals including NULL elements."""
        item_processor = self.item_type._cached_literal_processor(dialect)
        if item_processor is None:
            msg = f"Cannot render literal values for ARRAY item type {self.item_type!r}"
            raise NotImplementedError(msg)

        def _process_array_literal(value: Sequence[Any]) -> str:
            return "[" + ", ".join("NULL" if item is None else item_processor(item) for item in value) + "]"

        return _process_array_literal


class SpannerJSONIndexType(sqltypes.JSON.JSONIndexType):
    """Cloud Spanner JSON index type rendering GoogleSQL JSONPath expressions."""

    __visit_name__ = "json_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor formatting JSON indices as GoogleSQL JSONPath literals."""
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for raw JSON string keys."""
        _ = dialect
        return quote_spanner_string_literal


class SpannerJSONIntIndexType(sqltypes.JSON.JSONIntIndexType):
    """Cloud Spanner JSON integer index type rendering GoogleSQL JSONPath array lookups."""

    __visit_name__ = "json_int_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor formatting integer indices as GoogleSQL JSONPath literals."""
        _ = dialect
        return _format_json_path


class SpannerJSONStrIndexType(sqltypes.JSON.JSONStrIndexType):
    """Cloud Spanner JSON string index type rendering GoogleSQL JSONPath key lookups."""

    __visit_name__ = "json_str_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor formatting string keys as GoogleSQL JSONPath literals."""
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for raw JSON string keys."""
        _ = dialect
        return quote_spanner_string_literal


class SpannerJSONPathType(sqltypes.JSON.JSONPathType):
    """Cloud Spanner JSON path type converting path tuples into GoogleSQL JSONPath strings."""

    __visit_name__ = "json_path"

    def bind_processor(self, dialect: Dialect) -> Any:
        """Return bind processor building unquoted GoogleSQL JSONPath strings."""
        _ = dialect
        return _build_json_path

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor formatting nested JSON paths as GoogleSQL JSONPath literals."""
        _ = dialect
        return _format_json_path


def quote_spanner_string_literal(value: str) -> str:
    """Format a Python string as a Cloud Spanner GoogleSQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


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


def _format_json_path_segment(segment: Any) -> str:
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def _build_json_path(path_value: Any) -> str:
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def _format_json_path(path_value: Any) -> str:
    return quote_spanner_string_literal(_build_json_path(path_value))
