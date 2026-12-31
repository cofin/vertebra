"""DuckDB SQLAlchemy type mapping and reflection type resolution."""

import re
from typing import Any, Final

from sqlalchemy.dialects.postgresql import ARRAY, ENUM, JSON, JSONB, TIME, TIMESTAMP
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.sql import sqltypes

__all__ = (
    "DUCKDB_ISCHEMA_NAMES",
    "resolve_duckdb_type",
)

DUCKDB_ISCHEMA_NAMES: Final[dict[str, Any]] = {
    **PGDialect.ischema_names,
    "hugeint": sqltypes.BIGINT,
    "uhugeint": sqltypes.BIGINT,
    "tinyint": sqltypes.SMALLINT,
    "utinyint": sqltypes.SMALLINT,
    "usmallint": sqltypes.INTEGER,
    "uinteger": sqltypes.BIGINT,
    "ubigint": sqltypes.BIGINT,
    "int8": sqltypes.BIGINT,
    "int4": sqltypes.INTEGER,
    "int2": sqltypes.SMALLINT,
    "float4": sqltypes.REAL,
    "float8": sqltypes.DOUBLE_PRECISION,
    "double": sqltypes.DOUBLE_PRECISION,
    "varint": sqltypes.NUMERIC,
    "bignum": sqltypes.NUMERIC,
    "blob": sqltypes.BLOB,
    "timetz": TIME,
    "timestamptz": TIMESTAMP,
    "timestamp_s": TIMESTAMP,
    "timestamp_ms": TIMESTAMP,
    "timestamp_ns": TIMESTAMP,
    "enum": ENUM,
    "bool": sqltypes.BOOLEAN,
    "varchar": sqltypes.VARCHAR,
    "json": JSON,
    "jsonb": JSONB,
}

_ARRAY_SIZE_RE: Final[re.Pattern[str]] = re.compile(r"^(.+?)\[(\d*)\]$")
_ENUM_ITEM_RE: Final[re.Pattern[str]] = re.compile(r"'((?:[^']|'')*)'")


def resolve_duckdb_type(
    ischema_names: dict[str, Any],
    raw_type: str,
    char_max_len: int | None,
    numeric_precision: int | None,
    numeric_scale: int | None,
) -> Any:
    """Resolve a DuckDB catalog type string and precision/scale metadata to a SQLAlchemy type."""
    dtype = raw_type.strip()
    arr_match = _ARRAY_SIZE_RE.match(dtype)
    if arr_match is not None:
        inner = resolve_duckdb_type(
            ischema_names,
            arr_match.group(1),
            char_max_len,
            numeric_precision,
            numeric_scale,
        )
        return ARRAY(inner)

    base = dtype.split("(", 1)[0].strip().lower()
    args_str = dtype.split("(", 1)[1][:-1] if "(" in dtype and dtype.endswith(")") else ""

    if base == "enum":
        values = [val.replace("''", "'") for val in _ENUM_ITEM_RE.findall(args_str)]
        return ENUM(*values) if values else ENUM()

    if base in {"decimal", "numeric"}:
        prec = numeric_precision
        scale = numeric_scale
        if prec is None and args_str:
            parts = [p.strip() for p in args_str.split(",")]
            if parts and parts[0].isdigit():
                prec = int(parts[0])
            if len(parts) > 1 and parts[1].isdigit():
                scale = int(parts[1])
        return sqltypes.NUMERIC(precision=prec, scale=scale)

    if base in {"varchar", "character varying", "char", "character", "bpchar"}:
        length = char_max_len
        if length is None and args_str.strip().isdigit():
            length = int(args_str.strip())
        str_cls = ischema_names.get(base, sqltypes.VARCHAR)
        return str_cls(length=length) if length is not None else str_cls()

    if base in {"time with time zone", "timetz"}:
        return TIME(timezone=True)
    if base in {"time", "time without time zone"}:
        return TIME(timezone=False)
    if base in {"timestamp with time zone", "timestamptz"}:
        return TIMESTAMP(timezone=True)
    if base in {"timestamp", "timestamp without time zone", "timestamp_s", "timestamp_ms", "timestamp_ns"}:
        return TIMESTAMP(timezone=False)

    col_cls = ischema_names.get(base) or ischema_names.get(dtype.lower())
    if col_cls is None:
        return sqltypes.NULLTYPE
    try:
        return col_cls()
    except TypeError:
        return col_cls
