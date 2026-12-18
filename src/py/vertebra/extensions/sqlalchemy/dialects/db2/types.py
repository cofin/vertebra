"""IBM Db2 LUW SQLAlchemy custom column types and catalog type resolution."""

from decimal import Decimal
from typing import Any, Final

from sqlalchemy.sql import sqltypes
from sqlalchemy.types import UserDefinedType

__all__ = (
    "DB2_ISCHEMA_NAMES",
    "DECFLOAT",
    "TIMESTAMP",
    "XML",
    "resolve_db2_type",
)


class DECFLOAT(UserDefinedType[Decimal]):
    """IBM Db2 decimal floating-point column type."""

    __visit_name__ = "DECFLOAT"
    cache_ok: bool | None = True

    def __init__(self, precision: int | None = None) -> None:
        """Initialize DECFLOAT with optional 16-digit or 34-digit precision."""
        self.precision = precision

    @property
    def python_type(self) -> type[Decimal]:
        """Return Decimal as the Python representation for DECFLOAT."""
        return Decimal


class XML(UserDefinedType[str]):
    """IBM Db2 native XML column type."""

    __visit_name__ = "XML"
    cache_ok: bool | None = True

    @property
    def python_type(self) -> type[str]:
        """Return str as the Python representation for XML."""
        return str


class TIMESTAMP(sqltypes.TIMESTAMP):
    """IBM Db2 TIMESTAMP column type supporting fractional-second precision."""

    cache_ok: bool | None = True

    def __init__(self, timezone: bool = False, precision: int | None = None) -> None:
        """Initialize Db2 TIMESTAMP with optional fractional-second precision."""
        super().__init__(timezone=timezone)
        self.precision = precision


DB2_ISCHEMA_NAMES: Final[dict[str, Any]] = {
    "SMALLINT": sqltypes.SMALLINT,
    "INTEGER": sqltypes.INTEGER,
    "INT": sqltypes.INTEGER,
    "BIGINT": sqltypes.BIGINT,
    "DECIMAL": sqltypes.DECIMAL,
    "NUMERIC": sqltypes.NUMERIC,
    "REAL": sqltypes.REAL,
    "DOUBLE": sqltypes.DOUBLE,
    "FLOAT": sqltypes.FLOAT,
    "BOOLEAN": sqltypes.BOOLEAN,
    "CHARACTER": sqltypes.CHAR,
    "CHAR": sqltypes.CHAR,
    "VARCHAR": sqltypes.VARCHAR,
    "LONG VARCHAR": sqltypes.VARCHAR,
    "CLOB": sqltypes.CLOB,
    "GRAPHIC": sqltypes.NCHAR,
    "VARGRAPHIC": sqltypes.NVARCHAR,
    "LONG VARGRAPHIC": sqltypes.NVARCHAR,
    "DBCLOB": sqltypes.UnicodeText,
    "BLOB": sqltypes.BLOB,
    "DATE": sqltypes.DATE,
    "TIME": sqltypes.TIME,
    "TIMESTAMP": TIMESTAMP,
    "TIMESTMP": TIMESTAMP,
    "DECFLOAT": DECFLOAT,
    "XML": XML,
}

_DB2_DECFLOAT_LENGTH_TO_PRECISION: Final[dict[int, int]] = {8: 16, 16: 34}


def resolve_db2_type(
    ischema_names: dict[str, Any],
    typename: str,
    length: int | None,
    scale: int | None,
    *,
    codepage: Any = None,
) -> Any:
    """Resolve an IBM Db2 catalog type name, length, scale, and codepage to a SQLAlchemy type."""
    normalized = typename.strip().upper()
    is_bit_data = (
        codepage is not None
        and not isinstance(codepage, bool)
        and ((isinstance(codepage, int) and codepage == 0) or (isinstance(codepage, str) and codepage.strip() == "0"))
    )
    if is_bit_data:
        if normalized in {"CHARACTER", "CHAR"}:
            return sqltypes.BINARY(length=int(length)) if length is not None else sqltypes.BINARY()
        if normalized in {"VARCHAR", "LONG VARCHAR"}:
            return sqltypes.VARBINARY(length=int(length)) if length is not None else sqltypes.VARBINARY()
    col_cls = ischema_names.get(normalized)
    if col_cls is None:
        return sqltypes.NULLTYPE
    if normalized in {"DECIMAL", "NUMERIC"}:
        if length is not None and scale is not None:
            return col_cls(precision=int(length), scale=int(scale))
        if length is not None:
            return col_cls(precision=int(length))
        return col_cls()
    if normalized in {
        "CHARACTER",
        "CHAR",
        "VARCHAR",
        "CLOB",
        "GRAPHIC",
        "VARGRAPHIC",
        "DBCLOB",
        "BLOB",
        "LONG VARCHAR",
        "LONG VARGRAPHIC",
    }:
        if length is not None:
            return col_cls(length=int(length))
        return col_cls()
    if normalized == "DECFLOAT":
        decfloat_precision = _DB2_DECFLOAT_LENGTH_TO_PRECISION.get(int(length)) if length is not None else None
        return col_cls(precision=decfloat_precision)
    if normalized in {"TIMESTAMP", "TIMESTMP"}:
        if scale is not None:
            return col_cls(precision=int(scale))
        return col_cls()
    return col_cls()
