"""SAP ASE / Sybase SQLAlchemy custom column types and catalog type resolution."""

from decimal import Decimal
from typing import Any, Final, cast

from sqlalchemy.sql import sqltypes
from sqlalchemy.types import UserDefinedType

__all__ = (
    "BIGDATETIME",
    "BIT",
    "IMAGE",
    "MONEY",
    "SMALLDATETIME",
    "SMALLMONEY",
    "SYBASE_ISCHEMA_NAMES",
    "TINYINT",
    "UNICHAR",
    "UNITEXT",
    "UNIVARCHAR",
    "resolve_sybase_type",
)


class TINYINT(sqltypes.Integer):
    """SAP ASE 1-byte unsigned integer column type."""

    __visit_name__ = "TINYINT"
    cache_ok: bool | None = True


class BIT(sqltypes.Boolean):
    """SAP ASE non-nullable single-bit boolean column type."""

    __visit_name__ = "BIT"
    cache_ok: bool | None = True


class MONEY(UserDefinedType[Decimal]):
    """SAP ASE 8-byte monetary column type."""

    __visit_name__ = "MONEY"
    cache_ok: bool | None = True

    @property
    def python_type(self) -> type[Decimal]:
        """Return Decimal as the Python representation for MONEY."""
        return Decimal


class SMALLMONEY(UserDefinedType[Decimal]):
    """SAP ASE 4-byte monetary column type."""

    __visit_name__ = "SMALLMONEY"
    cache_ok: bool | None = True

    @property
    def python_type(self) -> type[Decimal]:
        """Return Decimal as the Python representation for SMALLMONEY."""
        return Decimal


class BIGDATETIME(sqltypes.DateTime):
    """SAP ASE high-precision microsecond timestamp column type."""

    __visit_name__ = "BIGDATETIME"
    cache_ok: bool | None = True


class SMALLDATETIME(sqltypes.DateTime):
    """SAP ASE minute-precision timestamp column type."""

    __visit_name__ = "SMALLDATETIME"
    cache_ok: bool | None = True


class UNITEXT(sqltypes.UnicodeText):
    """SAP ASE UTF-16 large Unicode text column type."""

    __visit_name__ = "UNITEXT"
    cache_ok: bool | None = True


class IMAGE(sqltypes.LargeBinary):
    """SAP ASE variable-length binary LOB column type."""

    __visit_name__ = "IMAGE"
    cache_ok: bool | None = True


class UNICHAR(sqltypes.NCHAR):
    """SAP ASE fixed-length UTF-16 character column type."""

    __visit_name__ = "UNICHAR"
    cache_ok: bool | None = True


class UNIVARCHAR(sqltypes.NVARCHAR):
    """SAP ASE variable-length UTF-16 character column type."""

    __visit_name__ = "UNIVARCHAR"
    cache_ok: bool | None = True


SYBASE_ISCHEMA_NAMES: Final[dict[str, Any]] = {
    "tinyint": TINYINT,
    "smallint": sqltypes.SMALLINT,
    "int": sqltypes.INTEGER,
    "integer": sqltypes.INTEGER,
    "bigint": sqltypes.BIGINT,
    "numeric": sqltypes.NUMERIC,
    "decimal": sqltypes.DECIMAL,
    "real": sqltypes.REAL,
    "float": sqltypes.FLOAT,
    "double precision": sqltypes.DOUBLE_PRECISION,
    "bit": BIT,
    "char": sqltypes.CHAR,
    "varchar": sqltypes.VARCHAR,
    "nchar": sqltypes.NCHAR,
    "nvarchar": sqltypes.NVARCHAR,
    "unichar": UNICHAR,
    "univarchar": UNIVARCHAR,
    "text": sqltypes.TEXT,
    "unitext": UNITEXT,
    "binary": sqltypes.BINARY,
    "varbinary": sqltypes.VARBINARY,
    "image": IMAGE,
    "date": sqltypes.DATE,
    "time": sqltypes.TIME,
    "datetime": sqltypes.DATETIME,
    "smalldatetime": SMALLDATETIME,
    "bigdatetime": BIGDATETIME,
    "money": MONEY,
    "smallmoney": SMALLMONEY,
}

_SYBASE_CHAR_TYPES: Final[frozenset[str]] = frozenset({"char", "varchar", "nchar", "nvarchar", "binary", "varbinary"})
_SYBASE_UNICHAR_TYPES: Final[frozenset[str]] = frozenset({"unichar", "univarchar"})


def resolve_sybase_type(
    ischema_names: dict[str, Any],
    typename: str,
    length: Any,
    prec: Any,
    scale: Any,
) -> sqltypes.TypeEngine[Any]:
    """Resolve a SAP ASE ``systypes`` name and column length/precision/scale to a SQLAlchemy type."""
    norm_name = typename.strip().lower()
    col_cls = ischema_names.get(norm_name)
    if col_cls is None:
        return sqltypes.NULLTYPE

    int_length = length if isinstance(length, int) and not isinstance(length, bool) else None
    int_prec = prec if isinstance(prec, int) and not isinstance(prec, bool) else None
    int_scale = scale if isinstance(scale, int) and not isinstance(scale, bool) else None

    if norm_name in {"numeric", "decimal"}:
        if int_prec is not None and int_prec > 0:
            if int_scale is not None and int_scale >= 0:
                return cast("sqltypes.TypeEngine[Any]", col_cls(precision=int_prec, scale=int_scale))
            return cast("sqltypes.TypeEngine[Any]", col_cls(precision=int_prec))
        return cast("sqltypes.TypeEngine[Any]", col_cls())

    if norm_name == "float":
        if int_prec is not None and int_prec > 0:
            return cast("sqltypes.TypeEngine[Any]", col_cls(precision=int_prec))
        return cast("sqltypes.TypeEngine[Any]", col_cls())

    if norm_name in _SYBASE_UNICHAR_TYPES:
        if int_length is not None and int_length > 0:
            return cast("sqltypes.TypeEngine[Any]", col_cls(length=max(1, int_length // 2)))
        return cast("sqltypes.TypeEngine[Any]", col_cls())

    if norm_name in _SYBASE_CHAR_TYPES:
        if int_length is not None and int_length > 0:
            return cast("sqltypes.TypeEngine[Any]", col_cls(length=int_length))
        return cast("sqltypes.TypeEngine[Any]", col_cls())

    return cast("sqltypes.TypeEngine[Any]", col_cls())
