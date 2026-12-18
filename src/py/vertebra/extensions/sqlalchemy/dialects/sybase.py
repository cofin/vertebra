"""SAP ASE / Sybase (TDS 5.0) preparer, compilers, reflection, and dialects for SQLAlchemy 2.1."""

import re
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)
from sqlalchemy.types import UserDefinedType

from vertebra.extensions.sqlalchemy.dialects._base import (
    _AsyncDialectMixin,
    _SyncDialectMixin,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        Dialect,
        ExecutionContext,
        IsolationLevel,
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )
    from sqlalchemy.sql.ddl import CreateIndex, DropIndex
    from sqlalchemy.sql.elements import BinaryExpression
    from sqlalchemy.sql.functions import Function, FunctionElement
    from sqlalchemy.sql.schema import Column, Identity
    from sqlalchemy.sql.selectable import Select

__all__ = (
    "BIGDATETIME",
    "BIT",
    "IMAGE",
    "MONEY",
    "SMALLDATETIME",
    "SMALLMONEY",
    "TINYINT",
    "UNICHAR",
    "UNITEXT",
    "UNIVARCHAR",
    "AsyncSybaseDialect",
    "SybaseCompiler",
    "SybaseDDLCompiler",
    "SybaseExecutionContext",
    "SybaseIdentifierPreparer",
    "SybaseTypeCompiler",
    "SyncSybaseDialect",
)

_DEFAULT_SYBASE_VERSION: Final[tuple[int, ...]] = (16, 0, 0)
_SYBASE_VERSION_RE: Final[re.Pattern[str]] = re.compile(
    r"Adaptive Server Enterprise/(\d+)\.(\d+)(?:\.(\d+))?(?:\.(\d+))?"
)
_SYBASE_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"JZ0C0", "JZ006"})
_SYBASE_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57014"})
_SYBASE_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({1608, 2754, 10054})
_SYBASE_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({1205, 4002})
_SYBASE_ISOLATION_LEVELS: Final[tuple["IsolationLevel", ...]] = (
    "AUTOCOMMIT",
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)
_SYBASE_ISOLATION_TO_CODE: Final[dict[str, int]] = {
    "READ UNCOMMITTED": 0,
    "READ COMMITTED": 1,
    "REPEATABLE READ": 2,
    "SERIALIZABLE": 3,
}
_SYBASE_CODE_TO_ISOLATION: Final[dict[int, "IsolationLevel"]] = {
    0: "READ UNCOMMITTED",
    1: "READ COMMITTED",
    2: "REPEATABLE READ",
    3: "SERIALIZABLE",
}
_SYBASE_MAX_INDEX_KEYS: Final[int] = 31
_SYBASE_MAX_FK_KEYS: Final[int] = 16
_SYBASE_CHAR_TYPES: Final[frozenset[str]] = frozenset({"char", "varchar", "nchar", "nvarchar", "binary", "varbinary"})
_SYBASE_UNICHAR_TYPES: Final[frozenset[str]] = frozenset({"unichar", "univarchar"})

_SYBASE_RESERVED_WORDS: set[str] = set(
    RESERVED_WORDS
    | {
        "bcp",
        "browse",
        "clustered",
        "compute",
        "dbcc",
        "dump",
        "fillfactor",
        "holdlock",
        "identity",
        "noholdlock",
        "nonclustered",
        "offsets",
        "print",
        "proc",
        "raiserror",
        "readtext",
        "rowcount",
        "setuser",
        "textsize",
        "tran",
        "truncate",
        "tsequal",
        "waitfor",
        "writetext",
    }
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


class SybaseIdentifierPreparer(IdentifierPreparer):
    """SQL identifier preparer for SAP ASE supporting double quotes and brackets."""

    reserved_words = _SYBASE_RESERVED_WORDS
    max_identifier_length: int = 255

    def __init__(
        self,
        dialect: "Dialect",
        initial_quote: str = '"',
        final_quote: str | None = None,
        escape_quote: str | None = None,
        quote_case_sensitive_collations: bool = True,
        omit_schema: bool = False,
    ) -> None:
        """Initialize the preparer with standard ASE double quotes or bracket delimiters."""
        resolved_final = final_quote if final_quote is not None else ("]" if initial_quote == "[" else initial_quote)
        resolved_escape = (
            escape_quote if escape_quote is not None else ("]" if resolved_final == "]" else initial_quote)
        )
        super().__init__(
            dialect,
            initial_quote=initial_quote,
            final_quote=resolved_final,
            escape_quote=resolved_escape,
            quote_case_sensitive_collations=quote_case_sensitive_collations,
            omit_schema=omit_schema,
        )

    def quote_schema(self, schema: str) -> str:
        """Quote a single owner or dotted database.owner schema identifier."""
        if getattr(schema, "quote", None) is False:
            return schema
        if "." in schema and getattr(schema, "quote", None) is not True:
            parts = schema.split(".")
            if any(not part for part in parts) or len(parts) > 2:
                msg = f"Invalid SAP ASE schema identifier: {schema!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(schema)


class SybaseTypeCompiler(GenericTypeCompiler):
    """SQLAlchemy type compiler targeting SAP ASE / Sybase column types."""

    def visit_TINYINT(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile TINYINT."""
        _ = type_, kw
        return "TINYINT"

    def visit_SMALLINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SMALLINT."""
        _ = type_, kw
        return "SMALLINT"

    def visit_small_integer(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SmallInteger to SMALLINT."""
        return self.visit_SMALLINT(type_, **kw)

    def visit_INTEGER(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile INTEGER as SAP ASE INT."""
        _ = type_, kw
        return "INT"

    def visit_integer(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile Integer as SAP ASE INT."""
        return self.visit_INTEGER(type_, **kw)

    def visit_BIGINT(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BIGINT."""
        _ = type_, kw
        return "BIGINT"

    def visit_big_integer(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BigInteger to BIGINT."""
        return self.visit_BIGINT(type_, **kw)

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile NUMERIC with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "NUMERIC"
        if type_.scale is None:
            return f"NUMERIC({type_.precision})"
        return f"NUMERIC({type_.precision}, {type_.scale})"

    def visit_numeric(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile Numeric to NUMERIC."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_DECIMAL(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile DECIMAL with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "DECIMAL"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    def visit_decimal(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile Decimal to DECIMAL."""
        return self.visit_DECIMAL(type_, **kw)

    def visit_REAL(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile REAL."""
        _ = type_, kw
        return "REAL"

    def visit_real(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile Real to REAL."""
        return self.visit_REAL(type_, **kw)

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT with optional binary precision."""
        _ = kw
        if type_.precision is not None:
            return f"FLOAT({type_.precision})"
        return "FLOAT"

    def visit_float(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile Float to FLOAT."""
        return self.visit_FLOAT(type_, **kw)

    def visit_DOUBLE(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile DOUBLE as SAP ASE DOUBLE PRECISION."""
        _ = type_, kw
        return "DOUBLE PRECISION"

    def visit_double(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile Double as SAP ASE DOUBLE PRECISION."""
        return self.visit_DOUBLE(type_, **kw)

    def visit_DOUBLE_PRECISION(self, type_: sqltypes.DOUBLE_PRECISION[Any], **kw: Any) -> str:
        """Compile DOUBLE PRECISION."""
        _ = type_, kw
        return "DOUBLE PRECISION"

    def visit_BIT(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile BIT."""
        _ = type_, kw
        return "BIT"

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile Boolean as BIT, falling back to TINYINT for nullable columns."""
        _ = type_
        type_expression = kw.get("type_expression")
        if type_expression is not None and getattr(type_expression, "nullable", False):
            return "TINYINT"
        return "BIT"

    def visit_boolean(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile lowercase boolean via BIT/TINYINT rules."""
        return self.visit_BOOLEAN(type_, **kw)

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Compile CHAR with explicit length or CHAR(1)."""
        _ = kw
        if type_.length is not None:
            return f"CHAR({type_.length})"
        return "CHAR(1)"

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Compile NCHAR with explicit length or NCHAR(1)."""
        _ = kw
        if type_.length is not None:
            return f"NCHAR({type_.length})"
        return "NCHAR(1)"

    def visit_UNICHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Compile UNICHAR with explicit length or UNICHAR(1)."""
        _ = kw
        if type_.length is not None:
            return f"UNICHAR({type_.length})"
        return "UNICHAR(1)"

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile VARCHAR(n) or TEXT when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"VARCHAR({type_.length})"
        return "TEXT"

    def visit_string(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile String via VARCHAR/TEXT rules."""
        return self.visit_VARCHAR(type_, **kw)

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile TEXT."""
        _ = type_, kw
        return "TEXT"

    def visit_text(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile Text to TEXT."""
        return self.visit_TEXT(type_, **kw)

    def visit_CLOB(self, type_: sqltypes.CLOB, **kw: Any) -> str:
        """Compile CLOB as SAP ASE TEXT."""
        _ = type_, kw
        return "TEXT"

    def visit_NVARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile NVARCHAR(n) or UNITEXT when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"NVARCHAR({type_.length})"
        return "UNITEXT"

    def visit_UNIVARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile UNIVARCHAR(n) or UNITEXT when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"UNIVARCHAR({type_.length})"
        return "UNITEXT"

    def visit_unicode(self, type_: sqltypes.Unicode, **kw: Any) -> str:
        """Compile Unicode via NVARCHAR/UNITEXT rules."""
        return self.visit_NVARCHAR(type_, **kw)

    def visit_UNITEXT(self, type_: sqltypes.UnicodeText, **kw: Any) -> str:
        """Compile UNITEXT."""
        _ = type_, kw
        return "UNITEXT"

    def visit_unicode_text(self, type_: sqltypes.UnicodeText, **kw: Any) -> str:
        """Compile UnicodeText as SAP ASE UNITEXT."""
        return self.visit_UNITEXT(type_, **kw)

    def visit_NCLOB(self, type_: Any, **kw: Any) -> str:
        """Compile NCLOB as SAP ASE UNITEXT."""
        _ = type_, kw
        return "UNITEXT"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Compile BINARY with explicit length or BINARY(1)."""
        _ = kw
        length = type_.length if type_.length is not None else 1
        return f"BINARY({length})"

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        """Compile VARBINARY(n) or IMAGE when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"VARBINARY({type_.length})"
        return "IMAGE"

    def visit_IMAGE(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile IMAGE."""
        _ = type_, kw
        return "IMAGE"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile BLOB as SAP ASE IMAGE."""
        _ = type_, kw
        return "IMAGE"

    def visit_large_binary(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile LargeBinary as VARBINARY(n) or IMAGE."""
        _ = kw
        if type_.length is not None:
            return f"VARBINARY({type_.length})"
        return "IMAGE"

    def visit_DATE(self, type_: sqltypes.Date, **kw: Any) -> str:
        """Compile DATE."""
        _ = type_, kw
        return "DATE"

    def visit_date(self, type_: sqltypes.Date, **kw: Any) -> str:
        """Compile Date to DATE."""
        return self.visit_DATE(type_, **kw)

    def visit_TIME(self, type_: sqltypes.Time, **kw: Any) -> str:
        """Compile TIME."""
        _ = type_, kw
        return "TIME"

    def visit_time(self, type_: sqltypes.Time, **kw: Any) -> str:
        """Compile Time to TIME."""
        return self.visit_TIME(type_, **kw)

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DATETIME."""
        _ = type_, kw
        return "DATETIME"

    def visit_datetime(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DateTime to DATETIME."""
        return self.visit_DATETIME(type_, **kw)

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Compile TIMESTAMP as SAP ASE DATETIME."""
        _ = type_, kw
        return "DATETIME"

    def visit_BIGDATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile BIGDATETIME."""
        _ = type_, kw
        return "BIGDATETIME"

    def visit_SMALLDATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile SMALLDATETIME."""
        _ = type_, kw
        return "SMALLDATETIME"

    def visit_MONEY(self, type_: Any, **kw: Any) -> str:
        """Compile MONEY."""
        _ = type_, kw
        return "MONEY"

    def visit_SMALLMONEY(self, type_: Any, **kw: Any) -> str:
        """Compile SMALLMONEY."""
        _ = type_, kw
        return "SMALLMONEY"

    def visit_JSON(self, type_: sqltypes.JSON[Any], **kw: Any) -> str:
        """Compile JSON as SAP ASE TEXT."""
        _ = type_, kw
        return "TEXT"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile UUID as VARCHAR(36) for SAP ASE compatibility."""
        _ = type_, kw
        return "VARCHAR(36)"

    def visit_uuid(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile Uuid as VARCHAR(36)."""
        return self.visit_UUID(type_, **kw)


class SybaseCompiler(SQLCompiler):
    """SQL statement compiler for SAP ASE / Sybase with qmark binds and TOP row limiting."""

    def get_select_precolumns(self, select: "Select[Any]", **kw: Any) -> str:
        """Render SELECT DISTINCT and TOP <n> clauses, rejecting unsupported OFFSET clauses."""
        self._ensure_no_unsupported_offset(select)
        precolumns = super().get_select_precolumns(select, **kw)
        limit_expr = select._limit_clause if select._limit_clause is not None else select._fetch_clause
        if limit_expr is not None:
            if select._simple_int_clause(limit_expr):
                limit_val = getattr(limit_expr, "value", None)
                if isinstance(limit_val, int) and limit_val < 0:
                    msg = "SAP ASE / Sybase TOP requires a non-negative row count"
                    raise exc.CompileError(msg)
            precolumns += f"TOP {self.process(limit_expr, **{**kw, 'literal_execute': True})} "
        return precolumns

    def limit_clause(self, select: "Select[Any]", **kw: Any) -> str:
        """Suppress trailing LIMIT/OFFSET clauses since SAP ASE renders TOP in SELECT precolumns."""
        _ = kw
        self._ensure_no_unsupported_offset(select)
        return ""

    def visit_concat_op_binary(self, binary: "BinaryExpression[Any]", operator: Any, **kw: Any) -> str:
        """Compile string concatenation using the SAP ASE + operator."""
        _ = operator
        return f"{self.process(binary.left, **kw)} + {self.process(binary.right, **kw)}"

    def visit_concat_op_expression_clauselist(self, clauselist: Any, operator: Any, **kw: Any) -> str:
        """Compile multi-operand string concatenation using the SAP ASE + operator."""
        _ = operator
        return " + ".join(self.process(elem, **kw) for elem in clauselist)

    def visit_now_func(self, fn: "FunctionElement[Any]", **kw: Any) -> str:
        """Compile func.now() as SAP ASE GETDATE()."""
        _ = fn, kw
        return "GETDATE()"

    def visit_char_length_func(self, fn: "Function[Any]", **kw: Any) -> str:
        """Compile func.char_length() as SAP ASE CHAR_LENGTH(...)."""
        return f"CHAR_LENGTH{self.function_argspec(fn, **kw)}"

    def visit_length_func(self, fn: "Function[Any]", **kw: Any) -> str:
        """Compile func.length() as SAP ASE CHAR_LENGTH(...)."""
        return f"CHAR_LENGTH{self.function_argspec(fn, **kw)}"

    def visit_octet_length_func(self, fn: "Function[Any]", **kw: Any) -> str:
        """Compile func.octet_length() as SAP ASE DATALENGTH(...)."""
        return f"DATALENGTH{self.function_argspec(fn, **kw)}"

    @staticmethod
    def _ensure_no_unsupported_offset(select: "Select[Any]") -> None:
        if select._offset_clause is not None:
            msg = "SAP ASE / Sybase does not support OFFSET clauses"
            raise exc.CompileError(msg)


class SybaseDDLCompiler(DDLCompiler):
    """DDL compiler for SAP ASE IDENTITY columns, qualified DROP INDEX, and ALTER TABLE statements."""

    def get_column_specification(self, column: "Column[Any]", **kwargs: Any) -> str:
        """Compile a SAP ASE column specification, avoiding nullable BIT and placing IDENTITY before NOT NULL."""
        _ = kwargs
        type_sql = self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        colspec = f"{self.preparer.format_column(column)} {type_sql}"

        table = getattr(column, "table", None)
        identity = column.identity
        has_identity = identity is not None
        is_implicit_identity = (
            not has_identity
            and table is not None
            and column is table._autoincrement_column
            and column.autoincrement is not False
            and column.default is None
            and column.server_default is None
        )
        is_identity = has_identity or is_implicit_identity

        if is_identity:
            return colspec + " IDENTITY NOT NULL"

        if column.computed is not None:
            colspec += " " + self.process(column.computed)

        default = self.get_column_default_string(column)
        if default is not None:
            colspec += " DEFAULT " + default
        elif type_sql == "BIT" and column.nullable:
            colspec += " DEFAULT 0"

        if not column.nullable or column.primary_key or type_sql == "BIT":
            colspec += " NOT NULL"
        else:
            colspec += " NULL"

        return colspec

    def visit_identity_column(self, identity: "Identity", **kw: Any) -> str:
        """Compile explicit Identity constructs as SAP ASE IDENTITY."""
        _ = identity, kw
        return "IDENTITY"

    def visit_drop_index(self, drop: "DropIndex", **kw: Any) -> str:
        """Compile DROP INDEX <table>.<index> as required by SAP ASE DDL syntax."""
        _ = kw
        index = drop.element
        if index.name is None:
            msg = "DROP INDEX requires that the index have a name"
            raise exc.CompileError(msg)
        if index.table is None:
            msg = "SAP ASE DROP INDEX requires an index bound to a table"
            raise exc.CompileError(msg)
        table_name = self.preparer.format_table(index.table)
        index_name = self._prepared_index_name(index, include_schema=False)
        return f"\nDROP INDEX {table_name}.{index_name}"

    def visit_create_index(
        self,
        create: "CreateIndex",
        include_schema: bool = False,
        include_table_schema: bool = True,
        **kw: Any,
    ) -> str:
        """Compile CREATE [UNIQUE] INDEX for SAP ASE."""
        super_visit_create_index: Callable[..., str] = super().visit_create_index
        return super_visit_create_index(
            create,
            include_schema=include_schema,
            include_table_schema=include_table_schema,
            **kw,
        )

    def visit_alter_column(self, element: Any, **kw: Any) -> str:
        """Compile ALTER TABLE <table> MODIFY <column> <type> for SAP ASE."""
        formatted_table = self._format_alter_table_name(element)
        col_name = self._format_alter_column_name(element)
        target_type = (
            getattr(element, "type_", None) or getattr(element, "modify_type", None) or getattr(element, "type", None)
        )
        nullable = getattr(element, "modify_nullable", getattr(element, "nullable", None))
        parts = [f"ALTER TABLE {formatted_table} MODIFY {col_name}"]
        if target_type is not None:
            parts.append(self.dialect.type_compiler_instance.process(target_type, **kw))
        if nullable is False:
            parts.append("NOT NULL")
        elif nullable is True:
            parts.append("NULL")
        return " ".join(parts)

    def visit_column_type(self, element: Any, **kw: Any) -> str:
        """Compile column type alterations via SAP ASE MODIFY syntax."""
        return self.visit_alter_column(element, **kw)

    def visit_add_column(self, element: Any, **kw: Any) -> str:
        """Compile ALTER TABLE <table> ADD <column_spec> for SAP ASE."""
        formatted_table = self._format_alter_table_name(element)
        col_spec = self.get_column_specification(element.column, **kw)
        return f"ALTER TABLE {formatted_table} ADD {col_spec}"

    def _format_alter_table_name(self, element: Any) -> str:
        table_obj = getattr(element, "table", None)
        if table_obj is not None:
            return self.preparer.format_table(table_obj)
        table_name = getattr(element, "table_name", None) or getattr(element, "name", None)
        schema_name = getattr(element, "schema", None)
        quoted_table = self.preparer.quote(str(table_name))
        if schema_name:
            return f"{self.preparer.quote_schema(schema_name)}.{quoted_table}"
        return quoted_table

    def _format_alter_column_name(self, element: Any) -> str:
        column_obj = getattr(element, "column", None)
        if column_obj is not None:
            return self.preparer.format_column(column_obj)
        return self.preparer.quote(str(element.column_name))


class SybaseExecutionContext(DefaultExecutionContext):
    """Execution context fetching SELECT @@identity after IDENTITY inserts."""

    _lastrowid: int | None = None

    def post_exec(self) -> None:
        """Preserve DML rowcount and fetch SELECT @@identity when postfetch_lastrowid applies."""
        if self.isinsert or self.isupdate or self.isdelete:
            self._rowcount = self.cursor.rowcount
        self._lastrowid = None
        if (
            self.isinsert
            and not self.executemany
            and self.compiled is not None
            and bool(getattr(self.compiled, "postfetch_lastrowid", False))
            and not self._has_explicit_pk()
        ):
            cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
            if cursor_lastrowid is not None:
                try:
                    self._lastrowid = int(cursor_lastrowid)
                except (TypeError, ValueError):
                    self._lastrowid = None
            else:
                value = self._execute_scalar("SELECT @@identity", None)
                if value is not None:
                    try:
                        self._lastrowid = int(value)
                    except (TypeError, ValueError):
                        self._lastrowid = None
        parent_post_exec: Any = super().post_exec
        parent_post_exec()

    def get_lastrowid(self) -> int:
        """Return the cached @@identity value or fall back to cursor.lastrowid."""
        if self._lastrowid is not None:
            return self._lastrowid
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            try:
                return int(cursor_lastrowid)
            except (TypeError, ValueError):
                return 0
        return 0

    def _has_explicit_pk(self) -> bool:
        compiled = self.compiled
        if compiled is None or not self.compiled_parameters:
            return False
        compile_state = getattr(compiled, "compile_state", None)
        dml_table = getattr(compile_state, "dml_table", None)
        if dml_table is None:
            return False
        first_params = self.compiled_parameters[0]
        autoinc_col = getattr(dml_table, "_autoincrement_column", None)
        if autoinc_col is not None:
            return first_params.get(autoinc_col.key) is not None
        primary_key = getattr(dml_table, "primary_key", None)
        if not primary_key:
            return False
        pk_names = {col.key for col in primary_key.columns}
        return any(first_params.get(name) is not None for name in pk_names)


class _SybaseDialectMixin:
    """Shared SQLAlchemy 2.1 reflection, isolation, version detection, and disconnect logic for SAP ASE."""

    name = "sybase"
    paramstyle = "qmark"
    default_paramstyle = "qmark"
    positional = True
    supports_statement_cache = True
    supports_sequences = False
    supports_identity_columns = True
    postfetch_lastrowid = True
    insert_returning = False
    update_returning = False
    delete_returning = False
    supports_native_boolean = False
    supports_native_decimal = True
    supports_alter = True
    supports_views = True
    max_identifier_length = 255

    preparer: type[IdentifierPreparer] = SybaseIdentifierPreparer
    statement_compiler: type[SQLCompiler] = SybaseCompiler
    ddl_compiler: type[DDLCompiler] = SybaseDDLCompiler
    type_compiler_cls: Any = SybaseTypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = SybaseExecutionContext

    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_sqlstates: ClassVar[frozenset[str]] = _SYBASE_DISCONNECT_SQLSTATES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _SYBASE_NON_DISCONNECT_SQLSTATES
    _disconnect_codes: ClassVar[frozenset[int]] = _SYBASE_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _SYBASE_NON_DISCONNECT_CODES

    ischema_names: ClassVar[dict[str, Any]] = {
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

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True when a SAP ASE / TDS exception represents a lost connection."""
        vendor_code = cast("Any", self)._extract_error_code_for_disconnect(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
        parent_is_disconnect: Callable[[Exception, Any, Any], bool] = getattr(
            super(),
            "is_disconnect",
            lambda _e, _c, _cur: False,
        )
        if parent_is_disconnect(e, connection, cursor):
            return True
        orig = getattr(e, "orig", None)
        if orig is not None and orig is not e.__cause__ and isinstance(orig, Exception):
            return parent_is_disconnect(orig, connection, cursor)
        return False

    def do_ping(self, dbapi_connection: Any) -> bool:
        """Verify SAP ASE connection liveness via SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the active DBAPI autocommit state."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple["IsolationLevel", ...]:
        """Return supported SAP ASE / Sybase isolation levels."""
        _ = dbapi_conn
        return _SYBASE_ISOLATION_LEVELS

    def get_default_isolation_level(self, dbapi_conn: Any) -> "IsolationLevel":
        """Return the initial SAP ASE isolation level, defaulting to READ COMMITTED."""
        return self.get_isolation_level(dbapi_conn)

    def get_isolation_level(self, dbapi_connection: Any) -> "IsolationLevel":
        """Inspect autocommit or query SELECT @@isolation (0..3) from SAP ASE."""
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        dbapi_err = getattr(getattr(self, "dbapi", None), "Error", None)
        caught_errors: tuple[type[BaseException], ...] = (
            (dbapi_err, exc.SQLAlchemyError, AttributeError, RuntimeError, TypeError, ValueError)
            if isinstance(dbapi_err, type) and issubclass(dbapi_err, BaseException)
            else (exc.SQLAlchemyError, AttributeError, RuntimeError, TypeError, ValueError)
        )
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT @@isolation")
            row = cursor.fetchone()
        except caught_errors:
            return "READ COMMITTED"
        finally:
            cursor.close()
        if not row or row[0] is None:
            return "READ COMMITTED"
        code = _extract_sybase_isolation_code(row[0])
        if code is None:
            return "READ COMMITTED"
        return _SYBASE_CODE_TO_ISOLATION.get(code, "READ COMMITTED")

    def set_isolation_level(self, dbapi_connection: Any, level: "IsolationLevel") -> None:
        """Apply AUTOCOMMIT or SET TRANSACTION ISOLATION LEVEL 0..3 on the SAP ASE session."""
        normalized = level.strip().upper().replace("_", " ")
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        ase_code = _SYBASE_ISOLATION_TO_CODE.get(normalized)
        if ase_code is None:
            msg = f"Invalid SAP ASE / Sybase isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        if getattr(dbapi_connection, "autocommit", False):
            dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {ase_code}")
        finally:
            cursor.close()

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Return database user/schema names from sysusers."""
        _ = kw
        stmt = text("SELECT name FROM sysusers WHERE uid < 16384 ORDER BY name")
        return [str(name).strip() for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return user table names from sysobjects joined with sysusers."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT o.name "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.type = 'U' "
            "ORDER BY o.name"
        )
        return [str(name).strip() for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return view names from sysobjects joined with sysusers."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT o.name "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.type = 'V' "
            "ORDER BY o.name"
        )
        return [str(name).strip() for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return concatenated SQL text for view_name from syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT c.text "
            "FROM syscomments AS c "
            "JOIN sysobjects AS o ON c.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :view_name AND o.type = 'V' "
            "ORDER BY c.colid2, c.colid"
        )
        chunks = [
            str(chunk) for chunk in connection.scalars(stmt, {"schema_name": schema_name, "view_name": view_name}).all()
        ]
        if not chunks:
            self._raise_missing_table(schema, view_name)
        return "".join(chunks)

    @reflection.cache
    def has_table(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True if table_name exists as a table or view in sysobjects."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT TOP 1 1 "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V')"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "table_name": table_name}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedColumn"]:
        """Reflect column metadata from syscolumns joined with systypes and syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT c.name, t.name, c.length, c.prec, c.scale, c.status, d.text "
            "FROM syscolumns AS c "
            "JOIN sysobjects AS o ON c.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "JOIN systypes AS t ON c.usertype = t.usertype "
            "LEFT JOIN syscomments AS d ON c.cdefault = d.id AND c.cdefault != 0 AND d.colid = 1 AND d.colid2 = 0 "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "ORDER BY c.colid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            col_name = str(row[0]).strip()
            type_name = str(row[1]).strip()
            length, prec, scale, status, default_raw = row[2], row[3], row[4], row[5], row[6]
            status_bits = int(status) if isinstance(status, int) and not isinstance(status, bool) else 8
            nullable = bool(status_bits & 8)
            is_identity = bool(status_bits & 128)
            col_info: ReflectedColumn = {
                "name": col_name,
                "type": _resolve_sybase_type(self.ischema_names, type_name, length, prec, scale),
                "nullable": nullable,
                "default": _parse_sybase_default(default_raw),
                "autoincrement": is_identity,
            }
            if is_identity:
                col_info["identity"] = {
                    "always": False,
                    "on_null": False,
                    "start": 1,
                    "increment": 1,
                    "minvalue": 1,
                    "maxvalue": 2_147_483_647,
                    "nominvalue": False,
                    "nomaxvalue": False,
                    "cycle": False,
                    "cache": 20,
                    "order": False,
                }
            columns.append(col_info)
        return columns

    @reflection.cache
    def get_pk_constraint(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> "ReflectedPrimaryKeyConstraint":
        """Reflect primary key constraint metadata from sysindexes and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        for row in rows:
            status_bits = int(row[2] or 0)
            if status_bits & 2048:
                cols = self._resolve_index_columns(
                    connection,
                    schema_name,
                    table_name,
                    int(row[1]),
                    row[3],
                )
                return {
                    "constrained_columns": cols,
                    "name": str(row[0]).strip() if row[0] is not None else None,
                }
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return {"constrained_columns": [], "name": None}

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect foreign key constraints from sysreferences joined with sysobjects and syscolumns."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT co.name, ro.name, ru.name, r.keycnt, r.tableid, r.reftabid, "
            "r.fokey1, r.fokey2, r.fokey3, r.fokey4, r.fokey5, r.fokey6, r.fokey7, r.fokey8, "
            "r.fokey9, r.fokey10, r.fokey11, r.fokey12, r.fokey13, r.fokey14, r.fokey15, r.fokey16, "
            "r.refkey1, r.refkey2, r.refkey3, r.refkey4, r.refkey5, r.refkey6, r.refkey7, r.refkey8, "
            "r.refkey9, r.refkey10, r.refkey11, r.refkey12, r.refkey13, r.refkey14, r.refkey15, r.refkey16 "
            "FROM sysreferences AS r "
            "JOIN sysobjects AS co ON r.constrid = co.id "
            "JOIN sysobjects AS fo ON r.tableid = fo.id "
            "JOIN sysusers AS fu ON fo.uid = fu.uid "
            "JOIN sysobjects AS ro ON r.reftabid = ro.id "
            "JOIN sysusers AS ru ON ro.uid = ru.uid "
            "WHERE fu.name = :schema_name AND fo.name = :table_name "
            "ORDER BY co.name"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        col_map_cache: dict[int, dict[int, str]] = {}
        col_stmt = text("SELECT c.colid, c.name FROM syscolumns AS c WHERE c.id = :object_id")

        def _load_columns(object_id: int) -> dict[int, str]:
            cached = col_map_cache.get(object_id)
            if cached is not None:
                return cached
            loaded = {
                int(col_row[0]): str(col_row[1]).strip()
                for col_row in connection.execute(col_stmt, {"object_id": object_id}).fetchall()
            }
            col_map_cache[object_id] = loaded
            return loaded

        constraints: list[ReflectedForeignKeyConstraint] = []
        for row in rows:
            const_name = str(row[0]).strip()
            ref_table = str(row[1]).strip()
            ref_schema_raw = str(row[2]).strip()
            keycnt = int(row[3] or 0)
            table_id = int(row[4])
            ref_table_id = int(row[5])
            fk_col_map = _load_columns(table_id)
            ref_col_map = _load_columns(ref_table_id)

            constrained_cols: list[str] = []
            referred_cols: list[str] = []
            for idx in range(min(keycnt, _SYBASE_MAX_FK_KEYS)):
                fk_id = row[6 + idx]
                ref_id = row[22 + idx]
                if not fk_id or not ref_id:
                    continue
                fk_name = fk_col_map.get(int(fk_id))
                ref_name = ref_col_map.get(int(ref_id))
                if fk_name is not None and ref_name is not None:
                    constrained_cols.append(fk_name)
                    referred_cols.append(ref_name)

            referred_schema = ref_schema_raw if (ref_schema_raw != schema_name or schema is not None) else None
            constraints.append(
                {
                    "name": const_name,
                    "constrained_columns": constrained_cols,
                    "referred_schema": referred_schema,
                    "referred_table": ref_table,
                    "referred_columns": referred_cols,
                }
            )
        return constraints

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Reflect non-primary-key index definitions from sysindexes and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt, i.status2 "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        indexes: list[ReflectedIndex] = []
        for row in rows:
            status_bits = int(row[2] or 0)
            status2_bits = int(row[4] or 0)
            if status_bits & 2048:
                continue
            cols = self._resolve_index_columns(
                connection,
                schema_name,
                table_name,
                int(row[1]),
                row[3],
            )
            if not cols:
                continue
            col_names: list[str | None] = list(cols)
            entry: ReflectedIndex = {
                "name": str(row[0]).strip(),
                "column_names": col_names,
                "unique": bool(status_bits & 2),
            }
            if status2_bits & 2:
                entry["duplicates_constraint"] = entry["name"]
            indexes.append(entry)
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Reflect declarative UNIQUE constraints from sysindexes (status2 & 2) and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt, i.status2 "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        uniques: list[ReflectedUniqueConstraint] = []
        for row in rows:
            status_bits = int(row[2] or 0)
            status2_bits = int(row[4] or 0)
            if (status2_bits & 2) and not (status_bits & 2048):
                cols = self._resolve_index_columns(
                    connection,
                    schema_name,
                    table_name,
                    int(row[1]),
                    row[3],
                )
                if cols:
                    uniques.append({"name": str(row[0]).strip(), "column_names": cols})
        return uniques

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Reflect table and column CHECK constraints from sysconstraints and syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT co.name, m.text "
            "FROM sysconstraints AS c "
            "JOIN sysobjects AS o ON c.tableid = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "JOIN sysobjects AS co ON c.constrid = co.id "
            "JOIN syscomments AS m ON c.constrid = m.id "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type = 'U' "
            "AND (c.status & 128) != 0 "
            "ORDER BY co.name, m.colid2, m.colid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, list[str]] = {}
        for row in rows:
            const_name = str(row[0]).strip()
            text_chunk = "" if row[1] is None else str(row[1])
            grouped.setdefault(const_name, []).append(text_chunk)
        return [{"name": const_name, "sqltext": "".join(chunks).strip()} for const_name, chunks in grouped.items()]

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_sybase_error_code(e)

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...]:
        """Resolve SAP ASE server version from driver metadata or SELECT @@version."""
        raw_conn = getattr(getattr(connection, "connection", None), "dbapi_connection", None)
        if raw_conn is not None:
            get_driver_fn = getattr(self, "get_driver_connection", None)
            driver_conn = get_driver_fn(raw_conn) if callable(get_driver_fn) else raw_conn
            candidates = (
                raw_conn,
                driver_conn,
                getattr(driver_conn, "driver", None),
                getattr(driver_conn, "_driver", None),
                getattr(driver_conn, "client", None),
                getattr(driver_conn, "_client", None),
            )
            for candidate in candidates:
                if candidate is None:
                    continue
                parsed = _parse_sybase_version(getattr(candidate, "server_version_info", None))
                if parsed is not None:
                    return parsed

        try:
            raw_version = connection.exec_driver_sql("SELECT @@version").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, TypeError, ValueError):
            return _DEFAULT_SYBASE_VERSION
        parsed_sql = _parse_sybase_version(raw_version)
        return parsed_sql if parsed_sql is not None else _DEFAULT_SYBASE_VERSION

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the default SAP ASE schema name (dbo)."""
        _ = connection
        return "dbo"

    def _resolve_sybase_schema(self, connection: "Connection", schema: str | None) -> str:
        if schema is not None:
            cleaned = schema.strip()
            if "." in cleaned:
                msg = f"Cross-database SAP ASE reflection is not supported for schema {schema!r}"
                raise exc.ArgumentError(msg)
            return cleaned or "dbo"
        default_schema = getattr(self, "default_schema_name", None) or self._get_default_schema_name(connection)
        return str(default_schema).strip() or "dbo"

    def _raise_missing_table(self, schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)

    def _resolve_index_columns(
        self,
        connection: "Connection",
        schema_name: str,
        table_name: str,
        indid: int,
        keycnt: Any,
    ) -> list[str]:
        max_keys = (
            min(keycnt, _SYBASE_MAX_INDEX_KEYS)
            if isinstance(keycnt, int) and not isinstance(keycnt, bool) and keycnt > 0
            else _SYBASE_MAX_INDEX_KEYS
        )
        stmt = text("SELECT index_col(:table_name, :indid, :key_num, USER_ID(:schema_name))")
        cols: list[str] = []
        for pos in range(1, max_keys + 1):
            col_name = connection.scalar(
                stmt,
                {"table_name": table_name, "indid": indid, "key_num": pos, "schema_name": schema_name},
            )
            if col_name is None:
                break
            cleaned = str(col_name).strip()
            if not cleaned:
                break
            cols.append(cleaned)
        return cols


class SyncSybaseDialect(_SybaseDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for SAP ASE / Sybase (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncSybaseDialect(_SybaseDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for SAP ASE / Sybase (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _parse_sybase_version(raw: Any) -> tuple[int, ...] | None:
    if raw is None:
        return None
    if isinstance(raw, (tuple, list)):
        parts: list[int] = []
        for item in raw:
            if isinstance(item, int) and not isinstance(item, bool):
                parts.append(item)
            elif isinstance(item, str) and item.strip().isdigit():
                parts.append(int(item.strip()))
            else:
                return None
        return tuple(parts) if parts else None
    text_val = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)
    match = _SYBASE_VERSION_RE.search(text_val.strip())
    if match is None:
        return None
    return tuple(int(group) for group in match.groups() if group is not None)


def _extract_sybase_isolation_code(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    if isinstance(raw, Decimal):
        return int(raw)
    if isinstance(raw, str):
        cleaned = raw.strip()
        if cleaned.isdigit():
            return int(cleaned)
    return None


def _parse_sybase_default(raw: Any) -> str | None:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    if cleaned.upper().startswith("DEFAULT"):
        stripped = cleaned[7:].strip()
        return stripped or None
    return cleaned


def _resolve_sybase_type(
    ischema_names: dict[str, Any],
    typename: str,
    length: Any,
    prec: Any,
    scale: Any,
) -> sqltypes.TypeEngine[Any]:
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


def _extract_sybase_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("vendor_code", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str) and raw.strip().isdigit():
                return int(raw.strip())
    return None
