"""SAP ASE / Sybase SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

from typing import TYPE_CHECKING, Any

from sqlalchemy import exc
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.ddl import CreateIndex, DropIndex
    from sqlalchemy.sql.elements import BinaryExpression
    from sqlalchemy.sql.functions import Function, FunctionElement
    from sqlalchemy.sql.schema import Column, Identity
    from sqlalchemy.sql.selectable import Select

__all__ = (
    "SybaseCompiler",
    "SybaseDDLCompiler",
    "SybaseIdentifierPreparer",
    "SybaseTypeCompiler",
)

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
        """Compile a SAP ASE column specification, omitting NULL/NOT NULL on IDENTITY columns."""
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
            return colspec + " IDENTITY"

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
