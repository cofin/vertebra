"""SAP ASE / Sybase SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy import exc
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    IdentifierPreparer,
    SQLCompiler,
)

from vertebra.extensions.sqlalchemy.dialects._base import _DeclarativeTypeCompiler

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


class SybaseTypeCompiler(_DeclarativeTypeCompiler):
    """SQLAlchemy type compiler targeting SAP ASE / Sybase column types."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "TINYINT": "TINYINT",
        "SMALLINT": "SMALLINT",
        "INTEGER": "INT",
        "BIGINT": "BIGINT",
        "REAL": "REAL",
        "DOUBLE": "DOUBLE PRECISION",
        "DOUBLE_PRECISION": "DOUBLE PRECISION",
        "BIT": "BIT",
        "TEXT": "TEXT",
        "CLOB": "TEXT",
        "UNITEXT": "UNITEXT",
        "NCLOB": "UNITEXT",
        "IMAGE": "IMAGE",
        "BLOB": "IMAGE",
        "DATE": "DATE",
        "TIME": "TIME",
        "DATETIME": "DATETIME",
        "TIMESTAMP": "DATETIME",
        "BIGDATETIME": "BIGDATETIME",
        "SMALLDATETIME": "SMALLDATETIME",
        "MONEY": "MONEY",
        "SMALLMONEY": "SMALLMONEY",
        "JSON": "TEXT",
        "UUID": "VARCHAR(36)",
    }
    _LENGTH_TYPES: ClassVar[Mapping[str, tuple[str, str]]] = {
        "CHAR": ("CHAR", "CHAR(1)"),
        "NCHAR": ("NCHAR", "NCHAR(1)"),
        "UNICHAR": ("UNICHAR", "UNICHAR(1)"),
        "VARCHAR": ("VARCHAR", "TEXT"),
        "NVARCHAR": ("NVARCHAR", "UNITEXT"),
        "UNIVARCHAR": ("UNIVARCHAR", "UNITEXT"),
        "BINARY": ("BINARY", "BINARY(1)"),
        "VARBINARY": ("VARBINARY", "IMAGE"),
        "large_binary": ("VARBINARY", "IMAGE"),
    }
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {
        "small_integer": "SMALLINT",
        "integer": "INTEGER",
        "big_integer": "BIGINT",
        "numeric": "NUMERIC",
        "decimal": "DECIMAL",
        "real": "REAL",
        "float": "FLOAT",
        "double": "DOUBLE",
        "boolean": "BOOLEAN",
        "string": "VARCHAR",
        "text": "TEXT",
        "unicode": "NVARCHAR",
        "unicode_text": "UNITEXT",
        "date": "DATE",
        "time": "TIME",
        "datetime": "DATETIME",
        "uuid": "UUID",
    }

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile NUMERIC with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "NUMERIC"
        if type_.scale is None:
            return f"NUMERIC({type_.precision})"
        return f"NUMERIC({type_.precision}, {type_.scale})"

    def visit_DECIMAL(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile DECIMAL with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "DECIMAL"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT with optional binary precision."""
        _ = kw
        return f"FLOAT({type_.precision})" if type_.precision is not None else "FLOAT"

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile Boolean as BIT, falling back to TINYINT for nullable columns."""
        _ = type_
        type_expression = kw.get("type_expression")
        if type_expression is not None and getattr(type_expression, "nullable", False):
            return "TINYINT"
        return "BIT"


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
