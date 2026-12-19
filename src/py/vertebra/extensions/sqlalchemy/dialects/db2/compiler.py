"""IBM Db2 LUW SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

from collections.abc import Callable
from collections.abc import Sequence as AbcSequence
from typing import TYPE_CHECKING, Any

from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)

from vertebra.extensions.sqlalchemy.dialects.db2.types import DECFLOAT, XML

if TYPE_CHECKING:
    from sqlalchemy.sql.ddl import CreateSequence, DropSequence
    from sqlalchemy.sql.dml import Delete, Insert, Update, UpdateBase
    from sqlalchemy.sql.elements import BinaryExpression
    from sqlalchemy.sql.functions import FunctionElement
    from sqlalchemy.sql.schema import Column, Sequence
    from sqlalchemy.sql.selectable import Select

__all__ = (
    "DB2Compiler",
    "DB2DDLCompiler",
    "DB2IdentifierPreparer",
    "DB2TypeCompiler",
)

_DB2_RESERVED_WORDS: set[str] = set(
    RESERVED_WORDS
    | {
        "alias",
        "audit",
        "auxiliary",
        "ccsid",
        "cluster",
        "collection",
        "cycle",
        "database",
        "days",
        "disallow",
        "editproc",
        "erase",
        "fieldproc",
        "generated",
        "hours",
        "locksize",
        "microseconds",
        "minutes",
        "months",
        "nocache",
        "nocycle",
        "nomaxvalue",
        "nominvalue",
        "noorder",
        "optimize",
        "package",
        "part",
        "pctfree",
        "priqty",
        "program",
        "psid",
        "seconds",
        "secqty",
        "security",
        "stogroup",
        "subpages",
        "synonym",
        "tablespace",
        "validproc",
        "years",
    }
)


class DB2IdentifierPreparer(IdentifierPreparer):
    """Double-quote SQL identifier preparer with IBM Db2 LUW reserved words."""

    reserved_words = _DB2_RESERVED_WORDS


class DB2TypeCompiler(GenericTypeCompiler):
    """SQLAlchemy type compiler targeting IBM Db2 LUW column types."""

    def visit_SMALLINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SMALLINT."""
        _ = type_, kw
        return "SMALLINT"

    def visit_small_integer(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SmallInteger to SMALLINT."""
        return self.visit_SMALLINT(type_, **kw)

    def visit_INTEGER(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile INTEGER."""
        _ = type_, kw
        return "INTEGER"

    def visit_integer(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile Integer to INTEGER."""
        return self.visit_INTEGER(type_, **kw)

    def visit_BIGINT(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BIGINT."""
        _ = type_, kw
        return "BIGINT"

    def visit_big_integer(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BigInteger to BIGINT."""
        return self.visit_BIGINT(type_, **kw)

    def visit_DECIMAL(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile DECIMAL with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "DECIMAL"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile NUMERIC as Db2 DECIMAL."""
        return self.visit_DECIMAL(type_, **kw)

    def visit_numeric(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile Numeric as Db2 DECIMAL."""
        return self.visit_DECIMAL(type_, **kw)

    def visit_REAL(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile REAL."""
        _ = type_, kw
        return "REAL"

    def visit_real(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile Real to REAL."""
        return self.visit_REAL(type_, **kw)

    def visit_DOUBLE(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile DOUBLE."""
        _ = type_, kw
        return "DOUBLE"

    def visit_double(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile Double to DOUBLE."""
        return self.visit_DOUBLE(type_, **kw)

    def visit_DOUBLE_PRECISION(self, type_: sqltypes.DOUBLE_PRECISION[Any], **kw: Any) -> str:
        """Compile DOUBLE PRECISION as Db2 DOUBLE."""
        _ = type_, kw
        return "DOUBLE"

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT to REAL (<=24-bit precision) or DOUBLE."""
        _ = kw
        if type_.precision is not None and type_.precision <= 24:
            return "REAL"
        return "DOUBLE"

    def visit_float(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile Float to REAL or DOUBLE."""
        return self.visit_FLOAT(type_, **kw)

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile BOOLEAN."""
        _ = type_, kw
        return "BOOLEAN"

    def visit_boolean(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile Boolean to BOOLEAN."""
        return self.visit_BOOLEAN(type_, **kw)

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Compile CHAR with explicit length or CHAR(1)."""
        _ = kw
        if type_.length is not None:
            return f"CHAR({type_.length})"
        return "CHAR(1)"

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile VARCHAR(n), defaulting unbounded non-key strings to CLOB and key strings to VARCHAR(32672)."""
        if type_.length is not None:
            return f"VARCHAR({type_.length})"
        if _is_non_clob_key(kw.get("type_expression")):
            return "VARCHAR(32672)"
        return "CLOB"

    def visit_string(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile String via VARCHAR/CLOB rules."""
        return self.visit_VARCHAR(type_, **kw)

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile TEXT as Db2 CLOB."""
        _ = kw
        if type_.length is not None:
            return f"CLOB({type_.length})"
        return "CLOB"

    def visit_text(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile Text as Db2 CLOB."""
        return self.visit_TEXT(type_, **kw)

    def visit_CLOB(self, type_: sqltypes.CLOB, **kw: Any) -> str:
        """Compile CLOB with optional length."""
        _ = kw
        if type_.length is not None:
            return f"CLOB({type_.length})"
        return "CLOB"

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Compile NCHAR as Db2 GRAPHIC."""
        _ = kw
        if type_.length is not None:
            return f"GRAPHIC({type_.length})"
        return "GRAPHIC(1)"

    def visit_GRAPHIC(self, type_: Any, **kw: Any) -> str:
        """Compile GRAPHIC."""
        _ = kw
        length = getattr(type_, "length", None)
        if length is not None:
            return f"GRAPHIC({length})"
        return "GRAPHIC(1)"

    def visit_NVARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile NVARCHAR as Db2 VARGRAPHIC(n) or DBCLOB."""
        if type_.length is not None:
            return f"VARGRAPHIC({type_.length})"
        if _is_non_clob_key(kw.get("type_expression")):
            return "VARGRAPHIC(16336)"
        return "DBCLOB"

    def visit_VARGRAPHIC(self, type_: Any, **kw: Any) -> str:
        """Compile VARGRAPHIC."""
        length = getattr(type_, "length", None)
        if length is not None:
            return f"VARGRAPHIC({length})"
        if _is_non_clob_key(kw.get("type_expression")):
            return "VARGRAPHIC(16336)"
        return "DBCLOB"

    def visit_unicode(self, type_: sqltypes.Unicode, **kw: Any) -> str:
        """Compile Unicode via VARGRAPHIC/DBCLOB rules."""
        return self.visit_NVARCHAR(type_, **kw)

    def visit_DBCLOB(self, type_: Any, **kw: Any) -> str:
        """Compile DBCLOB."""
        _ = kw
        length = getattr(type_, "length", None)
        if length is not None:
            return f"DBCLOB({length})"
        return "DBCLOB"

    def visit_unicode_text(self, type_: sqltypes.UnicodeText, **kw: Any) -> str:
        """Compile UnicodeText as Db2 DBCLOB."""
        _ = kw
        if type_.length is not None:
            return f"DBCLOB({type_.length})"
        return "DBCLOB"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Compile BINARY as CHAR(n) FOR BIT DATA."""
        _ = kw
        length = type_.length if type_.length is not None else 1
        return f"CHAR({length}) FOR BIT DATA"

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        """Compile VARBINARY as VARCHAR(n) FOR BIT DATA or BLOB when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"VARCHAR({type_.length}) FOR BIT DATA"
        return "BLOB"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile BLOB with optional length."""
        _ = kw
        if type_.length is not None:
            return f"BLOB({type_.length})"
        return "BLOB"

    def visit_large_binary(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile LargeBinary as Db2 BLOB."""
        return self.visit_BLOB(type_, **kw)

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

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Compile TIMESTAMP with optional fractional-second precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        if precision is None:
            precision = getattr(type_, "fsp", None)
        if precision is not None:
            return f"TIMESTAMP({precision})"
        return "TIMESTAMP"

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DATETIME as Db2 TIMESTAMP."""
        _ = kw
        precision = getattr(type_, "precision", None)
        if precision is None:
            precision = getattr(type_, "fsp", None)
        if precision is not None:
            return f"TIMESTAMP({precision})"
        return "TIMESTAMP"

    def visit_datetime(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DateTime as Db2 TIMESTAMP."""
        return self.visit_DATETIME(type_, **kw)

    def visit_DECFLOAT(self, type_: DECFLOAT, **kw: Any) -> str:
        """Compile DECFLOAT with optional precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        if precision is not None:
            return f"DECFLOAT({precision})"
        return "DECFLOAT"

    def visit_XML(self, type_: XML, **kw: Any) -> str:
        """Compile XML."""
        _ = type_, kw
        return "XML"

    def visit_JSON(self, type_: sqltypes.JSON[Any], **kw: Any) -> str:
        """Compile JSON as Db2 CLOB."""
        _ = type_, kw
        return "CLOB"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile UUID as CHAR(32) for Db2 compatibility."""
        _ = type_, kw
        return "CHAR(32)"

    def visit_uuid(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile Uuid as CHAR(32)."""
        return self.visit_UUID(type_, **kw)


class DB2Compiler(SQLCompiler):
    """SQL statement compiler for IBM Db2 LUW with qmark binds and FINAL TABLE returning."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Initialize compiler state for tracking FINAL TABLE returning column lists."""
        self._returning_cols_stack: list[tuple[str | None, int, int]] = []
        super().__init__(*args, **kwargs)

    def default_from(self) -> str:
        """Return SYSIBM.SYSDUMMY1 for SELECT statements without a FROM clause."""
        return " FROM SYSIBM.SYSDUMMY1"

    def limit_clause(self, select: "Select[Any]", **kw: Any) -> str:
        """Compile OFFSET <m> ROWS and FETCH FIRST/NEXT <n> ROWS ONLY without negative offsets."""
        text = ""
        if select._offset_clause is not None:
            text += "\n OFFSET " + self.process(select._offset_clause, **kw) + " ROWS"
        if select._limit_clause is not None:
            keyword = "FETCH NEXT" if select._offset_clause is not None else "FETCH FIRST"
            text += f"\n {keyword} " + self.process(select._limit_clause, **kw) + " ROWS ONLY"
        return text

    def visit_sequence(self, sequence: "Sequence", **kw: Any) -> str:
        """Compile sequence increment expressions using NEXT VALUE FOR."""
        _ = kw
        return f"NEXT VALUE FOR {self.preparer.format_sequence(sequence)}"

    def visit_now_func(self, fn: "FunctionElement[Any]", **kw: Any) -> str:
        """Compile func.now() as Db2 CURRENT TIMESTAMP."""
        _ = fn, kw
        return "CURRENT TIMESTAMP"

    def visit_mod_binary(self, binary: "BinaryExpression[Any]", operator: Any, **kw: Any) -> str:
        """Compile modulo expressions as MOD(x, y)."""
        _ = operator
        return f"MOD({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def returning_clause(
        self,
        stmt: "UpdateBase",
        returning_cols: AbcSequence[Any],
        *,
        populate_result_map: bool,
        **kw: Any,
    ) -> str:
        """Capture RETURNING column projections for FINAL/OLD TABLE wrapping while populating result maps."""
        if self._returning_cols_stack:
            ret_start = len(self.positiontup) if self.positiontup is not None else 0
            rendered = super().returning_clause(
                stmt,
                returning_cols,
                populate_result_map=populate_result_map,
                **{**kw, "include_table": False},
            )
            ret_end = len(self.positiontup) if self.positiontup is not None else 0
            self._returning_cols_stack[-1] = (rendered.removeprefix("RETURNING "), ret_start, ret_end)
            return ""
        return super().returning_clause(
            stmt,
            returning_cols,
            populate_result_map=populate_result_map,
            **kw,
        )

    def visit_insert(
        self,
        insert_stmt: "Insert",
        visited_bindparam: Any = None,
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile INSERT statements, wrapping RETURNING clauses in SELECT ... FROM FINAL TABLE (...)."""
        super_visit_insert: Callable[..., str] = super().visit_insert
        return self._compile_final_table_dml(
            lambda: super_visit_insert(
                insert_stmt,
                visited_bindparam=visited_bindparam,
                visiting_cte=visiting_cte,
                **kw,
            ),
            table_ref="FINAL TABLE",
        )

    def visit_update(
        self,
        update_stmt: "Update",
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile UPDATE statements, wrapping RETURNING clauses in SELECT ... FROM FINAL TABLE (...)."""
        super_visit_update: Callable[..., str] = super().visit_update
        return self._compile_final_table_dml(
            lambda: super_visit_update(update_stmt, visiting_cte=visiting_cte, **kw),
            table_ref="FINAL TABLE",
        )

    def visit_delete(
        self,
        delete_stmt: "Delete",
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile DELETE statements, wrapping RETURNING clauses in SELECT ... FROM OLD TABLE (...)."""
        super_visit_delete: Callable[..., str] = super().visit_delete
        return self._compile_final_table_dml(
            lambda: super_visit_delete(delete_stmt, visiting_cte=visiting_cte, **kw),
            table_ref="OLD TABLE",
        )

    def _compile_final_table_dml(
        self,
        compile_fn: Callable[[], str],
        *,
        table_ref: str,
    ) -> str:
        dml_start = len(self.positiontup) if self.positiontup is not None else 0
        self._returning_cols_stack.append((None, 0, 0))
        try:
            sql = compile_fn()
            cols_sql, ret_start, ret_end = self._returning_cols_stack[-1]
        finally:
            self._returning_cols_stack.pop()
        if cols_sql and self.positiontup is not None and ret_end > ret_start >= dml_start:
            self.positiontup[dml_start:ret_end] = (
                self.positiontup[ret_start:ret_end] + self.positiontup[dml_start:ret_start]
            )
        return self._wrap_final_table(sql.rstrip(), cols_sql, table_ref=table_ref)

    @staticmethod
    def _wrap_final_table(dml_sql: str, cols_sql: str | None, *, table_ref: str = "FINAL TABLE") -> str:
        if not cols_sql:
            return dml_sql
        return f"SELECT {cols_sql} FROM {table_ref} ({dml_sql})"


class DB2DDLCompiler(DDLCompiler):
    """DDL compiler for IBM Db2 LUW identity columns, sequences, and ALTER COLUMN statements."""

    def get_column_specification(self, column: "Column[Any]", **kwargs: Any) -> str:
        """Compile a Db2 column specification with NOT NULL before identity clauses."""
        _ = kwargs
        colspec = (
            self.preparer.format_column(column)
            + " "
            + self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        )
        default = self.get_column_default_string(column)
        if default is not None:
            colspec += " DEFAULT " + default

        if column.computed is not None:
            colspec += " " + self.process(column.computed)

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

        if not column.nullable or has_identity or is_implicit_identity:
            colspec += " NOT NULL"

        if identity is not None:
            colspec += " " + self.process(identity)
        elif is_implicit_identity:
            colspec += " GENERATED BY DEFAULT AS IDENTITY"

        return colspec

    def visit_create_sequence(
        self,
        create: "CreateSequence",
        prefix: str | None = None,
        **kw: Any,
    ) -> str:
        """Compile CREATE SEQUENCE with optional AS <data_type> clause."""
        super_visit_create_sequence: Callable[..., str] = super().visit_create_sequence
        resolved_prefix = prefix
        if resolved_prefix is None and create.element.data_type is not None:
            type_sql = self.dialect.type_compiler_instance.process(create.element.data_type)
            resolved_prefix = f" AS {type_sql}"
        return super_visit_create_sequence(create, prefix=resolved_prefix, **kw)

    def visit_drop_sequence(self, drop: "DropSequence", **kw: Any) -> str:
        """Compile DROP SEQUENCE."""
        super_visit_drop_sequence: Callable[..., str] = super().visit_drop_sequence
        return super_visit_drop_sequence(drop, **kw)

    def visit_alter_column(self, element: Any, **kw: Any) -> str:
        """Compile ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ... for Db2 LUW."""
        table_name = getattr(element, "table_name", None) or getattr(element, "name", None)
        schema_name = getattr(element, "schema", None)
        table_obj = getattr(element, "table", None)
        if table_obj is not None:
            formatted_table = self.preparer.format_table(table_obj)
        else:
            quoted_table = self.preparer.quote(str(table_name))
            formatted_table = (
                f"{self.preparer.quote_schema(schema_name)}.{quoted_table}" if schema_name else quoted_table
            )

        column_obj = getattr(element, "column", None)
        col_name = (
            self.preparer.format_column(column_obj)
            if column_obj is not None
            else self.preparer.quote(str(element.column_name))
        )
        target_type = (
            getattr(element, "type_", None) or getattr(element, "modify_type", None) or getattr(element, "type", None)
        )
        if target_type is None:
            return f"ALTER TABLE {formatted_table} ALTER COLUMN {col_name}"
        type_sql = self.dialect.type_compiler_instance.process(target_type, **kw)
        return f"ALTER TABLE {formatted_table} ALTER COLUMN {col_name} SET DATA TYPE {type_sql}"

    def visit_column_type(self, element: Any, **kw: Any) -> str:
        """Compile column type alterations with SET DATA TYPE syntax."""
        return self.visit_alter_column(element, **kw)


def _is_non_clob_key(type_expression: Any) -> bool:
    if type_expression is None:
        return False
    return bool(
        getattr(type_expression, "primary_key", False)
        or getattr(type_expression, "unique", False)
        or getattr(type_expression, "index", False)
        or getattr(type_expression, "foreign_keys", None)
    )
