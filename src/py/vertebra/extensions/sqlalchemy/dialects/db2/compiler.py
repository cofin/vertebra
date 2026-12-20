"""IBM Db2 LUW SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

from collections.abc import Callable, Mapping
from collections.abc import Sequence as AbcSequence
from typing import TYPE_CHECKING, Any, ClassVar

from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    IdentifierPreparer,
    SQLCompiler,
)

from vertebra.extensions.sqlalchemy.dialects._base import _DeclarativeTypeCompiler
from vertebra.extensions.sqlalchemy.dialects.db2.types import DECFLOAT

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


class DB2TypeCompiler(_DeclarativeTypeCompiler):
    """SQLAlchemy type compiler targeting IBM Db2 LUW column types."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "SMALLINT": "SMALLINT",
        "INTEGER": "INTEGER",
        "BIGINT": "BIGINT",
        "REAL": "REAL",
        "DOUBLE": "DOUBLE",
        "DOUBLE_PRECISION": "DOUBLE",
        "BOOLEAN": "BOOLEAN",
        "DATE": "DATE",
        "TIME": "TIME",
        "XML": "XML",
        "JSON": "CLOB",
        "UUID": "CHAR(32)",
    }
    _LENGTH_TYPES: ClassVar[Mapping[str, tuple[str, str]]] = {
        "CHAR": ("CHAR", "CHAR(1)"),
        "TEXT": ("CLOB", "CLOB"),
        "CLOB": ("CLOB", "CLOB"),
        "NCHAR": ("GRAPHIC", "GRAPHIC(1)"),
        "GRAPHIC": ("GRAPHIC", "GRAPHIC(1)"),
        "DBCLOB": ("DBCLOB", "DBCLOB"),
        "unicode_text": ("DBCLOB", "DBCLOB"),
        "BLOB": ("BLOB", "BLOB"),
    }
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {
        "small_integer": "SMALLINT",
        "integer": "INTEGER",
        "big_integer": "BIGINT",
        "NUMERIC": "DECIMAL",
        "numeric": "DECIMAL",
        "real": "REAL",
        "double": "DOUBLE",
        "float": "FLOAT",
        "boolean": "BOOLEAN",
        "string": "VARCHAR",
        "text": "TEXT",
        "VARGRAPHIC": "NVARCHAR",
        "unicode": "NVARCHAR",
        "large_binary": "BLOB",
        "date": "DATE",
        "time": "TIME",
        "DATETIME": "TIMESTAMP",
        "datetime": "TIMESTAMP",
        "uuid": "UUID",
    }

    def visit_DECIMAL(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile DECIMAL with optional precision and scale."""
        _ = kw
        if type_.precision is None:
            return "DECIMAL"
        if type_.scale is None:
            return f"DECIMAL({type_.precision})"
        return f"DECIMAL({type_.precision}, {type_.scale})"

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT to REAL (<=24-bit precision) or DOUBLE."""
        _ = kw
        return "REAL" if type_.precision is not None and type_.precision <= 24 else "DOUBLE"

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile VARCHAR(n), defaulting unbounded non-key strings to CLOB and key strings to VARCHAR(32672)."""
        if type_.length is not None:
            return f"VARCHAR({type_.length})"
        return "VARCHAR(32672)" if _is_non_clob_key(kw.get("type_expression")) else "CLOB"

    def visit_NVARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile NVARCHAR as Db2 VARGRAPHIC(n) or DBCLOB."""
        length = getattr(type_, "length", None)
        if length is not None:
            return f"VARGRAPHIC({length})"
        return "VARGRAPHIC(16336)" if _is_non_clob_key(kw.get("type_expression")) else "DBCLOB"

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

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Compile TIMESTAMP with optional fractional-second precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        if precision is None:
            precision = getattr(type_, "fsp", None)
        return f"TIMESTAMP({precision})" if precision is not None else "TIMESTAMP"

    def visit_DECFLOAT(self, type_: DECFLOAT, **kw: Any) -> str:
        """Compile DECFLOAT with optional precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return f"DECFLOAT({precision})" if precision is not None else "DECFLOAT"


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
