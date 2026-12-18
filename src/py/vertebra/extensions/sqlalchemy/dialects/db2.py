"""IBM Db2 LUW identifier preparer, compilers, execution context, reflection, and dialects for SQLAlchemy 2.1."""

import re
from collections.abc import Callable
from collections.abc import Sequence as AbcSequence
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
        ExecutionContext,
        IsolationLevel,
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )
    from sqlalchemy.sql.ddl import CreateSequence, DropSequence
    from sqlalchemy.sql.dml import Delete, Insert, Update, UpdateBase
    from sqlalchemy.sql.elements import BinaryExpression
    from sqlalchemy.sql.functions import FunctionElement
    from sqlalchemy.sql.schema import Column, Sequence
    from sqlalchemy.sql.selectable import Select
    from sqlalchemy.sql.sqltypes import Integer

__all__ = (
    "DECFLOAT",
    "TIMESTAMP",
    "XML",
    "AsyncDB2Dialect",
    "DB2Compiler",
    "DB2DDLCompiler",
    "DB2ExecutionContext",
    "DB2IdentifierPreparer",
    "DB2TypeCompiler",
    "SyncDB2Dialect",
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
        self._returning_cols_stack: list[str | None] = []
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
            rendered = super().returning_clause(
                stmt,
                returning_cols,
                populate_result_map=populate_result_map,
                **{**kw, "include_table": False},
            )
            self._returning_cols_stack[-1] = rendered.removeprefix("RETURNING ")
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
        self._returning_cols_stack.append(None)
        try:
            sql = super_visit_insert(
                insert_stmt,
                visited_bindparam=visited_bindparam,
                visiting_cte=visiting_cte,
                **kw,
            )
            cols_sql = self._returning_cols_stack[-1]
        finally:
            self._returning_cols_stack.pop()
        return self._wrap_final_table(sql.rstrip(), cols_sql, table_ref="FINAL TABLE")

    def visit_update(
        self,
        update_stmt: "Update",
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile UPDATE statements, wrapping RETURNING clauses in SELECT ... FROM FINAL TABLE (...)."""
        self._returning_cols_stack.append(None)
        try:
            sql = super().visit_update(update_stmt, visiting_cte=visiting_cte, **kw)
            cols_sql = self._returning_cols_stack[-1]
        finally:
            self._returning_cols_stack.pop()
        return self._wrap_final_table(sql.rstrip(), cols_sql, table_ref="FINAL TABLE")

    def visit_delete(
        self,
        delete_stmt: "Delete",
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile DELETE statements, wrapping RETURNING clauses in SELECT ... FROM OLD TABLE (...)."""
        super_visit_delete: Callable[..., str] = super().visit_delete
        self._returning_cols_stack.append(None)
        try:
            sql = super_visit_delete(delete_stmt, visiting_cte=visiting_cte, **kw)
            cols_sql = self._returning_cols_stack[-1]
        finally:
            self._returning_cols_stack.pop()
        return self._wrap_final_table(sql.rstrip(), cols_sql, table_ref="OLD TABLE")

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


class DB2ExecutionContext(DefaultExecutionContext):
    """Execution context for IBM Db2 LUW sequence firing and IDENTITY_VAL_LOCAL() fallback."""

    def fire_sequence(self, seq: "Sequence", type_: "Integer") -> int:
        """Execute NEXT VALUE FOR <seq> FROM SYSIBM.SYSDUMMY1 and return the generated integer."""
        stmt = f"SELECT NEXT VALUE FOR {self.identifier_preparer.format_sequence(seq)} FROM SYSIBM.SYSDUMMY1"
        return int(self._execute_scalar(stmt, type_))

    def get_lastrowid(self) -> int:
        """Return cursor.lastrowid or query IDENTITY_VAL_LOCAL() when postfetch_lastrowid applies."""
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            return int(cursor_lastrowid)
        should_postfetch = getattr(
            self.compiled,
            "postfetch_lastrowid",
            getattr(self.dialect, "postfetch_lastrowid", True),
        )
        if should_postfetch:
            value = self._execute_scalar("SELECT IDENTITY_VAL_LOCAL() FROM SYSIBM.SYSDUMMY1", None)
            if value is not None:
                return int(value)
        return 0


_DB2_ISOLATION_TO_CODE: Final[dict[str, str]] = {
    "READ UNCOMMITTED": "UR",
    "READ COMMITTED": "CS",
    "REPEATABLE READ": "RS",
    "SERIALIZABLE": "RR",
}
_DB2_CODE_TO_ISOLATION: Final[dict[str, "IsolationLevel"]] = {
    "UR": "READ UNCOMMITTED",
    "CS": "READ COMMITTED",
    "RS": "REPEATABLE READ",
    "RR": "SERIALIZABLE",
}
_DB2_FK_RULES: Final[dict[str, str]] = {
    "C": "CASCADE",
    "N": "SET NULL",
    "R": "RESTRICT",
    "A": "NO ACTION",
}
_DB2_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")
_DEFAULT_DB2_VERSION: Final[tuple[int, int, int]] = (11, 5, 0)
_DB2_SELECT_ONE: Final[str] = "SELECT 1 FROM SYSIBM.SYSDUMMY1"
_DB2_VERSION_QUERY: Final[str] = "SELECT SERVICE_LEVEL FROM TABLE(SYSPROC.ENV_GET_INST_INFO())"
_DB2_ISOLATION_QUERY: Final[str] = "SELECT CURRENT ISOLATION FROM SYSIBM.SYSDUMMY1"
_DB2_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset(
    {"08001", "08003", "08004", "08006", "08007", "40003", "57017", "57019"}
)
_DB2_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"23505", "40001", "57014"})
_DB2_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({-30081, -1224, -1229})
_DB2_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({-803, -911, -913, -952, -30082})
_DB2_DECFLOAT_LENGTH_TO_PRECISION: Final[dict[int, int]] = {8: 16, 16: 34}


class _DB2DialectMixin:
    """Shared SQLAlchemy 2.1 reflection, isolation, and disconnect logic for IBM Db2 LUW."""

    name = "db2"
    default_paramstyle = "qmark"
    paramstyle = "qmark"
    positional = True
    supports_statement_cache = True
    supports_sequences = True
    sequences_optional = True
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    insert_returning = True
    update_returning = True
    delete_returning = True
    requires_name_normalize = True
    max_identifier_length = 128
    supports_comments = True
    inline_comments = False
    supports_alter = True
    supports_views = True

    preparer: type[IdentifierPreparer] = DB2IdentifierPreparer
    statement_compiler: type[SQLCompiler] = DB2Compiler
    ddl_compiler: type[DDLCompiler] = DB2DDLCompiler
    type_compiler_cls: Any = DB2TypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = DB2ExecutionContext

    _dialect_specific_select_one = _DB2_SELECT_ONE
    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_sqlstates: ClassVar[frozenset[str]] = _DB2_DISCONNECT_SQLSTATES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _DB2_NON_DISCONNECT_SQLSTATES
    _disconnect_codes: ClassVar[frozenset[int]] = _DB2_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _DB2_NON_DISCONNECT_CODES

    ischema_names = {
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

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True when the Db2 exception indicates a lost session, honoring SQLCODE and SQLSTATE overrides."""
        vendor_code = self._extract_error_code_for_disconnect(e)
        sqlstate = _extract_db2_sqlstate(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
        if vendor_code is not None and vendor_code in self._disconnect_codes:
            return True
        if sqlstate is not None and sqlstate in self._non_disconnect_sqlstates:
            return False
        if sqlstate is not None and sqlstate in self._disconnect_sqlstates:
            return True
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
        """Verify Db2 connection liveness via SYSIBM.SYSDUMMY1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(_DB2_SELECT_ONE)
        finally:
            cursor.close()
        return True

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the active DBAPI autocommit state."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple["IsolationLevel", ...]:
        """Return supported IBM Db2 LUW isolation levels."""
        _ = dbapi_conn
        return (
            "AUTOCOMMIT",
            "READ UNCOMMITTED",
            "READ COMMITTED",
            "REPEATABLE READ",
            "SERIALIZABLE",
        )

    def get_default_isolation_level(self, dbapi_conn: Any) -> "IsolationLevel":
        """Return the initial Db2 isolation level (defaulting to READ COMMITTED / CS)."""
        return self.get_isolation_level(dbapi_conn)

    def get_isolation_level(self, dbapi_connection: Any) -> "IsolationLevel":
        """Inspect autocommit or query CURRENT ISOLATION from SYSIBM.SYSDUMMY1."""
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
            cursor.execute(_DB2_ISOLATION_QUERY)
            row = cursor.fetchone()
        except caught_errors:
            return "READ COMMITTED"
        finally:
            cursor.close()
        if not row or row[0] is None:
            return "READ COMMITTED"
        token = str(row[0]).strip().upper()
        return _DB2_CODE_TO_ISOLATION.get(token, "READ COMMITTED")

    def set_isolation_level(self, dbapi_connection: Any, level: "IsolationLevel") -> None:
        """Apply AUTOCOMMIT or SET CURRENT ISOLATION = UR|CS|RS|RR on the Db2 session."""
        normalized = level.strip().upper().replace("_", " ")
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        db2_code = _DB2_ISOLATION_TO_CODE.get(normalized)
        if db2_code is None:
            msg = f"Invalid Db2 isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        if getattr(dbapi_connection, "autocommit", False):
            dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET CURRENT ISOLATION = {db2_code}")
        finally:
            cursor.close()

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Return non-system schema names from SYSCAT.SCHEMATA."""
        _ = kw
        stmt = text("SELECT SCHEMANAME FROM SYSCAT.SCHEMATA WHERE SCHEMANAME NOT LIKE 'SYS%' ORDER BY SCHEMANAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in SYSCAT.SCHEMATA."""
        _ = kw
        stmt = text("SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = :schema_name FETCH FIRST 1 ROWS ONLY")
        return connection.scalar(stmt, {"schema_name": self._denorm_ident(schema_name)}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return base table names from SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text("SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = :schema_name AND TYPE = 'T' ORDER BY TABNAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return view names from SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text("SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = :schema_name AND TYPE = 'V' ORDER BY TABNAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition text for view_name from SYSCAT.VIEWS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_view = self._denorm_ident(view_name)
        stmt = text("SELECT TEXT FROM SYSCAT.VIEWS WHERE VIEWSCHEMA = :schema_name AND VIEWNAME = :view_name")
        view_sql = connection.scalar(stmt, {"schema_name": schema_name, "view_name": norm_view})
        if view_sql is None:
            self._raise_missing_table(schema, view_name)
        return str(view_sql)

    @reflection.cache
    def has_table(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True if table_name exists as a table or view in SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT 1 FROM SYSCAT.TABLES "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name AND TYPE IN ('T', 'V') "
            "FETCH FIRST 1 ROWS ONLY"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "table_name": norm_table}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedColumn"]:
        """Reflect table or view columns from SYSCAT.COLUMNS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT COLNAME, TYPENAME, LENGTH, SCALE, NULLS, DEFAULT, IDENTITY, GENERATED, TEXT, REMARKS, CODEPAGE "
            "FROM SYSCAT.COLUMNS "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name "
            "ORDER BY COLNO"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            colname, typename, length, scale, nulls_val, default_val, identity_val, generated_val, gen_text, remarks = (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
                row[7],
                row[8],
                row[9],
            )
            codepage = row[10] if len(row) > 10 else None
            is_identity = str(identity_val or "").strip().upper() == "Y"
            gen_flag = str(generated_val or "").strip().upper()
            col_info: ReflectedColumn = {
                "name": self._norm_ident(str(colname)),
                "type": _resolve_db2_type(self.ischema_names, str(typename), length, scale, codepage=codepage),
                "nullable": _parse_nullable(nulls_val),
                "default": str(default_val) if default_val is not None else None,
                "autoincrement": is_identity,
                "comment": str(remarks) if remarks is not None else None,
            }
            if is_identity:
                col_info["identity"] = {
                    "always": gen_flag == "A",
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
            elif gen_flag in {"A", "D"} and gen_text is not None:
                col_info["computed"] = {"sqltext": str(gen_text), "persisted": True}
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
        """Reflect primary key metadata from SYSCAT.TABCONST joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT tc.CONSTNAME, kc.COLNAME "
            "FROM SYSCAT.TABCONST AS tc "
            "JOIN SYSCAT.KEYCOLUSE AS kc "
            "ON tc.CONSTNAME = kc.CONSTNAME "
            "AND tc.TABSCHEMA = kc.TABSCHEMA "
            "AND tc.TABNAME = kc.TABNAME "
            "WHERE tc.TABSCHEMA = :schema_name AND tc.TABNAME = :table_name AND tc.TYPE = 'P' "
            "ORDER BY kc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"constrained_columns": [], "name": None}
        pk_name = self._norm_ident(str(rows[0][0])) if rows[0][0] is not None else None
        return {
            "constrained_columns": [self._norm_ident(str(row[1])) for row in rows],
            "name": pk_name,
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect foreign key constraints from SYSCAT.REFERENCES joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT r.CONSTNAME, fkc.COLNAME, r.REFTABSCHEMA, r.REFTABNAME, pkc.COLNAME, r.DELETERULE, r.UPDATERULE "
            "FROM SYSCAT.REFERENCES AS r "
            "JOIN SYSCAT.KEYCOLUSE AS fkc "
            "ON r.CONSTNAME = fkc.CONSTNAME "
            "AND r.TABSCHEMA = fkc.TABSCHEMA "
            "AND r.TABNAME = fkc.TABNAME "
            "JOIN SYSCAT.KEYCOLUSE AS pkc "
            "ON r.REFKEYNAME = pkc.CONSTNAME "
            "AND r.REFTABSCHEMA = pkc.TABSCHEMA "
            "AND r.REFTABNAME = pkc.TABNAME "
            "AND fkc.COLSEQ = pkc.COLSEQ "
            "WHERE r.TABSCHEMA = :schema_name AND r.TABNAME = :table_name "
            "ORDER BY r.CONSTNAME, fkc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            const_name = self._norm_ident(str(row[0]))
            fk_col = self._norm_ident(str(row[1]))
            ref_schema_raw = str(row[2]).strip()
            ref_table = self._norm_ident(str(row[3]))
            ref_col = self._norm_ident(str(row[4]))
            delete_rule = _resolve_fk_rule(row[5])
            update_rule = _resolve_fk_rule(row[6])
            entry = grouped.get(const_name)
            if entry is None:
                referred_schema: str | None = None
                if ref_schema_raw != schema_name or schema is not None:
                    referred_schema = self._norm_ident(ref_schema_raw)
                options: dict[str, Any] = {}
                if delete_rule is not None:
                    options["ondelete"] = delete_rule
                if update_rule is not None:
                    options["onupdate"] = update_rule
                new_entry: ReflectedForeignKeyConstraint = {
                    "name": const_name,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": ref_table,
                    "referred_columns": [],
                }
                if options:
                    new_entry["options"] = options
                grouped[const_name] = new_entry
                entry = new_entry
            entry["constrained_columns"].append(fk_col)
            entry["referred_columns"].append(ref_col)
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Reflect secondary and unique index definitions from SYSCAT.INDEXES and SYSCAT.INDEXCOLUSE."""
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT i.INDNAME, i.UNIQUERULE, ic.COLNAME, ic.COLORDER "
            "FROM SYSCAT.INDEXES AS i "
            "JOIN SYSCAT.INDEXCOLUSE AS ic "
            "ON i.INDSCHEMA = ic.INDSCHEMA AND i.INDNAME = ic.INDNAME "
            "WHERE i.TABSCHEMA = :schema_name AND i.TABNAME = :table_name AND i.UNIQUERULE != 'P' "
            "ORDER BY i.INDNAME, ic.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedIndex] = {}
        for row in rows:
            ind_name = self._norm_ident(str(row[0]))
            unique_rule = str(row[1]).strip().upper()
            col_name = self._norm_ident(str(row[2]))
            col_order = str(row[3] or "").strip().upper()
            entry = grouped.get(ind_name)
            if entry is None:
                new_index: ReflectedIndex = {
                    "name": ind_name,
                    "column_names": [],
                    "unique": unique_rule == "U",
                }
                grouped[ind_name] = new_index
                entry = new_index
            if col_order == "I":
                include_cols = entry.setdefault("include_columns", [])
                include_cols.append(col_name)
            else:
                entry["column_names"].append(col_name)
                if col_order == "D":
                    sorting = entry.setdefault("column_sorting", {})
                    sorting[col_name] = ("desc",)
        indexes = list(grouped.values())
        if any(idx["unique"] for idx in indexes):
            unique_constraints = self.get_unique_constraints(connection, table_name, schema=schema, **kw)
            unique_by_name: dict[str, tuple[str | None, ...]] = {}
            unique_by_cols: dict[tuple[str | None, ...], str] = {}
            for uq in unique_constraints:
                uq_name = uq["name"]
                if uq_name is None:
                    continue
                uq_cols = tuple(uq["column_names"])
                unique_by_name[uq_name] = uq_cols
                unique_by_cols.setdefault(uq_cols, uq_name)
            for idx in indexes:
                if not idx["unique"]:
                    continue
                idx_name = idx["name"]
                idx_cols = tuple(idx["column_names"])
                if idx_name is not None and unique_by_name.get(idx_name) == idx_cols:
                    idx["duplicates_constraint"] = idx_name
                elif not idx.get("include_columns") and not idx.get("column_sorting") and idx_cols in unique_by_cols:
                    idx["duplicates_constraint"] = unique_by_cols[idx_cols]
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Reflect unique constraints from SYSCAT.TABCONST joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT tc.CONSTNAME, kc.COLNAME "
            "FROM SYSCAT.TABCONST AS tc "
            "JOIN SYSCAT.KEYCOLUSE AS kc "
            "ON tc.CONSTNAME = kc.CONSTNAME "
            "AND tc.TABSCHEMA = kc.TABSCHEMA "
            "AND tc.TABNAME = kc.TABNAME "
            "WHERE tc.TABSCHEMA = :schema_name AND tc.TABNAME = :table_name AND tc.TYPE = 'U' "
            "ORDER BY tc.CONSTNAME, kc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedUniqueConstraint] = {}
        for row in rows:
            const_name = self._norm_ident(str(row[0]))
            col_name = self._norm_ident(str(row[1]))
            entry = grouped.get(const_name)
            if entry is None:
                new_uq: ReflectedUniqueConstraint = {"name": const_name, "column_names": []}
                grouped[const_name] = new_uq
                entry = new_uq
            entry["column_names"].append(col_name)
        return list(grouped.values())

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Reflect table check constraints from SYSCAT.CHECKS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT CONSTNAME, TEXT FROM SYSCAT.CHECKS "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name AND TYPE = 'C' "
            "ORDER BY CONSTNAME"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []
        return [{"name": self._norm_ident(str(row[0])), "sqltext": str(row[1])} for row in rows]

    @reflection.cache
    def get_sequence_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return user sequence names from SYSCAT.SEQUENCES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text(
            "SELECT SEQNAME FROM SYSCAT.SEQUENCES WHERE SEQSCHEMA = :schema_name AND SEQTYPE = 'S' ORDER BY SEQNAME"
        )
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def has_sequence(
        self,
        connection: "Connection",
        sequence_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True if sequence_name exists in SYSCAT.SEQUENCES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_seq = self._denorm_ident(sequence_name)
        stmt = text(
            "SELECT 1 FROM SYSCAT.SEQUENCES "
            "WHERE SEQSCHEMA = :schema_name AND SEQNAME = :sequence_name AND SEQTYPE = 'S' "
            "FETCH FIRST 1 ROWS ONLY"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "sequence_name": norm_seq}) is not None

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_db2_error_code(e)

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...]:
        """Resolve Db2 LUW server version from driver metadata or ENV_GET_INST_INFO()."""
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
                parsed = _parse_db2_version(getattr(candidate, "server_version_info", None))
                if parsed is not None:
                    return parsed

        try:
            raw_version = connection.exec_driver_sql(_DB2_VERSION_QUERY).scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError):
            return _DEFAULT_DB2_VERSION
        parsed_sql = _parse_db2_version(raw_version)
        return parsed_sql if parsed_sql is not None else _DEFAULT_DB2_VERSION

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active Db2 CURRENT SCHEMA normalized for SQLAlchemy."""
        raw_schema = connection.exec_driver_sql("SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1").scalar()
        if raw_schema is None:
            return "db2inst1"
        cleaned = str(raw_schema).strip()
        if not cleaned:
            return "db2inst1"
        normalized = cast("Any", self).normalize_name(cleaned)
        return cast("str", normalized) if normalized else "db2inst1"

    def _resolve_db2_schema(self, connection: "Connection", schema: str | None) -> str:
        if schema is not None:
            denorm = cast("Any", self).denormalize_name(schema)
            return str(denorm).strip()
        default_schema = getattr(self, "default_schema_name", None) or self._get_default_schema_name(connection)
        denorm_default = cast("Any", self).denormalize_name(default_schema)
        return str(denorm_default).strip()

    def _denorm_ident(self, ident: str) -> str:
        denorm = cast("Any", self).denormalize_name(ident)
        return str(denorm).strip()

    def _norm_ident(self, ident: str) -> str:
        norm = cast("Any", self).normalize_name(ident.strip())
        return cast("str", norm)

    def _raise_missing_table(self, schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)


class SyncDB2Dialect(_DB2DialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for IBM Db2 LUW (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncDB2Dialect(_DB2DialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for IBM Db2 LUW (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _is_non_clob_key(type_expression: Any) -> bool:
    if type_expression is None:
        return False
    return bool(
        getattr(type_expression, "primary_key", False)
        or getattr(type_expression, "unique", False)
        or getattr(type_expression, "index", False)
        or getattr(type_expression, "foreign_keys", None)
    )


def _resolve_db2_type(
    ischema_names: dict[str, Any],
    typename: str,
    length: int | None,
    scale: int | None,
    *,
    codepage: Any = None,
) -> Any:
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


def _parse_db2_version(raw: Any) -> tuple[int, ...] | None:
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
    match = _DB2_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _parse_nullable(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().upper() in {"Y", "YES", "TRUE", "1"}


def _resolve_fk_rule(code: Any) -> str | None:
    if code is None:
        return None
    rule = _DB2_FK_RULES.get(str(code).strip().upper())
    if rule == "NO ACTION":
        return None
    return rule


def _extract_db2_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("vendor_code", "sqlcode", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str):
                stripped = raw.strip()
                if stripped.lstrip("+-").isdigit():
                    return int(stripped)
    return None


def _extract_db2_sqlstate(exc_obj: BaseException) -> str | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        raw = getattr(candidate, "sqlstate", None)
        if raw is not None:
            normalized = str(raw).strip().upper()
            if normalized:
                return normalized
    return None
