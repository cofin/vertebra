"""Snowflake SQL identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.compiler import RESERVED_WORDS, DDLCompiler
from sqlalchemy.sql.schema import Column, Identity, PrimaryKeyConstraint, Table

from vertebra.extensions.sqlalchemy.dialects.base import (
    DeclarativeTypeCompiler,
    NamedBindSQLCompiler,
    quote_googlesql_string_literal,
)
from vertebra.extensions.sqlalchemy.dialects.snowflake.types import (
    NUMBER,
    TIMESTAMP_LTZ,
    TIMESTAMP_NTZ,
    TIMESTAMP_TZ,
)

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.schema import ForeignKeyConstraint

__all__ = (
    "SnowflakeCompiler",
    "SnowflakeDDLCompiler",
    "SnowflakeIdentifierPreparer",
    "SnowflakeTypeCompiler",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")

_SNOWFLAKE_RESERVED_WORDS: set[str] = set(
    RESERVED_WORDS
    | {
        "account",
        "cluster",
        "connect",
        "current_database",
        "current_role",
        "current_schema",
        "current_warehouse",
        "flatten",
        "ilike",
        "increment",
        "lateral",
        "minus",
        "organization",
        "pivot",
        "qualify",
        "regexp",
        "rlike",
        "sample",
        "stage",
        "start",
        "tablesample",
        "transient",
        "unpivot",
        "variant",
        "warehouse",
        "window",
    }
)


class SnowflakeIdentifierPreparer(compiler.IdentifierPreparer):
    """Identifier preparer quoting Snowflake identifiers with ANSI double quotes."""

    reserved_words = _SNOWFLAKE_RESERVED_WORDS

    def __init__(self, dialect: "Dialect") -> None:
        """Initialize the preparer with ANSI double-quote delimiters."""
        super().__init__(
            dialect,
            initial_quote='"',
            final_quote='"',
            escape_quote='"',
        )

    def quote_schema(self, schema: str) -> str:
        """Quote a schema or two-part ``database.schema`` identifier segment-by-segment."""
        if getattr(schema, "quote", None) is False:
            return schema
        if "." in schema and getattr(schema, "quote", None) is not True:
            parts = schema.split(".")
            if any(not part for part in parts) or len(parts) > 2:
                msg = f"Invalid Snowflake schema identifier: {schema!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(schema)

    def format_schema(self, name: str) -> str:
        """Format a single schema or ``database.schema`` namespace cleanly."""
        return self.quote_schema(name)

    def format_table(
        self,
        table: Any,
        use_schema: bool = True,
        name: str | None = None,
    ) -> str:
        """Format a two-part ``schema.table`` or three-part ``database.schema.table`` identifier."""
        raw_name = str(table.name) if name is None else name
        effective_schema = self.schema_for_object(table) if use_schema and not self.omit_schema else None
        if effective_schema:
            schema_sql = self.quote_schema(effective_schema)
            schema_parts = effective_schema.split(".") if "." in effective_schema else [effective_schema]
            if "." in raw_name and getattr(raw_name, "quote", None) is not True:
                table_parts = raw_name.split(".")
                if any(not part for part in table_parts) or len(schema_parts) + len(table_parts) > 3:
                    msg = f"Invalid Snowflake table identifier: {effective_schema}.{raw_name}"
                    raise exc.CompileError(msg)
                table_sql = ".".join(self.quote(part) for part in table_parts)
            else:
                table_sql = self.quote(raw_name)
            return f"{schema_sql}.{table_sql}"
        if "." in raw_name and getattr(raw_name, "quote", None) is not True:
            parts = raw_name.split(".")
            if any(not part for part in parts) or len(parts) > 3:
                msg = f"Invalid Snowflake table identifier: {raw_name!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(raw_name)

    def _escape_identifier(self, value: str) -> str:
        """Escape embedded double quotes and reject ASCII control characters."""
        if _CONTROL_CHARACTERS_RE.search(value):
            msg = "Identifier cannot contain control characters"
            raise exc.CompileError(msg)
        escaped = value.replace('"', '""')
        if self._double_percents:
            escaped = escaped.replace("%", "%%")
        return escaped


class SnowflakeTypeCompiler(DeclarativeTypeCompiler):
    """Type compiler mapping SQLAlchemy generic and Snowflake types to Snowflake SQL."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "BOOLEAN": "BOOLEAN",
        "SMALLINT": "SMALLINT",
        "INTEGER": "INTEGER",
        "BIGINT": "BIGINT",
        "REAL": "FLOAT",
        "DOUBLE": "DOUBLE",
        "DOUBLE_PRECISION": "DOUBLE",
        "TEXT": "VARCHAR",
        "CLOB": "VARCHAR",
        "NCLOB": "VARCHAR",
        "unicode_text": "VARCHAR",
        "enum": "VARCHAR",
        "UUID": "VARCHAR",
        "BLOB": "BINARY",
        "large_binary": "BINARY",
        "DATE": "DATE",
        "TIME": "TIME",
        "VARIANT": "VARIANT",
        "OBJECT": "OBJECT",
        "ARRAY": "ARRAY",
        "JSON": "VARIANT",
    }
    _LENGTH_TYPES: ClassVar[Mapping[str, tuple[str, str]]] = {
        "STRING": ("VARCHAR", "VARCHAR"),
        "CHAR": ("CHAR", "CHAR"),
        "NCHAR": ("CHAR", "CHAR"),
        "BINARY": ("BINARY", "BINARY"),
        "VARBINARY": ("BINARY", "BINARY"),
    }
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {
        "boolean": "BOOLEAN",
        "small_integer": "SMALLINT",
        "integer": "INTEGER",
        "big_integer": "BIGINT",
        "float": "FLOAT",
        "real": "REAL",
        "double": "DOUBLE",
        "numeric": "NUMERIC",
        "DECIMAL": "NUMERIC",
        "string": "STRING",
        "VARCHAR": "STRING",
        "NVARCHAR": "STRING",
        "unicode": "STRING",
        "text": "TEXT",
        "uuid": "UUID",
        "date": "DATE",
        "time": "TIME",
        "datetime": "DATETIME",
    }

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT or DOUBLE when precision exceeds 24 bits."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return "DOUBLE" if precision is not None and precision > 24 else "FLOAT"

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile NUMERIC and DECIMAL to Snowflake NUMBER with optional precision and scale."""
        _ = kw
        precision = getattr(type_, "precision", None)
        scale = getattr(type_, "scale", None)
        if precision is not None and scale is not None:
            return f"NUMBER({precision}, {scale})"
        if precision is not None:
            return f"NUMBER({precision})"
        return "NUMBER"

    def visit_NUMBER(self, type_: NUMBER, **kw: Any) -> str:
        """Compile Snowflake NUMBER with optional precision and scale."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile timezone-aware DateTime as TIMESTAMP_TZ and naive DateTime as TIMESTAMP_NTZ."""
        _ = kw
        return "TIMESTAMP_TZ" if getattr(type_, "timezone", False) else "TIMESTAMP_NTZ"

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Compile timezone-aware TIMESTAMP as TIMESTAMP_TZ and naive TIMESTAMP as TIMESTAMP_NTZ."""
        _ = kw
        return "TIMESTAMP_TZ" if getattr(type_, "timezone", False) else "TIMESTAMP_NTZ"

    def visit_TIMESTAMP_NTZ(self, type_: TIMESTAMP_NTZ, **kw: Any) -> str:
        """Compile Snowflake TIMESTAMP_NTZ with optional fractional seconds precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return f"TIMESTAMP_NTZ({precision})" if precision is not None else "TIMESTAMP_NTZ"

    def visit_TIMESTAMP_LTZ(self, type_: TIMESTAMP_LTZ, **kw: Any) -> str:
        """Compile Snowflake TIMESTAMP_LTZ with optional fractional seconds precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return f"TIMESTAMP_LTZ({precision})" if precision is not None else "TIMESTAMP_LTZ"

    def visit_TIMESTAMP_TZ(self, type_: TIMESTAMP_TZ, **kw: Any) -> str:
        """Compile Snowflake TIMESTAMP_TZ with optional fractional seconds precision."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return f"TIMESTAMP_TZ({precision})" if precision is not None else "TIMESTAMP_TZ"


class SnowflakeCompiler(NamedBindSQLCompiler):
    """SQL statement compiler for Snowflake SQL with :name named binds."""

    _bind_template = ":%(name)s"
    _offset_only_limit = "NULL"

    def visit_ilike_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile case-insensitive LIKE via Snowflake ILIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} ILIKE {self.process(binary.right, **kw)}"

    def visit_not_ilike_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile negated case-insensitive LIKE via Snowflake NOT ILIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} NOT ILIKE {self.process(binary.right, **kw)}"

    def visit_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile regex matching via Snowflake RLIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} RLIKE {self.process(binary.right, **kw)}"

    def visit_not_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile negated regex matching via Snowflake NOT RLIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} NOT RLIKE {self.process(binary.right, **kw)}"

    def visit_mod_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile modulo expressions with the % operator."""
        _ = operator
        return f"{self.process(binary.left, **kw)} % {self.process(binary.right, **kw)}"

    def visit_json_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile Snowflake VARIANT/JSON subscripting via GET_PATH."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile Snowflake nested VARIANT/JSON path subscripting via GET_PATH."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def _compile_json_subscript(
        self,
        binary: elements.BinaryExpression[Any],
        *,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile single-key or nested JSON subscripting via Snowflake ``GET_PATH``."""
        if not _cast_applied and binary.type._type_affinity not in (
            sqltypes.JSON,
            sqltypes.String,
            sqltypes.Unicode,
            sqltypes.NullType,
        ):
            target_type = self.dialect.type_compiler_instance.process(binary.type, **kw)
            inner_sql = self._compile_json_subscript(binary, _cast_applied=True, **kw)
            return f"CAST({inner_sql} AS {target_type})"

        left_sql = self.process(binary.left, **kw)
        path_sql = self.process(binary.right, **kw)
        return f"GET_PATH({left_sql}, {path_sql})"


class SnowflakeDDLCompiler(DDLCompiler):
    """DDL compiler emitting Snowflake tables, IDENTITY/AUTOINCREMENT columns, clustering, and comments."""

    def get_column_specification(self, column: Column[Any], **kwargs: Any) -> str:
        """Compile a Snowflake column specification with NOT NULL, IDENTITY, DEFAULT, and COMMENT."""
        _ = kwargs
        type_sql = self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        colspec = f"{self.preparer.format_column(column)} {type_sql}"

        if not column.nullable:
            colspec += " NOT NULL"

        if column.computed is not None:
            colspec += " " + self.process(column.computed)

        identity = column.identity
        is_explicit_autoincrement = (
            identity is None
            and column.autoincrement is True
            and column.default is None
            and column.server_default is None
        )
        if identity is not None:
            colspec += " " + self.process(identity)
        elif is_explicit_autoincrement:
            colspec += " AUTOINCREMENT"

        default = self.get_column_default_string(column)
        if default is not None:
            colspec += " DEFAULT " + default

        if column.comment is not None:
            colspec += f" COMMENT {quote_googlesql_string_literal(column.comment)}"

        return colspec

    def visit_identity_column(self, identity: Identity, **kw: Any) -> str:
        """Compile Identity constructs using Snowflake ``IDENTITY(start, increment)`` syntax."""
        _ = kw
        if identity.start is not None or identity.increment is not None:
            start = identity.start if identity.start is not None else 1
            increment = identity.increment if identity.increment is not None else 1
            return f"IDENTITY({start}, {increment})"
        return "IDENTITY"

    def visit_primary_key_constraint(self, constraint: PrimaryKeyConstraint, **kw: Any) -> str:
        """Emit primary key table constraints for Snowflake tables."""
        _ = kw
        if len(constraint) == 0:
            return cast("str", None)
        cols = ", ".join(self.preparer.quote(col.name) for col in constraint.columns)
        preamble = self.define_constraint_preamble(constraint)
        return f"{preamble}PRIMARY KEY ({cols})"

    def visit_foreign_key_constraint(self, constraint: "ForeignKeyConstraint", **kw: Any) -> str:
        """Emit foreign key table constraints for Snowflake tables."""
        _ = kw
        if len(constraint.elements) == 0:
            return cast("str", None)
        preamble = self.define_constraint_preamble(constraint)
        local_cols = ", ".join(self.preparer.quote(el.parent.name) for el in constraint.elements)
        remote_table = self.preparer.format_table(constraint.elements[0].column.table)
        remote_cols = ", ".join(self.preparer.quote(el.column.name) for el in constraint.elements)
        return f"{preamble}FOREIGN KEY ({local_cols}) REFERENCES {remote_table} ({remote_cols})"

    def post_create_table(self, table: Table) -> str:
        """Render Snowflake ``CLUSTER BY``, ``DATA_RETENTION_TIME_IN_DAYS``, and ``COMMENT`` clauses."""
        sf_opts: Mapping[str, Any] = table.dialect_options.get("snowflake", {})
        clauses: list[str] = []

        cluster_by = sf_opts.get("cluster_by")
        if cluster_by is not None:
            cols_sql = self._quote_column_list(table, "snowflake_cluster_by", cluster_by)
            if cols_sql:
                clauses.append(f"CLUSTER BY ({cols_sql})")

        retention = sf_opts.get("data_retention_time_in_days")
        if retention is not None:
            if isinstance(retention, bool) or not isinstance(retention, int) or retention < 0:
                msg = f"snowflake_data_retention_time_in_days must be a non-negative integer, got {retention!r}"
                raise exc.CompileError(msg)
            clauses.append(f"DATA_RETENTION_TIME_IN_DAYS = {retention}")

        comment = sf_opts.get("comment")
        if comment is None:
            comment = table.comment
        if comment is not None:
            clauses.append(f"COMMENT = {quote_googlesql_string_literal(str(comment))}")

        if not clauses:
            return ""
        return " " + " ".join(clauses)

    def visit_set_table_comment(self, create: Any, **kw: Any) -> str:
        """Emit ``COMMENT ON TABLE ... IS '...'`` for Snowflake table comments."""
        _ = kw
        table_name = self.preparer.format_table(create.element)
        return f"COMMENT ON TABLE {table_name} IS {quote_googlesql_string_literal(create.element.comment)}"

    def visit_drop_table_comment(self, drop: Any, **kw: Any) -> str:
        """Emit ``COMMENT ON TABLE ... IS ''`` when dropping Snowflake table comments."""
        _ = kw
        table_name = self.preparer.format_table(drop.element)
        return f"COMMENT ON TABLE {table_name} IS ''"

    def _quote_column_list(self, table: Table, option_name: str, raw_columns: Any) -> str:
        if isinstance(raw_columns, (str, bytes)) or not isinstance(raw_columns, Sequence):
            msg = f"{option_name} must be a sequence of column names"
            raise TypeError(msg)
        quoted: list[str] = []
        for col_name in raw_columns:
            if col_name not in table.c:
                raise exc.NoSuchColumnError(col_name)
            quoted.append(self.preparer.quote(str(col_name)))
        return ", ".join(quoted)
