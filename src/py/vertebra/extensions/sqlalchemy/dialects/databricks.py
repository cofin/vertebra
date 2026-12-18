"""Databricks SQL preparer, type/SQL/DDL compilers, reflection, and dialects for SQLAlchemy 2.1."""

import re
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql import elements, sqltypes
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)
from sqlalchemy.sql.schema import Column, Identity, PrimaryKeyConstraint, Table
from sqlalchemy.types import TypeEngine, UserDefinedType

from vertebra.extensions.sqlalchemy.dialects._base import (
    _AsyncDialectMixin,
    _SyncDialectMixin,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        Dialect,
        ExecutionContext,
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedTableComment,
        ReflectedUniqueConstraint,
    )
    from sqlalchemy.engine.url import URL
    from sqlalchemy.sql.dml import Insert
    from sqlalchemy.sql.elements import ClauseElement
    from sqlalchemy.sql.functions import FunctionElement
    from sqlalchemy.sql.schema import ForeignKeyConstraint, SchemaItem, UniqueConstraint
    from sqlalchemy.sql.selectable import Select
    from sqlalchemy.sql.type_api import _BindProcessorType, _LiteralProcessorType

__all__ = (
    "MAP",
    "STRUCT",
    "TIMESTAMP_NTZ",
    "TINYINT",
    "VARIANT",
    "AsyncDatabricksDialect",
    "DatabricksCompiler",
    "DatabricksDDLCompiler",
    "DatabricksExecutionContext",
    "DatabricksIdentifierPreparer",
    "DatabricksTypeCompiler",
    "SyncDatabricksDialect",
)

_CONTROL_CHARACTERS_RE = re.compile(r"[\x00-\x1f\x7f]")
_VALID_DATABRICKS_BIND_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_BIND_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
_SIMPLE_JSON_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_VALID_DATABRICKS_USING_RE = re.compile(r"^[A-Za-z0-9_.]+$")

_DATABRICKS_RESERVED_WORDS: set[str] = set(
    RESERVED_WORDS
    | {
        "anti",
        "array",
        "bucket",
        "catalog",
        "cluster",
        "comment",
        "current_catalog",
        "current_schema",
        "delta",
        "distribute",
        "lateral",
        "location",
        "macro",
        "map",
        "parquet",
        "pivot",
        "qualify",
        "rlike",
        "semi",
        "sort",
        "struct",
        "tablesample",
        "tblproperties",
        "unpivot",
        "using",
        "variant",
        "window",
    }
)


class TINYINT(sqltypes.Integer):
    """Databricks SQL 1-byte signed integer column type."""

    __visit_name__ = "TINYINT"
    cache_ok: bool | None = True


class TIMESTAMP_NTZ(sqltypes.DateTime):
    """Databricks SQL timestamp without time zone column type."""

    __visit_name__ = "TIMESTAMP_NTZ"
    cache_ok: bool | None = True


class VARIANT(UserDefinedType[Any]):
    """Databricks SQL semi-structured VARIANT column type."""

    __visit_name__ = "VARIANT"
    cache_ok: bool | None = True


class MAP(UserDefinedType[dict[Any, Any]]):
    """Databricks SQL MAP<key_type, value_type> column type."""

    __visit_name__ = "MAP"
    cache_ok: bool | None = True

    def __init__(self, key_type: Any, value_type: Any) -> None:
        """Initialize MAP with SQLAlchemy key and value types."""
        self.key_type = sqltypes.to_instance(key_type)
        self.value_type = sqltypes.to_instance(value_type)

    @property
    def python_type(self) -> type[dict[Any, Any]]:
        """Return dict as the Python representation for MAP."""
        return dict


class STRUCT(UserDefinedType[dict[str, Any]]):
    """Databricks SQL STRUCT<field_name: field_type, ...> column type."""

    __visit_name__ = "STRUCT"
    cache_ok: bool | None = True

    def __init__(self, fields: Sequence[tuple[str, Any]] = ()) -> None:
        """Initialize STRUCT with ordered ``(name, type)`` field pairs."""
        self.fields = tuple((str(name), sqltypes.to_instance(field_type)) for name, field_type in fields)

    @property
    def python_type(self) -> type[dict[str, Any]]:
        """Return dict as the Python representation for STRUCT."""
        return dict


class DatabricksIdentifierPreparer(IdentifierPreparer):
    """Identifier preparer quoting Databricks and Unity Catalog identifiers with backticks."""

    reserved_words = _DATABRICKS_RESERVED_WORDS

    def __init__(self, dialect: "Dialect") -> None:
        """Initialize the preparer with backtick delimiters and doubled-backtick escaping."""
        super().__init__(
            dialect,
            initial_quote="`",
            final_quote="`",
            escape_quote="`",
        )

    def quote_schema(self, schema: str) -> str:
        """Quote a schema or two-part Unity Catalog catalog.schema identifier segment-by-segment."""
        if getattr(schema, "quote", None) is False:
            return schema
        if "." in schema and getattr(schema, "quote", None) is not True:
            parts = schema.split(".")
            if any(not part for part in parts) or len(parts) > 2:
                msg = f"Invalid Databricks schema identifier: {schema!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(schema)

    def format_schema(self, name: str) -> str:
        """Format a single schema or Unity Catalog catalog.schema namespace cleanly."""
        return self.quote_schema(name)

    def format_table(
        self,
        table: Any,
        use_schema: bool = True,
        name: str | None = None,
    ) -> str:
        """Format a two-part schema.table or three-part Unity Catalog catalog.schema.table identifier."""
        raw_name = str(table.name) if name is None else name
        effective_schema = self.schema_for_object(table) if use_schema and not self.omit_schema else None
        if effective_schema:
            schema_sql = self.quote_schema(effective_schema)
            schema_parts = effective_schema.split(".") if "." in effective_schema else [effective_schema]
            if "." in raw_name and getattr(raw_name, "quote", None) is not True:
                table_parts = raw_name.split(".")
                if any(not part for part in table_parts) or len(schema_parts) + len(table_parts) > 3:
                    msg = f"Invalid Databricks table identifier: {effective_schema}.{raw_name}"
                    raise exc.CompileError(msg)
                table_sql = ".".join(self.quote(part) for part in table_parts)
            else:
                table_sql = self.quote(raw_name)
            return f"{schema_sql}.{table_sql}"
        if "." in raw_name and getattr(raw_name, "quote", None) is not True:
            parts = raw_name.split(".")
            if any(not part for part in parts) or len(parts) > 3:
                msg = f"Invalid Databricks table identifier: {raw_name!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(raw_name)

    def _requires_quotes(self, value: str) -> bool:
        """Always backtick-quote Databricks identifiers unless explicitly opted out."""
        _ = value
        return True

    def _escape_identifier(self, value: str) -> str:
        """Escape embedded backticks by doubling them per Spark and Databricks SQL rules."""
        if _CONTROL_CHARACTERS_RE.search(value):
            msg = "Identifier cannot contain control characters"
            raise exc.CompileError(msg)
        escaped = value.replace("`", "``")
        if self._double_percents:
            escaped = escaped.replace("%", "%%")
        return escaped

    def _unescape_identifier(self, value: str) -> str:
        """Reverse doubled-backtick escaping on a Databricks identifier."""
        return value.replace("``", "`")


class DatabricksTypeCompiler(GenericTypeCompiler):
    """Type compiler mapping SQLAlchemy generic and Databricks types to Databricks SQL."""

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile BOOLEAN."""
        _ = (type_, kw)
        return "BOOLEAN"

    def visit_boolean(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Compile Boolean to BOOLEAN."""
        return self.visit_BOOLEAN(type_, **kw)

    def visit_TINYINT(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile TINYINT."""
        _ = (type_, kw)
        return "TINYINT"

    def visit_SMALLINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SMALLINT."""
        _ = (type_, kw)
        return "SMALLINT"

    def visit_small_integer(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Compile SmallInteger to SMALLINT."""
        return self.visit_SMALLINT(type_, **kw)

    def visit_INTEGER(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile INTEGER as Databricks INT."""
        _ = (type_, kw)
        return "INT"

    def visit_integer(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Compile Integer as Databricks INT."""
        return self.visit_INTEGER(type_, **kw)

    def visit_BIGINT(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BIGINT."""
        _ = (type_, kw)
        return "BIGINT"

    def visit_big_integer(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Compile BigInteger to BIGINT."""
        return self.visit_BIGINT(type_, **kw)

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT or DOUBLE when precision exceeds 24 bits."""
        _ = kw
        precision = getattr(type_, "precision", None)
        if precision is not None and precision > 24:
            return "DOUBLE"
        return "FLOAT"

    def visit_float(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile Float using FLOAT/DOUBLE precision rules."""
        return self.visit_FLOAT(type_, **kw)

    def visit_REAL(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile REAL as Databricks FLOAT."""
        _ = (type_, kw)
        return "FLOAT"

    def visit_real(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Compile Real as Databricks FLOAT."""
        return self.visit_REAL(type_, **kw)

    def visit_DOUBLE(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile DOUBLE."""
        _ = (type_, kw)
        return "DOUBLE"

    def visit_double(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Compile Double to DOUBLE."""
        return self.visit_DOUBLE(type_, **kw)

    def visit_DOUBLE_PRECISION(self, type_: sqltypes.DOUBLE_PRECISION[Any], **kw: Any) -> str:
        """Compile DOUBLE_PRECISION as Databricks DOUBLE."""
        _ = (type_, kw)
        return "DOUBLE"

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile NUMERIC and DECIMAL with optional precision and scale."""
        _ = kw
        precision = getattr(type_, "precision", None)
        scale = getattr(type_, "scale", None)
        if precision is not None and scale is not None:
            return f"DECIMAL({precision}, {scale})"
        if precision is not None:
            return f"DECIMAL({precision})"
        return "DECIMAL"

    def visit_numeric(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Compile Numeric to DECIMAL."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_DECIMAL(self, type_: sqltypes.DECIMAL[Any], **kw: Any) -> str:
        """Compile DECIMAL."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile unbounded String as STRING and bounded VARCHAR(N) when length is requested."""
        _ = kw
        if type_.length is not None:
            return f"VARCHAR({type_.length})"
        return "STRING"

    def visit_string(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile String to STRING or VARCHAR(N)."""
        return self.visit_STRING(type_, **kw)

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Compile VARCHAR(N) or STRING when unbounded."""
        return self.visit_STRING(type_, **kw)

    def visit_NVARCHAR(self, type_: sqltypes.NVARCHAR, **kw: Any) -> str:
        """Compile NVARCHAR(N) or STRING when unbounded."""
        return self.visit_STRING(type_, **kw)

    def visit_unicode(self, type_: sqltypes.Unicode, **kw: Any) -> str:
        """Compile Unicode to STRING or VARCHAR(N)."""
        return self.visit_STRING(type_, **kw)

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Compile CHAR(N) or STRING when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"CHAR({type_.length})"
        return "STRING"

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Compile NCHAR(N) or STRING when unbounded."""
        _ = kw
        if type_.length is not None:
            return f"CHAR({type_.length})"
        return "STRING"

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile TEXT as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_text(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Compile Text as Databricks STRING."""
        return self.visit_TEXT(type_, **kw)

    def visit_CLOB(self, type_: sqltypes.CLOB, **kw: Any) -> str:
        """Compile CLOB as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_NCLOB(self, type_: Any, **kw: Any) -> str:
        """Compile NCLOB as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_unicode_text(self, type_: sqltypes.UnicodeText, **kw: Any) -> str:
        """Compile UnicodeText as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_enum(self, type_: sqltypes.Enum, **kw: Any) -> str:
        """Compile Enum as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile UUID as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_uuid(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Compile Uuid as Databricks STRING."""
        return self.visit_UUID(type_, **kw)

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Compile BINARY without length parameters per Databricks SQL rules."""
        _ = (type_, kw)
        return "BINARY"

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        """Compile VARBINARY as Databricks BINARY."""
        _ = (type_, kw)
        return "BINARY"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile BLOB as Databricks BINARY."""
        _ = (type_, kw)
        return "BINARY"

    def visit_large_binary(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Compile LargeBinary as Databricks BINARY."""
        _ = (type_, kw)
        return "BINARY"

    def visit_DATE(self, type_: sqltypes.Date, **kw: Any) -> str:
        """Compile DATE."""
        _ = (type_, kw)
        return "DATE"

    def visit_date(self, type_: sqltypes.Date, **kw: Any) -> str:
        """Compile Date to DATE."""
        return self.visit_DATE(type_, **kw)

    def visit_TIME(self, type_: sqltypes.Time, **kw: Any) -> str:
        """Compile TIME as Databricks STRING."""
        _ = (type_, kw)
        return "STRING"

    def visit_time(self, type_: sqltypes.Time, **kw: Any) -> str:
        """Compile Time as Databricks STRING."""
        return self.visit_TIME(type_, **kw)

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DATETIME as Databricks TIMESTAMP."""
        _ = (type_, kw)
        return "TIMESTAMP"

    def visit_datetime(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile DateTime as Databricks TIMESTAMP."""
        return self.visit_DATETIME(type_, **kw)

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Compile TIMESTAMP."""
        _ = (type_, kw)
        return "TIMESTAMP"

    def visit_TIMESTAMP_NTZ(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Compile TIMESTAMP_NTZ."""
        _ = (type_, kw)
        return "TIMESTAMP_NTZ"

    def visit_VARIANT(self, type_: Any, **kw: Any) -> str:
        """Compile VARIANT."""
        _ = (type_, kw)
        return "VARIANT"

    def visit_JSON(self, type_: sqltypes.JSON[Any], **kw: Any) -> str:
        """Compile JSON as STRING for broad Databricks Runtime compatibility."""
        _ = (type_, kw)
        return "STRING"

    def visit_ARRAY(self, type_: sqltypes.ARRAY[Any], **kw: Any) -> str:
        """Compile ARRAY<element_type>, wrapping multi-dimensional arrays recursively."""
        inner = self.process(type_.item_type, **kw)
        dims = getattr(type_, "dimensions", None) or 1
        result = f"ARRAY<{inner}>"
        for _ in range(max(0, dims - 1)):
            result = f"ARRAY<{result}>"
        return result

    def visit_MAP(self, type_: MAP, **kw: Any) -> str:
        """Compile MAP<key_type, value_type>."""
        return f"MAP<{self.process(type_.key_type, **kw)}, {self.process(type_.value_type, **kw)}>"

    def visit_STRUCT(self, type_: STRUCT, **kw: Any) -> str:
        """Compile STRUCT<field_name: field_type, ...>."""
        rendered: list[str] = []
        for field_name, field_type in getattr(type_, "fields", ()):
            quoted_name = self.dialect.identifier_preparer.quote(str(field_name))
            rendered.append(f"{quoted_name}: {self.process(field_type, **kw)}")
        return f"STRUCT<{', '.join(rendered)}>"

    visit_struct = visit_STRUCT


class DatabricksCompiler(SQLCompiler):
    """SQL statement compiler for Databricks SQL with :name named binds."""

    def __init__(self, dialect: "Dialect", statement: Any, *args: Any, **kwargs: Any) -> None:
        """Initialize the Databricks SQL compiler with :name bind templates."""
        super().__init__(dialect, statement, *args, **kwargs)
        self.compilation_bindtemplate = ":%(name)s"
        self.bindtemplate = ":%(name)s"

    def process(self, obj: Any, **kwargs: Any) -> str:
        """Ensure :%(name)s bind templates remain active during recursive compilation."""
        self.compilation_bindtemplate = ":%(name)s"
        self.bindtemplate = ":%(name)s"
        return super().process(obj, **kwargs)

    def bindparam_string(
        self,
        name: str,
        post_compile: bool = False,
        expanding: bool = False,
        escaped_from: str | None = None,
        bindparam_type: Any = None,
        accumulate_bind_names: Any = None,
        visited_bindparam: Any = None,
        **kw: Any,
    ) -> str:
        """Normalize bind parameter names to valid Databricks identifiers and render :name."""
        if not escaped_from and not _VALID_DATABRICKS_BIND_RE.match(name):
            normalized = _ILLEGAL_BIND_CHARS_RE.sub("_", name)
            if not normalized or normalized[0].isdigit():
                normalized = f"_{normalized}"
            escaped_from = name
            name = normalized
        return super().bindparam_string(
            name,
            post_compile=post_compile,
            expanding=expanding,
            escaped_from=escaped_from,
            bindparam_type=bindparam_type,
            accumulate_bind_names=accumulate_bind_names,
            visited_bindparam=visited_bindparam,
            **kw,
        )

    def visit_insert(
        self,
        insert_stmt: "Insert",
        visited_bindparam: Any = None,
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile INSERT statements without RETURNING or lastrowid inline assumptions."""
        self.inline = False
        super_visit: Callable[..., str] = super().visit_insert
        return super_visit(insert_stmt, visited_bindparam=visited_bindparam, visiting_cte=visiting_cte, **kw)

    def limit_clause(self, select: "Select[Any]", **kw: Any) -> str:
        """Compile LIMIT <n> and OFFSET <m>, emitting LIMIT ALL when OFFSET appears alone."""
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            if select._limit_clause is None:
                text += "\n LIMIT ALL"
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def visit_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile regex matching via Databricks RLIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} RLIKE {self.process(binary.right, **kw)}"

    def visit_not_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile negated regex matching via Databricks NOT RLIKE."""
        _ = operator
        return f"{self.process(binary.left, **kw)} NOT RLIKE {self.process(binary.right, **kw)}"

    def visit_now_func(self, fn: "FunctionElement[Any]", **kw: Any) -> str:
        """Compile func.now() as CURRENT_TIMESTAMP()."""
        _ = (fn, kw)
        return "CURRENT_TIMESTAMP()"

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
        """Compile Databricks JSON key/index subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile Databricks JSON nested path subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def _process_parameters_for_postcompile(
        self,
        parameters: Any,
        _populate_self: bool = False,
    ) -> Any:
        """Ensure postcompile expansion retains :%(name)s bind placeholders."""
        self.compilation_bindtemplate = ":%(name)s"
        self.bindtemplate = ":%(name)s"
        return super()._process_parameters_for_postcompile(parameters, _populate_self=_populate_self)

    def _compile_json_subscript(
        self,
        binary: elements.BinaryExpression[Any],
        *,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile single-key or nested JSON subscripting via get_json_object."""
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
        return f"get_json_object({left_sql}, {path_sql})"


class DatabricksDDLCompiler(DDLCompiler):
    """DDL compiler emitting Delta Lake tables, identity columns, clustering, and NOT ENFORCED constraints."""

    def get_column_specification(self, column: Column[Any], **kwargs: Any) -> str:
        """Compile a Databricks column specification with NOT NULL, identity, default, and COMMENT."""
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
            colspec += " GENERATED BY DEFAULT AS IDENTITY"

        default = self.get_column_default_string(column)
        if default is not None:
            colspec += " DEFAULT " + default

        if column.comment is not None:
            colspec += f" COMMENT {_quote_databricks_string_literal(column.comment)}"

        return colspec

    def visit_identity_column(self, identity: Identity, **kw: Any) -> str:
        """Compile Identity constructs using Databricks GENERATED ALWAYS/BY DEFAULT AS IDENTITY."""
        _ = kw
        mode = "ALWAYS" if identity.always else "BY DEFAULT"
        text = f"GENERATED {mode} AS IDENTITY"
        options: list[str] = []
        if identity.start is not None:
            options.append(f"START WITH {identity.start}")
        if identity.increment is not None:
            options.append(f"INCREMENT BY {identity.increment}")
        if options:
            text += f" ({' '.join(options)})"
        return text

    def visit_primary_key_constraint(self, constraint: PrimaryKeyConstraint, **kw: Any) -> str:
        """Emit informational NOT ENFORCED primary key constraints for Unity Catalog tables."""
        _ = kw
        if len(constraint) == 0:
            return cast("str", None)
        cols = ", ".join(self.preparer.quote(col.name) for col in constraint.columns)
        preamble = self.define_constraint_preamble(constraint)
        return f"{preamble}PRIMARY KEY ({cols}) NOT ENFORCED"

    def visit_foreign_key_constraint(self, constraint: "ForeignKeyConstraint", **kw: Any) -> str:
        """Emit informational NOT ENFORCED foreign key constraints for Unity Catalog tables."""
        _ = kw
        if len(constraint.elements) == 0:
            return cast("str", None)
        preamble = self.define_constraint_preamble(constraint)
        local_cols = ", ".join(self.preparer.quote(el.parent.name) for el in constraint.elements)
        remote_table = self.preparer.format_table(constraint.elements[0].column.table)
        remote_cols = ", ".join(self.preparer.quote(el.column.name) for el in constraint.elements)
        return f"{preamble}FOREIGN KEY ({local_cols}) REFERENCES {remote_table} ({remote_cols}) NOT ENFORCED"

    def visit_unique_constraint(self, constraint: "UniqueConstraint", **kw: Any) -> str:
        """Omit UNIQUE constraints because Databricks SQL does not support UNIQUE table constraints."""
        _ = (constraint, kw)
        return cast("str", None)

    def post_create_table(self, table: Table) -> str:
        """Render USING DELTA, PARTITIONED BY, CLUSTER BY, LOCATION, COMMENT, and TBLPROPERTIES."""
        dbx_opts: Mapping[str, Any] = table.dialect_options.get("databricks", {})
        raw_using = dbx_opts.get("using")
        using_format = "DELTA" if raw_using is None else str(raw_using).strip().upper()
        if not using_format or not _VALID_DATABRICKS_USING_RE.match(using_format):
            msg = f"Invalid Databricks USING format: {raw_using!r}"
            raise exc.CompileError(msg)

        clauses: list[str] = [f"USING {using_format}"]

        partitioned_by = dbx_opts.get("partitioned_by")
        if partitioned_by is not None:
            cols_sql = self._quote_column_list(table, "databricks_partitioned_by", partitioned_by)
            if cols_sql:
                clauses.append(f"PARTITIONED BY ({cols_sql})")

        cluster_by = dbx_opts.get("cluster_by")
        if cluster_by is not None:
            if isinstance(cluster_by, str) and cluster_by.strip().upper() == "AUTO":
                clauses.append("CLUSTER BY AUTO")
            else:
                cols_sql = self._quote_column_list(table, "databricks_cluster_by", cluster_by)
                if cols_sql:
                    clauses.append(f"CLUSTER BY ({cols_sql})")

        location = dbx_opts.get("location")
        if location is not None:
            clauses.append(f"LOCATION {_quote_databricks_string_literal(str(location))}")

        comment = dbx_opts.get("comment")
        if comment is None:
            comment = table.comment
        if comment is not None:
            clauses.append(f"COMMENT {_quote_databricks_string_literal(str(comment))}")

        tblproperties = dbx_opts.get("tblproperties")
        if tblproperties is not None:
            if not isinstance(tblproperties, Mapping):
                msg = "databricks_tblproperties must be a mapping of string keys to property values"
                raise TypeError(msg)
            if tblproperties:
                rendered_props: list[str] = []
                for key, val in tblproperties.items():
                    rendered_val = ("true" if val else "false") if isinstance(val, bool) else str(val)
                    rendered_props.append(
                        f"{_quote_databricks_string_literal(str(key))} = {_quote_databricks_string_literal(rendered_val)}"
                    )
                clauses.append(f"TBLPROPERTIES ({', '.join(rendered_props)})")

        return " " + "\n".join(clauses)

    def visit_set_table_comment(self, create: Any, **kw: Any) -> str:
        """Emit COMMENT ON TABLE ... IS '...' for Databricks table comments."""
        _ = kw
        table_name = self.preparer.format_table(create.element)
        return f"COMMENT ON TABLE {table_name} IS {_quote_databricks_string_literal(create.element.comment)}"

    def visit_drop_table_comment(self, drop: Any, **kw: Any) -> str:
        """Emit COMMENT ON TABLE ... IS NULL when dropping Databricks table comments."""
        _ = kw
        table_name = self.preparer.format_table(drop.element)
        return f"COMMENT ON TABLE {table_name} IS NULL"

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


class DatabricksExecutionContext(DefaultExecutionContext):
    """Execution context supporting Databricks REST v2.0 and Thrift execution modes."""

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor and apply configured dialect arraysize when present."""
        cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            cursor.arraysize = arraysize
        return cursor

    def get_insert_default(self, column: Column[Any]) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without sequence assumptions."""
        super_default: Callable[[Column[Any]], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup cleanly for both REST v2.0 and Thrift transports."""
        super_pre_exec: Callable[[], None] = super().pre_exec
        super_pre_exec()

    def post_exec(self) -> None:
        """Preserve DML rowcount and delegate post-execution hooks."""
        if self.isinsert or self.isupdate or self.isdelete:
            self._rowcount = self.cursor.rowcount
        super_post_exec: Callable[[], None] = super().post_exec
        super_post_exec()

    def get_lastrowid(self) -> int:
        """Return cursor.lastrowid if present, otherwise 0 because Databricks omits lastrowid."""
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            return int(cursor_lastrowid)
        return 0


_DATABRICKS_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")
_DATABRICKS_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({502, 503, 504})
_DATABRICKS_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({400, 401, 403, 404})
_DATABRICKS_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57014"})
_DATABRICKS_DISCONNECT_PHRASES: Final[tuple[str, ...]] = (
    "http 502",
    "http 503",
    "http 504",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "http transport error",
    "thrift transport closed",
    "transport closed",
    "transport is closed",
    "ttransportexception",
    "databricks client is closed",
    "session closed",
    "session is closed",
    "invalid sessionhandle",
    "unexpected eof",
    "goaway",
    "reset by peer",
)
_DATABRICKS_DISCONNECT_REGEX: Final[re.Pattern[str]] = re.compile(
    r"\bhttp(?:\s+status)?\s*[:=]?\s*50[234]\b",
    re.IGNORECASE,
)


class _DatabricksJSONFormatMixin:
    """Format JSON subscript indices and paths into Databricks JSONPath bind and literal values."""

    def bind_processor(self, dialect: "Dialect") -> "_BindProcessorType[Any]":
        """Return a bind processor converting JSON subscript values to Databricks JSONPath strings."""
        super_proc = cast("Any", self).string_bind_processor(dialect)

        def process(value: Any) -> Any:
            if value is None:
                return None
            formatted = _build_json_path(value)
            if super_proc is not None:
                return super_proc(formatted)
            return formatted

        return process

    def literal_processor(self, dialect: "Dialect") -> "_LiteralProcessorType[Any]":
        """Return a literal processor rendering Databricks JSONPath SQL string literals."""
        _ = dialect

        def process(value: Any) -> str:
            return _quote_databricks_string_literal(_build_json_path(value))

        return process


class _DatabricksJSONIndexType(_DatabricksJSONFormatMixin, sqltypes.JSON.JSONIndexType):
    """Databricks JSON index type formatting scalar subscript keys as JSONPath."""


class _DatabricksJSONIntIndexType(_DatabricksJSONFormatMixin, sqltypes.JSON.JSONIntIndexType):
    """Databricks JSON integer index type formatting array indices as JSONPath."""


class _DatabricksJSONStrIndexType(_DatabricksJSONFormatMixin, sqltypes.JSON.JSONStrIndexType):
    """Databricks JSON string index type formatting object keys as JSONPath."""


class _DatabricksJSONPathType(_DatabricksJSONFormatMixin, sqltypes.JSON.JSONPathType):
    """Databricks JSON path type formatting nested path tuples as JSONPath."""


class _DatabricksDialectMixin:
    """Shared SQLAlchemy 2.1 reflection, pooling, and disconnect logic for Databricks SQL."""

    name = "databricks"
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False
    supports_statement_cache = True
    supports_alter = True
    supports_comments = True
    inline_comments = True
    supports_sequences = False
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_multivalues_insert = True
    postfetch_lastrowid = False
    insert_returning = False
    update_returning = False
    delete_returning = False
    implicit_returning = False
    supports_unicode_statements = True
    supports_unicode_binds = True
    requires_name_normalize = False

    preparer: type[IdentifierPreparer] = DatabricksIdentifierPreparer
    statement_compiler: type[SQLCompiler] = DatabricksCompiler
    ddl_compiler: type[DDLCompiler] = DatabricksDDLCompiler
    type_compiler_cls: Any = DatabricksTypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = DatabricksExecutionContext

    _use_null_pool_when_unbrokered: ClassVar[bool] = True
    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_codes: ClassVar[frozenset[int]] = _DATABRICKS_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _DATABRICKS_NON_DISCONNECT_CODES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _DATABRICKS_NON_DISCONNECT_SQLSTATES
    _extra_disconnect_phrases: ClassVar[tuple[str, ...]] = _DATABRICKS_DISCONNECT_PHRASES
    _disconnect_regex: ClassVar[re.Pattern[str] | None] = _DATABRICKS_DISCONNECT_REGEX

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.JSON.JSONIndexType: _DatabricksJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: _DatabricksJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: _DatabricksJSONStrIndexType,
        sqltypes.JSON.JSONPathType: _DatabricksJSONPathType,
    }
    construct_arguments: "list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None" = [
        (
            Table,
            {
                "using": None,
                "partitioned_by": None,
                "cluster_by": None,
                "location": None,
                "comment": None,
                "tblproperties": None,
            },
        ),
    ]

    ischema_names: ClassVar[dict[str, Any]] = {
        "BOOLEAN": sqltypes.BOOLEAN,
        "TINYINT": TINYINT,
        "BYTE": TINYINT,
        "SMALLINT": sqltypes.SMALLINT,
        "SHORT": sqltypes.SMALLINT,
        "INT": sqltypes.INTEGER,
        "INTEGER": sqltypes.INTEGER,
        "BIGINT": sqltypes.BIGINT,
        "LONG": sqltypes.BIGINT,
        "FLOAT": sqltypes.FLOAT,
        "REAL": sqltypes.REAL,
        "DOUBLE": sqltypes.DOUBLE,
        "DECIMAL": sqltypes.DECIMAL,
        "NUMERIC": sqltypes.DECIMAL,
        "STRING": sqltypes.String,
        "VARCHAR": sqltypes.VARCHAR,
        "CHAR": sqltypes.CHAR,
        "BINARY": sqltypes.LargeBinary,
        "DATE": sqltypes.DATE,
        "TIMESTAMP": sqltypes.TIMESTAMP,
        "TIMESTAMP_NTZ": TIMESTAMP_NTZ,
        "VARIANT": VARIANT,
        "VOID": sqltypes.NullType,
    }

    _json_serializer: Any
    _json_deserializer: Any

    def __init__(
        self,
        arraysize: int = 1000,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Databricks dialect while preserving arraysize and JSON hooks."""
        super().__init__(**kwargs)
        self.arraysize = arraysize
        dialect_self = cast("Any", self)
        type_compiler_cls = self.type_compiler_cls
        if not isinstance(getattr(dialect_self, "type_compiler_instance", None), type_compiler_cls):
            compiler_instance = type_compiler_cls(dialect_self)
            dialect_self.type_compiler_instance = compiler_instance
            dialect_self.type_compiler = compiler_instance
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    def create_connect_args(self, url: "URL") -> tuple[list[Any], dict[str, Any]]:
        """Pass the rendered URL and default stateless REST connections to autocommit=True."""
        args, kwargs = cast("Any", super()).create_connect_args(url)
        if "autocommit" not in url.query and "autocommit" not in kwargs and _databricks_url_uses_rest(url):
            kwargs["autocommit"] = True
        return args, kwargs

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True if the exception represents a Databricks REST/Thrift disconnect, never raising."""
        vendor_code = self._extract_error_code_for_disconnect(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
        for candidate in (e, getattr(e, "orig", None), e.__cause__):
            if candidate is not None and type(candidate).__name__ == "ConnectionFailure":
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

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify Databricks SQL connection liveness with SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Delegate rollback cleanly to the DBAPI connection."""
        rollback_fn = getattr(dbapi_connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Reflect schema names from Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        raw_catalog = kw.get("catalog")
        catalog = _clean_databricks_scope_part(str(raw_catalog)) if raw_catalog else None
        schemata_table = _format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(
            f"SELECT schema_name FROM {schemata_table} WHERE schema_name != 'information_schema' ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        catalog, target_schema = self._resolve_databricks_scope(connection, schema_name)
        schemata_table = _format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(f"SELECT 1 FROM {schemata_table} WHERE schema_name = :schema_name LIMIT 1")
        return connection.scalar(stmt, {"schema_name": target_schema}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect table names from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = _format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT table_name FROM {tables_table} "
            "WHERE table_schema = :schema_name "
            "AND table_type IN ('MANAGED', 'EXTERNAL', 'MANAGED_SHALLOW_CLONE', 'EXTERNAL_SHALLOW_CLONE', 'BASE TABLE') "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect view names from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = _format_databricks_info_schema_table(catalog, "VIEWS")
        stmt = text(f"SELECT table_name FROM {views_table} WHERE table_schema = :schema_name ORDER BY table_name")
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of a view from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = _format_databricks_info_schema_table(catalog, "VIEWS")
        stmt = text(
            f"SELECT view_definition FROM {views_table} "
            "WHERE table_schema = :schema_name AND table_name = :view_name "
            "LIMIT 1"
        )
        view_sql = connection.scalar(stmt, {"schema_name": schema_name, "view_name": view_name})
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
        """Return True when table_name exists in Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = _format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT 1 FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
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
        """Reflect table or view columns from Unity Catalog INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        columns_table = _format_databricks_info_schema_table(catalog, "COLUMNS")
        stmt = text(
            "SELECT column_name, data_type, full_data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale, "
            "is_identity, identity_generation, identity_start, identity_increment, comment "
            f"FROM {columns_table} "
            "WHERE table_schema = :schema_name AND table_name = :table_name "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            raw_type = row.get("full_data_type") or row["data_type"]
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).strip().upper() != "NO"
            is_identity = str(row.get("is_identity") or "").strip().upper() in {"YES", "TRUE", "1"}
            col_info: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": _resolve_databricks_type(
                    self.ischema_names,
                    str(raw_type),
                    char_max_len=row.get("character_maximum_length"),
                    numeric_precision=row.get("numeric_precision"),
                    numeric_scale=row.get("numeric_scale"),
                ),
                "nullable": nullable,
                "default": row.get("column_default"),
                "autoincrement": is_identity,
                "comment": str(row["comment"]) if row.get("comment") is not None else None,
            }
            if is_identity:
                start_val = _parse_optional_int(row.get("identity_start"))
                incr_val = _parse_optional_int(row.get("identity_increment"))
                col_info["identity"] = {
                    "always": str(row.get("identity_generation") or "").strip().upper() == "ALWAYS",
                    "on_null": False,
                    "start": start_val if start_val is not None else 1,
                    "increment": incr_val if incr_val is not None else 1,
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
        """Reflect Unity Catalog primary key constraints from TABLE_CONSTRAINTS and KEY_COLUMN_USAGE."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tc_table = _format_databricks_info_schema_table(catalog, "TABLE_CONSTRAINTS")
        kcu_table = _format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        stmt = text(
            "SELECT tc.constraint_name, kcu.column_name "
            f"FROM {tc_table} AS tc "
            f"JOIN {kcu_table} AS kcu "
            "ON tc.constraint_catalog = kcu.constraint_catalog "
            "AND tc.constraint_schema = kcu.constraint_schema "
            "AND tc.constraint_name = kcu.constraint_name "
            "AND tc.table_name = kcu.table_name "
            "WHERE tc.table_schema = :schema_name "
            "AND tc.table_name = :table_name "
            "AND tc.constraint_type = 'PRIMARY KEY' "
            "ORDER BY kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"constrained_columns": [], "name": None}
        pk_name = rows[0]["constraint_name"]
        return {
            "constrained_columns": [str(row["column_name"]) for row in rows],
            "name": str(pk_name) if pk_name is not None else None,
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect Unity Catalog foreign key constraints from KEY_COLUMN_USAGE and REFERENTIAL_CONSTRAINTS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        kcu_table = _format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        rc_table = _format_databricks_info_schema_table(catalog, "REFERENTIAL_CONSTRAINTS")
        stmt = text(
            "SELECT kcu.constraint_name, kcu.column_name, "
            "kcu.table_catalog AS table_catalog, "
            "pk_kcu.table_catalog AS referred_catalog, "
            "pk_kcu.table_schema AS referred_schema, "
            "pk_kcu.table_name AS referred_table, "
            "pk_kcu.column_name AS referred_column "
            f"FROM {kcu_table} AS kcu "
            f"JOIN {rc_table} AS rc "
            "ON kcu.constraint_catalog = rc.constraint_catalog "
            "AND kcu.constraint_schema = rc.constraint_schema "
            "AND kcu.constraint_name = rc.constraint_name "
            f"JOIN {kcu_table} AS pk_kcu "
            "ON rc.unique_constraint_catalog = pk_kcu.constraint_catalog "
            "AND rc.unique_constraint_schema = pk_kcu.constraint_schema "
            "AND rc.unique_constraint_name = pk_kcu.constraint_name "
            "AND COALESCE(kcu.position_in_unique_constraint, kcu.ordinal_position) = pk_kcu.ordinal_position "
            "WHERE kcu.table_schema = :schema_name "
            "AND kcu.table_name = :table_name "
            "ORDER BY kcu.constraint_name, kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            cname = str(row["constraint_name"])
            if cname not in grouped:
                source_catalog = catalog if catalog is not None else row.get("table_catalog")
                raw_ref_catalog = row.get("referred_catalog")
                raw_ref_schema = row["referred_schema"]
                same_catalog = not source_catalog or not raw_ref_catalog or raw_ref_catalog == source_catalog
                if catalog is not None and raw_ref_catalog and raw_ref_schema:
                    referred_schema: str | None = f"{raw_ref_catalog}.{raw_ref_schema}"
                elif schema is None and raw_ref_schema == schema_name and same_catalog:
                    referred_schema = None
                elif (
                    raw_ref_catalog
                    and raw_ref_schema
                    and source_catalog is not None
                    and raw_ref_catalog != source_catalog
                ):
                    referred_schema = f"{raw_ref_catalog}.{raw_ref_schema}"
                else:
                    referred_schema = str(raw_ref_schema) if raw_ref_schema else None
                grouped[cname] = {
                    "name": cname,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": str(row["referred_table"]),
                    "referred_columns": [],
                }
            grouped[cname]["constrained_columns"].append(str(row["column_name"]))
            grouped[cname]["referred_columns"].append(str(row["referred_column"]))
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Return an empty list because Databricks SQL does not expose B-tree indexes."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Return an empty list because Databricks SQL does not support UNIQUE table constraints."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Return an empty list when table_name exists in Unity Catalog."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_table_comment(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> "ReflectedTableComment":
        """Reflect table comment from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = _format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT comment FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
        )
        row = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().first()
        if row is None:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"text": None}
        raw_comment = row["comment"]
        return {"text": str(raw_comment) if raw_comment is not None else None}

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_databricks_error_code(e)

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...] | None:
        """Resolve Databricks Runtime version from SELECT current_version().dbr_version."""
        try:
            raw_version = connection.exec_driver_sql("SELECT current_version().dbr_version").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, AttributeError, TypeError, ValueError):
            return None
        return _parse_databricks_version(raw_version)

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active schema from SELECT current_schema(), defaulting to 'default'."""
        raw_schema = connection.exec_driver_sql("SELECT current_schema()").scalar()
        if raw_schema is None:
            return "default"
        cleaned = str(raw_schema).strip()
        return cleaned or "default"

    def _resolve_databricks_scope(
        self,
        connection: "Connection",
        schema: str | None,
    ) -> tuple[str | None, str]:
        if schema is not None and schema.strip():
            raw = schema.strip()
            if "." in raw and not (raw.startswith("`") and raw.endswith("`") and raw.count("`") == 2):
                parts = raw.split(".")
                if len(parts) > 2 or any(not part.strip() for part in parts):
                    msg = f"Invalid Databricks schema identifier: {schema!r}"
                    raise exc.ArgumentError(msg)
                return _clean_databricks_scope_part(parts[0]), _clean_databricks_scope_part(parts[1])
            return None, _clean_databricks_scope_part(raw)

        default_schema = getattr(self, "default_schema_name", None)
        if isinstance(default_schema, str) and default_schema.strip():
            resolved = default_schema.strip()
        else:
            resolved = self._get_default_schema_name(connection)
        if "." in resolved:
            parts = resolved.split(".")
            if len(parts) == 2 and all(part.strip() for part in parts):
                return _clean_databricks_scope_part(parts[0]), _clean_databricks_scope_part(parts[1])
        return None, _clean_databricks_scope_part(resolved)

    @staticmethod
    def _raise_missing_table(schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)


class SyncDatabricksDialect(_DatabricksDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Databricks SQL (+vtb / +vertebra)."""

    name = "databricks"
    driver = "vtb"
    supports_statement_cache = True


class AsyncDatabricksDialect(_DatabricksDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Databricks SQL (+vtb_async / +vertebra_async)."""

    name = "databricks"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _quote_databricks_string_literal(value: str) -> str:
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def _format_json_path_segment(segment: Any) -> str:
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def _build_json_path(path_value: Any) -> str:
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def _first_query_value(query: Mapping[str, Any], key: str) -> str:
    raw = query.get(key)
    if isinstance(raw, (tuple, list)):
        raw = raw[0] if raw else ""
    return str(raw).strip() if raw is not None else ""


def _databricks_url_uses_rest(url: "URL") -> bool:
    query = url.query
    protocol = _first_query_value(query, "protocol").lower()
    if protocol == "rest":
        return True
    if protocol == "thrift":
        return False
    raw_path = _first_query_value(query, "http_path")
    raw_warehouse_id = _first_query_value(query, "warehouse_id")
    if raw_path:
        segments = [seg for seg in raw_path.split("/") if seg]
        if (
            len(segments) == 4
            and segments[0] == "sql"
            and segments[1] == "1.0"
            and segments[2] in {"endpoints", "warehouses"}
        ):
            return True
        if len(segments) == 5 and segments[0] == "sql" and segments[1] == "protocolv1" and segments[2] == "o":
            return bool(raw_warehouse_id)
        return False
    return True


def _clean_databricks_scope_part(value: str) -> str:
    cleaned = value.strip()
    if cleaned.startswith("`") and cleaned.endswith("`") and len(cleaned) >= 2:
        cleaned = cleaned[1:-1].replace("``", "`")
    if not cleaned or _CONTROL_CHARACTERS_RE.search(cleaned):
        msg = f"Invalid Databricks metadata identifier: {value!r}"
        raise exc.ArgumentError(msg)
    return cleaned


def _format_databricks_info_schema_table(catalog: str | None, view_name: str) -> str:
    if catalog:
        escaped_catalog = catalog.replace("`", "``")
        return f"`{escaped_catalog}`.INFORMATION_SCHEMA.{view_name}"
    return f"INFORMATION_SCHEMA.{view_name}"


def _split_top_level_databricks(expr: str) -> list[str]:
    """Split a Databricks complex-type expression on top-level commas outside brackets and backticks."""
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_quotes = False
    index = 0
    length = len(expr)
    while index < length:
        ch = expr[index]
        if ch == "`":
            buf.append(ch)
            if in_quotes and index + 1 < length and expr[index + 1] == "`":
                buf.append("`")
                index += 2
                continue
            in_quotes = not in_quotes
        elif not in_quotes and ch in {"(", "<"}:
            depth += 1
            buf.append(ch)
        elif not in_quotes and ch in {")", ">"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif not in_quotes and ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf.clear()
        else:
            buf.append(ch)
        index += 1
    trailing = "".join(buf).strip()
    if trailing:
        parts.append(trailing)
    return parts


def _parse_optional_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text_val = str(value).strip()
    if text_val.lstrip("+-").isdigit():
        return int(text_val)
    return None


def _split_struct_field(expr: str) -> tuple[str, str] | None:
    """Split a Databricks ``STRUCT`` field definition into ``(field_name, raw_type)``."""
    cleaned = expr.strip()
    if not cleaned:
        return None
    length = len(cleaned)
    if cleaned[0] == "`":
        index = 1
        name_chars: list[str] = []
        closed = False
        while index < length:
            ch = cleaned[index]
            if ch == "`":
                if index + 1 < length and cleaned[index + 1] == "`":
                    name_chars.append("`")
                    index += 2
                    continue
                closed = True
                index += 1
                break
            name_chars.append(ch)
            index += 1
        if not closed:
            return None
        field_name = "".join(name_chars)
        remainder = cleaned[index:].strip()
        if not field_name or not remainder:
            return None
        if remainder.startswith(":"):
            raw_type = remainder[1:].strip()
            return (field_name, raw_type) if raw_type else None
        return field_name, remainder
    colon_idx = cleaned.find(":")
    if colon_idx != -1:
        before_colon = cleaned[:colon_idx].strip()
        after_colon = cleaned[colon_idx + 1 :].strip()
        if before_colon and not any(ch.isspace() for ch in before_colon):
            return (before_colon, after_colon) if after_colon else None
    tokens = cleaned.split(None, 1)
    if len(tokens) == 2:
        return tokens[0].strip(), tokens[1].strip()
    return None


def _resolve_databricks_type(
    ischema_names: Mapping[str, Any],
    raw_type: str,
    *,
    char_max_len: Any = None,
    numeric_precision: Any = None,
    numeric_scale: Any = None,
) -> TypeEngine[Any]:
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and dtype.endswith(">"):
        inner_type = _resolve_databricks_type(ischema_names, dtype[6:-1])
        return sqltypes.ARRAY(inner_type)
    if upper.startswith("MAP<") and dtype.endswith(">"):
        map_parts = _split_top_level_databricks(dtype[4:-1].strip())
        if len(map_parts) == 2:
            return MAP(
                _resolve_databricks_type(ischema_names, map_parts[0]),
                _resolve_databricks_type(ischema_names, map_parts[1]),
            )
        return MAP(sqltypes.NullType(), sqltypes.NullType())
    if upper.startswith("STRUCT<") and dtype.endswith(">"):
        inner = dtype[7:-1].strip()
        if not inner:
            return STRUCT(())
        fields: list[tuple[str, TypeEngine[Any]]] = []
        for item in _split_top_level_databricks(inner):
            parsed_field = _split_struct_field(item)
            if parsed_field is not None:
                field_name, field_type = parsed_field
                fields.append((field_name, _resolve_databricks_type(ischema_names, field_type)))
        return STRUCT(fields)
    if upper == "ARRAY":
        return sqltypes.ARRAY(sqltypes.NullType())
    if upper == "MAP":
        return MAP(sqltypes.NullType(), sqltypes.NullType())
    if upper == "STRUCT":
        return STRUCT(())

    base = dtype.split("(", 1)[0].split("<", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""

    if base in {"DECIMAL", "NUMERIC"}:
        if args_str:
            num_parts = [part.strip() for part in args_str.split(",") if part.strip()]
            precision = _parse_optional_int(num_parts[0])
            scale = _parse_optional_int(num_parts[1]) if len(num_parts) > 1 else None
            if precision is not None:
                return sqltypes.DECIMAL(precision=precision, scale=scale)
        parsed_precision = _parse_optional_int(numeric_precision)
        parsed_scale = _parse_optional_int(numeric_scale)
        if parsed_precision is not None:
            return sqltypes.DECIMAL(precision=parsed_precision, scale=parsed_scale)
        return sqltypes.DECIMAL()

    if base in {"VARCHAR", "CHAR"}:
        str_cls = ischema_names.get(base, sqltypes.String)
        length = _parse_optional_int(args_str) if args_str else _parse_optional_int(char_max_len)
        if length is not None:
            return cast("TypeEngine[Any]", str_cls(length=length))
        return cast("TypeEngine[Any]", str_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


def _parse_databricks_version(raw: Any) -> tuple[int, ...] | None:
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
    match = _DATABRICKS_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _extract_databricks_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("http_status", "vendor_code", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str) and raw.strip().isdigit():
                return int(raw.strip())
    return None


if _DatabricksDialectMixin.construct_arguments is not None:
    cast("Any", DialectKWArgs)._kw_registry.setdefault(
        "databricks",
        dict(_DatabricksDialectMixin.construct_arguments),
    )
