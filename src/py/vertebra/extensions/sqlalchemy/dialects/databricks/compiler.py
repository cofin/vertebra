"""Databricks SQL identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import re
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import exc
from sqlalchemy.sql import elements, sqltypes
from sqlalchemy.sql.compiler import (
    RESERVED_WORDS,
    DDLCompiler,
    GenericTypeCompiler,
    IdentifierPreparer,
    SQLCompiler,
)
from sqlalchemy.sql.schema import Column, Identity, PrimaryKeyConstraint, Table

from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    MAP,
    STRUCT,
    quote_databricks_string_literal,
)

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.dml import Insert
    from sqlalchemy.sql.functions import FunctionElement
    from sqlalchemy.sql.schema import ForeignKeyConstraint, UniqueConstraint
    from sqlalchemy.sql.selectable import Select

__all__ = (
    "DatabricksCompiler",
    "DatabricksDDLCompiler",
    "DatabricksIdentifierPreparer",
    "DatabricksTypeCompiler",
)

_CONTROL_CHARACTERS_RE = re.compile(r"[\x00-\x1f\x7f]")
_VALID_DATABRICKS_BIND_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_BIND_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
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
            colspec += f" COMMENT {quote_databricks_string_literal(column.comment)}"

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
            clauses.append(f"LOCATION {quote_databricks_string_literal(str(location))}")

        comment = dbx_opts.get("comment")
        if comment is None:
            comment = table.comment
        if comment is not None:
            clauses.append(f"COMMENT {quote_databricks_string_literal(str(comment))}")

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
                        f"{quote_databricks_string_literal(str(key))} = {quote_databricks_string_literal(rendered_val)}"
                    )
                clauses.append(f"TBLPROPERTIES ({', '.join(rendered_props)})")

        return " " + "\n".join(clauses)

    def visit_set_table_comment(self, create: Any, **kw: Any) -> str:
        """Emit COMMENT ON TABLE ... IS '...' for Databricks table comments."""
        _ = kw
        table_name = self.preparer.format_table(create.element)
        return f"COMMENT ON TABLE {table_name} IS {quote_databricks_string_literal(create.element.comment)}"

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
