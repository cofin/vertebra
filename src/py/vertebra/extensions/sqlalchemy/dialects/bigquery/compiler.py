"""Google BigQuery SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import datetime
import re
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, cast

from sqlalchemy import exc
from sqlalchemy.schema import Column, PrimaryKeyConstraint, Table
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.elements import BindParameter, Label

from vertebra.extensions.sqlalchemy.dialects.bigquery.types import quote_bq_string_literal

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import Dialect
    from sqlalchemy.sql.schema import CheckConstraint, ForeignKeyConstraint, UniqueConstraint

__all__ = (
    "BigQueryCompiler",
    "BigQueryDDLCompiler",
    "BigQueryIdentifierPreparer",
    "BigQueryTypeCompiler",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_UNESCAPE_IDENTIFIER_RE: Final[re.Pattern[str]] = re.compile(r"\\([\\`])")
_ILLEGAL_LABEL_CHARS_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")
_VALID_BQ_BIND_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_BQ_BIND_CHARS_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")
_MAX_BIGQUERY_LIMIT: Final[int] = 9223372036854775807
_MS_PER_DAY: Final[int] = 86_400_000

_TIME_PARTITIONING_SPECS: Final[dict[str, tuple[str, frozenset[str]]]] = {
    "TIMESTAMP": ("TIMESTAMP_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATETIME": ("DATETIME_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATE": ("DATE_TRUNC", frozenset({"DAY", "MONTH", "YEAR"})),
}


class BigQueryIdentifierPreparer(compiler.IdentifierPreparer):
    """Identifier preparer quoting BigQuery identifiers with backticks."""

    def __init__(self, dialect: "Dialect") -> None:
        """Initialize the preparer with backtick delimiters."""
        super().__init__(
            dialect,
            initial_quote="`",
            final_quote="`",
            escape_quote="`",
        )

    def quote_schema(self, schema: str) -> str:
        """Quote a BigQuery dataset or project.dataset schema identifier."""
        if getattr(schema, "quote", None) is False:
            return schema
        if "." in schema and getattr(schema, "quote", None) is not True:
            parts = schema.split(".")
            if any(not part for part in parts) or len(parts) > 2:
                msg = f"Invalid BigQuery schema identifier: {schema!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(schema)

    def quote_column(self, value: str) -> str:
        """Quote a column or dotted STRUCT field path segment-by-segment."""
        if getattr(value, "quote", None) is False:
            return value
        if "." in value and getattr(value, "quote", None) is not True:
            parts = value.split(".")
            if any(not part for part in parts):
                msg = f"Invalid BigQuery column identifier: {value!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote_identifier(part) for part in parts)
        return self.quote(value)

    def format_table(
        self,
        table: Any,
        use_schema: bool = True,
        name: str | None = None,
    ) -> str:
        """Format a BigQuery table identifier supporting dataset.table and project.dataset.table."""
        raw_name = str(table.name) if name is None else name
        effective_schema = self.schema_for_object(table) if use_schema and not self.omit_schema else None
        if effective_schema:
            schema_sql = self.quote_schema(effective_schema)
            schema_parts = effective_schema.split(".") if "." in effective_schema else [effective_schema]
            if "." in raw_name and getattr(raw_name, "quote", None) is not True:
                table_parts = raw_name.split(".")
                if any(not part for part in table_parts) or len(schema_parts) + len(table_parts) > 3:
                    msg = f"Invalid BigQuery table identifier: {effective_schema}.{raw_name}"
                    raise exc.CompileError(msg)
                table_sql = ".".join(self.quote(part) for part in table_parts)
            else:
                table_sql = self.quote(raw_name)
            return f"{schema_sql}.{table_sql}"
        if "." in raw_name and getattr(raw_name, "quote", None) is not True:
            parts = raw_name.split(".")
            if any(not part for part in parts) or len(parts) > 3:
                msg = f"Invalid BigQuery table identifier: {raw_name!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(raw_name)

    def format_label(self, label: Label[Any], name: str | None = None) -> str:
        """Normalize and quote a column label so it satisfies BigQuery alias identifier rules."""
        raw = name or label.name
        normalized = _ILLEGAL_LABEL_CHARS_RE.sub("_", raw)
        if not normalized or (not normalized[0].isalpha() and normalized[0] != "_"):
            normalized = f"_{normalized}"
        return self.quote(normalized)

    def _requires_quotes(self, value: str) -> bool:
        """Always backtick-quote BigQuery identifiers unless explicitly opted out."""
        _ = value
        return True

    def _escape_identifier(self, value: str) -> str:
        """Escape backslashes and backticks inside backtick-quoted BigQuery identifiers."""
        if _CONTROL_CHARACTERS_RE.search(value):
            msg = "Identifier cannot contain control characters"
            raise exc.CompileError(msg)
        escaped = value.replace("\\", "\\\\").replace("`", "\\`")
        if self._double_percents:
            escaped = escaped.replace("%", "%%")
        return escaped

    def _unescape_identifier(self, value: str) -> str:
        """Reverse backslash escaping on a BigQuery identifier."""
        return _UNESCAPE_IDENTIFIER_RE.sub(r"\1", value)


class BigQueryTypeCompiler(compiler.GenericTypeCompiler):
    """Type compiler mapping SQLAlchemy generic types to BigQuery Standard SQL."""

    def visit_INTEGER(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Render BigQuery INT64 for integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_BIGINT(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Render BigQuery INT64 for big integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_SMALLINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Render BigQuery INT64 for small integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Render BigQuery FLOAT64 for floating-point types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_REAL(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Render BigQuery FLOAT64 for real types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_DOUBLE(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Render BigQuery FLOAT64 for double types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_DOUBLE_PRECISION(self, type_: sqltypes.DOUBLE_PRECISION[Any], **kw: Any) -> str:
        """Render BigQuery FLOAT64 for double precision types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Render BigQuery BOOL for boolean types."""
        _ = (type_, kw)
        return "BOOL"

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render BigQuery STRING with optional length constraint in column definitions."""
        if type_.length is not None and isinstance(kw.get("type_expression"), Column):
            return f"STRING({type_.length})"
        return "STRING"

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Render BigQuery STRING for CHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Render BigQuery STRING for NCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render BigQuery STRING for VARCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_NVARCHAR(self, type_: sqltypes.NVARCHAR, **kw: Any) -> str:
        """Render BigQuery STRING for NVARCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Render BigQuery STRING for TEXT types."""
        return self.visit_STRING(type_, **kw)

    def visit_CLOB(self, type_: sqltypes.CLOB, **kw: Any) -> str:
        """Render BigQuery STRING for CLOB types."""
        return self.visit_STRING(type_, **kw)

    def visit_NCLOB(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Render BigQuery STRING for NCLOB types."""
        return self.visit_STRING(type_, **kw)

    def visit_enum(self, type_: sqltypes.Enum, **kw: Any) -> str:
        """Render BigQuery STRING for Enum types."""
        _ = (type_, kw)
        return "STRING"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Render BigQuery STRING for UUID types."""
        _ = (type_, kw)
        return "STRING"

    def visit_uuid(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Render BigQuery STRING for generic Uuid types."""
        _ = (type_, kw)
        return "STRING"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Render BigQuery BYTES with optional length constraint in column definitions."""
        if type_.length is not None and isinstance(kw.get("type_expression"), Column):
            return f"BYTES({type_.length})"
        return "BYTES"

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        """Render BigQuery BYTES for VARBINARY types."""
        if type_.length is not None and isinstance(kw.get("type_expression"), Column):
            return f"BYTES({type_.length})"
        return "BYTES"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Render BigQuery BYTES for BLOB and LargeBinary types."""
        if type_.length is not None and isinstance(kw.get("type_expression"), Column):
            return f"BYTES({type_.length})"
        return "BYTES"

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Render BigQuery NUMERIC or BIGNUMERIC based on precision and scale."""
        precision = getattr(type_, "precision", None)
        scale = getattr(type_, "scale", None)
        base = (
            "BIGNUMERIC"
            if (precision is not None and precision > 38) or (scale is not None and scale > 9)
            else "NUMERIC"
        )
        if precision is not None and isinstance(kw.get("type_expression"), Column):
            if scale is not None:
                return f"{base}({precision}, {scale})"
            return f"{base}({precision})"
        return base

    def visit_DECIMAL(self, type_: sqltypes.DECIMAL[Any], **kw: Any) -> str:
        """Render BigQuery NUMERIC or BIGNUMERIC for DECIMAL types."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_JSON(self, type_: sqltypes.JSON[Any], **kw: Any) -> str:
        """Render BigQuery JSON."""
        _ = (type_, kw)
        return "JSON"

    def visit_json_int_index(self, type_: Any, **kw: Any) -> str:
        """Render INT64 for JSON integer index binds."""
        _ = (type_, kw)
        return "INT64"

    def visit_json_str_index(self, type_: Any, **kw: Any) -> str:
        """Render STRING for JSON string index and path binds."""
        _ = (type_, kw)
        return "STRING"

    visit_json_index = visit_json_path = visit_json_str_index

    def visit_GEOGRAPHY(self, type_: Any, **kw: Any) -> str:
        """Render BigQuery GEOGRAPHY."""
        _ = (type_, kw)
        return "GEOGRAPHY"

    visit_geography = visit_GEOGRAPHY

    def visit_ARRAY(self, type_: sqltypes.ARRAY[Any], **kw: Any) -> str:
        """Render BigQuery ARRAY<element_type>."""
        return f"ARRAY<{self.process(type_.item_type, **kw)}>"

    def visit_STRUCT(self, type_: Any, **kw: Any) -> str:
        """Render BigQuery STRUCT<field_name field_type, ...>."""
        raw_fields = getattr(type_, "fields", None) or getattr(type_, "_fields", ()) or ()
        items: Sequence[tuple[str, Any]] = (
            list(raw_fields.items())
            if isinstance(raw_fields, Mapping)
            else list(cast("Sequence[tuple[str, Any]]", raw_fields))
        )
        rendered: list[str] = []
        for field_name, field_type in items:
            quoted_name = self.dialect.identifier_preparer.quote(str(field_name))
            rendered.append(f"{quoted_name} {self.process(field_type, **kw)}")
        return f"STRUCT<{', '.join(rendered)}>"

    visit_struct = visit_STRUCT


class BigQueryCompiler(compiler.SQLCompiler):
    """SQL statement compiler for BigQuery Standard SQL with @param named binds."""

    compound_keywords = {
        key: f"{val} DISTINCT" if val in {"UNION", "EXCEPT", "INTERSECT"} else val
        for key, val in compiler.SQLCompiler.compound_keywords.items()
    }

    def __init__(self, dialect: "Dialect", statement: Any, *args: Any, **kwargs: Any) -> None:
        """Initialize the BigQuery SQL compiler with @param bind templates."""
        if isinstance(statement, Column):
            existing_compile_kwargs = kwargs.get("compile_kwargs")
            merged_compile_kwargs = dict(existing_compile_kwargs) if existing_compile_kwargs else {}
            merged_compile_kwargs.setdefault("include_table", False)
            kwargs["compile_kwargs"] = merged_compile_kwargs
        super().__init__(dialect, statement, *args, **kwargs)
        self.compilation_bindtemplate = "@%(name)s"
        self.bindtemplate = "@%(name)s"

    def process(self, obj: Any, **kwargs: Any) -> str:
        """Ensure @%(name)s bind templates remain active during recursive compilation."""
        self.compilation_bindtemplate = "@%(name)s"
        self.bindtemplate = "@%(name)s"
        return super().process(obj, **kwargs)

    def visit_column(
        self,
        column: Any,
        add_to_result_map: Any = None,
        include_table: bool = True,
        result_map_targets: tuple[Any, ...] = (),
        ambiguous_table_name_map: Any = None,
        **kwargs: Any,
    ) -> str:
        """Omit dataset and project schema prefixes from BigQuery column qualifiers."""
        rendered: str = super().visit_column(
            column,
            add_to_result_map=add_to_result_map,
            include_table=include_table,
            result_map_targets=result_map_targets,
            ambiguous_table_name_map=ambiguous_table_name_map,
            **kwargs,
        )
        table = getattr(column, "table", None)
        if table is not None and include_table and getattr(table, "named_with_column", False):
            effective_schema = self.preparer.schema_for_object(table)
            if effective_schema:
                schema_prefix = self.preparer.quote_schema(effective_schema) + "."
                if rendered.startswith(schema_prefix):
                    return rendered[len(schema_prefix) :]
        return rendered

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
        """Normalize bind names to valid BigQuery [A-Za-z_][A-Za-z0-9_]* identifiers and render @name."""
        if not _VALID_BQ_BIND_RE.match(name):
            normalized = _ILLEGAL_BQ_BIND_CHARS_RE.sub("_", name)
            if not normalized or normalized[0].isdigit():
                normalized = f"_{normalized}"
            escaped_from = escaped_from or name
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
        insert_stmt: Any,
        visited_bindparam: Any = None,
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile INSERT without AUTOINCREMENT or lastrowid inline assumptions."""
        self.inline = False
        super_visit: Callable[..., Any] = super().visit_insert
        return str(super_visit(insert_stmt, visited_bindparam=visited_bindparam, visiting_cte=visiting_cte, **kw))

    def visit_update(self, update_stmt: Any, visiting_cte: Any = None, **kw: Any) -> str:
        """Compile UPDATE, adding WHERE true when no WHERE predicate is present."""
        super_visit: Callable[..., Any] = super().visit_update
        return str(super_visit(self._ensure_where_clause(update_stmt), visiting_cte=visiting_cte, **kw))

    def visit_delete(self, delete_stmt: Any, visiting_cte: Any = None, **kw: Any) -> str:
        """Compile DELETE, adding WHERE true when no WHERE predicate is present."""
        super_visit: Callable[..., Any] = super().visit_delete
        return str(super_visit(self._ensure_where_clause(delete_stmt), visiting_cte=visiting_cte, **kw))

    def limit_clause(self, select: Any, **kw: Any) -> str:
        """Compile LIMIT and OFFSET clauses compatible with BigQuery Standard SQL."""
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            if select._limit_clause is None:
                text += f"\n LIMIT {_MAX_BIGQUERY_LIMIT}"
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def visit_json_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile BigQuery JSON key/index subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile BigQuery JSON nested path subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_getitem_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile BigQuery ARRAY 0-based subscripting as array_expr[OFFSET(idx)]."""
        _ = operator
        return f"{self.process(binary.left, **kw)}[OFFSET({self.process(binary.right, **kw)})]"

    def visit_in_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile IN UNNEST(...) for ARRAY expressions or standard IN for scalar lists."""
        right = binary.right
        if getattr(right.type, "_is_array", False) or isinstance(right.type, sqltypes.ARRAY):
            if isinstance(right, BindParameter) and right.expanding:
                right = right._clone(maintain_key=True)
                right.expanding = False
            return f"{self.process(binary.left, **kw)} IN UNNEST({self.process(right, **kw)})"
        _ = operator
        return self._generate_generic_binary(binary, " IN ", **kw)

    def visit_not_in_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile NOT IN UNNEST(...) for ARRAY expressions or standard NOT IN for scalar lists."""
        right = binary.right
        if getattr(right.type, "_is_array", False) or isinstance(right.type, sqltypes.ARRAY):
            if isinstance(right, BindParameter) and right.expanding:
                right = right._clone(maintain_key=True)
                right.expanding = False
            return f"{self.process(binary.left, **kw)} NOT IN UNNEST({self.process(right, **kw)})"
        super_visit: Callable[..., Any] = super().visit_not_in_op_binary
        return str(super_visit(binary, operator, **kw))

    def visit_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile regex matching via REGEXP_CONTAINS."""
        _ = operator
        return f"REGEXP_CONTAINS({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def visit_not_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile negated regex matching via NOT REGEXP_CONTAINS."""
        return f"NOT {self.visit_regexp_match_op_binary(binary, operator, **kw)}"

    def visit_mod_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile modulo via BigQuery MOD(left, right)."""
        _ = operator
        return f"MOD({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def visit_now_func(self, fn: Any, **kw: Any) -> str:
        """Compile func.now() as CURRENT_TIMESTAMP()."""
        _ = (fn, kw)
        return "CURRENT_TIMESTAMP()"

    def visit_try_cast(self, cast: elements.Cast[Any], **kwargs: Any) -> str:
        """Compile try_cast() as BigQuery SAFE_CAST(expr AS type)."""
        return f"SAFE_CAST({self.process(cast.clause, **kwargs)} AS {self.process(cast.typeclause, **kwargs)})"

    def _process_parameters_for_postcompile(
        self,
        parameters: Any,
        _populate_self: bool = False,
    ) -> Any:
        """Ensure postcompile IN-list expansion renders @%(name)s placeholders."""
        self.compilation_bindtemplate = "@%(name)s"
        self.bindtemplate = "@%(name)s"
        return super()._process_parameters_for_postcompile(parameters, _populate_self=_populate_self)

    def _ensure_where_clause(self, statement: Any) -> Any:
        """Inject WHERE true on UPDATE and DELETE statements that omit a WHERE predicate."""
        where_criteria = getattr(statement, "_where_criteria", None)
        where_clause = getattr(statement, "whereclause", None)
        if not where_criteria and where_clause is None:
            return statement.where(elements.literal_column("true"))
        return statement

    def _compile_json_subscript(
        self,
        binary: elements.BinaryExpression[Any],
        *,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile single-key or path JSON subscripting via JSON_QUERY or JSON_VALUE."""
        is_json_result = binary.type._type_affinity is sqltypes.JSON
        if (
            not _cast_applied
            and not is_json_result
            and binary.type._type_affinity not in (sqltypes.String, sqltypes.Unicode)
        ):
            target_type = self.dialect.type_compiler_instance.process(binary.type, **kw)
            inner_sql = self._compile_json_subscript(binary, _cast_applied=True, **kw)
            return f"CAST({inner_sql} AS {target_type})"

        left_sql = self.process(binary.left, **kw)
        right = binary.right
        if isinstance(right, BindParameter):
            path_sql = self.process(right, **{**kw, "literal_execute": True})
        else:
            path_sql = self.process(right, **kw)
        fn_name = "JSON_QUERY" if is_json_result else "JSON_VALUE"
        return f"{fn_name}({left_sql}, {path_sql})"


class BigQueryDDLCompiler(compiler.DDLCompiler):
    """DDL compiler emitting BigQuery Standard SQL CREATE TABLE, partitioning, clustering, and OPTIONS."""

    _OPTION_TYPES: dict[str, type[Any]] = {
        "description": str,
        "friendly_name": str,
        "expiration_timestamp": datetime.datetime,
        "require_partition_filter": bool,
        "default_rounding_mode": str,
        "partition_expiration_days": float,
    }

    def visit_primary_key_constraint(self, constraint: PrimaryKeyConstraint, **kw: Any) -> str:
        """Emit unnamed NOT ENFORCED primary key constraints for BigQuery DDL."""
        _ = kw
        if len(constraint) == 0:
            return cast("str", None)
        cols = ", ".join(self.preparer.quote(col.name) for col in constraint.columns)
        return f"PRIMARY KEY ({cols}) NOT ENFORCED"

    def visit_foreign_key_constraint(self, constraint: "ForeignKeyConstraint", **kw: Any) -> str:
        """Emit NOT ENFORCED foreign key constraints for BigQuery DDL."""
        _ = kw
        if len(constraint.elements) == 0:
            return cast("str", None)
        preamble = self.define_constraint_preamble(constraint)
        local_cols = ", ".join(self.preparer.quote(el.parent.name) for el in constraint.elements)
        remote_table = self.preparer.format_table(constraint.elements[0].column.table)
        remote_cols = ", ".join(self.preparer.quote(el.column.name) for el in constraint.elements)
        return f"{preamble}FOREIGN KEY ({local_cols}) REFERENCES {remote_table} ({remote_cols}) NOT ENFORCED"

    def visit_unique_constraint(self, constraint: "UniqueConstraint", **kw: Any) -> str:
        """Omit UNIQUE constraints because BigQuery does not support UNIQUE table constraints."""
        _ = (constraint, kw)
        return cast("str", None)

    def visit_check_constraint(self, constraint: "CheckConstraint", **kw: Any) -> str:
        """Omit CHECK constraints because BigQuery does not support CHECK table constraints."""
        _ = (constraint, kw)
        return cast("str", None)

    def get_column_specification(self, column: Column[Any], **kwargs: Any) -> str:
        """Build column DDL with NOT NULL and inline OPTIONS(description=...) when set."""
        colspec = super().get_column_specification(column, **kwargs)
        if column.comment is not None:
            colspec = f"{colspec} OPTIONS(description={quote_bq_string_literal(column.comment)})"
        return colspec

    def post_create_table(self, table: Table) -> str:
        """Render BigQuery PARTITION BY, CLUSTER BY, and OPTIONS(...) clauses after CREATE TABLE."""
        bq_opts = table.dialect_options["bigquery"]
        time_part = bq_opts.get("time_partitioning")
        range_part = bq_opts.get("range_partitioning")
        if time_part is not None and range_part is not None:
            msg = "bigquery_time_partitioning and bigquery_range_partitioning are mutually exclusive"
            raise ValueError(msg)

        clauses: list[str] = []
        options: dict[str, Any] = {}

        if time_part is not None:
            partition_clause, expiration_days = self._process_time_partitioning(table, time_part)
            clauses.append(partition_clause)
            if expiration_days is not None:
                options["partition_expiration_days"] = expiration_days

        if range_part is not None:
            clauses.append(self._process_range_partitioning(table, range_part))

        clustering = bq_opts.get("clustering")
        if clustering is None:
            clustering = bq_opts.get("clustering_fields")
        if clustering is not None:
            if isinstance(clustering, (str, bytes)) or not isinstance(clustering, Sequence):
                msg = "bigquery_clustering must be a sequence of column names"
                raise TypeError(msg)
            quoted_cols: list[str] = []
            for field in clustering:
                if field not in table.c:
                    raise exc.NoSuchColumnError(field)
                quoted_cols.append(self.preparer.quote(field))
            if quoted_cols:
                clauses.append(f"CLUSTER BY {', '.join(quoted_cols)}")

        description = bq_opts.get("description")
        if description is None:
            description = table.comment
        if description is not None:
            options["description"] = description

        for opt_key in self._OPTION_TYPES:
            if opt_key != "description" and opt_key in bq_opts and bq_opts[opt_key] is not None:
                options[opt_key] = bq_opts[opt_key]

        if options:
            rendered_opts = ", ".join(f"{k}={self._format_option_value(k, v)}" for k, v in options.items())
            clauses.append(f"OPTIONS({rendered_opts})")

        if not clauses:
            return ""
        return " " + "\n".join(clauses)

    def visit_set_table_comment(self, create: Any, **kw: Any) -> str:
        """Emit ALTER TABLE ... SET OPTIONS(description=...) for BigQuery table comments."""
        _ = kw
        table_name = self.preparer.format_table(create.element)
        return f"ALTER TABLE {table_name} SET OPTIONS(description={quote_bq_string_literal(create.element.comment)})"

    def visit_drop_table_comment(self, drop: Any, **kw: Any) -> str:
        """Emit ALTER TABLE ... SET OPTIONS(description=NULL) when dropping BigQuery table comments."""
        _ = kw
        table_name = self.preparer.format_table(drop.element)
        return f"ALTER TABLE {table_name} SET OPTIONS(description=NULL)"

    def _process_time_partitioning(
        self,
        table: Table,
        time_partitioning: Any,
    ) -> tuple[str, int | float | None]:
        """Build BigQuery PARTITION BY clause and optional expiration days from time partitioning config."""
        if isinstance(time_partitioning, str):
            field: str | None = time_partitioning
            period: str | None = "DAY"
            expiration_ms: Any = None
        elif isinstance(time_partitioning, Mapping):
            field = time_partitioning.get("field")
            period = time_partitioning.get("type") or time_partitioning.get("type_") or "DAY"
            expiration_ms = time_partitioning.get("expiration_ms")
        else:
            field = getattr(time_partitioning, "field", None)
            period = getattr(time_partitioning, "type_", None) or getattr(time_partitioning, "type", None) or "DAY"
            expiration_ms = getattr(time_partitioning, "expiration_ms", None)

        expiration_days: int | float | None = None
        if expiration_ms:
            days = float(expiration_ms) / _MS_PER_DAY
            expiration_days = int(days) if days.is_integer() else days

        if field is None:
            return "PARTITION BY _PARTITIONDATE", expiration_days
        if field not in table.c:
            raise exc.NoSuchColumnError(field)

        col_type_name = table.columns[field].type.__visit_name__.upper()
        spec = _TIME_PARTITIONING_SPECS.get(col_type_name)
        if spec is None:
            msg = f"Unsupported BigQuery time partitioning column type: {col_type_name!r}"
            raise ValueError(msg)
        trunc_fn, allowed = spec
        normalized_period = str(period).upper()
        if normalized_period not in allowed:
            msg = f"Invalid BigQuery time partitioning period {period!r}; expected one of {sorted(allowed)}"
            raise ValueError(msg)
        quoted_field = self.preparer.quote(field)
        if col_type_name == "DATE" and normalized_period == "DAY":
            return f"PARTITION BY {quoted_field}", expiration_days
        return f"PARTITION BY {trunc_fn}({quoted_field}, {normalized_period})", expiration_days

    def _process_range_partitioning(self, table: Table, range_partitioning: Any) -> str:
        """Build BigQuery PARTITION BY RANGE_BUCKET(...) clause."""
        if isinstance(range_partitioning, Mapping):
            field = range_partitioning.get("field")
            range_cfg = range_partitioning.get("range_", range_partitioning)
            start = range_cfg.get("start") if isinstance(range_cfg, Mapping) else getattr(range_cfg, "start", None)
            end = range_cfg.get("end") if isinstance(range_cfg, Mapping) else getattr(range_cfg, "end", None)
            interval = (
                range_cfg.get("interval", 1) if isinstance(range_cfg, Mapping) else getattr(range_cfg, "interval", 1)
            )
        else:
            field = getattr(range_partitioning, "field", None)
            range_obj = getattr(range_partitioning, "range_", range_partitioning)
            start = getattr(range_obj, "start", None)
            end = getattr(range_obj, "end", None)
            interval = getattr(range_obj, "interval", 1)

        if not field:
            msg = "bigquery_range_partitioning requires 'field'"
            raise ValueError(msg)
        if field not in table.c:
            raise exc.NoSuchColumnError(field)
        col_type = table.columns[field].type
        if not isinstance(col_type, sqltypes.Integer) and col_type.__visit_name__.upper() not in {
            "INTEGER",
            "INT64",
            "BIGINT",
            "SMALLINT",
        }:
            msg = "bigquery_range_partitioning requires an integer column"
            raise ValueError(msg)
        if not isinstance(start, int) or isinstance(start, bool):
            msg = f"bigquery_range_partitioning expects int start, got {start!r}"
            raise TypeError(msg)
        if not isinstance(end, int) or isinstance(end, bool):
            msg = f"bigquery_range_partitioning expects int end, got {end!r}"
            raise TypeError(msg)
        step = 1 if interval is None else interval
        if not isinstance(step, int) or isinstance(step, bool):
            msg = f"bigquery_range_partitioning expects int interval, got {interval!r}"
            raise TypeError(msg)
        if step <= 0:
            msg = f"bigquery_range_partitioning expects positive int interval, got {interval!r}"
            raise ValueError(msg)
        return f"PARTITION BY RANGE_BUCKET({self.preparer.quote(field)}, GENERATE_ARRAY({start}, {end}, {step}))"

    def _format_option_value(self, key: str, value: Any) -> str:
        """Format a BigQuery table option value into Standard SQL literal syntax."""
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, str):
            return quote_bq_string_literal(value)
        if isinstance(value, datetime.datetime):
            return f"TIMESTAMP {quote_bq_string_literal(value.isoformat())}"
        msg = f"Unsupported BigQuery option value for {key!r}: {value!r}"
        raise TypeError(msg)
