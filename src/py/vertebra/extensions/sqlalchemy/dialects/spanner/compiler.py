"""Cloud Spanner GoogleSQL identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any, cast

from sqlalchemy import exc
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.schema import Column, ForeignKeyConstraint, PrimaryKeyConstraint, Table, UniqueConstraint
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.elements import BindParameter

from vertebra.extensions.sqlalchemy.dialects.spanner.types import quote_spanner_string_literal

__all__ = (
    "SpannerDDLCompiler",
    "SpannerIdentifierPreparer",
    "SpannerSQLCompiler",
    "SpannerTypeCompiler",
)

_CONTROL_CHARACTERS_RE = re.compile(r"[\x00-\x1f\x7f]")
_UNESCAPE_IDENTIFIER_RE = re.compile(r"\\([\\`])")
_VALID_SPANNER_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_VALID_SPANNER_BIND_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_SPANNER_BIND_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
_ROW_DELETION_POLICY_RE = re.compile(
    r"^\s*OLDER_THAN\s*\(\s*`?([A-Za-z_][A-Za-z0-9_]*)`?\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)\s*$",
    re.IGNORECASE,
)
_MAX_SPANNER_LIMIT = 9223372036854775807

_SPANNER_RESERVED_WORDS: frozenset[str] = frozenset(
    {
        "all",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "assert_rows_modified",
        "at",
        "between",
        "by",
        "case",
        "cast",
        "collate",
        "contains",
        "create",
        "cross",
        "cube",
        "current",
        "default",
        "define",
        "desc",
        "distinct",
        "drop",
        "else",
        "end",
        "enum",
        "escape",
        "except",
        "exclude",
        "exists",
        "extract",
        "false",
        "fetch",
        "following",
        "for",
        "from",
        "full",
        "graph_table",
        "group",
        "grouping",
        "groups",
        "hash",
        "having",
        "if",
        "ignore",
        "in",
        "inner",
        "intersect",
        "interval",
        "into",
        "is",
        "join",
        "lateral",
        "left",
        "like",
        "limit",
        "lookup",
        "merge",
        "natural",
        "new",
        "no",
        "not",
        "null",
        "nulls",
        "of",
        "on",
        "or",
        "order",
        "outer",
        "over",
        "partition",
        "preceding",
        "proto",
        "qualify",
        "range",
        "recursive",
        "respect",
        "right",
        "rollup",
        "rows",
        "select",
        "set",
        "some",
        "struct",
        "tablesample",
        "then",
        "to",
        "treat",
        "true",
        "unbounded",
        "union",
        "unnest",
        "using",
        "when",
        "where",
        "window",
        "with",
        "within",
    }
)


class SpannerIdentifierPreparer(compiler.IdentifierPreparer):
    """Identifier preparer quoting Cloud Spanner GoogleSQL identifiers with backticks."""

    reserved_words = compiler.RESERVED_WORDS | _SPANNER_RESERVED_WORDS
    reserved_words_lc = {word.lower() for word in reserved_words}

    def __init__(self, dialect: Dialect) -> None:
        """Initialize the Spanner preparer with backtick delimiters and backslash escaping."""
        super().__init__(
            dialect,
            initial_quote="`",
            final_quote="`",
            escape_quote="\\",
        )

    def format_collation(self, collation_name: str, collation_schema: str | None = None) -> str:
        """Preserve Spanner's '"unicode"' collation literal while quoting custom collations."""
        if collation_name.lower() == '"unicode"':
            formatted = collation_name
        else:
            super_format: Callable[[str], str] = super().format_collation
            formatted = super_format(collation_name)
        if collation_schema is not None:
            return f"{self.quote_schema(collation_schema)}.{formatted}"
        return formatted

    def _requires_quotes(self, value: str) -> bool:
        """Quote empty names, GoogleSQL reserved keywords, mixed-case names, and special-character identifiers."""
        if not value:
            return True
        lowered = value.lower()
        return lowered in self.reserved_words_lc or not _VALID_SPANNER_IDENT_RE.match(value) or lowered != value

    def _requires_quotes_illegal_chars(self, value: str) -> bool:
        """Quote function identifiers only when characters violate GoogleSQL unquoted identifier rules."""
        return not _VALID_SPANNER_IDENT_RE.match(value)

    def _escape_identifier(self, value: str) -> str:
        """Escape backslashes and backticks inside backtick-quoted Spanner identifiers."""
        if _CONTROL_CHARACTERS_RE.search(value):
            msg = "Identifier cannot contain control characters"
            raise exc.CompileError(msg)
        escaped = value.replace("\\", "\\\\").replace("`", "\\`")
        if self._double_percents:
            escaped = escaped.replace("%", "%%")
        return escaped

    def _unescape_identifier(self, value: str) -> str:
        """Reverse backslash escaping on a Spanner identifier."""
        return _UNESCAPE_IDENTIFIER_RE.sub(r"\1", value)


class SpannerTypeCompiler(compiler.GenericTypeCompiler):
    """Type compiler mapping SQLAlchemy types to Cloud Spanner GoogleSQL data types."""

    def visit_INTEGER(self, type_: sqltypes.Integer, **kw: Any) -> str:
        """Render Spanner INT64 for integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_BIGINT(self, type_: sqltypes.BigInteger, **kw: Any) -> str:
        """Render Spanner INT64 for big integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_SMALLINT(self, type_: sqltypes.SmallInteger, **kw: Any) -> str:
        """Render Spanner INT64 for small integer types."""
        _ = (type_, kw)
        return "INT64"

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Render Spanner FLOAT32 for <=24-bit floats and FLOAT64 otherwise."""
        _ = kw
        if type_.precision is not None and type_.precision <= 24:
            return "FLOAT32"
        return "FLOAT64"

    def visit_REAL(self, type_: sqltypes.REAL[Any], **kw: Any) -> str:
        """Render Spanner FLOAT32 for REAL types."""
        _ = (type_, kw)
        return "FLOAT32"

    def visit_DOUBLE(self, type_: sqltypes.Double[Any], **kw: Any) -> str:
        """Render Spanner FLOAT64 for DOUBLE types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_DOUBLE_PRECISION(self, type_: sqltypes.DOUBLE_PRECISION[Any], **kw: Any) -> str:
        """Render Spanner FLOAT64 for DOUBLE PRECISION types."""
        _ = (type_, kw)
        return "FLOAT64"

    def visit_BOOLEAN(self, type_: sqltypes.Boolean, **kw: Any) -> str:
        """Render Spanner BOOL for boolean types."""
        _ = (type_, kw)
        return "BOOL"

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(N)/STRING(MAX) in DDL."""
        if self._is_cast_context(kw):
            return "STRING"
        return f"STRING({type_.length or 'MAX'})"

    def visit_VARCHAR(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for VARCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_CHAR(self, type_: sqltypes.CHAR, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for CHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_NCHAR(self, type_: sqltypes.NCHAR, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for NCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_NVARCHAR(self, type_: sqltypes.NVARCHAR, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for NVARCHAR types."""
        return self.visit_STRING(type_, **kw)

    def visit_TEXT(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for TEXT types."""
        return self.visit_STRING(type_, **kw)

    def visit_CLOB(self, type_: sqltypes.CLOB, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for CLOB types."""
        return self.visit_STRING(type_, **kw)

    def visit_NCLOB(self, type_: sqltypes.Text, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for NCLOB types."""
        return self.visit_STRING(type_, **kw)

    def visit_unicode(self, type_: sqltypes.Unicode, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for Unicode types."""
        return self.visit_STRING(type_, **kw)

    def visit_unicode_text(self, type_: sqltypes.UnicodeText, **kw: Any) -> str:
        """Render Spanner STRING(N) or STRING(MAX) for UnicodeText types."""
        return self.visit_STRING(type_, **kw)

    def visit_enum(self, type_: sqltypes.Enum, **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(MAX) for non-native Enum columns."""
        _ = type_
        if self._is_cast_context(kw):
            return "STRING"
        return "STRING(MAX)"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(36) for UUID columns."""
        _ = type_
        if self._is_cast_context(kw):
            return "STRING"
        return "STRING(36)"

    def visit_uuid(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(36) for generic Uuid columns."""
        _ = type_
        if self._is_cast_context(kw):
            return "STRING"
        return "STRING(36)"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Render Spanner BYTES in cast contexts or BYTES(N)/BYTES(MAX) in DDL."""
        if self._is_cast_context(kw):
            return "BYTES"
        return f"BYTES({type_.length or 'MAX'})"

    def visit_VARBINARY(self, type_: sqltypes.VARBINARY, **kw: Any) -> str:
        """Render Spanner BYTES in cast contexts or BYTES(N)/BYTES(MAX) in DDL."""
        if self._is_cast_context(kw):
            return "BYTES"
        return f"BYTES({type_.length or 'MAX'})"

    def visit_BLOB(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Render Spanner BYTES in cast contexts or BYTES(N)/BYTES(MAX) for BLOB and LargeBinary types."""
        if self._is_cast_context(kw):
            return "BYTES"
        return f"BYTES({type_.length or 'MAX'})"

    def visit_large_binary(self, type_: sqltypes.LargeBinary, **kw: Any) -> str:
        """Render Spanner BYTES(N) or BYTES(MAX) for LargeBinary types."""
        return self.visit_BLOB(type_, **kw)

    def visit_NUMERIC(self, type_: sqltypes.Numeric[Any], **kw: Any) -> str:
        """Render Spanner NUMERIC."""
        _ = (type_, kw)
        return "NUMERIC"

    def visit_DECIMAL(self, type_: sqltypes.DECIMAL[Any], **kw: Any) -> str:
        """Render Spanner NUMERIC for DECIMAL types."""
        return self.visit_NUMERIC(type_, **kw)

    def visit_DATE(self, type_: sqltypes.Date, **kw: Any) -> str:
        """Render Spanner DATE."""
        _ = (type_, kw)
        return "DATE"

    def visit_DATETIME(self, type_: sqltypes.DateTime, **kw: Any) -> str:
        """Render Spanner TIMESTAMP for DateTime types."""
        _ = (type_, kw)
        return "TIMESTAMP"

    def visit_TIMESTAMP(self, type_: sqltypes.TIMESTAMP, **kw: Any) -> str:
        """Render Spanner TIMESTAMP."""
        _ = (type_, kw)
        return "TIMESTAMP"

    def visit_JSON(self, type_: sqltypes.JSON[Any], **kw: Any) -> str:
        """Render Spanner JSON."""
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

    def visit_ARRAY(self, type_: sqltypes.ARRAY[Any], **kw: Any) -> str:
        """Render Spanner ARRAY<element_type>."""
        return f"ARRAY<{self.process(type_.item_type, **kw)}>"

    @staticmethod
    def _is_cast_context(kw: Mapping[str, Any]) -> bool:
        return isinstance(kw.get("type_expression"), elements.TypeClause)


class SpannerSQLCompiler(compiler.SQLCompiler):
    """SQL statement compiler for Cloud Spanner GoogleSQL with @param named binds."""

    compound_keywords = {
        key: f"{val} DISTINCT" if val in {"UNION", "EXCEPT", "INTERSECT"} else val
        for key, val in compiler.SQLCompiler.compound_keywords.items()
    }

    def __init__(self, dialect: Dialect, statement: Any, *args: Any, **kwargs: Any) -> None:
        """Initialize the Spanner SQL compiler with @param named bind templates."""
        if isinstance(statement, Column):
            kwargs["compile_kwargs"] = {**kwargs.get("compile_kwargs", {}), "include_table": False}
        super().__init__(dialect, statement, *args, **kwargs)
        self.compilation_bindtemplate = "@%(name)s"
        self.bindtemplate = "@%(name)s"

    def process(self, obj: Any, **kwargs: Any) -> str:
        """Ensure @%(name)s bind templates remain active during recursive compilation."""
        self.compilation_bindtemplate = "@%(name)s"
        self.bindtemplate = "@%(name)s"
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
        """Normalize bind names to valid GoogleSQL [A-Za-z_][A-Za-z0-9_]* identifiers and render @name."""
        if not escaped_from and not _VALID_SPANNER_BIND_RE.match(name):
            normalized = _ILLEGAL_SPANNER_BIND_CHARS_RE.sub("_", name)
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

    def returning_clause(
        self,
        stmt: Any,
        returning_cols: Sequence[Any],
        *,
        populate_result_map: bool,
        **kw: Any,
    ) -> str:
        """Compile RETURNING clauses as Spanner GoogleSQL THEN RETURN clauses."""
        filtered = [
            col
            for col in returning_cols
            if not (getattr(col, "dialect_options", None) or {}).get("spanner", {}).get("exclude_from_returning", False)
        ]
        if not filtered:
            return ""
        kw["include_table"] = False
        rendered = super().returning_clause(
            stmt,
            filtered,
            populate_result_map=populate_result_map,
            **kw,
        )
        if not rendered:
            return ""
        if rendered.startswith("RETURNING "):
            return "THEN RETURN " + rendered[len("RETURNING ") :]
        return "THEN RETURN " + rendered

    def visit_sequence(self, sequence: Any, **kw: Any) -> str:
        """Compile sequence next-value expressions with GET_NEXT_SEQUENCE_VALUE(SEQUENCE ...)."""
        _ = kw
        return f"GET_NEXT_SEQUENCE_VALUE(SEQUENCE {self.preparer.format_sequence(sequence)})"

    def get_from_hint_text(self, table: Any, text: str | None) -> str:
        """Render Spanner @{...} table hints without enclosing square brackets."""
        _ = table
        return text or ""

    def limit_clause(self, select: Any, **kw: Any) -> str:
        """Compile LIMIT and OFFSET clauses, supplying max INT64 LIMIT when only OFFSET is present."""
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            if select._limit_clause is None:
                text += f"\n LIMIT {_MAX_SPANNER_LIMIT}"
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def visit_json_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile Spanner JSON key/index subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile Spanner JSON nested path subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_getitem_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile Spanner ARRAY 0-based subscripting as array_expr[OFFSET(idx)]."""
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
        """Compile modulo via Spanner MOD(left, right)."""
        _ = operator
        return f"MOD({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def visit_now_func(self, fn: Any, **kw: Any) -> str:
        """Compile func.now() as CURRENT_TIMESTAMP()."""
        _ = (fn, kw)
        return "CURRENT_TIMESTAMP()"

    def visit_try_cast(self, cast_expr: elements.Cast[Any], **kwargs: Any) -> str:
        """Compile try_cast() as Spanner SAFE_CAST(expr AS type)."""
        return (
            f"SAFE_CAST({self.process(cast_expr.clause, **kwargs)} AS {self.process(cast_expr.typeclause, **kwargs)})"
        )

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


class SpannerDDLCompiler(compiler.DDLCompiler):
    """DDL compiler emitting Cloud Spanner GoogleSQL CREATE TABLE, INTERLEAVE, INDEX, SEQUENCE, and OPTIONS."""

    def get_column_specification(self, column: Column[Any], **kwargs: Any) -> str:
        """Build Spanner column DDL with NOT NULL, BIT_REVERSED_POSITIVE identity, DEFAULT, and OPTIONS."""
        _ = kwargs
        colspec = (
            self.preparer.format_column(column)
            + " "
            + self.dialect.type_compiler_instance.process(column.type, type_expression=column)
        )
        if not column.nullable:
            colspec += " NOT NULL"

        has_identity = getattr(column, "identity", None) is not None and self.dialect.supports_identity_columns
        default = self.get_column_default_string(column)

        if (
            column.primary_key
            and getattr(column, "table", None) is not None
            and column is column.table._autoincrement_column
            and not has_identity
            and default is None
        ):
            colspec += " GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE)"
        elif has_identity and column.identity is not None:
            colspec += " " + self.process(column.identity)
        elif default is not None:
            colspec += f" DEFAULT {default}"
        elif column.computed is not None:
            colspec += " " + self.process(column.computed)

        spanner_opts = cast("Mapping[str, Any]", column.dialect_options.get("spanner", {}))
        rendered_opts: list[str] = []
        if spanner_opts.get("allow_commit_timestamp", False):
            rendered_opts.append("allow_commit_timestamp=true")
        extra_opts = spanner_opts.get("options")
        if isinstance(extra_opts, Mapping):
            for key, val in extra_opts.items():
                if not isinstance(key, str) or not _VALID_SPANNER_IDENT_RE.match(key):
                    msg = f"Invalid Spanner DDL option key: {key!r}"
                    raise ValueError(msg)
                if key == "allow_commit_timestamp" and rendered_opts:
                    continue
                rendered_opts.append(f"{key}={self._format_ddl_option_value(key, val)}")
        if rendered_opts:
            colspec += f" OPTIONS ({', '.join(rendered_opts)})"
        return colspec

    def get_column_default_string(self, column: Column[Any]) -> str | None:
        """Wrap Spanner server default expressions in parentheses as required by GoogleSQL DDL."""
        default = super().get_column_default_string(column)
        if default is not None and not self._is_wrapped_in_parens(default):
            return f"({default})"
        return default

    def visit_computed_column(self, generated: Any, **kw: Any) -> str:
        """Compile generated columns as AS (expr) STORED."""
        _ = kw
        expr_sql = self.sql_compiler.process(generated.sqltext, include_table=False, literal_binds=True)
        return f"AS ({expr_sql}) STORED"

    def visit_primary_key_constraint(self, constraint: PrimaryKeyConstraint, **kw: Any) -> str:
        """Omit inline PRIMARY KEY constraints because Spanner places PRIMARY KEY outside the column block."""
        _ = (constraint, kw)
        return cast("str", None)

    def visit_unique_constraint(self, constraint: UniqueConstraint, **kw: Any) -> str:
        """Omit inline UNIQUE table constraints because Spanner enforces uniqueness via CREATE UNIQUE INDEX."""
        _ = (constraint, kw)
        return cast("str", None)

    def visit_foreign_key_constraint(self, constraint: ForeignKeyConstraint, **kw: Any) -> str:
        """Compile FOREIGN KEY constraints with optional ON DELETE and NOT ENFORCED."""
        text = super().visit_foreign_key_constraint(constraint, **kw)
        fk_opts = cast("Mapping[str, Any]", constraint.dialect_options.get("spanner", {}))
        if fk_opts.get("not_enforced", False):
            text += " NOT ENFORCED"
        return text

    def define_constraint_onupdate_cascade(self, constraint: ForeignKeyConstraint) -> str:
        """Omit ON UPDATE clauses because Cloud Spanner foreign keys only support ON DELETE."""
        _ = constraint
        return ""

    def define_constraint_match(self, constraint: ForeignKeyConstraint) -> str:
        """Omit MATCH clauses because Cloud Spanner foreign keys do not support MATCH."""
        _ = constraint
        return ""

    def define_constraint_deferrability(self, constraint: Any) -> str:
        """Omit DEFERRABLE clauses because Cloud Spanner foreign keys do not support deferrability."""
        _ = constraint
        return ""

    def post_create_table(self, table: Table) -> str:
        """Emit PRIMARY KEY (...), optional INTERLEAVE IN PARENT, ROW DELETION POLICY, and OPTIONS after CREATE TABLE."""
        if "TEMPORARY" in table._prefixes:
            msg = "Temporary tables are not supported by Cloud Spanner"
            raise NotImplementedError(msg)

        primary_key_columns = [self.preparer.quote(column.name) for column in table.primary_key.columns]
        clauses = [f" PRIMARY KEY ({', '.join(primary_key_columns)})"]

        spanner_opts = cast("Mapping[str, Any]", table.dialect_options.get("spanner") or {})
        parent_table = self._format_interleave_target(spanner_opts.get("interleave_in"))

        if parent_table is not None:
            interleave_clause = f"INTERLEAVE IN PARENT {parent_table}"
            if spanner_opts.get("interleave_on_delete_cascade"):
                interleave_clause += " ON DELETE CASCADE"
            elif spanner_opts.get("interleave_on_delete") is not None:
                action = str(spanner_opts["interleave_on_delete"]).strip().upper()
                if action not in {"CASCADE", "NO ACTION"}:
                    msg = f"Invalid Spanner INTERLEAVE ON DELETE action: {action!r}"
                    raise ValueError(msg)
                interleave_clause += f" ON DELETE {action}"
            clauses.append(interleave_clause)

        row_deletion_policy = spanner_opts.get("row_deletion_policy")
        if row_deletion_policy:
            policy_str = str(row_deletion_policy)
            if not _ROW_DELETION_POLICY_RE.match(policy_str):
                msg = (
                    "Invalid Spanner row_deletion_policy: expected "
                    f"OLDER_THAN(<column>, INTERVAL <days> DAY), got {row_deletion_policy!r}"
                )
                raise ValueError(msg)
            clauses.append(f"ROW DELETION POLICY ({policy_str.strip()})")

        table_options = spanner_opts.get("options")
        if isinstance(table_options, Mapping) and table_options:
            rendered_items: list[str] = []
            for key, val in table_options.items():
                if not isinstance(key, str) or not _VALID_SPANNER_IDENT_RE.match(key):
                    msg = f"Invalid Spanner DDL option key: {key!r}"
                    raise ValueError(msg)
                rendered_items.append(f"{key}={self._format_ddl_option_value(key, val)}")
            clauses.append(f"OPTIONS ({', '.join(rendered_items)})")

        return ",\n  ".join(clauses)

    def visit_create_index(
        self,
        create: Any,
        include_schema: bool = False,
        include_table_schema: bool = True,
        **kw: Any,
    ) -> str:
        """Compile CREATE [UNIQUE] [NULL_FILTERED] INDEX with optional STORING and INTERLEAVE IN clauses."""
        super_visit: Callable[..., Any] = super().visit_create_index
        text = str(
            super_visit(
                create,
                include_schema=include_schema,
                include_table_schema=include_table_schema,
                **kw,
            )
        )
        index = create.element
        options = cast("Mapping[str, Any]", index.dialect_options.get("spanner", {}))
        if not options:
            return text

        storing = options.get("storing")
        if storing:
            storing_cols = [index.table.c[col] if isinstance(col, str) else col for col in storing]
            text += f" STORING ({', '.join(self.preparer.quote(col.name) for col in storing_cols)})"

        interleave_target = self._format_interleave_target(options.get("interleave_in"))
        if interleave_target is not None:
            text += f", INTERLEAVE IN {interleave_target}"

        if options.get("null_filtered", False):
            text = re.sub(
                r"(^\s*CREATE\s+(?:UNIQUE\s+)?)INDEX",
                r"\1NULL_FILTERED INDEX",
                text,
                count=1,
                flags=re.IGNORECASE,
            )

        return text

    def get_identity_options(self, identity_options: Any) -> str:
        """Emit BIT_REVERSED_POSITIVE identity options for Spanner GENERATED BY DEFAULT AS IDENTITY columns."""
        parts = ["BIT_REVERSED_POSITIVE"]
        if getattr(identity_options, "start", None) is not None:
            parts.append(f"START COUNTER WITH {identity_options.start}")
        return " ".join(parts)

    def get_sequence_options(self, sequence: Any) -> str:
        """Emit BIT_REVERSED_POSITIVE sequence options for Spanner CREATE SEQUENCE."""
        parts = ["sequence_kind = 'bit_reversed_positive'"]
        if getattr(sequence, "start", None) is not None:
            parts.append(f"start_with_counter = {sequence.start}")
        return ", ".join(parts)

    def visit_create_sequence(self, create: Any, prefix: str | None = None, **kw: Any) -> str:
        """Compile CREATE SEQUENCE with Spanner sequence_kind='bit_reversed_positive' OPTIONS."""
        _ = (prefix, kw)
        if_not_exists = "IF NOT EXISTS " if getattr(create, "if_not_exists", False) else ""
        sql = f"CREATE SEQUENCE {if_not_exists}{self.preparer.format_sequence(create.element)}"
        options = self.get_sequence_options(create.element)
        if options:
            sql += f" OPTIONS ({options})"
        return sql

    def visit_drop_sequence(self, drop: Any, **kw: Any) -> str:
        """Compile DROP SEQUENCE statements for Cloud Spanner."""
        _ = kw
        if_exists = "IF EXISTS " if getattr(drop, "if_exists", False) else ""
        return f"DROP SEQUENCE {if_exists}{self.preparer.format_sequence(drop.element)}"

    def _format_interleave_target(self, interleave_in: Any) -> str | None:
        if isinstance(interleave_in, Table):
            return self.preparer.format_table(interleave_in)
        if isinstance(interleave_in, str):
            return self.preparer.quote(interleave_in) if interleave_in else None
        if interleave_in is not None:
            msg = f"spanner_interleave_in must be a str or Table, got {type(interleave_in).__name__}"
            raise TypeError(msg)
        return None

    @staticmethod
    def _is_wrapped_in_parens(expr: str) -> bool:
        if not (expr.startswith("(") and expr.endswith(")")):
            return False
        depth = 0
        for idx, ch in enumerate(expr):
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and idx < len(expr) - 1:
                    return False
        return depth == 0

    @staticmethod
    def _format_ddl_option_value(key: str, value: Any) -> str:
        """Format a Spanner DDL option value into GoogleSQL literal syntax."""
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float)):
            return str(value)
        if isinstance(value, str):
            return quote_spanner_string_literal(value)
        msg = f"Unsupported Spanner DDL option value for {key!r}: {value!r}"
        raise TypeError(msg)
