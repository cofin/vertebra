"""SQLAlchemy 2.1 synchronous and asynchronous dialects for Cloud Spanner GoogleSQL and Spangres (+vtb / +vertebra)."""

import datetime
import re
import threading
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from typing import Any, Literal, NoReturn, cast
from weakref import WeakKeyDictionary, WeakSet

from sqlalchemy import exc, text
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.engine.interfaces import (
    Dialect,
    ExecutionContext,
    IsolationLevel,
    ReflectedColumn,
    ReflectedForeignKeyConstraint,
    ReflectedIndex,
    ReflectedPrimaryKeyConstraint,
    ReflectedUniqueConstraint,
)
from sqlalchemy.schema import (
    Column,
    ForeignKeyConstraint,
    Index,
    PrimaryKeyConstraint,
    SchemaItem,
    Table,
    UniqueConstraint,
)
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.elements import BindParameter, ClauseElement
from sqlalchemy.sql.type_api import TypeEngine

from vertebra.db.dbapi import NotSupportedError as DbapiNotSupportedError
from vertebra.extensions.sqlalchemy.dialects._base import (
    _DISCONNECT_SQLSTATES,
    _GCP_DISCONNECT_PHRASES,
    _AsyncDialectMixin,
    _SyncDialectMixin,
)

__all__ = (
    "AsyncSpangresDialect",
    "AsyncSpannerDialect",
    "SpannerDDLCompiler",
    "SpannerExecutionContext",
    "SpannerIdentifierPreparer",
    "SpannerSQLCompiler",
    "SpannerTypeCompiler",
    "SyncSpangresDialect",
    "SyncSpannerDialect",
)

_SPANNER_ISOLATION_LEVELS: frozenset[str] = frozenset({"SERIALIZABLE", "REPEATABLE READ"})
_CONTROL_CHARACTERS_RE = re.compile(r"[\x00-\x1f\x7f]")
_UNESCAPE_IDENTIFIER_RE = re.compile(r"\\([\\`])")
_VALID_SPANNER_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_VALID_SPANNER_BIND_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_SPANNER_BIND_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
_SIMPLE_JSON_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MAX_SPANNER_LIMIT = 9223372036854775807
_UNSET = object()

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


def _quote_spanner_string_literal(value: str) -> str:
    """Format a Python string as a Cloud Spanner GoogleSQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def _format_json_path_segment(segment: Any) -> str:
    """Format a single JSON path key or array index for Spanner GoogleSQL JSONPath."""
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def _build_json_path(path_value: Any) -> str:
    """Build an unquoted GoogleSQL JSONPath string from a key, index, or path sequence."""
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def _format_json_path(path_value: Any) -> str:
    """Format a scalar key, integer index, or sequence path as a GoogleSQL JSONPath literal."""
    return _quote_spanner_string_literal(_build_json_path(path_value))


def _resolve_spanner_type(ischema_names: Mapping[str, Any], raw_type: str) -> TypeEngine[Any]:
    """Parse a Cloud Spanner GoogleSQL INFORMATION_SCHEMA type string into a SQLAlchemy TypeEngine."""
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and ">" in dtype:
        end_idx = dtype.rfind(">")
        inner_type = _resolve_spanner_type(ischema_names, dtype[6:end_idx])
        return sqltypes.ARRAY(inner_type)

    base = dtype.split("(", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""
    if base in {"STRING", "BYTES"}:
        col_cls = ischema_names[base]
        if args_str.isdigit():
            return cast("TypeEngine[Any]", col_cls(length=int(args_str)))
        return cast("TypeEngine[Any]", col_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


class _SpannerString(sqltypes.String):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_spanner_string_literal


class _SpannerBinary(sqltypes._Binary):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return self._process_bytes_literal

    @staticmethod
    def _process_bytes_literal(value: bytes) -> str:
        return repr(value)


class _SpannerDate(sqltypes.Date):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: f"DATE {_quote_spanner_string_literal(str(value))}"


class _SpannerDateTime(sqltypes.DateTime):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: (
            f"TIMESTAMP {_quote_spanner_string_literal(value.isoformat() if isinstance(value, datetime.datetime) else str(value))}"
        )


class _SpannerTimestamp(sqltypes.TIMESTAMP):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: (
            f"TIMESTAMP {_quote_spanner_string_literal(value.isoformat() if isinstance(value, datetime.datetime) else str(value))}"
        )


class _SpannerArray(sqltypes.ARRAY[Any]):
    def literal_processor(self, dialect: Dialect) -> Any:
        item_processor = self.item_type._cached_literal_processor(dialect)
        if item_processor is None:
            msg = f"Cannot render literal values for ARRAY item type {self.item_type!r}"
            raise NotImplementedError(msg)

        def _process_array_literal(value: Sequence[Any]) -> str:
            return "[" + ", ".join("NULL" if item is None else item_processor(item) for item in value) + "]"

        return _process_array_literal


class _SpannerJSONIndexType(sqltypes.JSON.JSONIndexType):
    __visit_name__ = "json_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_spanner_string_literal


class _SpannerJSONIntIndexType(sqltypes.JSON.JSONIntIndexType):
    __visit_name__ = "json_int_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path


class _SpannerJSONStrIndexType(sqltypes.JSON.JSONStrIndexType):
    __visit_name__ = "json_str_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_spanner_string_literal


class _SpannerJSONPathType(sqltypes.JSON.JSONPathType):
    __visit_name__ = "json_path"

    def bind_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _build_json_path

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path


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

    def visit_try_cast(self, cast: elements.Cast[Any], **kwargs: Any) -> str:
        """Compile try_cast() as Spanner SAFE_CAST(expr AS type)."""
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
            clauses.append(f"ROW DELETION POLICY ({row_deletion_policy})")

        table_options = spanner_opts.get("options")
        if isinstance(table_options, Mapping) and table_options:
            rendered_opts = ", ".join(
                f"{key}={self._format_ddl_option_value(key, val)}" for key, val in table_options.items()
            )
            clauses.append(f"OPTIONS ({rendered_opts})")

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
            return _quote_spanner_string_literal(value)
        msg = f"Unsupported Spanner DDL option value for {key!r}: {value!r}"
        raise TypeError(msg)


class SpannerExecutionContext(DefaultExecutionContext):
    """Execution context for Cloud Spanner GoogleSQL dialects."""

    _saved_conn_options: list[tuple[Any, str, Any]]
    _restore_autocommit: bool
    _restore_autocommit_conn: Any
    _tx_was_open_before_cursor: bool

    def _restore_ddl_autocommit(self) -> None:
        if getattr(self, "_restore_autocommit", False):
            raw_conn = getattr(self, "_restore_autocommit_conn", None)
            self._restore_autocommit = False
            self._restore_autocommit_conn = None
            if raw_conn is not None:
                raw_conn.autocommit = False

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor, temporarily enabling autocommit for DDL outside active transactions."""
        self._restore_autocommit = False
        self._restore_autocommit_conn = None
        self._tx_was_open_before_cursor = False
        dbapi_conn = getattr(self, "_dbapi_connection", None)
        raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
        if getattr(self, "isddl", False):
            if raw_conn is not None and not getattr(raw_conn, "autocommit", True):
                tx_conn = getattr(raw_conn, "_connection", raw_conn)
                tx_open_fn = getattr(tx_conn, "_transaction_open", None)
                if callable(tx_open_fn) and tx_open_fn():
                    is_ro_fn = getattr(self.dialect, "_is_readonly_tx", None)
                    if callable(is_ro_fn) and is_ro_fn(raw_conn):
                        raw_conn.rollback()
                        clear_ro_fn = getattr(self.dialect, "_clear_readonly_tx", None)
                        if callable(clear_ro_fn):
                            clear_ro_fn(raw_conn)
                    else:
                        msg = (
                            "Cloud Spanner does not allow DDL inside an active transaction; "
                            "commit or roll back first, or run DDL with isolation_level='AUTOCOMMIT'."
                        )
                        raise exc.InvalidRequestError(msg)
                raw_conn.autocommit = True
                self._restore_autocommit = True
                self._restore_autocommit_conn = raw_conn
                try:
                    cursor = super().create_cursor()
                except BaseException:
                    self._restore_ddl_autocommit()
                    raise
            else:
                cursor = super().create_cursor()
        else:
            if raw_conn is not None and not getattr(raw_conn, "autocommit", True):
                tx_conn = getattr(raw_conn, "_connection", raw_conn)
                tx_open_fn = getattr(tx_conn, "_transaction_open", None)
                self._tx_was_open_before_cursor = bool(callable(tx_open_fn) and tx_open_fn())
            cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            try:
                cursor.arraysize = arraysize
            except BaseException:
                self._restore_ddl_autocommit()
                raise
        return cursor

    def get_insert_default(self, column: Column[Any]) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without autoincrement assumptions."""
        super_default: Callable[[Column[Any]], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup and forward supported Spanner execution options."""
        try:
            super_pre_exec: Callable[[], None] = super().pre_exec
            super_pre_exec()
            self._saved_conn_options = []
            if not self.execution_options:
                return
            dbapi_conn = getattr(self, "_dbapi_connection", None)
            raw_conn = getattr(dbapi_conn, "driver_connection", dbapi_conn)
            if raw_conn is not None:
                for opt_name in ("read_only", "staleness", "request_priority", "transaction_tag"):
                    value = self.execution_options.get(opt_name)
                    if value is not None and hasattr(raw_conn, opt_name):
                        self._saved_conn_options.append((raw_conn, opt_name, getattr(raw_conn, opt_name, _UNSET)))
                        setattr(raw_conn, opt_name, value)
            cursor = getattr(self, "cursor", None)
            if cursor is not None:
                for opt_name in ("request_tag", "timeout"):
                    value = self.execution_options.get(opt_name)
                    if value is not None and hasattr(cursor, opt_name):
                        setattr(cursor, opt_name, value)
        except BaseException:
            self._restore_ddl_autocommit()
            raise

    def post_exec(self) -> None:
        """Restore connection-level Spanner execution options and DDL autocommit state."""
        try:
            super_post_exec: Callable[[], None] = super().post_exec
            super_post_exec()
        finally:
            saved = getattr(self, "_saved_conn_options", None)
            if saved:
                for raw_conn, opt_name, previous in reversed(saved):
                    if previous is _UNSET:
                        if hasattr(raw_conn, opt_name):
                            delattr(raw_conn, opt_name)
                    else:
                        setattr(raw_conn, opt_name, previous)
                self._saved_conn_options = []
            self._restore_ddl_autocommit()

    def fire_sequence(self, seq: Any, type_: TypeEngine[Any]) -> Any:
        """Execute SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE ...) to obtain the next sequence value."""
        return self._execute_scalar(
            f"SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE {self.identifier_preparer.format_sequence(seq)})",
            type_,
        )


class _SpannerCommonDisconnectMixin:
    """Declarative disconnect and pool-class defaults shared by Spanner and Spangres dialects."""

    _disconnect_sqlstates = _DISCONNECT_SQLSTATES
    _extra_disconnect_phrases = _GCP_DISCONNECT_PHRASES
    _check_connection_closed = True
    _check_grpc_unavailable = True
    _guard_parent_dbapi = True
    _use_null_pool_when_unbrokered = True


class _SpannerDialectMixin(_SpannerCommonDisconnectMixin):
    """Shared SQLAlchemy 2.1 dialect behavior for Cloud Spanner GoogleSQL (+vtb / +vtb_async)."""

    name = "spanner"
    preparer: type[compiler.IdentifierPreparer] = SpannerIdentifierPreparer
    statement_compiler: type[compiler.SQLCompiler] = SpannerSQLCompiler
    ddl_compiler: type[compiler.DDLCompiler] = SpannerDDLCompiler
    type_compiler_cls: Any = SpannerTypeCompiler
    execution_ctx_cls: type[ExecutionContext] = SpannerExecutionContext

    supports_alter = True
    supports_sane_rowcount = False
    supports_sane_multi_rowcount = False
    supports_default_values = False
    supports_sequences = True
    sequences_optional = False
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_uuid = False
    supports_statement_cache = True
    supports_native_enum = False
    supports_native_jsonb = False
    postfetch_lastrowid = False
    insert_returning = True
    update_returning = True
    delete_returning = True
    supports_multivalues_insert = True
    use_insertmanyvalues = False
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False

    ischema_names: dict[str, Any] = {
        "INT64": sqltypes.BIGINT,
        "FLOAT64": sqltypes.FLOAT,
        "FLOAT32": sqltypes.REAL,
        "BOOL": sqltypes.BOOLEAN,
        "STRING": sqltypes.String,
        "BYTES": sqltypes.LargeBinary,
        "NUMERIC": sqltypes.NUMERIC,
        "DATE": sqltypes.DATE,
        "TIMESTAMP": sqltypes.TIMESTAMP,
        "JSON": sqltypes.JSON,
    }

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.String: _SpannerString,
        sqltypes._Binary: _SpannerBinary,
        sqltypes.Date: _SpannerDate,
        sqltypes.DateTime: _SpannerDateTime,
        sqltypes.TIMESTAMP: _SpannerTimestamp,
        sqltypes.ARRAY: _SpannerArray,
        sqltypes.Enum: sqltypes.Enum,
        sqltypes.JSON.JSONIndexType: _SpannerJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: _SpannerJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: _SpannerJSONStrIndexType,
        sqltypes.JSON.JSONPathType: _SpannerJSONPathType,
    }

    construct_arguments: list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None = [
        (
            Table,
            {
                "interleave_in": None,
                "interleave_on_delete": None,
                "interleave_on_delete_cascade": False,
                "options": None,
                "row_deletion_policy": None,
            },
        ),
        (
            Column,
            {
                "allow_commit_timestamp": False,
                "exclude_from_returning": False,
                "options": None,
            },
        ),
        (
            Index,
            {
                "null_filtered": False,
                "storing": None,
                "interleave_in": None,
            },
        ),
        (
            ForeignKeyConstraint,
            {
                "not_enforced": False,
            },
        ),
    ]

    _json_serializer: Any
    _json_deserializer: Any
    _isolation_levels: WeakKeyDictionary[Any, IsolationLevel]
    _readonly_tx_conns: WeakSet[Any]
    _isolation_lock: threading.Lock

    def __init__(
        self,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Cloud Spanner dialect while preserving optional JSON serializer hooks."""
        super().__init__(**kwargs)
        self._isolation_levels = WeakKeyDictionary()
        self._readonly_tx_conns = WeakSet()
        self._isolation_lock = threading.Lock()
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    @staticmethod
    def _is_readonly_statement(statement: str, context: Any) -> bool:
        if context is None or getattr(context, "isddl", False):
            return False
        if (
            getattr(context, "isinsert", False)
            or getattr(context, "isupdate", False)
            or getattr(context, "isdelete", False)
        ):
            return False
        return statement.lstrip().upper().startswith("SELECT")

    def _begin_statement_tx_tracking(self, statement: str, context: Any) -> tuple[Any, bool, bool]:
        if context is None or getattr(context, "isddl", False):
            return None, False, False
        dbapi_conn = getattr(context, "_dbapi_connection", None)
        raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
        if raw_conn is None or getattr(raw_conn, "autocommit", True):
            return None, False, False
        was_open = bool(getattr(context, "_tx_was_open_before_cursor", False))
        is_ro = self._is_readonly_statement(statement, context)
        if not is_ro:
            self._clear_readonly_tx(raw_conn)
        return raw_conn, was_open, is_ro

    def _finish_statement_tx_tracking(self, raw_conn: Any, *, was_open: bool, is_ro: bool) -> None:
        if raw_conn is None or not is_ro or was_open:
            return
        tx_conn = self._isolation_key(raw_conn)
        tx_open_fn = getattr(tx_conn, "_transaction_open", None)
        if callable(tx_open_fn) and tx_open_fn():
            with self._isolation_lock:
                try:
                    self._readonly_tx_conns.add(tx_conn)
                except TypeError:
                    return

    def _is_readonly_tx(self, dbapi_connection: Any) -> bool:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                return key in self._readonly_tx_conns
            except TypeError:
                return False

    def _clear_readonly_tx(self, dbapi_connection: Any) -> None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._readonly_tx_conns.discard(key)
            except TypeError:
                return

    def do_execute(self, cursor: Any, statement: str, parameters: Any, context: Any = None) -> None:
        """Execute a statement directly through the Vertebra DBAPI cursor."""
        raw_conn, was_open, is_ro = self._begin_statement_tx_tracking(statement, context)
        try:
            cursor.execute(statement, parameters)
            self._finish_statement_tx_tracking(raw_conn, was_open=was_open, is_ro=is_ro)
        finally:
            if context is not None and getattr(context, "_restore_autocommit", False):
                context._restore_ddl_autocommit()

    def do_execute_no_params(self, cursor: Any, statement: str, context: Any = None) -> None:
        """Execute a parameterless statement directly through the Vertebra DBAPI cursor."""
        raw_conn, was_open, is_ro = self._begin_statement_tx_tracking(statement, context)
        try:
            cursor.execute(statement)
            self._finish_statement_tx_tracking(raw_conn, was_open=was_open, is_ro=is_ro)
        finally:
            if context is not None and getattr(context, "_restore_autocommit", False):
                context._restore_ddl_autocommit()

    def do_executemany(self, cursor: Any, statement: str, parameters: Any, context: Any = None) -> None:
        """Execute a batch statement directly through the Vertebra DBAPI cursor."""
        if context is not None:
            dbapi_conn = getattr(context, "_dbapi_connection", None)
            raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
            if raw_conn is not None:
                self._clear_readonly_tx(raw_conn)
        cursor.executemany(statement, parameters)

    def do_commit(self, dbapi_connection: Any) -> None:
        """Commit via the Vertebra DBAPI connection without spanner_dbapi trace attributes."""
        self._clear_readonly_tx(dbapi_connection)
        dbapi_connection.commit()

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back via the Vertebra DBAPI connection without spanner_dbapi unwrapping."""
        self._clear_readonly_tx(dbapi_connection)
        dbapi_connection.rollback()

    def do_close(self, dbapi_connection: Any) -> None:
        """Close the Vertebra DBAPI connection cleanly."""
        self._clear_readonly_tx(dbapi_connection)
        self._clear_isolation_level(dbapi_connection)
        dbapi_connection.close()

    def do_terminate(self, dbapi_connection: Any) -> None:
        """Clear recorded isolation state and terminate the DBAPI connection."""
        self._clear_readonly_tx(dbapi_connection)
        self._clear_isolation_level(dbapi_connection)
        super_terminate: Callable[[Any], None] | None = getattr(super(), "do_terminate", None)
        if callable(super_terminate):
            super_terminate(dbapi_connection)
            return
        dbapi_connection.close()

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify Cloud Spanner connection liveness with SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def get_isolation_level_values(self, dbapi_conn: Any) -> Sequence[IsolationLevel]:
        """Return supported Cloud Spanner GoogleSQL isolation levels."""
        _ = dbapi_conn
        return ("AUTOCOMMIT", "SERIALIZABLE", "REPEATABLE READ")

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the current DBAPI connection autocommit setting."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        """Return the active Cloud Spanner isolation level without spanner_dbapi proxies."""
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        recorded = self._get_recorded_isolation_level(dbapi_connection)
        if recorded is not None:
            return recorded
        level = getattr(dbapi_connection, "isolation_level", None)
        return cast("IsolationLevel", str(level).upper()) if level else "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        """Apply Cloud Spanner isolation level or autocommit mode on the DBAPI connection."""
        normalized = level.upper()
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            self._clear_isolation_level(dbapi_connection)
            if hasattr(dbapi_connection, "isolation_level"):
                try:
                    dbapi_connection.isolation_level = None
                except (AttributeError, TypeError):
                    return
            return
        if normalized not in _SPANNER_ISOLATION_LEVELS:
            msg = f"Invalid Cloud Spanner isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        dbapi_connection.autocommit = False
        self._record_isolation_level(dbapi_connection, cast("IsolationLevel", normalized))

    def _isolation_key(self, dbapi_connection: Any) -> Any:
        return getattr(dbapi_connection, "_connection", dbapi_connection)

    def _record_isolation_level(self, dbapi_connection: Any, level: IsolationLevel) -> None:
        if hasattr(dbapi_connection, "isolation_level"):
            try:
                dbapi_connection.isolation_level = level
                self._clear_isolation_level(dbapi_connection)
            except (AttributeError, TypeError):
                pass
            else:
                return
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._isolation_levels[key] = level
            except TypeError:
                return

    def _get_recorded_isolation_level(self, dbapi_connection: Any) -> IsolationLevel | None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                return self._isolation_levels.get(key)
            except TypeError:
                return None

    def _clear_isolation_level(self, dbapi_connection: Any) -> None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._isolation_levels.pop(key, None)
            except TypeError:
                return

    @reflection.cache
    def get_schema_names(self, connection: Connection, **kw: Any) -> list[str]:
        """Reflect Cloud Spanner schema names from INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        stmt = text(
            "SELECT schema_name FROM INFORMATION_SCHEMA.SCHEMATA "
            "WHERE schema_name NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS') "
            "ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_table_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect Cloud Spanner base table names from INFORMATION_SCHEMA.TABLES."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT table_name FROM INFORMATION_SCHEMA.TABLES "
            "WHERE table_schema = :schema_name "
            "AND table_type = 'BASE TABLE' "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": target_schema}).all()]

    @reflection.cache
    def get_view_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect Cloud Spanner view names from INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT table_name FROM INFORMATION_SCHEMA.VIEWS WHERE table_schema = :schema_name ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": target_schema}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: Connection,
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of a Cloud Spanner view from INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT view_definition FROM INFORMATION_SCHEMA.VIEWS "
            "WHERE table_schema = :schema_name "
            "AND table_name = :view_name "
            "LIMIT 1"
        )
        sql_text = connection.scalar(stmt, {"schema_name": target_schema, "view_name": view_name})
        if sql_text is None:
            qualified = f"{schema}.{view_name}" if schema else view_name
            raise exc.NoSuchTableError(qualified)
        return str(sql_text)

    @reflection.cache
    def has_table(self, connection: Connection, table_name: str, schema: str | None = None, **kw: Any) -> bool:
        """Return True when table_name exists in Cloud Spanner INFORMATION_SCHEMA.TABLES."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT 1 FROM INFORMATION_SCHEMA.TABLES "
            "WHERE table_schema = :schema_name "
            "AND table_name = :table_name "
            "LIMIT 1"
        )
        return connection.scalar(stmt, {"schema_name": target_schema, "table_name": table_name}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedColumn]:
        """Reflect Cloud Spanner table or view columns from INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT column_name, spanner_type, is_nullable, column_default, "
            "is_generated, generation_expression, is_identity "
            "FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE table_schema = :schema_name "
            "AND table_name = :table_name "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": target_schema, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).upper() != "NO"
            raw_identity = row["is_identity"]
            is_identity = raw_identity if isinstance(raw_identity, bool) else str(raw_identity or "").upper() == "YES"
            col: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": _resolve_spanner_type(self.ischema_names, str(row["spanner_type"])),
                "nullable": nullable,
                "default": row["column_default"],
                "autoincrement": is_identity,
            }
            if str(row["is_generated"] or "").upper() == "ALWAYS" and row["generation_expression"]:
                col["computed"] = {"sqltext": str(row["generation_expression"]), "persisted": True}
            columns.append(col)
        return columns

    @reflection.cache
    def get_pk_constraint(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> ReflectedPrimaryKeyConstraint:
        """Reflect Cloud Spanner primary key columns from INFORMATION_SCHEMA.INDEX_COLUMNS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT column_name FROM INFORMATION_SCHEMA.INDEX_COLUMNS "
            "WHERE table_schema = :schema_name "
            "AND table_name = :table_name "
            "AND index_name = 'PRIMARY_KEY' "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": target_schema, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return {"constrained_columns": [], "name": None}
        return {
            "constrained_columns": [str(row["column_name"]) for row in rows],
            "name": "PRIMARY_KEY",
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedForeignKeyConstraint]:
        """Reflect Cloud Spanner foreign keys from KEY_COLUMN_USAGE and REFERENTIAL_CONSTRAINTS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT kcu.constraint_name, kcu.column_name, "
            "pk_kcu.table_schema AS referred_schema, "
            "pk_kcu.table_name AS referred_table, "
            "pk_kcu.column_name AS referred_column, "
            "rc.delete_rule "
            "FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS kcu "
            "JOIN INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS AS rc "
            "ON kcu.constraint_catalog = rc.constraint_catalog "
            "AND kcu.constraint_schema = rc.constraint_schema "
            "AND kcu.constraint_name = rc.constraint_name "
            "JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS pk_kcu "
            "ON rc.unique_constraint_catalog = pk_kcu.constraint_catalog "
            "AND rc.unique_constraint_schema = pk_kcu.constraint_schema "
            "AND rc.unique_constraint_name = pk_kcu.constraint_name "
            "AND COALESCE(kcu.position_in_unique_constraint, kcu.ordinal_position) = pk_kcu.ordinal_position "
            "WHERE kcu.table_schema = :schema_name "
            "AND kcu.table_name = :table_name "
            "ORDER BY kcu.constraint_name, kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": target_schema, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            cname = str(row["constraint_name"])
            if cname not in grouped:
                raw_ref_schema = row["referred_schema"]
                referred_schema = (
                    None if (not raw_ref_schema or (schema is None and raw_ref_schema == "")) else str(raw_ref_schema)
                )
                fk_entry: ReflectedForeignKeyConstraint = {
                    "name": cname,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": str(row["referred_table"]),
                    "referred_columns": [],
                }
                delete_rule = row["delete_rule"]
                if delete_rule is not None and str(delete_rule).strip().upper() not in {"", "NO ACTION"}:
                    fk_entry["options"] = {"ondelete": str(delete_rule).strip().upper()}
                grouped[cname] = fk_entry
            grouped[cname]["constrained_columns"].append(str(row["column_name"]))
            grouped[cname]["referred_columns"].append(str(row["referred_column"]))
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedIndex]:
        """Reflect Cloud Spanner secondary indexes from INFORMATION_SCHEMA.INDEXES and INDEX_COLUMNS."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT idx.index_name, idx.is_unique, idx.is_null_filtered, "
            "ic.column_name, ic.ordinal_position, ic.column_ordering "
            "FROM INFORMATION_SCHEMA.INDEXES AS idx "
            "LEFT JOIN INFORMATION_SCHEMA.INDEX_COLUMNS AS ic "
            "ON idx.table_catalog = ic.table_catalog "
            "AND idx.table_schema = ic.table_schema "
            "AND idx.table_name = ic.table_name "
            "AND idx.index_name = ic.index_name "
            "WHERE idx.table_schema = :schema_name "
            "AND idx.table_name = :table_name "
            "AND idx.index_type = 'INDEX' "
            "AND idx.index_name != 'PRIMARY_KEY' "
            "AND COALESCE(idx.spanner_is_managed, FALSE) = FALSE "
            "ORDER BY idx.index_name, ic.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": target_schema, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return []

        grouped: dict[str, dict[str, Any]] = {}
        for row in rows:
            idx_name = str(row["index_name"])
            entry = grouped.get(idx_name)
            if entry is None:
                entry = {
                    "name": idx_name,
                    "column_names": [],
                    "unique": bool(row["is_unique"]),
                    "null_filtered": bool(row["is_null_filtered"]),
                    "storing": [],
                }
                grouped[idx_name] = entry
            col_name = row["column_name"]
            if col_name is not None:
                if row["ordinal_position"] is None and row["column_ordering"] is None:
                    entry["storing"].append(str(col_name))
                else:
                    entry["column_names"].append(str(col_name))

        indexes: list[ReflectedIndex] = []
        for entry in grouped.values():
            idx: ReflectedIndex = {
                "name": entry["name"],
                "column_names": entry["column_names"],
                "unique": entry["unique"],
            }
            dialect_opts: dict[str, Any] = {}
            if entry["null_filtered"]:
                dialect_opts["spanner_null_filtered"] = True
            if entry["storing"]:
                idx["include_columns"] = entry["storing"]
                dialect_opts["spanner_storing"] = entry["storing"]
            if dialect_opts:
                idx["dialect_options"] = dialect_opts
            indexes.append(idx)
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedUniqueConstraint]:
        """Return an empty list because Cloud Spanner enforces uniqueness via UNIQUE indexes."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return []

    @reflection.cache
    def get_sequence_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect Cloud Spanner sequence names from INFORMATION_SCHEMA.SEQUENCES."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text("SELECT name FROM INFORMATION_SCHEMA.SEQUENCES WHERE schema = :schema_name ORDER BY name")
        return [str(name) for name in connection.scalars(stmt, {"schema_name": target_schema}).all()]

    @reflection.cache
    def has_sequence(self, connection: Connection, sequence_name: str, schema: str | None = None, **kw: Any) -> bool:
        """Return True when sequence_name exists in Cloud Spanner INFORMATION_SCHEMA.SEQUENCES."""
        _ = kw
        target_schema = "" if schema is None else schema
        stmt = text(
            "SELECT 1 FROM INFORMATION_SCHEMA.SEQUENCES WHERE schema = :schema_name AND name = :sequence_name LIMIT 1"
        )
        return connection.scalar(stmt, {"schema_name": target_schema, "sequence_name": sequence_name}) is not None

    def _get_default_schema_name(self, connection: Connection) -> str:
        """Return empty string because Cloud Spanner GoogleSQL uses '' as its default schema."""
        _ = connection
        return ""

    def _get_server_version_info(self, connection: Connection) -> None:
        """Return None because Cloud Spanner GoogleSQL does not expose a numeric server version."""
        _ = connection
        return


class _SpangresDialectMixin(_SpannerCommonDisconnectMixin):
    """Shared SQLAlchemy 2.1 dialect behavior for Cloud Spanner PostgreSQL interface (Spangres)."""

    supports_twophase = False

    def get_isolation_level_values(self, dbapi_conn: Any) -> Any:
        """Return supported Spangres isolation levels including AUTOCOMMIT."""
        _ = dbapi_conn
        return ("AUTOCOMMIT", "SERIALIZABLE", "REPEATABLE READ")

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the current DBAPI connection autocommit setting."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        """Query the active Spangres transaction isolation level."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SHOW TRANSACTION ISOLATION LEVEL")
            row = cursor.fetchone()
        finally:
            cursor.close()
        if row is not None and row[0] is not None:
            return cast("IsolationLevel", str(row[0]).upper())
        return "AUTOCOMMIT" if getattr(dbapi_connection, "autocommit", False) else "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        """Apply Spangres isolation level, toggling autocommit for AUTOCOMMIT."""
        normalized = level.upper()
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        if normalized not in _SPANNER_ISOLATION_LEVELS:
            msg = f"Invalid Spangres isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {normalized}")
            cursor.execute("COMMIT")
        finally:
            cursor.close()

    def do_begin_twophase(self, connection: Any, xid: Any) -> None:
        """Reject two-phase commit begin because Spangres does not support XA transactions."""
        _ = (connection, xid)
        self._twophase_unsupported()

    def do_prepare_twophase(self, connection: Any, xid: Any) -> None:
        """Reject two-phase commit prepare because Spangres does not support PREPARE TRANSACTION."""
        _ = (connection, xid)
        self._twophase_unsupported()

    def do_commit_twophase(
        self,
        connection: Any,
        xid: Any,
        is_prepared: bool = True,
        recover: bool = False,
    ) -> None:
        """Reject two-phase commit commit because Spangres does not support COMMIT PREPARED."""
        _ = (connection, xid, is_prepared, recover)
        self._twophase_unsupported()

    def do_rollback_twophase(
        self,
        connection: Any,
        xid: Any,
        is_prepared: bool = True,
        recover: bool = False,
    ) -> None:
        """Reject two-phase commit rollback because Spangres does not support ROLLBACK PREPARED."""
        _ = (connection, xid, is_prepared, recover)
        self._twophase_unsupported()

    def do_recover_twophase(self, connection: Any) -> list[Any]:
        """Reject two-phase commit recovery because Spangres has no pg_prepared_xacts."""
        _ = connection
        self._twophase_unsupported()

    def _twophase_unsupported(self) -> NoReturn:
        msg = "Cloud Spanner Spangres does not support two-phase commit (XA / PREPARE TRANSACTION)"
        raise exc.NotSupportedError(None, None, DbapiNotSupportedError(msg))


class SyncSpannerDialect(_SpannerDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Cloud Spanner GoogleSQL (+vtb / +vertebra)."""

    name = "spanner"
    driver = "vtb"
    supports_statement_cache = True


class AsyncSpannerDialect(_SpannerDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Cloud Spanner GoogleSQL (+vtb_async / +vertebra_async)."""

    name = "spanner"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


class SyncSpangresDialect(_SpangresDialectMixin, _SyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 synchronous dialect for Spanner Spangres (+vtb / +vertebra)."""

    name = "spangres"
    driver = "vtb"
    default_paramstyle = "numeric_dollar"
    paramstyle = "numeric_dollar"
    positional = True
    supports_statement_cache = True
    supports_native_jsonb = True


class AsyncSpangresDialect(_SpangresDialectMixin, _AsyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Spanner Spangres (+vtb_async / +vertebra_async)."""

    name = "spangres"
    driver = "vtb_async"
    is_async = True
    default_paramstyle = "numeric_dollar"
    paramstyle = "numeric_dollar"
    positional = True
    supports_statement_cache = True
    supports_native_jsonb = True


if _SpannerDialectMixin.construct_arguments is not None:
    cast("Any", DialectKWArgs)._kw_registry.setdefault(
        "spanner",
        dict(_SpannerDialectMixin.construct_arguments),
    )
