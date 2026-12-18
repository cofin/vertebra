"""SQLAlchemy 2.1 synchronous and asynchronous dialects for Google BigQuery (+vtb / +vertebra)."""

import datetime
import re
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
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
from sqlalchemy.schema import Column, PrimaryKeyConstraint, SchemaItem, Table
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.elements import BindParameter, ClauseElement, Label
from sqlalchemy.sql.type_api import TypeEngine, UserDefinedType

from vertebra.extensions.sqlalchemy.dialects._base import (
    _DISCONNECT_SQLSTATES,
    _GCP_DISCONNECT_PHRASES,
    _AsyncDialectMixin,
    _SyncDialectMixin,
)
from vertebra.extensions.sqlalchemy.types import BigQueryGeography

if TYPE_CHECKING:
    from sqlalchemy.sql.schema import CheckConstraint, ForeignKeyConstraint, UniqueConstraint

__all__ = (
    "AsyncBigQueryDialect",
    "SyncBigQueryDialect",
)

_CONTROL_CHARACTERS_RE = re.compile(r"[\x00-\x1f\x7f]")
_UNESCAPE_IDENTIFIER_RE = re.compile(r"\\([\\`])")
_ILLEGAL_LABEL_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
_VALID_BQ_BIND_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_BQ_BIND_CHARS_RE = re.compile(r"[^A-Za-z0-9_]")
_SIMPLE_JSON_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_VALID_BQ_LOCATION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
_VALID_BQ_SCOPE_PART_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_:-]*(?:\.[A-Za-z0-9_][A-Za-z0-9_:-]*)*$")
_MAX_BIGQUERY_LIMIT = 9223372036854775807
_MS_PER_DAY = 86_400_000

_TIME_PARTITIONING_SPECS: dict[str, tuple[str, frozenset[str]]] = {
    "TIMESTAMP": ("TIMESTAMP_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATETIME": ("DATETIME_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATE": ("DATE_TRUNC", frozenset({"DAY", "MONTH", "YEAR"})),
}


def _quote_bq_string_literal(value: str) -> str:
    """Format a Python string as a BigQuery Standard SQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def _format_json_path_segment(segment: Any) -> str:
    """Format a single JSON path key or array index for BigQuery JSONPath."""
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def _build_json_path(path_value: Any) -> str:
    """Build an unquoted BigQuery JSONPath string from a key, index, or path sequence."""
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_json_path_segment(part) for part in path_value)
    else:
        suffix = _format_json_path_segment(path_value)
    return f"${suffix}"


def _format_json_path(path_value: Any) -> str:
    """Format a scalar key, integer index, or sequence path as a BigQuery JSONPath literal."""
    return _quote_bq_string_literal(_build_json_path(path_value))


class _BQString(sqltypes.String):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_bq_string_literal


class _BQBinary(sqltypes._Binary):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return self._process_bytes_literal

    @staticmethod
    def _process_bytes_literal(value: bytes) -> str:
        return repr(value)


class _BQDate(sqltypes.Date):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: f"DATE {_quote_bq_string_literal(str(value))}"


class _BQDateTime(sqltypes.DateTime):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: f"DATETIME {_quote_bq_string_literal(str(value))}"


class _BQTime(sqltypes.Time):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: f"TIME {_quote_bq_string_literal(str(value))}"


class _BQTimestamp(sqltypes.TIMESTAMP):
    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return lambda value: f"TIMESTAMP {_quote_bq_string_literal(str(value))}"


class _BQArray(sqltypes.ARRAY[Any]):
    def literal_processor(self, dialect: Dialect) -> Any:
        item_processor = self.item_type._cached_literal_processor(dialect)
        if item_processor is None:
            msg = f"Cannot render literal values for ARRAY item type {self.item_type!r}"
            raise NotImplementedError(msg)

        def _process_array_literal(value: Sequence[Any]) -> str:
            return "[" + ", ".join(item_processor(item) for item in value) + "]"

        return _process_array_literal


class _BQJSONIndexType(sqltypes.JSON.JSONIndexType):
    __visit_name__ = "json_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_bq_string_literal


class _BQJSONIntIndexType(sqltypes.JSON.JSONIntIndexType):
    __visit_name__ = "json_int_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path


class _BQJSONStrIndexType(sqltypes.JSON.JSONStrIndexType):
    __visit_name__ = "json_str_index"

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path

    def string_literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _quote_bq_string_literal


class _BQJSONPathType(sqltypes.JSON.JSONPathType):
    __visit_name__ = "json_path"

    def bind_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _build_json_path

    def literal_processor(self, dialect: Dialect) -> Any:
        _ = dialect
        return _format_json_path


class _BigQueryStruct(UserDefinedType[Any]):
    __visit_name__ = "STRUCT"
    cache_ok = True

    def __init__(self, fields: Sequence[tuple[str, Any]] = ()) -> None:
        self.fields = tuple(fields)

    def get_col_spec(self, **kw: Any) -> str:
        _ = kw
        return "STRUCT<>"


def _split_top_level_bq(expr: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    for ch in expr:
        if ch in {"(", "<"}:
            depth += 1
            buf.append(ch)
        elif ch in {")", ">"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf.clear()
        else:
            buf.append(ch)
    trailing = "".join(buf).strip()
    if trailing:
        parts.append(trailing)
    return parts


def _resolve_bigquery_type(ischema_names: Mapping[str, Any], raw_type: str) -> TypeEngine[Any]:
    dtype = raw_type.strip()
    upper = dtype.upper()
    if upper.startswith("ARRAY<") and dtype.endswith(">"):
        inner_type = _resolve_bigquery_type(ischema_names, dtype[6:-1])
        return sqltypes.ARRAY(inner_type)
    if upper.startswith("STRUCT<") and dtype.endswith(">"):
        inner = dtype[7:-1].strip()
        if not inner:
            return _BigQueryStruct(())
        fields: list[tuple[str, TypeEngine[Any]]] = []
        for item in _split_top_level_bq(inner):
            tokens = item.strip().split(None, 1)
            if len(tokens) == 2:
                field_name = tokens[0].strip("`")
                fields.append((field_name, _resolve_bigquery_type(ischema_names, tokens[1])))
        return _BigQueryStruct(fields)

    base = dtype.split("(", 1)[0].strip().upper()
    args_str = dtype.split("(", 1)[1][:-1].strip() if "(" in dtype and dtype.endswith(")") else ""
    if base in {"NUMERIC", "BIGNUMERIC", "DECIMAL"}:
        if args_str:
            num_parts = [p.strip() for p in args_str.split(",") if p.strip()]
            precision = int(num_parts[0])
            scale = int(num_parts[1]) if len(num_parts) > 1 else None
            return sqltypes.NUMERIC(precision=precision, scale=scale)
        return sqltypes.NUMERIC()
    if base in {"STRING", "BYTES"}:
        col_cls = ischema_names[base]
        if args_str.isdigit():
            return cast("TypeEngine[Any]", col_cls(length=int(args_str)))
        return cast("TypeEngine[Any]", col_cls())

    target_cls = ischema_names.get(base)
    if target_cls is None:
        return sqltypes.NullType()
    return cast("TypeEngine[Any]", target_cls())


def _clean_bq_scope_part(value: str) -> str:
    cleaned = value.strip()
    if cleaned.startswith("`") and cleaned.endswith("`"):
        cleaned = cleaned[1:-1]
    if (
        not cleaned
        or "`" in cleaned
        or _CONTROL_CHARACTERS_RE.search(cleaned)
        or not _VALID_BQ_SCOPE_PART_RE.match(cleaned)
    ):
        msg = f"Invalid BigQuery metadata identifier: {value!r}"
        raise exc.ArgumentError(msg)
    return cleaned


def _validate_bq_location(location: str) -> str:
    cleaned = location.strip()
    if not cleaned or not _VALID_BQ_LOCATION_RE.match(cleaned):
        msg = f"Invalid BigQuery location: {location!r}"
        raise ValueError(msg)
    normalized = cleaned.lower()
    return normalized if normalized.startswith("region-") else f"region-{normalized}"


def _format_bq_schemata_table(project_id: str | None, region_qualifier: str) -> str:
    if project_id:
        return f"`{project_id}`.`{region_qualifier}`.INFORMATION_SCHEMA.SCHEMATA"
    return f"`{region_qualifier}`.INFORMATION_SCHEMA.SCHEMATA"


def _format_bq_info_schema_table(project_id: str | None, dataset_id: str | None, view_name: str) -> str:
    if dataset_id and project_id:
        return f"`{project_id}.{dataset_id}.INFORMATION_SCHEMA.{view_name}`"
    if dataset_id:
        return f"`{dataset_id}.INFORMATION_SCHEMA.{view_name}`"
    if project_id:
        return f"`{project_id}.INFORMATION_SCHEMA.{view_name}`"
    return f"INFORMATION_SCHEMA.{view_name}"


def _unquote_bq_option_string(raw_value: Any) -> str | None:
    if raw_value is None:
        return None
    text_val = str(raw_value)
    if len(text_val) >= 2 and text_val[0] == text_val[-1] and text_val[0] in {'"', "'"}:
        quote = text_val[0]
        return text_val[1:-1].replace(f"\\{quote}", quote).replace("\\\\", "\\")
    return text_val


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
            colspec = f"{colspec} OPTIONS(description={_quote_bq_string_literal(column.comment)})"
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
        return f"ALTER TABLE {table_name} SET OPTIONS(description={_quote_bq_string_literal(create.element.comment)})"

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
            return _quote_bq_string_literal(value)
        if isinstance(value, datetime.datetime):
            return f"TIMESTAMP {_quote_bq_string_literal(value.isoformat())}"
        msg = f"Unsupported BigQuery option value for {key!r}: {value!r}"
        raise TypeError(msg)


class BigQueryExecutionContext(DefaultExecutionContext):
    """Execution context for Vertebra BigQuery dialects."""

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor and apply configured dialect arraysize when present."""
        cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            cursor.arraysize = arraysize
        return cursor

    def get_insert_default(self, column: Column[Any]) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without autoincrement assumptions."""
        super_default: Callable[[Column[Any]], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup cleanly for BigQuery DBAPI statements."""
        super_pre_exec: Callable[[], None] = super().pre_exec
        super_pre_exec()


class _BigQueryDialectMixin:
    """Shared SQLAlchemy 2.1 dialect behavior for Google BigQuery (+vtb / +vtb_async)."""

    name = "bigquery"
    preparer: type[compiler.IdentifierPreparer] = BigQueryIdentifierPreparer
    statement_compiler: type[compiler.SQLCompiler] = BigQueryCompiler
    ddl_compiler: type[compiler.DDLCompiler] = BigQueryDDLCompiler
    type_compiler_cls: Any = BigQueryTypeCompiler
    execution_ctx_cls: type["ExecutionContext"] = BigQueryExecutionContext

    supports_alter = True
    supports_comments = True
    inline_comments = True
    supports_pk_autoincrement = False
    supports_default_values = False
    supports_empty_insert = False
    supports_multivalues_insert = True
    supports_sequences = False
    supports_identity_columns = False
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_jsonb = False
    supports_native_uuid = False
    postfetch_lastrowid = False
    insert_returning = False
    update_returning = False
    delete_returning = False
    implicit_returning = False
    supports_statement_cache = True
    requires_name_normalize = False
    supports_unicode_statements = True
    supports_unicode_binds = True
    supports_simple_order_by_label = True
    preexecute_autoincrement_sequences = False
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False

    ischema_names: dict[str, Any] = {
        "INT64": sqltypes.BIGINT,
        "INTEGER": sqltypes.BIGINT,
        "FLOAT64": sqltypes.FLOAT,
        "FLOAT": sqltypes.FLOAT,
        "BOOL": sqltypes.BOOLEAN,
        "BOOLEAN": sqltypes.BOOLEAN,
        "STRING": sqltypes.String,
        "BYTES": sqltypes.LargeBinary,
        "NUMERIC": sqltypes.NUMERIC,
        "BIGNUMERIC": sqltypes.NUMERIC,
        "DATE": sqltypes.DATE,
        "DATETIME": sqltypes.DATETIME,
        "TIME": sqltypes.TIME,
        "TIMESTAMP": sqltypes.TIMESTAMP,
        "JSON": sqltypes.JSON,
        "GEOGRAPHY": BigQueryGeography,
        "RECORD": _BigQueryStruct,
        "STRUCT": _BigQueryStruct,
    }

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.String: _BQString,
        sqltypes._Binary: _BQBinary,
        sqltypes.Date: _BQDate,
        sqltypes.DateTime: _BQDateTime,
        sqltypes.Time: _BQTime,
        sqltypes.TIMESTAMP: _BQTimestamp,
        sqltypes.ARRAY: _BQArray,
        sqltypes.Enum: sqltypes.Enum,
        sqltypes.JSON.JSONIndexType: _BQJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: _BQJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: _BQJSONStrIndexType,
        sqltypes.JSON.JSONPathType: _BQJSONPathType,
    }

    construct_arguments: list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None = [
        (
            Table,
            {
                "time_partitioning": None,
                "range_partitioning": None,
                "clustering": None,
                "clustering_fields": None,
                "description": None,
                "friendly_name": None,
                "expiration_timestamp": None,
                "require_partition_filter": None,
                "default_rounding_mode": None,
                "partition_expiration_days": None,
            },
        ),
    ]

    _json_serializer: Any
    _json_deserializer: Any
    _disconnect_sqlstates = _DISCONNECT_SQLSTATES
    _extra_disconnect_phrases = _GCP_DISCONNECT_PHRASES
    _check_connection_closed = True
    _check_grpc_unavailable = True
    _guard_parent_dbapi = True
    _use_null_pool_when_unbrokered = True

    def __init__(
        self,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        arraysize: int = 5000,
        location: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the BigQuery dialect while preserving optional JSON serializer hooks."""
        super().__init__(**kwargs)
        self.arraysize = arraysize
        self.location = location
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify BigQuery connection liveness with SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back the active BigQuery DBAPI transaction cleanly."""
        rollback_fn = getattr(dbapi_connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    @reflection.cache
    def get_schema_names(self, connection: Connection, **kw: Any) -> list[str]:
        """Reflect BigQuery dataset names from region-qualified INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        project_id, _ = self._resolve_bq_scope(connection, None)
        region_qualifier = self._resolve_bq_location(connection)
        schemata_table = _format_bq_schemata_table(project_id, region_qualifier)
        stmt = text(f"SELECT schema_name FROM {schemata_table} ORDER BY schema_name")
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_table_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect BigQuery table names from INFORMATION_SCHEMA.TABLES."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        tables_table = _format_bq_info_schema_table(project_id, dataset_id, "TABLES")
        stmt = text(
            f"SELECT table_name FROM {tables_table} "
            "WHERE table_type IN ('BASE TABLE', 'EXTERNAL', 'CLONE', 'SNAPSHOT') "
            "AND (:schema_name IS NULL OR table_schema = :schema_name) "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": dataset_id}).all()]

    @reflection.cache
    def get_view_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect BigQuery view names from INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        views_table = _format_bq_info_schema_table(project_id, dataset_id, "VIEWS")
        stmt = text(
            f"SELECT table_name FROM {views_table} "
            "WHERE (:schema_name IS NULL OR table_schema = :schema_name) "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": dataset_id}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: Connection,
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of a BigQuery view from INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        views_table = _format_bq_info_schema_table(project_id, dataset_id, "VIEWS")
        stmt = text(
            f"SELECT view_definition FROM {views_table} "
            "WHERE table_name = :view_name "
            "AND (:schema_name IS NULL OR table_schema = :schema_name) "
            "LIMIT 1"
        )
        sql_text = connection.scalar(stmt, {"view_name": view_name, "schema_name": dataset_id})
        if sql_text is None:
            qualified = f"{schema}.{view_name}" if schema else view_name
            raise exc.NoSuchTableError(qualified)
        return str(sql_text)

    @reflection.cache
    def has_table(self, connection: Connection, table_name: str, schema: str | None = None, **kw: Any) -> bool:
        """Return True when table_name exists in BigQuery INFORMATION_SCHEMA.TABLES."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        tables_table = _format_bq_info_schema_table(project_id, dataset_id, "TABLES")
        stmt = text(
            f"SELECT 1 FROM {tables_table} "
            "WHERE table_name = :table_name "
            "AND (:schema_name IS NULL OR table_schema = :schema_name) "
            "LIMIT 1"
        )
        return connection.scalar(stmt, {"table_name": table_name, "schema_name": dataset_id}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedColumn]:
        """Reflect BigQuery table or view columns from INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        columns_table = _format_bq_info_schema_table(project_id, dataset_id, "COLUMNS")
        stmt = text(
            f"SELECT column_name, data_type, is_nullable, column_default "
            f"FROM {columns_table} "
            "WHERE table_name = :table_name "
            "AND (:schema_name IS NULL OR table_schema = :schema_name) "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"table_name": table_name, "schema_name": dataset_id}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).upper() != "NO"
            columns.append(
                {
                    "name": str(row["column_name"]),
                    "type": _resolve_bigquery_type(self.ischema_names, str(row["data_type"])),
                    "nullable": nullable,
                    "default": row["column_default"],
                    "autoincrement": False,
                }
            )
        return columns

    @reflection.cache
    def get_pk_constraint(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> ReflectedPrimaryKeyConstraint:
        """Reflect BigQuery NOT ENFORCED primary keys from TABLE_CONSTRAINTS and KEY_COLUMN_USAGE."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        tc_table = _format_bq_info_schema_table(project_id, dataset_id, "TABLE_CONSTRAINTS")
        kcu_table = _format_bq_info_schema_table(project_id, dataset_id, "KEY_COLUMN_USAGE")
        stmt = text(
            f"SELECT tc.constraint_name, kcu.column_name "
            f"FROM {tc_table} AS tc "
            f"JOIN {kcu_table} AS kcu "
            "ON tc.constraint_catalog = kcu.constraint_catalog "
            "AND tc.constraint_schema = kcu.constraint_schema "
            "AND tc.constraint_name = kcu.constraint_name "
            "AND tc.table_name = kcu.table_name "
            "WHERE tc.table_name = :table_name "
            "AND (:schema_name IS NULL OR tc.table_schema = :schema_name) "
            "AND tc.constraint_type = 'PRIMARY KEY' "
            "ORDER BY kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"table_name": table_name, "schema_name": dataset_id}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return {"constrained_columns": [], "name": None}
        return {
            "constrained_columns": [str(row["column_name"]) for row in rows],
            "name": rows[0]["constraint_name"],
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedForeignKeyConstraint]:
        """Reflect BigQuery NOT ENFORCED foreign keys from KEY_COLUMN_USAGE and REFERENTIAL_CONSTRAINTS."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        kcu_table = _format_bq_info_schema_table(project_id, dataset_id, "KEY_COLUMN_USAGE")
        rc_table = _format_bq_info_schema_table(project_id, dataset_id, "REFERENTIAL_CONSTRAINTS")
        stmt = text(
            f"SELECT kcu.constraint_name, kcu.column_name, "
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
            "WHERE kcu.table_name = :table_name "
            "AND (:schema_name IS NULL OR kcu.table_schema = :schema_name) "
            "ORDER BY kcu.constraint_name, kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"table_name": table_name, "schema_name": dataset_id}).mappings().all()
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
                    None
                    if (schema is None and raw_ref_schema == dataset_id)
                    else (str(raw_ref_schema) if raw_ref_schema else None)
                )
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
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedIndex]:
        """Reflect BigQuery search indexes from INFORMATION_SCHEMA.SEARCH_INDEXES."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        si_table = _format_bq_info_schema_table(project_id, dataset_id, "SEARCH_INDEXES")
        sic_table = _format_bq_info_schema_table(project_id, dataset_id, "SEARCH_INDEX_COLUMNS")
        stmt = text(
            f"SELECT si.index_name, sic.index_field_path AS column_name "
            f"FROM {si_table} AS si "
            f"LEFT JOIN {sic_table} AS sic "
            "ON si.index_catalog = sic.index_catalog "
            "AND si.index_schema = sic.index_schema "
            "AND si.table_name = sic.table_name "
            "AND si.index_name = sic.index_name "
            "WHERE si.table_name = :table_name "
            "AND (:schema_name IS NULL OR si.index_schema = :schema_name) "
            "ORDER BY si.index_name, sic.index_field_path"
        )
        rows = connection.execute(stmt, {"table_name": table_name, "schema_name": dataset_id}).mappings().all()
        grouped: dict[str, list[str | None]] = {}
        for row in rows:
            idx_name = str(row["index_name"])
            col_name = row["column_name"]
            bucket = grouped.setdefault(idx_name, [])
            if col_name is not None:
                bucket.append(str(col_name))
        return [
            {
                "name": idx_name,
                "column_names": cols,
                "unique": False,
            }
            for idx_name, cols in grouped.items()
        ]

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedUniqueConstraint]:
        """Return an empty list because BigQuery does not enforce UNIQUE constraints."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return []

    @reflection.cache
    def get_check_constraints(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedCheckConstraint]:
        """Return an empty list because BigQuery does not support CHECK constraints."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return []

    @reflection.cache
    def get_table_comment(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> ReflectedTableComment:
        """Reflect table description from BigQuery INFORMATION_SCHEMA.TABLE_OPTIONS."""
        _ = kw
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        opts_table = _format_bq_info_schema_table(project_id, dataset_id, "TABLE_OPTIONS")
        stmt = text(
            f"SELECT option_value FROM {opts_table} "
            "WHERE table_name = :table_name "
            "AND (:schema_name IS NULL OR table_schema = :schema_name) "
            "AND option_name = 'description' "
            "LIMIT 1"
        )
        row = connection.execute(stmt, {"table_name": table_name, "schema_name": dataset_id}).mappings().first()
        if row is None:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return {"text": None}
        return {"text": _unquote_bq_option_string(row["option_value"])}

    def _get_server_version_info(self, connection: Connection) -> None:
        """Return None because BigQuery does not expose a numeric server version."""
        _ = connection
        return

    def _get_url_project_dataset(self, connection: Connection) -> tuple[str | None, str | None]:
        url = getattr(getattr(connection, "engine", None), "url", None)
        if url is None:
            default_schema = getattr(self, "default_schema_name", None)
            return None, str(default_schema) if default_schema else None
        project_id = str(url.host).strip() if url.host else None
        dataset_id: str | None = None
        if url.database:
            parts = [seg for seg in str(url.database).split("/") if seg]
            if project_id is None:
                if len(parts) == 1:
                    project_id = parts[0]
                elif len(parts) == 2:
                    project_id = parts[0]
                    dataset_id = parts[1]
                elif len(parts) > 2:
                    msg = f"Invalid BigQuery URL path: {url.database!r}"
                    raise exc.ArgumentError(msg)
            elif len(parts) == 1:
                dataset_id = parts[0]
            elif len(parts) > 1:
                msg = f"Invalid BigQuery URL path: {url.database!r}"
                raise exc.ArgumentError(msg)
        query = getattr(url, "query", None) or {}
        if dataset_id is None:
            raw_dataset = query.get("dataset_id") or query.get("dataset")
            if isinstance(raw_dataset, (tuple, list)):
                dataset_id = str(raw_dataset[-1]) if raw_dataset else None
            elif raw_dataset is not None:
                dataset_id = str(raw_dataset)
        if dataset_id is None:
            default_schema = getattr(self, "default_schema_name", None)
            dataset_id = str(default_schema) if default_schema else None
        return project_id, dataset_id

    def _resolve_bq_location(self, connection: Connection) -> str:
        raw_location: str | None = None
        url = getattr(getattr(connection, "engine", None), "url", None)
        if url is not None:
            query = getattr(url, "query", None) or {}
            url_loc = query.get("location")
            if isinstance(url_loc, (tuple, list)):
                raw_location = str(url_loc[-1]) if url_loc else None
            elif url_loc is not None:
                raw_location = str(url_loc)
        if raw_location is None:
            raw_conn = getattr(connection, "connection", None)
            dbapi_conn = getattr(raw_conn, "dbapi_connection", None)
            cfg = getattr(dbapi_conn, "config", None)
            cfg_loc = getattr(cfg, "location", None)
            if isinstance(cfg_loc, str) and cfg_loc.strip():
                raw_location = cfg_loc
        if raw_location is None:
            dialect_loc = getattr(self, "location", None)
            if isinstance(dialect_loc, str) and dialect_loc.strip():
                raw_location = dialect_loc
        return _validate_bq_location(raw_location if raw_location is not None else "US")

    def _resolve_bq_scope(self, connection: Connection, schema: str | None) -> tuple[str | None, str | None]:
        url_project, url_dataset = self._get_url_project_dataset(connection)
        if schema is not None and schema.strip():
            raw_parts = schema.split(".")
            if any(not part.strip() for part in raw_parts) or len(raw_parts) > 2:
                msg = f"Invalid BigQuery schema identifier: {schema!r}"
                raise exc.ArgumentError(msg)
            parts = [_clean_bq_scope_part(part) for part in raw_parts]
            if len(parts) == 2:
                return parts[0], parts[1]
            return _clean_bq_scope_part(url_project) if url_project else None, parts[0]
        resolved_project = _clean_bq_scope_part(url_project) if url_project else None
        resolved_dataset = _clean_bq_scope_part(url_dataset) if url_dataset else None
        return resolved_project, resolved_dataset

    def _get_default_schema_name(self, connection: Connection) -> str:
        """Return the dataset from the connection URL as the default schema name."""
        _, dataset_id = self._resolve_bq_scope(connection, None)
        if not dataset_id:
            raise NotImplementedError
        return dataset_id


class SyncBigQueryDialect(_BigQueryDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Google BigQuery (+vtb / +vertebra)."""

    name = "bigquery"
    driver = "vtb"
    supports_statement_cache = True


class AsyncBigQueryDialect(_BigQueryDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Google BigQuery (+vtb_async / +vertebra_async)."""

    name = "bigquery"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


if _BigQueryDialectMixin.construct_arguments is not None:
    cast("Any", DialectKWArgs)._kw_registry.setdefault(
        "bigquery",
        dict(_BigQueryDialectMixin.construct_arguments),
    )
