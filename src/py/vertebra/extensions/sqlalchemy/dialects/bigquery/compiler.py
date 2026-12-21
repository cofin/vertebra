"""Google BigQuery SQLAlchemy identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import datetime
import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc
from sqlalchemy.schema import Column, PrimaryKeyConstraint, Table
from sqlalchemy.sql import compiler, sqltypes
from sqlalchemy.sql.elements import Label

from vertebra.extensions.sqlalchemy.dialects._base import (
    _BacktickIdentifierPreparer,
    _DeclarativeTypeCompiler,
    _GoogleSQLCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery.types import quote_bq_string_literal

if TYPE_CHECKING:
    from sqlalchemy.sql.schema import CheckConstraint, ForeignKeyConstraint, UniqueConstraint

__all__ = (
    "BigQueryCompiler",
    "BigQueryDDLCompiler",
    "BigQueryIdentifierPreparer",
    "BigQueryTypeCompiler",
)

_ILLEGAL_LABEL_CHARS_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")
_MS_PER_DAY: Final[int] = 86_400_000

_TIME_PARTITIONING_SPECS: Final[dict[str, tuple[str, frozenset[str]]]] = {
    "TIMESTAMP": ("TIMESTAMP_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATETIME": ("DATETIME_TRUNC", frozenset({"DAY", "HOUR", "MONTH", "YEAR"})),
    "DATE": ("DATE_TRUNC", frozenset({"DAY", "MONTH", "YEAR"})),
}


class BigQueryIdentifierPreparer(_BacktickIdentifierPreparer):
    """Identifier preparer quoting BigQuery identifiers with backticks."""

    _escape_with_backslash = True
    _dialect_label = "BigQuery"

    def quote_schema(self, schema: str) -> str:
        """Quote a BigQuery dataset or project.dataset schema identifier."""
        return self._quote_dotted_schema(schema)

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
        return self._format_dotted_table(table, use_schema=use_schema, name=name)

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


class BigQueryTypeCompiler(_DeclarativeTypeCompiler):
    """Type compiler mapping SQLAlchemy generic types to BigQuery Standard SQL."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "INTEGER": "INT64",
        "BIGINT": "INT64",
        "SMALLINT": "INT64",
        "FLOAT": "FLOAT64",
        "REAL": "FLOAT64",
        "DOUBLE": "FLOAT64",
        "DOUBLE_PRECISION": "FLOAT64",
        "BOOLEAN": "BOOL",
        "enum": "STRING",
        "UUID": "STRING",
        "uuid": "STRING",
        "JSON": "JSON",
        "json_int_index": "INT64",
        "json_str_index": "STRING",
        "json_index": "STRING",
        "json_path": "STRING",
        "GEOGRAPHY": "GEOGRAPHY",
        "geography": "GEOGRAPHY",
    }
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {
        "CHAR": "STRING",
        "NCHAR": "STRING",
        "VARCHAR": "STRING",
        "NVARCHAR": "STRING",
        "TEXT": "STRING",
        "CLOB": "STRING",
        "NCLOB": "STRING",
        "VARBINARY": "BINARY",
        "BLOB": "BINARY",
        "DECIMAL": "NUMERIC",
        "struct": "STRUCT",
    }

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render BigQuery STRING with optional length constraint in column definitions."""
        if type_.length is not None and isinstance(kw.get("type_expression"), Column):
            return f"STRING({type_.length})"
        return "STRING"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Render BigQuery BYTES with optional length constraint in column definitions."""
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


class BigQueryCompiler(_GoogleSQLCompiler):
    """SQL statement compiler for BigQuery Standard SQL with @param named binds."""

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
