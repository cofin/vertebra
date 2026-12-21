"""Cloud Spanner GoogleSQL identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any, ClassVar, cast

from sqlalchemy.schema import Column, ForeignKeyConstraint, PrimaryKeyConstraint, Table, UniqueConstraint
from sqlalchemy.sql import compiler, elements, sqltypes

from vertebra.extensions.sqlalchemy.dialects._base import (
    _BacktickIdentifierPreparer,
    _DeclarativeTypeCompiler,
    _GoogleSQLCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.spanner.types import quote_spanner_string_literal

__all__ = (
    "SpannerDDLCompiler",
    "SpannerIdentifierPreparer",
    "SpannerSQLCompiler",
    "SpannerTypeCompiler",
)

_VALID_SPANNER_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ROW_DELETION_POLICY_RE = re.compile(
    r"^\s*OLDER_THAN\s*\(\s*`?([A-Za-z_][A-Za-z0-9_]*)`?\s*,\s*INTERVAL\s+(\d+)\s+DAY\s*\)\s*$",
    re.IGNORECASE,
)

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


class SpannerIdentifierPreparer(_BacktickIdentifierPreparer):
    """Identifier preparer quoting Cloud Spanner GoogleSQL identifiers with backticks."""

    _escape_with_backslash = True
    _dialect_label = "Spanner"
    reserved_words = compiler.RESERVED_WORDS | _SPANNER_RESERVED_WORDS
    reserved_words_lc = {word.lower() for word in reserved_words}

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


class SpannerTypeCompiler(_DeclarativeTypeCompiler):
    """Type compiler mapping SQLAlchemy types to Cloud Spanner GoogleSQL data types."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "INTEGER": "INT64",
        "BIGINT": "INT64",
        "SMALLINT": "INT64",
        "REAL": "FLOAT32",
        "DOUBLE": "FLOAT64",
        "DOUBLE_PRECISION": "FLOAT64",
        "BOOLEAN": "BOOL",
        "NUMERIC": "NUMERIC",
        "DECIMAL": "NUMERIC",
        "DATE": "DATE",
        "DATETIME": "TIMESTAMP",
        "TIMESTAMP": "TIMESTAMP",
        "JSON": "JSON",
        "json_int_index": "INT64",
        "json_str_index": "STRING",
        "json_index": "STRING",
        "json_path": "STRING",
    }
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {
        "VARCHAR": "STRING",
        "CHAR": "STRING",
        "NCHAR": "STRING",
        "NVARCHAR": "STRING",
        "TEXT": "STRING",
        "CLOB": "STRING",
        "NCLOB": "STRING",
        "unicode": "STRING",
        "unicode_text": "STRING",
        "uuid": "UUID",
        "VARBINARY": "BINARY",
        "BLOB": "BINARY",
        "large_binary": "BINARY",
    }

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Render Spanner FLOAT32 for <=24-bit floats and FLOAT64 otherwise."""
        _ = kw
        return "FLOAT32" if type_.precision is not None and type_.precision <= 24 else "FLOAT64"

    def visit_STRING(self, type_: sqltypes.String, **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(N)/STRING(MAX) in DDL."""
        if self._is_cast_context(kw):
            return "STRING"
        return f"STRING({type_.length or 'MAX'})"

    def visit_enum(self, type_: sqltypes.Enum, **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(MAX) for non-native Enum columns."""
        _ = type_
        return "STRING" if self._is_cast_context(kw) else "STRING(MAX)"

    def visit_UUID(self, type_: sqltypes.Uuid[Any], **kw: Any) -> str:
        """Render Spanner STRING in cast contexts or STRING(36) for UUID columns."""
        _ = type_
        return "STRING" if self._is_cast_context(kw) else "STRING(36)"

    def visit_BINARY(self, type_: sqltypes.BINARY, **kw: Any) -> str:
        """Render Spanner BYTES in cast contexts or BYTES(N)/BYTES(MAX) in DDL."""
        if self._is_cast_context(kw):
            return "BYTES"
        return f"BYTES({type_.length or 'MAX'})"

    def visit_ARRAY(self, type_: sqltypes.ARRAY[Any], **kw: Any) -> str:
        """Render Spanner ARRAY<element_type>."""
        return f"ARRAY<{self.process(type_.item_type, **kw)}>"

    @staticmethod
    def _is_cast_context(kw: Mapping[str, Any]) -> bool:
        return isinstance(kw.get("type_expression"), elements.TypeClause)


class SpannerSQLCompiler(_GoogleSQLCompiler):
    """SQL statement compiler for Cloud Spanner GoogleSQL with @param named binds."""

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
