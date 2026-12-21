"""Databricks SQL identifier preparer, type compiler, SQL compiler, and DDL compiler."""

import re
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlalchemy import exc
from sqlalchemy.sql import elements, sqltypes
from sqlalchemy.sql.compiler import RESERVED_WORDS, DDLCompiler
from sqlalchemy.sql.schema import Column, Identity, PrimaryKeyConstraint, Table

from vertebra.extensions.sqlalchemy.dialects._base import (
    _BacktickIdentifierPreparer,
    _DeclarativeTypeCompiler,
    _NamedBindSQLCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    MAP,
    STRUCT,
    quote_databricks_string_literal,
)

if TYPE_CHECKING:
    from sqlalchemy.sql.schema import ForeignKeyConstraint, UniqueConstraint

__all__ = (
    "DatabricksCompiler",
    "DatabricksDDLCompiler",
    "DatabricksIdentifierPreparer",
    "DatabricksTypeCompiler",
)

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


class DatabricksIdentifierPreparer(_BacktickIdentifierPreparer):
    """Identifier preparer quoting Databricks and Unity Catalog identifiers with backticks."""

    _escape_with_backslash = False
    _dialect_label = "Databricks"
    reserved_words = _DATABRICKS_RESERVED_WORDS

    def quote_schema(self, schema: str) -> str:
        """Quote a schema or two-part Unity Catalog catalog.schema identifier segment-by-segment."""
        return self._quote_dotted_schema(schema)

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
        return self._format_dotted_table(table, use_schema=use_schema, name=name)

    def _requires_quotes(self, value: str) -> bool:
        """Always backtick-quote Databricks identifiers unless explicitly opted out."""
        _ = value
        return True


class DatabricksTypeCompiler(_DeclarativeTypeCompiler):
    """Type compiler mapping SQLAlchemy generic and Databricks types to Databricks SQL."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {
        "BOOLEAN": "BOOLEAN",
        "TINYINT": "TINYINT",
        "SMALLINT": "SMALLINT",
        "INTEGER": "INT",
        "BIGINT": "BIGINT",
        "REAL": "FLOAT",
        "DOUBLE": "DOUBLE",
        "DOUBLE_PRECISION": "DOUBLE",
        "TEXT": "STRING",
        "CLOB": "STRING",
        "NCLOB": "STRING",
        "unicode_text": "STRING",
        "enum": "STRING",
        "UUID": "STRING",
        "BINARY": "BINARY",
        "VARBINARY": "BINARY",
        "BLOB": "BINARY",
        "large_binary": "BINARY",
        "DATE": "DATE",
        "TIME": "STRING",
        "DATETIME": "TIMESTAMP",
        "TIMESTAMP": "TIMESTAMP",
        "TIMESTAMP_NTZ": "TIMESTAMP_NTZ",
        "VARIANT": "VARIANT",
        "JSON": "STRING",
    }
    _LENGTH_TYPES: ClassVar[Mapping[str, tuple[str, str]]] = {
        "STRING": ("VARCHAR", "STRING"),
        "CHAR": ("CHAR", "STRING"),
        "NCHAR": ("CHAR", "STRING"),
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
        "struct": "STRUCT",
    }

    def visit_FLOAT(self, type_: sqltypes.Float[Any], **kw: Any) -> str:
        """Compile FLOAT or DOUBLE when precision exceeds 24 bits."""
        _ = kw
        precision = getattr(type_, "precision", None)
        return "DOUBLE" if precision is not None and precision > 24 else "FLOAT"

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


class DatabricksCompiler(_NamedBindSQLCompiler):
    """SQL statement compiler for Databricks SQL with :name named binds."""

    _bind_template = ":%(name)s"
    _offset_only_limit = "ALL"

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
