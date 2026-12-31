"""DuckDB SQLAlchemy catalog reflection mixin and inspector."""

import re
from typing import Any, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.dialects.postgresql.base import PGInspector
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.interfaces import (
    ReflectedCheckConstraint,
    ReflectedColumn,
    ReflectedForeignKeyConstraint,
    ReflectedIndex,
    ReflectedPrimaryKeyConstraint,
    ReflectedTableComment,
    ReflectedUniqueConstraint,
)
from sqlalchemy.sql import quoted_name

from vertebra.extensions.sqlalchemy.dialects.duckdb.types import resolve_duckdb_type

__all__ = (
    "DuckDBInspector",
    "DuckDBReflectionMixin",
)

_FK_SCHEMA_RE: Final[re.Pattern[str]] = re.compile(
    r'REFERENCES\s+(?:(?:"([^"]+)"|([^\s.(]+))\.)?(?:"([^"]+)"|([^\s.(]+))\s*\('
)
_SIMPLE_IDENT_RE: Final[re.Pattern[str]] = re.compile(r'^(?:"(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_$]*)$')


class DuckDBInspector(PGInspector):
    """Inspector for DuckDB catalog metadata."""


class DuckDBReflectionMixin:
    """DuckDB catalog reflection methods backed by ``duckdb_*()`` table functions."""

    ischema_names: dict[str, Any]

    @reflection.cache
    def get_schema_names(self, connection: Connection, **kw: Any) -> list[str]:
        """Return non-PG schema names in the current DuckDB database."""
        _ = kw
        stmt = text(
            "SELECT schema_name FROM duckdb_schemas() "
            "WHERE database_name = current_database() AND schema_name NOT LIKE 'pg_%' "
            "ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: Connection, *args: Any, **kw: Any) -> bool:
        """Return True when the given schema exists in duckdb_schemas()."""
        raw_schema = args[0] if args else kw.get("schema") or kw.get("schema_name")
        if raw_schema is None:
            return False
        schema_arg = raw_schema if isinstance(raw_schema, quoted_name) else str(raw_schema)
        db_name, parsed_schema = self._split_schema(schema_arg)
        stmt = text(
            "SELECT 1 FROM duckdb_schemas() "
            "WHERE database_name = COALESCE(:db_name, current_database()) AND schema_name = :schema_name "
            "LIMIT 1"
        )
        return bool(connection.scalar(stmt, {"db_name": db_name, "schema_name": parsed_schema}))

    @reflection.cache
    def get_table_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return non-temporary table names from duckdb_tables()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        stmt = text(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND NOT temporary "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"db_name": db_name, "schema_name": schema_name}).all()]

    @reflection.cache
    def get_temp_table_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return temporary table names from duckdb_tables()."""
        _ = (schema, kw)
        stmt = text("SELECT table_name FROM duckdb_tables() WHERE temporary ORDER BY table_name")
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_view_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return non-temporary view names from duckdb_views()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        stmt = text(
            "SELECT view_name FROM duckdb_views() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND NOT temporary "
            "ORDER BY view_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"db_name": db_name, "schema_name": schema_name}).all()]

    @reflection.cache
    def get_temp_view_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return temporary view names in user schemas from duckdb_views()."""
        _ = (schema, kw)
        stmt = text(
            "SELECT view_name FROM duckdb_views() WHERE temporary AND database_name = 'temp' ORDER BY view_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_materialized_view_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return an empty list because DuckDB has no materialized views."""
        _ = (connection, schema, kw)
        return []

    @reflection.cache
    def get_sequence_names(self, connection: Connection, schema: str | None = None, **kw: Any) -> list[str]:
        """Return non-temporary sequence names from duckdb_sequences()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        stmt = text(
            "SELECT sequence_name FROM duckdb_sequences() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND NOT temporary "
            "ORDER BY sequence_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"db_name": db_name, "schema_name": schema_name}).all()]

    @reflection.cache
    def has_sequence(
        self,
        connection: Connection,
        sequence_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True when sequence_name exists in duckdb_sequences()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        stmt = text(
            "SELECT 1 FROM duckdb_sequences() "
            "WHERE (database_name = COALESCE(:db_name, current_database()) "
            "OR (:db_name IS NULL AND database_name = 'temp')) "
            "AND schema_name = :schema_name AND sequence_name = :sequence_name "
            "LIMIT 1"
        )
        return (
            connection.scalar(
                stmt,
                {"db_name": db_name, "schema_name": schema_name, "sequence_name": sequence_name},
            )
            is not None
        )

    @reflection.cache
    def has_table(self, connection: Connection, table_name: str, schema: str | None = None, **kw: Any) -> bool:
        """Return True if table_name exists as a table, view, or temporary relation in the target schema."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        params = {"db_name": db_name, "schema_name": schema_name, "table_name": table_name}
        table_stmt = text(
            "SELECT 1 FROM duckdb_tables() "
            "WHERE (database_name = COALESCE(:db_name, current_database()) "
            "OR (:db_name IS NULL AND database_name = 'temp')) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "LIMIT 1"
        )
        if connection.scalar(table_stmt, params) is not None:
            return True
        view_stmt = text(
            "SELECT 1 FROM duckdb_views() "
            "WHERE (database_name = COALESCE(:db_name, current_database()) "
            "OR (:db_name IS NULL AND database_name = 'temp')) "
            "AND schema_name = :schema_name AND view_name = :table_name "
            "LIMIT 1"
        )
        return connection.scalar(view_stmt, params) is not None

    @reflection.cache
    def has_multi_table(
        self,
        connection: Connection,
        table_names: Any,
        schema: str | None = None,
        **kw: Any,
    ) -> Any:
        """Return existence mapping for multiple table or view names using DuckDB catalog functions."""
        _ = kw
        names = list(table_names)
        if not names:
            return {}.items()
        existing = {name for name in names if self.has_table(connection, name, schema=schema)}
        return {(schema, table): table in existing for table in names}.items()

    @reflection.cache
    def get_table_oid(self, connection: Connection, table_name: str, schema: str | None = None, **kw: Any) -> int:
        """Return the DuckDB table or view OID, raising NoSuchTableError when absent."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        params = {"db_name": target_db, "schema_name": schema_name, "table_name": table_name}
        table_stmt = text(
            "SELECT table_oid FROM duckdb_tables() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "LIMIT 1"
        )
        oid = connection.scalar(table_stmt, params)
        if oid is None:
            view_stmt = text(
                "SELECT view_oid FROM duckdb_views() "
                "WHERE database_name = COALESCE(:db_name, current_database()) "
                "AND schema_name = :schema_name AND view_name = :table_name "
                "LIMIT 1"
            )
            oid = connection.scalar(view_stmt, params)
        if oid is None:
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return int(oid)

    @reflection.cache
    def get_columns(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedColumn]:
        """Reflect table or view columns from duckdb_columns()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT column_name, data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale, "
            "comment, is_generated, generation_expression "
            "FROM duckdb_columns() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "ORDER BY column_index"
        )
        rows = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .all()
        )
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                qualified = f"{schema}.{table_name}" if schema else table_name
                raise exc.NoSuchTableError(qualified)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            col_default = row["column_default"]
            autoincrement = isinstance(col_default, str) and col_default.lower().startswith("nextval(")
            col_info: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": resolve_duckdb_type(
                    self.ischema_names,
                    str(row["data_type"]),
                    row["character_maximum_length"],
                    row["numeric_precision"],
                    row["numeric_scale"],
                ),
                "nullable": bool(row["is_nullable"]),
                "default": col_default,
                "autoincrement": autoincrement,
                "comment": row["comment"],
            }
            if row["is_generated"]:
                col_info["computed"] = {
                    "sqltext": row["generation_expression"] or "",
                    "persisted": False,
                }
            columns.append(col_info)
        return columns

    @reflection.cache
    def get_pk_constraint(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> ReflectedPrimaryKeyConstraint:
        """Reflect primary key metadata from duckdb_constraints()."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT constraint_name, constraint_column_names "
            "FROM duckdb_constraints() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "AND constraint_type = 'PRIMARY KEY' "
            "LIMIT 1"
        )
        row = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .first()
        )
        if row is None:
            return {"constrained_columns": [], "name": None}
        return {
            "constrained_columns": [str(col) for col in (row["constraint_column_names"] or ())],
            "name": row["constraint_name"],
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedForeignKeyConstraint]:
        """Reflect foreign key metadata from duckdb_constraints()."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT constraint_name, constraint_column_names, referenced_table, "
            "referenced_column_names, constraint_text "
            "FROM duckdb_constraints() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "AND constraint_type = 'FOREIGN KEY' "
            "ORDER BY constraint_index"
        )
        rows = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .all()
        )
        fks: list[ReflectedForeignKeyConstraint] = []
        for row in rows:
            referred_schema: str | None = None
            constraint_text = row["constraint_text"] or ""
            match = _FK_SCHEMA_RE.search(constraint_text)
            if match is not None:
                referred_schema = match.group(1) or match.group(2)
            fks.append(
                {
                    "name": row["constraint_name"],
                    "constrained_columns": [str(col) for col in (row["constraint_column_names"] or ())],
                    "referred_schema": referred_schema,
                    "referred_table": str(row["referenced_table"]),
                    "referred_columns": [str(col) for col in (row["referenced_column_names"] or ())],
                }
            )
        return fks

    @reflection.cache
    def get_indexes(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedIndex]:
        """Reflect secondary and unique index metadata from duckdb_indexes()."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT index_name, is_unique, is_primary, expressions "
            "FROM duckdb_indexes() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "ORDER BY index_name"
        )
        rows = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .all()
        )
        indexes: list[ReflectedIndex] = []
        for row in rows:
            if row["is_primary"]:
                continue
            parsed_exprs = _parse_index_expressions(row["expressions"])
            column_names: list[str | None] = []
            expr_entries: list[str] = []
            has_expr = False
            for expr in parsed_exprs:
                candidate = (
                    expr[1:-1].replace("''", "'") if len(expr) >= 2 and expr[0] == "'" and expr[-1] == "'" else expr
                )
                if _SIMPLE_IDENT_RE.match(candidate):
                    unquoted = _unquote_ident(candidate)
                    column_names.append(unquoted)
                    expr_entries.append(unquoted)
                else:
                    has_expr = True
                    column_names.append(None)
                    expr_entries.append(candidate)
            entry: ReflectedIndex = {
                "name": row["index_name"],
                "column_names": column_names,
                "unique": bool(row["is_unique"]),
            }
            if has_expr:
                entry["expressions"] = expr_entries
            indexes.append(entry)
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedUniqueConstraint]:
        """Reflect unique constraints from duckdb_constraints()."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT constraint_name, constraint_column_names "
            "FROM duckdb_constraints() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "AND constraint_type = 'UNIQUE' "
            "ORDER BY constraint_index"
        )
        rows = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .all()
        )
        return [
            {
                "name": row["constraint_name"],
                "column_names": [str(col) for col in (row["constraint_column_names"] or ())],
            }
            for row in rows
        ]

    @reflection.cache
    def get_check_constraints(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[ReflectedCheckConstraint]:
        """Reflect check constraints from duckdb_constraints()."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        stmt = text(
            "SELECT constraint_name, expression, constraint_text "
            "FROM duckdb_constraints() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "AND constraint_type = 'CHECK' "
            "ORDER BY constraint_index"
        )
        rows = (
            connection.execute(
                stmt,
                {"db_name": target_db, "schema_name": schema_name, "table_name": table_name},
            )
            .mappings()
            .all()
        )
        constraints: list[ReflectedCheckConstraint] = []
        for row in rows:
            raw_expr = row["expression"]
            if raw_expr is not None:
                sqltext = str(raw_expr)
            else:
                raw_text = str(row["constraint_text"] or "")
                if raw_text.upper().startswith("CHECK(") and raw_text.endswith(")"):
                    sqltext = raw_text[len("CHECK(") : -1]
                else:
                    sqltext = raw_text
            constraints.append(
                {
                    "name": row["constraint_name"],
                    "sqltext": sqltext,
                }
            )
        return constraints

    @reflection.cache
    def get_table_comment(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> ReflectedTableComment:
        """Reflect table or view comment from duckdb_tables() or duckdb_views()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, table_name, db_name, schema_name)
        params = {"db_name": target_db, "schema_name": schema_name, "table_name": table_name}
        table_stmt = text(
            "SELECT comment FROM duckdb_tables() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND table_name = :table_name "
            "LIMIT 1"
        )
        row = connection.execute(table_stmt, params).mappings().first()
        if row is None:
            view_stmt = text(
                "SELECT comment FROM duckdb_views() "
                "WHERE database_name = COALESCE(:db_name, current_database()) "
                "AND schema_name = :schema_name AND view_name = :table_name "
                "LIMIT 1"
            )
            row = connection.execute(view_stmt, params).mappings().first()
        if row is None:
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return {"text": row["comment"]}

    @reflection.cache
    def get_table_options(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> dict[str, Any]:
        """Return empty table options for DuckDB tables."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            qualified = f"{schema}.{table_name}" if schema else table_name
            raise exc.NoSuchTableError(qualified)
        return {}

    @reflection.cache
    def get_view_definition(
        self,
        connection: Connection,
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of view_name from duckdb_views()."""
        _ = kw
        db_name, schema_name = self._split_schema(schema)
        target_db = self._resolve_table_db(connection, view_name, db_name, schema_name)
        stmt = text(
            "SELECT sql FROM duckdb_views() "
            "WHERE database_name = COALESCE(:db_name, current_database()) "
            "AND schema_name = :schema_name AND view_name = :view_name "
            "LIMIT 1"
        )
        sql_text = connection.scalar(stmt, {"db_name": target_db, "schema_name": schema_name, "view_name": view_name})
        if sql_text is None:
            qualified = f"{schema}.{view_name}" if schema else view_name
            raise exc.NoSuchTableError(qualified)
        return str(sql_text)

    def get_multi_columns(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect columns for multiple tables via single-table get_columns."""
        return self._multi_reflect(self.get_columns, connection, *args, **kw)

    def get_multi_pk_constraint(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect primary keys for multiple tables via single-table get_pk_constraint."""
        return self._multi_reflect(self.get_pk_constraint, connection, *args, **kw)

    def get_multi_foreign_keys(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect foreign keys for multiple tables via single-table get_foreign_keys."""
        return self._multi_reflect(self.get_foreign_keys, connection, *args, **kw)

    def get_multi_indexes(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect indexes for multiple tables via single-table get_indexes."""
        return self._multi_reflect(self.get_indexes, connection, *args, **kw)

    def get_multi_unique_constraints(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect unique constraints for multiple tables via single-table get_unique_constraints."""
        return self._multi_reflect(self.get_unique_constraints, connection, *args, **kw)

    def get_multi_check_constraints(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect check constraints for multiple tables via single-table get_check_constraints."""
        return self._multi_reflect(self.get_check_constraints, connection, *args, **kw)

    def get_multi_table_comment(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect table comments for multiple tables via single-table get_table_comment."""
        return self._multi_reflect(self.get_table_comment, connection, *args, **kw)

    def get_multi_table_options(self, connection: Connection, *args: Any, **kw: Any) -> Any:
        """Reflect table options for multiple tables via single-table get_table_options."""
        return self._multi_reflect(self.get_table_options, connection, *args, **kw)

    def _split_schema(self, schema: str | None) -> tuple[str | None, str]:
        if schema is None:
            default_schema = getattr(self, "default_schema_name", None)
            return None, str(default_schema) if default_schema else "main"
        if isinstance(schema, quoted_name) and schema.quote:
            return None, str(schema)
        if "." in schema:
            db_name, schema_name = schema.split(".", 1)
            return db_name, schema_name
        return None, schema

    def _resolve_table_db(
        self,
        connection: Connection,
        table_name: str,
        db_name: str | None,
        schema_name: str,
    ) -> str | None:
        if db_name is not None:
            return db_name
        params = {"schema_name": schema_name, "table_name": table_name}
        in_current_tbl = connection.scalar(
            text(
                "SELECT 1 FROM duckdb_tables() "
                "WHERE database_name = current_database() AND schema_name = :schema_name "
                "AND table_name = :table_name LIMIT 1"
            ),
            params,
        )
        if in_current_tbl is not None:
            return None
        in_current_view = connection.scalar(
            text(
                "SELECT 1 FROM duckdb_views() "
                "WHERE database_name = current_database() AND schema_name = :schema_name "
                "AND view_name = :table_name LIMIT 1"
            ),
            params,
        )
        if in_current_view is not None:
            return None
        in_temp_tbl = connection.scalar(
            text(
                "SELECT 1 FROM duckdb_tables() "
                "WHERE database_name = 'temp' AND schema_name = :schema_name "
                "AND table_name = :table_name LIMIT 1"
            ),
            params,
        )
        if in_temp_tbl is not None:
            return "temp"
        in_temp_view = connection.scalar(
            text(
                "SELECT 1 FROM duckdb_views() "
                "WHERE database_name = 'temp' AND schema_name = :schema_name "
                "AND view_name = :table_name LIMIT 1"
            ),
            params,
        )
        if in_temp_view is not None:
            return "temp"
        return None

    def _multi_reflect(self, single_tbl_method: Any, connection: Connection, *args: Any, **kw: Any) -> Any:
        if args:
            arg_names = ("schema", "filter_names", "scope", "kind")
            for name, val in zip(arg_names, args, strict=False):
                kw.setdefault(name, val)
        self_dialect = cast("Any", self)
        return self_dialect._default_multi_reflect(single_tbl_method, connection, **kw)


def _split_top_level(expr_list: str) -> list[str]:
    items: list[str] = []
    buf: list[str] = []
    depth = 0
    quote_char: str | None = None
    i = 0
    length = len(expr_list)
    while i < length:
        ch = expr_list[i]
        if quote_char is not None:
            buf.append(ch)
            if ch == quote_char:
                if i + 1 < length and expr_list[i + 1] == quote_char:
                    buf.append(expr_list[i + 1])
                    i += 1
                else:
                    quote_char = None
        elif ch in {"'", '"'}:
            quote_char = ch
            buf.append(ch)
        elif ch in {"(", "["}:
            depth += 1
            buf.append(ch)
        elif ch in {")", "]"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                items.append(token)
            buf.clear()
        else:
            buf.append(ch)
        i += 1
    trailing = "".join(buf).strip()
    if trailing:
        items.append(trailing)
    return items


def _unquote_ident(token: str) -> str:
    value = token
    if len(value) >= 2 and value[0] == "'" and value[-1] == "'":
        value = value[1:-1].replace("''", "'")
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1].replace('""', '"')
    return value


def _parse_index_expressions(raw_exprs: Any) -> list[str]:
    if isinstance(raw_exprs, list):
        return [str(item).strip() for item in raw_exprs]
    if not isinstance(raw_exprs, str):
        return []
    stripped = raw_exprs.strip()
    if stripped.startswith("[") and stripped.endswith("]"):
        stripped = stripped[1:-1].strip()
    if not stripped:
        return []
    return _split_top_level(stripped)
