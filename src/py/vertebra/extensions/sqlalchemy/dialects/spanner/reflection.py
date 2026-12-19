"""Cloud Spanner GoogleSQL reflection mixin querying INFORMATION_SCHEMA catalog views."""

from typing import Any

from sqlalchemy import exc, text
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.interfaces import (
    ReflectedColumn,
    ReflectedForeignKeyConstraint,
    ReflectedIndex,
    ReflectedPrimaryKeyConstraint,
    ReflectedUniqueConstraint,
)

from vertebra.extensions.sqlalchemy.dialects.spanner.types import resolve_spanner_type

__all__ = ("SpannerReflectionMixin",)


class SpannerReflectionMixin:
    """INFORMATION_SCHEMA reflection methods shared by sync and async Cloud Spanner GoogleSQL dialects."""

    ischema_names: dict[str, Any]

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
                "type": resolve_spanner_type(self.ischema_names, str(row["spanner_type"])),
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
