"""Databricks SQL reflection mixin querying Unity Catalog INFORMATION_SCHEMA metadata."""

import re
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection

from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    parse_optional_int,
    resolve_databricks_type,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedTableComment,
        ReflectedUniqueConstraint,
    )

__all__ = (
    "DatabricksReflectionMixin",
    "clean_databricks_scope_part",
    "format_databricks_info_schema_table",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_DATABRICKS_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")


class DatabricksReflectionMixin:
    """Unity Catalog INFORMATION_SCHEMA reflection methods shared by sync and async Databricks dialects."""

    ischema_names: ClassVar[dict[str, Any]]
    default_schema_name: str | None

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Reflect schema names from Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        raw_catalog = kw.get("catalog")
        catalog = clean_databricks_scope_part(str(raw_catalog)) if raw_catalog else None
        schemata_table = format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(
            f"SELECT schema_name FROM {schemata_table} WHERE schema_name != 'information_schema' ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        catalog, target_schema = self._resolve_databricks_scope(connection, schema_name)
        schemata_table = format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(f"SELECT 1 FROM {schemata_table} WHERE schema_name = :schema_name LIMIT 1")
        return connection.scalar(stmt, {"schema_name": target_schema}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect table names from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT table_name FROM {tables_table} "
            "WHERE table_schema = :schema_name "
            "AND table_type IN ('MANAGED', 'EXTERNAL', 'MANAGED_SHALLOW_CLONE', 'EXTERNAL_SHALLOW_CLONE', 'BASE TABLE') "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect view names from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = format_databricks_info_schema_table(catalog, "VIEWS")
        stmt = text(f"SELECT table_name FROM {views_table} WHERE table_schema = :schema_name ORDER BY table_name")
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of a view from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = format_databricks_info_schema_table(catalog, "VIEWS")
        stmt = text(
            f"SELECT view_definition FROM {views_table} "
            "WHERE table_schema = :schema_name AND table_name = :view_name "
            "LIMIT 1"
        )
        view_sql = connection.scalar(stmt, {"schema_name": schema_name, "view_name": view_name})
        if view_sql is None:
            self._raise_missing_table(schema, view_name)
        return str(view_sql)

    @reflection.cache
    def has_table(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True when table_name exists in Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT 1 FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "table_name": table_name}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedColumn"]:
        """Reflect table or view columns from Unity Catalog INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        columns_table = format_databricks_info_schema_table(catalog, "COLUMNS")
        stmt = text(
            "SELECT column_name, data_type, full_data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale, "
            "is_identity, identity_generation, identity_start, identity_increment, comment "
            f"FROM {columns_table} "
            "WHERE table_schema = :schema_name AND table_name = :table_name "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            raw_type = row.get("full_data_type") or row["data_type"]
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).strip().upper() != "NO"
            is_identity = str(row.get("is_identity") or "").strip().upper() in {"YES", "TRUE", "1"}
            col_info: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": resolve_databricks_type(
                    self.ischema_names,
                    str(raw_type),
                    char_max_len=row.get("character_maximum_length"),
                    numeric_precision=row.get("numeric_precision"),
                    numeric_scale=row.get("numeric_scale"),
                ),
                "nullable": nullable,
                "default": row.get("column_default"),
                "autoincrement": is_identity,
                "comment": str(row["comment"]) if row.get("comment") is not None else None,
            }
            if is_identity:
                start_val = parse_optional_int(row.get("identity_start"))
                incr_val = parse_optional_int(row.get("identity_increment"))
                col_info["identity"] = {
                    "always": str(row.get("identity_generation") or "").strip().upper() == "ALWAYS",
                    "on_null": False,
                    "start": start_val if start_val is not None else 1,
                    "increment": incr_val if incr_val is not None else 1,
                    "minvalue": 1,
                    "maxvalue": 2_147_483_647,
                    "nominvalue": False,
                    "nomaxvalue": False,
                    "cycle": False,
                    "cache": 20,
                    "order": False,
                }
            columns.append(col_info)
        return columns

    @reflection.cache
    def get_pk_constraint(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> "ReflectedPrimaryKeyConstraint":
        """Reflect Unity Catalog primary key constraints from TABLE_CONSTRAINTS and KEY_COLUMN_USAGE."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tc_table = format_databricks_info_schema_table(catalog, "TABLE_CONSTRAINTS")
        kcu_table = format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        stmt = text(
            "SELECT tc.constraint_name, kcu.column_name "
            f"FROM {tc_table} AS tc "
            f"JOIN {kcu_table} AS kcu "
            "ON tc.constraint_catalog = kcu.constraint_catalog "
            "AND tc.constraint_schema = kcu.constraint_schema "
            "AND tc.constraint_name = kcu.constraint_name "
            "AND tc.table_name = kcu.table_name "
            "WHERE tc.table_schema = :schema_name "
            "AND tc.table_name = :table_name "
            "AND tc.constraint_type = 'PRIMARY KEY' "
            "ORDER BY kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"constrained_columns": [], "name": None}
        pk_name = rows[0]["constraint_name"]
        return {
            "constrained_columns": [str(row["column_name"]) for row in rows],
            "name": str(pk_name) if pk_name is not None else None,
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect Unity Catalog foreign key constraints from KEY_COLUMN_USAGE and REFERENTIAL_CONSTRAINTS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        kcu_table = format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        rc_table = format_databricks_info_schema_table(catalog, "REFERENTIAL_CONSTRAINTS")
        stmt = text(
            "SELECT kcu.constraint_name, kcu.column_name, "
            "kcu.table_catalog AS table_catalog, "
            "pk_kcu.table_catalog AS referred_catalog, "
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
            "WHERE kcu.table_schema = :schema_name "
            "AND kcu.table_name = :table_name "
            "ORDER BY kcu.constraint_name, kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            cname = str(row["constraint_name"])
            if cname not in grouped:
                source_catalog = catalog if catalog is not None else row.get("table_catalog")
                raw_ref_catalog = row.get("referred_catalog")
                raw_ref_schema = row["referred_schema"]
                same_catalog = not source_catalog or not raw_ref_catalog or raw_ref_catalog == source_catalog
                if catalog is not None and raw_ref_catalog and raw_ref_schema:
                    referred_schema: str | None = f"{raw_ref_catalog}.{raw_ref_schema}"
                elif schema is None and raw_ref_schema == schema_name and same_catalog:
                    referred_schema = None
                elif (
                    raw_ref_catalog
                    and raw_ref_schema
                    and source_catalog is not None
                    and raw_ref_catalog != source_catalog
                ):
                    referred_schema = f"{raw_ref_catalog}.{raw_ref_schema}"
                else:
                    referred_schema = str(raw_ref_schema) if raw_ref_schema else None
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
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Return an empty list because Databricks SQL does not expose B-tree indexes."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Return an empty list because Databricks SQL does not support UNIQUE table constraints."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Return an empty list when table_name exists in Unity Catalog."""
        _ = kw
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return []

    @reflection.cache
    def get_table_comment(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> "ReflectedTableComment":
        """Reflect table comment from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT comment FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
        )
        row = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().first()
        if row is None:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"text": None}
        raw_comment = row["comment"]
        return {"text": str(raw_comment) if raw_comment is not None else None}

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...] | None:
        """Resolve Databricks Runtime version from SELECT current_version().dbr_version."""
        try:
            raw_version = connection.exec_driver_sql("SELECT current_version().dbr_version").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, AttributeError, TypeError, ValueError):
            return None
        return _parse_databricks_version(raw_version)

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active schema from SELECT current_schema(), defaulting to 'default'."""
        raw_schema = connection.exec_driver_sql("SELECT current_schema()").scalar()
        if raw_schema is None:
            return "default"
        cleaned = str(raw_schema).strip()
        return cleaned or "default"

    def _resolve_databricks_scope(
        self,
        connection: "Connection",
        schema: str | None,
    ) -> tuple[str | None, str]:
        if schema is not None and schema.strip():
            raw = schema.strip()
            if "." in raw and not (raw.startswith("`") and raw.endswith("`") and raw.count("`") == 2):
                parts = raw.split(".")
                if len(parts) > 2 or any(not part.strip() for part in parts):
                    msg = f"Invalid Databricks schema identifier: {schema!r}"
                    raise exc.ArgumentError(msg)
                return clean_databricks_scope_part(parts[0]), clean_databricks_scope_part(parts[1])
            return None, clean_databricks_scope_part(raw)

        default_schema = getattr(self, "default_schema_name", None)
        if isinstance(default_schema, str) and default_schema.strip():
            resolved = default_schema.strip()
        else:
            resolved = self._get_default_schema_name(connection)
        if "." in resolved:
            parts = resolved.split(".")
            if len(parts) == 2 and all(part.strip() for part in parts):
                return clean_databricks_scope_part(parts[0]), clean_databricks_scope_part(parts[1])
        return None, clean_databricks_scope_part(resolved)

    @staticmethod
    def _raise_missing_table(schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)


def clean_databricks_scope_part(value: str) -> str:
    """Validate and unquote a Databricks catalog or schema scope identifier."""
    cleaned = value.strip()
    if cleaned.startswith("`") and cleaned.endswith("`") and len(cleaned) >= 2:
        cleaned = cleaned[1:-1].replace("``", "`")
    if not cleaned or _CONTROL_CHARACTERS_RE.search(cleaned):
        msg = f"Invalid Databricks metadata identifier: {value!r}"
        raise exc.ArgumentError(msg)
    return cleaned


def format_databricks_info_schema_table(catalog: str | None, view_name: str) -> str:
    """Format a Databricks Unity Catalog INFORMATION_SCHEMA view name."""
    if catalog:
        escaped_catalog = catalog.replace("`", "``")
        return f"`{escaped_catalog}`.INFORMATION_SCHEMA.{view_name}"
    return f"INFORMATION_SCHEMA.{view_name}"


def _parse_databricks_version(raw: Any) -> tuple[int, ...] | None:
    if raw is None:
        return None
    if isinstance(raw, (tuple, list)):
        parts: list[int] = []
        for item in raw:
            if isinstance(item, int) and not isinstance(item, bool):
                parts.append(item)
            elif isinstance(item, str) and item.strip().isdigit():
                parts.append(int(item.strip()))
            else:
                return None
        return tuple(parts) if parts else None
    match = _DATABRICKS_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))
