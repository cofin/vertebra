"""Google BigQuery SQLAlchemy INFORMATION_SCHEMA reflection mixin."""

import re
from typing import Any, Final

from sqlalchemy import exc, text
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

from vertebra.extensions.sqlalchemy.dialects.bigquery.types import resolve_bigquery_type

__all__ = (
    "BigQueryReflectionMixin",
    "clean_bq_scope_part",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_VALID_BQ_LOCATION_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
_VALID_BQ_SCOPE_PART_RE: Final[re.Pattern[str]] = re.compile(
    r"^[A-Za-z0-9_][A-Za-z0-9_:-]*(?:\.[A-Za-z0-9_][A-Za-z0-9_:-]*)*$"
)


def clean_bq_scope_part(value: str) -> str:
    """Validate and unquote a BigQuery project or dataset metadata identifier."""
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


class BigQueryReflectionMixin:
    """Google BigQuery catalog reflection methods querying ``INFORMATION_SCHEMA`` views."""

    ischema_names: dict[str, Any]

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
        _, dataset_id, tables_table = self._resolve_info_schema_table(connection, schema, "TABLES")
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
        _, dataset_id, views_table = self._resolve_info_schema_table(connection, schema, "VIEWS")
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
        _, dataset_id, views_table = self._resolve_info_schema_table(connection, schema, "VIEWS")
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
        _, dataset_id, tables_table = self._resolve_info_schema_table(connection, schema, "TABLES")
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
        _, dataset_id, columns_table = self._resolve_info_schema_table(connection, schema, "COLUMNS")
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
                    "type": resolve_bigquery_type(self.ischema_names, str(row["data_type"])),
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
        project_id, dataset_id, tc_table = self._resolve_info_schema_table(connection, schema, "TABLE_CONSTRAINTS")
        region_qualifier = self._resolve_bq_location(connection) if dataset_id is None else None
        kcu_table = _format_bq_info_schema_table(
            project_id,
            dataset_id,
            "KEY_COLUMN_USAGE",
            region_qualifier=region_qualifier,
        )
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
        project_id, dataset_id, kcu_table = self._resolve_info_schema_table(connection, schema, "KEY_COLUMN_USAGE")
        region_qualifier = self._resolve_bq_location(connection) if dataset_id is None else None
        rc_table = _format_bq_info_schema_table(
            project_id,
            dataset_id,
            "REFERENTIAL_CONSTRAINTS",
            region_qualifier=region_qualifier,
        )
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
        project_id, dataset_id, si_table = self._resolve_info_schema_table(connection, schema, "SEARCH_INDEXES")
        region_qualifier = self._resolve_bq_location(connection) if dataset_id is None else None
        sic_table = _format_bq_info_schema_table(
            project_id,
            dataset_id,
            "SEARCH_INDEX_COLUMNS",
            region_qualifier=region_qualifier,
        )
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
        _, dataset_id, opts_table = self._resolve_info_schema_table(connection, schema, "TABLE_OPTIONS")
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
            parts = [clean_bq_scope_part(part) for part in raw_parts]
            if len(parts) == 2:
                return parts[0], parts[1]
            return clean_bq_scope_part(url_project) if url_project else None, parts[0]
        resolved_project = clean_bq_scope_part(url_project) if url_project else None
        resolved_dataset = clean_bq_scope_part(url_dataset) if url_dataset else None
        return resolved_project, resolved_dataset

    def _resolve_info_schema_table(
        self,
        connection: Connection,
        schema: str | None,
        view_name: str,
    ) -> tuple[str | None, str | None, str]:
        project_id, dataset_id = self._resolve_bq_scope(connection, schema)
        region_qualifier = self._resolve_bq_location(connection) if dataset_id is None else None
        table_ref = _format_bq_info_schema_table(
            project_id,
            dataset_id,
            view_name,
            region_qualifier=region_qualifier,
        )
        return project_id, dataset_id, table_ref

    def _get_default_schema_name(self, connection: Connection) -> str:
        """Return the dataset from the connection URL as the default schema name."""
        _, dataset_id = self._resolve_bq_scope(connection, None)
        if not dataset_id:
            raise NotImplementedError
        return dataset_id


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


def _format_bq_info_schema_table(
    project_id: str | None,
    dataset_id: str | None,
    view_name: str,
    *,
    region_qualifier: str | None = None,
) -> str:
    if dataset_id and project_id:
        return f"`{project_id}.{dataset_id}.INFORMATION_SCHEMA.{view_name}`"
    if dataset_id:
        return f"`{dataset_id}.INFORMATION_SCHEMA.{view_name}`"
    resolved_region = region_qualifier or "region-us"
    if project_id:
        return f"`{project_id}.{resolved_region}.INFORMATION_SCHEMA.{view_name}`"
    return f"`{resolved_region}.INFORMATION_SCHEMA.{view_name}`"


def _unquote_bq_option_string(raw_value: Any) -> str | None:
    if raw_value is None:
        return None
    text_val = str(raw_value)
    if len(text_val) >= 2 and text_val[0] == text_val[-1] and text_val[0] in {'"', "'"}:
        quote = text_val[0]
        return text_val[1:-1].replace(f"\\{quote}", quote).replace("\\\\", "\\")
    return text_val
