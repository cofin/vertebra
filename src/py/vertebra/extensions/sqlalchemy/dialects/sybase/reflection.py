"""SAP ASE / Sybase SQLAlchemy catalog reflection mixin."""

import re
from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection

from vertebra.extensions.sqlalchemy.dialects.sybase.types import resolve_sybase_type

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )

__all__ = ("SybaseReflectionMixin",)

_DEFAULT_SYBASE_VERSION: Final[tuple[int, ...]] = (16, 0, 0)
_SYBASE_VERSION_RE: Final[re.Pattern[str]] = re.compile(
    r"Adaptive Server Enterprise/(\d+)\.(\d+)(?:\.(\d+))?(?:\.(\d+))?"
)
_SYBASE_MAX_INDEX_KEYS: Final[int] = 31
_SYBASE_MAX_FK_KEYS: Final[int] = 16


class SybaseReflectionMixin:
    """SAP ASE catalog reflection methods querying system catalog tables."""

    ischema_names: ClassVar[dict[str, Any]]

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Return database user/schema names from sysusers."""
        _ = kw
        stmt = text("SELECT name FROM sysusers WHERE uid < 16384 ORDER BY name")
        return [str(name).strip() for name in connection.scalars(stmt).all()]

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return user table names from sysobjects joined with sysusers."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT o.name "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.type = 'U' "
            "ORDER BY o.name"
        )
        return [str(name).strip() for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return view names from sysobjects joined with sysusers."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT o.name "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.type = 'V' "
            "ORDER BY o.name"
        )
        return [str(name).strip() for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return concatenated SQL text for view_name from syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT c.text "
            "FROM syscomments AS c "
            "JOIN sysobjects AS o ON c.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :view_name AND o.type = 'V' "
            "ORDER BY c.colid2, c.colid"
        )
        chunks = [
            str(chunk) for chunk in connection.scalars(stmt, {"schema_name": schema_name, "view_name": view_name}).all()
        ]
        if not chunks:
            self._raise_missing_table(schema, view_name)
        return "".join(chunks)

    @reflection.cache
    def has_table(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True if table_name exists as a table or view in sysobjects."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT TOP 1 1 "
            "FROM sysobjects AS o "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V')"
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
        """Reflect column metadata from syscolumns joined with systypes and syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT c.name, t.name, c.length, c.prec, c.scale, c.status, d.text "
            "FROM syscolumns AS c "
            "JOIN sysobjects AS o ON c.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "JOIN systypes AS t ON c.usertype = t.usertype "
            "LEFT JOIN syscomments AS d ON c.cdefault = d.id AND c.cdefault != 0 AND d.colid = 1 AND d.colid2 = 0 "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "ORDER BY c.colid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            col_name = str(row[0]).strip()
            type_name = str(row[1]).strip()
            length, prec, scale, status, default_raw = row[2], row[3], row[4], row[5], row[6]
            status_bits = int(status) if isinstance(status, int) and not isinstance(status, bool) else 8
            nullable = bool(status_bits & 8)
            is_identity = bool(status_bits & 128)
            col_info: ReflectedColumn = {
                "name": col_name,
                "type": resolve_sybase_type(self.ischema_names, type_name, length, prec, scale),
                "nullable": nullable,
                "default": _parse_sybase_default(default_raw),
                "autoincrement": is_identity,
            }
            if is_identity:
                col_info["identity"] = {
                    "always": False,
                    "on_null": False,
                    "start": 1,
                    "increment": 1,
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
        """Reflect primary key constraint metadata from sysindexes and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        for row in rows:
            status_bits = int(row[2] or 0)
            if status_bits & 2048:
                cols = self._resolve_index_columns(
                    connection,
                    schema_name,
                    table_name,
                    int(row[1]),
                    row[3],
                )
                return {
                    "constrained_columns": cols,
                    "name": str(row[0]).strip() if row[0] is not None else None,
                }
        if not self.has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)
        return {"constrained_columns": [], "name": None}

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect foreign key constraints from sysreferences joined with sysobjects and syscolumns."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT co.name, ro.name, ru.name, r.keycnt, r.tableid, r.reftabid, "
            "r.fokey1, r.fokey2, r.fokey3, r.fokey4, r.fokey5, r.fokey6, r.fokey7, r.fokey8, "
            "r.fokey9, r.fokey10, r.fokey11, r.fokey12, r.fokey13, r.fokey14, r.fokey15, r.fokey16, "
            "r.refkey1, r.refkey2, r.refkey3, r.refkey4, r.refkey5, r.refkey6, r.refkey7, r.refkey8, "
            "r.refkey9, r.refkey10, r.refkey11, r.refkey12, r.refkey13, r.refkey14, r.refkey15, r.refkey16 "
            "FROM sysreferences AS r "
            "JOIN sysobjects AS co ON r.constrid = co.id "
            "JOIN sysobjects AS fo ON r.tableid = fo.id "
            "JOIN sysusers AS fu ON fo.uid = fu.uid "
            "JOIN sysobjects AS ro ON r.reftabid = ro.id "
            "JOIN sysusers AS ru ON ro.uid = ru.uid "
            "WHERE fu.name = :schema_name AND fo.name = :table_name "
            "ORDER BY co.name"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        col_map_cache: dict[int, dict[int, str]] = {}
        col_stmt = text("SELECT c.colid, c.name FROM syscolumns AS c WHERE c.id = :object_id")

        def _load_columns(object_id: int) -> dict[int, str]:
            cached = col_map_cache.get(object_id)
            if cached is not None:
                return cached
            loaded = {
                int(col_row[0]): str(col_row[1]).strip()
                for col_row in connection.execute(col_stmt, {"object_id": object_id}).fetchall()
            }
            col_map_cache[object_id] = loaded
            return loaded

        constraints: list[ReflectedForeignKeyConstraint] = []
        for row in rows:
            const_name = str(row[0]).strip()
            ref_table = str(row[1]).strip()
            ref_schema_raw = str(row[2]).strip()
            keycnt = int(row[3] or 0)
            table_id = int(row[4])
            ref_table_id = int(row[5])
            fk_col_map = _load_columns(table_id)
            ref_col_map = _load_columns(ref_table_id)

            constrained_cols: list[str] = []
            referred_cols: list[str] = []
            for idx in range(min(keycnt, _SYBASE_MAX_FK_KEYS)):
                fk_id = row[6 + idx]
                ref_id = row[22 + idx]
                if not fk_id or not ref_id:
                    continue
                fk_name = fk_col_map.get(int(fk_id))
                ref_name = ref_col_map.get(int(ref_id))
                if fk_name is not None and ref_name is not None:
                    constrained_cols.append(fk_name)
                    referred_cols.append(ref_name)

            referred_schema = ref_schema_raw if (ref_schema_raw != schema_name or schema is not None) else None
            constraints.append(
                {
                    "name": const_name,
                    "constrained_columns": constrained_cols,
                    "referred_schema": referred_schema,
                    "referred_table": ref_table,
                    "referred_columns": referred_cols,
                }
            )
        return constraints

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Reflect non-primary-key index definitions from sysindexes and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt, i.status2 "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        indexes: list[ReflectedIndex] = []
        for row in rows:
            status_bits = int(row[2] or 0)
            status2_bits = int(row[4] or 0)
            if status_bits & 2048:
                continue
            cols = self._resolve_index_columns(
                connection,
                schema_name,
                table_name,
                int(row[1]),
                row[3],
            )
            if not cols:
                continue
            col_names: list[str | None] = list(cols)
            entry: ReflectedIndex = {
                "name": str(row[0]).strip(),
                "column_names": col_names,
                "unique": bool(status_bits & 2),
            }
            if status2_bits & 2:
                entry["duplicates_constraint"] = entry["name"]
            indexes.append(entry)
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Reflect declarative UNIQUE constraints from sysindexes (status2 & 2) and index_col."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT i.name, i.indid, i.status, i.keycnt, i.status2 "
            "FROM sysindexes AS i "
            "JOIN sysobjects AS o ON i.id = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type IN ('U', 'V') "
            "AND i.indid > 0 AND i.indid < 255 "
            "ORDER BY i.indid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        uniques: list[ReflectedUniqueConstraint] = []
        for row in rows:
            status_bits = int(row[2] or 0)
            status2_bits = int(row[4] or 0)
            if (status2_bits & 2) and not (status_bits & 2048):
                cols = self._resolve_index_columns(
                    connection,
                    schema_name,
                    table_name,
                    int(row[1]),
                    row[3],
                )
                if cols:
                    uniques.append({"name": str(row[0]).strip(), "column_names": cols})
        return uniques

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Reflect table and column CHECK constraints from sysconstraints and syscomments."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        stmt = text(
            "SELECT co.name, m.text "
            "FROM sysconstraints AS c "
            "JOIN sysobjects AS o ON c.tableid = o.id "
            "JOIN sysusers AS u ON o.uid = u.uid "
            "JOIN sysobjects AS co ON c.constrid = co.id "
            "JOIN syscomments AS m ON c.constrid = m.id "
            "WHERE u.name = :schema_name AND o.name = :table_name AND o.type = 'U' "
            "AND (c.status & 128) != 0 "
            "ORDER BY co.name, m.colid2, m.colid"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, list[str]] = {}
        for row in rows:
            const_name = str(row[0]).strip()
            text_chunk = "" if row[1] is None else str(row[1])
            grouped.setdefault(const_name, []).append(text_chunk)
        return [{"name": const_name, "sqltext": "".join(chunks).strip()} for const_name, chunks in grouped.items()]

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...]:
        """Resolve SAP ASE server version from driver metadata or SELECT @@version."""
        raw_conn = getattr(getattr(connection, "connection", None), "dbapi_connection", None)
        if raw_conn is not None:
            get_driver_fn = getattr(self, "get_driver_connection", None)
            driver_conn = get_driver_fn(raw_conn) if callable(get_driver_fn) else raw_conn
            candidates = (
                raw_conn,
                driver_conn,
                getattr(driver_conn, "driver", None),
                getattr(driver_conn, "_driver", None),
                getattr(driver_conn, "client", None),
                getattr(driver_conn, "_client", None),
            )
            for candidate in candidates:
                if candidate is None:
                    continue
                parsed = _parse_sybase_version(getattr(candidate, "server_version_info", None))
                if parsed is not None:
                    return parsed

        try:
            raw_version = connection.exec_driver_sql("SELECT @@version").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, TypeError, ValueError):
            return _DEFAULT_SYBASE_VERSION
        parsed_sql = _parse_sybase_version(raw_version)
        return parsed_sql if parsed_sql is not None else _DEFAULT_SYBASE_VERSION

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the default SAP ASE schema name (dbo)."""
        _ = connection
        return "dbo"

    def _resolve_sybase_schema(self, connection: "Connection", schema: str | None) -> str:
        if schema is not None:
            cleaned = schema.strip()
            if "." in cleaned:
                msg = f"Cross-database SAP ASE reflection is not supported for schema {schema!r}"
                raise exc.ArgumentError(msg)
            return cleaned or "dbo"
        default_schema = getattr(self, "default_schema_name", None) or self._get_default_schema_name(connection)
        return str(default_schema).strip() or "dbo"

    def _raise_missing_table(self, schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)

    def _resolve_index_columns(
        self,
        connection: "Connection",
        schema_name: str,
        table_name: str,
        indid: int,
        keycnt: Any,
    ) -> list[str]:
        max_keys = (
            min(keycnt, _SYBASE_MAX_INDEX_KEYS)
            if isinstance(keycnt, int) and not isinstance(keycnt, bool) and keycnt > 0
            else _SYBASE_MAX_INDEX_KEYS
        )
        stmt = text("SELECT index_col(:table_name, :indid, :key_num, USER_ID(:schema_name))")
        cols: list[str] = []
        for pos in range(1, max_keys + 1):
            col_name = connection.scalar(
                stmt,
                {"table_name": table_name, "indid": indid, "key_num": pos, "schema_name": schema_name},
            )
            if col_name is None:
                break
            cleaned = str(col_name).strip()
            if not cleaned:
                break
            cols.append(cleaned)
        return cols


def _parse_sybase_version(raw: Any) -> tuple[int, ...] | None:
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
    text_val = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)
    match = _SYBASE_VERSION_RE.search(text_val.strip())
    if match is None:
        return None
    return tuple(int(group) for group in match.groups() if group is not None)


def _parse_sybase_default(raw: Any) -> str | None:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    if cleaned.upper().startswith("DEFAULT"):
        stripped = cleaned[7:].strip()
        return stripped or None
    return cleaned
