"""IBM Db2 LUW SQLAlchemy SYSCAT catalog reflection mixin."""

import re
from typing import TYPE_CHECKING, Any, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection

from vertebra.extensions.sqlalchemy.dialects.db2.types import resolve_db2_type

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

__all__ = ("DB2ReflectionMixin",)

_DB2_FK_RULES: Final[dict[str, str]] = {
    "C": "CASCADE",
    "N": "SET NULL",
    "R": "RESTRICT",
    "A": "NO ACTION",
}
_DB2_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")
_DEFAULT_DB2_VERSION: Final[tuple[int, int, int]] = (11, 5, 0)
_DB2_VERSION_QUERY: Final[str] = "SELECT SERVICE_LEVEL FROM TABLE(SYSPROC.ENV_GET_INST_INFO())"


class DB2ReflectionMixin:
    """IBM Db2 LUW catalog reflection methods querying ``SYSCAT.*`` views."""

    ischema_names: dict[str, Any]

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Return non-system schema names from SYSCAT.SCHEMATA."""
        _ = kw
        stmt = text("SELECT SCHEMANAME FROM SYSCAT.SCHEMATA WHERE SCHEMANAME NOT LIKE 'SYS%' ORDER BY SCHEMANAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in SYSCAT.SCHEMATA."""
        _ = kw
        stmt = text("SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = :schema_name FETCH FIRST 1 ROWS ONLY")
        return connection.scalar(stmt, {"schema_name": self._denorm_ident(schema_name)}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return base table names from SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text("SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = :schema_name AND TYPE = 'T' ORDER BY TABNAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return view names from SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text("SELECT TABNAME FROM SYSCAT.TABLES WHERE TABSCHEMA = :schema_name AND TYPE = 'V' ORDER BY TABNAME")
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition text for view_name from SYSCAT.VIEWS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_view = self._denorm_ident(view_name)
        stmt = text("SELECT TEXT FROM SYSCAT.VIEWS WHERE VIEWSCHEMA = :schema_name AND VIEWNAME = :view_name")
        view_sql = connection.scalar(stmt, {"schema_name": schema_name, "view_name": norm_view})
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
        """Return True if table_name exists as a table or view in SYSCAT.TABLES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT 1 FROM SYSCAT.TABLES "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name AND TYPE IN ('T', 'V') "
            "FETCH FIRST 1 ROWS ONLY"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "table_name": norm_table}) is not None

    @reflection.cache
    def get_columns(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedColumn"]:
        """Reflect table or view columns from SYSCAT.COLUMNS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT COLNAME, TYPENAME, LENGTH, SCALE, NULLS, DEFAULT, IDENTITY, GENERATED, TEXT, REMARKS, CODEPAGE "
            "FROM SYSCAT.COLUMNS "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name "
            "ORDER BY COLNO"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            colname, typename, length, scale, nulls_val, default_val, identity_val, generated_val, gen_text, remarks = (
                row[0],
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                row[6],
                row[7],
                row[8],
                row[9],
            )
            codepage = row[10] if len(row) > 10 else None
            is_identity = str(identity_val or "").strip().upper() == "Y"
            gen_flag = str(generated_val or "").strip().upper()
            col_info: ReflectedColumn = {
                "name": self._norm_ident(str(colname)),
                "type": resolve_db2_type(self.ischema_names, str(typename), length, scale, codepage=codepage),
                "nullable": _parse_nullable(nulls_val),
                "default": str(default_val) if default_val is not None else None,
                "autoincrement": is_identity,
                "comment": str(remarks) if remarks is not None else None,
            }
            if is_identity:
                col_info["identity"] = {
                    "always": gen_flag == "A",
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
            elif gen_flag in {"A", "D"} and gen_text is not None:
                col_info["computed"] = {"sqltext": str(gen_text), "persisted": True}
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
        """Reflect primary key metadata from SYSCAT.TABCONST joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT tc.CONSTNAME, kc.COLNAME "
            "FROM SYSCAT.TABCONST AS tc "
            "JOIN SYSCAT.KEYCOLUSE AS kc "
            "ON tc.CONSTNAME = kc.CONSTNAME "
            "AND tc.TABSCHEMA = kc.TABSCHEMA "
            "AND tc.TABNAME = kc.TABNAME "
            "WHERE tc.TABSCHEMA = :schema_name AND tc.TABNAME = :table_name AND tc.TYPE = 'P' "
            "ORDER BY kc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"constrained_columns": [], "name": None}
        pk_name = self._norm_ident(str(rows[0][0])) if rows[0][0] is not None else None
        return {
            "constrained_columns": [self._norm_ident(str(row[1])) for row in rows],
            "name": pk_name,
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect foreign key constraints from SYSCAT.REFERENCES joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT r.CONSTNAME, fkc.COLNAME, r.REFTABSCHEMA, r.REFTABNAME, pkc.COLNAME, r.DELETERULE, r.UPDATERULE "
            "FROM SYSCAT.REFERENCES AS r "
            "JOIN SYSCAT.KEYCOLUSE AS fkc "
            "ON r.CONSTNAME = fkc.CONSTNAME "
            "AND r.TABSCHEMA = fkc.TABSCHEMA "
            "AND r.TABNAME = fkc.TABNAME "
            "JOIN SYSCAT.KEYCOLUSE AS pkc "
            "ON r.REFKEYNAME = pkc.CONSTNAME "
            "AND r.REFTABSCHEMA = pkc.TABSCHEMA "
            "AND r.REFTABNAME = pkc.TABNAME "
            "AND fkc.COLSEQ = pkc.COLSEQ "
            "WHERE r.TABSCHEMA = :schema_name AND r.TABNAME = :table_name "
            "ORDER BY r.CONSTNAME, fkc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            const_name = self._norm_ident(str(row[0]))
            fk_col = self._norm_ident(str(row[1]))
            ref_schema_raw = str(row[2]).strip()
            ref_table = self._norm_ident(str(row[3]))
            ref_col = self._norm_ident(str(row[4]))
            delete_rule = _resolve_fk_rule(row[5])
            update_rule = _resolve_fk_rule(row[6])
            entry = grouped.get(const_name)
            if entry is None:
                referred_schema: str | None = None
                if ref_schema_raw != schema_name or schema is not None:
                    referred_schema = self._norm_ident(ref_schema_raw)
                options: dict[str, Any] = {}
                if delete_rule is not None:
                    options["ondelete"] = delete_rule
                if update_rule is not None:
                    options["onupdate"] = update_rule
                new_entry: ReflectedForeignKeyConstraint = {
                    "name": const_name,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": ref_table,
                    "referred_columns": [],
                }
                if options:
                    new_entry["options"] = options
                grouped[const_name] = new_entry
                entry = new_entry
            entry["constrained_columns"].append(fk_col)
            entry["referred_columns"].append(ref_col)
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Reflect secondary and unique index definitions from SYSCAT.INDEXES and SYSCAT.INDEXCOLUSE."""
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT i.INDNAME, i.UNIQUERULE, ic.COLNAME, ic.COLORDER "
            "FROM SYSCAT.INDEXES AS i "
            "JOIN SYSCAT.INDEXCOLUSE AS ic "
            "ON i.INDSCHEMA = ic.INDSCHEMA AND i.INDNAME = ic.INDNAME "
            "WHERE i.TABSCHEMA = :schema_name AND i.TABNAME = :table_name AND i.UNIQUERULE != 'P' "
            "ORDER BY i.INDNAME, ic.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedIndex] = {}
        for row in rows:
            ind_name = self._norm_ident(str(row[0]))
            unique_rule = str(row[1]).strip().upper()
            col_name = self._norm_ident(str(row[2]))
            col_order = str(row[3] or "").strip().upper()
            entry = grouped.get(ind_name)
            if entry is None:
                new_index: ReflectedIndex = {
                    "name": ind_name,
                    "column_names": [],
                    "unique": unique_rule == "U",
                }
                grouped[ind_name] = new_index
                entry = new_index
            if col_order == "I":
                include_cols = entry.setdefault("include_columns", [])
                include_cols.append(col_name)
            else:
                entry["column_names"].append(col_name)
                if col_order == "D":
                    sorting = entry.setdefault("column_sorting", {})
                    sorting[col_name] = ("desc",)
        indexes = list(grouped.values())
        if any(idx["unique"] for idx in indexes):
            unique_constraints = self.get_unique_constraints(connection, table_name, schema=schema, **kw)
            unique_by_name: dict[str, tuple[str | None, ...]] = {}
            unique_by_cols: dict[tuple[str | None, ...], str] = {}
            for uq in unique_constraints:
                uq_name = uq["name"]
                if uq_name is None:
                    continue
                uq_cols = tuple(uq["column_names"])
                unique_by_name[uq_name] = uq_cols
                unique_by_cols.setdefault(uq_cols, uq_name)
            for idx in indexes:
                if not idx["unique"]:
                    continue
                idx_name = idx["name"]
                idx_cols = tuple(idx["column_names"])
                if idx_name is not None and unique_by_name.get(idx_name) == idx_cols:
                    idx["duplicates_constraint"] = idx_name
                elif not idx.get("include_columns") and not idx.get("column_sorting") and idx_cols in unique_by_cols:
                    idx["duplicates_constraint"] = unique_by_cols[idx_cols]
        return indexes

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Reflect unique constraints from SYSCAT.TABCONST joined with SYSCAT.KEYCOLUSE."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT tc.CONSTNAME, kc.COLNAME "
            "FROM SYSCAT.TABCONST AS tc "
            "JOIN SYSCAT.KEYCOLUSE AS kc "
            "ON tc.CONSTNAME = kc.CONSTNAME "
            "AND tc.TABSCHEMA = kc.TABSCHEMA "
            "AND tc.TABNAME = kc.TABNAME "
            "WHERE tc.TABSCHEMA = :schema_name AND tc.TABNAME = :table_name AND tc.TYPE = 'U' "
            "ORDER BY tc.CONSTNAME, kc.COLSEQ"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        grouped: dict[str, ReflectedUniqueConstraint] = {}
        for row in rows:
            const_name = self._norm_ident(str(row[0]))
            col_name = self._norm_ident(str(row[1]))
            entry = grouped.get(const_name)
            if entry is None:
                new_uq: ReflectedUniqueConstraint = {"name": const_name, "column_names": []}
                grouped[const_name] = new_uq
                entry = new_uq
            entry["column_names"].append(col_name)
        return list(grouped.values())

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Reflect table check constraints from SYSCAT.CHECKS."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_table = self._denorm_ident(table_name)
        stmt = text(
            "SELECT CONSTNAME, TEXT FROM SYSCAT.CHECKS "
            "WHERE TABSCHEMA = :schema_name AND TABNAME = :table_name AND TYPE = 'C' "
            "ORDER BY CONSTNAME"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": norm_table}).fetchall()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []
        return [{"name": self._norm_ident(str(row[0])), "sqltext": str(row[1])} for row in rows]

    @reflection.cache
    def get_sequence_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Return user sequence names from SYSCAT.SEQUENCES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        stmt = text(
            "SELECT SEQNAME FROM SYSCAT.SEQUENCES WHERE SEQSCHEMA = :schema_name AND SEQTYPE = 'S' ORDER BY SEQNAME"
        )
        return [self._norm_ident(str(name)) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def has_sequence(
        self,
        connection: "Connection",
        sequence_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> bool:
        """Return True if sequence_name exists in SYSCAT.SEQUENCES."""
        _ = kw
        schema_name = self._resolve_db2_schema(connection, schema)
        norm_seq = self._denorm_ident(sequence_name)
        stmt = text(
            "SELECT 1 FROM SYSCAT.SEQUENCES "
            "WHERE SEQSCHEMA = :schema_name AND SEQNAME = :sequence_name AND SEQTYPE = 'S' "
            "FETCH FIRST 1 ROWS ONLY"
        )
        return connection.scalar(stmt, {"schema_name": schema_name, "sequence_name": norm_seq}) is not None

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...]:
        """Resolve Db2 LUW server version from driver metadata or ENV_GET_INST_INFO()."""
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
                parsed = _parse_db2_version(getattr(candidate, "server_version_info", None))
                if parsed is not None:
                    return parsed

        try:
            raw_version = connection.exec_driver_sql(_DB2_VERSION_QUERY).scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError):
            return _DEFAULT_DB2_VERSION
        parsed_sql = _parse_db2_version(raw_version)
        return parsed_sql if parsed_sql is not None else _DEFAULT_DB2_VERSION

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active Db2 CURRENT SCHEMA normalized for SQLAlchemy."""
        raw_schema = connection.exec_driver_sql("SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1").scalar()
        if raw_schema is None:
            return "db2inst1"
        cleaned = str(raw_schema).strip()
        if not cleaned:
            return "db2inst1"
        normalized = cast("Any", self).normalize_name(cleaned)
        return cast("str", normalized) if normalized else "db2inst1"

    def _resolve_db2_schema(self, connection: "Connection", schema: str | None) -> str:
        if schema is not None:
            denorm = cast("Any", self).denormalize_name(schema)
            return str(denorm).strip()
        default_schema = getattr(self, "default_schema_name", None) or self._get_default_schema_name(connection)
        denorm_default = cast("Any", self).denormalize_name(default_schema)
        return str(denorm_default).strip()

    def _denorm_ident(self, ident: str) -> str:
        denorm = cast("Any", self).denormalize_name(ident)
        return str(denorm).strip()

    def _norm_ident(self, ident: str) -> str:
        norm = cast("Any", self).normalize_name(ident.strip())
        return cast("str", norm)

    def _raise_missing_table(self, schema: str | None, table_name: str) -> None:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)


def _parse_db2_version(raw: Any) -> tuple[int, ...] | None:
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
    match = _DB2_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _parse_nullable(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().upper() in {"Y", "YES", "TRUE", "1"}


def _resolve_fk_rule(code: Any) -> str | None:
    if code is None:
        return None
    rule = _DB2_FK_RULES.get(str(code).strip().upper())
    if rule == "NO ACTION":
        return None
    return rule
