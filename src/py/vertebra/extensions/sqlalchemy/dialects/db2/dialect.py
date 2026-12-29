"""IBM Db2 LUW execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

import re
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql.compiler import DDLCompiler, IdentifierPreparer, SQLCompiler

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects._base import (
    _BaseReflectionMixin,
    _inspect_driver_server_version,
    _parse_version_tuple,
)
from vertebra.extensions.sqlalchemy.dialects.db2.compiler import (
    DB2Compiler,
    DB2DDLCompiler,
    DB2IdentifierPreparer,
    DB2TypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.db2.types import DB2_ISCHEMA_NAMES, resolve_db2_type

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        ExecutionContext,
        IsolationLevel,
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )
    from sqlalchemy.sql.schema import Sequence
    from sqlalchemy.sql.sqltypes import Integer

__all__ = (
    "AsyncDB2Dialect",
    "DB2DialectBase",
    "DB2ExecutionContext",
    "DB2ReflectionMixin",
    "SyncDB2Dialect",
)

_DB2_FK_RULES: Final[dict[str, str]] = {
    "C": "CASCADE",
    "N": "SET NULL",
    "R": "RESTRICT",
    "A": "NO ACTION",
}
_DB2_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")
_DEFAULT_DB2_VERSION: Final[tuple[int, int, int]] = (11, 5, 0)
_DB2_VERSION_QUERY: Final[str] = "SELECT SERVICE_LEVEL FROM TABLE(SYSPROC.ENV_GET_INST_INFO())"

_DB2_ISOLATION_TO_CODE: Final[dict[str, str]] = {
    "READ UNCOMMITTED": "UR",
    "READ COMMITTED": "CS",
    "REPEATABLE READ": "RS",
    "SERIALIZABLE": "RR",
}
_DB2_CODE_TO_ISOLATION: Final[dict[str, "IsolationLevel"]] = {
    "UR": "READ UNCOMMITTED",
    "CS": "READ COMMITTED",
    "RS": "REPEATABLE READ",
    "RR": "SERIALIZABLE",
}
_DB2_SELECT_ONE: Final[str] = "SELECT 1 FROM SYSIBM.SYSDUMMY1"
_DB2_ISOLATION_QUERY: Final[str] = "SELECT CURRENT ISOLATION FROM SYSIBM.SYSDUMMY1"
_DB2_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset(
    {"08001", "08003", "08004", "08006", "08007", "40003", "57017", "57019"}
)
_DB2_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"23505", "40001", "57014"})
_DB2_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({-30081, -1224, -1229})
_DB2_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({-803, -911, -913, -952, -30082})


class DB2ExecutionContext(DefaultExecutionContext):
    """Execution context for IBM Db2 LUW sequence firing and IDENTITY_VAL_LOCAL() fallback."""

    def fire_sequence(self, seq: "Sequence", type_: "Integer") -> int:
        """Execute NEXT VALUE FOR <seq> FROM SYSIBM.SYSDUMMY1 and return the generated integer."""
        stmt = f"SELECT NEXT VALUE FOR {self.identifier_preparer.format_sequence(seq)} FROM SYSIBM.SYSDUMMY1"
        return int(self._execute_scalar(stmt, type_))

    def get_lastrowid(self) -> int:
        """Return cursor.lastrowid or query IDENTITY_VAL_LOCAL() when postfetch_lastrowid applies."""
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            return int(cursor_lastrowid)
        should_postfetch = getattr(
            self.compiled,
            "postfetch_lastrowid",
            getattr(self.dialect, "postfetch_lastrowid", True),
        )
        if should_postfetch:
            value = self._execute_scalar("SELECT IDENTITY_VAL_LOCAL() FROM SYSIBM.SYSDUMMY1", None)
            if value is not None:
                return int(value)
        return 0


class DB2ReflectionMixin(_BaseReflectionMixin):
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
        driver_ver = _inspect_driver_server_version(connection, _parse_db2_version, dialect=self)
        if driver_ver is not None:
            return driver_ver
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


class DB2DialectBase(DB2ReflectionMixin):
    """Shared SQLAlchemy 2.1 reflection, isolation, and disconnect logic for IBM Db2 LUW."""

    name = "db2"
    default_paramstyle = "qmark"
    paramstyle = "qmark"
    positional = True
    supports_statement_cache = True
    supports_sequences = True
    sequences_optional = True
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    insert_returning = True
    update_returning = True
    delete_returning = True
    requires_name_normalize = True
    max_identifier_length = 128
    supports_comments = True
    inline_comments = False
    supports_alter = True
    supports_views = True

    preparer: type[IdentifierPreparer] = DB2IdentifierPreparer
    statement_compiler: type[SQLCompiler] = DB2Compiler
    ddl_compiler: type[DDLCompiler] = DB2DDLCompiler
    type_compiler_cls: Any = DB2TypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = DB2ExecutionContext

    ischema_names: dict[str, Any] = dict(DB2_ISCHEMA_NAMES)
    _dialect_specific_select_one = _DB2_SELECT_ONE
    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_sqlstates: ClassVar[frozenset[str]] = _DB2_DISCONNECT_SQLSTATES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _DB2_NON_DISCONNECT_SQLSTATES
    _disconnect_codes: ClassVar[frozenset[int]] = _DB2_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _DB2_NON_DISCONNECT_CODES

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple["IsolationLevel", ...]:
        """Return supported IBM Db2 LUW isolation levels."""
        _ = dbapi_conn
        return (
            "AUTOCOMMIT",
            "READ UNCOMMITTED",
            "READ COMMITTED",
            "REPEATABLE READ",
            "SERIALIZABLE",
        )

    def get_default_isolation_level(self, dbapi_conn: Any) -> "IsolationLevel":
        """Return the initial Db2 isolation level (defaulting to READ COMMITTED / CS)."""
        return self.get_isolation_level(dbapi_conn)

    def get_isolation_level(self, dbapi_connection: Any) -> "IsolationLevel":
        """Inspect autocommit or query CURRENT ISOLATION from SYSIBM.SYSDUMMY1."""
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        dbapi_err = getattr(getattr(self, "dbapi", None), "Error", None)
        caught_errors: tuple[type[BaseException], ...] = (
            (dbapi_err, exc.SQLAlchemyError, AttributeError, RuntimeError, TypeError, ValueError)
            if isinstance(dbapi_err, type) and issubclass(dbapi_err, BaseException)
            else (exc.SQLAlchemyError, AttributeError, RuntimeError, TypeError, ValueError)
        )
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(_DB2_ISOLATION_QUERY)
            row = cursor.fetchone()
        except caught_errors:
            return "READ COMMITTED"
        finally:
            cursor.close()
        if not row or row[0] is None:
            return "READ COMMITTED"
        token = str(row[0]).strip().upper()
        return _DB2_CODE_TO_ISOLATION.get(token, "READ COMMITTED")

    def set_isolation_level(self, dbapi_connection: Any, level: "IsolationLevel") -> None:
        """Apply AUTOCOMMIT or SET CURRENT ISOLATION = UR|CS|RS|RR on the Db2 session."""
        normalized = level.strip().upper().replace("_", " ")
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        db2_code = _DB2_ISOLATION_TO_CODE.get(normalized)
        if db2_code is None:
            msg = f"Invalid Db2 isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        if getattr(dbapi_connection, "autocommit", False):
            dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET CURRENT ISOLATION = {db2_code}")
        finally:
            cursor.close()


class SyncDB2Dialect(DB2DialectBase, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for IBM Db2 LUW (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncDB2Dialect(DB2DialectBase, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for IBM Db2 LUW (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _parse_db2_version(raw: Any) -> tuple[int, ...] | None:
    if isinstance(raw, (tuple, list)):
        return _parse_version_tuple(raw)
    if raw is None:
        return None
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
