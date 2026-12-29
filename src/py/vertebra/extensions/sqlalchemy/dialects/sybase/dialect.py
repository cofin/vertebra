"""SAP ASE / Sybase execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

import re
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Final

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
from vertebra.extensions.sqlalchemy.dialects.sybase.compiler import (
    SybaseCompiler,
    SybaseDDLCompiler,
    SybaseIdentifierPreparer,
    SybaseTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.sybase.types import SYBASE_ISCHEMA_NAMES, resolve_sybase_type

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

__all__ = (
    "AsyncSybaseDialect",
    "SybaseDialectBase",
    "SybaseExecutionContext",
    "SybaseReflectionMixin",
    "SyncSybaseDialect",
)

_DEFAULT_SYBASE_VERSION: Final[tuple[int, ...]] = (16, 0, 0)
_SYBASE_VERSION_RE: Final[re.Pattern[str]] = re.compile(
    r"Adaptive Server Enterprise/(\d+)\.(\d+)(?:\.(\d+))?(?:\.(\d+))?"
)
_SYBASE_MAX_INDEX_KEYS: Final[int] = 31
_SYBASE_MAX_FK_KEYS: Final[int] = 16
_SYBASE_INDEX_COL_EXPRS: Final[str] = ", ".join(
    f"index_col(o.name, i.indid, {pos}, u.uid)" for pos in range(1, _SYBASE_MAX_INDEX_KEYS + 1)
)
_SYBASE_INDEXES_STMT: Final = text(
    "SELECT i.name, i.indid, i.status, i.keycnt, i.status2, "
    f"{_SYBASE_INDEX_COL_EXPRS} "
    "FROM sysindexes AS i "
    "JOIN sysobjects AS o ON i.id = o.id "
    "JOIN sysusers AS u ON o.uid = u.uid "
    "WHERE u.uid = USER_ID(:schema_name) AND o.name = :table_name AND o.type IN ('U', 'V') "
    "AND i.indid > 0 AND i.indid < 255 "
    "ORDER BY i.indid"
)

_SYBASE_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"JZ0C0", "JZ006"})
_SYBASE_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57014"})
_SYBASE_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({1608, 2754, 10054})
_SYBASE_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({1205, 4002})
_SYBASE_ISOLATION_LEVELS: Final[tuple["IsolationLevel", ...]] = (
    "AUTOCOMMIT",
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)
_SYBASE_ISOLATION_TO_CODE: Final[dict[str, int]] = {
    "READ UNCOMMITTED": 0,
    "READ COMMITTED": 1,
    "REPEATABLE READ": 2,
    "SERIALIZABLE": 3,
}
_SYBASE_CODE_TO_ISOLATION: Final[dict[int, "IsolationLevel"]] = {
    0: "READ UNCOMMITTED",
    1: "READ COMMITTED",
    2: "REPEATABLE READ",
    3: "SERIALIZABLE",
}


class SybaseExecutionContext(DefaultExecutionContext):
    """Execution context fetching SELECT @@identity after IDENTITY inserts."""

    _lastrowid: int | None = None

    def post_exec(self) -> None:
        """Preserve DML rowcount and fetch SELECT @@identity when postfetch_lastrowid applies."""
        if self.isinsert or self.isupdate or self.isdelete:
            self._rowcount = self.cursor.rowcount
        self._lastrowid = None
        if (
            self.isinsert
            and not self.executemany
            and self.compiled is not None
            and bool(getattr(self.compiled, "postfetch_lastrowid", False))
            and not self._has_explicit_pk()
        ):
            cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
            if cursor_lastrowid is not None:
                try:
                    self._lastrowid = int(cursor_lastrowid)
                except (TypeError, ValueError):
                    self._lastrowid = None
            else:
                value = self._execute_scalar("SELECT @@identity", None)
                if value is not None:
                    try:
                        self._lastrowid = int(value)
                    except (TypeError, ValueError):
                        self._lastrowid = None
        parent_post_exec: Any = super().post_exec
        parent_post_exec()

    def get_lastrowid(self) -> int:
        """Return the cached @@identity value or fall back to cursor.lastrowid."""
        if self._lastrowid is not None:
            return self._lastrowid
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            try:
                return int(cursor_lastrowid)
            except (TypeError, ValueError):
                return 0
        return 0

    def _has_explicit_pk(self) -> bool:
        compiled = self.compiled
        if compiled is None or not self.compiled_parameters:
            return False
        compile_state = getattr(compiled, "compile_state", None)
        dml_table = getattr(compile_state, "dml_table", None)
        if dml_table is None:
            return False
        first_params = self.compiled_parameters[0]
        autoinc_col = getattr(dml_table, "_autoincrement_column", None)
        if autoinc_col is not None:
            return first_params.get(autoinc_col.key) is not None
        primary_key = getattr(dml_table, "primary_key", None)
        if not primary_key:
            return False
        pk_names = {col.key for col in primary_key.columns}
        return any(first_params.get(name) is not None for name in pk_names)


class SybaseReflectionMixin(_BaseReflectionMixin):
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
        """Reflect primary key constraint metadata from sysindexes in a single batched query."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        rows = self._load_table_indexes(connection, schema_name, table_name)
        for row in rows:
            status_bits = int(row[2] or 0)
            if status_bits & 2048:
                cols = _extract_batched_index_columns(row)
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
        """Reflect non-primary-key index definitions from sysindexes in a single batched query."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        rows = self._load_table_indexes(connection, schema_name, table_name)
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
            cols = _extract_batched_index_columns(row)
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
        """Reflect declarative UNIQUE constraints from sysindexes (status2 & 2) in a single batched query."""
        _ = kw
        schema_name = self._resolve_sybase_schema(connection, schema)
        rows = self._load_table_indexes(connection, schema_name, table_name)
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return []

        uniques: list[ReflectedUniqueConstraint] = []
        for row in rows:
            status_bits = int(row[2] or 0)
            status2_bits = int(row[4] or 0)
            if (status2_bits & 2) and not (status_bits & 2048):
                cols = _extract_batched_index_columns(row)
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
        driver_ver = _inspect_driver_server_version(connection, _parse_sybase_version, dialect=self)
        if driver_ver is not None:
            return driver_ver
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

    def _load_table_indexes(
        self,
        connection: "Connection",
        schema_name: str,
        table_name: str,
    ) -> list[Any]:
        return list(
            connection.execute(_SYBASE_INDEXES_STMT, {"schema_name": schema_name, "table_name": table_name}).fetchall()
        )


class SybaseDialectBase(SybaseReflectionMixin):
    """Shared SQLAlchemy 2.1 reflection, isolation, version detection, and disconnect logic for SAP ASE."""

    name = "sybase"
    paramstyle = "qmark"
    default_paramstyle = "qmark"
    positional = True
    supports_statement_cache = True
    supports_sequences = False
    supports_identity_columns = True
    postfetch_lastrowid = True
    insert_returning = False
    update_returning = False
    delete_returning = False
    supports_native_boolean = False
    supports_native_decimal = True
    supports_alter = True
    supports_views = True
    max_identifier_length = 255

    preparer: type[IdentifierPreparer] = SybaseIdentifierPreparer
    statement_compiler: type[SQLCompiler] = SybaseCompiler
    ddl_compiler: type[DDLCompiler] = SybaseDDLCompiler
    type_compiler_cls: Any = SybaseTypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = SybaseExecutionContext

    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_sqlstates: ClassVar[frozenset[str]] = _SYBASE_DISCONNECT_SQLSTATES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _SYBASE_NON_DISCONNECT_SQLSTATES
    _disconnect_codes: ClassVar[frozenset[int]] = _SYBASE_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _SYBASE_NON_DISCONNECT_CODES

    ischema_names: ClassVar[dict[str, Any]] = dict(SYBASE_ISCHEMA_NAMES)

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple["IsolationLevel", ...]:
        """Return supported SAP ASE / Sybase isolation levels."""
        _ = dbapi_conn
        return _SYBASE_ISOLATION_LEVELS

    def get_default_isolation_level(self, dbapi_conn: Any) -> "IsolationLevel":
        """Return the initial SAP ASE isolation level, defaulting to READ COMMITTED."""
        return self.get_isolation_level(dbapi_conn)

    def get_isolation_level(self, dbapi_connection: Any) -> "IsolationLevel":
        """Inspect autocommit or query SELECT @@isolation (0..3) from SAP ASE."""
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
            cursor.execute("SELECT @@isolation")
            row = cursor.fetchone()
        except caught_errors:
            return "READ COMMITTED"
        finally:
            cursor.close()
        if not row or row[0] is None:
            return "READ COMMITTED"
        code = _extract_sybase_isolation_code(row[0])
        if code is None:
            return "READ COMMITTED"
        return _SYBASE_CODE_TO_ISOLATION.get(code, "READ COMMITTED")

    def set_isolation_level(self, dbapi_connection: Any, level: "IsolationLevel") -> None:
        """Apply AUTOCOMMIT or SET TRANSACTION ISOLATION LEVEL 0..3 on the SAP ASE session."""
        normalized = level.strip().upper().replace("_", " ")
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        ase_code = _SYBASE_ISOLATION_TO_CODE.get(normalized)
        if ase_code is None:
            msg = f"Invalid SAP ASE / Sybase isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        if getattr(dbapi_connection, "autocommit", False):
            dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {ase_code}")
        finally:
            cursor.close()


class SyncSybaseDialect(SybaseDialectBase, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for SAP ASE / Sybase (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncSybaseDialect(SybaseDialectBase, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for SAP ASE / Sybase (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _extract_batched_index_columns(row: Any) -> list[str]:
    keycnt = row[3]
    max_keys = (
        min(keycnt, _SYBASE_MAX_INDEX_KEYS)
        if isinstance(keycnt, int) and not isinstance(keycnt, bool) and keycnt > 0
        else _SYBASE_MAX_INDEX_KEYS
    )
    cols: list[str] = []
    for raw_col in row[5 : 5 + max_keys]:
        if raw_col is None:
            break
        cleaned = str(raw_col).strip()
        if not cleaned:
            break
        cols.append(cleaned)
    return cols


def _parse_sybase_version(raw: Any) -> tuple[int, ...] | None:
    return _parse_version_tuple(raw, _SYBASE_VERSION_RE)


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


def _extract_sybase_isolation_code(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool):
        return raw
    if isinstance(raw, Decimal):
        return int(raw)
    if isinstance(raw, str):
        cleaned = raw.strip()
        if cleaned.isdigit():
            return int(cleaned)
    return None
