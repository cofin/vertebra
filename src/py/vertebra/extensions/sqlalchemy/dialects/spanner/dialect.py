"""Cloud Spanner GoogleSQL and Spangres execution contexts and synchronous/asynchronous dialects."""

import re
import threading
from collections.abc import Callable, Mapping, MutableMapping, Sequence
from typing import Any, NoReturn, cast
from weakref import WeakKeyDictionary, WeakSet

from sqlalchemy import exc, text
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.engine import Connection, reflection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.engine.interfaces import (
    ExecutionContext,
    IsolationLevel,
    ReflectedColumn,
    ReflectedForeignKeyConstraint,
    ReflectedIndex,
    ReflectedPrimaryKeyConstraint,
    ReflectedUniqueConstraint,
)
from sqlalchemy.schema import Column, ForeignKeyConstraint, Index, SchemaItem, Table
from sqlalchemy.sql import compiler, sqltypes
from sqlalchemy.sql.elements import ClauseElement
from sqlalchemy.sql.type_api import TypeEngine

from vertebra.db.dbapi import NotSupportedError as DbapiNotSupportedError
from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects._base import (
    _DISCONNECT_SQLSTATES,
    _GCP_DISCONNECT_PHRASES,
    _BaseReflectionMixin,
    _register_dialect_kw_args,
)
from vertebra.extensions.sqlalchemy.dialects.spanner.compiler import (
    SpannerDDLCompiler,
    SpannerIdentifierPreparer,
    SpannerSQLCompiler,
    SpannerTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.spanner.types import (
    SpannerArray,
    SpannerBinary,
    SpannerDate,
    SpannerDateTime,
    SpannerJSONIndexType,
    SpannerJSONIntIndexType,
    SpannerJSONPathType,
    SpannerJSONStrIndexType,
    SpannerString,
    SpannerTimestamp,
    resolve_spanner_type,
)

__all__ = (
    "AsyncSpangresDialect",
    "AsyncSpannerDialect",
    "SpangresDialectMixin",
    "SpannerCommonDisconnectMixin",
    "SpannerDialectMixin",
    "SpannerExecutionContext",
    "SpannerReflectionMixin",
    "SyncSpangresDialect",
    "SyncSpannerDialect",
)

_SPANNER_ISOLATION_LEVELS: frozenset[str] = frozenset({"SERIALIZABLE", "REPEATABLE READ"})
_UNSET = object()
_FOR_UPDATE_RE = re.compile(r"\bFOR\s+UPDATE\b", re.IGNORECASE)
_CTE_MUTATING_RE = re.compile(r"\b(?:INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|FOR\s+UPDATE)\b", re.IGNORECASE)
_SELECT_KW_RE = re.compile(r"\bSELECT\b", re.IGNORECASE)


def _skip_leading_sql_trivia(sql: str) -> int:
    pos = 0
    length = len(sql)
    while pos < length:
        ch = sql[pos]
        if ch.isspace():
            pos += 1
        elif ch == "-" and pos + 1 < length and sql[pos + 1] == "-":
            nl = sql.find("\n", pos + 2)
            pos = length if nl == -1 else nl + 1
        elif ch == "/" and pos + 1 < length and sql[pos + 1] == "*":
            end = sql.find("*/", pos + 2)
            pos = length if end == -1 else end + 2
        else:
            break
    return pos


class SpannerExecutionContext(DefaultExecutionContext):
    """Execution context for Cloud Spanner GoogleSQL dialects."""

    _saved_conn_options: list[tuple[Any, str, Any]]
    _restore_autocommit: bool
    _restore_autocommit_conn: Any
    _tx_was_open_before_cursor: bool

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor, temporarily enabling autocommit for DDL outside active transactions."""
        self._restore_autocommit = False
        self._restore_autocommit_conn = None
        self._tx_was_open_before_cursor = False
        dbapi_conn = getattr(self, "_dbapi_connection", None)
        raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
        if getattr(self, "isddl", False):
            if raw_conn is not None and not getattr(raw_conn, "autocommit", True):
                tx_conn = getattr(raw_conn, "_connection", raw_conn)
                tx_open_fn = getattr(tx_conn, "_transaction_open", None)
                if callable(tx_open_fn) and tx_open_fn():
                    is_ro_fn = getattr(self.dialect, "_is_readonly_tx", None)
                    if callable(is_ro_fn) and is_ro_fn(raw_conn):
                        raw_conn.rollback()
                        clear_ro_fn = getattr(self.dialect, "_clear_readonly_tx", None)
                        if callable(clear_ro_fn):
                            clear_ro_fn(raw_conn)
                    else:
                        msg = (
                            "Cloud Spanner does not allow DDL inside an active transaction; "
                            "commit or roll back first, or run DDL with isolation_level='AUTOCOMMIT'."
                        )
                        raise exc.InvalidRequestError(msg)
                raw_conn.autocommit = True
                self._restore_autocommit = True
                self._restore_autocommit_conn = raw_conn
                try:
                    cursor = super().create_cursor()
                except BaseException:
                    self._restore_ddl_autocommit()
                    raise
            else:
                cursor = super().create_cursor()
        else:
            if raw_conn is not None and not getattr(raw_conn, "autocommit", True):
                tx_conn = getattr(raw_conn, "_connection", raw_conn)
                tx_open_fn = getattr(tx_conn, "_transaction_open", None)
                self._tx_was_open_before_cursor = bool(callable(tx_open_fn) and tx_open_fn())
            cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            try:
                cursor.arraysize = arraysize
            except BaseException:
                self._restore_ddl_autocommit()
                raise
        return cursor

    def get_insert_default(self, column: Column[Any]) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without autoincrement assumptions."""
        super_default: Callable[[Column[Any]], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup and forward supported Spanner execution options."""
        self._saved_conn_options = []
        try:
            super_pre_exec: Callable[[], None] = super().pre_exec
            super_pre_exec()
            if not self.execution_options:
                return
            dbapi_conn = getattr(self, "_dbapi_connection", None)
            raw_conn = getattr(dbapi_conn, "driver_connection", dbapi_conn)
            if raw_conn is not None:
                for opt_name in ("read_only", "staleness", "request_priority", "transaction_tag"):
                    value = self.execution_options.get(opt_name)
                    if value is not None and hasattr(raw_conn, opt_name):
                        self._saved_conn_options.append((raw_conn, opt_name, getattr(raw_conn, opt_name, _UNSET)))
                        setattr(raw_conn, opt_name, value)
            cursor = getattr(self, "cursor", None)
            if cursor is not None:
                for opt_name in ("request_tag", "timeout"):
                    value = self.execution_options.get(opt_name)
                    if value is not None and hasattr(cursor, opt_name):
                        setattr(cursor, opt_name, value)
        except BaseException:
            self.restore_conn_options()
            raise

    def post_exec(self) -> None:
        """Restore connection-level Spanner execution options and DDL autocommit state."""
        try:
            super_post_exec: Callable[[], None] = super().post_exec
            super_post_exec()
        finally:
            self.restore_conn_options()

    def restore_conn_options(self) -> None:
        """Idempotently restore connection-level Spanner execution options and DDL autocommit state."""
        saved = getattr(self, "_saved_conn_options", None)
        if saved:
            for raw_conn, opt_name, previous in reversed(saved):
                if previous is _UNSET:
                    if hasattr(raw_conn, opt_name):
                        delattr(raw_conn, opt_name)
                else:
                    setattr(raw_conn, opt_name, previous)
            self._saved_conn_options = []
        self._restore_ddl_autocommit()

    def fire_sequence(self, seq: Any, type_: TypeEngine[Any]) -> Any:
        """Execute SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE ...) to obtain the next sequence value."""
        return self._execute_scalar(
            f"SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE {self.identifier_preparer.format_sequence(seq)})",
            type_,
        )

    def _restore_ddl_autocommit(self) -> None:
        if getattr(self, "_restore_autocommit", False):
            raw_conn = getattr(self, "_restore_autocommit_conn", None)
            self._restore_autocommit = False
            self._restore_autocommit_conn = None
            if raw_conn is not None:
                raw_conn.autocommit = False


class SpannerCommonDisconnectMixin:
    """Declarative disconnect and pool-class defaults shared by Spanner and Spangres dialects."""

    _disconnect_sqlstates = _DISCONNECT_SQLSTATES
    _extra_disconnect_phrases = _GCP_DISCONNECT_PHRASES
    _check_connection_closed = True
    _check_grpc_unavailable = True
    _guard_parent_dbapi = True
    _use_null_pool_when_unbrokered = True


class SpannerReflectionMixin(_BaseReflectionMixin):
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
            self._raise_missing_table(schema, view_name)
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
            self._ensure_table_exists(connection, table_name, schema)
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
            self._ensure_table_exists(connection, table_name, schema)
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
            self._ensure_table_exists(connection, table_name, schema)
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
            self._ensure_table_exists(connection, table_name, schema)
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
        self._ensure_table_exists(connection, table_name, schema)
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


class SpannerDialectMixin(SpannerReflectionMixin, SpannerCommonDisconnectMixin):
    """Shared SQLAlchemy 2.1 dialect behavior for Cloud Spanner GoogleSQL (+vtb / +vtb_async)."""

    name = "spanner"
    preparer: type[compiler.IdentifierPreparer] = SpannerIdentifierPreparer
    statement_compiler: type[compiler.SQLCompiler] = SpannerSQLCompiler
    ddl_compiler: type[compiler.DDLCompiler] = SpannerDDLCompiler
    type_compiler_cls: Any = SpannerTypeCompiler
    execution_ctx_cls: type[ExecutionContext] = SpannerExecutionContext

    supports_alter = True
    supports_sane_rowcount = False
    supports_sane_multi_rowcount = False
    supports_default_values = False
    supports_sequences = True
    sequences_optional = False
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_uuid = False
    supports_statement_cache = True
    supports_native_enum = False
    supports_native_jsonb = False
    postfetch_lastrowid = False
    insert_returning = True
    update_returning = True
    delete_returning = True
    supports_multivalues_insert = True
    use_insertmanyvalues = False
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False

    ischema_names: dict[str, Any] = {
        "INT64": sqltypes.BIGINT,
        "FLOAT64": sqltypes.FLOAT,
        "FLOAT32": sqltypes.REAL,
        "BOOL": sqltypes.BOOLEAN,
        "STRING": sqltypes.String,
        "BYTES": sqltypes.LargeBinary,
        "NUMERIC": sqltypes.NUMERIC,
        "DATE": sqltypes.DATE,
        "TIMESTAMP": sqltypes.TIMESTAMP,
        "JSON": sqltypes.JSON,
    }

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.String: SpannerString,
        sqltypes._Binary: SpannerBinary,
        sqltypes.Date: SpannerDate,
        sqltypes.DateTime: SpannerDateTime,
        sqltypes.TIMESTAMP: SpannerTimestamp,
        sqltypes.ARRAY: SpannerArray,
        sqltypes.Enum: sqltypes.Enum,
        sqltypes.JSON.JSONIndexType: SpannerJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: SpannerJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: SpannerJSONStrIndexType,
        sqltypes.JSON.JSONPathType: SpannerJSONPathType,
    }

    construct_arguments: list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None = [
        (
            Table,
            {
                "interleave_in": None,
                "interleave_on_delete": None,
                "interleave_on_delete_cascade": False,
                "options": None,
                "row_deletion_policy": None,
            },
        ),
        (
            Column,
            {
                "allow_commit_timestamp": False,
                "exclude_from_returning": False,
                "options": None,
            },
        ),
        (
            Index,
            {
                "null_filtered": False,
                "storing": None,
                "interleave_in": None,
            },
        ),
        (
            ForeignKeyConstraint,
            {
                "not_enforced": False,
            },
        ),
    ]

    _json_serializer: Any
    _json_deserializer: Any
    _isolation_levels: WeakKeyDictionary[Any, IsolationLevel]
    _readonly_tx_conns: WeakSet[Any]
    _isolation_lock: threading.Lock

    def __init__(
        self,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Cloud Spanner dialect while preserving optional JSON serializer hooks."""
        super().__init__(**kwargs)
        self._isolation_levels = WeakKeyDictionary()
        self._readonly_tx_conns = WeakSet()
        self._isolation_lock = threading.Lock()
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    def do_execute(self, cursor: Any, statement: str, parameters: Any, context: Any = None) -> None:
        """Execute a statement directly through the Vertebra DBAPI cursor."""
        raw_conn, was_open, is_ro = self._begin_statement_tx_tracking(statement, context)
        try:
            cursor.execute(statement, parameters)
            self._finish_statement_tx_tracking(raw_conn, was_open=was_open, is_ro=is_ro)
        finally:
            restore_fn = getattr(context, "restore_conn_options", None)
            if callable(restore_fn):
                restore_fn()
            elif context is not None and getattr(context, "_restore_autocommit", False):
                context._restore_ddl_autocommit()

    def do_execute_no_params(self, cursor: Any, statement: str, context: Any = None) -> None:
        """Execute a parameterless statement directly through the Vertebra DBAPI cursor."""
        raw_conn, was_open, is_ro = self._begin_statement_tx_tracking(statement, context)
        try:
            cursor.execute(statement)
            self._finish_statement_tx_tracking(raw_conn, was_open=was_open, is_ro=is_ro)
        finally:
            restore_fn = getattr(context, "restore_conn_options", None)
            if callable(restore_fn):
                restore_fn()
            elif context is not None and getattr(context, "_restore_autocommit", False):
                context._restore_ddl_autocommit()

    def do_executemany(self, cursor: Any, statement: str, parameters: Any, context: Any = None) -> None:
        """Execute a batch statement directly through the Vertebra DBAPI cursor."""
        if context is not None:
            dbapi_conn = getattr(context, "_dbapi_connection", None)
            raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
            if raw_conn is not None:
                self._clear_readonly_tx(raw_conn)
        try:
            cursor.executemany(statement, parameters)
        finally:
            restore_fn = getattr(context, "restore_conn_options", None)
            if callable(restore_fn):
                restore_fn()
            elif context is not None and getattr(context, "_restore_autocommit", False):
                context._restore_ddl_autocommit()

    def do_commit(self, dbapi_connection: Any) -> None:
        """Commit via the Vertebra DBAPI connection without spanner_dbapi trace attributes."""
        self._clear_readonly_tx(dbapi_connection)
        dbapi_connection.commit()

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back via the Vertebra DBAPI connection without spanner_dbapi unwrapping."""
        self._clear_readonly_tx(dbapi_connection)
        dbapi_connection.rollback()

    def do_close(self, dbapi_connection: Any) -> None:
        """Close the Vertebra DBAPI connection cleanly."""
        self._clear_readonly_tx(dbapi_connection)
        self._clear_isolation_level(dbapi_connection)
        dbapi_connection.close()

    def do_terminate(self, dbapi_connection: Any) -> None:
        """Clear recorded isolation state and terminate the DBAPI connection."""
        self._clear_readonly_tx(dbapi_connection)
        self._clear_isolation_level(dbapi_connection)
        super_terminate: Callable[[Any], None] | None = getattr(super(), "do_terminate", None)
        if callable(super_terminate):
            super_terminate(dbapi_connection)
            return
        dbapi_connection.close()

    def get_isolation_level_values(self, dbapi_conn: Any) -> Sequence[IsolationLevel]:
        """Return supported Cloud Spanner GoogleSQL isolation levels."""
        _ = dbapi_conn
        return ("AUTOCOMMIT", "SERIALIZABLE", "REPEATABLE READ")

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        """Return the active Cloud Spanner isolation level without spanner_dbapi proxies."""
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        recorded = self._get_recorded_isolation_level(dbapi_connection)
        if recorded is not None:
            return recorded
        level = getattr(dbapi_connection, "isolation_level", None)
        return cast("IsolationLevel", str(level).upper()) if level else "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        """Apply Cloud Spanner isolation level or autocommit mode on the DBAPI connection."""
        normalized = level.upper()
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            self._clear_isolation_level(dbapi_connection)
            if hasattr(dbapi_connection, "isolation_level"):
                try:
                    dbapi_connection.isolation_level = None
                except (AttributeError, TypeError):
                    return
            return
        if normalized not in _SPANNER_ISOLATION_LEVELS:
            msg = f"Invalid Cloud Spanner isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        self._record_isolation_level(dbapi_connection, cast("IsolationLevel", normalized))
        dbapi_connection.autocommit = False

    @staticmethod
    def _is_readonly_statement(statement: str, context: Any) -> bool:
        if context is None or getattr(context, "isddl", False):
            return False
        if (
            getattr(context, "isinsert", False)
            or getattr(context, "isupdate", False)
            or getattr(context, "isdelete", False)
        ):
            return False
        pos = _skip_leading_sql_trivia(statement)
        end = pos
        limit = min(len(statement), pos + 16)
        while end < limit and (statement[end].isalpha() or statement[end] == "_"):
            end += 1
        keyword = statement[pos:end].upper()
        if keyword == "SELECT":
            return _FOR_UPDATE_RE.search(statement, end) is None
        if keyword == "WITH":
            return _CTE_MUTATING_RE.search(statement, end) is None and _SELECT_KW_RE.search(statement, end) is not None
        return False

    def _begin_statement_tx_tracking(self, statement: str, context: Any) -> tuple[Any, bool, bool]:
        if context is None or getattr(context, "isddl", False):
            return None, False, False
        dbapi_conn = getattr(context, "_dbapi_connection", None)
        raw_conn = getattr(dbapi_conn, "dbapi_connection", dbapi_conn)
        if raw_conn is None or getattr(raw_conn, "autocommit", True):
            return None, False, False
        was_open = bool(getattr(context, "_tx_was_open_before_cursor", False))
        is_ro = self._is_readonly_statement(statement, context)
        if not is_ro:
            self._clear_readonly_tx(raw_conn)
        return raw_conn, was_open, is_ro

    def _finish_statement_tx_tracking(self, raw_conn: Any, *, was_open: bool, is_ro: bool) -> None:
        if raw_conn is None or not is_ro or was_open:
            return
        tx_conn = self._isolation_key(raw_conn)
        tx_open_fn = getattr(tx_conn, "_transaction_open", None)
        if callable(tx_open_fn) and tx_open_fn():
            with self._isolation_lock:
                try:
                    self._readonly_tx_conns.add(tx_conn)
                except TypeError:
                    return

    def _is_readonly_tx(self, dbapi_connection: Any) -> bool:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                return key in self._readonly_tx_conns
            except TypeError:
                return False

    def _clear_readonly_tx(self, dbapi_connection: Any) -> None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._readonly_tx_conns.discard(key)
            except TypeError:
                return

    def _isolation_key(self, dbapi_connection: Any) -> Any:
        return getattr(dbapi_connection, "_connection", dbapi_connection)

    def _record_isolation_level(self, dbapi_connection: Any, level: IsolationLevel) -> None:
        if hasattr(dbapi_connection, "isolation_level"):
            try:
                dbapi_connection.isolation_level = level
                self._clear_isolation_level(dbapi_connection)
            except (AttributeError, TypeError):
                if level == "REPEATABLE READ":
                    msg = "Spanner read-write transactions only support SERIALIZABLE isolation in this driver"
                    raise NotImplementedError(msg) from None
            else:
                return
        elif level == "REPEATABLE READ":
            msg = "Spanner read-write transactions only support SERIALIZABLE isolation in this driver"
            raise NotImplementedError(msg)
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._isolation_levels[key] = level
            except TypeError:
                return

    def _get_recorded_isolation_level(self, dbapi_connection: Any) -> IsolationLevel | None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                return self._isolation_levels.get(key)
            except TypeError:
                return None

    def _clear_isolation_level(self, dbapi_connection: Any) -> None:
        key = self._isolation_key(dbapi_connection)
        with self._isolation_lock:
            try:
                self._isolation_levels.pop(key, None)
            except TypeError:
                return


class SpangresDialectMixin(SpannerCommonDisconnectMixin):
    """Shared SQLAlchemy 2.1 dialect behavior for Cloud Spanner PostgreSQL interface (Spangres)."""

    supports_twophase = False

    def get_isolation_level_values(self, dbapi_conn: Any) -> Any:
        """Return supported Spangres isolation levels including AUTOCOMMIT."""
        _ = dbapi_conn
        return ("AUTOCOMMIT", "SERIALIZABLE", "REPEATABLE READ")

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        """Return AUTOCOMMIT when autocommit is enabled or query the active Spangres transaction isolation level."""
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SHOW TRANSACTION ISOLATION LEVEL")
            row = cursor.fetchone()
        finally:
            cursor.close()
        if row is not None and row[0] is not None:
            return cast("IsolationLevel", str(row[0]).upper())
        return "SERIALIZABLE"

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        """Apply Spangres isolation level, toggling autocommit for AUTOCOMMIT."""
        normalized = level.upper()
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        if normalized not in _SPANNER_ISOLATION_LEVELS:
            msg = f"Invalid Spangres isolation level: {level!r}"
            raise exc.ArgumentError(msg)
        dbapi_connection.autocommit = False
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {normalized}")
            cursor.execute("COMMIT")
        finally:
            cursor.close()

    def do_begin_twophase(self, connection: Any, xid: Any) -> None:
        """Reject two-phase commit begin because Spangres does not support XA transactions."""
        _ = (connection, xid)
        self._twophase_unsupported()

    def do_prepare_twophase(self, connection: Any, xid: Any) -> None:
        """Reject two-phase commit prepare because Spangres does not support PREPARE TRANSACTION."""
        _ = (connection, xid)
        self._twophase_unsupported()

    def do_commit_twophase(
        self,
        connection: Any,
        xid: Any,
        is_prepared: bool = True,
        recover: bool = False,
    ) -> None:
        """Reject two-phase commit commit because Spangres does not support COMMIT PREPARED."""
        _ = (connection, xid, is_prepared, recover)
        self._twophase_unsupported()

    def do_rollback_twophase(
        self,
        connection: Any,
        xid: Any,
        is_prepared: bool = True,
        recover: bool = False,
    ) -> None:
        """Reject two-phase commit rollback because Spangres does not support ROLLBACK PREPARED."""
        _ = (connection, xid, is_prepared, recover)
        self._twophase_unsupported()

    def do_recover_twophase(self, connection: Any) -> list[Any]:
        """Reject two-phase commit recovery because Spangres has no pg_prepared_xacts."""
        _ = connection
        self._twophase_unsupported()

    def _twophase_unsupported(self) -> NoReturn:
        msg = "Cloud Spanner Spangres does not support two-phase commit (XA / PREPARE TRANSACTION)"
        raise exc.NotSupportedError(None, None, DbapiNotSupportedError(msg))


class SyncSpannerDialect(SpannerDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Cloud Spanner GoogleSQL (+vtb / +vertebra)."""

    name = "spanner"
    driver = "vtb"
    supports_statement_cache = True


class AsyncSpannerDialect(SpannerDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Cloud Spanner GoogleSQL (+vtb_async / +vertebra_async)."""

    name = "spanner"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


class SyncSpangresDialect(SpangresDialectMixin, _SyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 synchronous dialect for Spanner Spangres (+vtb / +vertebra)."""

    name = "spangres"
    driver = "vtb"
    default_paramstyle = "numeric_dollar"
    paramstyle = "numeric_dollar"
    positional = True
    supports_statement_cache = True
    supports_native_jsonb = True


class AsyncSpangresDialect(SpangresDialectMixin, _AsyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Spanner Spangres (+vtb_async / +vertebra_async)."""

    name = "spangres"
    driver = "vtb_async"
    is_async = True
    default_paramstyle = "numeric_dollar"
    paramstyle = "numeric_dollar"
    positional = True
    supports_statement_cache = True
    supports_native_jsonb = True


_register_dialect_kw_args("spanner", SpannerDialectMixin.construct_arguments)
