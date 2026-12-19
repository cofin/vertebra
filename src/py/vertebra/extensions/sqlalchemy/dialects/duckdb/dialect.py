"""DuckDB synchronous and asynchronous SQLAlchemy 2.1 dialects."""

from typing import TYPE_CHECKING, Any, Literal, cast

from sqlalchemy import exc
from sqlalchemy.dialects.postgresql.base import PGDialect, PGExecutionContext
from sqlalchemy.engine import Connection
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.engine.interfaces import IsolationLevel
from sqlalchemy.engine.url import URL

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects.duckdb.compiler import DuckDBDDLCompiler, DuckDBIdentifierPreparer
from vertebra.extensions.sqlalchemy.dialects.duckdb.reflection import DuckDBInspector, DuckDBReflectionMixin
from vertebra.extensions.sqlalchemy.dialects.duckdb.types import DUCKDB_ISCHEMA_NAMES

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "AsyncDuckDBDialect",
    "DuckDBDialectBase",
    "DuckDBExecutionContext",
    "SyncDuckDBDialect",
)


class DuckDBExecutionContext(PGExecutionContext):
    """Execution context for DuckDB avoiding PG SERIAL nextval fabrication and psycopg2 notices."""

    def get_insert_default(self, column: Any) -> Any:
        """Evaluate explicit column defaults and Sequences without fabricating PG SERIAL nextval calls."""
        default_fn: Callable[[Any, Any], Any] = DefaultExecutionContext.get_insert_default
        return default_fn(self, column)

    def _log_notices(self, cursor: Any) -> None:
        """Log connection notices only when exposed by the underlying DBAPI connection."""
        conn = getattr(cursor, "connection", None)
        if conn is None or not getattr(conn, "notices", None):
            return
        parent_log = getattr(super(), "_log_notices", None)
        if callable(parent_log):
            parent_log(cursor)


class DuckDBDialectBase(DuckDBReflectionMixin):
    """Shared self-contained DuckDB dialect behavior over SQLAlchemy 2.1 PGDialect."""

    ddl_compiler = DuckDBDDLCompiler
    supports_statement_cache = True
    supports_sane_rowcount = False
    supports_sane_multi_rowcount = False
    supports_server_side_cursors = False
    div_is_floordiv = False
    default_paramstyle = "qmark"
    paramstyle = "qmark"
    positional = True
    ischema_names: dict[str, Any] = dict(DUCKDB_ISCHEMA_NAMES)
    _supports_create_index_concurrently = False
    _check_connection_closed = True
    _guard_parent_dbapi = True
    _json_serializer: Any
    _json_deserializer: Any

    def __init__(self, **kwargs: Any) -> None:
        """Initialize the DuckDB dialect forwarding SQLAlchemy keyword options."""
        cast("Any", super()).__init__(**kwargs)

    def initialize(self, connection: Connection) -> None:
        """Initialize dialect capabilities without querying PostgreSQL-only settings."""
        self_dialect = cast("DefaultDialect", self)
        DefaultDialect.initialize(self_dialect, connection)
        pg_self = cast("PGDialect", self)
        pg_self._backslash_escapes = False
        pg_self.supports_smallserial = False
        pg_self._supports_create_index_concurrently = False
        pg_self._supports_drop_index_concurrently = False
        pg_self.supports_identity_columns = False
        pg_self._supports_jsonb_subscripting = False
        pg_self.supports_virtual_generated_columns = False

    def create_connect_args(self, url: URL) -> tuple[Any, dict[str, Any]]:
        """Pass the rendered URL explicitly without percent-encoding DuckDB :memory: paths."""
        clean_url = url.difference_update_query(["shm_broker"]) if "shm_broker" in url.query else url
        rendered = clean_url.render_as_string(hide_password=False)
        if clean_url.database == ":memory:":
            rendered = rendered.replace("/%3Amemory%3A", "/:memory:", 1)
        return (), {"url": rendered}

    def do_begin(self, dbapi_connection: Any) -> None:
        """Leave transaction start to DBAPI execution since async adapters omit .begin()."""
        _ = dbapi_connection

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back the active DBAPI transaction cleanly."""
        dbapi_connection.rollback()

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify liveness using SELECT 1 without requiring a .closed attribute."""
        select_one: str = getattr(self, "_dialect_specific_select_one", "SELECT 1")
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(select_one)
        finally:
            cursor.close()
        return True

    def get_default_isolation_level(self, dbapi_conn: Any) -> IsolationLevel:
        """Return the default DuckDB isolation level without issuing PG-only SHOW queries."""
        _ = dbapi_conn
        return "READ COMMITTED"

    def get_isolation_level(self, dbapi_connection: Any) -> IsolationLevel:
        """Return the active connection isolation level based on DBAPI autocommit state."""
        return "AUTOCOMMIT" if getattr(dbapi_connection, "autocommit", False) else "READ COMMITTED"

    def get_isolation_level_values(self, dbapi_conn: Any) -> Any:
        """Return supported DuckDB isolation levels."""
        _ = dbapi_conn
        return ("AUTOCOMMIT", "READ COMMITTED")

    def set_isolation_level(self, dbapi_connection: Any, level: IsolationLevel) -> None:
        """Toggle DBAPI autocommit for AUTOCOMMIT or READ COMMITTED isolation levels."""
        normalized = level.upper()
        if normalized == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        if normalized == "READ COMMITTED":
            dbapi_connection.autocommit = False
            return
        msg = f"Invalid DuckDB isolation level: {level!r}"
        raise exc.ArgumentError(msg)

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the current DBAPI connection autocommit setting."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def _get_server_version_info(self, connection: Connection) -> tuple[int, int]:
        """Return PostgreSQL 8.0 compatibility tuple for SQLAlchemy dialect initialization."""
        _ = connection
        return (8, 0)

    def _get_default_schema_name(self, connection: Connection) -> str:
        """Return the active DuckDB schema name via current_schema()."""
        schema_name = connection.exec_driver_sql("SELECT current_schema()").scalar()
        return str(schema_name) if schema_name else "main"


class SyncDuckDBDialect(DuckDBDialectBase, _SyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 synchronous dialect for DuckDB (+vtb / +vertebra)."""

    name = "duckdb"
    driver = "vtb"
    supports_statement_cache = True
    ddl_compiler = DuckDBDDLCompiler
    preparer = DuckDBIdentifierPreparer
    inspector = DuckDBInspector
    execution_ctx_cls = DuckDBExecutionContext


class AsyncDuckDBDialect(DuckDBDialectBase, _AsyncDialectMixin, PGDialect):
    """SQLAlchemy 2.1 asynchronous dialect for DuckDB (+vtb_async / +vertebra_async)."""

    name = "duckdb"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True
    ddl_compiler = DuckDBDDLCompiler
    preparer = DuckDBIdentifierPreparer
    inspector = DuckDBInspector
    execution_ctx_cls = DuckDBExecutionContext
