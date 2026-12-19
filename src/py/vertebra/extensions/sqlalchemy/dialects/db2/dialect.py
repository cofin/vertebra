"""IBM Db2 LUW execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

from typing import TYPE_CHECKING, Any, ClassVar, Final

from sqlalchemy import exc
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql.compiler import DDLCompiler, IdentifierPreparer, SQLCompiler

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects.db2.compiler import (
    DB2Compiler,
    DB2DDLCompiler,
    DB2IdentifierPreparer,
    DB2TypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.db2.reflection import DB2ReflectionMixin
from vertebra.extensions.sqlalchemy.dialects.db2.types import DB2_ISCHEMA_NAMES

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.engine.interfaces import ExecutionContext, IsolationLevel
    from sqlalchemy.sql.schema import Sequence
    from sqlalchemy.sql.sqltypes import Integer

__all__ = (
    "AsyncDB2Dialect",
    "DB2DialectBase",
    "DB2ExecutionContext",
    "SyncDB2Dialect",
)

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

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True when the Db2 exception indicates a lost session, honoring SQLCODE and SQLSTATE overrides."""
        vendor_code = self._extract_error_code_for_disconnect(e)
        sqlstate = _extract_db2_sqlstate(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
        if vendor_code is not None and vendor_code in self._disconnect_codes:
            return True
        if sqlstate is not None and sqlstate in self._non_disconnect_sqlstates:
            return False
        if sqlstate is not None and sqlstate in self._disconnect_sqlstates:
            return True
        parent_is_disconnect: Callable[[Exception, Any, Any], bool] = getattr(
            super(),
            "is_disconnect",
            lambda _e, _c, _cur: False,
        )
        if parent_is_disconnect(e, connection, cursor):
            return True
        orig = getattr(e, "orig", None)
        if orig is not None and orig is not e.__cause__ and isinstance(orig, Exception):
            return parent_is_disconnect(orig, connection, cursor)
        return False

    def do_ping(self, dbapi_connection: Any) -> bool:
        """Verify Db2 connection liveness via SYSIBM.SYSDUMMY1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(_DB2_SELECT_ONE)
        finally:
            cursor.close()
        return True

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the active DBAPI autocommit state."""
        return bool(getattr(dbapi_conn, "autocommit", False))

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

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_db2_error_code(e)


class SyncDB2Dialect(DB2DialectBase, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for IBM Db2 LUW (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncDB2Dialect(DB2DialectBase, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for IBM Db2 LUW (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _extract_db2_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("vendor_code", "sqlcode", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str):
                stripped = raw.strip()
                if stripped.lstrip("+-").isdigit():
                    return int(stripped)
    return None


def _extract_db2_sqlstate(exc_obj: BaseException) -> str | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        raw = getattr(candidate, "sqlstate", None)
        if raw is not None:
            normalized = str(raw).strip().upper()
            if normalized:
                return normalized
    return None
