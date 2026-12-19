"""SAP ASE / Sybase execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql.compiler import DDLCompiler, IdentifierPreparer, SQLCompiler

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects.sybase.compiler import (
    SybaseCompiler,
    SybaseDDLCompiler,
    SybaseIdentifierPreparer,
    SybaseTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.sybase.reflection import SybaseReflectionMixin
from vertebra.extensions.sqlalchemy.dialects.sybase.types import SYBASE_ISCHEMA_NAMES

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.engine.interfaces import ExecutionContext, IsolationLevel

__all__ = (
    "AsyncSybaseDialect",
    "SybaseDialectBase",
    "SybaseExecutionContext",
    "SyncSybaseDialect",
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

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True when a SAP ASE / TDS exception represents a lost connection."""
        vendor_code = cast("Any", self)._extract_error_code_for_disconnect(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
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
        """Verify SAP ASE connection liveness via SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the active DBAPI autocommit state."""
        return bool(getattr(dbapi_conn, "autocommit", False))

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

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_sybase_error_code(e)


class SyncSybaseDialect(SybaseDialectBase, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for SAP ASE / Sybase (+vtb / +vertebra)."""

    driver = "vtb"
    supports_statement_cache = True


class AsyncSybaseDialect(SybaseDialectBase, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for SAP ASE / Sybase (+vtb_async / +vertebra_async)."""

    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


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


def _extract_sybase_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("vendor_code", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str) and raw.strip().isdigit():
                return int(raw.strip())
    return None
