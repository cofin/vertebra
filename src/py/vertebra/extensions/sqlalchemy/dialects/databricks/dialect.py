"""Databricks SQL execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

import re
from collections.abc import Callable, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, Literal, cast

from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.schema import Table
from sqlalchemy.types import TypeEngine

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects.databricks.compiler import (
    DatabricksCompiler,
    DatabricksDDLCompiler,
    DatabricksIdentifierPreparer,
    DatabricksTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.databricks.reflection import DatabricksReflectionMixin
from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    TIMESTAMP_NTZ,
    TINYINT,
    VARIANT,
    DatabricksJSONIndexType,
    DatabricksJSONIntIndexType,
    DatabricksJSONPathType,
    DatabricksJSONStrIndexType,
)

if TYPE_CHECKING:
    from sqlalchemy.engine.interfaces import ExecutionContext
    from sqlalchemy.engine.url import URL
    from sqlalchemy.sql.compiler import DDLCompiler, IdentifierPreparer, SQLCompiler
    from sqlalchemy.sql.elements import ClauseElement
    from sqlalchemy.sql.schema import SchemaItem

__all__ = (
    "AsyncDatabricksDialect",
    "DatabricksDialectMixin",
    "DatabricksExecutionContext",
    "SyncDatabricksDialect",
)

_DATABRICKS_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({502, 503, 504})
_DATABRICKS_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({400, 401, 403, 404})
_DATABRICKS_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57014"})
_DATABRICKS_DISCONNECT_PHRASES: Final[tuple[str, ...]] = (
    "http 502",
    "http 503",
    "http 504",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "http transport error",
    "thrift transport closed",
    "transport closed",
    "transport is closed",
    "ttransportexception",
    "databricks client is closed",
    "session closed",
    "session is closed",
    "invalid sessionhandle",
    "unexpected eof",
    "goaway",
    "reset by peer",
)
_DATABRICKS_DISCONNECT_REGEX: Final[re.Pattern[str]] = re.compile(
    r"\bhttp(?:\s+status)?\s*[:=]?\s*50[234]\b",
    re.IGNORECASE,
)


class DatabricksExecutionContext(DefaultExecutionContext):
    """Execution context supporting Databricks REST v2.0 and Thrift execution modes."""

    def create_cursor(self) -> Any:
        """Create a DBAPI cursor and apply configured dialect arraysize when present."""
        cursor = super().create_cursor()
        arraysize = getattr(self.dialect, "arraysize", None)
        if arraysize:
            cursor.arraysize = arraysize
        return cursor

    def get_insert_default(self, column: Any) -> Any:
        """Evaluate SQLAlchemy column insert defaults cleanly without sequence assumptions."""
        super_default: Callable[[Any], Any] = super().get_insert_default
        return super_default(column)

    def pre_exec(self) -> None:
        """Run pre-execution setup cleanly for both REST v2.0 and Thrift transports."""
        super_pre_exec: Callable[[], None] = super().pre_exec
        super_pre_exec()

    def post_exec(self) -> None:
        """Preserve DML rowcount and delegate post-execution hooks."""
        if self.isinsert or self.isupdate or self.isdelete:
            self._rowcount = self.cursor.rowcount
        super_post_exec: Callable[[], None] = super().post_exec
        super_post_exec()

    def get_lastrowid(self) -> int:
        """Return cursor.lastrowid if present, otherwise 0 because Databricks omits lastrowid."""
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            return int(cursor_lastrowid)
        return 0


class DatabricksDialectMixin(DatabricksReflectionMixin):
    """Shared SQLAlchemy 2.1 reflection, pooling, and disconnect logic for Databricks SQL."""

    name = "databricks"
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False
    supports_statement_cache = True
    supports_alter = True
    supports_comments = True
    inline_comments = True
    supports_sequences = False
    supports_identity_columns = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_multivalues_insert = True
    postfetch_lastrowid = False
    insert_returning = False
    update_returning = False
    delete_returning = False
    implicit_returning = False
    supports_unicode_statements = True
    supports_unicode_binds = True
    requires_name_normalize = False

    preparer: type["IdentifierPreparer"] = DatabricksIdentifierPreparer
    statement_compiler: type["SQLCompiler"] = DatabricksCompiler
    ddl_compiler: type["DDLCompiler"] = DatabricksDDLCompiler
    type_compiler_cls: Any = DatabricksTypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = DatabricksExecutionContext

    _use_null_pool_when_unbrokered: ClassVar[bool] = True
    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_codes: ClassVar[frozenset[int]] = _DATABRICKS_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _DATABRICKS_NON_DISCONNECT_CODES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _DATABRICKS_NON_DISCONNECT_SQLSTATES
    _extra_disconnect_phrases: ClassVar[tuple[str, ...]] = _DATABRICKS_DISCONNECT_PHRASES
    _disconnect_regex: ClassVar[re.Pattern[str] | None] = _DATABRICKS_DISCONNECT_REGEX

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.JSON.JSONIndexType: DatabricksJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: DatabricksJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: DatabricksJSONStrIndexType,
        sqltypes.JSON.JSONPathType: DatabricksJSONPathType,
    }
    construct_arguments: "list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None" = [
        (
            Table,
            {
                "using": None,
                "partitioned_by": None,
                "cluster_by": None,
                "location": None,
                "comment": None,
                "tblproperties": None,
            },
        ),
    ]

    ischema_names: ClassVar[dict[str, Any]] = {
        "BOOLEAN": sqltypes.BOOLEAN,
        "TINYINT": TINYINT,
        "BYTE": TINYINT,
        "SMALLINT": sqltypes.SMALLINT,
        "SHORT": sqltypes.SMALLINT,
        "INT": sqltypes.INTEGER,
        "INTEGER": sqltypes.INTEGER,
        "BIGINT": sqltypes.BIGINT,
        "LONG": sqltypes.BIGINT,
        "FLOAT": sqltypes.FLOAT,
        "REAL": sqltypes.REAL,
        "DOUBLE": sqltypes.DOUBLE,
        "DECIMAL": sqltypes.DECIMAL,
        "NUMERIC": sqltypes.DECIMAL,
        "STRING": sqltypes.String,
        "VARCHAR": sqltypes.VARCHAR,
        "CHAR": sqltypes.CHAR,
        "BINARY": sqltypes.LargeBinary,
        "DATE": sqltypes.DATE,
        "TIMESTAMP": sqltypes.TIMESTAMP,
        "TIMESTAMP_NTZ": TIMESTAMP_NTZ,
        "VARIANT": VARIANT,
        "VOID": sqltypes.NullType,
    }

    _json_serializer: Any
    _json_deserializer: Any

    def __init__(
        self,
        arraysize: int = 1000,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Databricks dialect while preserving arraysize and JSON hooks."""
        super().__init__(**kwargs)
        self.arraysize = arraysize
        dialect_self = cast("Any", self)
        type_compiler_cls = self.type_compiler_cls
        if not isinstance(getattr(dialect_self, "type_compiler_instance", None), type_compiler_cls):
            compiler_instance = type_compiler_cls(dialect_self)
            dialect_self.type_compiler_instance = compiler_instance
            dialect_self.type_compiler = compiler_instance
        if json_serializer is not None:
            self._json_serializer = json_serializer
        if json_deserializer is not None:
            self._json_deserializer = json_deserializer

    def create_connect_args(self, url: "URL") -> tuple[list[Any], dict[str, Any]]:
        """Pass the rendered URL and default stateless REST connections to autocommit=True."""
        args, kwargs = cast("Any", super()).create_connect_args(url)
        if "autocommit" not in url.query and "autocommit" not in kwargs and _databricks_url_uses_rest(url):
            kwargs["autocommit"] = True
        return args, kwargs

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True if the exception represents a Databricks REST/Thrift disconnect, never raising."""
        vendor_code = self._extract_error_code_for_disconnect(e)
        if vendor_code is not None and vendor_code in self._non_disconnect_codes:
            return False
        for candidate in (e, getattr(e, "orig", None), e.__cause__):
            if candidate is not None and type(candidate).__name__ == "ConnectionFailure":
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

    def do_ping(self, dbapi_connection: Any) -> Literal[True]:
        """Verify Databricks SQL connection liveness with SELECT 1."""
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT 1")
        finally:
            cursor.close()
        return True

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Delegate rollback cleanly to the DBAPI connection."""
        rollback_fn = getattr(dbapi_connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_databricks_error_code(e)


class SyncDatabricksDialect(DatabricksDialectMixin, _SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Databricks SQL (+vtb / +vertebra)."""

    name = "databricks"
    driver = "vtb"
    supports_statement_cache = True


class AsyncDatabricksDialect(DatabricksDialectMixin, _AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Databricks SQL (+vtb_async / +vertebra_async)."""

    name = "databricks"
    driver = "vtb_async"
    is_async = True
    supports_statement_cache = True


def _first_query_value(query: Mapping[str, Any], key: str) -> str:
    raw = query.get(key)
    if isinstance(raw, (tuple, list)):
        raw = raw[0] if raw else ""
    return str(raw).strip() if raw is not None else ""


def _databricks_url_uses_rest(url: "URL") -> bool:
    query = url.query
    protocol = _first_query_value(query, "protocol").lower()
    if protocol == "rest":
        return True
    if protocol == "thrift":
        return False
    raw_path = _first_query_value(query, "http_path")
    raw_warehouse_id = _first_query_value(query, "warehouse_id")
    if raw_path:
        segments = [seg for seg in raw_path.split("/") if seg]
        if (
            len(segments) == 4
            and segments[0] == "sql"
            and segments[1] == "1.0"
            and segments[2] in {"endpoints", "warehouses"}
        ):
            return True
        if len(segments) == 5 and segments[0] == "sql" and segments[1] == "protocolv1" and segments[2] == "o":
            return bool(raw_warehouse_id)
        return False
    return True


def _extract_databricks_error_code(exc_obj: BaseException) -> int | None:
    for candidate in (exc_obj, getattr(exc_obj, "orig", None), exc_obj.__cause__):
        if candidate is None:
            continue
        for attr in ("http_status", "vendor_code", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str) and raw.strip().isdigit():
                return int(raw.strip())
    return None


if DatabricksDialectMixin.construct_arguments is not None:
    cast("Any", DialectKWArgs)._kw_registry.setdefault(
        "databricks",
        dict(DatabricksDialectMixin.construct_arguments),
    )
