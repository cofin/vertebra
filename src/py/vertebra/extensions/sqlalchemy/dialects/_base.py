"""Shared mixins and execution contexts for SQLAlchemy 2.1 Vertebra dialects."""

import logging
import re
from collections.abc import Callable, Mapping, Sequence
from typing import Any, ClassVar, Final, cast

from sqlalchemy import exc
from sqlalchemy.engine.default import DefaultExecutionContext
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.engine.url import URL
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool, Pool, QueuePool
from sqlalchemy.schema import Column
from sqlalchemy.sql import compiler, elements, sqltypes
from sqlalchemy.sql.base import DialectKWArgs
from sqlalchemy.sql.elements import BindParameter

from vertebra.db.dbapi import SyncDBAPIModule
from vertebra.db.registry import DatabaseRegistry
from vertebra.extensions.sqlalchemy.async_adapter import AsyncSQLAlchemyDBAPI
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError

__all__ = (
    "_DISCONNECT_SQLSTATES",
    "_GCP_DISCONNECT_PHRASES",
    "AsyncExecutionContext",
    "SyncExecutionContext",
    "_ArraysizeExecutionContext",
    "_AsyncDialectMixin",
    "_BacktickIdentifierPreparer",
    "_BaseReflectionMixin",
    "_CommonDialectMixin",
    "_DeclarativeTypeCompiler",
    "_GoogleSQLArray",
    "_GoogleSQLBinary",
    "_GoogleSQLCompiler",
    "_GoogleSQLDate",
    "_GoogleSQLJSONIndexType",
    "_GoogleSQLJSONIntIndexType",
    "_GoogleSQLJSONPathType",
    "_GoogleSQLJSONStrIndexType",
    "_GoogleSQLString",
    "_NamedBindSQLCompiler",
    "_SyncDialectMixin",
    "_extract_vendor_code",
    "_inspect_driver_server_version",
    "_parse_version_tuple",
    "_register_dialect_kw_args",
    "_resolve_broker_pool_class",
    "build_googlesql_json_path",
    "format_googlesql_json_path",
    "quote_googlesql_string_literal",
    "split_top_level_commas",
)

_logger = logging.getLogger(__name__)
_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_UNESCAPE_BACKSLASH_BACKTICK_RE: Final[re.Pattern[str]] = re.compile(r"\\([\\`])")
_VALID_NAMED_BIND_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ILLEGAL_NAMED_BIND_CHARS_RE: Final[re.Pattern[str]] = re.compile(r"[^A-Za-z0-9_]")
_SIMPLE_JSON_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DOTTED_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"^\s*(\d+(?:\.\d+)*)")


class SyncExecutionContext(DefaultExecutionContext):
    """Execution context for Vertebra synchronous dialects."""


class AsyncExecutionContext(DefaultExecutionContext):
    """Execution context for Vertebra asynchronous dialects."""


class _CommonDialectMixin:
    """Shared connection, pool-class, terminate, and declarative disconnect checks."""

    supports_statement_cache: bool = True
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = frozenset()
    _disconnect_sqlstates: ClassVar[frozenset[str]] = frozenset()
    _disconnect_codes: ClassVar[frozenset[int]] = frozenset()
    _non_disconnect_codes: ClassVar[frozenset[int]] = frozenset()
    _disconnect_exception_names: ClassVar[frozenset[str]] = frozenset()
    _extra_disconnect_phrases: ClassVar[tuple[str, ...]] = ()
    _non_disconnect_phrases: ClassVar[tuple[str, ...]] = ()
    _disconnect_regex: ClassVar[re.Pattern[str] | None] = None
    _check_connection_closed: ClassVar[bool] = False
    _check_grpc_unavailable: ClassVar[bool] = False
    _use_null_pool_when_unbrokered: ClassVar[bool] = False
    _guard_parent_dbapi: ClassVar[bool] = False
    _dbapi_mixin: ClassVar[type | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        mixin = cls._dbapi_mixin
        if mixin is not None and "import_dbapi" not in cls.__dict__:
            type.__setattr__(cls, "import_dbapi", mixin.__dict__["import_dbapi"])

    def create_connect_args(self, url: URL) -> tuple[list[Any], dict[str, Any]]:
        """Pass the rendered URL explicitly so non-SQLite connections do not fall back to SQLite."""
        clean_url = url.difference_update_query(["shm_broker"]) if "shm_broker" in url.query else url
        return [], {"url": clean_url.render_as_string(hide_password=False)}

    def do_ping(self, dbapi_connection: Any) -> bool:
        """Verify connection liveness using the dialect-specific SELECT 1 probe."""
        select_one: str = getattr(self, "_dialect_specific_select_one", "SELECT 1")
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(select_one)
        finally:
            cursor.close()
        return True

    def do_rollback(self, dbapi_connection: Any) -> None:
        """Roll back the active DBAPI transaction cleanly."""
        rollback_fn = getattr(dbapi_connection, "rollback", None)
        if callable(rollback_fn):
            rollback_fn()

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        """Return the current DBAPI connection autocommit setting."""
        return bool(getattr(dbapi_conn, "autocommit", False))

    def do_terminate(self, dbapi_connection: Any) -> None:
        """Terminate the DBAPI connection."""
        terminate_fn = getattr(dbapi_connection, "terminate", None)
        if callable(terminate_fn):
            terminate_fn()
            return
        dbapi_connection.close()

    def is_disconnect(self, e: Exception, connection: Any = None, cursor: Any = None) -> bool:
        """Return True if the exception represents a database disconnect, never raising."""
        try:
            candidates = _exception_candidates(e)
            raw_vendor_code = _extract_vendor_code_from_candidates(candidates)
            vendor_code = (
                raw_vendor_code
                if type(self)._extract_error_code_for_disconnect
                is _CommonDialectMixin._extract_error_code_for_disconnect
                else self._extract_error_code_for_disconnect(e)
            )
            if vendor_code is not None:
                if vendor_code in self._non_disconnect_codes:
                    return False
                if vendor_code in self._disconnect_codes:
                    return True
            sqlstate = _extract_sqlstate_from_candidates(candidates)
            if sqlstate is not None and sqlstate in self._non_disconnect_sqlstates:
                return False
            if sqlstate is not None and sqlstate in self._disconnect_sqlstates:
                return True
            if sqlstate in _NON_DISCONNECT_SQLSTATES or type(e).__name__ == "SerializationFailure":
                return False
            if sqlstate is not None and sqlstate.startswith("08"):
                return True
            if self._disconnect_exception_names:
                for candidate in candidates:
                    if type(candidate).__name__ in self._disconnect_exception_names:
                        return True
            if self._check_connection_closed and _is_connection_closed(connection):
                return True
            if self._check_grpc_unavailable and _is_grpc_unavailable(e, raw_vendor_code=raw_vendor_code):
                return True
            lowered_messages: list[str] | None = None
            if self._non_disconnect_phrases or self._extra_disconnect_phrases or self._disconnect_regex is not None:
                lowered_messages = []
                for candidate in candidates:
                    msg = str(candidate).lower()
                    lowered_messages.append(msg)
                    if any(phrase in msg for phrase in self._non_disconnect_phrases):
                        return False
                    if any(phrase in msg for phrase in self._extra_disconnect_phrases):
                        return True
                    if self._disconnect_regex is not None and self._disconnect_regex.search(msg):
                        return True
            if sqlstate is not None and sqlstate in _DISCONNECT_SQLSTATES:
                return True
            if raw_vendor_code in _DISCONNECT_VENDOR_CODES:
                return True
            if lowered_messages is None:
                for candidate in candidates:
                    msg = str(candidate).lower()
                    if any(phrase in msg for phrase in _DISCONNECT_PHRASES):
                        return True
            else:
                for msg in lowered_messages:
                    if any(phrase in msg for phrase in _DISCONNECT_PHRASES):
                        return True
            raw_parent = getattr(super(), "is_disconnect", None)
            if not (self._guard_parent_dbapi and getattr(self, "dbapi", None) is None) and callable(raw_parent):
                if raw_parent(e, connection, cursor):
                    return True
                orig = getattr(e, "orig", None)
                if orig is not None and orig is not e.__cause__ and isinstance(orig, Exception):
                    return bool(raw_parent(orig, connection, cursor))
        except Exception:
            _logger.debug("SQLAlchemy dialect is_disconnect check raised exception", exc_info=True)
            return False
        else:
            return False

    def _extract_error_code_for_disconnect(self, e: Exception) -> int | None:
        return _extract_vendor_code(e)


class _SyncDialectMixin(_CommonDialectMixin):
    """Shared synchronous dialect functionality for Vertebra drivers."""

    is_async: bool = False

    @classmethod
    def import_dbapi(cls) -> Any:
        """Return the PEP 249 DBAPI module for SQLAlchemy 2.1."""
        paramstyle = getattr(cls, "default_paramstyle", None) or getattr(cls, "paramstyle", None) or "qmark"
        dialect = getattr(cls, "name", None)
        return SyncDBAPIModule(paramstyle=paramstyle, dialect=dialect)

    @classmethod
    def get_pool_class(cls, url: URL) -> type[Pool]:
        """Return bound SyncBrokerPool, NullPool, or QueuePool based on broker configuration."""
        return _resolve_broker_pool_class(url, is_async=False, default_null_pool=cls._use_null_pool_when_unbrokered)

    def get_driver_connection(self, connection: Any) -> Any:
        """Return the underlying synchronous DBAPI connection."""
        return connection


_SyncDialectMixin._dbapi_mixin = _SyncDialectMixin


class _AsyncDialectMixin(_CommonDialectMixin):
    """Shared asynchronous dialect functionality for Vertebra drivers."""

    is_async: bool = True
    has_terminate: bool = True

    @classmethod
    def import_dbapi(cls) -> Any:
        """Return the asynchronous DBAPI module for SQLAlchemy 2.1."""
        paramstyle = getattr(cls, "default_paramstyle", None) or getattr(cls, "paramstyle", None) or "qmark"
        dialect = getattr(cls, "name", None)
        return AsyncSQLAlchemyDBAPI(paramstyle=paramstyle, dialect=dialect)

    @classmethod
    def get_pool_class(cls, url: URL) -> type[Pool]:
        """Return bound AsyncBrokerPool, NullPool, or AsyncAdaptedQueuePool based on broker configuration."""
        return _resolve_broker_pool_class(url, is_async=True, default_null_pool=cls._use_null_pool_when_unbrokered)

    def get_driver_connection(self, connection: Any) -> Any:
        """Unwrap the async adapter connection to return the underlying AsyncDBAPIConnection."""
        return getattr(connection, "_connection", connection)


_AsyncDialectMixin._dbapi_mixin = _AsyncDialectMixin

_GRPC_UNAVAILABLE_CODE: int = 14
_NON_DISCONNECT_SQLSTATES: frozenset[str] = frozenset({"40001", "40P01"})
_DISCONNECT_SQLSTATES: frozenset[str] = frozenset({"57P01", "57P02", "57P03"})
_DISCONNECT_VENDOR_CODES: frozenset[int] = frozenset(
    {
        1012,
        1927,
        2006,
        2013,
        2014,
        2045,
        2055,
        3113,
        3114,
        3135,
        4031,
        10054,
        12537,
    }
)
_DISCONNECT_PHRASES: tuple[str, ...] = (
    "connection closed",
    "connection reset",
    "broken pipe",
    "server closed the connection",
    "terminating connection",
    "connection refused",
    "connection lost",
    "driver closed",
    "closed connection",
    "disconnect",
    "socket closed",
)
_GCP_DISCONNECT_PHRASES: tuple[str, ...] = (
    "unavailable",
    "channel closed",
    "closed channel",
    "channel is closed",
    "transport is closing",
    "goaway",
    "reset by peer",
)


def _exception_candidates(exc_obj: BaseException) -> tuple[BaseException, ...]:
    orig = getattr(exc_obj, "orig", None)
    cause = exc_obj.__cause__
    if orig is None or orig is exc_obj:
        if cause is None or cause is exc_obj:
            return (exc_obj,)
        return (exc_obj, cause)
    if cause is None or cause is exc_obj or cause is orig:
        return (exc_obj, orig)
    return (exc_obj, orig, cause)


def _is_grpc_unavailable(exc_obj: BaseException, *, raw_vendor_code: int | None = None) -> bool:
    for candidate in (exc_obj, exc_obj.__cause__):
        if candidate is None:
            continue
        code = getattr(candidate, "code", None)
        if getattr(code, "name", None) == "UNAVAILABLE":
            return True
    code_val = raw_vendor_code if raw_vendor_code is not None else _extract_vendor_code(exc_obj)
    return code_val == _GRPC_UNAVAILABLE_CODE


def _is_connection_closed(connection: Any) -> bool:
    return bool(
        getattr(connection, "closed", False) or getattr(getattr(connection, "_connection", None), "closed", False)
    )


def _extract_sqlstate_from_candidates(candidates: tuple[BaseException, ...]) -> str | None:
    for candidate in candidates:
        raw = getattr(candidate, "sqlstate", None)
        if raw is not None:
            normalized = str(raw).strip().upper()
            if normalized:
                return normalized
    return None


def _extract_vendor_code_from_candidates(candidates: tuple[BaseException, ...]) -> int | None:
    for candidate in candidates:
        for attr in ("http_status", "vendor_code", "sqlcode", "errno", "code"):
            raw = getattr(candidate, attr, None)
            if isinstance(raw, int) and not isinstance(raw, bool):
                return raw
            if isinstance(raw, str):
                stripped = raw.strip()
                digits = stripped[1:] if stripped[:1] in {"+", "-"} else stripped
                if digits.isascii() and digits.isdigit():
                    return int(stripped)
    return None


def _extract_vendor_code(exc_obj: BaseException) -> int | None:
    return _extract_vendor_code_from_candidates(_exception_candidates(exc_obj))


def _parse_version_tuple(raw: Any, pattern: re.Pattern[str] | None = None) -> tuple[int, ...] | None:
    """Parse a tuple, list, bytes, or version string into a tuple of integer components."""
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
    stripped = text_val.strip()
    if not stripped:
        return None
    if pattern is not None:
        match = pattern.search(stripped)
        if match is None:
            return None
        return tuple(int(group) for group in match.groups() if group is not None)
    match = _DOTTED_VERSION_RE.match(stripped)
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _inspect_driver_server_version(
    connection: Any,
    parser: Callable[[Any], tuple[int, ...] | None] = _parse_version_tuple,
    *,
    dialect: Any = None,
) -> tuple[int, ...] | None:
    """Inspect wrapped DBAPI/driver objects on ``connection`` for a pre-populated server_version_info."""
    raw_conn = getattr(connection, "connection", None)
    if raw_conn is None:
        return None
    dbapi_conn = getattr(raw_conn, "dbapi_connection", None)
    get_driver_fn = getattr(dialect, "get_driver_connection", None) if dialect is not None else None
    driver_conn = get_driver_fn(dbapi_conn) if dbapi_conn is not None and callable(get_driver_fn) else dbapi_conn
    raw_driver = getattr(raw_conn, "driver", None)
    candidates = (
        raw_conn,
        dbapi_conn,
        driver_conn,
        getattr(raw_conn, "driver_connection", None),
        getattr(raw_conn, "_connection", None),
        raw_driver,
        getattr(driver_conn, "driver", None),
        getattr(driver_conn, "_driver", None),
        getattr(driver_conn, "client", None),
        getattr(driver_conn, "_client", None),
        getattr(raw_driver, "client", None),
        getattr(raw_driver, "_client", None),
    )
    seen: set[int] = set()
    for candidate in candidates:
        if candidate is None or id(candidate) in seen:
            continue
        seen.add(id(candidate))
        parsed = parser(getattr(candidate, "server_version_info", None))
        if parsed is not None:
            return parsed
    return None


def _register_dialect_kw_args(dialect_name: str, construct_arguments: Any) -> None:
    """Register dialect-specific construct arguments in SQLAlchemy's DialectKWArgs registry."""
    if construct_arguments is not None:
        cast("Any", DialectKWArgs)._kw_registry.setdefault(dialect_name, dict(construct_arguments))


class _ArraysizeExecutionContext(DefaultExecutionContext):
    """Execution context applying configured dialect arraysize and clean insert defaults."""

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


class _BacktickIdentifierPreparer(compiler.IdentifierPreparer):
    """Base backtick-quoting identifier preparer with control-char rejection and dotted namespaces."""

    _escape_with_backslash: ClassVar[bool] = True
    _dialect_label: ClassVar[str] = "SQL"

    def __init__(self, dialect: Dialect) -> None:
        """Initialize the preparer with backtick delimiters."""
        super().__init__(
            dialect,
            initial_quote="`",
            final_quote="`",
            escape_quote="\\" if self._escape_with_backslash else "`",
        )

    def _escape_identifier(self, value: str) -> str:
        """Escape embedded backticks and reject control characters."""
        if _CONTROL_CHARACTERS_RE.search(value):
            msg = "Identifier cannot contain control characters"
            raise exc.CompileError(msg)
        escaped = (
            value.replace("\\", "\\\\").replace("`", "\\`") if self._escape_with_backslash else value.replace("`", "``")
        )
        if self._double_percents:
            escaped = escaped.replace("%", "%%")
        return escaped

    def _unescape_identifier(self, value: str) -> str:
        """Reverse identifier escaping."""
        if self._escape_with_backslash:
            return _UNESCAPE_BACKSLASH_BACKTICK_RE.sub(r"\1", value)
        return value.replace("``", "`")

    def _quote_dotted_schema(self, schema: str) -> str:
        if getattr(schema, "quote", None) is False:
            return schema
        if "." in schema and getattr(schema, "quote", None) is not True:
            parts = schema.split(".")
            if any(not part for part in parts) or len(parts) > 2:
                msg = f"Invalid {self._dialect_label} schema identifier: {schema!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(schema)

    def _format_dotted_table(
        self,
        table: Any,
        use_schema: bool = True,
        name: str | None = None,
    ) -> str:
        raw_name = str(table.name) if name is None else name
        effective_schema = self.schema_for_object(table) if use_schema and not self.omit_schema else None
        if effective_schema:
            schema_sql = self.quote_schema(effective_schema)
            schema_parts = effective_schema.split(".") if "." in effective_schema else [effective_schema]
            if "." in raw_name and getattr(raw_name, "quote", None) is not True:
                table_parts = raw_name.split(".")
                if any(not part for part in table_parts) or len(schema_parts) + len(table_parts) > 3:
                    msg = f"Invalid {self._dialect_label} table identifier: {effective_schema}.{raw_name}"
                    raise exc.CompileError(msg)
                table_sql = ".".join(self.quote(part) for part in table_parts)
            else:
                table_sql = self.quote(raw_name)
            return f"{schema_sql}.{table_sql}"
        if "." in raw_name and getattr(raw_name, "quote", None) is not True:
            parts = raw_name.split(".")
            if any(not part for part in parts) or len(parts) > 3:
                msg = f"Invalid {self._dialect_label} table identifier: {raw_name!r}"
                raise exc.CompileError(msg)
            return ".".join(self.quote(part) for part in parts)
        return self.quote(raw_name)


def _make_static_type_visitor(sql_name: str) -> Callable[..., str]:
    def _visit(self: Any, type_: Any, **kw: Any) -> str:
        _ = (self, type_, kw)
        return sql_name

    return _visit


def _make_length_type_visitor(sql_name: str, fallback: str) -> Callable[..., str]:
    def _visit(self: Any, type_: Any, **kw: Any) -> str:
        _ = (self, kw)
        length = getattr(type_, "length", None)
        if length is not None:
            return f"{sql_name}({length})"
        return fallback

    return _visit


class _DeclarativeTypeCompiler(compiler.GenericTypeCompiler):
    """GenericTypeCompiler generating static, length-parameterized, and aliased visit_* methods declaratively."""

    _STATIC_TYPES: ClassVar[Mapping[str, str]] = {}
    _LENGTH_TYPES: ClassVar[Mapping[str, tuple[str, str]]] = {}
    _TYPE_ALIASES: ClassVar[Mapping[str, str]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for visit_name, sql_name in cls.__dict__.get("_STATIC_TYPES", {}).items():
            method_name = f"visit_{visit_name}"
            if method_name not in cls.__dict__:
                setattr(cls, method_name, _make_static_type_visitor(sql_name))
        for visit_name, (sql_name, fallback) in cls.__dict__.get("_LENGTH_TYPES", {}).items():
            method_name = f"visit_{visit_name}"
            if method_name not in cls.__dict__:
                setattr(cls, method_name, _make_length_type_visitor(sql_name, fallback))
        for alias_name, target_name in cls.__dict__.get("_TYPE_ALIASES", {}).items():
            method_name = f"visit_{alias_name}"
            target_method = getattr(cls, f"visit_{target_name}", None)
            if method_name not in cls.__dict__ and target_method is not None:
                setattr(cls, method_name, target_method)


class _NamedBindSQLCompiler(compiler.SQLCompiler):
    """Shared SQLCompiler for dialects enforcing named bind templates and OFFSET-only LIMIT clauses."""

    _bind_template: ClassVar[str] = "@%(name)s"
    _offset_only_limit: ClassVar[str] = "9223372036854775807"

    def __init__(self, dialect: Dialect, statement: Any, *args: Any, **kwargs: Any) -> None:
        """Initialize the compiler and enforce the dialect's named bind template."""
        if isinstance(statement, Column):
            existing = kwargs.get("compile_kwargs")
            merged = dict(existing) if existing else {}
            merged.setdefault("include_table", False)
            kwargs["compile_kwargs"] = merged
        super().__init__(dialect, statement, *args, **kwargs)
        self.compilation_bindtemplate = self._bind_template
        self.bindtemplate = self._bind_template

    def process(self, obj: Any, **kwargs: Any) -> str:
        """Ensure the named bind template stays active during recursive compilation."""
        self.compilation_bindtemplate = self._bind_template
        self.bindtemplate = self._bind_template
        return super().process(obj, **kwargs)

    def bindparam_string(
        self,
        name: str,
        post_compile: bool = False,
        expanding: bool = False,
        escaped_from: str | None = None,
        bindparam_type: Any = None,
        accumulate_bind_names: Any = None,
        visited_bindparam: Any = None,
        **kw: Any,
    ) -> str:
        """Normalize bind parameter names to valid [A-Za-z_][A-Za-z0-9_]* identifiers."""
        if not _VALID_NAMED_BIND_RE.match(name):
            normalized = _ILLEGAL_NAMED_BIND_CHARS_RE.sub("_", name)
            if not normalized or normalized[0].isdigit():
                normalized = f"_{normalized}"
            escaped_from = escaped_from or name
            name = normalized
        return super().bindparam_string(
            name,
            post_compile=post_compile,
            expanding=expanding,
            escaped_from=escaped_from,
            bindparam_type=bindparam_type,
            accumulate_bind_names=accumulate_bind_names,
            visited_bindparam=visited_bindparam,
            **kw,
        )

    def visit_insert(
        self,
        insert_stmt: Any,
        visited_bindparam: Any = None,
        visiting_cte: Any = None,
        **kw: Any,
    ) -> str:
        """Compile INSERT without AUTOINCREMENT or lastrowid inline assumptions."""
        self.inline = False
        super_visit: Callable[..., Any] = super().visit_insert
        return str(super_visit(insert_stmt, visited_bindparam=visited_bindparam, visiting_cte=visiting_cte, **kw))

    def limit_clause(self, select: Any, **kw: Any) -> str:
        """Compile LIMIT and OFFSET clauses, supplying a default LIMIT when only OFFSET is present."""
        text = ""
        if select._limit_clause is not None:
            text += "\n LIMIT " + self.process(select._limit_clause, **kw)
        if select._offset_clause is not None:
            if select._limit_clause is None:
                text += f"\n LIMIT {self._offset_only_limit}"
            text += " OFFSET " + self.process(select._offset_clause, **kw)
        return text

    def visit_now_func(self, fn: Any, **kw: Any) -> str:
        """Compile func.now() as CURRENT_TIMESTAMP()."""
        _ = (fn, kw)
        return "CURRENT_TIMESTAMP()"

    def _process_parameters_for_postcompile(
        self,
        parameters: Any,
        _populate_self: bool = False,
    ) -> Any:
        """Ensure postcompile IN-list expansion retains the dialect bind template."""
        self.compilation_bindtemplate = self._bind_template
        self.bindtemplate = self._bind_template
        return super()._process_parameters_for_postcompile(parameters, _populate_self=_populate_self)


class _GoogleSQLCompiler(_NamedBindSQLCompiler):
    """Shared SQLCompiler for GoogleSQL dialects (Cloud Spanner and BigQuery)."""

    compound_keywords = {
        key: f"{val} DISTINCT" if val in {"UNION", "EXCEPT", "INTERSECT"} else val
        for key, val in compiler.SQLCompiler.compound_keywords.items()
    }

    def visit_update(self, update_stmt: Any, visiting_cte: Any = None, **kw: Any) -> str:
        """Compile UPDATE, adding WHERE true when no WHERE predicate is present."""
        super_visit: Callable[..., Any] = super().visit_update
        return str(super_visit(self._ensure_where_clause(update_stmt), visiting_cte=visiting_cte, **kw))

    def visit_delete(self, delete_stmt: Any, visiting_cte: Any = None, **kw: Any) -> str:
        """Compile DELETE, adding WHERE true when no WHERE predicate is present."""
        super_visit: Callable[..., Any] = super().visit_delete
        return str(super_visit(self._ensure_where_clause(delete_stmt), visiting_cte=visiting_cte, **kw))

    def visit_json_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile GoogleSQL JSON key/index subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        """Compile GoogleSQL JSON nested path subscripting."""
        _ = operator
        return self._compile_json_subscript(binary, _cast_applied=_cast_applied, **kw)

    def visit_getitem_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile GoogleSQL ARRAY 0-based subscripting as array_expr[OFFSET(idx)]."""
        _ = operator
        return f"{self.process(binary.left, **kw)}[OFFSET({self.process(binary.right, **kw)})]"

    def visit_in_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile IN UNNEST(...) for ARRAY expressions or standard IN for scalar lists."""
        unnest = self._compile_unnest_in(binary, "IN", **kw)
        if unnest is not None:
            return unnest
        _ = operator
        return self._generate_generic_binary(binary, " IN ", **kw)

    def visit_not_in_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile NOT IN UNNEST(...) for ARRAY expressions or standard NOT IN for scalar lists."""
        unnest = self._compile_unnest_in(binary, "NOT IN", **kw)
        if unnest is not None:
            return unnest
        super_visit: Callable[..., Any] = super().visit_not_in_op_binary
        return str(super_visit(binary, operator, **kw))

    def visit_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile regex matching via REGEXP_CONTAINS."""
        _ = operator
        return f"REGEXP_CONTAINS({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def visit_not_regexp_match_op_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile negated regex matching via NOT REGEXP_CONTAINS."""
        return f"NOT {self.visit_regexp_match_op_binary(binary, operator, **kw)}"

    def visit_mod_binary(
        self,
        binary: elements.BinaryExpression[Any],
        operator: Any,
        **kw: Any,
    ) -> str:
        """Compile modulo via MOD(left, right)."""
        _ = operator
        return f"MOD({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"

    def visit_try_cast(self, cast_expr: elements.Cast[Any], **kwargs: Any) -> str:
        """Compile try_cast() as SAFE_CAST(expr AS type)."""
        return (
            f"SAFE_CAST({self.process(cast_expr.clause, **kwargs)} AS {self.process(cast_expr.typeclause, **kwargs)})"
        )

    def _compile_unnest_in(
        self,
        binary: elements.BinaryExpression[Any],
        keyword: str,
        **kw: Any,
    ) -> str | None:
        right = binary.right
        if not (getattr(right.type, "_is_array", False) or isinstance(right.type, sqltypes.ARRAY)):
            return None
        if isinstance(right, BindParameter) and right.expanding:
            right = right._clone(maintain_key=True)
            right.expanding = False
        return f"{self.process(binary.left, **kw)} {keyword} UNNEST({self.process(right, **kw)})"

    def _ensure_where_clause(self, statement: Any) -> Any:
        where_criteria = getattr(statement, "_where_criteria", None)
        where_clause = getattr(statement, "whereclause", None)
        if not where_criteria and where_clause is None:
            return statement.where(elements.literal_column("true"))
        return statement

    def _compile_json_subscript(
        self,
        binary: elements.BinaryExpression[Any],
        *,
        _cast_applied: bool = False,
        **kw: Any,
    ) -> str:
        is_json_result = binary.type._type_affinity is sqltypes.JSON
        if (
            not _cast_applied
            and not is_json_result
            and binary.type._type_affinity not in (sqltypes.String, sqltypes.Unicode)
        ):
            target_type = self.dialect.type_compiler_instance.process(binary.type, **kw)
            inner_sql = self._compile_json_subscript(binary, _cast_applied=True, **kw)
            return f"CAST({inner_sql} AS {target_type})"

        left_sql = self.process(binary.left, **kw)
        right = binary.right
        if isinstance(right, BindParameter):
            path_sql = self.process(right, **{**kw, "literal_execute": True})
        else:
            path_sql = self.process(right, **kw)
        fn_name = "JSON_QUERY" if is_json_result else "JSON_VALUE"
        return f"{fn_name}({left_sql}, {path_sql})"


def quote_googlesql_string_literal(value: str) -> str:
    """Format a Python string as a GoogleSQL single-quoted string literal."""
    escaped = (
        value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    )
    return f"'{escaped}'"


def _format_googlesql_json_segment(segment: Any) -> str:
    if isinstance(segment, int) and not isinstance(segment, bool):
        return f"[{segment}]"
    key = str(segment)
    if _SIMPLE_JSON_KEY_RE.match(key):
        return f".{key}"
    escaped_key = key.replace("\\", "\\\\").replace('"', '\\"')
    return f'."{escaped_key}"'


def build_googlesql_json_path(path_value: Any) -> str:
    """Build an unquoted GoogleSQL JSONPath string from a key, index, or path sequence."""
    if isinstance(path_value, (list, tuple)):
        suffix = "".join(_format_googlesql_json_segment(part) for part in path_value)
    else:
        suffix = _format_googlesql_json_segment(path_value)
    return f"${suffix}"


def format_googlesql_json_path(value: Any) -> str:
    """Format a scalar key, integer index, or sequence path as a GoogleSQL JSONPath literal."""
    return quote_googlesql_string_literal(build_googlesql_json_path(value))


class _GoogleSQLString(sqltypes.String):
    """GoogleSQL String type rendering escaped single-quoted string literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor quoting strings for GoogleSQL."""
        _ = dialect
        return quote_googlesql_string_literal


class _GoogleSQLBinary(sqltypes._Binary):
    """GoogleSQL Binary type rendering bytes literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor emitting Python bytes repr literals."""
        _ = dialect
        return self._process_bytes_literal

    @staticmethod
    def _process_bytes_literal(value: bytes | bytearray | memoryview) -> str:
        return repr(bytes(value))


class _GoogleSQLDate(sqltypes.Date):
    """GoogleSQL Date type rendering DATE '...' literals."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor rendering DATE literals."""
        _ = dialect
        return lambda value: f"DATE {quote_googlesql_string_literal(str(value))}"


class _GoogleSQLArray(sqltypes.ARRAY[Any]):
    """GoogleSQL ARRAY type rendering bracketed array literals with NULL support."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor rendering GoogleSQL ARRAY literals."""
        item_processor = self.item_type._cached_literal_processor(dialect)
        if item_processor is None:
            msg = f"Cannot render literal values for ARRAY item type {self.item_type!r}"
            raise NotImplementedError(msg)

        def _process_array_literal(value: Sequence[Any]) -> str:
            return "[" + ", ".join("NULL" if item is None else item_processor(item) for item in value) + "]"

        return _process_array_literal


class _GoogleSQLJSONLiteralMixin:
    """Shared JSONPath literal processor mixin for GoogleSQL JSON index/path types."""

    def literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor formatting GoogleSQL JSONPath literals."""
        _ = dialect
        return format_googlesql_json_path


class _GoogleSQLJSONStringKeyMixin(_GoogleSQLJSONLiteralMixin):
    """Shared JSONPath literal and string-key literal processor mixin."""

    def string_literal_processor(self, dialect: Dialect) -> Any:
        """Return literal processor for raw JSON string keys."""
        _ = dialect
        return quote_googlesql_string_literal


class _GoogleSQLJSONIndexType(_GoogleSQLJSONStringKeyMixin, sqltypes.JSON.JSONIndexType):
    """GoogleSQL JSON index type rendering JSONPath expressions."""

    __visit_name__ = "json_index"


class _GoogleSQLJSONIntIndexType(_GoogleSQLJSONLiteralMixin, sqltypes.JSON.JSONIntIndexType):
    """GoogleSQL JSON integer index type rendering JSONPath array lookups."""

    __visit_name__ = "json_int_index"


class _GoogleSQLJSONStrIndexType(_GoogleSQLJSONStringKeyMixin, sqltypes.JSON.JSONStrIndexType):
    """GoogleSQL JSON string index type rendering JSONPath key lookups."""

    __visit_name__ = "json_str_index"


class _GoogleSQLJSONPathType(_GoogleSQLJSONLiteralMixin, sqltypes.JSON.JSONPathType):
    """GoogleSQL JSON path type converting path tuples into JSONPath strings."""

    __visit_name__ = "json_path"

    def bind_processor(self, dialect: Dialect) -> Any:
        """Return bind processor building unquoted GoogleSQL JSONPath strings."""
        _ = dialect
        return build_googlesql_json_path


class _BaseReflectionMixin:
    """Shared reflection helpers for missing-table errors and nullable flag parsing."""

    def _raise_missing_table(self, schema: str | None, table_name: str) -> Any:
        qualified = f"{schema}.{table_name}" if schema else table_name
        raise exc.NoSuchTableError(qualified)

    def _ensure_table_exists(self, connection: Any, table_name: str, schema: str | None = None) -> None:
        if not cast("Any", self).has_table(connection, table_name, schema=schema):
            self._raise_missing_table(schema, table_name)


def split_top_level_commas(expr: str) -> list[str]:
    """Split a complex SQL type expression on top-level commas outside (), <>, and backticks."""
    parts: list[str] = []
    buf: list[str] = []
    depth = 0
    in_quotes = False
    index = 0
    length = len(expr)
    while index < length:
        ch = expr[index]
        if ch == "`":
            buf.append(ch)
            if in_quotes and index + 1 < length and expr[index + 1] == "`":
                buf.append("`")
                index += 2
                continue
            in_quotes = not in_quotes
        elif not in_quotes and ch in {"(", "<"}:
            depth += 1
            buf.append(ch)
        elif not in_quotes and ch in {")", ">"}:
            depth = max(0, depth - 1)
            buf.append(ch)
        elif not in_quotes and ch == "," and depth == 0:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf.clear()
        else:
            buf.append(ch)
        index += 1
    trailing = "".join(buf).strip()
    if trailing:
        parts.append(trailing)
    return parts


def _resolve_broker_pool_class(
    url: URL,
    *,
    is_async: bool,
    default_null_pool: bool = False,
) -> type[Pool]:
    query: dict[str, Any] = dict(url.query) if url.query else {}
    if query.get("shm_broker") in {"true", "1", "yes"}:
        return NullPool
    if query.get("broker") in {"true", "1", "yes"} or query.get("broker_pool") in {"true", "1", "yes"}:
        broker = DatabaseRegistry.default_broker()
        if broker is None:
            msg = "No default broker is registered in DatabaseRegistry; register a broker before enabling ?broker=true"
            raise ImproperConfigurationError(msg)
        pool_cls: type[SyncBrokerPool] = AsyncBrokerPool if is_async else SyncBrokerPool
        return pool_cls.bind_class(
            broker=broker,
            url=url.render_as_string(hide_password=False),
        )
    if default_null_pool:
        return NullPool
    return AsyncAdaptedQueuePool if is_async else QueuePool
