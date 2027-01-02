"""Snowflake SQL execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

import re
from collections.abc import Callable, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.schema import Table
from sqlalchemy.types import TypeEngine

from vertebra.extensions.sqlalchemy.dialects.base import (
    ArraysizeExecutionContext,
    AsyncDialectMixin,
    BaseReflectionMixin,
    SyncDialectMixin,
    parse_version_tuple,
    register_dialect_kw_args,
)
from vertebra.extensions.sqlalchemy.dialects.snowflake.compiler import (
    SnowflakeCompiler,
    SnowflakeDDLCompiler,
    SnowflakeIdentifierPreparer,
    SnowflakeTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.snowflake.types import (
    ARRAY,
    NUMBER,
    OBJECT,
    TIMESTAMP_LTZ,
    TIMESTAMP_NTZ,
    TIMESTAMP_TZ,
    VARIANT,
    SnowflakeJSONIndexType,
    SnowflakeJSONIntIndexType,
    SnowflakeJSONPathType,
    SnowflakeJSONStrIndexType,
    parse_optional_int,
    resolve_snowflake_type,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import (
        ExecutionContext,
        ReflectedCheckConstraint,
        ReflectedColumn,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedTableComment,
        ReflectedUniqueConstraint,
    )
    from sqlalchemy.engine.url import URL
    from sqlalchemy.sql.compiler import DDLCompiler, IdentifierPreparer, SQLCompiler
    from sqlalchemy.sql.elements import ClauseElement
    from sqlalchemy.sql.schema import SchemaItem

__all__ = (
    "AsyncSnowflakeDialect",
    "SnowflakeDialectMixin",
    "SnowflakeExecutionContext",
    "SnowflakeReflectionMixin",
    "SyncSnowflakeDialect",
    "clean_snowflake_scope_part",
    "format_snowflake_info_schema_table",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_SNOWFLAKE_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")

_SNOWFLAKE_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({502, 503, 504, 390112, 390114})
_SNOWFLAKE_NON_DISCONNECT_CODES: Final[frozenset[int]] = frozenset({400, 401, 403, 404})
_SNOWFLAKE_NON_DISCONNECT_SQLSTATES: Final[frozenset[str]] = frozenset({"57014"})
_SNOWFLAKE_DISCONNECT_PHRASES: Final[tuple[str, ...]] = (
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
    "transport closed",
    "transport is closed",
    "snowflake client is closed",
    "session no longer exists",
    "session has expired",
    "authentication token has expired",
    "unexpected eof",
    "goaway",
    "reset by peer",
)
_SNOWFLAKE_DISCONNECT_REGEX: Final[re.Pattern[str]] = re.compile(
    r"\bhttp(?:\s+status)?\s*[:=]?\s*50[234]\b",
    re.IGNORECASE,
)


class SnowflakeExecutionContext(ArraysizeExecutionContext):
    """Execution context supporting Snowflake REST v2 execution."""

    def post_exec(self) -> None:
        """Preserve DML rowcount and delegate post-execution hooks."""
        if self.isinsert or self.isupdate or self.isdelete:
            self._rowcount = self.cursor.rowcount
        super_post_exec: Callable[[], None] = super().post_exec
        super_post_exec()

    def get_lastrowid(self) -> int:
        """Return cursor.lastrowid if present, otherwise 0 because Snowflake omits lastrowid."""
        cursor_lastrowid = getattr(self.cursor, "lastrowid", None)
        if cursor_lastrowid is not None:
            return int(cursor_lastrowid)
        return 0


class SnowflakeReflectionMixin(BaseReflectionMixin):
    """Snowflake INFORMATION_SCHEMA and SHOW reflection methods shared by sync and async dialects."""

    ischema_names: ClassVar[dict[str, Any]]
    default_schema_name: str | None

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Reflect schema names from Snowflake INFORMATION_SCHEMA.SCHEMATA."""
        raw_db = kw.get("database")
        database = clean_snowflake_scope_part(str(raw_db)) if raw_db else None
        schemata_table = format_snowflake_info_schema_table(database, "SCHEMATA")
        stmt = text(
            f"SELECT schema_name FROM {schemata_table} WHERE schema_name != 'INFORMATION_SCHEMA' ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in Snowflake INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        database, target_schema = self._resolve_snowflake_scope(connection, schema_name)
        schemata_table = format_snowflake_info_schema_table(database, "SCHEMATA")
        stmt = text(f"SELECT 1 FROM {schemata_table} WHERE schema_name = :schema_name LIMIT 1")
        return connection.scalar(stmt, {"schema_name": target_schema}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect table names from Snowflake INFORMATION_SCHEMA.TABLES."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        tables_table = format_snowflake_info_schema_table(database, "TABLES")
        stmt = text(
            f"SELECT table_name FROM {tables_table} "
            "WHERE table_schema = :schema_name "
            "AND table_type IN ('BASE TABLE', 'TEMPORARY TABLE', 'EXTERNAL TABLE', 'EVENT TABLE', 'DYNAMIC TABLE') "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect view names from Snowflake INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        views_table = format_snowflake_info_schema_table(database, "VIEWS")
        stmt = text(f"SELECT table_name FROM {views_table} WHERE table_schema = :schema_name ORDER BY table_name")
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str:
        """Return the SQL definition of a view from Snowflake INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        views_table = format_snowflake_info_schema_table(database, "VIEWS")
        stmt = text(
            f"SELECT view_definition FROM {views_table} "
            "WHERE table_schema = :schema_name AND table_name = :view_name "
            "LIMIT 1"
        )
        view_sql = connection.scalar(stmt, {"schema_name": schema_name, "view_name": view_name})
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
        """Return True when table_name exists in Snowflake INFORMATION_SCHEMA.TABLES."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        tables_table = format_snowflake_info_schema_table(database, "TABLES")
        stmt = text(
            f"SELECT 1 FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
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
        """Reflect table or view columns from Snowflake INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        columns_table = format_snowflake_info_schema_table(database, "COLUMNS")
        stmt = text(
            "SELECT column_name, data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale, "
            "is_identity, identity_start, identity_increment, comment "
            f"FROM {columns_table} "
            "WHERE table_schema = :schema_name AND table_name = :table_name "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return []

        columns: list[ReflectedColumn] = []
        for raw_row in rows:
            row = _lower_row(raw_row)
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).strip().upper() != "NO"
            is_identity = str(row.get("is_identity") or "").strip().upper() in {"YES", "TRUE", "1"}
            col_info: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": resolve_snowflake_type(
                    self.ischema_names,
                    str(row["data_type"]),
                    char_max_len=row.get("character_maximum_length"),
                    numeric_precision=row.get("numeric_precision"),
                    numeric_scale=row.get("numeric_scale"),
                ),
                "nullable": nullable,
                "default": row.get("column_default"),
                "autoincrement": is_identity,
                "comment": str(row["comment"]) if row.get("comment") is not None else None,
            }
            if is_identity:
                start_val = parse_optional_int(row.get("identity_start"))
                incr_val = parse_optional_int(row.get("identity_increment"))
                col_info["identity"] = {
                    "always": False,
                    "on_null": False,
                    "start": start_val if start_val is not None else 1,
                    "increment": incr_val if incr_val is not None else 1,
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
        """Reflect Snowflake primary key constraints via ``SHOW PRIMARY KEYS IN TABLE``."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        qualified = _format_qualified_table(database, schema_name, table_name)
        rows = self._execute_show_table_keys(
            connection,
            f"SHOW PRIMARY KEYS IN TABLE {qualified}",
            table_name=table_name,
            schema=schema,
        )
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return {"constrained_columns": [], "name": None}
        ordered = sorted(rows, key=lambda r: parse_optional_int(r.get("key_sequence")) or 0)
        pk_name = ordered[0].get("constraint_name")
        return {
            "constrained_columns": [str(row["column_name"]) for row in ordered if row.get("column_name") is not None],
            "name": str(pk_name) if pk_name is not None else None,
        }

    @reflection.cache
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedForeignKeyConstraint"]:
        """Reflect Snowflake foreign key constraints via ``SHOW IMPORTED KEYS IN TABLE``."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        qualified = _format_qualified_table(database, schema_name, table_name)
        rows = self._execute_show_table_keys(
            connection,
            f"SHOW IMPORTED KEYS IN TABLE {qualified}",
            table_name=table_name,
            schema=schema,
        )
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return []

        ordered = sorted(
            rows,
            key=lambda r: (str(r.get("fk_name") or ""), parse_optional_int(r.get("key_sequence")) or 0),
        )
        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in ordered:
            cname = str(row.get("fk_name") or "")
            if cname not in grouped:
                ref_db = row.get("pk_database_name")
                ref_schema = row.get("pk_schema_name")
                fk_db = row.get("fk_database_name")
                current_db = database or (str(fk_db) if fk_db else None)
                if ref_db and ref_schema and current_db is not None and str(ref_db) != current_db:
                    referred_schema: str | None = f"{ref_db}.{ref_schema}"
                elif schema is None and ref_schema == schema_name:
                    referred_schema = None
                else:
                    referred_schema = str(ref_schema) if ref_schema else None
                grouped[cname] = {
                    "name": cname or None,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": str(row.get("pk_table_name") or ""),
                    "referred_columns": [],
                }
            if row.get("fk_column_name") is not None:
                grouped[cname]["constrained_columns"].append(str(row["fk_column_name"]))
            if row.get("pk_column_name") is not None:
                grouped[cname]["referred_columns"].append(str(row["pk_column_name"]))
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Return an empty list because standard Snowflake tables do not expose B-tree indexes."""
        _ = kw
        self._ensure_table_exists(connection, table_name, schema)
        return []

    @reflection.cache
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedUniqueConstraint"]:
        """Reflect Snowflake unique constraints via ``SHOW UNIQUE KEYS IN TABLE``."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        qualified = _format_qualified_table(database, schema_name, table_name)
        rows = self._execute_show_table_keys(
            connection,
            f"SHOW UNIQUE KEYS IN TABLE {qualified}",
            table_name=table_name,
            schema=schema,
        )
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return []

        ordered = sorted(
            rows,
            key=lambda r: (str(r.get("constraint_name") or ""), parse_optional_int(r.get("key_sequence")) or 0),
        )
        grouped: dict[str, ReflectedUniqueConstraint] = {}
        for row in ordered:
            cname = str(row.get("constraint_name") or "")
            if cname not in grouped:
                grouped[cname] = {"name": cname or None, "column_names": []}
            if row.get("column_name") is not None:
                grouped[cname]["column_names"].append(str(row["column_name"]))
        return list(grouped.values())

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Return an empty list when table_name exists in Snowflake."""
        _ = kw
        self._ensure_table_exists(connection, table_name, schema)
        return []

    @reflection.cache
    def get_table_comment(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> "ReflectedTableComment":
        """Reflect table comment from Snowflake INFORMATION_SCHEMA.TABLES."""
        _ = kw
        database, schema_name = self._resolve_snowflake_scope(connection, schema)
        tables_table = format_snowflake_info_schema_table(database, "TABLES")
        stmt = text(
            f"SELECT comment FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
        )
        raw_row = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().first()
        if raw_row is None:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"text": None}
        row = _lower_row(raw_row)
        raw_comment = row.get("comment")
        return {"text": str(raw_comment) if raw_comment is not None else None}

    def _execute_show_table_keys(
        self,
        connection: "Connection",
        sql: str,
        *,
        table_name: str,
        schema: str | None,
    ) -> list[dict[str, Any]]:
        """Execute a ``SHOW ... IN TABLE`` query, normalizing keys and mapping 002003 to ``NoSuchTableError``."""
        try:
            raw_rows = connection.execute(text(sql)).mappings().all()
        except exc.SQLAlchemyError as err:
            if _is_missing_table_error(err):
                self._raise_missing_table(schema, table_name)
            raise
        return [_lower_row(row) for row in raw_rows]

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...] | None:
        """Resolve Snowflake version tuple from ``SELECT CURRENT_VERSION()``."""
        try:
            raw_version = connection.exec_driver_sql("SELECT CURRENT_VERSION()").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, AttributeError, TypeError, ValueError):
            return None
        return _parse_snowflake_version(raw_version)

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active schema from ``SELECT CURRENT_SCHEMA()``, defaulting to ``'PUBLIC'``."""
        raw_schema = connection.exec_driver_sql("SELECT CURRENT_SCHEMA()").scalar()
        if raw_schema is None:
            return "PUBLIC"
        cleaned = str(raw_schema).strip()
        return cleaned or "PUBLIC"

    def _resolve_snowflake_scope(
        self,
        connection: "Connection",
        schema: str | None,
    ) -> tuple[str | None, str]:
        if schema is not None and schema.strip():
            raw = schema.strip()
            if "." in raw and not (raw.startswith('"') and raw.endswith('"') and raw.count('"') == 2):
                parts = raw.split(".")
                if len(parts) > 2 or any(not part.strip() for part in parts):
                    msg = f"Invalid Snowflake schema identifier: {schema!r}"
                    raise exc.ArgumentError(msg)
                return clean_snowflake_scope_part(parts[0]), clean_snowflake_scope_part(parts[1])
            return None, clean_snowflake_scope_part(raw)

        default_schema = getattr(self, "default_schema_name", None)
        if isinstance(default_schema, str) and default_schema.strip():
            resolved = default_schema.strip()
        else:
            resolved = self._get_default_schema_name(connection)
        if "." in resolved:
            parts = resolved.split(".")
            if len(parts) == 2 and all(part.strip() for part in parts):
                return clean_snowflake_scope_part(parts[0]), clean_snowflake_scope_part(parts[1])
        return None, clean_snowflake_scope_part(resolved)


class SnowflakeDialectMixin(SnowflakeReflectionMixin):
    """Shared SQLAlchemy 2.1 reflection, pooling, and disconnect logic for Snowflake SQL."""

    name = "snowflake"
    paramstyle = "named"
    default_paramstyle = "named"
    positional = False
    supports_statement_cache = True
    supports_alter = True
    supports_comments = True
    inline_comments = True
    supports_sequences = True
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

    preparer: type["IdentifierPreparer"] = SnowflakeIdentifierPreparer
    statement_compiler: type["SQLCompiler"] = SnowflakeCompiler
    ddl_compiler: type["DDLCompiler"] = SnowflakeDDLCompiler
    type_compiler_cls: Any = SnowflakeTypeCompiler
    execution_ctx_cls: "type[ExecutionContext]" = SnowflakeExecutionContext

    _use_null_pool_when_unbrokered: ClassVar[bool] = True
    _check_connection_closed: ClassVar[bool] = True
    _guard_parent_dbapi: ClassVar[bool] = True
    _disconnect_codes: ClassVar[frozenset[int]] = _SNOWFLAKE_DISCONNECT_CODES
    _non_disconnect_codes: ClassVar[frozenset[int]] = _SNOWFLAKE_NON_DISCONNECT_CODES
    _non_disconnect_sqlstates: ClassVar[frozenset[str]] = _SNOWFLAKE_NON_DISCONNECT_SQLSTATES
    _disconnect_exception_names: ClassVar[frozenset[str]] = frozenset({"ConnectionFailure"})
    _extra_disconnect_phrases: ClassVar[tuple[str, ...]] = _SNOWFLAKE_DISCONNECT_PHRASES
    _disconnect_regex: ClassVar[re.Pattern[str] | None] = _SNOWFLAKE_DISCONNECT_REGEX

    colspecs: MutableMapping[type[TypeEngine[Any]], type[TypeEngine[Any]]] = {
        sqltypes.JSON.JSONIndexType: SnowflakeJSONIndexType,
        sqltypes.JSON.JSONIntIndexType: SnowflakeJSONIntIndexType,
        sqltypes.JSON.JSONStrIndexType: SnowflakeJSONStrIndexType,
        sqltypes.JSON.JSONPathType: SnowflakeJSONPathType,
    }
    construct_arguments: "list[tuple[type[SchemaItem | ClauseElement], Mapping[str, Any]]] | None" = [
        (
            Table,
            {
                "cluster_by": None,
                "data_retention_time_in_days": None,
                "comment": None,
            },
        ),
    ]

    ischema_names: ClassVar[dict[str, Any]] = {
        "BOOLEAN": sqltypes.BOOLEAN,
        "TINYINT": sqltypes.SMALLINT,
        "BYTEINT": sqltypes.SMALLINT,
        "SMALLINT": sqltypes.SMALLINT,
        "INT": sqltypes.INTEGER,
        "INTEGER": sqltypes.INTEGER,
        "BIGINT": sqltypes.BIGINT,
        "FIXED": NUMBER,
        "NUMBER": NUMBER,
        "DECIMAL": NUMBER,
        "NUMERIC": NUMBER,
        "FLOAT": sqltypes.FLOAT,
        "FLOAT4": sqltypes.FLOAT,
        "FLOAT8": sqltypes.DOUBLE,
        "REAL": sqltypes.REAL,
        "DOUBLE": sqltypes.DOUBLE,
        "DOUBLE PRECISION": sqltypes.DOUBLE,
        "VARCHAR": sqltypes.VARCHAR,
        "CHAR": sqltypes.CHAR,
        "CHARACTER": sqltypes.CHAR,
        "STRING": sqltypes.VARCHAR,
        "TEXT": sqltypes.VARCHAR,
        "BINARY": sqltypes.LargeBinary,
        "VARBINARY": sqltypes.LargeBinary,
        "DATE": sqltypes.DATE,
        "TIME": sqltypes.TIME,
        "DATETIME": TIMESTAMP_NTZ,
        "TIMESTAMP": TIMESTAMP_NTZ,
        "TIMESTAMP_NTZ": TIMESTAMP_NTZ,
        "TIMESTAMP_LTZ": TIMESTAMP_LTZ,
        "TIMESTAMP_TZ": TIMESTAMP_TZ,
        "VARIANT": VARIANT,
        "OBJECT": OBJECT,
        "ARRAY": ARRAY,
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
        """Initialize the Snowflake dialect while preserving arraysize and JSON hooks."""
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
        """Pass the rendered URL and default stateless Snowflake REST connections to autocommit=True."""
        args, kwargs = cast("Any", super()).create_connect_args(url)
        if "autocommit" not in url.query and "autocommit" not in kwargs:
            kwargs["autocommit"] = True
        return args, kwargs


class SyncSnowflakeDialect(SnowflakeDialectMixin, SyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 synchronous dialect for Snowflake SQL (+vertebra)."""

    name = "snowflake"
    driver = "vertebra"
    supports_statement_cache = True


class AsyncSnowflakeDialect(SnowflakeDialectMixin, AsyncDialectMixin, DefaultDialect):
    """SQLAlchemy 2.1 asynchronous dialect for Snowflake SQL (+vertebra_async)."""

    name = "snowflake"
    driver = "vertebra_async"
    is_async = True
    supports_statement_cache = True


def clean_snowflake_scope_part(value: str) -> str:
    """Validate and unquote a Snowflake database or schema scope identifier."""
    cleaned = value.strip()
    if cleaned.startswith('"') and cleaned.endswith('"') and len(cleaned) >= 2:
        cleaned = cleaned[1:-1].replace('""', '"')
    if not cleaned or _CONTROL_CHARACTERS_RE.search(cleaned):
        msg = f"Invalid Snowflake metadata identifier: {value!r}"
        raise exc.ArgumentError(msg)
    return cleaned


def format_snowflake_info_schema_table(database: str | None, view_name: str) -> str:
    """Format a Snowflake INFORMATION_SCHEMA view reference."""
    if database:
        escaped_db = database.replace('"', '""')
        return f'"{escaped_db}".INFORMATION_SCHEMA.{view_name}'
    return f"INFORMATION_SCHEMA.{view_name}"


def _lower_row(row: Mapping[Any, Any]) -> dict[str, Any]:
    """Normalize Snowflake INFORMATION_SCHEMA and SHOW column labels to lowercase."""
    return {str(key).lower(): value for key, value in row.items()}


def _is_missing_table_error(err: BaseException) -> bool:
    """Return True when a Snowflake error indicates a missing table or view (code 002003 / SQLSTATE 42S02)."""
    orig = getattr(err, "orig", err)
    error_code = getattr(orig, "error_code", None)
    sqlstate = getattr(orig, "sqlstate", None)
    combined = f"{error_code or ''} {sqlstate or ''} {orig} {err}".lower()
    return (
        "002003" in combined
        or "42s02" in combined
        or "does not exist or not authorized" in combined
        or "object does not exist" in combined
    )


def _format_qualified_table(database: str | None, schema_name: str, table_name: str) -> str:
    """Format a quoted 2- or 3-part Snowflake table reference for ``SHOW`` commands."""
    parts = [database, schema_name, table_name] if database else [schema_name, table_name]
    return ".".join(f'"{part.replace(chr(34), chr(34) * 2)}"' for part in parts)


def _parse_snowflake_version(raw: Any) -> tuple[int, ...] | None:
    if isinstance(raw, (tuple, list)):
        return parse_version_tuple(raw)
    if raw is None:
        return None
    match = _SNOWFLAKE_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


register_dialect_kw_args("snowflake", SnowflakeDialectMixin.construct_arguments)
