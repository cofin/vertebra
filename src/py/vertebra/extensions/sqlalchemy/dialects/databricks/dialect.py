"""Databricks SQL execution context and synchronous/asynchronous SQLAlchemy 2.1 dialects."""

import re
from collections.abc import Callable, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast

from sqlalchemy import exc, text
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.sql import sqltypes
from sqlalchemy.sql.schema import Table
from sqlalchemy.types import TypeEngine

from vertebra.extensions.sqlalchemy.dialects import _AsyncDialectMixin, _SyncDialectMixin
from vertebra.extensions.sqlalchemy.dialects._base import (
    _ArraysizeExecutionContext,
    _BaseReflectionMixin,
    _parse_version_tuple,
    _register_dialect_kw_args,
)
from vertebra.extensions.sqlalchemy.dialects.databricks.compiler import (
    DatabricksCompiler,
    DatabricksDDLCompiler,
    DatabricksIdentifierPreparer,
    DatabricksTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.databricks.types import (
    TIMESTAMP_NTZ,
    TINYINT,
    VARIANT,
    DatabricksJSONIndexType,
    DatabricksJSONIntIndexType,
    DatabricksJSONPathType,
    DatabricksJSONStrIndexType,
    parse_optional_int,
    resolve_databricks_type,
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
    "AsyncDatabricksDialect",
    "DatabricksDialectMixin",
    "DatabricksExecutionContext",
    "DatabricksReflectionMixin",
    "SyncDatabricksDialect",
    "clean_databricks_scope_part",
    "format_databricks_info_schema_table",
)

_CONTROL_CHARACTERS_RE: Final[re.Pattern[str]] = re.compile(r"[\x00-\x1f\x7f]")
_DATABRICKS_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+(?:\.\d+)+)")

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


class DatabricksExecutionContext(_ArraysizeExecutionContext):
    """Execution context supporting Databricks REST v2.0 and Thrift execution modes."""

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


class DatabricksReflectionMixin(_BaseReflectionMixin):
    """Unity Catalog INFORMATION_SCHEMA reflection methods shared by sync and async Databricks dialects."""

    ischema_names: ClassVar[dict[str, Any]]
    default_schema_name: str | None

    @reflection.cache
    def get_schema_names(self, connection: "Connection", **kw: Any) -> list[str]:
        """Reflect schema names from Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        raw_catalog = kw.get("catalog")
        catalog = clean_databricks_scope_part(str(raw_catalog)) if raw_catalog else None
        schemata_table = format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(
            f"SELECT schema_name FROM {schemata_table} WHERE schema_name != 'information_schema' ORDER BY schema_name"
        )
        return [str(name) for name in connection.scalars(stmt).all()]

    @reflection.cache
    def has_schema(self, connection: "Connection", schema_name: str, **kw: Any) -> bool:
        """Return True when schema_name exists in Unity Catalog INFORMATION_SCHEMA.SCHEMATA."""
        _ = kw
        catalog, target_schema = self._resolve_databricks_scope(connection, schema_name)
        schemata_table = format_databricks_info_schema_table(catalog, "SCHEMATA")
        stmt = text(f"SELECT 1 FROM {schemata_table} WHERE schema_name = :schema_name LIMIT 1")
        return connection.scalar(stmt, {"schema_name": target_schema}) is not None

    @reflection.cache
    def get_table_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect table names from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT table_name FROM {tables_table} "
            "WHERE table_schema = :schema_name "
            "AND table_type IN ('MANAGED', 'EXTERNAL', 'MANAGED_SHALLOW_CLONE', 'EXTERNAL_SHALLOW_CLONE', 'BASE TABLE') "
            "ORDER BY table_name"
        )
        return [str(name) for name in connection.scalars(stmt, {"schema_name": schema_name}).all()]

    @reflection.cache
    def get_view_names(self, connection: "Connection", schema: str | None = None, **kw: Any) -> list[str]:
        """Reflect view names from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = format_databricks_info_schema_table(catalog, "VIEWS")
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
        """Return the SQL definition of a view from Unity Catalog INFORMATION_SCHEMA.VIEWS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        views_table = format_databricks_info_schema_table(catalog, "VIEWS")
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
        """Return True when table_name exists in Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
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
        """Reflect table or view columns from Unity Catalog INFORMATION_SCHEMA.COLUMNS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        columns_table = format_databricks_info_schema_table(catalog, "COLUMNS")
        stmt = text(
            "SELECT column_name, data_type, full_data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale, "
            "is_identity, identity_generation, identity_start, identity_increment, comment "
            f"FROM {columns_table} "
            "WHERE table_schema = :schema_name AND table_name = :table_name "
            "ORDER BY ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return []

        columns: list[ReflectedColumn] = []
        for row in rows:
            raw_type = row.get("full_data_type") or row["data_type"]
            raw_nullable = row["is_nullable"]
            nullable = raw_nullable if isinstance(raw_nullable, bool) else str(raw_nullable).strip().upper() != "NO"
            is_identity = str(row.get("is_identity") or "").strip().upper() in {"YES", "TRUE", "1"}
            col_info: ReflectedColumn = {
                "name": str(row["column_name"]),
                "type": resolve_databricks_type(
                    self.ischema_names,
                    str(raw_type),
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
                    "always": str(row.get("identity_generation") or "").strip().upper() == "ALWAYS",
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
        """Reflect Unity Catalog primary key constraints from TABLE_CONSTRAINTS and KEY_COLUMN_USAGE."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tc_table = format_databricks_info_schema_table(catalog, "TABLE_CONSTRAINTS")
        kcu_table = format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        stmt = text(
            "SELECT tc.constraint_name, kcu.column_name "
            f"FROM {tc_table} AS tc "
            f"JOIN {kcu_table} AS kcu "
            "ON tc.constraint_catalog = kcu.constraint_catalog "
            "AND tc.constraint_schema = kcu.constraint_schema "
            "AND tc.constraint_name = kcu.constraint_name "
            "AND tc.table_name = kcu.table_name "
            "WHERE tc.table_schema = :schema_name "
            "AND tc.table_name = :table_name "
            "AND tc.constraint_type = 'PRIMARY KEY' "
            "ORDER BY kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"constrained_columns": [], "name": None}
        pk_name = rows[0]["constraint_name"]
        return {
            "constrained_columns": [str(row["column_name"]) for row in rows],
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
        """Reflect Unity Catalog foreign key constraints from KEY_COLUMN_USAGE and REFERENTIAL_CONSTRAINTS."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        kcu_table = format_databricks_info_schema_table(catalog, "KEY_COLUMN_USAGE")
        rc_table = format_databricks_info_schema_table(catalog, "REFERENTIAL_CONSTRAINTS")
        stmt = text(
            "SELECT kcu.constraint_name, kcu.column_name, "
            "kcu.table_catalog AS table_catalog, "
            "pk_kcu.table_catalog AS referred_catalog, "
            "pk_kcu.table_schema AS referred_schema, "
            "pk_kcu.table_name AS referred_table, "
            "pk_kcu.column_name AS referred_column "
            f"FROM {kcu_table} AS kcu "
            f"JOIN {rc_table} AS rc "
            "ON kcu.constraint_catalog = rc.constraint_catalog "
            "AND kcu.constraint_schema = rc.constraint_schema "
            "AND kcu.constraint_name = rc.constraint_name "
            f"JOIN {kcu_table} AS pk_kcu "
            "ON rc.unique_constraint_catalog = pk_kcu.constraint_catalog "
            "AND rc.unique_constraint_schema = pk_kcu.constraint_schema "
            "AND rc.unique_constraint_name = pk_kcu.constraint_name "
            "AND COALESCE(kcu.position_in_unique_constraint, kcu.ordinal_position) = pk_kcu.ordinal_position "
            "WHERE kcu.table_schema = :schema_name "
            "AND kcu.table_name = :table_name "
            "ORDER BY kcu.constraint_name, kcu.ordinal_position"
        )
        rows = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().all()
        if not rows:
            self._ensure_table_exists(connection, table_name, schema)
            return []

        grouped: dict[str, ReflectedForeignKeyConstraint] = {}
        for row in rows:
            cname = str(row["constraint_name"])
            if cname not in grouped:
                source_catalog = catalog if catalog is not None else row.get("table_catalog")
                raw_ref_catalog = row.get("referred_catalog")
                raw_ref_schema = row["referred_schema"]
                same_catalog = not source_catalog or not raw_ref_catalog or raw_ref_catalog == source_catalog
                if catalog is not None and raw_ref_catalog and raw_ref_schema:
                    referred_schema: str | None = f"{raw_ref_catalog}.{raw_ref_schema}"
                elif schema is None and raw_ref_schema == schema_name and same_catalog:
                    referred_schema = None
                elif (
                    raw_ref_catalog
                    and raw_ref_schema
                    and source_catalog is not None
                    and raw_ref_catalog != source_catalog
                ):
                    referred_schema = f"{raw_ref_catalog}.{raw_ref_schema}"
                else:
                    referred_schema = str(raw_ref_schema) if raw_ref_schema else None
                grouped[cname] = {
                    "name": cname,
                    "constrained_columns": [],
                    "referred_schema": referred_schema,
                    "referred_table": str(row["referred_table"]),
                    "referred_columns": [],
                }
            grouped[cname]["constrained_columns"].append(str(row["column_name"]))
            grouped[cname]["referred_columns"].append(str(row["referred_column"]))
        return list(grouped.values())

    @reflection.cache
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedIndex"]:
        """Return an empty list because Databricks SQL does not expose B-tree indexes."""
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
        """Return an empty list because Databricks SQL does not support UNIQUE table constraints."""
        _ = kw
        self._ensure_table_exists(connection, table_name, schema)
        return []

    @reflection.cache
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list["ReflectedCheckConstraint"]:
        """Return an empty list when table_name exists in Unity Catalog."""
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
        """Reflect table comment from Unity Catalog INFORMATION_SCHEMA.TABLES."""
        _ = kw
        catalog, schema_name = self._resolve_databricks_scope(connection, schema)
        tables_table = format_databricks_info_schema_table(catalog, "TABLES")
        stmt = text(
            f"SELECT comment FROM {tables_table} WHERE table_schema = :schema_name AND table_name = :table_name LIMIT 1"
        )
        row = connection.execute(stmt, {"schema_name": schema_name, "table_name": table_name}).mappings().first()
        if row is None:
            if not self.has_table(connection, table_name, schema=schema):
                self._raise_missing_table(schema, table_name)
            return {"text": None}
        raw_comment = row["comment"]
        return {"text": str(raw_comment) if raw_comment is not None else None}

    def _get_server_version_info(self, connection: "Connection") -> tuple[int, ...] | None:
        """Resolve Databricks Runtime version from SELECT current_version().dbr_version."""
        try:
            raw_version = connection.exec_driver_sql("SELECT current_version().dbr_version").scalar()
        except (exc.SQLAlchemyError, RuntimeError, NotImplementedError, AttributeError, TypeError, ValueError):
            return None
        return _parse_databricks_version(raw_version)

    def _get_default_schema_name(self, connection: "Connection") -> str:
        """Return the active schema from SELECT current_schema(), defaulting to 'default'."""
        raw_schema = connection.exec_driver_sql("SELECT current_schema()").scalar()
        if raw_schema is None:
            return "default"
        cleaned = str(raw_schema).strip()
        return cleaned or "default"

    def _resolve_databricks_scope(
        self,
        connection: "Connection",
        schema: str | None,
    ) -> tuple[str | None, str]:
        if schema is not None and schema.strip():
            raw = schema.strip()
            if "." in raw and not (raw.startswith("`") and raw.endswith("`") and raw.count("`") == 2):
                parts = raw.split(".")
                if len(parts) > 2 or any(not part.strip() for part in parts):
                    msg = f"Invalid Databricks schema identifier: {schema!r}"
                    raise exc.ArgumentError(msg)
                return clean_databricks_scope_part(parts[0]), clean_databricks_scope_part(parts[1])
            return None, clean_databricks_scope_part(raw)

        default_schema = getattr(self, "default_schema_name", None)
        if isinstance(default_schema, str) and default_schema.strip():
            resolved = default_schema.strip()
        else:
            resolved = self._get_default_schema_name(connection)
        if "." in resolved:
            parts = resolved.split(".")
            if len(parts) == 2 and all(part.strip() for part in parts):
                return clean_databricks_scope_part(parts[0]), clean_databricks_scope_part(parts[1])
        return None, clean_databricks_scope_part(resolved)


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
    _disconnect_exception_names: ClassVar[frozenset[str]] = frozenset({"ConnectionFailure"})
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


def clean_databricks_scope_part(value: str) -> str:
    """Validate and unquote a Databricks catalog or schema scope identifier."""
    cleaned = value.strip()
    if cleaned.startswith("`") and cleaned.endswith("`") and len(cleaned) >= 2:
        cleaned = cleaned[1:-1].replace("``", "`")
    if not cleaned or _CONTROL_CHARACTERS_RE.search(cleaned):
        msg = f"Invalid Databricks metadata identifier: {value!r}"
        raise exc.ArgumentError(msg)
    return cleaned


def format_databricks_info_schema_table(catalog: str | None, view_name: str) -> str:
    """Format a Databricks Unity Catalog INFORMATION_SCHEMA view name."""
    if catalog:
        escaped_catalog = catalog.replace("`", "``")
        return f"`{escaped_catalog}`.INFORMATION_SCHEMA.{view_name}"
    return f"INFORMATION_SCHEMA.{view_name}"


def _parse_databricks_version(raw: Any) -> tuple[int, ...] | None:
    if isinstance(raw, (tuple, list)):
        return _parse_version_tuple(raw)
    if raw is None:
        return None
    match = _DATABRICKS_VERSION_RE.search(str(raw).strip())
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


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


_register_dialect_kw_args("databricks", DatabricksDialectMixin.construct_arguments)
