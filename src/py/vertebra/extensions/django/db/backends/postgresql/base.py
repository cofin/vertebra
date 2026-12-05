"""Django PostgreSQL DatabaseWrapper over vertebra.db.dbapi with Cloud Dialers and LeaseBroker."""

from __future__ import annotations

import re
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

from vertebra.db.adapters.postgres import PoolerMode, PostgreSQLConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import DatabaseWrapperMixin
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.creation import BaseDatabaseCreation
    from django.db.backends.base.features import BaseDatabaseFeatures
    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
    from django.db.backends.base.operations import BaseDatabaseOperations
    from django.db.backends.base.schema import BaseDatabaseSchemaEditor
    from django.db.backends.base.validation import BaseDatabaseValidation
    from django.db.backends.postgresql.client import DatabaseClient as PostgreSQLDatabaseClient
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    BaseDatabaseCreation = ensure_module("django.db.backends.base.creation", package="django").BaseDatabaseCreation
    BaseDatabaseFeatures = ensure_module("django.db.backends.base.features", package="django").BaseDatabaseFeatures
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo
    BaseDatabaseOperations = ensure_module(
        "django.db.backends.base.operations", package="django"
    ).BaseDatabaseOperations
    BaseDatabaseSchemaEditor = ensure_module(
        "django.db.backends.base.schema", package="django"
    ).BaseDatabaseSchemaEditor
    BaseDatabaseValidation = ensure_module(
        "django.db.backends.base.validation", package="django"
    ).BaseDatabaseValidation
    PostgreSQLDatabaseClient = ensure_module("django.db.backends.postgresql.client", package="django").DatabaseClient

__all__ = ("DatabaseWrapper",)

_PG_VERSION_RE = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
_DSN_OPTION_KEYS: tuple[str, ...] = (
    "sslmode",
    "sslrootcert",
    "sslcert",
    "sslkey",
    "connect_timeout",
)
_EXTRACT_MAP: dict[str, str] = {
    "week_day": "dow",
    "iso_week_day": "isodow",
    "iso_year": "isoyear",
}


def _get_varchar_column(data: Mapping[str, Any]) -> str:
    if data.get("max_length") is None:
        return "varchar"
    return f"varchar({data['max_length']})"


def _get_decimal_column(data: Mapping[str, Any]) -> str:
    if data.get("max_digits") is None and data.get("decimal_places") is None:
        return "numeric"
    return f"numeric({data['max_digits']}, {data['decimal_places']})"


def _merge_dsn_query_params(dsn: str, extra: Mapping[str, str]) -> str:
    """Append missing libpq query parameters onto a PostgreSQL URI without disturbing existing keys."""
    if not extra or "://" not in dsn:
        return dsn
    parts = urlsplit(dsn)
    existing = dict(parse_qsl(parts.query, keep_blank_values=True))
    merged = list(parse_qsl(parts.query, keep_blank_values=True))
    for key, value in extra.items():
        if key not in existing:
            merged.append((key, value))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(merged), parts.fragment))


class _PostgreSQLFeatures(BaseDatabaseFeatures):
    """Driver-free PostgreSQL database capability flags."""

    minimum_database_version: tuple[int, ...] | None = (14,)
    allows_group_by_selected_pks: bool = True
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = True
    has_real_datatype: bool = True
    has_native_uuid_field: bool = True
    has_native_duration_field: bool = True
    has_native_json_field: bool = True
    can_defer_constraint_checks: bool = True
    uses_savepoints: bool = True
    can_release_savepoints: bool = True
    supports_tablespaces: bool = True
    supports_paramstyle_pyformat: bool = True

    @cached_property
    def supports_transactions(self) -> bool:
        """PostgreSQL supports transactional DDL and DML."""
        return True


class _PostgreSQLOperations(BaseDatabaseOperations):
    """Driver-free PostgreSQL SQL compilation operations."""

    compiler_module: str = "django.db.backends.postgresql.compiler"
    cast_char_field_without_max_length: str = "varchar"
    explain_prefix: str | None = "EXPLAIN"

    def max_name_length(self) -> int:
        """Return PostgreSQL NAMEDATALEN identifier limit (63 bytes)."""
        return 63

    def quote_name(self, name: str) -> str:
        """Double-quote a PostgreSQL identifier while escaping embedded quotes."""
        if name.startswith('"') and name.endswith('"'):
            return name
        escaped = name.replace('"', '""')
        return f'"{escaped}"'

    def no_limit_value(self) -> None:
        """Return None so unbounded PostgreSQL OFFSET queries omit LIMIT."""
        return None

    def deferrable_sql(self) -> str:
        """Return DEFERRABLE INITIALLY DEFERRED constraint suffix."""
        return " DEFERRABLE INITIALLY DEFERRED"

    def return_insert_columns(self, fields: Any) -> tuple[str, tuple[Any, ...]]:
        """Render RETURNING clause for PostgreSQL INSERT statements."""
        if not fields:
            return "", ()
        columns = [f"{self.quote_name(field.model._meta.db_table)}.{self.quote_name(field.column)}" for field in fields]
        return f"RETURNING {', '.join(columns)}", ()

    def distinct_sql(self, fields: Sequence[str], params: Sequence[Any] | None) -> tuple[list[str], list[Any]]:
        """Render ``DISTINCT`` or ``DISTINCT ON (...)`` clauses."""
        if fields:
            flat_params = [param for param_list in (params or ()) for param in param_list]
            return [f"DISTINCT ON ({', '.join(fields)})"], flat_params
        return ["DISTINCT"], []

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Cast non-text columns to ``text`` for string pattern lookups and uppercase for ``i*`` lookups."""
        lookup = "%s"
        if internal_type in {"IPAddressField", "GenericIPAddressField", "UUIDField"}:
            lookup = "HOST(%s)" if internal_type != "UUIDField" else "%s::text"
        if lookup_type in {"iexact", "icontains", "istartswith", "iendswith"}:
            return f"UPPER({lookup}::text)"
        if lookup_type in {"contains", "startswith", "endswith", "regex", "iregex"}:
            return f"{lookup}::text"
        return lookup

    def date_extract_sql(self, lookup_type: str, sql: str, params: Sequence[Any]) -> tuple[str, tuple[Any, ...]]:
        """Render ``EXTRACT(...)`` SQL for PostgreSQL date lookups."""
        if lookup_type == "week_day":
            return f"EXTRACT(DOW FROM {sql}) + 1", tuple(params)
        mapped = _EXTRACT_MAP.get(lookup_type, lookup_type)
        return f"EXTRACT({mapped.upper()} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-adjusted ``EXTRACT(...)`` SQL for PostgreSQL datetimes."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return self.date_extract_sql(lookup_type, shifted_sql, shifted_params)

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render ``DATE_TRUNC(...)`` SQL for PostgreSQL dates."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"DATE_TRUNC(%s, {shifted_sql})", (lookup_type, *shifted_params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> Any:
        """Render timezone-adjusted ``DATE_TRUNC(...)`` SQL for PostgreSQL datetimes."""
        return self.date_trunc_sql(lookup_type, sql, params, tzname=tzname)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: Sequence[Any],
        tzname: str | None = None,
    ) -> Any:
        """Render ``DATE_TRUNC(...)`` cast to ``time`` for PostgreSQL time values."""
        shifted_sql, shifted_params = self._convert_field_to_tz(sql, params, tzname)
        return f"DATE_TRUNC(%s, {shifted_sql})::time", (lookup_type, *shifted_params)

    def _convert_field_to_tz(
        self,
        sql: str,
        params: Sequence[Any],
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        if tzname and self.connection.timezone_name != tzname:
            return f"{sql} AT TIME ZONE %s", (*params, tzname)
        return sql, tuple(params)

    def last_insert_id(self, cursor: Any, table_name: str, pk_name: str) -> Any:
        """Fetch the current sequence value for ``(table_name, pk_name)``."""
        cursor.execute(
            "SELECT CURRVAL(pg_get_serial_sequence(%s, %s))",
            (self.quote_name(table_name), pk_name),
        )
        row = cursor.fetchone()
        return row[0] if row else None

    def sql_flush(
        self,
        style: Any,
        tables: Sequence[str],
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate a ``TRUNCATE`` statement flushing ``tables``."""
        if not tables:
            return []
        sql_parts = [
            style.SQL_KEYWORD("TRUNCATE"),
            ", ".join(style.SQL_FIELD(self.quote_name(table)) for table in tables),
        ]
        if reset_sequences:
            sql_parts.append(style.SQL_KEYWORD("RESTART IDENTITY"))
        if allow_cascade:
            sql_parts.append(style.SQL_KEYWORD("CASCADE"))
        return [f"{' '.join(sql_parts)};"]

    def sequence_reset_by_name_sql(self, style: Any, sequences: Sequence[Mapping[str, Any]]) -> list[str]:
        """Generate ``setval`` statements resetting sequences to each table's current maximum."""
        statements: list[str] = []
        for seq in sequences:
            table = seq["table"]
            column = seq.get("column") or "id"
            quoted_table = self.quote_name(table)
            quoted_col = self.quote_name(column)
            statements.append(
                f"{style.SQL_KEYWORD('SELECT')} setval("
                f"pg_get_serial_sequence('{quoted_table}', '{column}'), "
                f"COALESCE(MAX({quoted_col}), 1), MAX({quoted_col}) IS NOT NULL) "
                f"{style.SQL_KEYWORD('FROM')} {quoted_table};"
            )
        return statements

    def subtract_temporals(
        self,
        internal_type: str,
        lhs: tuple[str, Sequence[Any]],
        rhs: tuple[str, Sequence[Any]],
    ) -> tuple[str, tuple[Any, ...]]:
        """Render temporal subtraction SQL yielding PostgreSQL intervals."""
        lhs_sql, lhs_params = lhs
        rhs_sql, rhs_params = rhs
        if internal_type == "DateField":
            return f"(interval '1 day' * ({lhs_sql} - {rhs_sql}))", (*lhs_params, *rhs_params)
        return f"({lhs_sql} - {rhs_sql})", (*lhs_params, *rhs_params)


class _PostgreSQLIntrospection(BaseDatabaseIntrospection):
    """Driver-free PostgreSQL schema introspection over SyncDBAPI cursors."""

    data_types_reverse: dict[Any, str] = {
        16: "BooleanField",
        17: "BinaryField",
        20: "BigIntegerField",
        21: "SmallIntegerField",
        23: "IntegerField",
        25: "TextField",
        114: "JSONField",
        700: "FloatField",
        701: "FloatField",
        869: "GenericIPAddressField",
        1042: "CharField",
        1043: "CharField",
        1082: "DateField",
        1083: "TimeField",
        1114: "DateTimeField",
        1184: "DateTimeField",
        1186: "DurationField",
        1700: "DecimalField",
        2950: "UUIDField",
        3802: "JSONField",
    }

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return tables, partitioned tables, views, and materialized views in the search path."""
        cursor.execute(
            "SELECT c.relname, "
            "CASE WHEN c.relkind IN ('m', 'v') THEN 'v' "
            "WHEN c.relkind = 'p' THEN 'p' ELSE 't' END "
            "FROM pg_catalog.pg_class c "
            "LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind IN ('f', 'm', 'p', 'r', 'v') "
            "AND n.nspname NOT IN ('pg_catalog', 'pg_toast') "
            "AND pg_catalog.pg_table_is_visible(c.oid)"
        )
        return [TableInfo(row[0], row[1]) for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name``."""
        cursor.execute(
            "SELECT a.attname, a.atttypid, "
            "CASE WHEN a.atttypmod > 0 AND a.atttypid IN (1042, 1043) THEN a.atttypmod - 4 ELSE NULL END, "
            "CASE WHEN a.atttypid = 1700 AND a.atttypmod > 0 THEN ((a.atttypmod - 4) >> 16) & 65535 ELSE NULL END, "
            "CASE WHEN a.atttypid = 1700 AND a.atttypmod > 0 THEN (a.atttypmod - 4) & 65535 ELSE NULL END, "
            "NOT a.attnotnull, pg_catalog.pg_get_expr(ad.adbin, ad.adrelid), coll.collname "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum "
            "LEFT JOIN pg_catalog.pg_collation coll ON coll.oid = a.attcollation AND a.attcollation <> 0 "
            "WHERE c.relname = %s AND pg_catalog.pg_table_is_visible(c.oid) "
            "AND a.attnum > 0 AND NOT a.attisdropped "
            "ORDER BY a.attnum",
            [table_name],
        )
        return [
            FieldInfo(
                name=row[0],
                type_code=row[1],
                display_size=cast("Any", None),
                internal_size=row[2],
                precision=row[3],
                scale=row[4],
                null_ok=bool(row[5]),
                default=row[6],
                collation=row[7],
            )
            for row in cursor.fetchall()
        ]

    def get_relations(self, cursor: Any, table_name: str) -> dict[str, tuple[str, str]]:
        """Return foreign key mapping ``{column_name: (target_column, target_table)}``."""
        cursor.execute(
            "SELECT a1.attname, a2.attname, c2.relname "
            "FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class c1 ON c1.oid = con.conrelid "
            "JOIN pg_catalog.pg_class c2 ON c2.oid = con.confrelid "
            "JOIN pg_catalog.pg_attribute a1 ON a1.attrelid = con.conrelid AND a1.attnum = con.conkey[1] "
            "JOIN pg_catalog.pg_attribute a2 ON a2.attrelid = con.confrelid AND a2.attnum = con.confkey[1] "
            "WHERE con.contype = 'f' AND c1.relname = %s AND pg_catalog.pg_table_is_visible(c1.oid)",
            [table_name],
        )
        return {row[0]: (row[1], row[2]) for row in cursor.fetchall()}

    def get_sequences(self, cursor: Any, table_name: str, table_fields: Iterable[Any] = ()) -> list[Any]:
        """Return sequence descriptors attached to ``table_name``."""
        _ = table_fields
        cursor.execute(
            "SELECT a.attname, pg_catalog.pg_get_serial_sequence(c.relname, a.attname) "
            "FROM pg_catalog.pg_attribute a "
            "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
            "WHERE c.relname = %s AND pg_catalog.pg_table_is_visible(c.oid) "
            "AND a.attnum > 0 AND NOT a.attisdropped",
            [table_name],
        )
        return [{"table": table_name, "column": row[0], "name": row[1]} for row in cursor.fetchall() if row[1]]

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, check, foreign key, and index constraints for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT con.conname, con.contype, "
            "ARRAY(SELECT a.attname FROM unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum ORDER BY k.ord), "
            "c2.relname, "
            "ARRAY(SELECT a2.attname FROM unnest(con.confkey) WITH ORDINALITY AS k2(attnum, ord) "
            "JOIN pg_catalog.pg_attribute a2 ON a2.attrelid = con.confrelid AND a2.attnum = k2.attnum ORDER BY k2.ord) "
            "FROM pg_catalog.pg_constraint con "
            "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid "
            "LEFT JOIN pg_catalog.pg_class c2 ON c2.oid = con.confrelid "
            "WHERE c.relname = %s AND pg_catalog.pg_table_is_visible(c.oid)",
            [table_name],
        )
        for name, kind, cols, ref_table, ref_cols in cursor.fetchall():
            fk = (ref_table, ref_cols[0]) if kind == "f" and ref_table and ref_cols else None
            constraints[name] = {
                "columns": list(cols or ()),
                "primary_key": kind == "p",
                "unique": kind in {"p", "u"},
                "foreign_key": fk,
                "check": kind == "c",
                "index": kind in {"p", "u"},
                "definition": None,
                "options": None,
            }
        return constraints


class _PostgreSQLSchemaEditor(BaseDatabaseSchemaEditor):
    """Driver-free PostgreSQL DDL schema editor."""

    sql_create_sequence: str = "CREATE SEQUENCE %(sequence)s"
    sql_delete_sequence: str = "DROP SEQUENCE IF EXISTS %(sequence)s CASCADE"
    sql_create_index: str = "CREATE INDEX %(name)s ON %(table)s%(using)s (%(columns)s)%(include)s%(extra)s%(condition)s"
    sql_create_index_concurrently: str = (
        "CREATE INDEX CONCURRENTLY %(name)s ON %(table)s%(using)s (%(columns)s)%(include)s%(extra)s%(condition)s"
    )
    sql_delete_index: str = "DROP INDEX IF EXISTS %(name)s"
    sql_delete_index_concurrently: str = "DROP INDEX CONCURRENTLY IF EXISTS %(name)s"


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django PostgreSQL database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "postgresql"
    display_name: str = "PostgreSQL (Vertebra)"
    Database: Any = SyncDBAPIModule(paramstyle="pyformat")
    SchemaEditorClass = _PostgreSQLSchemaEditor
    client_class = PostgreSQLDatabaseClient
    creation_class = BaseDatabaseCreation
    features_class = _PostgreSQLFeatures
    introspection_class = _PostgreSQLIntrospection
    ops_class = _PostgreSQLOperations
    validation_class = BaseDatabaseValidation

    data_types: dict[str, Any] = {
        "AutoField": "integer",
        "BigAutoField": "bigint",
        "BinaryField": "bytea",
        "BooleanField": "boolean",
        "CharField": _get_varchar_column,
        "DateField": "date",
        "DateTimeField": "timestamp with time zone",
        "DecimalField": _get_decimal_column,
        "DurationField": "interval",
        "FileField": "varchar(%(max_length)s)",
        "FilePathField": "varchar(%(max_length)s)",
        "FloatField": "double precision",
        "IntegerField": "integer",
        "BigIntegerField": "bigint",
        "IPAddressField": "inet",
        "GenericIPAddressField": "inet",
        "JSONField": "jsonb",
        "PositiveBigIntegerField": "bigint",
        "PositiveIntegerField": "integer",
        "PositiveSmallIntegerField": "smallint",
        "SlugField": "varchar(%(max_length)s)",
        "SmallAutoField": "smallint",
        "SmallIntegerField": "smallint",
        "TextField": "text",
        "TimeField": "time",
        "UUIDField": "uuid",
    }
    data_type_check_constraints: dict[str, str] = {
        "PositiveBigIntegerField": '"%(column)s" >= 0',
        "PositiveIntegerField": '"%(column)s" >= 0',
        "PositiveSmallIntegerField": '"%(column)s" >= 0',
    }
    data_types_suffix: dict[str, str] = {
        "AutoField": "GENERATED BY DEFAULT AS IDENTITY",
        "BigAutoField": "GENERATED BY DEFAULT AS IDENTITY",
        "SmallAutoField": "GENERATED BY DEFAULT AS IDENTITY",
    }
    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "= UPPER(%s)",
        "contains": "LIKE %s",
        "icontains": "LIKE UPPER(%s)",
        "regex": "~ %s",
        "iregex": "~* %s",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE %s",
        "endswith": "LIKE %s",
        "istartswith": "LIKE UPPER(%s)",
        "iendswith": "LIKE UPPER(%s)",
    }
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, E'\\', E'\\\\'), E'%%', E'\\%%'), E'_', E'\\_')"
    pattern_ops: dict[str, str] = {
        "contains": "LIKE '%%' || {} || '%%'",
        "icontains": "LIKE '%%' || UPPER({}) || '%%'",
        "startswith": "LIKE {} || '%%'",
        "istartswith": "LIKE UPPER({}) || '%%'",
        "endswith": "LIKE '%%' || {}",
        "iendswith": "LIKE '%%' || UPPER({})",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize PostgreSQL DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    @cached_property
    def pg_version(self) -> int:
        """Return PostgreSQL server_version_num integer (e.g. 160000)."""
        major, minor, *rest = self.get_database_version()
        patch = rest[0] if rest else 0
        return major * 10000 + (minor * 100 if major < 10 else minor) + (patch if major < 10 else 0)

    def get_database_version(self) -> tuple[int, ...]:
        """Query the connected PostgreSQL server version and return ``(major, minor)``."""
        with self.temporary_connection() as cursor:
            cursor.execute("SHOW server_version")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "16.0"
        match = _PG_VERSION_RE.search(version_str)
        if match is None:
            return (16, 0)
        parts = [int(g) for g in match.groups() if g is not None]
        return tuple(parts)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``PostgreSQLConfig`` from Django ``DATABASES`` settings with escaped credentials and options."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            dsn = explicit_dsn.strip()
        else:
            host = str(self.settings_dict.get("HOST") or "localhost")
            port = int(self.settings_dict.get("PORT") or 5432)
            name = str(self.settings_dict.get("NAME") or "postgres")
            user = str(self.settings_dict.get("USER") or "")
            password = str(self.settings_dict.get("PASSWORD") or "")
            quoted_user = quote(user, safe="")
            quoted_password = quote(password, safe="")
            quoted_name = quote(name, safe="")
            auth = f"{quoted_user}:{quoted_password}@" if (user and password) else (f"{quoted_user}@" if user else "")
            if host.startswith("/"):
                dsn = f"postgresql://{auth}/{quoted_name}?{urlencode({'host': host, 'port': str(port)})}"
            else:
                dsn = f"postgresql://{auth}{host}:{port}/{quoted_name}"

        extra_query: dict[str, str] = {}
        for key in _DSN_OPTION_KEYS:
            val = options.get(key)
            if val is not None and str(val) != "":
                extra_query[key] = str(val)
        if extra_query:
            dsn = _merge_dsn_query_params(dsn, extra_query)

        cfg_kwargs: dict[str, Any] = {
            "dsn": dsn,
            "direct_dsn": self.pooler_config.direct_dsn,
            "pooler_mode": cast("PoolerMode", self.pooler_config.pooler_mode),
            "pgbouncer": self.pooler_config.pgbouncer,
            "cloud_sql_instance": self.pooler_config.cloud_sql_instance,
            "alloydb_instance_uri": self.pooler_config.alloydb_instance_uri,
            "broker": self._broker if self._share_pool else None,
        }
        if options.get("application_name"):
            cfg_kwargs["application_name"] = str(options["application_name"])
        if options.get("statement_timeout_ms") is not None:
            cfg_kwargs["statement_timeout_ms"] = int(options["statement_timeout_ms"])
        if options.get("idle_in_transaction_session_timeout_ms") is not None:
            cfg_kwargs["idle_in_transaction_session_timeout_ms"] = int(
                options["idle_in_transaction_session_timeout_ms"]
            )
        session_gucs = dict(options.get("session_gucs") or {})
        time_zone = self.settings_dict.get("TIME_ZONE")
        if time_zone and "TimeZone" not in session_gucs:
            session_gucs["TimeZone"] = str(time_zone)
        if session_gucs:
            cfg_kwargs["session_gucs"] = session_gucs

        cfg = PostgreSQLConfig(**cfg_kwargs)
        return {"config": cfg}

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native SyncDBAPIConnection using PostgreSQLConfig."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DBAPI cursor from the active connection."""
        _ = name
        return self.connection.cursor()

    def _set_autocommit(self, autocommit: bool) -> None:
        """Set autocommit on the underlying connection."""
        with self.wrap_database_errors:
            self.connection.autocommit = autocommit

    def is_usable(self) -> bool:
        """Verify connection liveness with a ping."""
        if self.connection is None or getattr(self.connection, "closed", True):
            return False
        try:
            with self.connection.cursor() as cur:
                cur.execute("SELECT 1")
            return True
        except Exception:
            return False
