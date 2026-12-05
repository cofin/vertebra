"""Django MySQL DatabaseWrapper over vertebra.db.dbapi with CloudSQLDialer and LeaseBroker."""

from __future__ import annotations

import functools
import re
from functools import cached_property
from typing import TYPE_CHECKING, Any, Self, cast
from urllib.parse import quote

from vertebra.db.adapters.mysql import MySQLConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import DatabaseWrapperMixin
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Mapping

    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.introspection import BaseDatabaseIntrospection, FieldInfo, TableInfo
    from django.db.backends.mysql.client import DatabaseClient as MySQLDatabaseClient
    from django.db.backends.mysql.creation import DatabaseCreation as MySQLDatabaseCreation
    from django.db.backends.mysql.features import DatabaseFeatures as MySQLDatabaseFeatures
    from django.db.backends.mysql.operations import DatabaseOperations as MySQLDatabaseOperations
    from django.db.backends.mysql.schema import DatabaseSchemaEditor as MySQLDatabaseSchemaEditor
    from django.db.backends.mysql.validation import DatabaseValidation as MySQLDatabaseValidation
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    _introspection_mod = ensure_module("django.db.backends.base.introspection", package="django")
    BaseDatabaseIntrospection = _introspection_mod.BaseDatabaseIntrospection
    FieldInfo = _introspection_mod.FieldInfo
    TableInfo = _introspection_mod.TableInfo
    MySQLDatabaseClient = ensure_module("django.db.backends.mysql.client", package="django").DatabaseClient
    MySQLDatabaseCreation = ensure_module("django.db.backends.mysql.creation", package="django").DatabaseCreation
    MySQLDatabaseFeatures = ensure_module("django.db.backends.mysql.features", package="django").DatabaseFeatures
    MySQLDatabaseOperations = ensure_module("django.db.backends.mysql.operations", package="django").DatabaseOperations
    MySQLDatabaseSchemaEditor = ensure_module("django.db.backends.mysql.schema", package="django").DatabaseSchemaEditor
    MySQLDatabaseValidation = ensure_module("django.db.backends.mysql.validation", package="django").DatabaseValidation

__all__ = ("DatabaseWrapper", "MySQLCursorWrapper")

_SERVER_VERSION_RE = re.compile(r"(\d+)\.(\d+)\.(\d+)")


class _MySQLIntrospection(BaseDatabaseIntrospection):
    """Driver-free MySQL schema introspection over SyncDBAPI cursors."""

    data_types_reverse: dict[Any, str] = {
        "tinyint": "SmallIntegerField",
        "smallint": "SmallIntegerField",
        "mediumint": "IntegerField",
        "int": "IntegerField",
        "bigint": "BigIntegerField",
        "float": "FloatField",
        "double": "FloatField",
        "decimal": "DecimalField",
        "char": "CharField",
        "varchar": "CharField",
        "tinytext": "TextField",
        "text": "TextField",
        "mediumtext": "TextField",
        "longtext": "TextField",
        "binary": "BinaryField",
        "varbinary": "BinaryField",
        "tinyblob": "BinaryField",
        "blob": "BinaryField",
        "mediumblob": "BinaryField",
        "longblob": "BinaryField",
        "date": "DateField",
        "datetime": "DateTimeField",
        "timestamp": "DateTimeField",
        "time": "TimeField",
        "json": "JSONField",
    }

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return a list of table and view entries in the active MySQL schema."""
        cursor.execute("SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = DATABASE()")
        type_map = {"BASE TABLE": "t", "VIEW": "v"}
        return [TableInfo(row[0], type_map.get(row[1], "t")) for row in cursor.fetchall()]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` metadata describing columns of ``table_name``."""
        cursor.execute(
            "SELECT column_name, data_type, character_maximum_length, "
            "numeric_precision, numeric_scale, is_nullable, column_default, collation_name "
            "FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = %s "
            "ORDER BY ordinal_position",
            [table_name],
        )
        return [
            FieldInfo(
                name=row[0],
                type_code=cast("Any", str(row[1]).lower() if row[1] is not None else "varchar"),
                display_size=cast("Any", None),
                internal_size=row[2],
                precision=row[3],
                scale=row[4],
                null_ok=str(row[5]).upper() == "YES",
                default=row[6],
                collation=row[7],
            )
            for row in cursor.fetchall()
        ]

    def get_relations(self, cursor: Any, table_name: str) -> dict[str, tuple[str, str]]:
        """Return foreign key mapping ``{column_name: (target_column, target_table)}``."""
        cursor.execute(
            "SELECT column_name, referenced_column_name, referenced_table_name "
            "FROM information_schema.key_column_usage "
            "WHERE table_schema = DATABASE() AND table_name = %s AND referenced_table_name IS NOT NULL",
            [table_name],
        )
        return {row[0]: (row[1], row[2]) for row in cursor.fetchall()}

    def get_primary_key_columns(self, cursor: Any, table_name: str) -> list[str]:
        """Return ordered primary key column names for ``table_name``."""
        cursor.execute(
            "SELECT column_name FROM information_schema.key_column_usage "
            "WHERE table_schema = DATABASE() AND table_name = %s AND constraint_name = 'PRIMARY' "
            "ORDER BY ordinal_position",
            [table_name],
        )
        return [row[0] for row in cursor.fetchall()]

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return primary key, unique, foreign key, and index constraints for ``table_name``."""
        constraints: dict[str, dict[str, Any]] = {}
        cursor.execute(
            "SELECT tc.constraint_name, tc.constraint_type, kcu.column_name, "
            "kcu.referenced_table_name, kcu.referenced_column_name "
            "FROM information_schema.table_constraints tc "
            "LEFT JOIN information_schema.key_column_usage kcu "
            "ON tc.constraint_schema = kcu.constraint_schema "
            "AND tc.table_name = kcu.table_name "
            "AND tc.constraint_name = kcu.constraint_name "
            "WHERE tc.table_schema = DATABASE() AND tc.table_name = %s "
            "ORDER BY tc.constraint_name, kcu.ordinal_position",
            [table_name],
        )
        for name, ctype, col, ref_table, ref_col in cursor.fetchall():
            entry = constraints.setdefault(
                name,
                {
                    "columns": [],
                    "primary_key": ctype == "PRIMARY KEY",
                    "unique": ctype in {"PRIMARY KEY", "UNIQUE"},
                    "foreign_key": (ref_table, ref_col) if ctype == "FOREIGN KEY" and ref_table else None,
                    "check": ctype == "CHECK",
                    "index": ctype in {"PRIMARY KEY", "UNIQUE"},
                    "definition": None,
                    "options": None,
                },
            )
            if col is not None and col not in entry["columns"]:
                entry["columns"].append(col)
        return constraints

    def get_storage_engine(self, cursor: Any, table_name: str) -> str:
        """Return the storage engine name for ``table_name``."""
        cursor.execute(
            "SELECT engine FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = %s",
            [table_name],
        )
        row = cursor.fetchone()
        return str(row[0]) if row and row[0] else "InnoDB"


@functools.lru_cache(maxsize=2048)
def _format_to_qmark(sql: str) -> str:
    """Translate unquoted ``%s`` placeholders to ``?`` and unescape ``%%`` to ``%``, skipping SQL comments."""
    if "%" not in sql:
        return sql
    out: list[str] = []
    length = len(sql)
    idx = 0
    while idx < length:
        ch = sql[idx]
        if (
            ch == "-"
            and idx + 1 < length
            and sql[idx + 1] == "-"
            and (idx + 2 == length or sql[idx + 2] in (" ", "\t", "\r", "\n"))
        ):
            nl = sql.find("\n", idx + 2)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "#":
            nl = sql.find("\n", idx + 1)
            end = length if nl == -1 else nl + 1
            out.append(sql[idx:end])
            idx = end
            continue
        if ch == "/" and idx + 1 < length and sql[idx + 1] == "*":
            close_idx = sql.find("*/", idx + 2)
            end = length if close_idx == -1 else close_idx + 2
            out.append(sql[idx:end])
            idx = end
            continue
        if ch in ("'", '"', "`"):
            quote_ch = ch
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == "\\" and quote_ch != "`" and idx + 1 < length:
                    out.append(c)
                    idx += 1
                    out.append(sql[idx])
                    idx += 1
                    continue
                if c == quote_ch:
                    out.append(c)
                    if idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if c == "%" and quote_ch != "`" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append("?")
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out)


class MySQLCursorWrapper:
    """Cursor wrapper translating Django ``%s`` placeholders to ``?`` outside string literals and comments."""

    def __init__(self, cursor: Any) -> None:
        """Initialize cursor wrapper with underlying DBAPI cursor."""
        self.cursor = cursor

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated placeholders."""
        translated = _format_to_qmark(query) if args is not None else query
        return self.cursor.execute(translated, args or ())

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated placeholders."""
        translated = _format_to_qmark(query)
        return self.cursor.executemany(translated, args)

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute lookup to underlying cursor."""
        return getattr(self.cursor, name)

    def __iter__(self) -> Any:
        """Iterate over result rows."""
        return iter(self.cursor)

    def __enter__(self) -> Self:
        """Enter cursor context."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit cursor context and close cursor."""
        self.cursor.close()


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django MySQL database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "mysql"
    display_name: str = "MySQL (Vertebra)"
    Database: Any = SyncDBAPIModule(paramstyle="format")
    SchemaEditorClass = MySQLDatabaseSchemaEditor
    client_class = MySQLDatabaseClient
    creation_class = MySQLDatabaseCreation
    features_class = MySQLDatabaseFeatures
    introspection_class = _MySQLIntrospection
    ops_class = MySQLDatabaseOperations
    validation_class = MySQLDatabaseValidation

    data_types: dict[str, str] = {
        "AutoField": "integer AUTO_INCREMENT",
        "BigAutoField": "bigint AUTO_INCREMENT",
        "BinaryField": "longblob",
        "BooleanField": "bool",
        "CharField": "varchar(%(max_length)s)",
        "DateField": "date",
        "DateTimeField": "datetime(6)",
        "DecimalField": "numeric(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "bigint",
        "FileField": "varchar(%(max_length)s)",
        "FilePathField": "varchar(%(max_length)s)",
        "FloatField": "double precision",
        "IntegerField": "integer",
        "BigIntegerField": "bigint",
        "IPAddressField": "char(15)",
        "GenericIPAddressField": "char(39)",
        "JSONField": "json",
        "PositiveBigIntegerField": "bigint UNSIGNED",
        "PositiveIntegerField": "integer UNSIGNED",
        "PositiveSmallIntegerField": "smallint UNSIGNED",
        "SlugField": "varchar(%(max_length)s)",
        "SmallAutoField": "smallint AUTO_INCREMENT",
        "SmallIntegerField": "smallint",
        "TextField": "longtext",
        "TimeField": "time(6)",
        "UUIDField": "char(32)",
    }

    _limited_data_types: tuple[str, ...] = (
        "tinyblob",
        "blob",
        "mediumblob",
        "longblob",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
        "json",
    )

    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "LIKE %s",
        "contains": "LIKE BINARY %s",
        "icontains": "LIKE %s",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE BINARY %s",
        "endswith": "LIKE BINARY %s",
        "istartswith": "LIKE %s",
        "iendswith": "LIKE %s",
    }

    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, '\\', '\\\\'), '%%', '\%%'), '_', '\_')"
    pattern_ops: dict[str, str] = {
        "contains": "LIKE BINARY CONCAT('%%', {}, '%%')",
        "icontains": "LIKE CONCAT('%%', {}, '%%')",
        "startswith": "LIKE BINARY CONCAT({}, '%%')",
        "istartswith": "LIKE CONCAT({}, '%%')",
        "endswith": "LIKE BINARY CONCAT('%%', {})",
        "iendswith": "LIKE CONCAT('%%', {})",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize MySQL DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``MySQLConfig`` from Django ``DATABASES`` settings with escaped credentials and options."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        raw_host = str(self.settings_dict.get("HOST") or "localhost")
        is_unix = raw_host.startswith("/")
        host = "localhost" if is_unix else raw_host
        unix_socket = raw_host if is_unix else options.get("unix_socket")
        port = int(self.settings_dict.get("PORT") or 3306)
        name = str(self.settings_dict.get("NAME") or "")
        user = str(self.settings_dict.get("USER") or "")
        password = str(self.settings_dict.get("PASSWORD") or "")
        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            dsn = explicit_dsn.strip()
        else:
            quoted_user = quote(user, safe="")
            quoted_password = quote(password, safe="")
            quoted_name = quote(name, safe="")
            auth = f"{quoted_user}:{quoted_password}@" if (user and password) else (f"{quoted_user}@" if user else "")
            dsn = f"mysql://{auth}{host}:{port}/{quoted_name}"

        cfg_kwargs: dict[str, Any] = {
            "dsn": dsn,
            "host": host,
            "port": port,
            "user": user or "root",
            "password": password,
            "database": name or "vertebra",
            "unix_socket": str(unix_socket) if unix_socket else None,
            "cloud_sql_instance": self.pooler_config.cloud_sql_instance,
            "broker": self._broker if self._share_pool else None,
        }
        ssl_mode = options.get("ssl_mode") or options.get("sslmode")
        if ssl_mode is not None:
            cfg_kwargs["ssl_mode"] = str(ssl_mode)
        ssl_ca = options.get("ssl_ca") or options.get("sslrootcert")
        if ssl_ca is not None:
            cfg_kwargs["ssl_ca"] = str(ssl_ca)
        if options.get("ssl_cert") is not None:
            cfg_kwargs["ssl_cert"] = str(options["ssl_cert"])
        if options.get("ssl_key") is not None:
            cfg_kwargs["ssl_key"] = str(options["ssl_key"])
        if options.get("connect_timeout") is not None:
            cfg_kwargs["connect_timeout"] = float(options["connect_timeout"])
        if options.get("read_timeout") is not None:
            cfg_kwargs["read_timeout"] = float(options["read_timeout"])
        if options.get("write_timeout") is not None:
            cfg_kwargs["write_timeout"] = float(options["write_timeout"])
        if options.get("charset"):
            cfg_kwargs["charset"] = str(options["charset"])
        if options.get("init_command"):
            cfg_kwargs["init_command"] = str(options["init_command"])

        cfg = MySQLConfig(**cfg_kwargs)
        return {"config": cfg}

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native SyncDBAPIConnection using MySQLConfig."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DBAPI cursor translating %s to ? placeholders."""
        _ = name
        return MySQLCursorWrapper(self.connection.cursor())

    def get_database_version(self) -> tuple[int, ...]:
        """Query the connected MySQL/MariaDB server version and parse ``(major, minor, patch)``."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT VERSION()")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else ""
        match = _SERVER_VERSION_RE.search(version_str)
        if match is None:
            msg = f"Unable to determine MySQL version from version string {version_str!r}"
            raise ValueError(msg)
        return tuple(int(part) for part in match.groups())

    @cached_property
    def mysql_server_data(self) -> dict[str, Any]:
        """Fetch MySQL server session variables used by Django feature flags."""
        with self.temporary_connection() as cursor:
            cursor.execute(
                "SELECT VERSION(), @@sql_mode, @@default_storage_engine, "
                "@@sql_auto_is_null, @@lower_case_table_names, "
                "CONVERT_TZ('2001-01-01 01:00:00', 'UTC', 'UTC') IS NOT NULL"
            )
            row = cursor.fetchone()
        if not row:
            return {
                "version": "",
                "sql_mode": "",
                "default_storage_engine": "InnoDB",
                "sql_auto_is_null": False,
                "lower_case_table_names": False,
                "has_zoneinfo_database": False,
            }
        return {
            "version": row[0],
            "sql_mode": row[1],
            "default_storage_engine": row[2],
            "sql_auto_is_null": bool(row[3]),
            "lower_case_table_names": bool(row[4]),
            "has_zoneinfo_database": bool(row[5]),
        }

    @cached_property
    def mysql_server_info(self) -> str:
        """Return the raw server version string from ``mysql_server_data``."""
        return str(self.mysql_server_data["version"])

    @cached_property
    def mysql_version(self) -> tuple[int, ...]:
        """Return the parsed ``(major, minor, patch)`` server version tuple."""
        return self.get_database_version()

    @cached_property
    def mysql_is_mariadb(self) -> bool:
        """Return True when the connected server reports MariaDB."""
        return "mariadb" in self.mysql_server_info.lower()

    @cached_property
    def sql_mode(self) -> set[str]:
        """Return active SQL modes reported by the MySQL server."""
        raw_mode = self.mysql_server_data["sql_mode"]
        return set(str(raw_mode).split(",") if raw_mode else ())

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
