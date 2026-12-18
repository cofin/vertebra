"""Django SQL Server (MSSQL) DatabaseWrapper over vertebra.db.dbapi."""

import functools
import re
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final

from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import DatabaseWrapperMixin, _FormatCursorWrapper
from vertebra.extensions.django.db.backends.mssql.introspection import MSSQLIntrospection
from vertebra.extensions.django.db.backends.mssql.operations import MSSQLOperations
from vertebra.extensions.django.db.backends.mssql.schema import MSSQLSchemaEditor
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Mapping

    from django.db.backends.base.base import BaseDatabaseWrapper
    from django.db.backends.base.client import BaseDatabaseClient
    from django.db.backends.base.creation import BaseDatabaseCreation
    from django.db.backends.base.features import BaseDatabaseFeatures
    from django.db.backends.base.validation import BaseDatabaseValidation
else:
    BaseDatabaseWrapper = ensure_module("django.db.backends.base.base", package="django").BaseDatabaseWrapper
    BaseDatabaseClient = ensure_module("django.db.backends.base.client", package="django").BaseDatabaseClient
    BaseDatabaseCreation = ensure_module("django.db.backends.base.creation", package="django").BaseDatabaseCreation
    BaseDatabaseFeatures = ensure_module("django.db.backends.base.features", package="django").BaseDatabaseFeatures
    BaseDatabaseValidation = ensure_module(
        "django.db.backends.base.validation", package="django"
    ).BaseDatabaseValidation

__all__ = (
    "DatabaseWrapper",
    "MSSQLClient",
    "MSSQLCreation",
    "MSSQLCursorWrapper",
    "MSSQLFeatures",
    "MSSQLValidation",
)

_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?(?:\.(\d+))?")
_DIRECT_OPTION_KEYS: Final[tuple[str, ...]] = (
    "instance_name",
    "encryption",
    "trust_server_certificate",
    "ca_pem",
    "client_cert_pem",
    "client_key_pem",
    "server_name",
    "tls_profile",
    "read_only_intent",
    "cloud_sql_instance",
    "cloudsql_ip_type",
    "cloudsql_auth_type",
    "cloudsql_proxy_addr",
    "application_name",
    "connect_timeout_ms",
    "query_timeout_ms",
    "token_provider",
    "aad_token",
    "tenant_id",
    "client_id",
    "client_secret",
    "federated_token_file",
    "authority_host",
    "token_endpoint",
    "imds_endpoint",
    "scope",
    "fedauth",
    "authentication",
)


class MSSQLCursorWrapper(_FormatCursorWrapper):
    """Slotted DB-API cursor wrapper translating Django ``%s`` placeholders to ``?`` for SQL Server."""

    __slots__ = ()

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute a SQL statement, translating ``%s`` to ``?`` and ``%%`` to ``%`` when parameterized."""
        if args is None:
            return self.cursor.execute(query)
        return self.cursor.execute(_format_to_qmark_mssql(query), args)

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with ``%s`` translated to ``?``."""
        return self.cursor.executemany(_format_to_qmark_mssql(query), args)


class MSSQLClient(BaseDatabaseClient):
    """Django database client wrapper targeting ``sqlcmd``."""

    executable_name: str | None = "sqlcmd"


class MSSQLValidation(BaseDatabaseValidation):
    """Django field validation hooks for SQL Server."""


class MSSQLCreation(BaseDatabaseCreation):
    """Django test database creation and teardown for SQL Server."""

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        """Create the test database using T-SQL ``CREATE DATABASE [name]``."""
        _ = (verbosity, autoclobber, keepdb)
        creation: Any = self
        test_database_name = str(creation._get_test_db_name())
        quoted = self.connection.ops.quote_name(test_database_name)
        with creation._nodb_cursor() as cursor:
            cursor.execute(f"CREATE DATABASE {quoted}")
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        """Drop the test database after closing active sessions with ``SINGLE_USER`` rollback."""
        _ = verbosity
        creation: Any = self
        quoted = self.connection.ops.quote_name(test_database_name)
        with creation._nodb_cursor() as cursor:
            cursor.execute(f"ALTER DATABASE {quoted} SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            cursor.execute(f"DROP DATABASE {quoted}")


class MSSQLFeatures(BaseDatabaseFeatures):
    """Driver-free SQL Server capability flags."""

    uses_savepoints: bool = True
    can_release_savepoints: bool = False
    can_rollback_ddl: bool = True
    minimum_database_version: tuple[int, ...] | None = (16,)
    supports_sequence_reset: bool = False
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = False
    has_native_uuid_field: bool = True
    has_select_for_update: bool = False
    max_query_params: int | None = 2100
    requires_literal_defaults: bool = True
    supports_ignore_conflicts: bool = False
    supports_over_clause: bool = True
    supports_paramstyle_pyformat: bool = False
    supports_nullable_unique_constraints: bool = False
    supports_partially_nullable_unique_constraints: bool = False
    supports_order_by_nulls_modifier: bool = False
    supports_functions_in_partial_indexes: bool = False
    supports_expression_indexes: bool = False
    supports_comparing_boolean_expr: bool = False
    supports_json_field_contains: bool = False
    supports_json_negative_indexing: bool = False
    supports_tuple_lookups: bool = False
    supports_tuple_comparison_against_subquery: bool = False

    @cached_property
    def supports_boolean_expr_in_select_clause(self) -> bool:
        """SQL Server requires CASE expressions instead of bare boolean predicates in SELECT clauses."""
        return False

    @cached_property
    def supports_transactions(self) -> bool:
        """SQL Server supports transactional DDL and DML."""
        return True


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django SQL Server database wrapper backed by Vertebra native TDS 7.4 driver."""

    vendor: str = "mssql"
    display_name: str = "SQL Server (Vertebra)"
    driver_scheme: str = "mssql"
    Database: Any = SyncDBAPIModule(paramstyle="qmark")
    client_class = MSSQLClient
    creation_class = MSSQLCreation
    features_class = MSSQLFeatures
    introspection_class = MSSQLIntrospection
    ops_class = MSSQLOperations
    validation_class = MSSQLValidation
    SchemaEditorClass = MSSQLSchemaEditor

    data_types: dict[str, Any] = {
        "AutoField": "int",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "IntegerField": "int",
        "BigIntegerField": "bigint",
        "SmallIntegerField": "smallint",
        "PositiveIntegerField": "int",
        "PositiveBigIntegerField": "bigint",
        "PositiveSmallIntegerField": "smallint",
        "BooleanField": "bit",
        "CharField": "nvarchar(%(max_length)s)",
        "FileField": "nvarchar(%(max_length)s)",
        "FilePathField": "nvarchar(%(max_length)s)",
        "SlugField": "nvarchar(%(max_length)s)",
        "TextField": "nvarchar(max)",
        "BinaryField": "varbinary(max)",
        "DateField": "date",
        "DateTimeField": "datetime2",
        "TimeField": "time",
        "DecimalField": "numeric(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "bigint",
        "FloatField": "double precision",
        "IPAddressField": "nvarchar(15)",
        "GenericIPAddressField": "nvarchar(39)",
        "JSONField": "nvarchar(max)",
        "UUIDField": "uniqueidentifier",
    }
    data_type_check_constraints: dict[str, str] = {
        "PositiveIntegerField": "[%(column)s] >= 0",
        "PositiveBigIntegerField": "[%(column)s] >= 0",
        "PositiveSmallIntegerField": "[%(column)s] >= 0",
    }
    data_types_suffix: dict[str, str] = {
        "AutoField": "IDENTITY (1, 1)",
        "BigAutoField": "IDENTITY (1, 1)",
        "SmallAutoField": "IDENTITY (1, 1)",
    }
    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "= UPPER(%s)",
        "contains": r"LIKE %s ESCAPE '\'",
        "icontains": r"LIKE UPPER(%s) ESCAPE '\'",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": r"LIKE %s ESCAPE '\'",
        "endswith": r"LIKE %s ESCAPE '\'",
        "istartswith": r"LIKE UPPER(%s) ESCAPE '\'",
        "iendswith": r"LIKE UPPER(%s) ESCAPE '\'",
    }
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_'), '[', '\[')"
    pattern_ops: dict[str, str] = {
        "contains": r"LIKE '%%' + {} + '%%' ESCAPE '\'",
        "icontains": r"LIKE '%%' + UPPER({}) + '%%' ESCAPE '\'",
        "startswith": r"LIKE {} + '%%' ESCAPE '\'",
        "istartswith": r"LIKE UPPER({}) + '%%' ESCAPE '\'",
        "endswith": r"LIKE '%%' + {} ESCAPE '\'",
        "iendswith": r"LIKE '%%' + UPPER({}) ESCAPE '\'",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize SQL Server DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``MSSQLConfig`` from Django ``DATABASES`` settings, TLS, Cloud SQL, and Entra options."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        overrides: dict[str, Any] = {}
        for key in _DIRECT_OPTION_KEYS:
            if key in options and options[key] is not None:
                overrides[key] = options[key]
        if "broker" in options:
            overrides["broker"] = options["broker"]
        elif self._share_pool:
            overrides["broker"] = self._broker
        if self.pooler_config.cloud_sql_instance and "cloud_sql_instance" not in overrides:
            overrides["cloud_sql_instance"] = self.pooler_config.cloud_sql_instance

        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            cfg = MSSQLConfig.from_url(explicit_dsn.strip(), **overrides)
            return {"config": cfg}

        host = str(self.settings_dict.get("HOST") or "127.0.0.1")
        raw_port = self.settings_dict.get("PORT")
        port = int(raw_port) if raw_port not in (None, "") else None
        database = str(self.settings_dict.get("NAME") or "master")
        user = str(self.settings_dict.get("USER") or "sa")
        password = str(self.settings_dict.get("PASSWORD") or "")

        cfg_kwargs: dict[str, Any] = {
            "host": host,
            "port": port,
            "database": database,
            "user": user,
            "password": password,
            **overrides,
        }
        cfg = MSSQLConfig._resolve_driver_config(None, cfg_kwargs)
        return {"config": cfg}

    def get_new_connection(self, conn_params: "Mapping[str, Any]") -> SyncDBAPIConnection:
        """Open an isolated native ``SyncDBAPIConnection`` using ``MSSQLConfig`` and its configured broker."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg, share_pool=False, broker=cfg.broker)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a DB-API cursor translating Django ``%s`` binds to SQL Server ``?`` binds."""
        _ = name
        if self.connection is None:
            msg = "Database connection is not open"
            raise self.Database.InterfaceError(msg)
        return MSSQLCursorWrapper(self.connection.cursor())

    def get_database_version(self) -> tuple[int, ...]:
        """Query the connected SQL Server ``ProductVersion`` and return a version tuple."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT CAST(SERVERPROPERTY('ProductVersion') AS VARCHAR(64))")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "16.0"
        match = _VERSION_RE.search(version_str)
        if match is None:
            return (16, 0)
        return tuple(int(group) for group in match.groups() if group is not None)


@functools.lru_cache(maxsize=2048)
def _format_to_qmark_mssql(sql: str) -> str:
    """Translate unquoted ``%s`` to ``?`` and ``%%`` to ``%``, skipping strings, ``[...]``/``"..."`` identifiers, and comments."""
    if "%" not in sql:
        return sql
    out: list[str] = []
    length = len(sql)
    idx = 0
    while idx < length:
        ch = sql[idx]
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
            nl = sql.find("\n", idx + 2)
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
        if ch == "'":
            out.append(ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == "'":
                    out.append(c)
                    if idx + 1 < length and sql[idx + 1] == "'":
                        out.append("'")
                        idx += 2
                        continue
                    idx += 1
                    break
                if c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "[":
            out.append(ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                out.append(c)
                if c == "]":
                    if idx + 1 < length and sql[idx + 1] == "]":
                        out.append("]")
                        idx += 2
                        continue
                    idx += 1
                    break
                idx += 1
            continue
        if ch == '"':
            out.append(ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                out.append(c)
                if c == '"':
                    if idx + 1 < length and sql[idx + 1] == '"':
                        out.append('"')
                        idx += 2
                        continue
                    idx += 1
                    break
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
