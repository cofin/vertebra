"""Django DuckDB DatabaseWrapper over vertebra.db.dbapi with embedded DuckDBConfig."""

import functools
import re
from collections.abc import Iterable, Mapping, Sequence
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any

from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _FormatCursorWrapper,
    translate_format_placeholders,
)
from vertebra.extensions.django.db.backends.duckdb.introspection import DuckDBIntrospection
from vertebra.extensions.django.db.backends.duckdb.operations import DuckDBOperations
from vertebra.extensions.django.db.backends.duckdb.schema import DuckDBSchemaEditor
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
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
    "DuckDBClient",
    "DuckDBCreation",
    "DuckDBCursorWrapper",
    "DuckDBFeatures",
    "DuckDBValidation",
)

_DUCKDB_VERSION_RE = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")


class DuckDBCursorWrapper(_FormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to ``?`` outside quotes and comments."""

    __slots__ = ()

    def execute(self, query: str, args: Any = None) -> Any:
        """Execute query with translated ``?`` placeholders when parameters are supplied."""
        if args is None:
            return self.cursor.execute(query)
        translated = _format_to_qmark(query)
        return self.cursor.execute(translated, args)

    def executemany(self, query: str, args: Any) -> Any:
        """Execute multiple parameter sets with translated ``?`` placeholders."""
        translated = _format_to_qmark(query)
        return self.cursor.executemany(translated, args)


class DuckDBClient(BaseDatabaseClient):
    """DuckDB CLI client wrapper for ``manage.py dbshell``."""

    executable_name: str | None = "duckdb"

    @classmethod
    def settings_to_cmd_args_env(
        cls,
        settings_dict: Mapping[str, Any],
        parameters: Iterable[str],
    ) -> tuple[list[str], dict[str, str] | None]:
        """Build ``duckdb`` CLI arguments for ``settings_dict``."""
        args = [cls.executable_name or "duckdb"]
        db_name = str(settings_dict.get("NAME") or "")
        if db_name and db_name != ":memory:":
            args.append(db_name)
        args.extend(parameters)
        return args, None


class DuckDBValidation(BaseDatabaseValidation):
    """DuckDB backend validation hooks."""


class DuckDBCreation(BaseDatabaseCreation):
    """DuckDB test database lifecycle manager for ``:memory:`` and file-backed databases."""

    def _get_test_db_name(self) -> str:
        """Resolve the DuckDB test database path, defaulting to ``:memory:`` when unset."""
        test_settings = self.connection.settings_dict.get("TEST") or {}
        if test_settings.get("NAME"):
            return str(test_settings["NAME"])
        db_name = str(self.connection.settings_dict.get("NAME") or ":memory:")
        if db_name == ":memory:":
            return ":memory:"
        db_path = Path(db_name)
        return str(db_path.with_name(f"test_{db_path.name}"))

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        """Prepare a ``:memory:`` or file-backed DuckDB test database without running ``CREATE DATABASE``."""
        _ = verbosity
        test_database_name = str(self._get_test_db_name() or ":memory:")
        if test_database_name == ":memory:":
            return ":memory:"
        db_path = Path(test_database_name)
        if db_path.exists() and not keepdb and autoclobber:
            db_path.unlink(missing_ok=True)
            Path(f"{test_database_name}.wal").unlink(missing_ok=True)
        if not db_path.parent.exists():
            db_path.parent.mkdir(parents=True, exist_ok=True)
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        """Remove a file-backed DuckDB test database and any WAL sidecar."""
        _ = verbosity
        if not test_database_name or test_database_name == ":memory:":
            return
        Path(test_database_name).unlink(missing_ok=True)
        Path(f"{test_database_name}.wal").unlink(missing_ok=True)


class DuckDBFeatures(BaseDatabaseFeatures):
    """DuckDB database capability flags for Django ORM compilation and execution."""

    uses_savepoints: bool = True
    can_release_savepoints: bool = True
    can_return_columns_from_insert: bool = True
    can_return_rows_from_bulk_insert: bool = True
    has_native_uuid_field: bool = True
    has_native_json_field: bool = True
    has_native_duration_field: bool = True
    supports_paramstyle_pyformat: bool = False
    requires_literal_defaults: bool = True
    supports_on_delete_db_cascade: bool = False
    supports_on_delete_db_default: bool = False
    supports_on_delete_db_null: bool = False

    @cached_property
    def supports_transactions(self) -> bool:
        """DuckDB supports transactional DML and savepoints."""
        return True


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django DuckDB database wrapper backed by Vertebra ``SyncDBAPIConnection`` and ``DuckDBConfig``."""

    vendor: str = "duckdb"
    display_name: str = "DuckDB (Vertebra)"
    driver_scheme: str = "duckdb"
    Database: Any = SyncDBAPIModule(paramstyle="qmark")
    SchemaEditorClass = DuckDBSchemaEditor
    client_class = DuckDBClient
    creation_class = DuckDBCreation
    features_class = DuckDBFeatures
    introspection_class = DuckDBIntrospection
    ops_class = DuckDBOperations
    validation_class = DuckDBValidation

    data_types: dict[str, str] = {
        "AutoField": "integer",
        "BigAutoField": "bigint",
        "SmallAutoField": "smallint",
        "IntegerField": "integer",
        "BigIntegerField": "bigint",
        "SmallIntegerField": "smallint",
        "PositiveIntegerField": "integer",
        "PositiveBigIntegerField": "bigint",
        "PositiveSmallIntegerField": "smallint",
        "BooleanField": "boolean",
        "CharField": "varchar",
        "FileField": "varchar",
        "FilePathField": "varchar",
        "SlugField": "varchar",
        "TextField": "varchar",
        "BinaryField": "blob",
        "DateField": "date",
        "DateTimeField": "timestamp",
        "TimeField": "time",
        "DecimalField": "decimal(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "interval",
        "FloatField": "double",
        "IPAddressField": "varchar",
        "GenericIPAddressField": "varchar",
        "JSONField": "json",
        "UUIDField": "uuid",
    }
    data_type_check_constraints: dict[str, str] = {
        "PositiveBigIntegerField": '"%(column)s" >= 0',
        "PositiveIntegerField": '"%(column)s" >= 0',
        "PositiveSmallIntegerField": '"%(column)s" >= 0',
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
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_')"
    pattern_ops: dict[str, str] = {
        "contains": r"LIKE '%%' || {} || '%%' ESCAPE '\'",
        "icontains": r"LIKE '%%' || UPPER({}) || '%%' ESCAPE '\'",
        "startswith": r"LIKE {} || '%%' ESCAPE '\'",
        "istartswith": r"LIKE UPPER({}) || '%%' ESCAPE '\'",
        "endswith": r"LIKE '%%' || {} ESCAPE '\'",
        "iendswith": r"LIKE '%%' || UPPER({}) ESCAPE '\'",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize DuckDB DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)

    def get_database_version(self) -> tuple[int, ...]:
        """Query the embedded DuckDB engine version via ``SELECT version()``."""
        with self.temporary_connection() as cursor:
            cursor.execute("SELECT version()")
            row = cursor.fetchone()
        version_str = str(row[0]) if row and row[0] is not None else "1.0.0"
        match = _DUCKDB_VERSION_RE.search(version_str)
        if match is None:
            return (1, 0, 0)
        return tuple(int(group) for group in match.groups() if group is not None)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``DuckDBConfig`` from Django ``NAME`` and ``OPTIONS``."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        cfg_kwargs: dict[str, Any] = {
            "broker": options.get("broker") if "broker" in options else (self._broker if self._share_pool else None),
        }
        if options.get("memory_limit_mb") is not None:
            cfg_kwargs["memory_limit_mb"] = int(options["memory_limit_mb"])
        if options.get("threads") is not None:
            cfg_kwargs["threads"] = int(options["threads"])
        if options.get("temp_directory") is not None:
            cfg_kwargs["temp_directory"] = str(options["temp_directory"])
        if options.get("read_only") is not None:
            cfg_kwargs["read_only"] = bool(options["read_only"])
        if options.get("parquet_metadata_cache") is not None:
            cfg_kwargs["parquet_metadata_cache"] = bool(options["parquet_metadata_cache"])
        if options.get("httpfs_connection_caching") is not None:
            cfg_kwargs["httpfs_connection_caching"] = bool(options["httpfs_connection_caching"])
        if options.get("enable_http_metadata_cache") is not None:
            cfg_kwargs["enable_http_metadata_cache"] = bool(options["enable_http_metadata_cache"])
        if options.get("secrets") is not None:
            raw_secrets = options["secrets"]
            cfg_kwargs["secrets"] = tuple(raw_secrets) if isinstance(raw_secrets, Sequence) else (raw_secrets,)
        if options.get("extensions") is not None:
            raw_extensions = options["extensions"]
            cfg_kwargs["extensions"] = (raw_extensions,) if isinstance(raw_extensions, str) else tuple(raw_extensions)
        if options.get("init_statements") is not None:
            raw_init = options["init_statements"]
            cfg_kwargs["init_statements"] = (raw_init,) if isinstance(raw_init, str) else tuple(raw_init)
        if options.get("config") is not None:
            cfg_kwargs["config"] = {str(k): str(v) for k, v in dict(options["config"]).items()}

        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            cfg = DuckDBConfig.from_url(explicit_dsn.strip(), **cfg_kwargs)
        else:
            db_path = str(self.settings_dict.get("NAME") or ":memory:")
            cfg = DuckDBConfig(path=db_path, database=db_path, **cfg_kwargs)
        return {"config": cfg}

    def get_new_connection(self, conn_params: Mapping[str, Any]) -> SyncDBAPIConnection:
        """Open a native ``SyncDBAPIConnection`` using ``DuckDBConfig``."""
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> DuckDBCursorWrapper:
        """Create and return a ``DuckDBCursorWrapper`` around the active DBAPI cursor."""
        _ = name
        if self.connection is None:
            msg = "Database connection is not open"
            raise self.Database.InterfaceError(msg)
        return DuckDBCursorWrapper(self.connection.cursor())


@functools.lru_cache(maxsize=2048)
def _format_to_qmark(sql: str) -> str:
    """Translate Django ``%s`` placeholders to DuckDB ``?`` outside quotes and comments."""
    translated, _ = translate_format_placeholders(
        sql,
        placeholder="?",
        string_quotes=("'",),
        identifier_quotes=('"',),
        backslash_escape=False,
    )
    return translated
