"""Django DuckDB DatabaseWrapper over vertebra.db.dbapi with embedded DuckDBConfig."""

import functools
import re
from collections.abc import Iterable, Mapping, Sequence
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.dbapi import SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _QmarkFormatCursorWrapper,
    translate_format_placeholders,
)
from vertebra.extensions.django.db.backends._common import (
    LIKE_ESCAPE_OPERATORS,
    BaseDatabaseClient,
    BaseDatabaseCreation,
    BaseDatabaseFeatures,
    BaseDatabaseValidation,
    BaseDatabaseWrapper,
    extract_typed_options,
)
from vertebra.extensions.django.db.backends.duckdb.introspection import DuckDBIntrospection
from vertebra.extensions.django.db.backends.duckdb.operations import DuckDBOperations
from vertebra.extensions.django.db.backends.duckdb.schema import DuckDBSchemaEditor

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "DatabaseWrapper",
    "DuckDBClient",
    "DuckDBCreation",
    "DuckDBCursorWrapper",
    "DuckDBFeatures",
    "DuckDBValidation",
)

_DUCKDB_VERSION_RE: Final[re.Pattern[str]] = re.compile(r"(\d+)\.(\d+)(?:\.(\d+))?")
_DUCKDB_OPTION_CONVERTERS: Final[dict[str, "Callable[[Any], Any] | None"]] = {
    "memory_limit_mb": int,
    "threads": int,
    "temp_directory": str,
    "read_only": bool,
    "parquet_metadata_cache": bool,
    "httpfs_connection_caching": bool,
    "enable_http_metadata_cache": bool,
    "secrets": lambda raw: tuple(raw) if isinstance(raw, Sequence) else (raw,),
    "extensions": lambda raw: (raw,) if isinstance(raw, str) else tuple(raw),
    "init_statements": lambda raw: (raw,) if isinstance(raw, str) else tuple(raw),
    "config": lambda raw: {str(k): str(v) for k, v in dict(raw).items()},
}


class DuckDBCursorWrapper(_QmarkFormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to ``?`` outside quotes and comments."""

    __slots__ = ()

    def _translate_sql(self, query: str) -> str:
        return _format_to_qmark(query)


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
    operators: dict[str, str] = dict(LIKE_ESCAPE_OPERATORS)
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
        return (1, 0, 0) if match is None else tuple(int(group) for group in match.groups() if group is not None)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``DuckDBConfig`` from Django ``NAME`` and ``OPTIONS``."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        cfg_kwargs: dict[str, Any] = {
            "broker": options.get("broker") if "broker" in options else (self._broker if self._share_pool else None),
            **extract_typed_options(options, _DUCKDB_OPTION_CONVERTERS),
        }
        explicit_dsn = options.get("dsn")
        if isinstance(explicit_dsn, str) and explicit_dsn.strip():
            cfg = DuckDBConfig.from_url(explicit_dsn.strip(), **cfg_kwargs)
        else:
            db_path = str(self.settings_dict.get("NAME") or ":memory:")
            cfg = DuckDBConfig(path=db_path, database=db_path, **cfg_kwargs)
        return {"config": cfg}

    def create_cursor(self, name: str | None = None) -> DuckDBCursorWrapper:
        """Create and return a ``DuckDBCursorWrapper`` around the active DBAPI cursor."""
        _ = name
        return DuckDBCursorWrapper(self._open_cursor())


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
