"""Django Google Cloud BigQuery DatabaseWrapper over vertebra.db.dbapi with LeaseBroker."""

import functools
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _NamedFormatCursorWrapper,
    translate_format_placeholders,
)
from vertebra.extensions.django.db.backends._common import (
    STANDARD_OPERATORS,
    BaseDatabaseClient,
    BaseDatabaseCreation,
    BaseDatabaseFeatures,
    BaseDatabaseValidation,
    BaseDatabaseWrapper,
    extract_typed_options,
)
from vertebra.extensions.django.db.backends.bigquery.introspection import BigQueryIntrospection
from vertebra.extensions.django.db.backends.bigquery.operations import BigQueryOperations
from vertebra.extensions.django.db.backends.bigquery.schema import BigQuerySchemaEditor
from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

__all__ = (
    "BigQueryClient",
    "BigQueryCreation",
    "BigQueryCursorWrapper",
    "BigQueryFeatures",
    "BigQueryValidation",
    "DatabaseWrapper",
)

_BQ_STR_TRUTHY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "location",
        "rest_endpoint",
        "storage_endpoint",
        "credentials_path",
        "quota_project_id",
        "impersonate_service_account",
        "access_token",
    }
)
_BQ_OPTION_CONVERTERS: Final[dict[str, "Callable[[Any], Any] | None"]] = {
    "location": str,
    "rest_endpoint": str,
    "storage_endpoint": str,
    "credentials_path": str,
    "service_account_key": None,
    "quota_project_id": str,
    "impersonate_service_account": str,
    "access_token": str,
    "use_gcloud_cli": bool,
    "token_cache": None,
    "labels": dict,
    "pool_size": int,
    "statement_cache_capacity": int,
    "use_shm_cache": bool,
    "max_read_streams": int,
    "ca_pem": None,
    "tls_profile": lambda v: cast("Literal['compatible', 'strict']", str(v)),
    "maximum_bytes_billed": int,
    "job_timeout_ms": int,
}


class BigQueryCursorWrapper(_NamedFormatCursorWrapper):
    """Cursor wrapper translating Django ``%s`` placeholders to BigQuery ``@p0`` named binds."""

    __slots__ = ()

    _param_prefix = "p"

    def _translate_sql(self, query: str) -> tuple[str, int]:
        return _format_to_bigquery(query)


class BigQueryClient(BaseDatabaseClient):
    """BigQuery CLI client integration using ``bq``."""

    executable_name: str | None = "bq"

    @classmethod
    def settings_to_cmd_args_env(
        cls,
        settings_dict: dict[str, Any],
        parameters: "Iterable[str]",
    ) -> tuple[list[str], dict[str, str] | None]:
        """Build ``bq query`` CLI arguments and optional environment overrides."""
        options = dict(settings_dict.get("OPTIONS") or {})
        args: list[str] = [cls.executable_name or "bq", "query", "--use_legacy_sql=false"]
        if project_id := (options.get("project_id") or settings_dict.get("PROJECT")):
            args.append(f"--project_id={project_id}")
        if dataset_id := (settings_dict.get("NAME") or options.get("dataset_id")):
            args.append(f"--dataset_id={dataset_id}")
        if options.get("location"):
            args.append(f"--location={options['location']}")
        args.extend(parameters)
        return args, None


class BigQueryValidation(BaseDatabaseValidation):
    """BigQuery model field validation."""


class BigQueryCreation(BaseDatabaseCreation):
    """BigQuery test dataset creation and teardown via ``CREATE SCHEMA`` / ``DROP SCHEMA``."""

    def _get_test_db_name(self) -> str:
        """Return the test dataset name, preserving any ``project.dataset`` prefix."""
        test_settings = self.connection.settings_dict.get("TEST") or {}
        if explicit_name := test_settings.get("NAME"):
            return str(explicit_name)
        base_name = str(self.connection.settings_dict.get("NAME") or "").strip()
        if not base_name:
            return "test_bigquery"
        if "." in base_name:
            project, dataset = base_name.rsplit(".", 1)
            return f"{project}.test_{dataset}"
        return f"test_{base_name}"

    def _create_test_db(self, verbosity: int, autoclobber: bool, keepdb: bool = False) -> str:
        _ = (verbosity, autoclobber, keepdb)
        test_database_name = self._get_test_db_name()
        with self.connection.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {self.connection.ops.quote_name(test_database_name)}")
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        _ = verbosity
        with self.connection.cursor() as cursor:
            cursor.execute(f"DROP SCHEMA IF EXISTS {self.connection.ops.quote_name(test_database_name)} CASCADE")


class BigQueryFeatures(BaseDatabaseFeatures):
    """BigQuery database capability flags for Django."""

    can_rollback_ddl: bool = False
    implied_column_null: bool = True
    uses_savepoints: bool = False
    supports_foreign_keys: bool = False
    can_create_inline_fk: bool = False
    supports_check_constraints: bool = False
    supports_column_check_constraints: bool = False
    supports_table_check_constraints: bool = False
    can_introspect_check_constraints: bool = False
    requires_literal_defaults: bool = True
    can_return_columns_from_insert: bool = False
    can_return_rows_from_bulk_insert: bool = False
    has_native_json_field: bool = True
    supports_over_clause: bool = True
    supports_paramstyle_pyformat: bool = False
    supports_atomic_references_rename: bool = False

    @cached_property
    def supports_transactions(self) -> bool:
        """BigQuery does not support Django-managed multi-statement transactions."""
        return False


class DatabaseWrapper(DatabaseWrapperMixin, BaseDatabaseWrapper):
    """Django Google Cloud BigQuery database wrapper backed by Vertebra native driver and LeaseBroker."""

    vendor: str = "bigquery"
    display_name: str = "BigQuery (Vertebra)"
    driver_scheme: str = "bigquery"
    Database: Any = SyncDBAPIModule(paramstyle="named")
    SchemaEditorClass = BigQuerySchemaEditor
    client_class = BigQueryClient
    creation_class = BigQueryCreation
    features_class = BigQueryFeatures
    introspection_class = BigQueryIntrospection
    ops_class = BigQueryOperations
    validation_class = BigQueryValidation

    data_types: dict[str, Any] = {
        "AutoField": "INT64",
        "BigAutoField": "INT64",
        "SmallAutoField": "INT64",
        "IntegerField": "INT64",
        "BigIntegerField": "INT64",
        "SmallIntegerField": "INT64",
        "PositiveIntegerField": "INT64",
        "PositiveBigIntegerField": "INT64",
        "PositiveSmallIntegerField": "INT64",
        "BooleanField": "BOOL",
        "CharField": "STRING",
        "FileField": "STRING",
        "FilePathField": "STRING",
        "SlugField": "STRING",
        "TextField": "STRING",
        "BinaryField": "BYTES",
        "DateField": "DATE",
        "DateTimeField": "TIMESTAMP",
        "TimeField": "TIME",
        "DecimalField": "NUMERIC",
        "DurationField": "INT64",
        "FloatField": "FLOAT64",
        "IPAddressField": "STRING",
        "GenericIPAddressField": "STRING",
        "JSONField": "JSON",
        "UUIDField": "STRING",
    }
    operators: dict[str, str] = dict(STANDARD_OPERATORS)
    pattern_esc: str = r"REPLACE(REPLACE(REPLACE({}, '\\', '\\\\'), '%%', '\\%%'), '_', '\\_')"
    pattern_ops: dict[str, str] = {
        "contains": "LIKE CONCAT('%%', {}, '%%')",
        "icontains": "LIKE CONCAT('%%', UPPER({}), '%%')",
        "startswith": "LIKE CONCAT({}, '%%')",
        "istartswith": "LIKE CONCAT(UPPER({}), '%%')",
        "endswith": "LIKE CONCAT('%%', {})",
        "iendswith": "LIKE CONCAT('%%', UPPER({}))",
    }

    def __init__(self, settings_dict: dict[str, Any], alias: str = "default") -> None:
        """Initialize BigQuery DatabaseWrapper with settings dictionary and alias."""
        BaseDatabaseWrapper.__init__(self, settings_dict, alias=alias)
        DatabaseWrapperMixin.__init__(self, settings_dict, alias=alias)
        self.settings_dict.setdefault("TEST", {"NAME": None})

    def get_database_version(self) -> tuple[int, ...]:
        """Return BigQuery REST API v2 version tuple ``(2, 0)``."""
        return (2, 0)

    def get_connection_params(self) -> dict[str, Any]:
        """Build ``BigQueryConfig`` from Django ``DATABASES`` settings, preserving the shared broker."""
        options = dict(self.settings_dict.get("OPTIONS") or {})
        dsn = str(options.get("dsn") or "").strip()
        broker = options.get("broker") if "broker" in options else (self._broker if self._share_pool else None)

        overrides: dict[str, Any] = {
            "broker": broker,
            **extract_typed_options(options, _BQ_OPTION_CONVERTERS, truthy_only=_BQ_STR_TRUTHY_KEYS),
        }
        if project_id := (options.get("project_id") or self.settings_dict.get("PROJECT")):
            overrides["project_id"] = str(project_id)
        if dataset_id := (self.settings_dict.get("NAME") or options.get("dataset_id")):
            overrides["dataset_id"] = str(dataset_id)
        if (raw_scopes := options.get("scopes")) is not None:
            overrides["scopes"] = (
                tuple(part.strip() for part in raw_scopes.split(",") if part.strip())
                if isinstance(raw_scopes, str)
                else tuple(str(scope) for scope in raw_scopes)
            )
        if options.get("arrow_compression") is not None:
            compression = str(options["arrow_compression"]).upper()
            if compression not in {"LZ4_FRAME", "ZSTD", "UNSPECIFIED"}:
                msg = (
                    f"Invalid BigQuery arrow_compression {options['arrow_compression']!r}; "
                    "expected 'LZ4_FRAME', 'ZSTD', or 'UNSPECIFIED'"
                )
                raise ImproperConfigurationError(msg)
            overrides["arrow_compression"] = cast("Literal['LZ4_FRAME', 'ZSTD', 'UNSPECIFIED']", compression)
        if options.get("priority") is not None:
            prio = str(options["priority"]).upper()
            if prio not in {"INTERACTIVE", "BATCH"}:
                msg = f"Invalid BigQuery priority {options['priority']!r}; expected 'INTERACTIVE' or 'BATCH'"
                raise ImproperConfigurationError(msg)
            overrides["priority"] = cast("Literal['INTERACTIVE', 'BATCH']", prio)

        cfg = BigQueryConfig.from_dsn(dsn, **overrides) if dsn else BigQueryConfig(**overrides)
        return {"config": cfg}

    def get_new_connection(self, conn_params: "Mapping[str, Any]") -> SyncDBAPIConnection:
        """Open a native ``SyncDBAPIConnection`` using ``BigQueryConfig``."""
        conn = SyncDBAPIConnection(conn_params["config"])
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a ``BigQueryCursorWrapper`` translating ``%s`` binds to ``@p0``."""
        _ = name
        return BigQueryCursorWrapper(self._open_cursor())


@functools.lru_cache(maxsize=2048)
def _format_to_bigquery(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to BigQuery ``@p0``, ``@p1``, ... and unescape ``%%``."""
    return translate_format_placeholders(
        sql,
        placeholder="@p",
        indexed=True,
        allow_hash_comment=True,
        string_quotes=("'", '"'),
        identifier_quotes=("`",),
        triple_quotes=True,
        backslash_escape=True,
        backslash_escape_identifiers=True,
    )
