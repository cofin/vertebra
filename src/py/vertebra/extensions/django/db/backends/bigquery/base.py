"""Django Google Cloud BigQuery DatabaseWrapper over vertebra.db.dbapi with LeaseBroker."""

import functools
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, cast

from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _NamedFormatCursorWrapper,
)
from vertebra.extensions.django.db.backends.bigquery.introspection import BigQueryIntrospection
from vertebra.extensions.django.db.backends.bigquery.operations import BigQueryOperations
from vertebra.extensions.django.db.backends.bigquery.schema import BigQuerySchemaEditor
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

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
    "BigQueryClient",
    "BigQueryCreation",
    "BigQueryCursorWrapper",
    "BigQueryFeatures",
    "BigQueryValidation",
    "DatabaseWrapper",
)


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
        project_id = options.get("project_id") or settings_dict.get("PROJECT")
        if project_id:
            args.append(f"--project_id={project_id}")
        dataset_id = settings_dict.get("NAME") or options.get("dataset_id")
        if dataset_id:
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
        explicit_name = test_settings.get("NAME")
        if explicit_name:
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
        quoted = self.connection.ops.quote_name(test_database_name)
        with self.connection.cursor() as cursor:
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {quoted}")
        return test_database_name

    def _destroy_test_db(self, test_database_name: str, verbosity: int) -> None:
        _ = verbosity
        quoted = self.connection.ops.quote_name(test_database_name)
        with self.connection.cursor() as cursor:
            cursor.execute(f"DROP SCHEMA IF EXISTS {quoted} CASCADE")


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
    operators: dict[str, str] = {
        "exact": "= %s",
        "iexact": "= UPPER(%s)",
        "contains": "LIKE %s",
        "icontains": "LIKE UPPER(%s)",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE %s",
        "endswith": "LIKE %s",
        "istartswith": "LIKE UPPER(%s)",
        "iendswith": "LIKE UPPER(%s)",
    }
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

        overrides: dict[str, Any] = {"broker": broker}
        project_id = options.get("project_id") or self.settings_dict.get("PROJECT")
        if project_id:
            overrides["project_id"] = str(project_id)
        dataset_id = self.settings_dict.get("NAME") or options.get("dataset_id")
        if dataset_id:
            overrides["dataset_id"] = str(dataset_id)
        if options.get("location"):
            overrides["location"] = str(options["location"])
        if options.get("rest_endpoint"):
            overrides["rest_endpoint"] = str(options["rest_endpoint"])
        if options.get("storage_endpoint"):
            overrides["storage_endpoint"] = str(options["storage_endpoint"])
        if options.get("credentials_path"):
            overrides["credentials_path"] = str(options["credentials_path"])
        if options.get("service_account_key") is not None:
            overrides["service_account_key"] = options["service_account_key"]
        if options.get("quota_project_id"):
            overrides["quota_project_id"] = str(options["quota_project_id"])
        if options.get("impersonate_service_account"):
            overrides["impersonate_service_account"] = str(options["impersonate_service_account"])
        if options.get("access_token"):
            overrides["access_token"] = str(options["access_token"])
        if "use_gcloud_cli" in options and options["use_gcloud_cli"] is not None:
            overrides["use_gcloud_cli"] = bool(options["use_gcloud_cli"])
        if options.get("token_cache") is not None:
            overrides["token_cache"] = options["token_cache"]
        raw_scopes = options.get("scopes")
        if raw_scopes is not None:
            if isinstance(raw_scopes, str):
                overrides["scopes"] = tuple(part.strip() for part in raw_scopes.split(",") if part.strip())
            else:
                overrides["scopes"] = tuple(str(scope) for scope in raw_scopes)
        if options.get("labels") is not None:
            overrides["labels"] = dict(options["labels"])
        if options.get("pool_size") is not None:
            overrides["pool_size"] = int(options["pool_size"])
        if options.get("statement_cache_capacity") is not None:
            overrides["statement_cache_capacity"] = int(options["statement_cache_capacity"])
        if "use_shm_cache" in options and options["use_shm_cache"] is not None:
            overrides["use_shm_cache"] = bool(options["use_shm_cache"])
        if options.get("arrow_compression") is not None:
            compression = str(options["arrow_compression"]).upper()
            if compression not in {"LZ4_FRAME", "ZSTD", "UNSPECIFIED"}:
                msg = (
                    f"Invalid BigQuery arrow_compression {options['arrow_compression']!r}; "
                    "expected 'LZ4_FRAME', 'ZSTD', or 'UNSPECIFIED'"
                )
                raise ImproperConfigurationError(msg)
            overrides["arrow_compression"] = cast("Literal['LZ4_FRAME', 'ZSTD', 'UNSPECIFIED']", compression)
        if options.get("max_read_streams") is not None:
            overrides["max_read_streams"] = int(options["max_read_streams"])
        if options.get("ca_pem") is not None:
            overrides["ca_pem"] = options["ca_pem"]
        if options.get("tls_profile") is not None:
            overrides["tls_profile"] = cast("Literal['compatible', 'strict']", str(options["tls_profile"]))
        if options.get("maximum_bytes_billed") is not None:
            overrides["maximum_bytes_billed"] = int(options["maximum_bytes_billed"])
        if options.get("job_timeout_ms") is not None:
            overrides["job_timeout_ms"] = int(options["job_timeout_ms"])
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
        cfg = conn_params["config"]
        conn = SyncDBAPIConnection(cfg)
        conn.autocommit = True
        return conn

    def create_cursor(self, name: str | None = None) -> Any:
        """Create and return a ``BigQueryCursorWrapper`` translating ``%s`` binds to ``@p0``."""
        _ = name
        if self.connection is None:
            msg = "Database connection is not open"
            raise self.Database.InterfaceError(msg)
        return BigQueryCursorWrapper(self.connection.cursor())


@functools.lru_cache(maxsize=2048)
def _format_to_bigquery(sql: str) -> tuple[str, int]:
    """Translate unquoted ``%s`` placeholders to BigQuery ``@p0``, ``@p1``, ... and unescape ``%%``."""
    if "%" not in sql:
        return sql, 0
    out: list[str] = []
    length = len(sql)
    idx = 0
    arg_index = 0
    while idx < length:
        ch = sql[idx]
        if ch == "-" and idx + 1 < length and sql[idx + 1] == "-":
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
            is_string = quote_ch != "`"
            out.append(quote_ch)
            idx += 1
            while idx < length:
                c = sql[idx]
                if c == "\\" and idx + 1 < length:
                    out.append(c)
                    idx += 1
                    out.append(sql[idx])
                    idx += 1
                    continue
                if c == quote_ch:
                    out.append(c)
                    if is_string and idx + 1 < length and sql[idx + 1] == quote_ch:
                        idx += 1
                        out.append(quote_ch)
                        idx += 1
                        continue
                    idx += 1
                    break
                if is_string and c == "%" and idx + 1 < length and sql[idx + 1] == "%":
                    out.append("%")
                    idx += 2
                    continue
                out.append(c)
                idx += 1
            continue
        if ch == "%" and idx + 1 < length:
            nxt = sql[idx + 1]
            if nxt == "s":
                out.append(f"@p{arg_index}")
                arg_index += 1
                idx += 2
                continue
            if nxt == "%":
                out.append("%")
                idx += 2
                continue
        out.append(ch)
        idx += 1
    return "".join(out), arg_index
