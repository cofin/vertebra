"""Django Google Cloud BigQuery DatabaseWrapper, introspection, operations, and schema editor."""

import functools
import re
from functools import cached_property
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.adapters.bigquery.core import BigQueryTableIdentifier
from vertebra.db.dbapi import SyncDBAPIModule
from vertebra.extensions.django.db.backends import (
    DatabaseWrapperMixin,
    _NamedFormatCursorWrapper,
    translate_format_placeholders,
)
from vertebra.extensions.django.db.backends._common import (
    MAX_INT64,
    STANDARD_OPERATORS,
    BaseDatabaseClient,
    BaseDatabaseCreation,
    BaseDatabaseFeatures,
    BaseDatabaseIntrospection,
    BaseDatabaseOperations,
    BaseDatabaseSchemaEditor,
    BaseDatabaseValidation,
    BaseDatabaseWrapper,
    FieldInfo,
    NotSupportedError,
    TableInfo,
    build_field_info,
    extract_primary_key_columns,
    extract_typed_options,
    make_constraint_entry,
    quote_backtick,
    quote_sql_literal,
    render_lookup_cast,
)
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

__all__ = (
    "BigQueryClient",
    "BigQueryCreation",
    "BigQueryCursorWrapper",
    "BigQueryFeatures",
    "BigQueryIntrospection",
    "BigQueryOperations",
    "BigQuerySchemaEditor",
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
_VALID_SQL_PART_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Z_]+$")
_EXTRACT_PART_MAP: Final[dict[str, str]] = {
    "year": "YEAR",
    "iso_year": "ISOYEAR",
    "quarter": "QUARTER",
    "month": "MONTH",
    "week": "ISOWEEK",
    "day": "DAY",
    "week_day": "DAYOFWEEK",
    "hour": "HOUR",
    "minute": "MINUTE",
    "second": "SECOND",
}
_ALLOWED_EXTRACT_PARTS: Final[frozenset[str]] = frozenset(
    {*_EXTRACT_PART_MAP.values(), "MICROSECOND", "MILLISECOND", "DAYOFYEAR", "WEEK"}
)
_TRUNC_PART_MAP: Final[dict[str, str]] = {
    "year": "YEAR",
    "iso_year": "ISOYEAR",
    "quarter": "QUARTER",
    "month": "MONTH",
    "week": "WEEK(MONDAY)",
    "day": "DAY",
    "hour": "HOUR",
    "minute": "MINUTE",
    "second": "SECOND",
    "millisecond": "MILLISECOND",
    "microsecond": "MICROSECOND",
}
_ALLOWED_TRUNC_PARTS: Final[frozenset[str]] = frozenset({*_TRUNC_PART_MAP.values(), "WEEK", "ISOWEEK"})


class BigQueryIntrospection(BaseDatabaseIntrospection):
    """BigQuery schema introspection querying dataset-scoped ``INFORMATION_SCHEMA`` views."""

    data_types_reverse: dict[Any, str] = {
        "INT64": "BigIntegerField",
        "INTEGER": "BigIntegerField",
        "FLOAT64": "FloatField",
        "FLOAT": "FloatField",
        "NUMERIC": "DecimalField",
        "BIGNUMERIC": "DecimalField",
        "BOOL": "BooleanField",
        "BOOLEAN": "BooleanField",
        "STRING": "TextField",
        "BYTES": "BinaryField",
        "DATE": "DateField",
        "DATETIME": "DateTimeField",
        "TIME": "TimeField",
        "TIMESTAMP": "DateTimeField",
        "JSON": "JSONField",
        "ARRAY": "JSONField",
        "STRUCT": "JSONField",
        "GEOGRAPHY": "TextField",
    }

    def get_table_list(self, cursor: Any) -> list[TableInfo]:
        """Return tables and views in the configured BigQuery dataset."""
        prefix = self._dataset_prefix()
        cursor.execute(f"SELECT table_name, table_type FROM {prefix}.INFORMATION_SCHEMA.TABLES ORDER BY table_name")
        return [
            TableInfo(row[0], "v" if str(row[1]).upper() in {"VIEW", "MATERIALIZED VIEW"} else "t")
            for row in cursor.fetchall()
        ]

    def get_table_description(self, cursor: Any, table_name: str) -> list[FieldInfo]:
        """Return ``FieldInfo`` column descriptors for ``table_name``."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT column_name, data_type, is_nullable, column_default "
            f"FROM {prefix}.INFORMATION_SCHEMA.COLUMNS "
            f"WHERE table_name = %s ORDER BY ordinal_position",
            [table_name],
        )
        return [
            build_field_info(
                name=row[0],
                type_code=str(row[1]).split("(", 1)[0].split("<", 1)[0].strip().upper(),
                null_ok=row[2] if isinstance(row[2], bool) else str(row[2]).upper() == "YES",
                default=row[3],
            )
            for row in cursor.fetchall()
        ]

    def get_sequences(self, cursor: Any, table_name: str, table_fields: "Iterable[Any]" = ()) -> list[Any]:
        """Return an empty list because BigQuery has no auto-increment sequences."""
        _ = (cursor, table_name, table_fields)
        return []

    def get_relations(self, cursor: Any, table_name: str) -> Any:
        """Return foreign key relations as ``{col: (ref_col, ref_table, None)}`` 3-tuples."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT kcu.column_name, ccu.column_name, ccu.table_name "
            f"FROM {prefix}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            f"JOIN {prefix}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            f"ON tc.constraint_name = kcu.constraint_name AND tc.constraint_schema = kcu.constraint_schema "
            f"JOIN {prefix}.INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            f"ON tc.constraint_name = ccu.constraint_name AND tc.constraint_schema = ccu.constraint_schema "
            f"WHERE tc.table_name = %s AND tc.constraint_type = 'FOREIGN KEY'",
            [table_name],
        )
        return {row[0]: (row[1], row[2], None) for row in cursor.fetchall()}

    def get_constraints(self, cursor: Any, table_name: str) -> dict[str, Any]:
        """Return ``PRIMARY KEY`` and ``FOREIGN KEY`` constraint metadata for ``table_name``."""
        prefix = self._dataset_prefix()
        cursor.execute(
            f"SELECT tc.constraint_name, tc.constraint_type, kcu.column_name, ccu.table_name, ccu.column_name "
            f"FROM {prefix}.INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
            f"LEFT JOIN {prefix}.INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu "
            f"ON tc.constraint_name = kcu.constraint_name AND tc.constraint_schema = kcu.constraint_schema "
            f"AND tc.table_name = kcu.table_name "
            f"LEFT JOIN {prefix}.INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu "
            f"ON tc.constraint_name = ccu.constraint_name AND tc.constraint_schema = ccu.constraint_schema "
            f"AND tc.constraint_type = 'FOREIGN KEY' "
            f"WHERE tc.table_name = %s ORDER BY tc.constraint_name, kcu.ordinal_position",
            [table_name],
        )
        constraints: dict[str, dict[str, Any]] = {}
        for row in cursor.fetchall():
            name, kind_raw, col_name = row[0], str(row[1]).upper(), row[2]
            ref_table = row[3] if len(row) > 3 else None
            ref_col = row[4] if len(row) > 4 else None
            entry = constraints.get(name)
            if entry is None:
                fk = (ref_table, ref_col) if kind_raw == "FOREIGN KEY" and ref_table and ref_col else None
                entry = make_constraint_entry(
                    primary_key=kind_raw == "PRIMARY KEY",
                    unique=kind_raw in {"PRIMARY KEY", "UNIQUE"},
                    foreign_key=fk,
                    check=kind_raw == "CHECK",
                )
                constraints[name] = entry
            if col_name is not None and col_name not in entry["columns"]:
                entry["columns"].append(col_name)
        return constraints

    def _dataset_prefix(self) -> str:
        """Resolve and validate the backtick-quoted dataset prefix for ``INFORMATION_SCHEMA`` queries."""
        options = dict(self.connection.settings_dict.get("OPTIONS") or {})
        raw_dataset = str(self.connection.settings_dict.get("NAME") or options.get("dataset_id") or "").strip()
        raw_project = str(options.get("project_id") or self.connection.settings_dict.get("PROJECT") or "").strip()
        dsn = str(options.get("dsn") or "").strip()
        if dsn and (not raw_dataset or not raw_project):
            cfg = BigQueryConfig.from_dsn(dsn)
            if not raw_dataset:
                raw_dataset = str(cfg.effective_dataset_id() or "").strip()
            if not raw_project:
                try:
                    raw_project = cfg.effective_project_id()
                except ImproperConfigurationError:
                    raw_project = ""
        if not raw_dataset:
            msg = "BigQuery introspection requires a dataset_id in DATABASES['NAME'], OPTIONS['dataset_id'], or OPTIONS['dsn']"
            raise ImproperConfigurationError(msg)
        if "." in raw_dataset:
            parts = BigQueryTableIdentifier.parse_parts(f"{raw_dataset}._table", field_name="dataset_id")
            if len(parts) != 3:
                msg = f"Invalid BigQuery dataset identifier: {raw_dataset!r}"
                raise ValueError(msg)
            return f"`{parts[0]}`.`{parts[1]}`"
        validate_identifier(raw_dataset, "dataset_id", allow_dots=False, allow_hyphens=False)
        if raw_project:
            parts = BigQueryTableIdentifier.parse_parts(f"{raw_project}.{raw_dataset}._table", field_name="dataset_id")
            return f"`{parts[0]}`.`{parts[1]}`"
        return f"`{raw_dataset}`"


class BigQueryOperations(BaseDatabaseOperations):
    """GoogleSQL operations for the Django BigQuery backend."""

    compiler_module: str = "django.db.models.sql.compiler"
    cast_char_field_without_max_length: str = "STRING"
    cast_data_types: dict[str, str] = {
        "AutoField": "INT64",
        "BigAutoField": "INT64",
        "SmallAutoField": "INT64",
        "TextField": "STRING",
        "CharField": "STRING",
    }

    def max_name_length(self) -> int:
        """Return BigQuery column and identifier length limit (300 characters)."""
        return 300

    def quote_name(self, name: str) -> str:
        """Backtick-quote a BigQuery identifier, preserving qualified ``dataset.table`` references."""
        return quote_backtick(name, allow_dotted=True)

    def no_limit_value(self) -> str | None:
        """Return ``None`` so unbounded BigQuery queries omit ``LIMIT``."""
        return None

    def limit_offset_sql(self, low_mark: int, high_mark: int | None) -> str:
        """Render BigQuery ``LIMIT`` and ``OFFSET`` clauses."""
        if high_mark is not None:
            limit = max(0, high_mark - low_mark)
            return f"LIMIT {limit} OFFSET {low_mark}" if low_mark else f"LIMIT {limit}"
        return f"LIMIT {MAX_INT64} OFFSET {low_mark}" if low_mark else ""

    def last_insert_id(self, cursor: Any, table_name: str, pk_name: str) -> Any:
        """Return ``None`` because BigQuery does not provide auto-increment insert IDs."""
        _ = (cursor, table_name, pk_name)
        return None

    def date_extract_sql(self, lookup_type: str, sql: str, params: "Sequence[Any]") -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``EXTRACT(<part> FROM <expr>)`` for date lookups."""
        if lookup_type.lower() == "iso_week_day":
            return f"MOD(EXTRACT(DAYOFWEEK FROM {sql}) + 5, 7) + 1", tuple(params)
        return f"EXTRACT({_resolve_extract_part(lookup_type)} FROM {sql})", tuple(params)

    def datetime_extract_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render timezone-aware GoogleSQL ``EXTRACT(<part> FROM <expr> AT TIME ZONE %s)``."""
        target = f"{sql} AT TIME ZONE %s" if tzname else sql
        out_params = (*params, tzname) if tzname else tuple(params)
        return self.date_extract_sql(lookup_type, target, out_params)

    def datetime_cast_date_sql(
        self, sql: str, params: "Sequence[Any]", tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``DATE(<expr>[, <tz>])`` cast."""
        return (f"DATE({sql}, %s)", (*params, tzname)) if tzname else (f"DATE({sql})", tuple(params))

    def datetime_cast_time_sql(
        self, sql: str, params: "Sequence[Any]", tzname: str | None
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``TIME(<expr>[, <tz>])`` cast."""
        return (f"TIME({sql}, %s)", (*params, tzname)) if tzname else (f"TIME({sql})", tuple(params))

    def date_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Render GoogleSQL ``DATE_TRUNC`` or timezone-aware ``DATE(TIMESTAMP_TRUNC(...))``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"DATE(TIMESTAMP_TRUNC({sql}, {part}, %s), %s)", (*params, tzname, tzname)
        return f"DATE_TRUNC({sql}, {part})", tuple(params)

    def datetime_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None,
    ) -> Any:
        """Render GoogleSQL ``TIMESTAMP_TRUNC(<expr>, <part>[, <tz>])``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"TIMESTAMP_TRUNC({sql}, {part}, %s)", (*params, tzname)
        return f"TIMESTAMP_TRUNC({sql}, {part})", tuple(params)

    def time_trunc_sql(
        self,
        lookup_type: str,
        sql: str,
        params: "Sequence[Any]",
        tzname: str | None = None,
    ) -> Any:
        """Render GoogleSQL ``TIME_TRUNC`` or timezone-aware ``TIME(TIMESTAMP_TRUNC(...))``."""
        part = _resolve_trunc_part(lookup_type)
        if tzname:
            return f"TIME(TIMESTAMP_TRUNC({sql}, {part}, %s), %s)", (*params, tzname, tzname)
        return f"TIME_TRUNC({sql}, {part})", tuple(params)

    def regex_lookup(self, lookup_type: str) -> str:
        """Render GoogleSQL ``REGEXP_CONTAINS`` expressions for ``regex`` and ``iregex`` lookups."""
        return "REGEXP_CONTAINS(%s, CONCAT('(?i)', %s))" if lookup_type == "iregex" else "REGEXP_CONTAINS(%s, %s)"

    def sql_flush(
        self,
        style: Any,
        tables: "Sequence[str]",
        *,
        reset_sequences: bool = False,
        allow_cascade: bool = False,
    ) -> list[str]:
        """Generate BigQuery ``TRUNCATE TABLE`` statements for ``tables``."""
        _ = (reset_sequences, allow_cascade)
        return [f"{style.SQL_KEYWORD('TRUNCATE TABLE')} {style.SQL_FIELD(self.quote_name(table))};" for table in tables]

    def format_for_duration_arithmetic(self, sql: str) -> str:
        """Format microsecond duration expressions for GoogleSQL interval arithmetic."""
        return f"INTERVAL {sql} MICROSECOND"

    def fk_on_delete_sql(self, operation: Any) -> str:
        """Return empty string because BigQuery does not enforce ``ON DELETE`` actions."""
        _ = operation
        return ""

    def prep_for_iexact_query(self, x: str) -> str:
        """Return value unchanged for case-insensitive exact lookups."""
        return x

    def lookup_cast(self, lookup_type: str, internal_type: str | None = None) -> str:
        """Cast non-string columns to ``STRING`` and uppercase values for case-insensitive lookups."""
        return render_lookup_cast(lookup_type, internal_type, cast_type="STRING")


class BigQuerySchemaEditor(BaseDatabaseSchemaEditor):
    """BigQuery DDL schema editor emitting table-level ``NOT ENFORCED`` PKs and omitting unsupported DDL."""

    sql_create_table: str = "CREATE TABLE %(table)s (%(definition)s)"
    sql_pk_constraint: str = "PRIMARY KEY (%(columns)s) NOT ENFORCED"
    sql_delete_table: str = "DROP TABLE IF EXISTS %(table)s"
    sql_create_column: str = "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"
    sql_alter_column_type: str = "ALTER COLUMN %(column)s SET DATA TYPE %(type)s"
    sql_alter_column_null: str = "ALTER COLUMN %(column)s DROP NOT NULL"
    sql_alter_column_not_null: Any = None
    sql_delete_column: str = "ALTER TABLE %(table)s DROP COLUMN %(column)s"
    sql_create_fk: Any = None
    sql_delete_fk: Any = None
    sql_create_index: Any = None
    sql_delete_index: Any = None
    sql_create_unique: Any = None
    sql_delete_unique: Any = None

    def execute(self, sql: Any, params: Any = ()) -> None:
        """Execute ``sql`` via ``BaseDatabaseSchemaEditor.execute``, skipping empty or ``None`` DDL."""
        if sql is None or (hasattr(sql, "template") and sql.template is None) or not str(sql).strip():
            return
        super().execute(sql, params)

    def table_sql(self, model: Any) -> tuple[str, list[Any]]:
        """Render GoogleSQL ``CREATE TABLE`` with table-level ``PRIMARY KEY (<cols>) NOT ENFORCED``."""
        sql, params = super().table_sql(model)
        pk_columns = extract_primary_key_columns(model)
        if pk_columns:
            pk_clause = self._pk_constraint_sql(pk_columns)
            if pk_clause not in sql:
                if sql.endswith("()"):
                    sql = f"{sql[:-1]}{pk_clause})"
                elif sql.endswith(")"):
                    sql = f"{sql[:-1]}, {pk_clause})"
        return sql, params

    def add_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index creation on BigQuery."""
        _ = (model, index)

    def create_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index creation on BigQuery."""
        _ = (model, index)

    def remove_index(self, model: Any, index: Any) -> None:
        """Skip traditional B-tree index removal on BigQuery."""
        _ = (model, index)

    def quote_value(self, value: Any) -> str:
        """Quote a Python literal value for GoogleSQL DDL statements."""
        return quote_sql_literal(value, mode="googlesql")

    def prepare_default(self, value: Any) -> str:
        """Format a column default value as a GoogleSQL literal."""
        return self.quote_value(value)

    def _pk_constraint_sql(self, columns: "Iterable[str]") -> str:
        return self.sql_pk_constraint % {"columns": ", ".join(self.quote_name(column) for column in columns)}

    def _iter_column_sql(
        self,
        column_db_type: str,
        params: list[Any],
        model: Any,
        field: Any,
        field_db_params: dict[str, Any],
        include_default: bool,
    ) -> Any:
        for part in cast("Any", super())._iter_column_sql(
            column_db_type,
            params,
            model,
            field,
            field_db_params,
            include_default,
        ):
            if part not in {"PRIMARY KEY", "UNIQUE"}:
                yield part

    def _create_fk_sql(self, model: Any, field: Any, suffix: str) -> Any:
        _ = (model, field, suffix)

    def _delete_fk_sql(self, model: Any, name: str) -> Any:
        _ = (model, name)

    def _create_index_sql(self, model: Any, *args: Any, **kwargs: Any) -> Any:
        _ = (model, args, kwargs)

    def _delete_index_sql(self, model: Any, name: str, sql: str | None = None) -> Any:
        _ = (model, name, sql)

    def _create_unique_sql(self, model: Any, fields: Any, *args: Any, **kwargs: Any) -> Any:
        _ = (model, fields, args, kwargs)

    def _delete_unique_sql(self, model: Any, name: str, *args: Any, **kwargs: Any) -> Any:
        _ = (model, name, args, kwargs)

    def _model_indexes_sql(self, model: Any) -> list[Any]:
        _ = model
        return []

    def _field_indexes_sql(self, model: Any, field: Any) -> list[Any]:
        _ = (model, field)
        return []

    def _alter_column_null_sql(self, model: Any, old_field: Any, new_field: Any) -> tuple[str, list[Any]]:
        _ = (model, old_field)
        if not new_field.null:
            msg = "BigQuery does not support adding NOT NULL constraints to existing columns"
            raise NotSupportedError(msg)
        return self.sql_alter_column_null % {"column": self.quote_name(new_field.column)}, []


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


def _resolve_extract_part(lookup_type: str) -> str:
    part = _EXTRACT_PART_MAP.get(lookup_type.lower(), lookup_type.upper())
    if part not in _ALLOWED_EXTRACT_PARTS or not _VALID_SQL_PART_RE.fullmatch(part):
        msg = f"Invalid lookup type: {lookup_type!r}"
        raise ValueError(msg)
    return part


def _resolve_trunc_part(lookup_type: str) -> str:
    part = _TRUNC_PART_MAP.get(lookup_type.lower(), lookup_type.upper())
    if part not in _ALLOWED_TRUNC_PARTS:
        msg = f"Invalid lookup type: {lookup_type!r}"
        raise ValueError(msg)
    return part
