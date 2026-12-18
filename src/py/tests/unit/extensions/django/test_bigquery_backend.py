"""Offline unit tests for the Django Google Cloud BigQuery database backend."""

from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import django
import pytest
from django.conf import settings
from django.core.management.color import no_style
from django.db import models
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.backends.ddl_references import Statement
from django.db.utils import NotSupportedError

from vertebra._vertebra import LeaseBroker
from vertebra.db.adapters.bigquery.config import BigQueryConfig
from vertebra.db.dbapi import SyncDBAPIModule
from vertebra.extensions.django.db.backends.bigquery import DatabaseWrapper
from vertebra.extensions.django.db.backends.bigquery.base import (
    BigQueryClient,
    BigQueryCreation,
    BigQueryCursorWrapper,
    BigQueryFeatures,
    BigQueryValidation,
    _format_to_bigquery,
)
from vertebra.extensions.django.db.backends.bigquery.introspection import BigQueryIntrospection
from vertebra.extensions.django.db.backends.bigquery.operations import BigQueryOperations
from vertebra.extensions.django.db.backends.bigquery.schema import BigQuerySchemaEditor
from vertebra.typing import ImproperConfigurationError

if not settings.configured:
    settings.configure(
        INSTALLED_APPS=[
            "vertebra.extensions.django",
        ],
        TASKS={
            "default": {
                "BACKEND": "vertebra.extensions.django.tasks.TaskBackend",
            }
        },
    )
    django.setup()


class _RecordingCursor:
    """Offline DBAPI cursor double recording executed SQL and returning scripted rows."""

    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.executemany_calls: list[tuple[str, Any]] = []
        self._rows: list[tuple[Any, ...]] = list(rows or [])
        self.closed: bool = False

    def execute(self, query: str, args: Any = None) -> None:
        self.executed.append((query, args))

    def executemany(self, query: str, args: Any) -> None:
        self.executemany_calls.append((query, list(args)))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> "_RecordingCursor":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


class _RecordingConnection:
    """Offline DBAPI connection double returning a shared recording cursor."""

    def __init__(self, cursor: _RecordingCursor) -> None:
        self._cursor = cursor
        self.autocommit: bool = True
        self.closed: bool = False

    def cursor(self) -> _RecordingCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def _make_wrapper(**overrides: Any) -> DatabaseWrapper:
    """Build an offline BigQuery DatabaseWrapper using local endpoints and placeholder credentials."""
    base_settings: dict[str, Any] = {
        "PROJECT": "analytics-proj",
        "NAME": "warehouse_ds",
        "OPTIONS": {
            "location": "EU",
            "rest_endpoint": "http://127.0.0.1:19050",
            "storage_endpoint": "http://127.0.0.1:19051",
            "access_token": "test-token-placeholder",
        },
    }
    base_settings.update(overrides)
    return DatabaseWrapper(base_settings)


def test_bigquery_wrapper_config_mapping_and_broker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify BigQueryConfig mapping from DATABASES settings, DSN overrides, and broker sharing."""
    wrapper = _make_wrapper(
        OPTIONS={
            "location": "EU",
            "quota_project_id": "billing-proj",
            "rest_endpoint": "http://127.0.0.1:19050",
            "storage_endpoint": "http://127.0.0.1:19051",
            "access_token": "test-token-placeholder",
            "maximum_bytes_billed": 5_000_000,
            "job_timeout_ms": 15_000,
            "priority": "BATCH",
            "share_pool": True,
        }
    )
    assert isinstance(wrapper, BaseDatabaseWrapper)
    assert wrapper.vendor == "bigquery"
    assert wrapper.display_name == "BigQuery (Vertebra)"
    assert wrapper.driver_scheme == "bigquery"
    assert wrapper.get_database_version() == (2, 0)
    assert wrapper.client_class is BigQueryClient
    assert wrapper.creation_class is BigQueryCreation
    assert wrapper.features_class is BigQueryFeatures
    assert wrapper.introspection_class is BigQueryIntrospection
    assert wrapper.ops_class is BigQueryOperations
    assert wrapper.validation_class is BigQueryValidation
    assert wrapper.SchemaEditorClass is BigQuerySchemaEditor

    params = wrapper.get_connection_params()
    cfg = params["config"]
    assert isinstance(cfg, BigQueryConfig)
    assert cfg.project_id == "analytics-proj"
    assert cfg.dataset_id == "warehouse_ds"
    assert cfg.location == "EU"
    assert cfg.quota_project_id == "billing-proj"
    assert cfg.rest_endpoint == "http://127.0.0.1:19050"
    assert cfg.storage_endpoint == "http://127.0.0.1:19051"
    assert cfg.access_token == "test-token-placeholder"
    assert cfg.maximum_bytes_billed == 5_000_000
    assert cfg.job_timeout_ms == 15_000
    assert cfg.priority == "BATCH"
    assert cfg.broker is wrapper.broker

    isolated_wrapper = DatabaseWrapper(
        {
            "NAME": "",
            "OPTIONS": {
                "dsn": "bigquery://dsn-proj/dsn_ds?location=US&rest_endpoint=http://127.0.0.1:19060",
                "access_token": "test-token-placeholder",
                "share_pool": False,
            },
        }
    )
    isolated_cfg = isolated_wrapper.get_connection_params()["config"]
    assert isolated_cfg.project_id == "dsn-proj"
    assert isolated_cfg.dataset_id == "dsn_ds"
    assert isolated_cfg.location == "US"
    assert isolated_cfg.rest_endpoint == "http://127.0.0.1:19060"
    assert isolated_cfg.broker is None

    created_configs: list[BigQueryConfig] = []

    class _FakeSyncDBAPIConnection:
        def __init__(self, config: BigQueryConfig) -> None:
            created_configs.append(config)
            self.autocommit = False
            self.closed = False

        def cursor(self) -> _RecordingCursor:
            return _RecordingCursor()

    monkeypatch.setattr(
        "vertebra.extensions.django.db.backends.bigquery.base.SyncDBAPIConnection",
        _FakeSyncDBAPIConnection,
    )
    conn = wrapper.get_new_connection(params)
    assert conn.autocommit is True
    assert created_configs == [cfg]

    with pytest.raises(wrapper.Database.InterfaceError):
        wrapper.create_cursor()

    raw_cursor = _RecordingCursor()
    wrapper.connection = cast("Any", _RecordingConnection(raw_cursor))
    cursor = wrapper.create_cursor()
    assert isinstance(cursor, BigQueryCursorWrapper)

    assert isinstance(wrapper.creation, BigQueryCreation)
    test_db_name = wrapper.creation._create_test_db(verbosity=0, autoclobber=True)
    assert test_db_name == "test_warehouse_ds"
    wrapper.creation._destroy_test_db(test_db_name, verbosity=0)
    assert raw_cursor.executed[0][0] == "CREATE SCHEMA IF NOT EXISTS `test_warehouse_ds`"
    assert raw_cursor.executed[1][0] == "DROP SCHEMA IF EXISTS `test_warehouse_ds` CASCADE"
    assert isinstance(wrapper.Database, SyncDBAPIModule)
    assert wrapper.Database.paramstyle == "named"

    custom_broker = LeaseBroker(pool_size=4)
    explicit_broker_wrapper = _make_wrapper(OPTIONS={"broker": custom_broker, "share_pool": False})
    assert explicit_broker_wrapper.get_connection_params()["config"].broker is custom_broker

    none_broker_wrapper = _make_wrapper(OPTIONS={"broker": None, "share_pool": True})
    assert none_broker_wrapper.get_connection_params()["config"].broker is None

    bad_prio_wrapper = _make_wrapper(OPTIONS={"priority": "URGENT"})
    with pytest.raises(ImproperConfigurationError, match="priority"):
        bad_prio_wrapper.get_connection_params()

    bad_comp_wrapper = _make_wrapper(OPTIONS={"arrow_compression": "GZIP"})
    with pytest.raises(ImproperConfigurationError, match="arrow_compression"):
        bad_comp_wrapper.get_connection_params()

    fake_token_cache = SimpleNamespace(principal="sa@proj.iam.gserviceaccount.com", target_service_account=None)
    ca_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    full_opts_wrapper = _make_wrapper(
        OPTIONS={
            "rest_endpoint": "https://bq-rest.example.com",
            "storage_endpoint": "https://bq-storage.example.com:443",
            "ca_pem": ca_bytes,
            "tls_profile": "strict",
            "use_gcloud_cli": True,
            "pool_size": 9,
            "labels": {"env": "ci"},
            "arrow_compression": "zstd",
            "max_read_streams": 8,
            "scopes": "https://www.googleapis.com/auth/bigquery, https://www.googleapis.com/auth/cloud-platform",
            "token_cache": fake_token_cache,
            "use_shm_cache": False,
            "statement_cache_capacity": 128,
            "share_pool": False,
        }
    )
    full_cfg = full_opts_wrapper.get_connection_params()["config"]
    assert full_cfg.rest_endpoint == "https://bq-rest.example.com"
    assert full_cfg.storage_endpoint == "https://bq-storage.example.com:443"
    assert full_cfg.ca_pem == ca_bytes
    assert full_cfg.tls_profile == "strict"
    assert full_cfg.use_gcloud_cli is True
    assert full_cfg.pool_size == 9
    assert full_cfg.labels == {"env": "ci"}
    assert full_cfg.arrow_compression == "ZSTD"
    assert full_cfg.max_read_streams == 8
    assert full_cfg.scopes == (
        "https://www.googleapis.com/auth/bigquery",
        "https://www.googleapis.com/auth/cloud-platform",
    )
    assert full_cfg.token_cache is fake_token_cache
    assert full_cfg.use_shm_cache is False
    assert full_cfg.statement_cache_capacity == 128

    cmd_args, cmd_env = BigQueryClient.settings_to_cmd_args_env(wrapper.settings_dict, ["SELECT 1"])
    assert cmd_args == [
        "bq",
        "query",
        "--use_legacy_sql=false",
        "--project_id=analytics-proj",
        "--dataset_id=warehouse_ds",
        "--location=EU",
        "SELECT 1",
    ]
    assert cmd_env is None


@pytest.mark.parametrize(
    ("settings_overrides", "expected_name"),
    [
        ({"NAME": "warehouse_ds", "TEST": {"NAME": "custom_test_ds"}}, "custom_test_ds"),
        ({"NAME": "", "TEST": {"NAME": None}}, "test_bigquery"),
        ({"NAME": "warehouse_ds", "TEST": {"NAME": None}}, "test_warehouse_ds"),
        ({"NAME": "my-proj.warehouse_ds", "TEST": {"NAME": None}}, "my-proj.test_warehouse_ds"),
    ],
)
def test_bigquery_creation_get_test_db_name(settings_overrides: dict[str, Any], expected_name: str) -> None:
    """Verify BigQueryCreation._get_test_db_name handles overrides, empty names, and project.dataset splitting."""
    wrapper = _make_wrapper(**settings_overrides)
    assert isinstance(wrapper.creation, BigQueryCreation)
    assert wrapper.creation._get_test_db_name() == expected_name


@pytest.mark.parametrize(
    ("sql", "expected_sql", "expected_count"),
    [
        (
            "SELECT * FROM `orders` WHERE id = %s AND status = %s",
            "SELECT * FROM `orders` WHERE id = @p0 AND status = @p1",
            2,
        ),
        (
            "SELECT '100%%' AS pct, %s AS label",
            "SELECT '100%' AS pct, @p0 AS label",
            1,
        ),
        (
            "SELECT `col%s`, \"%s\", '\\'%%s' FROM t WHERE x = %s",
            "SELECT `col%s`, \"%s\", '\\'%s' FROM t WHERE x = @p0",
            1,
        ),
        (
            "SELECT `bad\\`col` FROM t WHERE x = %s",
            "SELECT `bad\\`col` FROM t WHERE x = @p0",
            1,
        ),
        (
            "SELECT `foo\\\\` FROM t WHERE x = %s",
            "SELECT `foo\\\\` FROM t WHERE x = @p0",
            1,
        ),
        (
            "# %s hash comment\n-- %s dash comment\n/* %s block */ SELECT %s",
            "# %s hash comment\n-- %s dash comment\n/* %s block */ SELECT @p0",
            1,
        ),
    ],
)
def test_bigquery_cursor_wrapper_named_params_and_comments(
    sql: str,
    expected_sql: str,
    expected_count: int,
) -> None:
    """Verify slotted BigQueryCursorWrapper placeholder translation, comments, and executemany."""
    assert BigQueryCursorWrapper.__slots__ == ()

    translated, count = _format_to_bigquery(sql)
    assert translated == expected_sql
    assert count == expected_count

    raw = _RecordingCursor()
    wrapped = BigQueryCursorWrapper(raw)
    args = tuple(f"v{i}" for i in range(expected_count))
    wrapped.execute(sql, args)
    wrapped.execute("SELECT 1")
    expected_bound: dict[str, Any] = {f"p{i}": f"v{i}" for i in range(expected_count)}
    assert raw.executed[0] == (expected_sql, expected_bound)
    assert raw.executed[1] == ("SELECT 1", None)

    wrapped.executemany(
        "INSERT INTO `events` (id, name) VALUES (%s, %s)",
        [(1, "alpha"), (2, "beta")],
    )
    assert raw.executemany_calls[-1] == (
        "INSERT INTO `events` (id, name) VALUES (@p0, @p1)",
        [{"p0": 1, "p1": "alpha"}, {"p0": 2, "p1": "beta"}],
    )


def test_bigquery_features_and_operations() -> None:
    """Verify BigQueryFeatures capability flags, complete data_types, and BigQueryOperations SQL."""
    wrapper = _make_wrapper()
    features = wrapper.features
    ops = wrapper.ops
    assert isinstance(features, BigQueryFeatures)
    assert isinstance(ops, BigQueryOperations)

    assert features.supports_transactions is False
    assert features.can_rollback_ddl is False
    assert features.uses_savepoints is False
    assert features.supports_foreign_keys is False
    assert features.can_create_inline_fk is False
    assert features.supports_check_constraints is False
    assert features.supports_column_check_constraints is False
    assert features.supports_table_check_constraints is False
    assert features.can_introspect_check_constraints is False
    assert features.requires_literal_defaults is True
    assert features.can_return_columns_from_insert is False
    assert features.can_return_rows_from_bulk_insert is False
    assert features.has_native_json_field is True
    assert features.supports_over_clause is True
    assert features.supports_paramstyle_pyformat is False
    assert features.supports_atomic_references_rename is False

    expected_types = {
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
    assert wrapper.data_types == expected_types

    assert ops.max_name_length() == 300
    assert ops.quote_name("orders") == "`orders`"
    assert ops.quote_name("`orders`") == "`orders`"
    assert ops.quote_name("warehouse_ds.orders") == "`warehouse_ds`.`orders`"
    assert ops.quote_name("bad`col") == "`bad\\`col`"
    assert ops.quote_name("foo\\`bar") == "`foo\\\\\\`bar`"
    assert ops.quote_name("foo\\") == "`foo\\\\`"
    assert ops.quote_name("`") == "`\\``"
    assert ops.no_limit_value() is None
    assert ops.limit_offset_sql(0, 10) == "LIMIT 10"
    assert ops.limit_offset_sql(5, 25) == "LIMIT 20 OFFSET 5"
    assert ops.limit_offset_sql(5, None) == "LIMIT 9223372036854775807 OFFSET 5"
    assert ops.limit_offset_sql(0, None) == ""
    assert ops.last_insert_id(_RecordingCursor(), "orders", "id") is None

    assert ops.date_extract_sql("week_day", "`created_at`", ()) == ("EXTRACT(DAYOFWEEK FROM `created_at`)", ())
    assert ops.date_extract_sql("iso_week_day", "`created_at`", ()) == (
        "MOD(EXTRACT(DAYOFWEEK FROM `created_at`) + 5, 7) + 1",
        (),
    )
    assert ops.date_extract_sql("iso_year", "`created_at`", ()) == ("EXTRACT(ISOYEAR FROM `created_at`)", ())
    assert ops.datetime_extract_sql("hour", "`ts`", ("x",), "UTC") == (
        "EXTRACT(HOUR FROM `ts` AT TIME ZONE %s)",
        ("x", "UTC"),
    )
    assert ops.datetime_extract_sql("iso_week_day", "`ts`", ("x",), "UTC") == (
        "MOD(EXTRACT(DAYOFWEEK FROM `ts` AT TIME ZONE %s) + 5, 7) + 1",
        ("x", "UTC"),
    )
    assert ops.datetime_extract_sql("day", "`ts`", (), None) == ("EXTRACT(DAY FROM `ts`)", ())
    assert ops.datetime_cast_date_sql("`ts`", (), None) == ("DATE(`ts`)", ())
    assert ops.datetime_cast_date_sql("`ts`", ("x",), "UTC") == ("DATE(`ts`, %s)", ("x", "UTC"))
    assert ops.datetime_cast_time_sql("`ts`", (), None) == ("TIME(`ts`)", ())
    assert ops.datetime_cast_time_sql("`ts`", ("x",), "UTC") == ("TIME(`ts`, %s)", ("x", "UTC"))
    assert ops.date_trunc_sql("day", "`created_at`", ()) == ("DATE_TRUNC(`created_at`, DAY)", ())
    assert ops.date_trunc_sql("week", "`created_at`", ()) == ("DATE_TRUNC(`created_at`, WEEK(MONDAY))", ())
    assert ops.date_trunc_sql("day", "`ts`", ("x",), "UTC") == (
        "DATE(TIMESTAMP_TRUNC(`ts`, DAY, %s), %s)",
        ("x", "UTC", "UTC"),
    )
    assert ops.datetime_trunc_sql("hour", "`ts`", (), "America/New_York") == (
        "TIMESTAMP_TRUNC(`ts`, HOUR, %s)",
        ("America/New_York",),
    )
    assert ops.datetime_trunc_sql("week", "`ts`", (), None) == ("TIMESTAMP_TRUNC(`ts`, WEEK(MONDAY))", ())
    assert ops.datetime_trunc_sql("minute", "`ts`", (), None) == ("TIMESTAMP_TRUNC(`ts`, MINUTE)", ())
    assert ops.time_trunc_sql("second", "`t`", ()) == ("TIME_TRUNC(`t`, SECOND)", ())
    assert ops.time_trunc_sql("minute", "`ts`", ("x",), "UTC") == (
        "TIME(TIMESTAMP_TRUNC(`ts`, MINUTE, %s), %s)",
        ("x", "UTC", "UTC"),
    )

    assert ops.regex_lookup("regex") == "REGEXP_CONTAINS(%s, %s)"
    assert ops.regex_lookup("iregex") == "REGEXP_CONTAINS(%s, CONCAT('(?i)', %s))"

    assert ops.sql_flush(no_style(), []) == []
    assert ops.sql_flush(no_style(), ["orders", "items"], reset_sequences=True, allow_cascade=True) == [
        "TRUNCATE TABLE `orders`;",
        "TRUNCATE TABLE `items`;",
    ]
    assert ops.format_for_duration_arithmetic("`elapsed`") == "INTERVAL `elapsed` MICROSECOND"
    assert ops.fk_on_delete_sql("CASCADE") == ""
    assert ops.prep_for_iexact_query("Alpha") == "Alpha"
    assert ops.lookup_cast("iexact", "CharField") == "UPPER(CAST(%s AS STRING))"
    assert ops.lookup_cast("contains", "UUIDField") == "CAST(%s AS STRING)"
    assert ops.lookup_cast("exact", "IntegerField") == "%s"


@pytest.mark.parametrize("bad_lookup", ["day) FROM x; DROP TABLE y --", "invalid_part", "WEEK(SUNDAY)", ""])
def test_bigquery_operations_reject_invalid_lookup_types(bad_lookup: str) -> None:
    """Verify date/time extract and trunc operations reject untrusted lookup_type inputs."""
    ops = _make_wrapper().ops
    assert isinstance(ops, BigQueryOperations)
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.date_extract_sql(bad_lookup, "`created_at`", ())
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.datetime_extract_sql(bad_lookup, "`ts`", (), "UTC")
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.date_trunc_sql(bad_lookup, "`created_at`", ())
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.datetime_trunc_sql(bad_lookup, "`ts`", (), "UTC")
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.time_trunc_sql(bad_lookup, "`t`", ())


def test_bigquery_schema_editor_ddl_and_unsupported_transactional_ops() -> None:
    """Verify BigQuerySchemaEditor emits valid GoogleSQL DDL and skips unsupported constraint drops."""
    wrapper = _make_wrapper()
    assert wrapper.features.can_rollback_ddl is False

    class _ParentOrg(models.Model):
        id = models.BigAutoField(primary_key=True)
        name = models.CharField(max_length=64)

        class Meta:
            app_label = "bq_schema_test"
            db_table = "bq_orgs"

    title_index = models.Index(fields=["title"], name="idx_bq_title")

    class _MetricEvent(models.Model):
        id = models.BigAutoField(primary_key=True)
        org = models.ForeignKey(_ParentOrg, on_delete=models.CASCADE)
        title = models.CharField(max_length=128)
        code = models.CharField(max_length=32, unique=True)
        score = models.IntegerField()

        class Meta:
            app_label = "bq_schema_test"
            db_table = "bq_metric_events"
            indexes = [title_index]

    constraint_cursor = _RecordingCursor(
        rows=[
            ("bq_metric_events_org_fk", "FOREIGN KEY", "org_id", "bq_orgs", "id"),
            ("bq_metric_events_code_uniq", "UNIQUE", "code", None, None),
        ]
    )
    wrapper.connection = cast("Any", _RecordingConnection(constraint_cursor))

    with wrapper.schema_editor(collect_sql=True) as editor:
        assert isinstance(editor, BigQuerySchemaEditor)
        editor.create_model(_MetricEvent)

        extra_field = models.TextField(null=True)
        extra_field.set_attributes_from_name("notes")
        editor.add_field(_MetricEvent, extra_field)

        old_score = _MetricEvent._meta.get_field("score")
        assert isinstance(old_score, models.Field)
        new_score_float = models.FloatField()
        new_score_float.set_attributes_from_name("score")
        new_score_float.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_score, new_score_float)

        old_title = _MetricEvent._meta.get_field("title")
        assert isinstance(old_title, models.Field)
        nullable_title = models.CharField(max_length=128, null=True)
        nullable_title.set_attributes_from_name("title")
        nullable_title.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_title, nullable_title)

        not_null_title = models.CharField(max_length=128, null=False)
        not_null_title.set_attributes_from_name("title")
        not_null_title.model = _MetricEvent
        with pytest.raises(NotSupportedError, match="NOT NULL"):
            editor.alter_field(_MetricEvent, nullable_title, not_null_title)

        old_code = _MetricEvent._meta.get_field("code")
        assert isinstance(old_code, models.Field)
        non_unique_code = models.CharField(max_length=32, unique=False)
        non_unique_code.set_attributes_from_name("code")
        non_unique_code.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_code, non_unique_code)

        org_field = _MetricEvent._meta.get_field("org")
        assert isinstance(org_field, models.Field)
        editor.remove_field(_MetricEvent, org_field)

        editor.execute(Statement(cast("Any", None)))
        editor.add_index(_MetricEvent, title_index)
        editor.create_index(_MetricEvent, title_index)
        editor.remove_index(_MetricEvent, title_index)

        editor.remove_field(_MetricEvent, extra_field)
        editor.delete_model(_MetricEvent)

        assert editor.quote_value(None) == "NULL"
        assert editor.quote_value(True) == "TRUE"
        assert editor.quote_value(False) == "FALSE"
        assert editor.quote_value(42) == "42"
        assert editor.quote_value(Decimal("3.14")) == "3.14"
        assert editor.quote_value(b"\xde\xad") == "FROM_HEX('dead')"
        assert editor.prepare_default("o'reilly\\bq") == "'o\\'reilly\\\\bq'"

        collected = list(editor.collected_sql)

    joined = "\n".join(collected)
    expected_create_table = (
        "CREATE TABLE `bq_metric_events` ("
        "`id` INT64 NOT NULL, "
        "`org_id` INT64 NOT NULL, "
        "`title` STRING NOT NULL, "
        "`code` STRING NOT NULL, "
        "`score` INT64 NOT NULL, "
        "PRIMARY KEY (`id`) NOT ENFORCED);"
    )
    assert collected[0] == expected_create_table
    assert "UNIQUE" not in collected[0]
    assert "`id` INT64 NOT NULL PRIMARY KEY" not in collected[0]
    assert "FOREIGN KEY" not in joined
    assert "CREATE INDEX" not in joined
    assert "ALTER TABLE `bq_metric_events` ADD COLUMN `notes` STRING;" in collected
    assert "ALTER TABLE `bq_metric_events` ALTER COLUMN `score` SET DATA TYPE FLOAT64;" in collected
    assert "ALTER TABLE `bq_metric_events` ALTER COLUMN `title` DROP NOT NULL;" in collected
    assert "ALTER TABLE `bq_metric_events` DROP COLUMN `org_id`;" in collected
    assert "ALTER TABLE `bq_metric_events` DROP COLUMN `notes`;" in collected
    assert "DROP TABLE IF EXISTS `bq_metric_events`;" in collected
    assert "CASCADE" not in joined


def test_bigquery_schema_editor_composite_primary_key() -> None:
    """Verify BigQuerySchemaEditor emits PRIMARY KEY (col1, col2) NOT ENFORCED once for CompositePrimaryKey."""
    wrapper = _make_wrapper()

    class _CompositeModel(models.Model):
        pk = models.CompositePrimaryKey("tenant_id", "item_id")
        tenant_id = models.IntegerField()
        item_id = models.IntegerField()
        label = models.CharField(max_length=32)

        class Meta:
            app_label = "bq_schema_test"
            db_table = "bq_composite_items"

    with wrapper.schema_editor(collect_sql=True) as editor:
        assert isinstance(editor, BigQuerySchemaEditor)
        sql, params = editor.table_sql(_CompositeModel)
        assert params == []
        assert sql == (
            "CREATE TABLE `bq_composite_items` ("
            "`tenant_id` INT64 NOT NULL, "
            "`item_id` INT64 NOT NULL, "
            "`label` STRING NOT NULL, "
            "PRIMARY KEY (`tenant_id`, `item_id`) NOT ENFORCED)"
        )
        assert sql.count("PRIMARY KEY") == 1

        duck_meta = SimpleNamespace(
            db_table="bq_duck_items",
            db_tablespace=None,
            unique_together=(),
            local_fields=(_CompositeModel._meta.get_field("tenant_id"), _CompositeModel._meta.get_field("item_id")),
            constraints=(),
            pk=SimpleNamespace(columns=("tenant_id", "item_id")),
        )
        duck_sql, duck_params = editor.table_sql(SimpleNamespace(_meta=duck_meta))
        assert duck_params == []
        assert duck_sql == (
            "CREATE TABLE `bq_duck_items` ("
            "`tenant_id` INT64 NOT NULL, "
            "`item_id` INT64 NOT NULL, "
            "PRIMARY KEY (`tenant_id`, `item_id`) NOT ENFORCED)"
        )


def test_bigquery_introspection_information_schema_queries() -> None:
    """Verify dataset-scoped INFORMATION_SCHEMA introspection queries, type mapping, and validation."""
    wrapper = _make_wrapper()
    introspection = wrapper.introspection
    assert isinstance(introspection, BigQueryIntrospection)

    tables_cursor = _RecordingCursor(
        rows=[
            ("events", "BASE TABLE"),
            ("events_daily", "VIEW"),
            ("events_mv", "MATERIALIZED VIEW"),
        ]
    )
    table_list = introspection.get_table_list(tables_cursor)
    assert [(t.name, t.type) for t in table_list] == [
        ("events", "t"),
        ("events_daily", "v"),
        ("events_mv", "v"),
    ]
    assert "`analytics-proj`.`warehouse_ds`.INFORMATION_SCHEMA.TABLES" in tables_cursor.executed[0][0]

    cols_cursor = _RecordingCursor(
        rows=[
            ("id", "INT64", "NO", None),
            ("amount", "NUMERIC(10, 2)", "YES", "0"),
            ("payload", "JSON", "YES", None),
            ("tags", "ARRAY<STRING>", "YES", None),
            ("meta", "STRUCT<k STRING, v INT64>", "YES", None),
            ("location", "GEOGRAPHY", "YES", None),
        ]
    )
    desc = introspection.get_table_description(cols_cursor, "events")
    assert [(f.name, str(f.type_code), f.null_ok, f.default) for f in desc] == [
        ("id", "INT64", False, None),
        ("amount", "NUMERIC", True, "0"),
        ("payload", "JSON", True, None),
        ("tags", "ARRAY", True, None),
        ("meta", "STRUCT", True, None),
        ("location", "GEOGRAPHY", True, None),
    ]
    assert "`analytics-proj`.`warehouse_ds`.INFORMATION_SCHEMA.COLUMNS" in cols_cursor.executed[0][0]
    assert cols_cursor.executed[0][1] == ["events"]

    assert introspection.get_field_type("INT64", desc[0]) == "BigIntegerField"
    assert introspection.get_field_type("NUMERIC", desc[1]) == "DecimalField"
    assert introspection.get_field_type("JSON", desc[2]) == "JSONField"
    assert introspection.get_field_type("ARRAY", desc[3]) == "JSONField"
    assert introspection.get_field_type("STRUCT", desc[4]) == "JSONField"
    assert introspection.get_field_type("GEOGRAPHY", desc[5]) == "TextField"
    assert introspection.data_types_reverse["FLOAT64"] == "FloatField"
    assert introspection.data_types_reverse["BOOL"] == "BooleanField"
    assert introspection.data_types_reverse["STRING"] == "TextField"
    assert introspection.data_types_reverse["BYTES"] == "BinaryField"
    assert introspection.data_types_reverse["TIMESTAMP"] == "DateTimeField"
    assert introspection.data_types_reverse["ARRAY"] == "JSONField"
    assert introspection.data_types_reverse["STRUCT"] == "JSONField"
    assert introspection.data_types_reverse["GEOGRAPHY"] == "TextField"

    assert introspection.get_sequences(tables_cursor, "events") == []

    rel_cursor = _RecordingCursor(
        rows=[
            ("org_id", "id", "orgs"),
            ("parent_id", "id", "events"),
        ]
    )
    relations = introspection.get_relations(rel_cursor, "events")
    assert relations["org_id"] == ("id", "orgs", None)
    assert relations["parent_id"] == ("id", "events", None)
    rel_sql = rel_cursor.executed[0][0]
    assert "REFERENTIAL_CONSTRAINTS" not in rel_sql
    assert "INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in rel_sql
    assert "INFORMATION_SCHEMA.KEY_COLUMN_USAGE" in rel_sql
    assert "INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE" in rel_sql

    con_cursor = _RecordingCursor(
        rows=[
            ("events_pk", "PRIMARY KEY", "id", None, None),
            ("events_org_fk", "FOREIGN KEY", "org_id", "orgs", "id"),
        ]
    )
    constraints = introspection.get_constraints(con_cursor, "events")
    assert "REFERENTIAL_CONSTRAINTS" not in con_cursor.executed[0][0]
    assert constraints["events_pk"]["primary_key"] is True
    assert constraints["events_pk"]["unique"] is True
    assert constraints["events_pk"]["columns"] == ["id"]
    assert constraints["events_org_fk"]["foreign_key"] == ("orgs", "id")
    assert constraints["events_org_fk"]["columns"] == ["org_id"]

    dsn_wrapper = DatabaseWrapper(
        {
            "NAME": "",
            "OPTIONS": {
                "dsn": "bigquery://dsn-proj/dsn_ds?location=US",
            },
        }
    )
    dsn_cursor = _RecordingCursor(rows=[("events", "BASE TABLE")])
    assert isinstance(dsn_wrapper.introspection, BigQueryIntrospection)
    assert dsn_wrapper.introspection.get_table_list(dsn_cursor)[0].name == "events"
    assert "`dsn-proj`.`dsn_ds`.INFORMATION_SCHEMA.TABLES" in dsn_cursor.executed[0][0]

    bad_wrapper = _make_wrapper(NAME="warehouse_ds; DROP TABLE x")
    assert isinstance(bad_wrapper.introspection, BigQueryIntrospection)
    with pytest.raises(ValueError, match="Invalid"):
        bad_wrapper.introspection.get_table_list(_RecordingCursor())

    missing_ds_wrapper = _make_wrapper(NAME="", OPTIONS={"location": "US"})
    assert isinstance(missing_ds_wrapper.introspection, BigQueryIntrospection)
    with pytest.raises(ImproperConfigurationError, match="dataset_id"):
        missing_ds_wrapper.introspection.get_table_list(_RecordingCursor())


def test_bigquery_schema_editor_quote_value_escapes_control_whitespace() -> None:
    """Verify BigQuerySchemaEditor.quote_value escapes newlines, carriage returns, tabs, quotes, and backslashes."""
    wrapper = _make_wrapper()
    editor = BigQuerySchemaEditor(wrapper, collect_sql=True, atomic=False)
    assert editor.quote_value("line1\nline2\r\t'end\\") == "'line1\\nline2\\r\\t\\'end\\\\'"
