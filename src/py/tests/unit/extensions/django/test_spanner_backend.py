"""Unit tests for the self-contained Django Cloud Spanner (GoogleSQL and Spangres) backend."""

import sys
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, Literal, cast

import pytest
from django.core.management.color import no_style
from django.db import models
from django.db.backends.base.base import BaseDatabaseWrapper

from tests.unit.extensions.django._isolation import ensure_django_configured
from vertebra._vertebra import LeaseBroker
from vertebra.extensions.django.db.backends.spanner import DatabaseWrapper
from vertebra.extensions.django.db.backends.spanner.base import (
    SpangresCursorWrapper,
    SpannerClient,
    SpannerCreation,
    SpannerCursorWrapper,
    SpannerFeatures,
    SpannerValidation,
    _format_to_spangres,
    _format_to_spanner,
)
from vertebra.extensions.django.db.backends.spanner.introspection import SpannerIntrospection
from vertebra.extensions.django.db.backends.spanner.operations import SpannerOperations
from vertebra.extensions.django.db.backends.spanner.schema import SpannerSchemaEditor
from vertebra.typing import ImproperConfigurationError, reset_dependency_cache

ensure_django_configured()


class _RecordingCursor:
    """In-memory DBAPI cursor double recording executed SQL and returning queued result sets."""

    def __init__(self, result_sets: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.executed_many: list[tuple[str, Any]] = []
        self._result_sets: list[list[tuple[Any, ...]]] = list(result_sets or [])
        self._current: list[tuple[Any, ...]] = []
        self.closed: bool = False

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))
        self._current = self._result_sets.pop(0) if self._result_sets else []

    def executemany(self, sql: str, params_seq: Any) -> None:
        self.executed_many.append((sql, list(params_seq)))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._current)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._current[0] if self._current else None

    def close(self) -> None:
        self.closed = True


class _FakeConnection:
    """Minimal connection double returning a fresh recording cursor."""

    def __init__(self, cursor: _RecordingCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> _RecordingCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


class _LedgerEntryModel(models.Model):
    """Unmanaged Django model exercising SpannerSchemaEditor DDL generation."""

    id = models.BigAutoField(primary_key=True)
    account = models.CharField(max_length=64)
    memo = models.TextField(null=True)
    amount = models.DecimalField(max_digits=12, decimal_places=2)

    class Meta:
        app_label = "spanner_unit_test"
        db_table = "ledger_entries"
        managed = False


@pytest.mark.parametrize(
    ("settings_dict", "expected_dialect"),
    [
        (
            {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"},
            "googlesql",
        ),
        (
            {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "POSTGRESQL"},
            "spangres",
        ),
        (
            {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "OPTIONS": {"dialect": "spangres"}},
            "spangres",
        ),
        (
            {"OPTIONS": {"dsn": "spangres://p1/i1/d1"}},
            "spangres",
        ),
        (
            {"OPTIONS": {"dsn": "spanner://p1/i1/d1?dialect=pg"}},
            "spangres",
        ),
        (
            {"OPTIONS": {"dsn": "spanner://p1/i1/d1", "dialect": "spangres"}},
            "spangres",
        ),
        (
            {"NAME": "projects/p1/instances/i1/databases/d1", "DIALECT": "spangres"},
            "spangres",
        ),
    ],
    ids=[
        "default-googlesql",
        "dialect-setting",
        "options-dialect",
        "spangres-dsn",
        "dsn-query-pg",
        "dsn-options-dialect-override",
        "resource-name-dialect-override",
    ],
)
def test_spanner_initializes_without_django_google_spanner(
    monkeypatch: pytest.MonkeyPatch,
    settings_dict: dict[str, Any],
    expected_dialect: Literal["googlesql", "spangres"],
) -> None:
    """DatabaseWrapper initializes and wires all backend classes without django-google-spanner."""
    monkeypatch.setitem(sys.modules, "django_spanner", None)
    monkeypatch.setitem(sys.modules, "django_spanner.base", None)
    reset_dependency_cache("django_spanner.base")

    wrapper = DatabaseWrapper(settings_dict)

    assert isinstance(wrapper, BaseDatabaseWrapper)
    assert wrapper.vendor == "spanner"
    assert wrapper.dialect == expected_dialect
    assert wrapper.get_database_version() == (1, 0)
    assert wrapper.client_class is SpannerClient
    assert wrapper.creation_class is SpannerCreation
    assert wrapper.features_class is SpannerFeatures
    assert wrapper.introspection_class is SpannerIntrospection
    assert wrapper.ops_class is SpannerOperations
    assert wrapper.SchemaEditorClass is SpannerSchemaEditor
    assert wrapper.validation_class is SpannerValidation

    params = wrapper.get_connection_params()
    cfg = params["config"]
    assert cfg.project_id == "p1"
    assert cfg.instance_id == "i1"
    assert cfg.database_id == "d1"
    assert cfg.dialect == expected_dialect

    args, env = SpannerClient.settings_to_cmd_args_env(
        {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"},
        ["--sql=SELECT 1"],
    )
    assert args == [
        "gcloud",
        "spanner",
        "databases",
        "execute-sql",
        "d1",
        "--instance",
        "i1",
        "--project",
        "p1",
        "--sql=SELECT 1",
    ]
    assert env is None

    creation = cast("SpannerCreation", wrapper.creation)
    test_db_name = creation._create_test_db(verbosity=0, autoclobber=True)
    assert test_db_name
    creation._destroy_test_db(test_db_name, verbosity=0)


def test_spanner_dual_dialect_cursor_wrappers() -> None:
    """GoogleSQL uses @p0/p0 and Spangres uses 1-based $1/p1 with slots and comment preservation."""
    assert SpannerCursorWrapper.__dict__["__slots__"] == ()
    assert SpangresCursorWrapper.__dict__["__slots__"] == ()

    gsql_sql, gsql_count = _format_to_spanner("SELECT * FROM t WHERE a = %s # %s\nAND b = '%%literal' AND c = %s")
    assert gsql_sql == "SELECT * FROM t WHERE a = @p0 # %s\nAND b = '%literal' AND c = @p1"
    assert gsql_count == 2

    escaped_ident_sql, escaped_ident_count = _format_to_spanner("SELECT `bad\\`%s`, `a\\\\` FROM t WHERE a = %s")
    assert escaped_ident_sql == "SELECT `bad\\`%s`, `a\\\\` FROM t WHERE a = @p0"
    assert escaped_ident_count == 1

    gsql_cur = _RecordingCursor()
    gsql_wrapper = SpannerCursorWrapper(gsql_cur)
    gsql_wrapper.execute("SELECT %s, %s", [10, "ok"])
    assert gsql_cur.executed == [("SELECT @p0, @p1", {"p0": 10, "p1": "ok"})]
    gsql_wrapper.executemany("INSERT INTO t (a, b) VALUES (%s, %s)", [(1, "a"), (2, "b")])
    assert gsql_cur.executed_many == [
        ("INSERT INTO t (a, b) VALUES (@p0, @p1)", [{"p0": 1, "p1": "a"}, {"p0": 2, "p1": "b"}])
    ]

    pg_sql, pg_count = _format_to_spangres(
        "SELECT \"col\"\"%s\" FROM t WHERE a = %s -- %s\nAND b = 'it''s %%s %s' /* %s */ AND c = %s AND d = 10 %% 3"
    )
    assert pg_sql == (
        "SELECT \"col\"\"%s\" FROM t WHERE a = $1 -- %s\nAND b = 'it''s %s %s' /* %s */ AND c = $2 AND d = 10 % 3"
    )
    assert pg_count == 2

    pg_cur = _RecordingCursor()
    pg_wrapper = SpangresCursorWrapper(pg_cur)
    pg_wrapper.execute("SELECT 1")
    pg_wrapper.execute("SELECT %s, %s", [10, "ok"])
    pg_wrapper.execute("SELECT $1", {"p1": 42})
    assert pg_cur.executed == [
        ("SELECT 1", None),
        ("SELECT $1, $2", {"p1": 10, "p2": "ok"}),
        ("SELECT $1", {"p1": 42}),
    ]
    pg_wrapper.executemany("INSERT INTO t (a, b) VALUES (%s, %s)", [(1, "a"), (2, "b")])
    assert pg_cur.executed_many == [
        ("INSERT INTO t (a, b) VALUES ($1, $2)", [{"p1": 1, "p2": "a"}, {"p1": 2, "p2": "b"}])
    ]

    gsql_db = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"})
    gsql_db.connection = cast("Any", _FakeConnection(_RecordingCursor()))
    assert isinstance(gsql_db.create_cursor(), SpannerCursorWrapper)

    pg_db = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "spangres"})
    pg_db.connection = cast("Any", _FakeConnection(_RecordingCursor()))
    assert isinstance(pg_db.create_cursor(), SpangresCursorWrapper)


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_operations_and_features_both_dialects(dialect: Literal["googlesql", "spangres"]) -> None:
    """SpannerOperations, data_types, and SpannerFeatures produce dialect-accurate SQL and flags."""
    wrapper = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    ops = cast("SpannerOperations", wrapper.ops)
    features = cast("SpannerFeatures", wrapper.features)

    assert features.supports_transactions is True
    assert features.uses_savepoints is False
    assert features.can_rollback_ddl is False
    assert features.supports_foreign_keys is True
    assert features.can_return_columns_from_insert is True
    assert features.can_return_rows_from_bulk_insert is True
    assert features.has_native_json_field is True
    assert features.supports_paramstyle_pyformat is False
    assert features.requires_literal_defaults is True
    assert features.supports_ignore_conflicts is False
    assert features.implied_column_null is (dialect != "spangres")

    for ci_lookup in ("iexact", "icontains", "istartswith", "iendswith"):
        assert ops.lookup_cast(ci_lookup) == "UPPER(%s)"
    assert ops.lookup_cast("exact") == "%s"
    assert ops.lookup_cast("contains") == "%s"

    with pytest.raises(ValueError, match="Unsupported date/time lookup type"):
        ops.date_extract_sql("year FROM x) UNION SELECT 1 --", "created_at", [])
    with pytest.raises(ValueError, match="Unsupported date/time lookup type"):
        ops.datetime_extract_sql("year; DROP TABLE t", "created_at", [], "UTC")
    with pytest.raises(ValueError, match="Unsupported date/time lookup type"):
        ops.date_trunc_sql("day) --", "created_at", [])
    with pytest.raises(ValueError, match="Unsupported date/time lookup type"):
        ops.datetime_trunc_sql("hour; --", "created_at", [], "UTC")
    with pytest.raises(ValueError, match="Unsupported date/time lookup type"):
        ops.time_trunc_sql("minute; --", "created_at", [])

    assert ops.max_name_length() == 128
    assert wrapper.ops.no_limit_value() is None
    assert ops.format_for_duration_arithmetic("col") == "col"
    assert ops.prep_for_iexact_query("abc") == "abc"
    assert ops.fk_on_delete_sql("CASCADE") == " ON DELETE CASCADE"
    assert ops.fk_on_delete_sql("NO ACTION") == " ON DELETE NO ACTION"
    assert ops.fk_on_delete_sql("") == ""
    with pytest.raises(NotImplementedError):
        ops.fk_on_delete_sql("SET NULL")

    assert ops.limit_offset_sql(0, 10) == "LIMIT 10"
    assert ops.limit_offset_sql(5, 15) == "LIMIT 10 OFFSET 5"
    assert ops.limit_offset_sql(5, 5) == "LIMIT 0 OFFSET 5"

    fake_fields = [
        SimpleNamespace(column="id", model=SimpleNamespace(_meta=SimpleNamespace(db_table="items"))),
        SimpleNamespace(column="name", model=SimpleNamespace(_meta=SimpleNamespace(db_table="items"))),
    ]
    assert ops.returning_columns([]) == ("", ())
    returning_sql, returning_params = ops.returning_columns(fake_fields)
    assert returning_params == ()

    flush_sql = ops.sql_flush(no_style(), ["orders"])
    assert ops.sql_flush(no_style(), []) == []

    if dialect == "spangres":
        assert ops.quote_name("orders") == '"orders"'
        assert ops.quote_name('"orders"') == '"orders"'
        assert ops.quote_name('"') == '""""'
        assert ops.quote_name('a"b') == '"a""b"'
        assert ops.limit_offset_sql(5, None) == "OFFSET 5"
        assert returning_sql == 'RETURNING "items"."id", "items"."name"'
        assert ops.date_extract_sql("week_day", "created_at", []) == ("EXTRACT(DOW FROM created_at) + 1", ())
        assert ops.date_extract_sql("iso_week_day", "created_at", []) == ("EXTRACT(ISODOW FROM created_at)", ())
        assert ops.datetime_extract_sql("year", "created_at", [], "America/New_York") == (
            "EXTRACT(YEAR FROM created_at AT TIME ZONE %s)",
            ("America/New_York",),
        )
        assert ops.date_trunc_sql("month", "created_at", []) == ("DATE_TRUNC(%s, created_at)", ("month",))
        assert ops.datetime_trunc_sql("hour", "created_at", [], "America/New_York") == (
            "DATE_TRUNC(%s, created_at AT TIME ZONE %s)",
            ("hour", "America/New_York"),
        )
        assert ops.time_trunc_sql("minute", "created_at", []) == (
            "DATE_TRUNC(%s, CAST(('1970-01-01 ' || CAST(created_at AS text)) AS timestamptz))",
            ("minute",),
        )
        assert ops.regex_lookup("regex") == "%s ~ %s"
        assert ops.regex_lookup("iregex") == "%s ~* %s"
        assert flush_sql == ['DELETE FROM "orders" WHERE TRUE;']
        expected_types = {
            "AutoField": "bigint",
            "BigAutoField": "bigint",
            "SmallAutoField": "bigint",
            "IntegerField": "bigint",
            "BigIntegerField": "bigint",
            "SmallIntegerField": "bigint",
            "PositiveIntegerField": "bigint",
            "PositiveBigIntegerField": "bigint",
            "PositiveSmallIntegerField": "bigint",
            "BooleanField": "boolean",
            "CharField": "varchar(%(max_length)s)",
            "FileField": "varchar(%(max_length)s)",
            "FilePathField": "varchar(%(max_length)s)",
            "SlugField": "varchar(%(max_length)s)",
            "TextField": "text",
            "BinaryField": "bytea",
            "DateField": "date",
            "DateTimeField": "timestamptz",
            "TimeField": "varchar(32)",
            "DecimalField": "numeric",
            "DurationField": "bigint",
            "FloatField": "double precision",
            "IPAddressField": "varchar(15)",
            "GenericIPAddressField": "varchar(39)",
            "JSONField": "jsonb",
            "UUIDField": "varchar(36)",
        }
    else:
        assert ops.quote_name("orders") == "`orders`"
        assert ops.quote_name("`orders`") == "`orders`"
        assert ops.quote_name("a`b") == "`a\\`b`"
        assert ops.quote_name("a\\") == "`a\\\\`"
        assert ops.quote_name("`") == "`\\``"
        assert ops.limit_offset_sql(5, None) == "LIMIT 9223372036854775807 OFFSET 5"
        assert returning_sql == "THEN RETURN `id`, `name`"
        assert ops.date_extract_sql("week_day", "created_at", []) == ("EXTRACT(DAYOFWEEK FROM created_at)", ())
        assert ops.date_extract_sql("iso_week_day", "created_at", []) == (
            "MOD(EXTRACT(DAYOFWEEK FROM created_at) + 5, 7) + 1",
            (),
        )
        assert ops.date_extract_sql("week", "created_at", []) == ("EXTRACT(ISOWEEK FROM created_at)", ())
        assert ops.datetime_extract_sql("year", "created_at", [], "UTC") == (
            "EXTRACT(YEAR FROM created_at AT TIME ZONE %s)",
            ("UTC",),
        )
        assert ops.date_trunc_sql("month", "created_at", []) == ("DATE_TRUNC(created_at, MONTH)", ())
        assert ops.date_trunc_sql("week", "created_at", []) == ("DATE_TRUNC(created_at, WEEK(MONDAY))", ())
        assert ops.datetime_trunc_sql("hour", "created_at", [], "UTC") == (
            "TIMESTAMP_TRUNC(created_at, HOUR, %s)",
            ("UTC",),
        )
        assert ops.datetime_trunc_sql("week", "created_at", [], "UTC") == (
            "TIMESTAMP_TRUNC(created_at, WEEK(MONDAY), %s)",
            ("UTC",),
        )
        assert ops.time_trunc_sql("minute", "created_at", []) == (
            "TIMESTAMP_TRUNC(PARSE_TIMESTAMP('%H:%M:%E*S', CAST(created_at AS STRING)), MINUTE)",
            (),
        )
        assert ops.regex_lookup("regex") == "REGEXP_CONTAINS(%s, %s)"
        assert ops.regex_lookup("iregex") == "REGEXP_CONTAINS(%s, CONCAT('(?i)', %s))"
        assert flush_sql == ["DELETE FROM `orders` WHERE TRUE;"]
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
            "CharField": "STRING(%(max_length)s)",
            "FileField": "STRING(%(max_length)s)",
            "FilePathField": "STRING(%(max_length)s)",
            "SlugField": "STRING(%(max_length)s)",
            "TextField": "STRING(MAX)",
            "BinaryField": "BYTES(MAX)",
            "DateField": "DATE",
            "DateTimeField": "TIMESTAMP",
            "TimeField": "STRING(32)",
            "DecimalField": "NUMERIC",
            "DurationField": "INT64",
            "FloatField": "FLOAT64",
            "IPAddressField": "STRING(15)",
            "GenericIPAddressField": "STRING(39)",
            "JSONField": "JSON",
            "UUIDField": "STRING(36)",
        }

    for field_name, expected_type in expected_types.items():
        assert wrapper.data_types[field_name] == expected_type


@pytest.mark.parametrize(
    ("host", "port", "expected_endpoint"),
    [
        ("localhost", 9010, "http://localhost:9010"),
        ("127.0.0.1", "9010", "http://127.0.0.1:9010"),
        ("::1", "9010", "http://[::1]:9010"),
        ("[::1]", "9010", "http://[::1]:9010"),
        ("http://127.0.0.1:9010", "9010", "http://127.0.0.1:9010"),
        ("https://spanner.googleapis.com/", "443", "https://spanner.googleapis.com:443"),
        ("HTTP://127.0.0.1", "9010", "http://127.0.0.1:9010"),
        ("http://127.0.0.1:9010", "", "http://127.0.0.1:9010"),
        ("http://[::1]", "9010", "http://[::1]:9010"),
        ("https://spanner.googleapis.com:443/v1/", "8443", "https://spanner.googleapis.com:443/v1"),
        ("", 9010, "https://spanner.googleapis.com"),
        (None, 9010, "https://spanner.googleapis.com"),
        ("localhost", "", "https://spanner.googleapis.com"),
    ],
)
def test_spanner_get_connection_params_host_port_endpoint(
    host: str | None,
    port: int | str,
    expected_endpoint: str,
) -> None:
    """Verify localhost and IP hosts with ports resolve to emulator endpoints while empty host uses default."""
    wrapper = DatabaseWrapper(
        {
            "PROJECT": "p1",
            "INSTANCE": "i1",
            "NAME": "d1",
            "HOST": host,
            "PORT": port,
            "OPTIONS": {"share_pool": False},
        }
    )
    cfg = wrapper.get_connection_params()["config"]
    assert cfg.endpoint == expected_endpoint


@pytest.mark.parametrize(
    "settings_base",
    [
        {"OPTIONS": {"dsn": "spanner://p1/i1/d1"}},
        {"NAME": "projects/p1/instances/i1/databases/d1"},
        {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"},
    ],
    ids=["dsn", "resource-name", "structured"],
)
def test_spanner_get_connection_params_forwards_all_options(settings_base: dict[str, Any]) -> None:
    """Verify all SpannerConfig options and explicit broker overrides forward across every config branch."""
    custom_broker = LeaseBroker(pool_size=2)
    base_options = dict(settings_base.get("OPTIONS") or {})
    settings_dict = {
        **settings_base,
        "OPTIONS": {
            **base_options,
            "endpoint": "https://private-spanner.example.com",
            "admin_endpoint": "https://private-admin.example.com",
            "credentials_path": "/tmp/fake-creds.json",
            "service_account_key": {"type": "service_account", "project_id": "p1"},
            "quota_project_id": "quota-p1",
            "impersonate_service_account": "svc@p1.iam.gserviceaccount.com",
            "access_token": "test-token-placeholder",
            "use_gcloud_cli": True,
            "ca_pem": b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n",
            "tls_profile": "strict",
            "pool_size": 7,
            "database_role": "reader",
            "broker": custom_broker,
            "share_pool": False,
        },
    }
    cfg = DatabaseWrapper(settings_dict).get_connection_params()["config"]
    assert cfg.project_id == "p1"
    assert cfg.instance_id == "i1"
    assert cfg.database_id == "d1"
    assert cfg.endpoint == "https://private-spanner.example.com"
    assert cfg.admin_endpoint == "https://private-admin.example.com"
    assert cfg.credentials_path == "/tmp/fake-creds.json"
    assert cfg.service_account_key == {"type": "service_account", "project_id": "p1"}
    assert cfg.quota_project_id == "quota-p1"
    assert cfg.impersonate_service_account == "svc@p1.iam.gserviceaccount.com"
    assert cfg.access_token == "test-token-placeholder"
    assert cfg.use_gcloud_cli is True
    assert cfg.ca_pem == b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    assert cfg.tls_profile == "strict"
    assert cfg.pool_size == 7
    assert cfg.database_role == "reader"
    assert cfg.broker is custom_broker

    none_broker_settings = {
        **settings_base,
        "OPTIONS": {**base_options, "broker": None, "share_pool": True},
    }
    assert DatabaseWrapper(none_broker_settings).get_connection_params()["config"].broker is None


@pytest.mark.parametrize(
    ("sql", "expected_sql", "expected_count"),
    [
        ("SELECT 'it''s %s' FROM t WHERE x = %s", "SELECT 'it''s %s' FROM t WHERE x = @p0", 1),
        ('SELECT "a""%s" FROM t WHERE x = %s', 'SELECT "a""%s" FROM t WHERE x = @p0', 1),
        ("SELECT '''it's %s %%''' FROM t WHERE x = %s", "SELECT '''it's %s %''' FROM t WHERE x = @p0", 1),
        ('SELECT """a "b" %s %%""" FROM t WHERE x = %s', 'SELECT """a "b" %s %""" FROM t WHERE x = @p0', 1),
        ("SELECT '' FROM t WHERE x = %s", "SELECT '' FROM t WHERE x = @p0", 1),
        ("SELECT 'abc\\\\' FROM t WHERE x = %s", "SELECT 'abc\\\\' FROM t WHERE x = @p0", 1),
        ("SELECT r'foo\\bar %s' FROM t WHERE x = %s", "SELECT r'foo\\bar %s' FROM t WHERE x = @p0", 1),
    ],
)
def test_format_to_spanner_string_literal_edge_cases(sql: str, expected_sql: str, expected_count: int) -> None:
    """Verify _format_to_spanner preserves placeholders inside doubled, triple-quoted, escaped, and raw strings."""
    assert _format_to_spanner(sql) == (expected_sql, expected_count)


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_schema_editor_googlesql_and_spangres_ddl(dialect: Literal["googlesql", "spangres"]) -> None:
    """SpannerSchemaEditor emits trailing PRIMARY KEY for GoogleSQL and inline PostgreSQL DDL for Spangres."""
    wrapper = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    editor = SpannerSchemaEditor(wrapper, collect_sql=True, atomic=False)

    sql, params = editor.table_sql(_LedgerEntryModel)
    assert params == []

    default_field = models.CharField(max_length=16, default="open")
    default_field.set_attributes_from_name("status")
    col_sql, col_params = editor.column_sql(_LedgerEntryModel, default_field, include_default=True)
    assert col_params == []

    if dialect == "googlesql":
        assert sql == (
            "CREATE TABLE `ledger_entries` ("
            "`id` INT64 NOT NULL GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE), "
            "`account` STRING(64) NOT NULL, "
            "`memo` STRING(MAX), "
            "`amount` NUMERIC NOT NULL"
            ") PRIMARY KEY (`id`)"
        )
        assert editor._column_default_sql(default_field) == "(%s)"
        assert col_sql == "STRING(16) DEFAULT ('open') NOT NULL"
        assert editor.sql_delete_table == "DROP TABLE %(table)s"
        assert editor.sql_create_column == "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"
        assert editor.sql_alter_column_type == "ALTER COLUMN %(column)s %(type)s"
        assert editor.sql_alter_column_null == "ALTER COLUMN %(column)s %(type)s"
        assert editor.sql_alter_column_not_null == "ALTER COLUMN %(column)s %(type)s NOT NULL"
        assert editor.sql_create_unique == "CREATE UNIQUE INDEX %(name)s ON %(table)s (%(columns)s)"
        assert editor.sql_delete_unique == "DROP INDEX %(name)s"
        assert editor.sql_delete_index == "DROP INDEX %(name)s"
        assert editor.quote_value(b"\x01\xab") == "FROM_HEX('01ab')"
        assert editor.quote_value("a'b\\c\n\r\t") == "'a\\'b\\\\c\\n\\r\\t'"

        old_account = _LedgerEntryModel._meta.get_field("account")
        nullable_account = models.CharField(max_length=64, null=True)
        nullable_account.set_attributes_from_name("account")
        nullable_account.model = _LedgerEntryModel
        not_null_account = models.CharField(max_length=64, null=False)
        not_null_account.set_attributes_from_name("account")
        not_null_account.model = _LedgerEntryModel
        editor_any = cast("Any", editor)
        assert editor_any._alter_column_null_sql(_LedgerEntryModel, old_account, nullable_account) == (
            "ALTER COLUMN `account` STRING(64)",
            [],
        )
        assert editor_any._alter_column_null_sql(_LedgerEntryModel, nullable_account, not_null_account) == (
            "ALTER COLUMN `account` STRING(64) NOT NULL",
            [],
        )
        unique_stmt = editor_any._create_unique_sql(_LedgerEntryModel, [old_account], name="uq_ledger_account")
        assert str(unique_stmt) == "CREATE UNIQUE INDEX `uq_ledger_account` ON `ledger_entries` (`account`)"
        drop_unique_stmt = editor_any._delete_unique_sql(_LedgerEntryModel, "uq_ledger_account")
        assert str(drop_unique_stmt) == "DROP INDEX `uq_ledger_account`"
    else:
        assert sql == (
            'CREATE TABLE "ledger_entries" ('
            '"id" bigint NOT NULL PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, '
            '"account" varchar(64) NOT NULL, '
            '"memo" text NULL, '
            '"amount" numeric NOT NULL'
            ")"
        )
        assert editor._column_default_sql(default_field) == "%s"
        assert col_sql == "varchar(16) DEFAULT 'open' NOT NULL"
        assert editor.sql_delete_table == "DROP TABLE IF EXISTS %(table)s"
        assert editor.sql_create_column == "ALTER TABLE %(table)s ADD COLUMN %(column)s %(definition)s"
        assert editor.sql_alter_column_type == "ALTER COLUMN %(column)s TYPE %(type)s"
        assert editor.sql_alter_column_null == "ALTER COLUMN %(column)s DROP NOT NULL"
        assert editor.sql_alter_column_not_null == "ALTER COLUMN %(column)s SET NOT NULL"
        assert editor.sql_create_unique == "CREATE UNIQUE INDEX %(name)s ON %(table)s (%(columns)s)"
        assert editor.sql_delete_unique == "DROP INDEX %(name)s"
        assert editor.sql_delete_index == "DROP INDEX IF EXISTS %(name)s"
        assert editor.quote_value(b"\x01\xab") == "'\\x01ab'::bytea"
        assert editor.quote_value("a'b") == "'a''b'"

        old_account = _LedgerEntryModel._meta.get_field("account")
        nullable_account = models.CharField(max_length=64, null=True)
        nullable_account.set_attributes_from_name("account")
        nullable_account.model = _LedgerEntryModel
        not_null_account = models.CharField(max_length=64, null=False)
        not_null_account.set_attributes_from_name("account")
        not_null_account.model = _LedgerEntryModel
        editor_any = cast("Any", editor)
        assert editor_any._alter_column_null_sql(_LedgerEntryModel, old_account, nullable_account) == (
            'ALTER COLUMN "account" DROP NOT NULL',
            [],
        )
        assert editor_any._alter_column_null_sql(_LedgerEntryModel, nullable_account, not_null_account) == (
            'ALTER COLUMN "account" SET NOT NULL',
            [],
        )
        unique_stmt = editor_any._create_unique_sql(_LedgerEntryModel, [old_account], name="uq_ledger_account")
        assert str(unique_stmt) == 'CREATE UNIQUE INDEX "uq_ledger_account" ON "ledger_entries" ("account")'
        drop_unique_stmt = editor_any._delete_unique_sql(_LedgerEntryModel, "uq_ledger_account")
        assert str(drop_unique_stmt) == 'DROP INDEX "uq_ledger_account"'

    assert editor.quote_value(None) == "NULL"
    assert editor.quote_value(True) == "TRUE"
    assert editor.quote_value(False) == "FALSE"
    assert editor.quote_value(Decimal("12.34")) == "12.34"
    assert editor.prepare_default(42) == "42"


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_introspection_googlesql_and_spangres(dialect: Literal["googlesql", "spangres"]) -> None:
    """SpannerIntrospection parses tables, parameterized columns, sequences, 3-tuple relations, and constraints."""
    wrapper = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    introspection = cast("SpannerIntrospection", wrapper.introspection)

    if dialect == "googlesql":
        desc_rows: list[tuple[Any, ...]] = [
            ("id", "INT64", "NO", None),
            ("sku", "STRING(128)", "NO", None),
            ("notes", "STRING(MAX)", "YES", None),
            ("payload", "BYTES(MAX)", "YES", None),
            ("meta", "JSON", "YES", None),
        ]
        seq_rows: list[tuple[Any, ...]] = [("id", None, "BIT_REVERSED_POSITIVE")]
    else:
        desc_rows = [
            ("id", "bigint", "NO", None, None, None, None),
            ("sku", "character varying", "NO", None, 128, None, None),
            ("notes", "text", "YES", None, None, None, None),
            ("payload", "bytea", "YES", None, None, None, None),
            ("meta", "jsonb", "YES", None, None, None, None),
        ]
        seq_rows = [("id", "nextval('ledger_id_seq')", None)]

    cursor = _RecordingCursor(
        result_sets=[
            [("ledger_entries", "BASE TABLE"), ("ledger_summary", "VIEW")],
            desc_rows,
            seq_rows,
            [("account_id", "id", "accounts", "CASCADE"), ("owner_id", "id", "users", "NO ACTION")],
            [
                ("PK_ledger_entries", "PRIMARY KEY", "id", None, None),
                ("FK_ledger_account", "FOREIGN KEY", "account_id", "accounts", "id"),
                ("CK_ledger_positive", "CHECK", None, None, None),
            ],
            [
                ("idx_ledger_sku", True, "sku", "ASC"),
                ("idx_ledger_created", False, "created_at", "DESC"),
                ("idx_ledger_composite", False, "account", "ASC"),
                ("idx_ledger_composite", False, "created_at", "DESC"),
            ],
        ]
    )

    tables = introspection.get_table_list(cursor)
    assert [(t.name, t.type) for t in tables] == [("ledger_entries", "t"), ("ledger_summary", "v")]
    expected_schema = "public" if dialect == "spangres" else ""
    assert cursor.executed[0][1] == [expected_schema]

    fields: list[Any] = introspection.get_table_description(cursor, "ledger_entries")
    assert [f.name for f in fields] == ["id", "sku", "notes", "payload", "meta"]
    assert fields[1].internal_size == 128
    assert fields[2].internal_size is None
    assert fields[0].null_ok is False
    assert fields[2].null_ok is True
    assert introspection.get_field_type(fields[0].type_code, fields[0]) == "BigIntegerField"
    assert introspection.get_field_type(fields[1].type_code, fields[1]) == "CharField"
    assert introspection.get_field_type(fields[3].type_code, fields[3]) == "BinaryField"
    assert introspection.get_field_type(fields[4].type_code, fields[4]) == "JSONField"
    if dialect == "googlesql":
        assert fields[1].type_code == "STRING"
        assert fields[2].type_code == "STRING"
        assert fields[3].type_code == "BYTES"
        assert introspection.get_field_type("STRING(64)", fields[1]) == "CharField"
        assert introspection.get_field_type("BYTES(MAX)", fields[3]) == "BinaryField"

    sequences = introspection.get_sequences(cursor, "ledger_entries")
    assert sequences == [{"table": "ledger_entries", "column": "id"}]
    if dialect == "googlesql":
        seq_query_sql = cursor.executed[-1][0]
        assert "column_default" in seq_query_sql
        assert "GET_NEXT_SEQUENCE_VALUE" in seq_query_sql

    relations = introspection.get_relations(cursor, "ledger_entries")
    assert relations == {
        "account_id": ("id", "accounts", introspection.on_delete_types["CASCADE"]),
        "owner_id": ("id", "users", introspection.on_delete_types["NO ACTION"]),
    }

    constraints = introspection.get_constraints(cursor, "ledger_entries")
    assert constraints["PK_ledger_entries"]["primary_key"] is True
    assert constraints["PK_ledger_entries"]["columns"] == ["id"]
    assert constraints["FK_ledger_account"]["foreign_key"] == ("accounts", "id")
    assert constraints["CK_ledger_positive"]["check"] is True
    assert constraints["idx_ledger_sku"]["unique"] is True
    assert constraints["idx_ledger_sku"]["index"] is True
    assert constraints["idx_ledger_sku"]["columns"] == ["sku"]
    assert constraints["idx_ledger_created"]["orders"] == ["DESC"]
    assert constraints["idx_ledger_composite"]["columns"] == ["account", "created_at"]
    assert constraints["idx_ledger_composite"]["orders"] == ["ASC", "DESC"]
    assert constraints["idx_ledger_composite"]["index"] is True
    assert constraints["idx_ledger_composite"]["unique"] is False

    index_query_sql, index_query_params = cursor.executed[-1]
    expected_schema = "" if dialect == "googlesql" else "public"
    assert "idx.table_schema = %s" in index_query_sql
    assert index_query_params == [expected_schema, "ledger_entries"]
    assert "idx.index_type != 'PRIMARY_KEY'" in index_query_sql
    if dialect == "googlesql":
        assert "COALESCE(idx.spanner_is_managed, FALSE) = FALSE" in index_query_sql
    else:
        assert "spanner_is_managed" not in index_query_sql


@pytest.mark.parametrize(
    "settings_dict",
    [
        {"INSTANCE": "i1", "NAME": "d1"},
        {"PROJECT": "p1", "NAME": "d1"},
        {"PROJECT": "p1", "INSTANCE": "i1"},
    ],
)
def test_spanner_get_connection_params_requires_identifiers(settings_dict: dict[str, Any]) -> None:
    """Missing project_id, instance_id, or database_id must raise ImproperConfigurationError."""
    wrapper = DatabaseWrapper(settings_dict)
    with pytest.raises(ImproperConfigurationError):
        wrapper.get_connection_params()


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_schema_editor_unique_fields_emit_create_unique_index(
    dialect: Literal["googlesql", "spangres"],
) -> None:
    """Unique fields strip inline UNIQUE constraints and defer CREATE UNIQUE INDEX on both dialects."""

    class _UniqueAccountModel(models.Model):
        id = models.AutoField(primary_key=True)
        code = models.CharField(max_length=32, unique=True)

        class Meta:
            app_label = f"spanner_unique_{dialect}"
            db_table = "spanner_unique_accounts"
            managed = False

    wrapper = DatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    with SpannerSchemaEditor(wrapper, collect_sql=True, atomic=False) as editor:
        editor.create_model(_UniqueAccountModel)
    collected = "\n".join(str(stmt) for stmt in editor.collected_sql)
    assert "CREATE TABLE" in collected
    assert " UNIQUE," not in collected
    assert " UNIQUE)" not in collected
    assert "CREATE UNIQUE INDEX" in collected
