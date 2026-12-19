"""Unit and live :memory: integration tests for the Vertebra Django DuckDB backend."""

import datetime
import functools
import uuid
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import django
import pytest
from django.conf import settings
from django.core.management.color import no_style
from django.db import models
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.models.functions import TruncDate, TruncTime
from django.db.models.sql import InsertQuery, Query
from django.test import override_settings

from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.extensions.django.db.backends.duckdb import DatabaseWrapper as ExportedDatabaseWrapper
from vertebra.extensions.django.db.backends.duckdb.base import (
    DatabaseWrapper,
    DuckDBClient,
    DuckDBCreation,
    DuckDBCursorWrapper,
    DuckDBFeatures,
    DuckDBValidation,
    _format_to_qmark,
)
from vertebra.extensions.django.db.backends.duckdb.introspection import DuckDBIntrospection
from vertebra.extensions.django.db.backends.duckdb.operations import DuckDBOperations
from vertebra.extensions.django.db.backends.duckdb.schema import DuckDBSchemaEditor

if TYPE_CHECKING:
    from pathlib import Path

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


def _make_wrapper(settings_dict: dict[str, Any] | None = None) -> DatabaseWrapper:
    """Create an isolated in-memory DuckDB ``DatabaseWrapper`` for testing."""
    return DatabaseWrapper(settings_dict or {"NAME": ":memory:"})


def test_duckdb_wrapper_config_and_live_connection(tmp_path: "Path") -> None:
    """Verify DuckDBConfig construction, live :memory: connection, version query, and creation lifecycle."""
    assert ExportedDatabaseWrapper is DatabaseWrapper
    wrapper = _make_wrapper(
        {
            "NAME": ":memory:",
            "OPTIONS": {
                "threads": 2,
                "memory_limit_mb": 256,
                "parquet_metadata_cache": True,
                "httpfs_connection_caching": True,
                "enable_http_metadata_cache": True,
                "config": {"preserve_insertion_order": "true"},
            },
        }
    )
    assert isinstance(wrapper, BaseDatabaseWrapper)
    assert wrapper.vendor == "duckdb"
    assert wrapper.display_name == "DuckDB (Vertebra)"
    assert wrapper.driver_scheme == "duckdb"
    assert wrapper.client_class is DuckDBClient
    assert wrapper.creation_class is DuckDBCreation
    assert wrapper.features_class is DuckDBFeatures
    assert wrapper.ops_class is DuckDBOperations
    assert wrapper.validation_class is DuckDBValidation
    assert wrapper.introspection_class is DuckDBIntrospection
    assert wrapper.SchemaEditorClass is DuckDBSchemaEditor

    params = wrapper.get_connection_params()
    cfg = params["config"]
    assert isinstance(cfg, DuckDBConfig)
    assert cfg.resolved_path() == ":memory:"
    assert cfg.threads == 2
    assert cfg.memory_limit_mb == 256
    assert cfg.parquet_metadata_cache is True
    assert cfg.httpfs_connection_caching is True
    assert cfg.enable_http_metadata_cache is True
    assert cfg.config == {"preserve_insertion_order": "true"}

    version = wrapper.get_database_version()
    assert len(version) >= 2
    assert all(part >= 0 for part in version)

    wrapper.ensure_connection()
    assert wrapper.is_usable() is True
    wrapper.close()
    assert wrapper.is_usable() is False

    dsn_wrapper = _make_wrapper(
        {
            "NAME": "ignored.duckdb",
            "OPTIONS": {
                "dsn": f"duckdb:///{tmp_path / 'explicit.duckdb'}",
                "read_only": False,
                "init_statements": ["SELECT 1"],
            },
        }
    )
    dsn_cfg = dsn_wrapper.get_connection_params()["config"]
    assert isinstance(dsn_cfg, DuckDBConfig)
    assert dsn_cfg.resolved_path().endswith("explicit.duckdb")
    assert dsn_cfg.init_statements == ("SELECT 1",)

    cmd_args, cmd_env = DuckDBClient.settings_to_cmd_args_env({"NAME": str(tmp_path / "cli.duckdb")}, ["-readonly"])
    assert cmd_args == ["duckdb", str(tmp_path / "cli.duckdb"), "-readonly"]
    assert cmd_env is None

    assert isinstance(wrapper.creation, DuckDBCreation)
    assert wrapper.creation._get_test_db_name() == ":memory:"
    assert wrapper.creation._create_test_db(verbosity=0, autoclobber=True) == ":memory:"
    wrapper.creation._destroy_test_db(":memory:", verbosity=0)

    nested_wrapper = _make_wrapper({"NAME": "/tmp/app.duckdb"})
    assert isinstance(nested_wrapper.creation, DuckDBCreation)
    assert nested_wrapper.creation._get_test_db_name() == "/tmp/test_app.duckdb"
    relative_wrapper = _make_wrapper({"NAME": "app.duckdb"})
    assert isinstance(relative_wrapper.creation, DuckDBCreation)
    assert relative_wrapper.creation._get_test_db_name() == "test_app.duckdb"

    file_db = tmp_path / "test_lifecycle.duckdb"
    file_wrapper = _make_wrapper({"NAME": str(file_db), "TEST": {"NAME": str(file_db)}})
    assert isinstance(file_wrapper.creation, DuckDBCreation)
    created_name = file_wrapper.creation._create_test_db(verbosity=0, autoclobber=True)
    assert created_name == str(file_db)
    file_db.write_bytes(b"")
    file_wrapper.creation._destroy_test_db(created_name, verbosity=0)
    assert not file_db.exists()


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT %s, %s", "SELECT ?, ?"),
        ("SELECT 10 %% 3, %s", "SELECT 10 % 3, ?"),
        ("SELECT 'literal %s' AS txt, %s", "SELECT 'literal %s' AS txt, ?"),
        ('SELECT "col %s" FROM tbl WHERE x = %s', 'SELECT "col %s" FROM tbl WHERE x = ?'),
        ("SELECT %s -- comment %s\nWHERE a = %s", "SELECT ? -- comment %s\nWHERE a = ?"),
        ("SELECT /* block %s */ %s", "SELECT /* block %s */ ?"),
        ("SELECT 'escaped ''%s'' %%' WHERE k = %s", "SELECT 'escaped ''%s'' %' WHERE k = ?"),
    ],
)
def test_duckdb_cursor_wrapper_placeholder_translation(sql: str, expected: str) -> None:
    """Verify %s -> ? translation outside quotes/comments and live parameterized execution."""
    assert DuckDBCursorWrapper.__slots__ == ()
    assert _format_to_qmark(sql) == expected

    wrapper = _make_wrapper()
    try:
        with wrapper.cursor() as cursor:
            assert isinstance(cursor.cursor, DuckDBCursorWrapper)
            cursor.execute("SELECT %s, %s, 'literal %s'", [42, "duck"])
            row = cursor.fetchone()
            assert row == (42, "duck", "literal %s")

            cursor.execute("CREATE TABLE batch_items (id INTEGER, label VARCHAR)")
            cursor.executemany(
                "INSERT INTO batch_items (id, label) VALUES (%s, %s)",
                [(1, "alpha"), (2, "beta")],
            )
            cursor.execute("SELECT id, label FROM batch_items ORDER BY id")
            assert cursor.fetchall() == [(1, "alpha"), (2, "beta")]
    finally:
        wrapper.close()


@pytest.mark.parametrize(
    ("low_mark", "high_mark", "expected_sql"),
    [
        (0, None, ""),
        (0, 10, "LIMIT 10"),
        (5, None, "OFFSET 5"),
        (5, 15, "LIMIT 10 OFFSET 5"),
        (10, 10, "LIMIT 0 OFFSET 10"),
    ],
)
def test_duckdb_limit_offset_sql(low_mark: int, high_mark: int | None, expected_sql: str) -> None:
    """Verify LIMIT/OFFSET SQL compilation across boundary slice bounds."""
    wrapper = _make_wrapper()
    assert wrapper.ops.limit_offset_sql(low_mark, high_mark) == expected_sql


def test_duckdb_operations_and_features() -> None:
    """Verify DuckDBOperations SQL helpers, complete data_types, and DuckDBFeatures flags."""
    wrapper = _make_wrapper()
    assert isinstance(wrapper.ops, DuckDBOperations)
    assert isinstance(wrapper.features, DuckDBFeatures)
    ops = wrapper.ops
    features = wrapper.features

    assert ops.max_name_length() == 63
    no_limit_fn: Any = ops.no_limit_value
    assert no_limit_fn() is None
    assert ops.quote_name("users") == '"users"'
    assert ops.quote_name('"users"') == '"users"'
    assert ops.quote_name('my"table') == '"my""table"'
    assert ops.quote_name('"') == '""""'
    assert ops.lookup_cast("icontains", "UUIDField") == "UPPER(CAST(%s AS VARCHAR))"
    assert ops.lookup_cast("contains", "UUIDField") == "CAST(%s AS VARCHAR)"
    assert ops.lookup_cast("icontains", "CharField") == "UPPER(CAST(%s AS VARCHAR))"
    assert ops.lookup_cast("contains", "CharField") == "CAST(%s AS VARCHAR)"
    assert ops.lookup_cast("exact", "CharField") == "%s"
    assert ops.returning_columns([]) == ("", ())

    class _FakeMeta:
        db_table = "orders"

    class _FakeModel:
        _meta = _FakeMeta()

    class _FakeField:
        model = _FakeModel
        column = "id"

    assert ops.returning_columns([_FakeField()]) == ('RETURNING "orders"."id"', ())

    assert ops.date_extract_sql("year", '"created_at"', []) == ('EXTRACT(YEAR FROM "created_at")', ())
    assert ops.date_extract_sql("week_day", '"created_at"', []) == ('EXTRACT(DOW FROM "created_at") + 1', ())
    assert ops.date_extract_sql("iso_week_day", '"created_at"', []) == ('EXTRACT(ISODOW FROM "created_at")', ())
    assert ops.date_extract_sql("iso_year", '"created_at"', []) == ('EXTRACT(ISOYEAR FROM "created_at")', ())
    assert ops.datetime_extract_sql("month", '"ts"', [], None) == ('EXTRACT(MONTH FROM "ts")', ())
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.date_extract_sql("year FROM x); DROP TABLE t; --", '"created_at"', [])
    with pytest.raises(ValueError, match="Invalid lookup type"):
        ops.datetime_extract_sql("month; SELECT 1", '"ts"', [], None)
    assert ops.datetime_cast_date_sql('"ts"', [], None) == ('CAST("ts" AS DATE)', ())
    assert ops.datetime_cast_time_sql('"ts"', [], None) == ('CAST("ts" AS TIME)', ())
    assert ops.datetime_cast_date_sql('"ts"', [], "UTC+02:00") == (
        'CAST(("ts" + (INTERVAL 1 SECOND * %s)) AS DATE)',
        (7200,),
    )
    with override_settings(USE_TZ=False):
        assert ops._convert_field_to_tz('"ts"', [], "UTC+02:00") == ('"ts"', ())
    assert ops.date_trunc_sql("day", '"ts"', []) == ('DATE_TRUNC(%s, "ts")', ("day",))
    assert ops.datetime_trunc_sql("hour", '"ts"', [], None) == ('DATE_TRUNC(%s, "ts")', ("hour",))
    assert ops.time_trunc_sql("minute", '"ts"', []) == (
        "CAST(DATE_TRUNC(%s, (DATE '1970-01-01' + CAST(\"ts\" AS TIME))) AS TIME)",
        ("minute",),
    )

    assert ops.regex_lookup("regex") == "REGEXP_MATCHES(%s, %s)"
    assert ops.regex_lookup("iregex") == "REGEXP_MATCHES(%s, %s, 'i')"
    assert ops.format_for_duration_arithmetic('"dur"') == '"dur"'
    assert ops.prep_for_iexact_query("100%_raw") == "100%_raw"
    assert ops.fk_on_delete_sql("") == ""
    with pytest.raises(NotImplementedError):
        ops.fk_on_delete_sql("CASCADE")

    assert ops.subtract_temporals("DateField", ("a", ()), ("b", ())) == ("(INTERVAL 1 DAY * (a - b))", ())
    assert ops.subtract_temporals("DateTimeField", ("a", (1,)), ("b", (2,))) == ("(a - b)", (1, 2))

    style = no_style()
    assert ops.sql_flush(style, []) == []
    assert ops.sql_flush(style, ["items", "orders"]) == [
        'DELETE FROM "items";',
        'DELETE FROM "orders";',
    ]
    assert ops.sequence_reset_by_name_sql(style, [{"table": "items", "column": "id", "name": "items_id_seq"}]) == [
        'ALTER TABLE "items" ALTER COLUMN "id" DROP DEFAULT;',
        'CREATE OR REPLACE SEQUENCE "items_id_seq" START 1;',
        'ALTER TABLE "items" ALTER COLUMN "id" SET DEFAULT nextval(\'items_id_seq\');',
    ]

    expected_types = {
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
    for field_name, sql_type in expected_types.items():
        assert wrapper.data_types[field_name] == sql_type
    assert wrapper.data_type_check_constraints == {
        "PositiveBigIntegerField": '"%(column)s" >= 0',
        "PositiveIntegerField": '"%(column)s" >= 0',
        "PositiveSmallIntegerField": '"%(column)s" >= 0',
    }

    assert features.supports_transactions is True
    assert features.uses_savepoints is True
    assert features.can_release_savepoints is True
    assert features.can_return_columns_from_insert is True
    assert features.can_return_rows_from_bulk_insert is True
    assert features.has_native_uuid_field is True
    assert features.has_native_json_field is True
    assert features.has_native_duration_field is True
    assert features.supports_paramstyle_pyformat is False


def test_duckdb_schema_editor_and_live_orm_roundtrip() -> None:
    """Verify sequence-backed AutoField DDL, live ORM SQL compilation, savepoints, and migrations."""

    class DuckItem(models.Model):
        id = models.AutoField(primary_key=True)
        name = models.CharField(max_length=120)
        count = models.PositiveIntegerField(default=0)
        active = models.BooleanField(default=True)
        created_at = models.DateTimeField(null=True)
        payload = models.JSONField(null=True)
        external_id = models.UUIDField(null=True)

        class Meta:
            app_label = "vertebra_django_duckdb_test"
            db_table = "duck_items"
            managed = False

    wrapper = _make_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            assert isinstance(editor, DuckDBSchemaEditor)
            assert editor.quote_value(None) == "NULL"
            assert editor.quote_value(True) == "TRUE"
            assert editor.quote_value(False) == "FALSE"
            assert editor.quote_value(Decimal("12.50")) == "12.50"
            assert editor.quote_value(b"\xde\xad") == "from_hex('dead')"
            assert editor.quote_value(b"") == "from_hex('')"
            assert editor.quote_value("o'reilly") == "'o''reilly'"
            assert editor.prepare_default("ok") == "'ok'"
            assert isinstance(wrapper.ops, DuckDBOperations)
            long_seq = editor._sequence_name("a" * 60, "very_long_primary_key_column")
            assert len(long_seq) <= wrapper.ops.max_name_length()
            assert long_seq.endswith("_seq")

            editor.create_model(DuckItem)

        ts = datetime.datetime(2026, 4, 15, 12, 30, 0, tzinfo=datetime.UTC)
        uid1 = uuid.UUID("11111111-2222-3333-4444-555555555555")
        uid2 = uuid.UUID("66666666-7777-8888-9999-aaaaaaaaaaaa")

        insert_query = InsertQuery(DuckItem)
        insert_fields: list[Any] = [
            DuckItem._meta.get_field("name"),
            DuckItem._meta.get_field("count"),
            DuckItem._meta.get_field("active"),
            DuckItem._meta.get_field("created_at"),
            DuckItem._meta.get_field("payload"),
            DuckItem._meta.get_field("external_id"),
        ]
        objs: list[models.Model] = [
            DuckItem(name="widget", count=3, active=True, created_at=ts, payload={"k": "v"}, external_id=uid1),
            DuckItem(name="gadget", count=7, active=False, created_at=ts, payload={"k": "v2"}, external_id=uid2),
        ]
        insert_query.insert_values(insert_fields, objs)
        compiler = insert_query.get_compiler(connection=wrapper)
        returned = compiler.execute_sql(returning_fields=[DuckItem._meta.pk])
        assert returned == [(1,), (2,)]

        select_query = Query(DuckItem)
        select_query.add_fields(["id", "name", "count", "active"])
        select_compiler = select_query.get_compiler(connection=wrapper)
        select_sql, select_params = select_compiler.as_sql()
        with wrapper.cursor() as cursor:
            cursor.execute(f"{select_sql} ORDER BY id", select_params)
            rows = cursor.fetchall()
            assert rows == [(1, "widget", 3, True), (2, "gadget", 7, False)]

            cursor.execute("UPDATE duck_items SET count = %s WHERE id = %s", [10, 1])
            cursor.execute("SELECT count FROM duck_items WHERE id = %s", [1])
            assert cursor.fetchone() == (10,)

            cursor.execute("BEGIN")
            cursor.execute("SAVEPOINT sp_test")
            cursor.execute("DELETE FROM duck_items WHERE id = %s", [2])
            cursor.execute("ROLLBACK TO SAVEPOINT sp_test")
            cursor.execute("RELEASE SAVEPOINT sp_test")
            cursor.execute("COMMIT")
            cursor.execute("SELECT COUNT(*) FROM duck_items")
            assert cursor.fetchone() == (2,)

        new_field = models.CharField(max_length=50, default="open")
        new_field.set_attributes_from_name("status")
        with wrapper.schema_editor() as editor:
            editor.add_field(DuckItem, new_field)
            editor.remove_field(DuckItem, new_field)
            editor.delete_model(DuckItem)

        with wrapper.cursor() as cursor:
            table_names = [info.name for info in wrapper.introspection.get_table_list(cursor)]
            assert "duck_items" not in table_names
            cursor.execute(
                "SELECT sequence_name FROM duckdb_sequences() WHERE sequence_name = %s", ["duck_items_id_seq"]
            )
            assert cursor.fetchall() == []
    finally:
        wrapper.close()


def test_duckdb_introspection_live_tables_columns_and_constraints() -> None:
    """Verify live DuckDB introspection for tables, views, columns, sequences, relations, and constraints."""

    class DuckParent(models.Model):
        id = models.AutoField(primary_key=True)
        code = models.CharField(max_length=40, unique=True)
        score = models.PositiveIntegerField()

        class Meta:
            app_label = "vertebra_django_duckdb_introspection"
            db_table = "duck_parent"
            managed = False

    class DuckChild(models.Model):
        id = models.BigAutoField(primary_key=True)
        parent = models.ForeignKey(DuckParent, on_delete=models.DO_NOTHING)
        label = models.CharField(max_length=100, db_index=True)

        class Meta:
            app_label = "vertebra_django_duckdb_introspection"
            db_table = "duck_child"
            managed = False

    wrapper = _make_wrapper()
    try:
        label_index = models.Index(fields=["label"], name="idx_duck_child_label")
        with wrapper.schema_editor() as editor:
            editor.create_model(DuckParent)
            editor.create_model(DuckChild)
            editor.add_index(DuckChild, label_index)

        with wrapper.cursor() as cursor:
            cursor.execute("CREATE VIEW duck_parent_view AS SELECT id, code FROM duck_parent")

            tables = {info.name: info.type for info in wrapper.introspection.get_table_list(cursor)}
            assert tables["duck_parent"] == "t"
            assert tables["duck_child"] == "t"
            assert tables["duck_parent_view"] == "v"

            desc = {col.name: col for col in wrapper.introspection.get_table_description(cursor, "duck_parent")}
            assert list(desc) == ["id", "code", "score"]
            assert wrapper.introspection.data_types_reverse[desc["id"].type_code] == "IntegerField"
            assert wrapper.introspection.data_types_reverse[desc["code"].type_code] == "CharField"
            assert desc["id"].null_ok is False
            assert desc["id"].default is not None
            assert "nextval" in str(desc["id"].default).lower()

            parent_seqs = wrapper.introspection.get_sequences(cursor, "duck_parent")
            assert parent_seqs == [{"table": "duck_parent", "column": "id", "name": "duck_parent_id_seq"}]
            child_seqs = wrapper.introspection.get_sequences(cursor, "duck_child")
            assert child_seqs == [{"table": "duck_child", "column": "id", "name": "duck_child_id_seq"}]

            assert isinstance(wrapper.introspection, DuckDBIntrospection)
            relations = wrapper.introspection.get_relations(cursor, "duck_child")
            assert "parent_id" in relations
            ref_col, ref_table, db_on_delete = relations["parent_id"]
            assert (ref_col, ref_table) == ("id", "duck_parent")
            assert db_on_delete is None

            parent_constraints = wrapper.introspection.get_constraints(cursor, "duck_parent")
            assert any(
                c["primary_key"] and not c["index"] and c["type"] is None and c["columns"] == ["id"]
                for c in parent_constraints.values()
            )
            assert any(
                c["unique"] and not c["index"] and c["type"] is None and c["columns"] == ["code"]
                for c in parent_constraints.values()
            )
            assert any(c["check"] and not c["index"] and c["type"] is None for c in parent_constraints.values())

            child_constraints = wrapper.introspection.get_constraints(cursor, "duck_child")
            assert any(c["foreign_key"] == ("duck_parent", "id") for c in child_constraints.values())
            assert any(
                c["index"] and c["type"] == "idx" and not c["primary_key"] and c["columns"] == ["label"]
                for c in child_constraints.values()
            )

            cursor.execute("INSERT INTO duck_parent (code, score) VALUES (%s, %s) RETURNING id", ["p1", 5])
            assert cursor.fetchone() == (1,)
            flush_sql = wrapper.ops.sql_flush(no_style(), ["duck_child", "duck_parent"], reset_sequences=True)
            for stmt in flush_sql:
                cursor.execute(stmt)
            cursor.execute("INSERT INTO duck_parent (code, score) VALUES (%s, %s) RETURNING id", ["p2", 9])
            assert cursor.fetchone() == (1,)
    finally:
        wrapper.close()


def test_duckdb_live_binary_like_escape_and_temporal_queries() -> None:
    """Verify binary literal round-trip, time_trunc_sql, TruncDate, and TruncTime."""
    duck_event = _duck_event_model()
    wrapper = _make_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(duck_event)
            dead_literal = editor.quote_value(b"\xde\xad")
            empty_literal = editor.quote_value(b"")

        with wrapper.cursor() as cursor:
            cursor.execute(f"SELECT {dead_literal}, {empty_literal}")
            assert cursor.fetchone() == (b"\xde\xad", b"")

        ts_utc = datetime.datetime(2026, 4, 15, 23, 34, 56, tzinfo=datetime.UTC)
        start_t = datetime.time(14, 45, 30)
        insert_query = InsertQuery(duck_event)
        insert_fields: list[Any] = [
            duck_event._meta.get_field("label"),
            duck_event._meta.get_field("occurred_at"),
            duck_event._meta.get_field("start_time"),
        ]
        objs: list[models.Model] = [
            duck_event(label="save 100% now", occurred_at=ts_utc, start_time=start_t),
        ]
        insert_query.insert_values(insert_fields, objs)
        insert_query.get_compiler(connection=wrapper).execute_sql()

        assert isinstance(wrapper.ops, DuckDBOperations)
        with wrapper.cursor() as cursor:
            t_sql, t_params = wrapper.ops.time_trunc_sql("minute", '"start_time"', [])
            cursor.execute(f"SELECT {t_sql} FROM duck_events LIMIT 1", t_params)
            assert cursor.fetchone() == (datetime.time(14, 45, 0),)

            ts_trunc_sql, ts_trunc_params = wrapper.ops.time_trunc_sql("hour", '"occurred_at"', [])
            cursor.execute(f"SELECT {ts_trunc_sql} FROM duck_events LIMIT 1", ts_trunc_params)
            assert cursor.fetchone() == (datetime.time(23, 0, 0),)

        tz_plus2 = datetime.timezone(datetime.timedelta(hours=2))
        trunc_query = Query(duck_event)
        trunc_query.add_annotation(TruncDate("occurred_at", tzinfo=datetime.UTC), "d_utc")
        trunc_query.add_annotation(TruncTime("occurred_at", tzinfo=datetime.UTC), "t_utc")
        trunc_query.add_annotation(TruncDate("occurred_at", tzinfo=tz_plus2), "d_plus2")
        trunc_query.add_annotation(TruncTime("occurred_at", tzinfo=tz_plus2), "t_plus2")
        trunc_query.set_values(["d_utc", "t_utc", "d_plus2", "t_plus2"])
        trunc_sql, trunc_params = trunc_query.get_compiler(connection=wrapper).as_sql()
        with wrapper.cursor() as cursor:
            cursor.execute(f"{trunc_sql} LIMIT 1", trunc_params)
            assert cursor.fetchone() == (
                datetime.date(2026, 4, 15),
                datetime.time(23, 34, 56),
                datetime.date(2026, 4, 16),
                datetime.time(1, 34, 56),
            )
    finally:
        wrapper.close()


@pytest.mark.parametrize(
    ("needle", "expected_labels"),
    [
        ("100%", ["save 100% now"]),
        ("a_b", ["code a_b"]),
    ],
)
def test_duckdb_live_like_escape_contains(needle: str, expected_labels: list[str]) -> None:
    """Verify LIKE ESCAPE handling isolates literal percent and underscore characters."""
    duck_event = _duck_event_model()
    wrapper = _make_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(duck_event)

        ts_utc = datetime.datetime(2026, 4, 15, 23, 34, 56, tzinfo=datetime.UTC)
        start_t = datetime.time(14, 45, 30)
        insert_query = InsertQuery(duck_event)
        insert_fields: list[Any] = [
            duck_event._meta.get_field("label"),
            duck_event._meta.get_field("occurred_at"),
            duck_event._meta.get_field("start_time"),
        ]
        objs: list[models.Model] = [
            duck_event(label="save 100% now", occurred_at=ts_utc, start_time=start_t),
            duck_event(label="save 1000 now", occurred_at=ts_utc, start_time=start_t),
            duck_event(label="code a_b", occurred_at=ts_utc, start_time=start_t),
            duck_event(label="code axb", occurred_at=ts_utc, start_time=start_t),
        ]
        insert_query.insert_values(insert_fields, objs)
        insert_query.get_compiler(connection=wrapper).execute_sql()

        like_query = Query(duck_event)
        like_query.add_q(models.Q(label__contains=needle))
        like_query.add_fields(["label"])
        sql, params = like_query.get_compiler(connection=wrapper).as_sql()
        with wrapper.cursor() as cursor:
            cursor.execute(sql, params)
            assert [row[0] for row in cursor.fetchall()] == expected_labels
    finally:
        wrapper.close()


def test_duckdb_schema_alter_db_index_and_add_auto_field() -> None:
    """Verify alter_field removing db_index and add_field creating sequences for AutoField."""

    class DuckAlterModel(models.Model):
        id = models.AutoField(primary_key=True)
        code = models.CharField(max_length=40, unique=True)
        tag = models.CharField(max_length=40, db_index=True)

        class Meta:
            app_label = "vertebra_django_duckdb_alter"
            db_table = "duck_alter_model"

    wrapper = _make_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(DuckAlterModel)

        old_tag = DuckAlterModel._meta.get_field("tag")
        new_tag = models.CharField(max_length=40, db_index=False)
        new_tag.set_attributes_from_name("tag")
        with wrapper.schema_editor() as editor:
            editor.alter_field(DuckAlterModel, old_tag, new_tag)

        with wrapper.cursor() as cursor:
            constraints = wrapper.introspection.get_constraints(cursor, "duck_alter_model")
            assert not any(c["index"] and c["columns"] == ["tag"] for c in constraints.values())

        auto_field = models.BigAutoField(null=True)
        auto_field.set_attributes_from_name("seq_num")
        with wrapper.schema_editor() as editor:
            editor.add_field(DuckAlterModel, auto_field)

        with wrapper.cursor() as cursor:
            cursor.execute(
                "SELECT sequence_name FROM duckdb_sequences() WHERE sequence_name = %s",
                ["duck_alter_model_seq_num_seq"],
            )
            assert cursor.fetchall() == [("duck_alter_model_seq_num_seq",)]
    finally:
        wrapper.close()


def test_duckdb_operations_convert_field_to_tz_uses_at_time_zone_for_iana() -> None:
    """IANA timezone names must emit SQL AT TIME ZONE expressions instead of static current UTC offsets."""
    wrapper = _make_wrapper()
    try:
        ops = DuckDBOperations(wrapper)
        with override_settings(USE_TZ=True, TIME_ZONE="UTC"):
            sql, params = ops._convert_field_to_tz("created_at", [], "America/New_York")
            assert sql == "((created_at AT TIME ZONE %s) AT TIME ZONE %s)"
            assert params == ("UTC", "America/New_York")

        with override_settings(USE_TZ=True, TIME_ZONE="UTC"), pytest.raises(ValueError, match="Unknown timezone"):
            ops._convert_field_to_tz("created_at", [], "Invalid/Zone_Name")
    finally:
        wrapper.close()


@functools.cache
def _duck_event_model() -> type[models.Model]:
    """Build and cache the unmanaged DuckEvent model for DuckDB query tests."""

    class DuckEvent(models.Model):
        id = models.AutoField(primary_key=True)
        label = models.CharField(max_length=120)
        occurred_at = models.DateTimeField()
        start_time = models.TimeField()

        class Meta:
            app_label = "vertebra_django_duckdb_temporal"
            db_table = "duck_events"
            managed = False

    return DuckEvent
