"""Offline unit tests for the Django SQL Server (MSSQL) database backend and T-SQL compiler."""

import contextlib
from decimal import Decimal
from typing import Any, cast

import django
import pytest
from django.apps import apps
from django.conf import settings
from django.core.management.color import no_style
from django.db import models
from django.db.models import F, Q, Window
from django.db.models.fields.composite import CompositePrimaryKey
from django.db.models.functions import RowNumber
from django.db.models.sql import InsertQuery, Query
from django.db.utils import NotSupportedError

from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.cloud import AzureEntraTokenProvider
from vertebra.extensions.django.db.backends.mssql import DatabaseWrapper
from vertebra.extensions.django.db.backends.mssql.base import (
    MSSQLClient,
    MSSQLCreation,
    MSSQLCursorWrapper,
    MSSQLFeatures,
    MSSQLValidation,
    _format_to_qmark_mssql,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLAggregateCompiler,
    SQLCompiler,
    SQLDeleteCompiler,
    SQLInsertCompiler,
    SQLUpdateCompiler,
)
from vertebra.extensions.django.db.backends.mssql.introspection import MSSQLIntrospection
from vertebra.extensions.django.db.backends.mssql.operations import MSSQLOperations
from vertebra.extensions.django.db.backends.mssql.schema import MSSQLSchemaEditor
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
        USE_TZ=True,
    )
if not apps.ready:
    django.setup()


class _SampleItem(models.Model):
    """Unmanaged test model used to exercise MSSQLSchemaEditor and T-SQL compilers offline."""

    id = models.AutoField(primary_key=True)
    name = models.CharField(max_length=120)
    count = models.PositiveIntegerField(default=0)

    class Meta:
        app_label = "mssql_unit_tests"
        db_table = "mssql_item"
        managed = False


class _RecordingCursor:
    """Offline DB-API cursor double recording executed SQL and serving scripted result sets."""

    def __init__(
        self,
        *,
        result_sets: list[list[tuple[Any, ...]]] | None = None,
        fail_on_substring: str | None = None,
    ) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.executemany_calls: list[tuple[str, Any]] = []
        self._result_sets = list(result_sets or [])
        self._current_rows: list[tuple[Any, ...]] = []
        self._fail_on_substring = fail_on_substring
        self.closed = False

    def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))
        if self._fail_on_substring and self._fail_on_substring in sql:
            msg = f"Injected execution failure for {self._fail_on_substring}"
            raise RuntimeError(msg)
        self._current_rows = self._result_sets.pop(0) if self._result_sets else []

    def executemany(self, sql: str, params: Any) -> None:
        self.executemany_calls.append((sql, list(params)))

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._current_rows:
            return None
        return self._current_rows.pop(0)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = list(self._current_rows)
        self._current_rows = []
        return rows

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> "_RecordingCursor":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()


def _make_wrapper(overrides: dict[str, Any] | None = None) -> DatabaseWrapper:
    base_settings: dict[str, Any] = {
        "ENGINE": "vertebra.extensions.django.db.backends.mssql",
        "NAME": "appdb",
        "USER": "sa",
        "PASSWORD": "test-token-placeholder",
        "HOST": "127.0.0.1",
        "PORT": "1433",
        "OPTIONS": {"share_pool": False},
        "TEST": {"NAME": None},
    }
    if overrides:
        base_settings.update(overrides)
    return DatabaseWrapper(base_settings, alias="default")


def _model_field(name: str) -> Any:
    return _SampleItem._meta.get_field(name)


def test_mssql_wrapper_config_and_entra_tls_mapping() -> None:
    """Verify HOST\\INSTANCE, DSN, TLS/PEM, Cloud SQL, Entra, and share_pool option mapping."""
    instance_wrapper = _make_wrapper(
        {
            "HOST": r"db.internal\SQLEXPRESS",
            "PORT": "",
            "NAME": "",
            "OPTIONS": {
                "share_pool": False,
                "encryption": "required",
                "trust_server_certificate": True,
                "read_only_intent": True,
                "cloud_sql_instance": "proj:us-central1:sqlsrv",
                "cloudsql_ip_type": "PRIVATE",
                "cloudsql_auth_type": "PASSWORD",
            },
        }
    )
    cfg: MSSQLConfig = instance_wrapper.get_connection_params()["config"]
    assert cfg.host == "db.internal"
    assert cfg.instance_name == "SQLEXPRESS"
    assert cfg.port is None
    assert cfg.database == "master"
    assert cfg.encryption == "required"
    assert cfg.trust_server_certificate is True
    assert cfg.read_only_intent is True
    assert cfg.cloud_sql_instance == "proj:us-central1:sqlsrv"
    assert cfg.cloudsql_ip_type == "PRIVATE"
    assert cfg.broker is None

    pem_bundle = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
    entra_wrapper = _make_wrapper(
        {
            "HOST": "sql.example.com",
            "PORT": "1433",
            "OPTIONS": {
                "share_pool": True,
                "encryption": "strict",
                "tls_profile": "strict",
                "ca_pem": pem_bundle,
                "tenant_id": "00000000-0000-0000-0000-000000000001",
                "client_id": "test-client-id",
                "client_secret": "test-token-placeholder",
            },
        }
    )
    entra_cfg: MSSQLConfig = entra_wrapper.get_connection_params()["config"]
    assert entra_cfg.tls_profile == "strict"
    assert entra_cfg.encryption == "strict"
    assert entra_cfg.ca_pem == pem_bundle.encode("utf-8")
    assert isinstance(entra_cfg.token_provider, AzureEntraTokenProvider)
    assert entra_cfg.broker is entra_wrapper.broker

    dsn_wrapper = _make_wrapper(
        {
            "OPTIONS": {
                "share_pool": False,
                "dsn": "mssql://admin:test-token-placeholder@db.local:14330/analytics?encryption=required",
                "read_only_intent": True,
            }
        }
    )
    dsn_cfg: MSSQLConfig = dsn_wrapper.get_connection_params()["config"]
    assert dsn_cfg.host == "db.local"
    assert dsn_cfg.port == 14330
    assert dsn_cfg.database == "analytics"
    assert dsn_cfg.read_only_intent is True

    ropc_wrapper = _make_wrapper(
        {
            "OPTIONS": {
                "share_pool": False,
                "authentication": "ActiveDirectoryPassword",
            }
        }
    )
    with pytest.raises(ImproperConfigurationError):
        ropc_wrapper.get_connection_params()

    version_cursor = _RecordingCursor(result_sets=[[("16.0.4135.4",)]])
    wrapper: Any = _make_wrapper()

    @contextlib.contextmanager
    def _fake_temp_conn() -> Any:
        yield version_cursor

    wrapper.temporary_connection = _fake_temp_conn
    assert wrapper.get_database_version() == (16, 0, 4135, 4)
    assert "SERVERPROPERTY('ProductVersion')" in version_cursor.executed[0][0]

    nodb_cursor = _RecordingCursor()

    @contextlib.contextmanager
    def _fake_nodb_cursor() -> Any:
        yield nodb_cursor

    creation: Any = wrapper.creation
    creation._nodb_cursor = _fake_nodb_cursor
    created_name = creation._create_test_db(verbosity=0, autoclobber=True)
    creation._destroy_test_db(created_name, verbosity=0)
    assert nodb_cursor.executed[0][0] == f"CREATE DATABASE [{created_name}]"
    assert nodb_cursor.executed[1][0] == f"DROP DATABASE [{created_name}]"


@pytest.mark.parametrize(
    ("raw_sql", "expected_sql"),
    [
        ("SELECT %s, %s", "SELECT ?, ?"),
        ("SELECT 100%%, %s", "SELECT 100%, ?"),
        ("SELECT [col %s] FROM [tbl]]%s] WHERE [a] = %s", "SELECT [col %s] FROM [tbl]]%s] WHERE [a] = ?"),
        ('SELECT "col %s", "col ""%s""" WHERE "a" = %s', 'SELECT "col %s", "col ""%s""" WHERE "a" = ?'),
        (
            "SELECT 'literal %s', 'it''s %s', '100%%' WHERE [x] = %s",
            "SELECT 'literal %s', 'it''s %s', '100%' WHERE [x] = ?",
        ),
        ("SELECT %s -- comment %s\nWHERE [b] = %s", "SELECT ? -- comment %s\nWHERE [b] = ?"),
        ("SELECT /* block %s */ %s", "SELECT /* block %s */ ?"),
    ],
)
def test_mssql_cursor_wrapper_bracket_safe_translation(raw_sql: str, expected_sql: str) -> None:
    """Verify bracket-safe %s -> ? translation, __slots__ == (), and executemany forwarding."""
    assert MSSQLCursorWrapper.__slots__ == ()
    assert _format_to_qmark_mssql(raw_sql) == expected_sql

    raw_cursor = _RecordingCursor()
    wrapped = MSSQLCursorWrapper(raw_cursor)
    wrapped.execute(raw_sql, ("val",))
    wrapped.execute("SELECT 1")
    assert raw_cursor.executed == [(expected_sql, ("val",)), ("SELECT 1", None)]

    wrapped.executemany("INSERT INTO [t] ([col %s]) VALUES (%s)", [("a",), ("b",)])
    assert raw_cursor.executemany_calls == [("INSERT INTO [t] ([col %s]) VALUES (?)", [("a",), ("b",)])]


def test_mssql_features_and_operations() -> None:
    """Verify MSSQLFeatures, MSSQLOperations, and DatabaseWrapper field type mappings."""
    wrapper = _make_wrapper()
    assert wrapper.vendor == "mssql"
    assert wrapper.display_name == "SQL Server (Vertebra)"
    assert wrapper.driver_scheme == "mssql"
    assert wrapper.Database.paramstyle == "qmark"
    assert wrapper.client_class is MSSQLClient
    assert wrapper.creation_class is MSSQLCreation
    assert wrapper.features_class is MSSQLFeatures
    assert wrapper.introspection_class is MSSQLIntrospection
    assert wrapper.ops_class is MSSQLOperations
    assert wrapper.validation_class is MSSQLValidation
    assert wrapper.SchemaEditorClass is MSSQLSchemaEditor

    features = wrapper.features
    assert features.supports_transactions is True
    assert features.uses_savepoints is True
    assert features.can_release_savepoints is False
    assert features.can_rollback_ddl is True
    assert features.supports_sequence_reset is False
    assert features.can_return_columns_from_insert is True
    assert features.can_return_rows_from_bulk_insert is False
    assert features.has_native_uuid_field is False
    assert features.has_select_for_update is False
    assert features.max_query_params == 2100
    assert features.requires_literal_defaults is True
    assert features.supports_ignore_conflicts is False
    assert features.supports_paramstyle_pyformat is False

    ops: Any = wrapper.ops
    assert ops.max_name_length() == 128
    assert ops.quote_name("users") == "[users]"
    assert ops.quote_name("[users]") == "[users]"
    assert ops.quote_name("a]b") == "[a]]b]"
    assert ops.quote_name("[") == "[[]"
    assert ops.quote_name("]") == "[]]]"
    assert ops.quote_name("[]") == "[]"
    assert ops.no_limit_value() is None
    assert ops.limit_offset_sql(0, 5) == "OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
    assert ops.limit_offset_sql(10, 20) == "OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY"
    assert ops.limit_offset_sql(10, None) == "OFFSET 10 ROWS"
    assert ops.limit_offset_sql(0, None) == ""
    assert ops.limit_offset_sql(0, 0) == ""
    assert ops.limit_offset_sql(5, 5) == ""
    assert ops.limit_offset_sql(10, 5) == ""

    assert ops.returning_columns([]) == ("", ())
    assert ops.returning_columns([_SampleItem._meta.pk, _model_field("name")]) == (
        "OUTPUT INSERTED.[id], INSERTED.[name]",
        (),
    )

    id_cursor = _RecordingCursor(result_sets=[[(42,)]])
    assert ops.last_insert_id(id_cursor, "mssql_item", "id") == 42
    assert id_cursor.executed[0][0] == "SELECT CAST(SCOPE_IDENTITY() AS BIGINT)"

    assert ops.savepoint_create_sql("sp1") == "SAVE TRANSACTION [sp1]"
    assert ops.savepoint_rollback_sql("sp1") == "ROLLBACK TRANSACTION [sp1]"
    assert ops.savepoint_commit_sql("sp1") == ""

    assert ops.date_extract_sql("year", "[created]", []) == ("DATEPART(year, [created])", ())
    assert ops.date_extract_sql("week_day", "[created]", [1]) == ("DATEPART(weekday, [created])", (1,))
    assert ops.date_extract_sql("iso_week_day", "[created]", []) == (
        "((DATEPART(weekday, [created]) + @@DATEFIRST - 2) % 7) + 1",
        (),
    )
    assert ops.date_extract_sql("iso_year", "[created]", ["2021-01-01"]) == (
        "YEAR(DATEADD(day, 26 - DATEPART(iso_week, [created]), [created]))",
        ("2021-01-01", "2021-01-01"),
    )
    iso_dow_sql, _ = ops.date_extract_sql("iso_week_day", "[created]", [])
    raw_iso_cursor = _RecordingCursor()
    wrapped_iso_cursor = MSSQLCursorWrapper(raw_iso_cursor)
    wrapped_iso_cursor.execute(f"SELECT {iso_dow_sql} FROM [t] WHERE [x] = %s", ("v",))
    wrapped_iso_cursor.execute(f"SELECT {iso_dow_sql} FROM [t]")
    assert raw_iso_cursor.executed == [
        (f"SELECT {iso_dow_sql} FROM [t] WHERE [x] = ?", ("v",)),
        (f"SELECT {iso_dow_sql} FROM [t]", None),
    ]
    with pytest.raises(ValueError, match="Invalid lookup_type"):
        ops.date_extract_sql("year; DROP TABLE users--", "[created]", [])

    assert ops.datetime_extract_sql("hour", "[ts]", [], "UTC") == ("DATEPART(hour, [ts])", ())
    assert ops.date_trunc_sql("month", "[created]", []) == ("DATETRUNC(month, [created])", ())
    assert ops.datetime_trunc_sql("day", "[ts]", [], "UTC") == ("DATETRUNC(day, [ts])", ())
    assert ops.time_trunc_sql("minute", "[t]", []) == ("DATETRUNC(minute, [t])", ())

    flush_stmts = ops.sql_flush(no_style(), ["mssql_item"], reset_sequences=True)
    assert flush_stmts[0] == "DELETE FROM [mssql_item];"
    assert "DBCC CHECKIDENT ('mssql_item', RESEED, 0);" in flush_stmts[1]
    assert ops.sql_flush(no_style(), []) == []

    assert ops.format_for_duration_arithmetic("[dur]") == "CAST([dur] AS BIGINT)"
    assert ops.fk_on_delete_sql("CASCADE") == " ON DELETE CASCADE"
    assert ops.fk_on_delete_sql("") == ""
    assert ops.prep_for_iexact_query("abc") == "abc"
    assert ops.lookup_cast("iexact") == "UPPER(%s)"
    assert ops.lookup_cast("icontains") == "UPPER(%s)"
    assert ops.lookup_cast("istartswith") == "UPPER(%s)"
    assert ops.lookup_cast("iendswith") == "UPPER(%s)"
    assert ops.lookup_cast("exact") == "%s"
    assert ops.lookup_cast("contains") == "%s"

    iexact_query = Query(_SampleItem)
    iexact_query.add_q(Q(name__iexact="Alice"))
    iexact_sql, iexact_params = iexact_query.get_compiler(connection=wrapper).as_sql()
    assert "UPPER([mssql_item].[name]) = UPPER(%s)" in iexact_sql
    assert iexact_params == ("Alice",)

    icontains_query = Query(_SampleItem)
    icontains_query.add_q(Q(name__icontains="ali"))
    icontains_sql, icontains_params = icontains_query.get_compiler(connection=wrapper).as_sql()
    assert r"UPPER([mssql_item].[name]) LIKE UPPER(%s) ESCAPE '\'" in icontains_sql
    assert icontains_params == ("%ali%",)

    assert ops.bulk_batch_size([1, 2, 3, 4, 5, 6, 7, 8, 9, 10], list(range(500))) == 210
    assert ops.bulk_batch_size([1], list(range(1500))) == 1000
    assert ops.bulk_batch_size([], list(range(1500))) == 1000
    cpk = CompositePrimaryKey("a", "b", "c")
    cpk.fields = (models.IntegerField(), models.IntegerField(), models.IntegerField())
    assert ops.bulk_batch_size([cpk, models.IntegerField(), models.IntegerField()], list(range(500))) == 420

    with pytest.raises(NotSupportedError):
        ops.regex_lookup("regex")

    expected_types = {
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
    for field_type, sql_type in expected_types.items():
        assert wrapper.data_types[field_type] == sql_type
    assert wrapper.data_types_suffix == {
        "AutoField": "IDENTITY (1, 1)",
        "BigAutoField": "IDENTITY (1, 1)",
        "SmallAutoField": "IDENTITY (1, 1)",
    }
    assert wrapper.data_type_check_constraints["PositiveIntegerField"] == "[%(column)s] >= 0"


def test_mssql_schema_editor_tsql_ddl() -> None:
    """Verify T-SQL CREATE TABLE, ALTER COLUMN, DROP INDEX, sp_rename, default-constraint cleanup, and quote_value."""
    wrapper: Any = _make_wrapper()
    cursor = _RecordingCursor(result_sets=[[("DF_mssql_item_count",)], [], [("DF_mssql_item_count_2",)], []])
    wrapper.cursor = lambda: cursor

    with MSSQLSchemaEditor(wrapper, collect_sql=True, atomic=False) as editor_raw:
        editor: Any = editor_raw
        editor.create_model(_SampleItem)
        create_sql = editor.collected_sql[0]
        assert create_sql.startswith("CREATE TABLE [mssql_item] (")
        assert "IDENTITY (1, 1)" in create_sql
        assert "[name] nvarchar(120) NOT NULL" in create_sql
        assert "[count] int NOT NULL CHECK ([count] >= 0)" in create_sql

        extra_field = models.CharField(max_length=50, null=True)
        extra_field.set_attributes_from_name("label")
        editor.add_field(_SampleItem, extra_field)
        assert any(sql.startswith("ALTER TABLE [mssql_item] ADD [label] nvarchar(50)") for sql in editor.collected_sql)

        nullable_name = models.CharField(max_length=120, null=True)
        nullable_name.set_attributes_from_name("name")
        null_sql, null_params = editor._alter_column_null_sql(_SampleItem, _model_field("name"), nullable_name)
        assert null_sql == "ALTER COLUMN [name] nvarchar(120) NULL"
        assert null_params == []

        not_null_name = models.CharField(max_length=120, null=False)
        not_null_name.set_attributes_from_name("name")
        not_null_sql, _ = editor._alter_column_null_sql(_SampleItem, nullable_name, not_null_name)
        assert not_null_sql == "ALTER COLUMN [name] nvarchar(120) NOT NULL"

        assert editor.sql_delete_index == "DROP INDEX %(name)s ON %(table)s"
        assert editor.sql_rename_table == "EXEC sp_rename %(old_table)s, %(new_table)s"

        assert editor.quote_value(None) == "NULL"
        assert editor.quote_value(True) == "1"
        assert editor.quote_value(False) == "0"
        assert editor.quote_value(42) == "42"
        assert editor.quote_value(Decimal("3.14")) == "3.14"
        assert editor.quote_value(b"\xde\xad\xbe\xef") == "0xDEADBEEF"
        assert editor.quote_value("O'Brien") == "N'O''Brien'"
        assert editor.prepare_default("hello") == "N'hello'"

    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as live_editor:
        live_editor.remove_field(_SampleItem, _model_field("count"))
    executed_sqls = [stmt for stmt, _ in cursor.executed]
    drop_dc_idx = next(i for i, s in enumerate(executed_sqls) if "DF_mssql_item_count" in s)
    drop_col_idx = next(i for i, s in enumerate(executed_sqls) if "DROP COLUMN [count]" in s)
    assert drop_dc_idx < drop_col_idx


def test_mssql_schema_editor_alter_field_defaults_and_rename() -> None:
    """Verify alter_field generates valid single ALTER TABLE default DDL, skips empty drops, and uses sp_rename."""
    wrapper: Any = _make_wrapper()
    wrapper.introspection.get_constraints = lambda _cursor, _table: {}

    add_cursor = _RecordingCursor(result_sets=[[]])
    wrapper.cursor = lambda: add_cursor
    old_plain = models.IntegerField()
    old_plain.set_attributes_from_name("qty")
    old_plain.model = _SampleItem
    new_db_default = models.IntegerField(db_default=42)
    new_db_default.set_attributes_from_name("qty")
    new_db_default.model = _SampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, old_plain, new_db_default)
    add_sqls = [stmt for stmt, _ in add_cursor.executed]
    assert "ALTER TABLE [mssql_item] ADD DEFAULT 42 FOR [qty]" in add_sqls
    assert not any(stmt.startswith("ALTER TABLE [mssql_item] ALTER TABLE") for stmt in add_sqls)

    change_cursor = _RecordingCursor(result_sets=[[("DF_qty_old",)], []])
    wrapper.cursor = lambda: change_cursor
    updated_db_default = models.IntegerField(db_default=99)
    updated_db_default.set_attributes_from_name("qty")
    updated_db_default.model = _SampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, new_db_default, updated_db_default)
    change_sqls = [stmt for stmt, _ in change_cursor.executed]
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_old]" in change_sqls
    assert "ALTER TABLE [mssql_item] ADD DEFAULT 99 FOR [qty]" in change_sqls
    assert change_sqls.index("ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_old]") < change_sqls.index(
        "ALTER TABLE [mssql_item] ADD DEFAULT 99 FOR [qty]"
    )

    drop_multi_cursor = _RecordingCursor(result_sets=[[("DF_qty_1",), ("DF_qty_2",)], [], []])
    wrapper.cursor = lambda: drop_multi_cursor
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, updated_db_default, old_plain)
    drop_multi_sqls = [stmt for stmt, _ in drop_multi_cursor.executed]
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_1]" in drop_multi_sqls
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_2]" in drop_multi_sqls
    assert not any("DROP DEFAULT" in stmt for stmt in drop_multi_sqls)

    drop_none_cursor = _RecordingCursor(result_sets=[[]])
    wrapper.cursor = lambda: drop_none_cursor
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, updated_db_default, old_plain)
    drop_none_sqls = [stmt for stmt, _ in drop_none_cursor.executed]
    assert not any(stmt.strip() == "ALTER TABLE [mssql_item]" for stmt in drop_none_sqls)
    assert not any("DROP CONSTRAINT" in stmt for stmt in drop_none_sqls)

    four_way_cursor = _RecordingCursor(result_sets=[[], [], [], [], [("DF_status_temp",)], []])
    wrapper.cursor = lambda: four_way_cursor
    old_nullable = models.IntegerField(null=True)
    old_nullable.set_attributes_from_name("status")
    old_nullable.model = _SampleItem
    new_not_null = models.IntegerField(null=False, default=7)
    new_not_null.set_attributes_from_name("status")
    new_not_null.model = _SampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, old_nullable, new_not_null)
    four_way_sqls = [stmt for stmt, _ in four_way_cursor.executed]
    assert "ALTER TABLE [mssql_item] ADD DEFAULT 7 FOR [status]" in four_way_sqls
    assert "ALTER TABLE [mssql_item] ALTER COLUMN [status] int NOT NULL" in four_way_sqls
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_status_temp]" in four_way_sqls
    assert not any(stmt.startswith("ALTER TABLE [mssql_item] ALTER TABLE") for stmt in four_way_sqls)

    rename_cursor = _RecordingCursor()
    wrapper.cursor = lambda: rename_cursor
    old_name = models.CharField(max_length=120)
    old_name.set_attributes_from_name("name")
    old_name.model = _SampleItem
    renamed_field = models.CharField(max_length=120)
    renamed_field.set_attributes_from_name("title")
    renamed_field.model = _SampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_SampleItem, old_name, renamed_field)
    rename_sqls = [stmt for stmt, _ in rename_cursor.executed]
    assert "EXEC sp_rename N'[mssql_item].[name]', N'title', N'COLUMN'" in rename_sqls
    assert not any("RENAME COLUMN" in stmt for stmt in rename_sqls)


def test_mssql_introspection_catalog_queries() -> None:
    """Verify INFORMATION_SCHEMA and sys.* catalog introspection including Django 6.0 3-tuple relations."""
    wrapper = _make_wrapper()
    introspection: Any = wrapper.introspection
    cursor = _RecordingCursor(
        result_sets=[
            [("mssql_item", "BASE TABLE"), ("v_items", "VIEW")],
            [
                ("id", "int", None, 10, 0, "NO", None, None, 1),
                ("name", "nvarchar", 120, None, None, "NO", None, "SQL_Latin1_General_CP1_CI_AS", 0),
                ("body", "nvarchar", -1, None, None, "YES", "('')", None, 0),
            ],
            [("id",)],
            [
                ("parent_id", "id", "mssql_parent", "CASCADE"),
                ("owner_id", "id", "auth_user", "SET_NULL"),
                ("group_id", "id", "auth_group", "NO_ACTION"),
            ],
            [
                ("PK_mssql_item", "PRIMARY KEY", "id"),
                ("UQ_mssql_item_name", "UNIQUE", "name"),
                ("FK_mssql_item_parent", "FOREIGN KEY", "parent_id"),
                ("CK_mssql_item_count", "CHECK", None),
            ],
            [("FK_mssql_item_parent", "mssql_parent", "id")],
            [
                ("PK_mssql_item", "id", 1, 1, 0),
                ("IX_mssql_item_name", "name", 0, 0, 1),
                ("IX_mssql_item_name_count", "name", 0, 0, 0),
                ("IX_mssql_item_name_count", "count", 0, 0, 1),
            ],
        ]
    )

    tables = introspection.get_table_list(cursor)
    assert [(t.name, t.type) for t in tables] == [("mssql_item", "t"), ("v_items", "v")]

    desc = introspection.get_table_description(cursor, "mssql_item")
    assert "sys.objects o" in cursor.executed[1][0]
    assert "o.type IN ('U', 'V')" in cursor.executed[1][0]
    assert [col.name for col in desc] == ["id", "name", "body"]
    assert desc[0].type_code == "int"
    assert desc[0].null_ok is False
    assert desc[1].internal_size == 120
    assert desc[2].internal_size is None
    assert desc[2].null_ok is True
    assert introspection.data_types_reverse["uniqueidentifier"] == "UUIDField"
    assert introspection.data_types_reverse["datetime2"] == "DateTimeField"

    sequences = introspection.get_sequences(cursor, "mssql_item")
    assert sequences == [{"table": "mssql_item", "column": "id"}]

    relations = introspection.get_relations(cursor, "mssql_item")
    assert relations["parent_id"] == ("id", "mssql_parent", introspection.on_delete_types["CASCADE"])
    assert relations["owner_id"] == ("id", "auth_user", introspection.on_delete_types["SET NULL"])
    assert relations["group_id"] == ("id", "auth_group", introspection.on_delete_types["NO ACTION"])

    constraints = introspection.get_constraints(cursor, "mssql_item")
    assert constraints["PK_mssql_item"]["primary_key"] is True
    assert constraints["PK_mssql_item"]["columns"] == ["id"]
    assert constraints["PK_mssql_item"]["type"] is None
    assert constraints["PK_mssql_item"]["orders"] == []
    assert constraints["UQ_mssql_item_name"]["unique"] is True
    assert constraints["UQ_mssql_item_name"]["type"] is None
    assert constraints["FK_mssql_item_parent"]["foreign_key"] == ("mssql_parent", "id")
    assert constraints["FK_mssql_item_parent"]["type"] is None
    assert constraints["CK_mssql_item_count"]["check"] is True
    assert constraints["CK_mssql_item_count"]["type"] is None
    assert constraints["IX_mssql_item_name"]["index"] is True
    assert constraints["IX_mssql_item_name"]["orders"] == ["DESC"]
    assert constraints["IX_mssql_item_name_count"]["columns"] == ["name", "count"]
    assert constraints["IX_mssql_item_name_count"]["orders"] == ["ASC", "DESC"]
    assert constraints["IX_mssql_item_name_count"]["index"] is True
    assert constraints["IX_mssql_item_name_count"]["type"] == "idx"


def test_mssql_compiler_pagination_and_order_by() -> None:
    """Verify ORDER BY (SELECT NULL) fallback on unordered slices and preservation of explicit ORDER BY."""
    wrapper = _make_wrapper()
    assert wrapper.ops.compiler_module == "vertebra.extensions.django.db.backends.mssql.compiler"
    assert wrapper.ops.compiler("SQLCompiler") is SQLCompiler
    assert cast("Any", wrapper.ops.compiler("SQLInsertCompiler")) is SQLInsertCompiler
    assert wrapper.ops.compiler("SQLUpdateCompiler") is SQLUpdateCompiler
    assert wrapper.ops.compiler("SQLDeleteCompiler") is SQLDeleteCompiler
    assert wrapper.ops.compiler("SQLAggregateCompiler") is SQLAggregateCompiler

    unordered_query = Query(_SampleItem)
    unordered_query.set_limits(0, 5)
    sql, params = unordered_query.get_compiler(connection=wrapper).as_sql()
    assert sql.endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    assert params == ()

    ordered_query = Query(_SampleItem)
    ordered_query.add_ordering("name")
    ordered_query.set_limits(10, 20)
    ordered_sql, _ = ordered_query.get_compiler(connection=wrapper).as_sql()
    assert "ORDER BY (SELECT NULL)" not in ordered_sql
    assert "ORDER BY [mssql_item].[name] ASC OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY" in ordered_sql

    literal_order_query = Query(_SampleItem)
    literal_order_query.add_q(models.Q(name="ORDER BY fake"))
    literal_order_query.set_limits(0, 5)
    literal_sql, literal_params = literal_order_query.get_compiler(connection=wrapper).as_sql()
    assert literal_sql.endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    assert literal_params == ("ORDER BY fake",)

    qualify_ordered = Query(_SampleItem)
    qualify_ordered.add_annotation(Window(expression=RowNumber(), order_by=F("id").asc()), "rn")
    qualify_ordered.add_q(Q(rn=1))
    qualify_ordered.add_ordering("name")
    qualify_ordered.set_limits(0, 5)
    qualify_sql, qualify_params = qualify_ordered.get_compiler(connection=wrapper).as_sql()
    assert "ORDER BY (SELECT NULL)" not in qualify_sql
    assert qualify_sql.endswith("ORDER BY [col2] ASC OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    assert qualify_params == (1,)

    qualify_unordered = Query(_SampleItem)
    qualify_unordered.add_annotation(Window(expression=RowNumber(), order_by=F("id").asc()), "rn")
    qualify_unordered.add_q(Q(rn=1))
    qualify_unordered.set_limits(0, 5)
    qualify_unord_sql, _ = qualify_unordered.get_compiler(connection=wrapper).as_sql()
    assert qualify_unord_sql.endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")

    subquery_extra = Query(_SampleItem)
    subquery_extra.set_values(["id"])
    subquery_extra.distinct = True
    subquery_extra.add_ordering("name")
    subquery_extra.subquery = True
    subquery_extra.set_limits(0, 5)
    subquery_sql, _ = subquery_extra.get_compiler(connection=wrapper).as_sql()
    assert subquery_sql.endswith("OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY) subquery")
    assert ") subquery OFFSET" not in subquery_sql

    zero_slice_query = Query(_SampleItem)
    zero_slice_query.low_mark = 5
    zero_slice_query.high_mark = 5
    zero_sql, _ = zero_slice_query.get_compiler(connection=wrapper).as_sql()
    assert zero_sql.startswith("SELECT TOP (0) ")
    assert "FETCH NEXT 0" not in zero_sql


def test_mssql_insert_compiler_output_inserted_and_identity_insert() -> None:
    """Verify OUTPUT INSERTED placement before VALUES, DEFAULT VALUES, and SET IDENTITY_INSERT wrapping."""
    wrapper: Any = _make_wrapper()
    obj = _SampleItem(name="alpha", count=3)
    insert_query = InsertQuery(_SampleItem)
    insert_query.insert_values([_model_field("name"), _model_field("count")], [obj])
    compiler: Any = insert_query.get_compiler(connection=wrapper)
    compiler.returning_fields = [_SampleItem._meta.pk]
    compiled = compiler.as_sql()
    assert len(compiled) == 1
    insert_sql, insert_params = compiled[0]
    assert insert_sql == "INSERT INTO [mssql_item] ([name], [count]) OUTPUT INSERTED.[id] VALUES (%s, %s)"
    assert insert_params == ("alpha", 3)

    empty_query = InsertQuery(_SampleItem)
    empty_query.insert_values([], [_SampleItem()])
    empty_compiler: Any = empty_query.get_compiler(connection=wrapper)
    empty_compiler.returning_fields = [_SampleItem._meta.pk]
    empty_sql, empty_params = empty_compiler.as_sql()[0]
    assert empty_sql == "INSERT INTO [mssql_item] OUTPUT INSERTED.[id] DEFAULT VALUES"
    assert empty_params == ()

    explicit_obj = _SampleItem(id=99, name="explicit", count=1)
    explicit_query = InsertQuery(_SampleItem)
    explicit_query.insert_values(
        [
            cast("Any", _SampleItem._meta.pk),
            _model_field("name"),
            _model_field("count"),
        ],
        [explicit_obj],
    )
    ok_cursor = _RecordingCursor(result_sets=[[], [(99,)], []])
    wrapper.cursor = lambda: ok_cursor
    explicit_compiler: Any = explicit_query.get_compiler(connection=wrapper)
    returned = explicit_compiler.execute_sql(returning_fields=[_SampleItem._meta.pk])
    assert returned == [(99,)]
    assert ok_cursor.executed[0][0] == "SET IDENTITY_INSERT [mssql_item] ON"
    assert ok_cursor.executed[1][0].startswith("INSERT INTO [mssql_item] ([id], [name], [count]) OUTPUT INSERTED.[id]")
    assert ok_cursor.executed[2][0] == "SET IDENTITY_INSERT [mssql_item] OFF"

    fail_cursor = _RecordingCursor(fail_on_substring="INSERT INTO")
    wrapper.cursor = lambda: fail_cursor
    with pytest.raises(RuntimeError, match="Injected execution failure"):
        explicit_compiler.execute_sql(returning_fields=[_SampleItem._meta.pk])
    assert fail_cursor.executed[0][0] == "SET IDENTITY_INSERT [mssql_item] ON"
    assert fail_cursor.executed[-1][0] == "SET IDENTITY_INSERT [mssql_item] OFF"
