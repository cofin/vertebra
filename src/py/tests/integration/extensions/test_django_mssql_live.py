"""Live Docker SQL Server Django backend integration tests."""

import contextlib
import os
import uuid
import warnings
from collections.abc import Callable, Iterator
from datetime import date, datetime, time
from typing import Any, NamedTuple, cast

import django
import pytest
from django.apps import apps
from django.conf import settings
from django.core.management.color import no_style
from django.db import IntegrityError, connections, models
from django.db.models.sql import InsertQuery, Query
from django.test import override_settings

from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.extensions.django.db.backends.mssql import DatabaseWrapper
from vertebra.utils.module_loader import ensure_module

pytestmark = [pytest.mark.driver_engine("mssql")]


class _LiveModels(NamedTuple):
    """Per-test unmanaged Django models and index name used by the live SQL Server backend suite."""

    app_label: str
    parent: type[models.Model]
    item: type[models.Model]
    non_identity: type[models.Model]
    schema_table: type[models.Model]
    schema_table_renamed: type[models.Model]
    item_tag_index: str


@pytest.fixture(autouse=True)
def _ensure_django_setup() -> Iterator[None]:
    """Configure Django once per worker and scope ``USE_TZ=True`` via ``override_settings``."""
    if not settings.configured:
        settings.configure(
            INSTALLED_APPS=["vertebra.extensions.django"],
            TASKS={"default": {"BACKEND": "vertebra.extensions.django.tasks.TaskBackend"}},
            DATABASES={"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}},
            USE_TZ=True,
        )
        django.setup()
    with override_settings(USE_TZ=True):
        yield


@pytest.fixture
def live_models(unique_table_name: Callable[..., str]) -> Iterator[_LiveModels]:
    """Build isolated per-test unmanaged Django models with unique table and index names."""
    model_app_label = unique_table_name("djapp")
    parent_table = unique_table_name("dj_parent")
    item_table = unique_table_name("dj_item")
    kv_table = unique_table_name("dj_kv")
    schema_table_name = unique_table_name("dj_schema")
    schema_renamed_name = unique_table_name("dj_schema_v2")
    item_tag_index = unique_table_name("idx_dj_tag")

    class _LiveParent(models.Model):
        id = models.AutoField(primary_key=True)
        code = models.CharField(max_length=40, unique=True)

        class Meta:
            app_label = model_app_label
            db_table = parent_table
            managed = False

    class _LiveItem(models.Model):
        id = models.AutoField(primary_key=True)
        parent = models.ForeignKey(_LiveParent, on_delete=models.DB_CASCADE)
        name = models.CharField(max_length=120, unique=True)
        tag = models.CharField(max_length=32, db_index=True)
        token = models.UUIDField()
        payload = models.BinaryField(null=True)

        class Meta:
            app_label = model_app_label
            db_table = item_table
            managed = False

    class _LiveNonIdentity(models.Model):
        id = models.UUIDField(primary_key=True)
        label = models.CharField(max_length=60)

        class Meta:
            app_label = model_app_label
            db_table = kv_table
            managed = False

    class _LiveSchemaTable(models.Model):
        id = models.AutoField(primary_key=True)
        name = models.CharField(max_length=60, null=False)

        class Meta:
            app_label = model_app_label
            db_table = schema_table_name
            managed = False

    class _LiveSchemaTableRenamed(models.Model):
        id = models.AutoField(primary_key=True)
        name = models.CharField(max_length=120, null=False)

        class Meta:
            app_label = model_app_label
            db_table = schema_renamed_name
            managed = False

    try:
        yield _LiveModels(
            app_label=model_app_label,
            parent=_LiveParent,
            item=_LiveItem,
            non_identity=_LiveNonIdentity,
            schema_table=_LiveSchemaTable,
            schema_table_renamed=_LiveSchemaTableRenamed,
            item_tag_index=item_tag_index,
        )
    finally:
        apps.all_models.pop(model_app_label, None)
        apps.clear_cache()


@pytest.fixture
def mssql_config(request: pytest.FixtureRequest) -> MSSQLConfig:
    """Resolve a live ``MSSQLConfig`` from ``VERTEBRA_CONFORMANCE_MSSQL_DSN`` or ``vtb_mssql_config``."""
    ensure_module("vertebra.db.adapters.mssql._native", package="vertebra-core[mssql]", extra="mssql")
    dsn = os.environ.get("VERTEBRA_CONFORMANCE_MSSQL_DSN", "").strip()
    if dsn:
        return MSSQLConfig.from_url(dsn)
    selected_engines = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    if os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") == "1" or "mssql" in selected_engines:
        fixture_cfg = request.getfixturevalue("vtb_mssql_config")
        assert isinstance(fixture_cfg, MSSQLConfig)
        return fixture_cfg
    pytest.skip("MSSQL live integration suite requires VERTEBRA_CONFORMANCE_MSSQL_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")


def _mssql_db_settings(cfg: MSSQLConfig, *, share_pool: bool = False) -> dict[str, Any]:
    """Build Django ``DATABASES['default']`` configuration for a live MSSQL backend."""
    options: dict[str, Any] = {
        "share_pool": share_pool,
        "trust_server_certificate": cfg.trust_server_certificate,
        "encryption": cfg.encryption,
    }
    if cfg.instance_name:
        options["instance_name"] = cfg.instance_name
    if cfg.ca_pem is not None:
        options["ca_pem"] = cfg.ca_pem
    return {
        "ENGINE": "vertebra.extensions.django.db.backends.mssql",
        "NAME": cfg.database,
        "USER": cfg.user,
        "PASSWORD": cfg.password,
        "HOST": cfg.host,
        "PORT": str(cfg.port) if cfg.port is not None else "",
        "OPTIONS": options,
        "TEST": {"NAME": None},
    }


@contextlib.contextmanager
def _scoped_mssql_wrapper(cfg: MSSQLConfig, *, share_pool: bool = False) -> Iterator[DatabaseWrapper]:
    """Scope ``DATABASES`` via ``override_settings`` and close connections on exit."""
    db_settings = _mssql_db_settings(cfg, share_pool=share_pool)
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=r"Overriding setting DATABASES can lead to unexpected behavior\.",
            category=UserWarning,
        )
        with override_settings(DATABASES={"default": db_settings}):
            wrapper = DatabaseWrapper(db_settings, alias="default")
            try:
                yield wrapper
            finally:
                wrapper.close()
                connections.close_all()


def _field(model: type[models.Model], name: str) -> Any:
    return model._meta.get_field(name)


def _insert_parent(wrapper: Any, live: _LiveModels, code: str) -> int:
    query = InsertQuery(live.parent)
    query.insert_values([_field(live.parent, "code")], [live.parent(code=code)])
    rows = query.get_compiler(connection=wrapper).execute_sql(returning_fields=[live.parent._meta.pk])
    return int(rows[0][0])


def _insert_item(
    wrapper: Any,
    live: _LiveModels,
    *,
    parent_id: int,
    name: str,
    tag: str,
    token: uuid.UUID,
    payload: bytes | None = None,
    include_payload: bool = False,
    explicit_id: int | None = None,
) -> int:
    fields: list[Any] = []
    kwargs: dict[str, Any] = {
        "parent_id": parent_id,
        "name": name,
        "tag": tag,
        "token": token,
    }
    if explicit_id is not None:
        fields.append(cast("Any", live.item._meta.pk))
        kwargs["id"] = explicit_id
    fields.extend(
        [
            _field(live.item, "parent"),
            _field(live.item, "name"),
            _field(live.item, "tag"),
            _field(live.item, "token"),
        ]
    )
    if include_payload:
        fields.append(_field(live.item, "payload"))
        kwargs["payload"] = payload
    query = InsertQuery(live.item)
    query.insert_values(fields, [live.item(**kwargs)])
    rows = query.get_compiler(connection=wrapper).execute_sql(returning_fields=[live.item._meta.pk])
    return int(rows[0][0])


def _execute_statements(wrapper: Any, statements: list[str]) -> None:
    with wrapper.cursor() as cursor:
        for stmt in statements:
            cursor.execute(stmt)


def _drop_tables(wrapper: Any, table_names: tuple[str, ...]) -> None:
    _execute_statements(wrapper, [f"DROP TABLE IF EXISTS {wrapper.ops.quote_name(name)}" for name in table_names])


def test_django_mssql_connection_params_uuid_and_binary_roundtrip(
    mssql_config: MSSQLConfig,
    live_models: _LiveModels,
) -> None:
    """Verify cursor param binding, raw vs parameterized ``%%`` handling, UUID, and nullable BinaryField."""
    live = live_models
    item_table = live.item._meta.db_table
    tables = (item_table, live.parent._meta.db_table)
    with _scoped_mssql_wrapper(mssql_config) as wrapper:
        try:
            _drop_tables(wrapper, tables)
            with wrapper.schema_editor(atomic=False) as editor:
                editor.create_model(live.parent)
                editor.create_model(live.item)
                editor.add_index(live.item, models.Index(fields=["tag"], name=live.item_tag_index))

            with wrapper.cursor() as cursor:
                cursor.execute("SELECT %s, %s", ("hello", 7))
                assert cursor.fetchone() == ("hello", 7)

                cursor.execute("SELECT '100%%'")
                assert cursor.fetchone() == ("100%%",)

                cursor.execute("SELECT '100%%'", ())
                assert cursor.fetchone() == ("100%",)

            parent_id = _insert_parent(wrapper, live, "p-1")
            sample_uuid = uuid.uuid4()
            sample_bytes = b"\x00\x01\xfe\xffvertebra"
            bytes_id = _insert_item(
                wrapper,
                live,
                parent_id=parent_id,
                name="with-bytes",
                tag="t1",
                token=sample_uuid,
                payload=sample_bytes,
                include_payload=True,
            )
            none_id = _insert_item(
                wrapper,
                live,
                parent_id=parent_id,
                name="with-none",
                tag="t2",
                token=uuid.uuid4(),
                payload=None,
                include_payload=True,
            )
            assert isinstance(bytes_id, int)
            assert isinstance(none_id, int)

            with wrapper.cursor() as cursor:
                cursor.execute(
                    f"SELECT [token], [payload] FROM [{item_table}] WHERE [name] = %s",
                    ("with-bytes",),
                )
                row_bytes = cursor.fetchone()
                assert row_bytes[0] == sample_uuid
                assert bytes(row_bytes[1]) == sample_bytes

                cursor.execute(
                    f"SELECT [payload] FROM [{item_table}] WHERE [name] = %s",
                    ("with-none",),
                )
                assert cursor.fetchone() == (None,)
        finally:
            _drop_tables(wrapper, tables)


def test_django_mssql_schema_editor_ddl_and_rename(
    mssql_config: MSSQLConfig,
    live_models: _LiveModels,
) -> None:
    """Verify create_model, add_field, alter_field preserving NOT NULL, rename table, and delete_model."""
    live = live_models
    schema_name = live.schema_table._meta.db_table
    renamed_name = live.schema_table_renamed._meta.db_table
    tables = (renamed_name, schema_name)
    with _scoped_mssql_wrapper(mssql_config) as wrapper:
        try:
            _drop_tables(wrapper, tables)
            with wrapper.schema_editor(atomic=False) as editor:
                editor.create_model(live.schema_table)
                note_field = models.CharField(max_length=50, null=True)
                note_field.set_attributes_from_name("note")
                editor.add_field(live.schema_table, note_field)

                old_name = _field(live.schema_table, "name")
                widened_name = models.CharField(max_length=120, null=False)
                widened_name.set_attributes_from_name("name")
                editor.alter_field(live.schema_table, old_name, widened_name)

            with wrapper.cursor() as cursor:
                desc = {col.name: col for col in wrapper.introspection.get_table_description(cursor, schema_name)}
            assert desc["name"].internal_size == 120
            assert desc["name"].null_ok is False
            assert desc["note"].internal_size == 50
            assert desc["note"].null_ok is True

            with wrapper.schema_editor(atomic=False) as editor:
                editor.alter_db_table(live.schema_table, schema_name, renamed_name)

            with wrapper.cursor() as cursor:
                table_names = set(wrapper.introspection.table_names(cursor))
            assert renamed_name in table_names
            assert schema_name not in table_names
            assert f"[{renamed_name}]" not in table_names

            with wrapper.schema_editor(atomic=False) as editor:
                editor.delete_model(live.schema_table_renamed)

            with wrapper.cursor() as cursor:
                table_names_after = set(wrapper.introspection.table_names(cursor))
            assert renamed_name not in table_names_after
        finally:
            _drop_tables(wrapper, tables)


def test_django_mssql_identity_insert_and_output_inserted(
    mssql_config: MSSQLConfig,
    live_models: _LiveModels,
) -> None:
    """Verify auto-increment OUTPUT INSERTED, explicit PK IDENTITY_INSERT batch, and CATCH cleanup on error."""
    live = live_models
    tables = (live.item._meta.db_table, live.parent._meta.db_table)
    with _scoped_mssql_wrapper(mssql_config) as wrapper:
        try:
            _drop_tables(wrapper, tables)
            with wrapper.schema_editor(atomic=False) as editor:
                editor.create_model(live.parent)
                editor.create_model(live.item)
                editor.add_index(live.item, models.Index(fields=["tag"], name=live.item_tag_index))

            parent_id = _insert_parent(wrapper, live, "p-id")
            assert _insert_item(wrapper, live, parent_id=parent_id, name="auto-1", tag="a", token=uuid.uuid4()) == 1
            assert (
                _insert_item(
                    wrapper,
                    live,
                    parent_id=parent_id,
                    name="explicit-42",
                    tag="e",
                    token=uuid.uuid4(),
                    explicit_id=42,
                )
                == 42
            )

            with pytest.raises(IntegrityError):
                _insert_item(
                    wrapper,
                    live,
                    parent_id=parent_id,
                    name="explicit-dup",
                    tag="e",
                    token=uuid.uuid4(),
                    explicit_id=42,
                )

            post_err_id = _insert_item(
                wrapper,
                live,
                parent_id=parent_id,
                name="auto-after-err",
                tag="a",
                token=uuid.uuid4(),
            )
            assert post_err_id > 42
        finally:
            _drop_tables(wrapper, tables)


def test_django_mssql_pagination_temporal_tx_and_flush(
    mssql_config: MSSQLConfig,
    live_models: _LiveModels,
) -> None:
    """Verify OFFSET/FETCH, TOP (0), start_transaction_sql, casts, DATETRUNC, and guarded sql_flush."""
    live = live_models
    item_table = live.item._meta.db_table
    kv_table = live.non_identity._meta.db_table
    tables = (item_table, live.parent._meta.db_table, kv_table)
    with _scoped_mssql_wrapper(mssql_config) as wrapper:
        try:
            _drop_tables(wrapper, tables)
            with wrapper.schema_editor(atomic=False) as editor:
                editor.create_model(live.parent)
                editor.create_model(live.item)
                editor.add_index(live.item, models.Index(fields=["tag"], name=live.item_tag_index))
                editor.create_model(live.non_identity)

            fresh_flush = wrapper.ops.sql_flush(
                no_style(),
                [live.parent._meta.db_table, kv_table],
                reset_sequences=True,
            )
            _execute_statements(wrapper, fresh_flush)

            parent_id = _insert_parent(wrapper, live, "p-ops")
            assert parent_id == 1

            _insert_item(wrapper, live, parent_id=parent_id, name="row-1", tag="t-1", token=uuid.uuid4())
            _insert_item(wrapper, live, parent_id=parent_id, name="row-2", tag="t-2", token=uuid.uuid4())
            _insert_item(wrapper, live, parent_id=parent_id, name="row-3", tag="t-3", token=uuid.uuid4())
            _insert_item(wrapper, live, parent_id=parent_id, name="row-4", tag="t-4", token=uuid.uuid4())

            kv_q = InsertQuery(live.non_identity)
            kv_q.insert_values(
                [cast("Any", live.non_identity._meta.pk), _field(live.non_identity, "label")],
                [live.non_identity(id=uuid.uuid4(), label="kv-1")],
            )
            kv_q.get_compiler(connection=wrapper).execute_sql()

            ordered_q = Query(live.item)
            ordered_q.set_values(["name"])
            ordered_q.add_ordering("id")
            ordered_q.set_limits(1, 3)
            ordered_sql, ordered_params = ordered_q.get_compiler(connection=wrapper).as_sql()
            with wrapper.cursor() as cursor:
                cursor.execute(ordered_sql, ordered_params)
                assert [row[0] for row in cursor.fetchall()] == ["row-2", "row-3"]

            unordered_q = Query(live.item)
            unordered_q.set_values(["name"])
            unordered_q.set_limits(0, 2)
            unordered_sql, unordered_params = unordered_q.get_compiler(connection=wrapper).as_sql()
            with wrapper.cursor() as cursor:
                cursor.execute(unordered_sql, unordered_params)
                assert len(cursor.fetchall()) == 2

            zero_q = Query(live.item)
            zero_q.set_values(["name"])
            zero_q.low_mark = 2
            zero_q.high_mark = 2
            zero_sql, zero_params = zero_q.get_compiler(connection=wrapper).as_sql()
            with wrapper.cursor() as cursor:
                cursor.execute(zero_sql, zero_params)
                assert cursor.fetchall() == []

            with wrapper.cursor() as cursor:
                cursor.execute(wrapper.ops.start_transaction_sql())
                try:
                    cursor.execute(
                        f"INSERT INTO [{kv_table}] ([id], [label]) VALUES (%s, %s)", (uuid.uuid4(), "rolled")
                    )
                finally:
                    cursor.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;")
                cursor.execute(f"SELECT COUNT(*) FROM [{kv_table}] WHERE [label] = %s", ("rolled",))
                assert cursor.fetchone() == (0,)

            sample_dt = datetime(2026, 11, 14, 18, 45, 12, 123456)
            date_sql, date_params = wrapper.ops.datetime_cast_date_sql("%s", [sample_dt], "UTC")
            time_sql, time_params = wrapper.ops.datetime_cast_time_sql("%s", [sample_dt], "UTC")
            trunc_sql, trunc_params = wrapper.ops.date_trunc_sql("month", "%s", [sample_dt])
            with wrapper.cursor() as cursor:
                cursor.execute(f"SELECT {date_sql}, {time_sql}, {trunc_sql}", date_params + time_params + trunc_params)
                cast_date, cast_time, trunc_dt = cursor.fetchone()
            assert cast_date == date(2026, 11, 14)
            assert cast_time == time(18, 45, 12, 123456)
            assert trunc_dt == datetime(2026, 11, 1, 0, 0, 0)

            flush_stmts = wrapper.ops.sql_flush(
                no_style(),
                [live.parent._meta.db_table, item_table, kv_table],
                reset_sequences=True,
                allow_cascade=True,
            )
            _execute_statements(wrapper, flush_stmts)
            with wrapper.cursor() as cursor:
                cursor.execute(f"SELECT COUNT(*) FROM [{item_table}]")
                assert cursor.fetchone() == (0,)
                cursor.execute(f"SELECT COUNT(*) FROM [{kv_table}]")
                assert cursor.fetchone() == (0,)

            assert _insert_parent(wrapper, live, "p-after-flush") == 1
        finally:
            _drop_tables(wrapper, tables)


def test_django_mssql_introspection_live(
    mssql_config: MSSQLConfig,
    live_models: _LiveModels,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify table_names, get_table_description, get_constraints, get_relations, and schema isolation."""
    live = live_models
    parent_table = live.parent._meta.db_table
    item_table = live.item._meta.db_table
    tables = (item_table, parent_table)
    alt_schema = unique_table_name("alt_schema")
    hidden_table = unique_table_name("hidden")
    with _scoped_mssql_wrapper(mssql_config) as wrapper:
        try:
            _drop_tables(wrapper, tables)
            with wrapper.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS [{alt_schema}].[{hidden_table}]")
                cursor.execute(f"IF SCHEMA_ID(N'{alt_schema}') IS NOT NULL EXEC(N'DROP SCHEMA [{alt_schema}]')")
                cursor.execute(f"CREATE SCHEMA [{alt_schema}]")
                cursor.execute(f"CREATE TABLE [{alt_schema}].[{hidden_table}] (id INT PRIMARY KEY)")

            with wrapper.schema_editor(atomic=False) as editor:
                editor.create_model(live.parent)
                editor.create_model(live.item)
                editor.add_index(live.item, models.Index(fields=["tag"], name=live.item_tag_index))

            with wrapper.cursor() as cursor:
                names = set(wrapper.introspection.table_names(cursor))
                assert parent_table in names
                assert item_table in names
                assert hidden_table not in names

                desc_list = wrapper.introspection.get_table_description(cursor, item_table)
                desc = {col.name: col for col in desc_list}
                assert desc["id"].is_identity is True
                assert desc["name"].is_identity is False
                assert desc["payload"].null_ok is True
                assert wrapper.introspection.get_field_type(desc["id"].type_code, desc["id"]) == "AutoField"
                assert wrapper.introspection.get_field_type(desc["token"].type_code, desc["token"]) == "UUIDField"
                assert wrapper.introspection.get_field_type(desc["payload"].type_code, desc["payload"]) == "BinaryField"

                relations = cast(
                    "dict[str, tuple[object, ...]]", wrapper.introspection.get_relations(cursor, item_table)
                )
                assert relations["parent_id"] == (
                    "id",
                    parent_table,
                    wrapper.introspection.on_delete_types["CASCADE"],
                )

                constraints = wrapper.introspection.get_constraints(cursor, item_table)
                assert any(c["primary_key"] and c["columns"] == ["id"] for c in constraints.values())
                assert any(c["unique"] and c["columns"] == ["name"] for c in constraints.values())
                assert any(
                    c["foreign_key"] == (parent_table, "id") and c["columns"] == ["parent_id"]
                    for c in constraints.values()
                )
                assert any(c["index"] and c["columns"] == ["tag"] for c in constraints.values())
        finally:
            _drop_tables(wrapper, tables)
            with wrapper.cursor() as cursor:
                cursor.execute(f"DROP TABLE IF EXISTS [{alt_schema}].[{hidden_table}]")
                cursor.execute(f"IF SCHEMA_ID(N'{alt_schema}') IS NOT NULL EXEC(N'DROP SCHEMA [{alt_schema}]')")


@pytest.mark.parametrize("share_pool", [False, True])
def test_django_mssql_wrapper_transaction_isolation(
    mssql_config: MSSQLConfig,
    share_pool: bool,
) -> None:
    """Verify independent DatabaseWrapper instances never share driver transaction state."""
    with _scoped_mssql_wrapper(mssql_config, share_pool=share_pool) as wrapper_a:
        wrapper_b: Any = DatabaseWrapper(_mssql_db_settings(mssql_config, share_pool=share_pool), alias="default")
        try:
            wrapper_a.ensure_connection()
            wrapper_b.ensure_connection()
            assert wrapper_a.connection is not None
            assert wrapper_a.connection.driver is not wrapper_b.connection.driver
            with wrapper_a.cursor() as cur_a, wrapper_b.cursor() as cur_b:
                cur_a.execute(wrapper_a.ops.start_transaction_sql())
                try:
                    cur_b.execute("SELECT 1")
                    assert cur_b.fetchone() == (1,)
                finally:
                    cur_a.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;")
        finally:
            wrapper_b.close()
