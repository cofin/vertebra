"""Unit tests for Django ORM bridges, ArrowQuerySet, and native database backends."""

import contextlib
import dataclasses
import datetime
import functools
import subprocess
import sys
import threading
import uuid
from decimal import Decimal
from types import GenericAlias, MappingProxyType, SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import attrs
import msgspec
import pyarrow as pa
import pydantic
import pytest
from django.core.management.color import no_style
from django.db import models
from django.db.backends.base.base import BaseDatabaseWrapper
from django.db.backends.ddl_references import Statement
from django.db.models import F, Q, Window
from django.db.models.fields.composite import CompositePrimaryKey
from django.db.models.functions import RowNumber, TruncDate, TruncTime
from django.db.models.sql import InsertQuery, Query
from django.db.utils import NotSupportedError

from tests._support.sql import StubConnection, StubCursor
from tests.unit.extensions.django._isolation import ensure_django_configured, isolated_django_settings
from vertebra._vertebra import LeaseBroker, hydrate_rows_vectorcall, orm_to_struct_vectorcall
from vertebra.db import DatabaseRegistry, provide_driver
from vertebra.db.adapters.bigquery import BigQueryConfig
from vertebra.db.adapters.duckdb.config import DuckDBConfig
from vertebra.db.adapters.mssql.config import MSSQLConfig
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.cloud import AzureEntraTokenProvider
from vertebra.db.dbapi import SyncDBAPIConnection, SyncDBAPIModule
from vertebra.extensions.django import (
    ArrowManager,
    ArrowQuerySet,
    ORMBridge,
    model_to_struct,
    models_to_structs,
    rows_to_structs,
)
from vertebra.extensions.django import orm as django_orm_module
from vertebra.extensions.django.db import ArrowModel
from vertebra.extensions.django.db.backends._cursor import NamedFormatCursorWrapper, _named_param_keys, bind_named_args
from vertebra.extensions.django.db.backends.bigquery import DatabaseWrapper as BigQueryDatabaseWrapper
from vertebra.extensions.django.db.backends.bigquery.base import (
    BigQueryClient,
    BigQueryCreation,
    BigQueryCursorWrapper,
    BigQueryFeatures,
    BigQueryIntrospection,
    BigQueryOperations,
    BigQuerySchemaEditor,
    BigQueryValidation,
    _format_to_bigquery,
)
from vertebra.extensions.django.db.backends.duckdb import DatabaseWrapper as DuckDBDatabaseWrapper
from vertebra.extensions.django.db.backends.duckdb.base import (
    DatabaseWrapper as DuckDBBaseDatabaseWrapper,
)
from vertebra.extensions.django.db.backends.duckdb.base import (
    DuckDBClient,
    DuckDBCreation,
    DuckDBCursorWrapper,
    DuckDBFeatures,
    DuckDBIntrospection,
    DuckDBOperations,
    DuckDBSchemaEditor,
    DuckDBValidation,
)
from vertebra.extensions.django.db.backends.duckdb.base import (
    _format_to_qmark as _format_to_qmark_duckdb,
)
from vertebra.extensions.django.db.backends.mssql import DatabaseWrapper as MSSQLDatabaseWrapper
from vertebra.extensions.django.db.backends.mssql import base as mssql_base
from vertebra.extensions.django.db.backends.mssql.base import (
    MSSQLClient,
    MSSQLCreation,
    MSSQLCursorWrapper,
    MSSQLFeatures,
    MSSQLIntrospection,
    MSSQLOperations,
    MSSQLSchemaEditor,
    MSSQLValidation,
    _format_to_qmark_mssql,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLAggregateCompiler as MSSQLAggregateCompiler,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLCompiler as MSSQLCompiler,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLDeleteCompiler as MSSQLDeleteCompiler,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLInsertCompiler as MSSQLInsertCompiler,
)
from vertebra.extensions.django.db.backends.mssql.compiler import (
    SQLUpdateCompiler as MSSQLUpdateCompiler,
)
from vertebra.extensions.django.db.backends.mysql import DatabaseWrapper as MySQLDatabaseWrapper
from vertebra.extensions.django.db.backends.mysql.base import MySQLCursorWrapper, _format_to_qmark
from vertebra.extensions.django.db.backends.oracle import DatabaseWrapper as OracleDatabaseWrapper
from vertebra.extensions.django.db.backends.oracle.base import OracleCursorWrapper, _format_to_named
from vertebra.extensions.django.db.backends.postgresql import DatabaseWrapper as PostgresDatabaseWrapper
from vertebra.extensions.django.db.backends.spanner import DatabaseWrapper as SpannerDatabaseWrapper
from vertebra.extensions.django.db.backends.spanner.base import (
    SpangresCursorWrapper,
    SpannerClient,
    SpannerCreation,
    SpannerCursorWrapper,
    SpannerFeatures,
    SpannerIntrospection,
    SpannerOperations,
    SpannerSchemaEditor,
    SpannerValidation,
    _format_to_spangres,
    _format_to_spanner,
)
from vertebra.extensions.django.db.backends.sqlite3 import DatabaseWrapper as SQLiteDatabaseWrapper
from vertebra.extensions.fastapi import provide_driver as fastapi_provide_driver
from vertebra.extensions.flask import provide_driver as flask_provide_driver
from vertebra.extensions.litestar import provide_driver as litestar_provide_driver
from vertebra.extensions.sqlspec.adapters import PostgresSyncConfig, SQLiteSyncConfig
from vertebra.extensions.starlette import provide_driver as starlette_provide_driver
from vertebra.typing import ImproperConfigurationError, LazyLoadError, reset_dependency_cache
from vertebra.utils.serializers import get_pydantic_type_adapter

if TYPE_CHECKING:
    from pathlib import Path

ensure_django_configured()


class OrderRecord(msgspec.Struct, frozen=True, gc=False):
    """Hydrated order DTO."""

    id: int
    sku: str
    qty: int


def test_django_backends_and_shared_provider_fingerprinting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Django Spanner DatabaseWrapper and multi-framework provider sharing."""
    registry = DatabaseRegistry(broker=DatabaseRegistry.default_broker())

    monkeypatch.setitem(sys.modules, "django_spanner", None)
    monkeypatch.setitem(sys.modules, "django_spanner.base", None)
    spanner_wrapper = SpannerDatabaseWrapper(
        {
            "PROJECT": "core-proj",
            "INSTANCE": "prod-inst",
            "NAME": "ledger-db",
            "DIALECT": "POSTGRESQL",
        }
    )
    assert isinstance(spanner_wrapper, BaseDatabaseWrapper)
    assert spanner_wrapper.vendor == "spanner"
    assert spanner_wrapper.display_name == "Cloud Spanner (Vertebra)"
    assert spanner_wrapper.driver_scheme == "spanner"
    assert spanner_wrapper.Database.paramstyle == "named"
    conn_params = spanner_wrapper.get_connection_params()
    cfg = conn_params["config"]
    assert cfg.project_id == "core-proj"
    assert cfg.instance_id == "prod-inst"
    assert cfg.database_id == "ledger-db"
    assert cfg.dialect == "spangres"
    conn = spanner_wrapper.get_new_connection(conn_params)
    conn_driver: object = conn.driver
    assert isinstance(conn_driver, SyncSpannerDriver)

    bq_cfg = BigQueryConfig(
        project_id="analytics-proj",
        dataset_id="analytics_ds",
        rest_endpoint="http://localhost:9050",
    )
    sp_cfg = SpannerConfig(
        project_id="core-proj",
        instance_id="prod-inst",
        database_id="ledger-db",
        endpoint="http://localhost:9010",
    )

    d1 = provide_driver(bq_cfg, sync=True, registry=registry)
    d2 = litestar_provide_driver(bq_cfg, sync=True, registry=registry)
    d3 = fastapi_provide_driver(bq_cfg, sync=True, registry=registry)
    d4 = starlette_provide_driver(bq_cfg, sync=True, registry=registry)
    d5 = flask_provide_driver(bq_cfg, sync=True, registry=registry)
    assert d1 is d2 is d3 is d4 is d5

    s1 = provide_driver(sp_cfg, sync=True, registry=registry)
    s2 = litestar_provide_driver(sp_cfg, sync=True, registry=registry)
    s3 = fastapi_provide_driver(sp_cfg, sync=True, registry=registry)
    s4 = starlette_provide_driver(sp_cfg, sync=True, registry=registry)
    s5 = flask_provide_driver(sp_cfg, sync=True, registry=registry)
    assert s1 is s2 is s3 is s4 is s5


def test_django_arrow_queryset_orm_bridge_and_db_backends() -> None:
    """Verify ArrowQuerySet, ORMBridge, and all 6 native Django database backends."""
    records = [
        {"id": 1, "sku": "A-100", "qty": 10},
        {"id": 2, "sku": "B-200", "qty": 25},
    ]
    manager = ArrowManager(records)
    qs: ArrowQuerySet = manager.get_queryset()

    table = qs.to_arrow()
    assert isinstance(table, pa.Table)
    assert table.num_rows == 2
    assert table.column("sku").to_pylist() == ["A-100", "B-200"]

    dtos = qs.to_schema(OrderRecord)
    assert dtos == [
        OrderRecord(id=1, sku="A-100", qty=10),
        OrderRecord(id=2, sku="B-200", qty=25),
    ]

    reloaded_manager = ArrowManager()
    loaded_rows = reloaded_manager.from_arrow(table)
    assert loaded_rows == records

    single_struct = ORMBridge.to_struct(records[0], OrderRecord)
    assert single_struct == OrderRecord(id=1, sku="A-100", qty=10)
    many_structs = ORMBridge.to_structs(records, OrderRecord)
    assert len(many_structs) == 2

    pg_wrapper = PostgresDatabaseWrapper(
        {
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "NAME": "appdb",
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "direct_host": "10.0.0.6",
                "direct_port": 5432,
                "alloydb_instance_uri": "projects/p/locations/us-central1/clusters/c/instances/i",
            },
        },
        alias="default",
    )
    assert pg_wrapper.engine == "postgresql"
    assert isinstance(pg_wrapper, BaseDatabaseWrapper)
    initial_pgbouncer = pg_wrapper.pooler_config.pgbouncer
    assert initial_pgbouncer is True
    assert pg_wrapper.pooler_config.pooler_mode == "transaction"
    assert pg_wrapper.build_alloydb_dialer() is not None
    direct_settings = pg_wrapper.derive_direct_settings()
    assert direct_settings["HOST"] == "10.0.0.6"
    assert direct_settings["PORT"] == 5432
    assert direct_settings["OPTIONS"]["pooler_mode"] == "session"

    with pg_wrapper.schema_editor(atomic=False) as editor:
        assert isinstance(editor, pg_wrapper.SchemaEditorClass)
        assert pg_wrapper.settings_dict["HOST"] == "10.0.0.6"
        assert pg_wrapper.settings_dict["PORT"] == 5432
        assert pg_wrapper.pooler_config.pooler_mode == "session"
        editor_pgbouncer = pg_wrapper.pooler_config.pgbouncer
        assert editor_pgbouncer is False
    assert pg_wrapper.settings_dict["HOST"] == "10.0.0.5"
    assert pg_wrapper.settings_dict["PORT"] == 6432
    assert pg_wrapper.pooler_config.pooler_mode == "transaction"
    assert pg_wrapper.pooler_config.pgbouncer is True

    lease_id = pg_wrapper.acquire_lease()
    assert lease_id >= 0
    pg_wrapper.release_lease()

    mysql_wrapper = MySQLDatabaseWrapper(
        {
            "NAME": "mydb",
            "OPTIONS": {"cloud_sql_instance": "proj:us-central1:mysql-inst"},
        }
    )
    assert mysql_wrapper.engine == "mysql"
    assert isinstance(mysql_wrapper, BaseDatabaseWrapper)
    assert mysql_wrapper.display_name == "MySQL (Vertebra)"
    assert mysql_wrapper.Database.paramstyle == "format"
    assert mysql_wrapper.build_cloud_sql_dialer() is not None

    sqlite_wrapper = SQLiteDatabaseWrapper({"NAME": ":memory:"})
    assert sqlite_wrapper.engine == "sqlite3"
    assert isinstance(sqlite_wrapper, BaseDatabaseWrapper)

    oracle_wrapper = OracleDatabaseWrapper(
        {
            "NAME": "FREEPDB1",
            "OPTIONS": {"wallet_zip": b"PK\x03\x04", "vector_dimensions": 1536},
        }
    )
    assert oracle_wrapper.engine == "oracle"
    assert isinstance(oracle_wrapper, BaseDatabaseWrapper)
    assert oracle_wrapper.display_name == "Oracle (Vertebra)"
    assert oracle_wrapper.Database.paramstyle == "named"
    assert oracle_wrapper.wallet_zip == b"PK\x03\x04"


def test_django_db_backends_never_inject_driver_shims() -> None:
    """Importing all 8 Django DB backends leaves external driver shims absent from sys.modules."""
    assert "MySQLdb" not in sys.modules
    assert "oracledb" not in sys.modules
    script = (
        "import importlib, sys\n"
        "for blocked in ('psycopg', 'psycopg2', 'django_spanner', 'duckdb_engine'):\n"
        "    sys.modules[blocked] = None\n"
        "before = set(sys.modules)\n"
        "for name in (\n"
        "    'vertebra.extensions.django.db.backends',\n"
        "    'vertebra.extensions.django.db.backends.postgresql',\n"
        "    'vertebra.extensions.django.db.backends.mysql',\n"
        "    'vertebra.extensions.django.db.backends.oracle',\n"
        "    'vertebra.extensions.django.db.backends.sqlite3',\n"
        "    'vertebra.extensions.django.db.backends.duckdb',\n"
        "    'vertebra.extensions.django.db.backends.bigquery',\n"
        "    'vertebra.extensions.django.db.backends.spanner',\n"
        "    'vertebra.extensions.django.db.backends.mssql',\n"
        "):\n"
        "    importlib.import_module(name)\n"
        "added = set(sys.modules) - before\n"
        "for forbidden in ('MySQLdb', 'oracledb', 'pyodbc', 'pymssql'):\n"
        "    assert forbidden not in sys.modules, added\n"
        "assert not any(\n"
        "    m.startswith(('MySQLdb.', 'oracledb.', 'psycopg.', 'psycopg2.', 'django_spanner.', 'duckdb_engine.'))\n"
        "    for m in added\n"
        "), added\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("version_output", "expected"),
    [
        ("8.4.3", (8, 4, 3)),
        ("11.4.2-MariaDB", (11, 4, 2)),
    ],
)
def test_mysql_get_database_version_parses_server_strings(
    version_output: str,
    expected: tuple[int, int, int],
) -> None:
    """MySQL DatabaseWrapper.get_database_version parses MySQL and MariaDB SELECT VERSION() strings."""

    class _VersionCursor:
        def __init__(self) -> None:
            self.executed_sql = ""

        def execute(self, sql: str, params: Any = ()) -> None:
            _ = params
            self.executed_sql = sql

        def fetchone(self) -> tuple[str]:
            return (version_output,)

        def close(self) -> None:
            return None

    class _VersionConnection:
        def cursor(self) -> _VersionCursor:
            return _VersionCursor()

    wrapper = MySQLDatabaseWrapper({"NAME": "mydb"})
    wrapper.connection = cast("Any", _VersionConnection())
    assert wrapper.get_database_version() == expected


@pytest.mark.parametrize("bad_row", [("unknown-server",), ("",), (None,), ()])
def test_mysql_get_database_version_rejects_malformed_output(bad_row: tuple[Any, ...]) -> None:
    """MySQL DatabaseWrapper.get_database_version raises ValueError when SELECT VERSION() has no version tuple."""

    class _BadCursor:
        def execute(self, sql: str, params: Any = ()) -> None:
            _ = (sql, params)

        def fetchone(self) -> tuple[Any, ...]:
            return bad_row

        def close(self) -> None:
            return None

    class _BadConnection:
        def cursor(self) -> _BadCursor:
            return _BadCursor()

    wrapper = MySQLDatabaseWrapper({"NAME": "mydb"})
    wrapper.connection = cast("Any", _BadConnection())
    with pytest.raises(ValueError, match="Unable to determine MySQL version"):
        wrapper.get_database_version()


def test_cross_framework_shared_native_pool_and_lease_broker(tmp_path: Any) -> None:
    """Verify Django, SQLSpec, and SQLAlchemy (+vertebra) share the same native driver pool, Cloud Dialer, and LeaseBroker."""
    alloy_uri = "projects/p/locations/us-central1/clusters/c/instances/i"
    dj_pg = PostgresDatabaseWrapper(
        {
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "NAME": "appdb",
            "USER": "postgres",
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "alloydb_instance_uri": alloy_uri,
            },
        },
        alias="default",
    )
    sqlspec_pg = PostgresSyncConfig(
        dsn="postgresql://postgres@10.0.0.5:6432/appdb",
        pgbouncer=True,
        pooler_mode="transaction",
        alloydb_instance_uri=alloy_uri,
    )
    sa_pg = SyncDBAPIConnection(
        f"postgresql+vertebra://postgres@10.0.0.5:6432/appdb?pgbouncer=true&pooler_mode=transaction&alloydb_instance_uri={alloy_uri}"
    )

    assert dj_pg.native_driver is sqlspec_pg.create_driver().native_driver
    assert dj_pg.native_driver is sa_pg.driver
    assert dj_pg.broker is DatabaseRegistry.default_broker()
    assert sa_pg.broker is DatabaseRegistry.default_broker()
    assert dj_pg.native_driver is not None
    assert getattr(dj_pg.native_driver, "_dialer", None) is not None

    db_file = tmp_path / "shared_cross_fw.db"
    dj_sqlite = SQLiteDatabaseWrapper({"NAME": str(db_file)})
    sqlspec_sqlite = SQLiteSyncConfig(path=str(db_file))
    sa_sqlite = SyncDBAPIConnection(f"sqlite+vertebra:///{db_file}")

    assert dj_sqlite.native_driver is sqlspec_sqlite.create_driver().native_driver
    assert dj_sqlite.native_driver is sa_sqlite.driver
    assert dj_sqlite.broker is DatabaseRegistry.default_broker()

    isolated_dj = SQLiteDatabaseWrapper(
        {
            "NAME": str(db_file),
            "OPTIONS": {"share_pool": False},
        }
    )
    isolated_sqlspec = SQLiteSyncConfig(path=str(db_file), share_pool=False)
    isolated_sa = SyncDBAPIConnection(f"sqlite+vertebra:///{db_file}", share_pool=False)

    assert isolated_dj.native_driver is not dj_sqlite.native_driver
    assert isolated_dj.broker is not DatabaseRegistry.default_broker()
    assert isolated_sqlspec.create_driver().native_driver is not dj_sqlite.native_driver
    assert isolated_sa.driver is not dj_sqlite.native_driver


def test_django_database_wrapper_cursor_select_to_arrow_and_schema(tmp_path: "Path") -> None:
    """select_to_arrow and select_to_schema execute SQL via self.cursor() when rows is None."""
    sqlite_wrapper = SQLiteDatabaseWrapper({"NAME": str(tmp_path / "django_select_cursor.db")})
    try:
        with sqlite_wrapper.cursor() as cur:
            cur.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, sku TEXT NOT NULL, qty INTEGER NOT NULL)")
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [1, "A-100", 10])
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [2, "B-200", 5])
            cur.execute("INSERT INTO orders (id, sku, qty) VALUES (?, ?, ?)", [3, "C-300", 1])

        arrow_tbl = sqlite_wrapper.select_to_arrow(
            "SELECT id, sku, qty FROM orders WHERE qty >= ? ORDER BY id",
            [5],
        )
        assert isinstance(arrow_tbl, pa.Table)
        assert arrow_tbl.num_rows == 2
        assert arrow_tbl.column_names == ["id", "sku", "qty"]
        assert arrow_tbl.to_pylist() == [
            {"id": 1, "sku": "A-100", "qty": 10},
            {"id": 2, "sku": "B-200", "qty": 5},
        ]

        empty_tbl = sqlite_wrapper.select_to_arrow(
            "SELECT id, sku, qty FROM orders WHERE qty > ?",
            [999],
        )
        assert isinstance(empty_tbl, pa.Table)
        assert empty_tbl.num_rows == 0
        assert empty_tbl.column_names == ["id", "sku", "qty"]

        structs = sqlite_wrapper.select_to_schema(
            "SELECT id, sku, qty FROM orders WHERE qty >= ? ORDER BY id",
            [5],
            schema_type=OrderRecord,
        )
        assert structs == [
            OrderRecord(id=1, sku="A-100", qty=10),
            OrderRecord(id=2, sku="B-200", qty=5),
        ]
    finally:
        sqlite_wrapper.close()


def test_django_db_backends_escape_credentials_unix_sockets_and_options() -> None:
    """PostgreSQL, MySQL, Oracle, and Spanner backends escape DSN credentials, handle sockets, and apply options."""
    pg = PostgresDatabaseWrapper(
        {
            "USER": "app@user",
            "PASSWORD": "p:a/s#s%w",
            "HOST": "/var/run/postgresql",
            "PORT": 5432,
            "NAME": "my db",
            "TIME_ZONE": "UTC",
            "OPTIONS": {"sslmode": "require", "connect_timeout": 5, "application_name": "dj-app"},
        }
    )
    pg_cfg = pg.get_connection_params()["config"]
    assert "app%40user:p%3Aa%2Fs%23s%25w@" in pg_cfg.dsn
    assert "host=%2Fvar%2Frun%2Fpostgresql" in pg_cfg.dsn
    assert "sslmode=require" in pg_cfg.dsn
    assert "connect_timeout=5" in pg_cfg.dsn
    assert pg_cfg.application_name == "dj-app"
    assert pg_cfg.session_gucs["TimeZone"] == "UTC"

    pg_direct = PostgresDatabaseWrapper(
        {
            "HOST": "ignored-host",
            "OPTIONS": {"dsn": "postgresql://direct-user@10.9.8.7:5432/directdb"},
        }
    )
    assert pg_direct.get_connection_params()["config"].dsn == "postgresql://direct-user@10.9.8.7:5432/directdb"

    my = MySQLDatabaseWrapper(
        {
            "USER": "u@1",
            "PASSWORD": "p:2/3",
            "HOST": "/tmp/mysql.sock",
            "NAME": "shop",
            "OPTIONS": {"sslmode": "require", "connect_timeout": 7},
        }
    )
    my_cfg = my.get_connection_params()["config"]
    assert "u%401:p%3A2%2F3@" in my_cfg.dsn
    assert my_cfg.unix_socket == "/tmp/mysql.sock"
    assert my_cfg.ssl_mode == "require"
    assert my_cfg.connect_timeout == 7.0

    ora = OracleDatabaseWrapper(
        {"USER": "o@user", "PASSWORD": "s:e/c#r", "HOST": "ora.test", "PORT": 1521, "NAME": "PDB1"}
    )
    ora_cfg = ora.get_connection_params()["config"]
    assert "o%40user:s%3Ae%2Fc%23r@" in ora_cfg.dsn
    assert ora.ops.max_name_length() == 128

    spanner = object.__new__(SpannerDatabaseWrapper)
    spanner.settings_dict = {"NAME": "projects/p1/instances/i1/databases/d1", "OPTIONS": {}}
    spanner._share_pool = True
    sentinel_broker = object()
    spanner._broker = sentinel_broker
    assert spanner.get_connection_params()["config"].broker is sentinel_broker


@pytest.mark.parametrize(
    ("raw_sql", "expected"),
    [
        ("SELECT %s, 10 %% 3", "SELECT ?, 10 % 3"),
        ("SELECT CONCAT('%%', %s, '%%')", "SELECT CONCAT('%', ?, '%')"),
        ("SELECT 'literal %s', %s", "SELECT 'literal %s', ?"),
        ("SELECT %s -- comment %s\n# hash %s\n/* block %s */", "SELECT ? -- comment %s\n# hash %s\n/* block %s */"),
    ],
    ids=["mod-unescape", "like-concat", "quoted-literal", "comments"],
)
def test_mysql_format_to_qmark_escaping_and_comments(raw_sql: str, expected: str) -> None:
    """MySQL _format_to_qmark translates unquoted %s, unescapes %%, and preserves comments and literals."""
    assert _format_to_qmark(raw_sql) == expected
    assert _format_to_qmark.cache_info().maxsize == 2048


def test_oracle_and_spanner_placeholder_cursor_wrappers() -> None:
    """Oracle (:arg0) and Spanner (@p0) cursor wrappers translate positional %s binds with LRU caching."""
    ora_sql, ora_count = _format_to_named("SELECT * FROM t WHERE a = %s AND b = %s -- %s\nAND c LIKE '%%x'")
    assert ora_sql == "SELECT * FROM t WHERE a = :arg0 AND b = :arg1 -- %s\nAND c LIKE '%x'"
    assert ora_count == 2

    recorded_ora: list[tuple[str, Any]] = []

    class _RecCursor:
        def execute(self, sql: str, params: Any = ()) -> None:
            recorded_ora.append((sql, params))

        def executemany(self, sql: str, params: Any) -> None:
            recorded_ora.append((sql, params))

        def close(self) -> None:
            return None

    OracleCursorWrapper(_RecCursor()).execute("SELECT %s, %s", [10, "hi"])
    assert recorded_ora[-1] == ("SELECT :arg0, :arg1", {"arg0": 10, "arg1": "hi"})

    sp_sql, sp_count = _format_to_spanner("SELECT * FROM t WHERE a = %s # %s\nAND b = %s")
    assert sp_sql == "SELECT * FROM t WHERE a = @p0 # %s\nAND b = @p1"
    assert sp_count == 2
    SpannerCursorWrapper(_RecCursor()).execute("SELECT %s, %s", [1, 2])
    assert recorded_ora[-1] == ("SELECT @p0, @p1", {"p0": 1, "p1": 2})


def test_django_select_to_arrow_uses_native_driver_when_available() -> None:
    """DatabaseWrapperMixin.select_to_arrow delegates directly to native driver select_to_arrow()."""
    expected_table = pa.table({"id": [1, 2], "name": ["a", "b"]})
    calls: list[tuple[str, Any]] = []

    class _NativeArrowDriver:
        def select_to_arrow(self, sql: str, params: Any = None) -> pa.Table:
            calls.append((sql, params))
            return expected_table

    wrapper = PostgresDatabaseWrapper({"NAME": "appdb"})
    wrapper.connection = cast("Any", SimpleNamespace(driver=_NativeArrowDriver()))
    result = wrapper.select_to_arrow("SELECT id, name FROM items WHERE id > %s", [0])
    assert result is expected_table
    assert calls == [("SELECT id, name FROM items WHERE id > %s", [0])]


@pytest.mark.parametrize(
    ("wrapper_cls", "expected_ping_sql"),
    [
        (PostgresDatabaseWrapper, "SELECT 1"),
        (MySQLDatabaseWrapper, "SELECT 1"),
        (OracleDatabaseWrapper, "SELECT 1 FROM DUAL"),
        (SQLiteDatabaseWrapper, "SELECT 1"),
        (DuckDBDatabaseWrapper, "SELECT 1"),
        (BigQueryDatabaseWrapper, "SELECT 1"),
        (SpannerDatabaseWrapper, "SELECT 1"),
        (MSSQLDatabaseWrapper, "SELECT 1"),
    ],
    ids=["postgresql", "mysql", "oracle", "sqlite3", "duckdb", "bigquery", "spanner", "mssql"],
)
def test_django_db_wrapper_is_usable_and_set_autocommit(
    wrapper_cls: type[Any],
    expected_ping_sql: str,
) -> None:
    """Verify is_usable ping SQL, closed/missing/failing guards, and _set_autocommit across all eight Django wrappers."""
    executed_sql: list[str] = []
    cursor_calls = 0
    raise_on_execute = False

    class _FakeCursor:
        def __enter__(self) -> "_FakeCursor":
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

        def execute(self, sql: str) -> None:
            executed_sql.append(sql)
            if raise_on_execute:
                msg = "ping failed"
                raise RuntimeError(msg)

    class _FakeConnection:
        def __init__(self, *, closed: bool = False) -> None:
            self.closed = closed
            self.autocommit = True

        def cursor(self) -> _FakeCursor:
            nonlocal cursor_calls
            cursor_calls += 1
            return _FakeCursor()

    wrapper = wrapper_cls(
        {"NAME": ":memory:" if wrapper_cls in (SQLiteDatabaseWrapper, DuckDBDatabaseWrapper) else "testdb"}
    )

    wrapper.connection = None
    assert wrapper.is_usable() is False
    assert cursor_calls == 0

    wrapper.connection = cast("Any", _FakeConnection(closed=True))
    assert wrapper.is_usable() is False
    assert cursor_calls == 0

    conn = _FakeConnection(closed=False)
    wrapper.connection = cast("Any", conn)
    assert wrapper.is_usable() is True
    assert cursor_calls == 1
    assert executed_sql == [expected_ping_sql]

    raise_on_execute = True
    assert wrapper.is_usable() is False
    assert cursor_calls == 2
    assert executed_sql == [expected_ping_sql, expected_ping_sql]

    wrapper._set_autocommit(False)
    assert conn.autocommit is False
    wrapper._set_autocommit(True)
    assert conn.autocommit is True


class OrderRecordWithDefault(msgspec.Struct, frozen=True, gc=False):
    """Hydrated order DTO with a default quantity."""

    id: int
    sku: str
    qty: int = 1


class OrderPydanticModel(pydantic.BaseModel):
    """Pydantic model for Django ORM bridge fallback tests."""

    id: int
    sku: str
    qty: int = 1


class PlainOrderModel:
    """Plain Python class for Django ORM bridge fallback tests."""

    def __init__(self, id: int, sku: str, qty: int = 1) -> None:
        self.id = id
        self.sku = sku
        self.qty = qty

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PlainOrderModel):
            return NotImplemented
        return (self.id, self.sku, self.qty) == (other.id, other.sku, other.qty)


@pytest.mark.parametrize(
    ("rows", "struct_type", "columns", "expected", "expect_zero_copy_rows"),
    [
        (
            [(1, "A-100", 10), (2, "B-200", 25)],
            OrderRecord,
            None,
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
        (
            [(10, "A-100", 1), (25, "B-200", 2)],
            OrderRecord,
            ("qty", "sku", "id"),
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
        (
            [[1, "A-100", 10], [2, "B-200", 25]],
            OrderRecord,
            ("id", "sku", "qty"),
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
        (
            [{"id": 1, "sku": "A-100", "qty": 10}, {"qty": 25, "id": 2, "sku": "B-200"}],
            OrderRecord,
            None,
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
        (
            [{"id": 1, "sku": "A-100", "qty": 10, "extra": "ignored"}],
            OrderRecord,
            None,
            [OrderRecord(id=1, sku="A-100", qty=10)],
            True,
        ),
        (
            [{"id": 1, "sku": "A-100", "qty": 99}],
            OrderRecordWithDefault,
            ("id", "sku"),
            [OrderRecordWithDefault(id=1, sku="A-100", qty=1)],
            True,
        ),
        (
            [{"id": 1, "sku": "A-100", "extra": 99}],
            OrderRecordWithDefault,
            None,
            [OrderRecordWithDefault(id=1, sku="A-100", qty=1)],
            True,
        ),
        (
            [
                {"id": 1, "sku": "A-100", "qty": 10},
                {"id": 2, "sku": "B-200", "qty": 25, "extra": "late"},
            ],
            OrderRecord,
            None,
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
        (
            [
                MappingProxyType({"id": 1, "sku": "A-100", "qty": 10, "extra": "ignored"}),
                MappingProxyType({"id": 2, "sku": "B-200", "qty": 25, "extra": "ignored"}),
            ],
            OrderRecord,
            None,
            [OrderRecord(id=1, sku="A-100", qty=10), OrderRecord(id=2, sku="B-200", qty=25)],
            True,
        ),
    ],
    ids=[
        "tuples-identity",
        "tuples-permuted",
        "lists-identity",
        "dicts-matching-keys",
        "dicts-extra-column-columns-none",
        "dicts-explicit-column-subset",
        "dicts-same-length-mismatched-keys",
        "dicts-later-row-extra-column",
        "non-dict-mapping-proxy",
    ],
)
def test_rows_to_structs_zero_copy_and_projection_edges(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[Any],
    struct_type: type[Any],
    columns: tuple[str, ...] | None,
    expected: list[Any],
    expect_zero_copy_rows: bool,
) -> None:
    """rows_to_structs forwards matching tuple/list/dict rows directly and projects extra-key dicts safely."""
    seen_rows: list[Any] = []

    def _spy_hydrate_rows(schema: type[Any], input_rows: Any, cols: Any = None) -> list[Any]:
        seen_rows.append(input_rows)
        return hydrate_rows_vectorcall(schema, input_rows, cols)

    monkeypatch.setattr(django_orm_module, "hydrate_rows_vectorcall", _spy_hydrate_rows)

    result = rows_to_structs(rows, struct_type, columns=columns)
    assert result == expected
    assert len(seen_rows) == 1
    if expect_zero_copy_rows:
        assert seen_rows[0] is rows
    else:
        assert seen_rows[0] is not rows


def test_rows_to_structs_empty_and_non_struct_targets() -> None:
    """rows_to_structs handles empty inputs, Pydantic models, and plain classes without tuple rebuilds."""
    assert rows_to_structs([], OrderRecord) == []

    tuple_rows = [(1, "A-100", 10), (2, "B-200", 25)]
    list_rows = [[1, "A-100", 10], [2, "B-200", 25]]
    dict_rows = [{"id": 1, "sku": "A-100", "qty": 10, "extra": True}, {"id": 2, "sku": "B-200"}]

    assert rows_to_structs(tuple_rows, OrderPydanticModel) == [
        OrderPydanticModel(id=1, sku="A-100", qty=10),
        OrderPydanticModel(id=2, sku="B-200", qty=25),
    ]
    assert rows_to_structs(list_rows, PlainOrderModel, columns=("id", "sku", "qty")) == [
        PlainOrderModel(id=1, sku="A-100", qty=10),
        PlainOrderModel(id=2, sku="B-200", qty=25),
    ]
    assert rows_to_structs(dict_rows, OrderPydanticModel) == [
        OrderPydanticModel(id=1, sku="A-100", qty=10),
        OrderPydanticModel(id=2, sku="B-200", qty=1),
    ]
    assert rows_to_structs(dict_rows, PlainOrderModel, columns=("id", "sku", "qty")) == [
        PlainOrderModel(id=1, sku="A-100", qty=10),
        PlainOrderModel(id=2, sku="B-200", qty=1),
    ]

    with pytest.raises(TypeError, match="qty"):
        rows_to_structs([{"id": 1, "sku": "A-100", "extra": 99}], OrderRecord)


@pytest.mark.parametrize(
    ("instance", "struct_type", "fields", "expected"),
    [
        (
            {"id": 1, "sku": "A-100", "qty": 10},
            OrderRecord,
            None,
            OrderRecord(id=1, sku="A-100", qty=10),
        ),
        (
            {"id": 1, "sku": "A-100", "qty": 10, "extra": "drop"},
            OrderRecord,
            None,
            OrderRecord(id=1, sku="A-100", qty=10),
        ),
        (
            {"id": 1, "sku": "A-100", "qty": 99},
            OrderRecordWithDefault,
            ("id", "sku"),
            OrderRecordWithDefault(id=1, sku="A-100", qty=1),
        ),
        (
            {"id": 1, "sku": "A-100", "extra": 99},
            OrderRecordWithDefault,
            None,
            OrderRecordWithDefault(id=1, sku="A-100", qty=1),
        ),
        (
            MappingProxyType({"id": 1, "sku": "A-100", "qty": 10, "extra": "drop"}),
            OrderRecord,
            None,
            OrderRecord(id=1, sku="A-100", qty=10),
        ),
        (
            SimpleNamespace(id=1, sku="A-100", qty=10, extra="ignored"),
            OrderRecord,
            None,
            OrderRecord(id=1, sku="A-100", qty=10),
        ),
        (
            {"id": 1, "sku": "A-100", "qty": 10, "extra": "drop"},
            OrderPydanticModel,
            None,
            OrderPydanticModel(id=1, sku="A-100", qty=10),
        ),
        (
            SimpleNamespace(id=1, sku="A-100", qty=10),
            OrderPydanticModel,
            None,
            OrderPydanticModel(id=1, sku="A-100", qty=10),
        ),
        (
            {"id": 1, "sku": "A-100", "qty": 10, "extra": "drop"},
            PlainOrderModel,
            ("id", "sku", "qty"),
            PlainOrderModel(id=1, sku="A-100", qty=10),
        ),
        (
            SimpleNamespace(id=1, sku="A-100", qty=10),
            PlainOrderModel,
            ("id", "sku", "qty"),
            PlainOrderModel(id=1, sku="A-100", qty=10),
        ),
    ],
    ids=[
        "struct-dict-exact",
        "struct-dict-extra-keys-fields-none",
        "struct-dict-explicit-field-subset",
        "struct-dict-same-length-mismatched-keys",
        "struct-non-dict-mapping-proxy",
        "struct-orm-object",
        "pydantic-dict-extra-keys",
        "pydantic-orm-object",
        "plain-class-dict-explicit-fields",
        "plain-class-orm-object",
    ],
)
def test_model_to_struct_mappings_and_objects(
    instance: Any,
    struct_type: type[Any],
    fields: tuple[str, ...] | None,
    expected: Any,
) -> None:
    """model_to_struct projects mappings and model-like objects into Struct, Pydantic, and plain targets."""
    assert model_to_struct(instance, struct_type, fields=fields) == expected


def test_models_to_structs_batches_orm_objects_in_single_ffi_call(monkeypatch: pytest.MonkeyPatch) -> None:
    """models_to_structs projects ORM object sequences in one orm_to_struct_vectorcall call."""
    calls: list[tuple[Any, bool]] = []

    def _spy_orm_vectorcall(
        schema: type[Any],
        obj: Any,
        fields: Any = None,
        *,
        no_lazy_load: bool = False,
    ) -> Any:
        calls.append((obj, no_lazy_load))
        return orm_to_struct_vectorcall(schema, obj, fields, no_lazy_load=no_lazy_load)

    monkeypatch.setattr(django_orm_module, "orm_to_struct_vectorcall", _spy_orm_vectorcall)

    orm_objects = (
        SimpleNamespace(id=1, sku="A-100", qty=10),
        SimpleNamespace(id=2, sku="B-200", qty=25),
    )
    projected = models_to_structs(orm_objects, OrderRecord)
    assert projected == [
        OrderRecord(id=1, sku="A-100", qty=10),
        OrderRecord(id=2, sku="B-200", qty=25),
    ]
    assert len(calls) == 1
    assert calls[0][0] is orm_objects
    assert calls[0][1] is True

    gen_projected = models_to_structs((item for item in orm_objects), OrderRecord)
    assert gen_projected == projected
    assert len(calls) == 2
    assert calls[1][1] is True

    assert models_to_structs(orm_objects, OrderRecord, no_lazy_load=False) == projected
    assert len(calls) == 3
    assert calls[2][0] is orm_objects
    assert calls[2][1] is False

    assert models_to_structs([], OrderRecord) == []
    assert models_to_structs(
        [
            {"id": 1, "sku": "A-100", "qty": 10},
            {"id": 2, "sku": "B-200", "qty": 25, "extra": "drop"},
        ],
        OrderRecord,
    ) == [
        OrderRecord(id=1, sku="A-100", qty=10),
        OrderRecord(id=2, sku="B-200", qty=25),
    ]
    assert models_to_structs(orm_objects, OrderPydanticModel) == [
        OrderPydanticModel(id=1, sku="A-100", qty=10),
        OrderPydanticModel(id=2, sku="B-200", qty=25),
    ]
    assert models_to_structs(orm_objects, PlainOrderModel, fields=("id", "sku", "qty")) == [
        PlainOrderModel(id=1, sku="A-100", qty=10),
        PlainOrderModel(id=2, sku="B-200", qty=25),
    ]


@dataclasses.dataclass(frozen=True)
class OrderDataclass:
    """Safe flat dataclass target for Django ORM vectorcall tests."""

    id: int
    sku: str
    qty: int = 1


@attrs.define(frozen=True)
class OrderAttrs:
    """Safe flat attrs target for Django ORM vectorcall tests."""

    id: int
    sku: str
    qty: int = 1


@pydantic.dataclasses.dataclass
class OrderPydanticDataclass:
    """Pydantic dataclass target for batch TypeAdapter validation tests."""

    id: int
    sku: str
    qty: int = 1


class _LazyAuthor(models.Model):
    """Django model representing a related author for lazy-load tests."""

    name = models.CharField(max_length=100)

    class Meta:
        app_label = "vertebra_django"


class _LazyBook(models.Model):
    """Django model with deferred fields, ForeignKey relation, and property."""

    title = models.CharField(max_length=100)
    pages = models.IntegerField(default=100)
    author = models.ForeignKey(_LazyAuthor, null=True, on_delete=models.CASCADE, related_name="books")

    class Meta:
        app_label = "vertebra_django"

    @property
    def label(self) -> str:
        return f"Book:{self.title}"


class BookScalarStruct(msgspec.Struct, frozen=True, gc=False):
    """Struct requesting scalar fields including possibly deferred pages."""

    id: int
    title: str
    pages: int


class BookWithAuthorStruct(msgspec.Struct, frozen=True, gc=False):
    """Struct requesting a ForeignKey relation."""

    id: int
    title: str
    author: Any


class BookWithLabelStruct(msgspec.Struct, frozen=True, gc=False):
    """Struct requesting a Django model @property."""

    id: int
    title: str
    label: str


@dataclasses.dataclass(frozen=True)
class BookScalarDataclass:
    """Dataclass requesting scalar fields including possibly deferred pages."""

    id: int
    title: str
    pages: int


@dataclasses.dataclass(frozen=True)
class BookWithAuthorDataclass:
    """Dataclass requesting a ForeignKey relation."""

    id: int
    title: str
    author: Any


class BookScalarPydantic(pydantic.BaseModel):
    """Pydantic model requesting scalar fields including possibly deferred pages."""

    id: int
    title: str
    pages: int


class BookWithAuthorPydantic(pydantic.BaseModel):
    """Pydantic model requesting a ForeignKey relation."""

    id: int
    title: str
    author: Any


class PlainBookScalar:
    """Plain Python class requesting scalar fields."""

    def __init__(self, id: int, title: str, pages: int) -> None:
        self.id = id
        self.title = title
        self.pages = pages

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PlainBookScalar):
            return NotImplemented
        return (self.id, self.title, self.pages) == (other.id, other.title, other.pages)


class PlainBookWithAuthor:
    """Plain Python class requesting a ForeignKey relation."""

    def __init__(self, id: int, title: str, author: Any) -> None:
        self.id = id
        self.title = title
        self.author = author

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, PlainBookWithAuthor):
            return NotImplemented
        return (self.id, self.title, self.author) == (other.id, other.title, other.author)


@pytest.mark.parametrize(
    ("target_type", "expect_vectorcall"),
    [
        (OrderDataclass, True),
        (OrderAttrs, True),
        (OrderPydanticModel, False),
        (OrderPydanticDataclass, False),
    ],
    ids=["dataclass", "attrs", "pydantic-basemodel", "pydantic-dataclass"],
)
def test_django_orm_dataclass_attrs_and_pydantic_batch_routing(
    monkeypatch: pytest.MonkeyPatch,
    target_type: type[Any],
    expect_vectorcall: bool,
) -> None:
    """Safe dataclass/attrs route via vectorcall while Pydantic targets batch-validate via TypeAdapter(list[T])."""
    row_calls: list[Any] = []
    orm_calls: list[Any] = []
    adapter_calls: list[Any] = []
    orig_get_adapter = get_pydantic_type_adapter

    def _spy_hydrate_rows(schema: type[Any], input_rows: Any, cols: Any = None) -> list[Any]:
        row_calls.append(input_rows)
        return hydrate_rows_vectorcall(schema, input_rows, cols)

    def _spy_orm_vectorcall(
        schema: type[Any],
        obj: Any,
        fields: Any = None,
        *,
        no_lazy_load: bool = False,
    ) -> Any:
        orm_calls.append(obj)
        return orm_to_struct_vectorcall(schema, obj, fields, no_lazy_load=no_lazy_load)

    def _spy_get_adapter(tp: Any) -> Any:
        adapter_calls.append(tp)
        return orig_get_adapter(tp)

    monkeypatch.setattr(django_orm_module, "hydrate_rows_vectorcall", _spy_hydrate_rows)
    monkeypatch.setattr(django_orm_module, "orm_to_struct_vectorcall", _spy_orm_vectorcall)
    monkeypatch.setattr(django_orm_module, "get_pydantic_type_adapter", _spy_get_adapter)

    dict_rows = [{"id": 1, "sku": "A-100", "qty": 10, "extra": "drop"}, {"id": 2, "sku": "B-200"}]
    tuple_rows = [(1, "A-100", 10), (2, "B-200", 1)]
    orm_objects = [
        SimpleNamespace(id=1, sku="A-100", qty=10),
        SimpleNamespace(id=2, sku="B-200", qty=1),
    ]
    expected = [target_type(id=1, sku="A-100", qty=10), target_type(id=2, sku="B-200", qty=1)]

    assert model_to_struct(dict_rows[0], target_type) == expected[0]
    assert model_to_struct(orm_objects[0], target_type) == expected[0]
    assert rows_to_structs(dict_rows, target_type) == expected
    assert rows_to_structs(tuple_rows, target_type) == expected
    assert models_to_structs(orm_objects, target_type) == expected

    if expect_vectorcall:
        assert len(row_calls) == 2
        assert row_calls[0] is dict_rows
        assert row_calls[1] is tuple_rows
        assert len(orm_calls) == 2
        assert orm_calls[0] is orm_objects[0]
        assert orm_calls[1] is orm_objects
        assert adapter_calls == []
    else:
        assert row_calls == []
        assert orm_calls == []
        assert adapter_calls == [GenericAlias(list, (target_type,))] * 3
        with pytest.raises(pydantic.ValidationError):
            models_to_structs([SimpleNamespace(id="not-an-int", sku="A-100", qty=10)], target_type)
        with pytest.raises(pydantic.ValidationError):
            rows_to_structs([{"id": "not-an-int", "sku": "A-100", "qty": 10}], target_type)


@pytest.mark.parametrize(
    ("scalar_target", "author_target", "scalar_fields", "author_fields"),
    [
        (BookScalarStruct, BookWithAuthorStruct, None, None),
        (BookScalarDataclass, BookWithAuthorDataclass, None, None),
        (BookScalarPydantic, BookWithAuthorPydantic, None, None),
        (PlainBookScalar, PlainBookWithAuthor, ("id", "title", "pages"), ("id", "title", "author")),
    ],
    ids=["msgspec-struct", "dataclass", "pydantic-basemodel", "plain-class"],
)
def test_django_orm_no_lazy_load_guard_and_opt_out(
    scalar_target: type[Any],
    author_target: type[Any],
    scalar_fields: tuple[str, ...] | None,
    author_fields: tuple[str, ...] | None,
) -> None:
    """Enforce no_lazy_load=True on deferred fields and unloaded relations while allowing cached/NULL FKs and @property."""
    deferred_book = _LazyBook.from_db("default", ["id", "title"], [1, "Dune"])
    with pytest.raises(LazyLoadError):
        model_to_struct(deferred_book, scalar_target, fields=scalar_fields)
    with pytest.raises(LazyLoadError):
        models_to_structs([deferred_book], scalar_target, fields=scalar_fields)
    with pytest.raises(LazyLoadError):
        ORMBridge.to_struct(deferred_book, scalar_target, fields=scalar_fields)
    with pytest.raises(LazyLoadError):
        ORMBridge.to_structs([deferred_book], scalar_target, fields=scalar_fields)

    deferred_book.__dict__["pages"] = 412
    assert model_to_struct(deferred_book, scalar_target, fields=scalar_fields) == scalar_target(
        id=1,
        title="Dune",
        pages=412,
    )

    unloaded_fk_book = _LazyBook.from_db("default", ["id", "title", "author_id"], [2, "Messiah", 7])
    with pytest.raises(LazyLoadError):
        model_to_struct(unloaded_fk_book, author_target, fields=author_fields)
    with pytest.raises(LazyLoadError):
        models_to_structs([unloaded_fk_book], author_target, fields=author_fields)

    author = _LazyAuthor(id=7, name="Frank Herbert")
    cached_fk_book = _LazyBook.from_db("default", ["id", "title", "author_id"], [3, "Children", 7])
    cached_fk_book._state.fields_cache["author"] = author
    assert model_to_struct(cached_fk_book, author_target, fields=author_fields) == author_target(
        id=3,
        title="Children",
        author=author,
    )
    assert models_to_structs([cached_fk_book], author_target, fields=author_fields) == [
        author_target(id=3, title="Children", author=author)
    ]

    null_fk_book = _LazyBook.from_db("default", ["id", "title", "author_id"], [4, "God Emperor", None])
    assert model_to_struct(null_fk_book, author_target, fields=author_fields) == author_target(
        id=4,
        title="God Emperor",
        author=None,
    )
    assert models_to_structs([null_fk_book], author_target, fields=author_fields) == [
        author_target(id=4, title="God Emperor", author=None)
    ]

    assert model_to_struct(deferred_book, BookWithLabelStruct) == BookWithLabelStruct(
        id=1,
        title="Dune",
        label="Book:Dune",
    )

    loaded_book = _LazyBook.from_db("default", ["id", "title", "pages"], [5, "Heretics", 500])
    assert model_to_struct(loaded_book, scalar_target, fields=scalar_fields, no_lazy_load=False) == scalar_target(
        id=5,
        title="Heretics",
        pages=500,
    )

    fake_deferred = SimpleNamespace(
        id=6,
        title="Chapterhouse",
        pages=430,
        _state=SimpleNamespace(fields_cache={}),
        get_deferred_fields=lambda: {"pages"},
    )
    with pytest.raises(LazyLoadError):
        model_to_struct(fake_deferred, scalar_target, fields=scalar_fields)
    assert model_to_struct(fake_deferred, scalar_target, fields=scalar_fields, no_lazy_load=False) == scalar_target(
        id=6,
        title="Chapterhouse",
        pages=430,
    )


@pytest.mark.parametrize(
    ("args", "count", "prefix", "expected"),
    [
        (None, 2, "p", ()),
        ({"p0": 1}, 1, "p", {"p0": 1}),
        ([1, 2], 0, "p", [1, 2]),
        ("abc", 1, "p", "abc"),
        (b"abc", 1, "p", b"abc"),
        ([], 2, "p", {}),
        ([10, "hi"], 2, "p", {"p0": 10, "p1": "hi"}),
        ((10,), 2, "p", {"p0": 10}),
        ([1, 2, 3], 2, "p", {"p0": 1, "p1": 2, "p2": 3}),
    ],
    ids=[
        "none",
        "mapping",
        "zero-count",
        "str",
        "bytes",
        "empty-sequence",
        "exact-sequence",
        "short-sequence",
        "long-sequence",
    ],
)
def test_bind_named_args_caches_key_tuples_and_handles_edge_inputs(
    args: Any,
    count: int,
    prefix: str,
    expected: Any,
) -> None:
    """bind_named_args reuses cached key tuples and handles edge inputs across execute and executemany."""
    _named_param_keys.cache_clear()
    result = bind_named_args(args, count, prefix)
    assert result == expected

    if isinstance(args, (list, tuple)) and count > 0:
        before_hits = _named_param_keys.cache_info().hits
        repeated = bind_named_args(list(args), count, prefix)
        assert repeated == expected
        assert _named_param_keys.cache_info().hits == before_hits + 1

    recorded: list[tuple[str, Any]] = []

    class _RecordingCursor:
        def execute(self, sql: str, params: Any = ()) -> None:
            recorded.append((sql, params))

        def executemany(self, sql: str, params: Any) -> None:
            recorded.append((sql, params))

        def close(self) -> None:
            return None

    class _TestNamedCursorWrapper(NamedFormatCursorWrapper):
        __slots__ = ()
        _param_prefix: ClassVar[str] = "p"

        def _translate_sql(self, query: str) -> tuple[str, int]:
            return query, query.count("%s")

    named_wrapper = _TestNamedCursorWrapper(_RecordingCursor())
    _named_param_keys.cache_clear()

    named_wrapper.execute("SELECT %s, %s", [1, 2])
    assert recorded[0] == ("SELECT %s, %s", {"p0": 1, "p1": 2})

    hits_before_executemany = _named_param_keys.cache_info().hits
    named_wrapper.executemany(
        "INSERT INTO t VALUES (%s, %s)",
        [(10, 20), [30, 40], {"p0": 50, "p1": 60}, (70,)],
    )
    assert _named_param_keys.cache_info().hits == hits_before_executemany + 1
    assert recorded[1] == (
        "INSERT INTO t VALUES (%s, %s)",
        [{"p0": 10, "p1": 20}, {"p0": 30, "p1": 40}, {"p0": 50, "p1": 60}, {"p0": 70}],
    )

    named_wrapper.executemany("INSERT INTO t VALUES (1, 2)", [("ignored",)])
    assert recorded[2] == ("INSERT INTO t VALUES (1, 2)", [("ignored",)])


@pytest.mark.parametrize(
    (
        "wrapper_cls",
        "execute_sql",
        "execute_args",
        "expected_sql",
        "expected_args",
        "many_sql",
        "many_rows",
        "expected_many_sql",
        "expected_many_args",
    ),
    [
        (
            MySQLCursorWrapper,
            "SELECT %s",
            [1],
            "SELECT ?",
            [1],
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), (3, 4)],
            "INSERT INTO t VALUES (?, ?)",
            [(1, 2), (3, 4)],
        ),
        (
            OracleCursorWrapper,
            "SELECT %s, %s",
            [10, "hi"],
            "SELECT :arg0, :arg1",
            {"arg0": 10, "arg1": "hi"},
            "INSERT INTO t VALUES (%s, %s)",
            [(10, "a"), [20, "b"]],
            "INSERT INTO t VALUES (:arg0, :arg1)",
            [{"arg0": 10, "arg1": "a"}, {"arg0": 20, "arg1": "b"}],
        ),
        (
            DuckDBCursorWrapper,
            "SELECT %s",
            [1],
            "SELECT ?",
            [1],
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), (3, 4)],
            "INSERT INTO t VALUES (?, ?)",
            [(1, 2), (3, 4)],
        ),
        (
            BigQueryCursorWrapper,
            "SELECT %s, %s",
            [1, 2],
            "SELECT @p0, @p1",
            {"p0": 1, "p1": 2},
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), [3, 4]],
            "INSERT INTO t VALUES (@p0, @p1)",
            [{"p0": 1, "p1": 2}, {"p0": 3, "p1": 4}],
        ),
        (
            SpannerCursorWrapper,
            "SELECT %s, %s",
            [1, 2],
            "SELECT @p0, @p1",
            {"p0": 1, "p1": 2},
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), [3, 4]],
            "INSERT INTO t VALUES (@p0, @p1)",
            [{"p0": 1, "p1": 2}, {"p0": 3, "p1": 4}],
        ),
        (
            SpangresCursorWrapper,
            "SELECT %s, %s",
            [1, 2],
            "SELECT $1, $2",
            {"p1": 1, "p2": 2},
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), [3, 4]],
            "INSERT INTO t VALUES ($1, $2)",
            [{"p1": 1, "p2": 2}, {"p1": 3, "p2": 4}],
        ),
        (
            MSSQLCursorWrapper,
            "SELECT %s",
            [1],
            "SELECT ?",
            [1],
            "INSERT INTO t VALUES (%s, %s)",
            [(1, 2), (3, 4)],
            "INSERT INTO t VALUES (?, ?)",
            [(1, 2), (3, 4)],
        ),
    ],
    ids=["mysql", "oracle", "duckdb", "bigquery", "spanner", "spangres", "mssql"],
)
def test_django_backend_cursor_wrappers_use_slots_and_direct_forwarding(
    wrapper_cls: type[Any],
    execute_sql: str,
    execute_args: list[Any],
    expected_sql: str,
    expected_args: Any,
    many_sql: str,
    many_rows: list[Any],
    expected_many_sql: str,
    expected_many_args: Any,
) -> None:
    """Concrete Django cursor wrappers declare __slots__ = (), bind parameters, and forward DB-API methods directly."""
    calls: list[tuple[str, tuple[Any, ...]]] = []

    class _RecordingCursor:
        __slots__ = ()

        def execute(self, sql: str, params: Any = ()) -> str:
            calls.append(("execute", (sql, params)))
            return "executed"

        def executemany(self, sql: str, params: Any) -> str:
            calls.append(("executemany", (sql, params)))
            return "executed-many"

        def fetchone(self) -> tuple[int]:
            calls.append(("fetchone", ()))
            return (1,)

        def fetchmany(self, size: int | None = None) -> list[tuple[int]]:
            calls.append(("fetchmany", () if size is None else (size,)))
            return [(1,), (2,)]

        def fetchall(self) -> list[tuple[int]]:
            calls.append(("fetchall", ()))
            return [(1,), (2,), (3,)]

        def close(self) -> str:
            calls.append(("close", ()))
            return "closed"

    _named_param_keys.cache_clear()
    wrapper = wrapper_cls(_RecordingCursor())

    assert "__slots__" in wrapper_cls.__dict__
    assert wrapper_cls.__dict__["__slots__"] == ()
    assert not hasattr(wrapper, "__dict__")
    with pytest.raises(AttributeError):
        object.__getattribute__(wrapper, "__dict__")
    with pytest.raises(AttributeError):
        wrapper.unexpected_attr = 123

    assert wrapper.execute(execute_sql, execute_args) == "executed"
    assert calls[-1] == ("execute", (expected_sql, expected_args))

    hits_before_many = _named_param_keys.cache_info().hits
    assert wrapper.executemany(many_sql, many_rows) == "executed-many"
    assert calls[-1] == ("executemany", (expected_many_sql, expected_many_args))
    if wrapper_cls in (OracleCursorWrapper, BigQueryCursorWrapper, SpannerCursorWrapper):
        assert _named_param_keys.cache_info().hits == hits_before_many + 1

    assert wrapper.fetchone() == (1,)
    assert wrapper.fetchmany(2) == [(1,), (2,)]
    assert wrapper.fetchall() == [(1,), (2,), (3,)]
    assert wrapper.close() == "closed"

    assert calls[2:] == [
        ("fetchone", ()),
        ("fetchmany", (2,)),
        ("fetchall", ()),
        ("close", ()),
    ]


@pytest.mark.parametrize(
    ("low_mark", "high_mark", "expected_sql"),
    [
        (0, 0, "FETCH FIRST 0 ROWS ONLY"),
        (5, 5, "OFFSET 5 ROWS FETCH FIRST 0 ROWS ONLY"),
        (10, 10, "OFFSET 10 ROWS FETCH FIRST 0 ROWS ONLY"),
        (10, 5, "OFFSET 10 ROWS FETCH FIRST 0 ROWS ONLY"),
        (0, None, ""),
        (5, None, "OFFSET 5 ROWS"),
        (0, 25, "FETCH FIRST 25 ROWS ONLY"),
        (10, 35, "OFFSET 10 ROWS FETCH FIRST 25 ROWS ONLY"),
    ],
)
def test_django_oracle_limit_offset_sql_handles_zero_fetch(
    low_mark: int,
    high_mark: int | None,
    expected_sql: str,
) -> None:
    """Oracle limit_offset_sql emits FETCH FIRST 0 ROWS ONLY when fetch == 0."""
    ops = OracleDatabaseWrapper.ops_class(cast("Any", None))
    assert ops.limit_offset_sql(low_mark, high_mark) == expected_sql


def test_django_arrow_model_subclasses_own_independent_records() -> None:
    """ArrowModel subclasses and ArrowManager.contribute_to_class never share _records lists."""

    class _ModelA(ArrowModel):
        def __init__(self, **kwargs: Any) -> None:
            self.attrs = kwargs

    class _ModelB(ArrowModel):
        def __init__(self, **kwargs: Any) -> None:
            self.attrs = kwargs

    assert _ModelA.objects is not _ModelB.objects
    assert _ModelA.objects._records is not _ModelB.objects._records

    _ModelA.objects.from_arrow([{"id": 1, "name": "alpha"}])
    assert len(_ModelA.objects._records) == 1
    assert _ModelB.objects._records == []

    shared = ArrowManager([{"id": 99}])

    class _ModelC:
        def __init__(self, **kwargs: Any) -> None:
            self.attrs = kwargs

    class _ModelD:
        def __init__(self, **kwargs: Any) -> None:
            self.attrs = kwargs

    shared.contribute_to_class(_ModelC, "objects")
    shared.contribute_to_class(_ModelD, "objects")
    cast("Any", _ModelC).objects.from_arrow([{"id": 100}])
    assert len(cast("Any", _ModelC).objects._records) == 2
    assert len(cast("Any", _ModelD).objects._records) == 1


def test_django_wrapper_acquire_lease_releases_prior_and_schema_editor_is_thread_isolated() -> None:
    """acquire_lease releases any held lease before overwriting, and schema_editor isolates direct settings per thread."""
    pg_wrapper = PostgresDatabaseWrapper(
        {
            "NAME": "appdb",
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "direct_host": "10.0.0.6",
                "direct_port": 5432,
                "share_pool": False,
                "max_connections": 2,
            },
        },
        alias="lease_and_ddl",
    )
    released: list[tuple[int, int]] = []
    orig_release = pg_wrapper._broker.release

    def _spy_release(slot_index: int, generation: int) -> Any:
        released.append((slot_index, generation))
        return orig_release(slot_index, generation)

    real_broker = pg_wrapper._broker

    class _SpyBroker:
        def acquire(self, worker_pid: int, timeout_ms: int = 5000) -> Any:
            return real_broker.acquire(worker_pid=worker_pid, timeout_ms=timeout_ms)

        def release(self, slot_index: int, generation: int) -> Any:
            return _spy_release(slot_index, generation)

    cast("Any", pg_wrapper)._broker = _SpyBroker()
    try:
        slot_1 = pg_wrapper.acquire_lease()
        assert slot_1 >= 0
        slot_2 = pg_wrapper.acquire_lease()
        assert slot_2 >= 0
        assert len(released) == 1
        pg_wrapper.release_lease()
        assert len(released) == 2
    finally:
        cast("Any", pg_wrapper)._broker = real_broker

    observed_from_other_thread: list[tuple[str, bool]] = []
    entered = threading.Event()
    checked = threading.Event()

    def _reader() -> None:
        entered.wait(timeout=5.0)
        observed_from_other_thread.append((str(pg_wrapper.settings_dict["HOST"]), pg_wrapper.pooler_config.pgbouncer))
        checked.set()

    reader_thread = threading.Thread(target=_reader)
    reader_thread.start()
    with pg_wrapper.schema_editor(atomic=False):
        assert pg_wrapper.settings_dict["HOST"] == "10.0.0.6"
        assert pg_wrapper.pooler_config.pgbouncer is False
        entered.set()
        checked.wait(timeout=5.0)
    reader_thread.join(timeout=5.0)
    assert observed_from_other_thread == [("10.0.0.5", True)]
    assert pg_wrapper.settings_dict["HOST"] == "10.0.0.5"
    assert pg_wrapper.pooler_config.pgbouncer is True


def test_django_unified_placeholder_translation_across_four_backends() -> None:
    """BigQuery, Spanner GoogleSQL, Spangres, and MSSQL scanners handle comments, triple quotes, brackets, and %%."""
    bq_sql = "SELECT '''keep %s and %%''' AS s, `col%s` -- %s\n# %s\n/* %s */ FROM t WHERE a = %s AND b = %s AND c LIKE '%%foo%%'"
    bq_out, bq_count = _format_to_bigquery(bq_sql)
    assert bq_count == 2
    assert "'''keep %s and %'''" in bq_out
    assert "`col%s`" in bq_out
    assert "WHERE a = @p0 AND b = @p1 AND c LIKE '%foo%'" in bq_out

    sp_out, sp_count = _format_to_spanner(bq_sql)
    assert sp_out == bq_out
    assert sp_count == 2

    pg_sql = "SELECT \"col%s\", 'lit %% %s' /* %s */ -- %s\nFROM t WHERE a = %s AND b = %s"
    pg_out, pg_count = _format_to_spangres(pg_sql)
    assert pg_count == 2
    assert '"col%s"' in pg_out
    assert "'lit % %s'" in pg_out
    assert "WHERE a = $1 AND b = $2" in pg_out

    ms_sql = "SELECT [col%s]]name], \"q%s\", 'lit %% %s' /* %s */ -- %s\nFROM t WHERE a = %s AND b = %s"
    ms_out = _format_to_qmark_mssql(ms_sql)
    assert "[col%s]]name]" in ms_out
    assert '"q%s"' in ms_out
    assert "'lit % %s'" in ms_out
    assert "WHERE a = ? AND b = ?" in ms_out


def test_django_schema_editor_releases_ddl_lock_on_error_and_reuses_nested_direct_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """schema_editor releases _ddl_lock when derive_direct_settings raises and reuses nested direct connections."""
    pg_wrapper = PostgresDatabaseWrapper(
        {
            "NAME": "appdb",
            "HOST": "10.0.0.5",
            "PORT": 6432,
            "OPTIONS": {
                "pgbouncer": True,
                "pooler_mode": "transaction",
                "direct_host": "10.0.0.6",
                "direct_port": 5432,
                "share_pool": False,
                "max_connections": 2,
            },
        },
        alias="ddl_lock_and_nested",
    )
    editor = pg_wrapper.schema_editor(atomic=False)
    orig_derive = pg_wrapper.derive_direct_settings

    def _boom() -> dict[str, Any]:
        raise RuntimeError("direct lookup failed")

    monkeypatch.setattr(pg_wrapper, "derive_direct_settings", _boom)
    with pytest.raises(RuntimeError, match="direct lookup failed"):
        editor.__enter__()

    acquired_from_other_thread: list[bool] = []

    def _probe_lock() -> None:
        got = pg_wrapper._ddl_lock.acquire(blocking=False)
        acquired_from_other_thread.append(got)
        if got:
            pg_wrapper._ddl_lock.release()

    probe = threading.Thread(target=_probe_lock)
    probe.start()
    probe.join(timeout=5.0)
    assert acquired_from_other_thread == [True]
    assert pg_wrapper.settings_dict["HOST"] == "10.0.0.5"

    monkeypatch.setattr(pg_wrapper, "derive_direct_settings", orig_derive)
    closed_conns: list[str] = []

    class _FakeConn:
        def __init__(self, label: str) -> None:
            self.label = label

        def close(self) -> None:
            closed_conns.append(self.label)

    pooled_conn = _FakeConn("pooled")
    direct_conn = _FakeConn("direct")
    pg_wrapper.connection = cast("Any", pooled_conn)

    with pg_wrapper.schema_editor(atomic=False):
        assert pg_wrapper.connection is None
        assert pg_wrapper.settings_dict["HOST"] == "10.0.0.6"
        assert pg_wrapper.pooler_config.needs_direct_for_ddl() is False
        pg_wrapper.connection = cast("Any", direct_conn)
        with pg_wrapper.schema_editor(atomic=False):
            assert pg_wrapper.connection is direct_conn
            assert pg_wrapper.settings_dict["HOST"] == "10.0.0.6"
        assert pg_wrapper.connection is direct_conn
        assert closed_conns == []

    assert pg_wrapper.connection is pooled_conn
    assert closed_conns == ["direct"]
    assert pg_wrapper.settings_dict["HOST"] == "10.0.0.5"


class _MSSQLSampleItem(models.Model):
    """Unmanaged test model used to exercise MSSQLSchemaEditor and T-SQL compilers offline."""

    id = models.AutoField(primary_key=True)
    name = models.CharField(max_length=120)
    count = models.PositiveIntegerField(default=0)

    class Meta:
        app_label = "mssql_unit_tests"
        db_table = "mssql_item"
        managed = False


class _SpannerLedgerEntryModel(models.Model):
    """Unmanaged Django model exercising SpannerSchemaEditor DDL generation."""

    id = models.BigAutoField(primary_key=True)
    account = models.CharField(max_length=64)
    memo = models.TextField(null=True)
    amount = models.DecimalField(max_digits=12, decimal_places=2)

    class Meta:
        app_label = "spanner_unit_test"
        db_table = "ledger_entries"
        managed = False


def _make_mssql_wrapper(overrides: dict[str, Any] | None = None) -> MSSQLDatabaseWrapper:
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
    return MSSQLDatabaseWrapper(base_settings, alias="default")


def _make_bigquery_wrapper(**overrides: Any) -> BigQueryDatabaseWrapper:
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
    return BigQueryDatabaseWrapper(base_settings)


def _make_duckdb_wrapper(settings_dict: dict[str, Any] | None = None) -> DuckDBDatabaseWrapper:
    if settings_dict is not None:
        return DuckDBDatabaseWrapper(settings_dict)
    return DuckDBDatabaseWrapper({"NAME": ":memory:", "OPTIONS": {"threads": 1}})


def _mssql_field(name: str) -> Any:
    return _MSSQLSampleItem._meta.get_field(name)


def _make_backend_wrapper(backend: str) -> Any:
    if backend == "mssql":
        return _make_mssql_wrapper()
    if backend == "spanner":
        return SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "googlesql"})
    if backend == "spangres":
        return SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "spangres"})
    if backend == "bigquery":
        return _make_bigquery_wrapper()
    return _make_duckdb_wrapper()


@pytest.mark.parametrize(
    (
        "backend",
        "expected_vendor",
        "expected_display",
        "expected_scheme",
        "expected_paramstyle",
        "expected_classes",
        "expected_max_name",
        "expected_types",
    ),
    [
        pytest.param(
            "mssql",
            "mssql",
            "SQL Server (Vertebra)",
            "mssql",
            "qmark",
            (
                MSSQLClient,
                MSSQLCreation,
                MSSQLFeatures,
                MSSQLIntrospection,
                MSSQLOperations,
                MSSQLValidation,
                MSSQLSchemaEditor,
            ),
            128,
            {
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
            },
            id="mssql",
        ),
        pytest.param(
            "spanner",
            "spanner",
            "Cloud Spanner (Vertebra)",
            "spanner",
            "named",
            (
                SpannerClient,
                SpannerCreation,
                SpannerFeatures,
                SpannerIntrospection,
                SpannerOperations,
                SpannerValidation,
                SpannerSchemaEditor,
            ),
            128,
            {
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
            },
            id="spanner",
        ),
        pytest.param(
            "spangres",
            "spanner",
            "Cloud Spanner (Vertebra)",
            "spanner",
            "named",
            (
                SpannerClient,
                SpannerCreation,
                SpannerFeatures,
                SpannerIntrospection,
                SpannerOperations,
                SpannerValidation,
                SpannerSchemaEditor,
            ),
            128,
            {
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
            },
            id="spangres",
        ),
        pytest.param(
            "bigquery",
            "bigquery",
            "BigQuery (Vertebra)",
            "bigquery",
            "named",
            (
                BigQueryClient,
                BigQueryCreation,
                BigQueryFeatures,
                BigQueryIntrospection,
                BigQueryOperations,
                BigQueryValidation,
                BigQuerySchemaEditor,
            ),
            300,
            {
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
            },
            id="bigquery",
        ),
        pytest.param(
            "duckdb",
            "duckdb",
            "DuckDB (Vertebra)",
            "duckdb",
            "qmark",
            (
                DuckDBClient,
                DuckDBCreation,
                DuckDBFeatures,
                DuckDBIntrospection,
                DuckDBOperations,
                DuckDBValidation,
                DuckDBSchemaEditor,
            ),
            63,
            {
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
            },
            id="duckdb",
        ),
    ],
)
def test_django_backend_contract_matrix_metadata_and_data_types(
    backend: str,
    expected_vendor: str,
    expected_display: str,
    expected_scheme: str,
    expected_paramstyle: str,
    expected_classes: tuple[type[Any], ...],
    expected_max_name: int,
    expected_types: dict[str, str],
) -> None:
    """Verify shared DatabaseWrapper metadata, class wiring, ops limits, and full data_types across backends."""
    wrapper: Any = _make_backend_wrapper(backend)
    assert isinstance(wrapper, BaseDatabaseWrapper)
    wrapper_any = cast("Any", wrapper)
    assert wrapper_any.vendor == expected_vendor
    assert wrapper_any.display_name == expected_display
    assert wrapper_any.driver_scheme == expected_scheme
    assert wrapper_any.Database.paramstyle == expected_paramstyle
    assert (
        wrapper.client_class,
        wrapper.creation_class,
        wrapper.features_class,
        wrapper.introspection_class,
        wrapper.ops_class,
        wrapper.validation_class,
        wrapper.SchemaEditorClass,
    ) == expected_classes
    assert wrapper.features.supports_paramstyle_pyformat is False
    assert wrapper.ops.max_name_length() == expected_max_name
    assert wrapper.ops.no_limit_value() is None
    assert wrapper.ops.sql_flush(no_style(), []) == []
    assert wrapper.data_types == expected_types


@pytest.mark.parametrize(
    ("backend", "raw_sql", "expected_sql"),
    [
        pytest.param("mssql", "SELECT %s, %s", "SELECT ?, ?", id="mssql-pair"),
        pytest.param("mssql", "SELECT 100%%, %s", "SELECT 100%, ?", id="mssql-pct"),
        pytest.param(
            "mssql",
            "SELECT [col %s] FROM [tbl]]%s] WHERE [a] = %s",
            "SELECT [col %s] FROM [tbl]]%s] WHERE [a] = ?",
            id="mssql-bracket",
        ),
        pytest.param(
            "mssql",
            'SELECT "col %s", "col ""%s""" WHERE "a" = %s',
            'SELECT "col %s", "col ""%s""" WHERE "a" = ?',
            id="mssql-dquote",
        ),
        pytest.param(
            "mssql",
            "SELECT 'literal %s', 'it''s %s', '100%%' WHERE [x] = %s",
            "SELECT 'literal %s', 'it''s %s', '100%' WHERE [x] = ?",
            id="mssql-squote",
        ),
        pytest.param(
            "mssql",
            "SELECT %s -- comment %s\nWHERE [b] = %s",
            "SELECT ? -- comment %s\nWHERE [b] = ?",
            id="mssql-line-comment",
        ),
        pytest.param("mssql", "SELECT /* block %s */ %s", "SELECT /* block %s */ ?", id="mssql-block-comment"),
        pytest.param("duckdb", "SELECT %s, %s", "SELECT ?, ?", id="duckdb-pair"),
        pytest.param("duckdb", "SELECT 10 %% 3, %s", "SELECT 10 % 3, ?", id="duckdb-pct"),
        pytest.param("duckdb", "SELECT 'literal %s' AS txt, %s", "SELECT 'literal %s' AS txt, ?", id="duckdb-squote"),
        pytest.param(
            "duckdb",
            'SELECT "col %s" FROM tbl WHERE x = %s',
            'SELECT "col %s" FROM tbl WHERE x = ?',
            id="duckdb-dquote",
        ),
        pytest.param(
            "duckdb",
            "SELECT %s -- comment %s\nWHERE a = %s",
            "SELECT ? -- comment %s\nWHERE a = ?",
            id="duckdb-line-comment",
        ),
        pytest.param("duckdb", "SELECT /* block %s */ %s", "SELECT /* block %s */ ?", id="duckdb-block-comment"),
        pytest.param(
            "duckdb",
            "SELECT 'escaped ''%s'' %%' WHERE k = %s",
            "SELECT 'escaped ''%s'' %' WHERE k = ?",
            id="duckdb-escaped-quote",
        ),
    ],
)
def test_django_qmark_placeholder_translation_matrix(backend: str, raw_sql: str, expected_sql: str) -> None:
    """Verify qmark %s -> ? translation outside literals, identifiers, and comments for MSSQL and DuckDB."""
    translator = _format_to_qmark_mssql if backend == "mssql" else _format_to_qmark_duckdb
    assert translator(raw_sql) == expected_sql


@pytest.mark.parametrize(
    ("backend", "sql", "expected_sql", "expected_count"),
    [
        pytest.param(
            "spanner",
            "SELECT 'it''s %s' FROM t WHERE x = %s",
            "SELECT 'it''s %s' FROM t WHERE x = @p0",
            1,
            id="spanner-escaped-squote",
        ),
        pytest.param(
            "spanner",
            'SELECT "a""%s" FROM t WHERE x = %s',
            'SELECT "a""%s" FROM t WHERE x = @p0',
            1,
            id="spanner-escaped-dquote",
        ),
        pytest.param(
            "spanner",
            "SELECT '''it's %s %%''' FROM t WHERE x = %s",
            "SELECT '''it's %s %''' FROM t WHERE x = @p0",
            1,
            id="spanner-triple-squote",
        ),
        pytest.param(
            "spanner",
            'SELECT """a "b" %s %%""" FROM t WHERE x = %s',
            'SELECT """a "b" %s %""" FROM t WHERE x = @p0',
            1,
            id="spanner-triple-dquote",
        ),
        pytest.param(
            "spanner", "SELECT '' FROM t WHERE x = %s", "SELECT '' FROM t WHERE x = @p0", 1, id="spanner-empty-squote"
        ),
        pytest.param(
            "spanner",
            "SELECT 'abc\\\\' FROM t WHERE x = %s",
            "SELECT 'abc\\\\' FROM t WHERE x = @p0",
            1,
            id="spanner-backslash",
        ),
        pytest.param(
            "spanner",
            "SELECT r'foo\\bar %s' FROM t WHERE x = %s",
            "SELECT r'foo\\bar %s' FROM t WHERE x = @p0",
            1,
            id="spanner-raw-str",
        ),
        pytest.param(
            "spanner",
            "SELECT `bad\\`%s`, `a\\\\` FROM t WHERE a = %s",
            "SELECT `bad\\`%s`, `a\\\\` FROM t WHERE a = @p0",
            1,
            id="spanner-escaped-backtick",
        ),
        pytest.param(
            "spanner",
            "SELECT * FROM t WHERE a = %s # %s\nAND b = '%%literal' AND c = %s",
            "SELECT * FROM t WHERE a = @p0 # %s\nAND b = '%literal' AND c = @p1",
            2,
            id="spanner-comment-pct",
        ),
        pytest.param(
            "spangres",
            "SELECT \"col\"\"%s\" FROM t WHERE a = %s -- %s\nAND b = 'it''s %%s %s' /* %s */ AND c = %s AND d = 10 %% 3",
            "SELECT \"col\"\"%s\" FROM t WHERE a = $1 -- %s\nAND b = 'it''s %s %s' /* %s */ AND c = $2 AND d = 10 % 3",
            2,
            id="spangres-comments-quotes-pct",
        ),
        pytest.param(
            "bigquery",
            "SELECT * FROM `orders` WHERE id = %s AND status = %s",
            "SELECT * FROM `orders` WHERE id = @p0 AND status = @p1",
            2,
            id="bigquery-pair",
        ),
        pytest.param(
            "bigquery", "SELECT '100%%' AS pct, %s AS label", "SELECT '100%' AS pct, @p0 AS label", 1, id="bigquery-pct"
        ),
        pytest.param(
            "bigquery",
            "SELECT `col%s`, \"%s\", '\\'%%s' FROM t WHERE x = %s",
            "SELECT `col%s`, \"%s\", '\\'%s' FROM t WHERE x = @p0",
            1,
            id="bigquery-quoted",
        ),
        pytest.param(
            "bigquery",
            "SELECT `bad\\`col` FROM t WHERE x = %s",
            "SELECT `bad\\`col` FROM t WHERE x = @p0",
            1,
            id="bigquery-escaped-backtick",
        ),
        pytest.param(
            "bigquery",
            "SELECT `foo\\\\` FROM t WHERE x = %s",
            "SELECT `foo\\\\` FROM t WHERE x = @p0",
            1,
            id="bigquery-escaped-backslash",
        ),
        pytest.param(
            "bigquery",
            "# %s hash comment\n-- %s dash comment\n/* %s block */ SELECT %s",
            "# %s hash comment\n-- %s dash comment\n/* %s block */ SELECT @p0",
            1,
            id="bigquery-comments",
        ),
    ],
)
def test_django_named_placeholder_translation_matrix(
    backend: str,
    sql: str,
    expected_sql: str,
    expected_count: int,
) -> None:
    """Verify named placeholder translation across Spanner GoogleSQL, Spangres, and BigQuery."""
    translators = {
        "spanner": _format_to_spanner,
        "spangres": _format_to_spangres,
        "bigquery": _format_to_bigquery,
    }
    assert translators[backend](sql) == (expected_sql, expected_count)


@pytest.mark.parametrize(
    ("backend", "bad_lookup"),
    [
        pytest.param("mssql", "year; DROP TABLE users--", id="mssql"),
        pytest.param("spanner", "year FROM x) UNION SELECT 1 --", id="spanner"),
        pytest.param("spangres", "year FROM x) UNION SELECT 1 --", id="spangres"),
        pytest.param("bigquery", "day) FROM x; DROP TABLE y --", id="bigquery"),
        pytest.param("bigquery", "invalid_part", id="bigquery-invalid"),
        pytest.param("bigquery", "WEEK(SUNDAY)", id="bigquery-week-sunday"),
        pytest.param("bigquery", "", id="bigquery-empty"),
        pytest.param("duckdb", "year FROM x); DROP TABLE t; --", id="duckdb"),
    ],
)
def test_django_backend_rejects_invalid_lookup_types(backend: str, bad_lookup: str) -> None:
    """Verify date/time extract and trunc operations reject untrusted lookup_type inputs."""
    ops = _make_backend_wrapper(backend).ops
    with pytest.raises(ValueError):
        ops.date_extract_sql(bad_lookup, "created_at", [])
    if backend in {"spanner", "spangres", "bigquery", "duckdb"}:
        with pytest.raises(ValueError):
            ops.datetime_extract_sql(bad_lookup, "created_at", [], "UTC")
    if backend in {"spanner", "spangres", "bigquery"}:
        with pytest.raises(ValueError):
            ops.date_trunc_sql(bad_lookup, "created_at", [])
        with pytest.raises(ValueError):
            ops.datetime_trunc_sql(bad_lookup, "created_at", [], "UTC")
        with pytest.raises(ValueError):
            ops.time_trunc_sql(bad_lookup, "created_at", [])


def test_mssql_wrapper_config_and_entra_tls_mapping() -> None:
    r"""Verify HOST\\INSTANCE, DSN, TLS/PEM, Cloud SQL, Entra, and share_pool option mapping."""
    instance_wrapper = _make_mssql_wrapper(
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
    entra_wrapper = _make_mssql_wrapper(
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

    dsn_cfg: MSSQLConfig = _make_mssql_wrapper(
        {
            "OPTIONS": {
                "share_pool": False,
                "dsn": "mssql://admin:test-token-placeholder@db.local:14330/analytics?encryption=required",
                "read_only_intent": True,
            }
        }
    ).get_connection_params()["config"]
    assert dsn_cfg.host == "db.local"
    assert dsn_cfg.port == 14330
    assert dsn_cfg.database == "analytics"
    assert dsn_cfg.read_only_intent is True

    with pytest.raises(ImproperConfigurationError):
        _make_mssql_wrapper(
            {"OPTIONS": {"share_pool": False, "authentication": "ActiveDirectoryPassword"}}
        ).get_connection_params()

    version_cursor = StubCursor(result_sets=[[("16.0.4135.4",)]])
    wrapper: Any = _make_mssql_wrapper()

    @contextlib.contextmanager
    def _fake_temp_conn() -> Any:
        yield version_cursor

    wrapper.temporary_connection = _fake_temp_conn
    assert wrapper.get_database_version() == (16, 0, 4135, 4)
    assert "SERVERPROPERTY('ProductVersion')" in version_cursor.executed[0][0]

    nodb_cursor = StubCursor()

    @contextlib.contextmanager
    def _fake_nodb_cursor() -> Any:
        yield nodb_cursor

    creation: Any = wrapper.creation
    creation._nodb_cursor = _fake_nodb_cursor
    created_name = creation._create_test_db(verbosity=0, autoclobber=True)
    creation._destroy_test_db(created_name, verbosity=0)
    assert [stmt for stmt, _ in nodb_cursor.executed] == [
        f"CREATE DATABASE [{created_name}]",
        f"ALTER DATABASE [{created_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE",
        f"DROP DATABASE [{created_name}]",
    ]


@pytest.mark.parametrize("share_pool", [False, True])
def test_mssql_get_new_connection_isolates_wrapper_driver(
    monkeypatch: pytest.MonkeyPatch,
    share_pool: bool,
) -> None:
    """Verify get_new_connection passes share_pool=False so wrappers never share driver transaction state."""
    captured: list[dict[str, Any]] = []

    class _FakeDBAPIConn:
        def __init__(self, cfg: Any, **kwargs: Any) -> None:
            captured.append({"cfg": cfg, "kwargs": kwargs})
            self.autocommit = False

    monkeypatch.setattr(mssql_base, "SyncDBAPIConnection", _FakeDBAPIConn)
    wrapper = _make_mssql_wrapper({"OPTIONS": {"share_pool": share_pool}})
    conn = wrapper.get_new_connection(wrapper.get_connection_params())
    assert conn.autocommit is True
    assert len(captured) == 1
    assert captured[0]["kwargs"]["share_pool"] is False
    assert captured[0]["kwargs"]["broker"] is (wrapper.broker if share_pool else None)


@pytest.mark.parametrize(
    ("raw_sql", "params", "expected_sql"),
    [
        ("SELECT 1", None, "SELECT 1"),
        ("SELECT 100%%", None, "SELECT 100%%"),
        ("SELECT '100%%' WHERE [name] LIKE 'a%%'", None, "SELECT '100%%' WHERE [name] LIKE 'a%%'"),
        ("SELECT 100%%", (), "SELECT 100%"),
        ("SELECT '100%%' WHERE [name] LIKE 'a%%'", (), "SELECT '100%' WHERE [name] LIKE 'a%'"),
        (
            'SELECT [col %%], "col %%" FROM [t] -- comment %%\n',
            (),
            'SELECT [col %%], "col %%" FROM [t] -- comment %%\n',
        ),
    ],
)
def test_mssql_cursor_wrapper_percent_escaping_depends_on_params(
    raw_sql: str,
    params: Any,
    expected_sql: str,
) -> None:
    """Verify MSSQLCursorWrapper.execute preserves raw SQL when params is None and unescapes %% when parameterized."""
    raw_cursor = StubCursor()
    MSSQLCursorWrapper(raw_cursor).execute(raw_sql, params)
    assert raw_cursor.executed == [(expected_sql, params)]


def test_mssql_features_and_operations() -> None:
    """Verify MSSQLFeatures, MSSQLOperations, and DatabaseWrapper check constraints."""
    wrapper = _make_mssql_wrapper()
    features = wrapper.features
    assert features.supports_transactions is True
    assert features.uses_savepoints is True
    assert features.can_release_savepoints is False
    assert features.can_rollback_ddl is True
    assert features.supports_sequence_reset is False
    assert features.minimum_database_version == (16,)
    assert features.can_return_columns_from_insert is True
    assert features.can_return_rows_from_bulk_insert is False
    assert features.has_native_uuid_field is True
    assert features.has_select_for_update is False
    assert features.max_query_params == 2100
    assert features.requires_literal_defaults is True
    assert features.supports_ignore_conflicts is False
    assert features.supports_nullable_unique_constraints is False
    assert features.supports_partially_nullable_unique_constraints is False
    assert features.supports_order_by_nulls_modifier is False
    assert features.supports_functions_in_partial_indexes is False
    assert features.supports_expression_indexes is False
    assert features.supports_boolean_expr_in_select_clause is False
    assert features.supports_comparing_boolean_expr is False
    assert features.supports_json_field_contains is False
    assert features.supports_json_negative_indexing is False
    assert features.supports_tuple_lookups is False
    assert features.supports_tuple_comparison_against_subquery is False
    assert "'[', '\\['" in wrapper.pattern_esc

    ops: Any = wrapper.ops
    assert ops.quote_name("users") == "[users]"
    assert ops.quote_name("[users]") == "[users]"
    assert ops.quote_name("a]b") == "[a]]b]"
    assert ops.quote_name("[") == "[[]"
    assert ops.quote_name("]") == "[]]]"
    assert ops.quote_name("[]") == "[]"
    assert ops.limit_offset_sql(0, 5) == "OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY"
    assert ops.limit_offset_sql(10, 20) == "OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY"
    assert ops.limit_offset_sql(10, None) == "OFFSET 10 ROWS"
    assert ops.limit_offset_sql(0, None) == ""
    assert ops.limit_offset_sql(0, 0) == ""
    assert ops.limit_offset_sql(5, 5) == ""
    assert ops.limit_offset_sql(10, 5) == ""
    assert ops.returning_columns([]) == ("", ())
    assert ops.returning_columns([_MSSQLSampleItem._meta.pk, _mssql_field("name")]) == (
        "OUTPUT INSERTED.[id], INSERTED.[name]",
        (),
    )

    id_cursor = StubCursor(result_sets=[[(42,)]])
    assert ops.last_insert_id(id_cursor, "mssql_item", "id") == 42
    assert id_cursor.executed[0][0] == "SELECT CAST(SCOPE_IDENTITY() AS BIGINT)"
    assert ops.start_transaction_sql() == "BEGIN TRANSACTION;"
    assert ops.savepoint_create_sql("sp1") == "SAVE TRANSACTION [sp1]"
    assert ops.savepoint_rollback_sql("sp1") == "ROLLBACK TRANSACTION [sp1]"
    assert ops.savepoint_commit_sql("sp1") == ""
    assert ops.datetime_cast_date_sql("[ts]", ["p1"], "UTC") == ("CAST([ts] AS date)", ("p1",))
    assert ops.datetime_cast_time_sql("[ts]", ["p1"], "UTC") == ("CAST([ts] AS time)", ("p1",))
    assert ops.date_extract_sql("year", "[created]", []) == ("DATEPART(year, [created])", ())
    assert ops.date_extract_sql("week_day", "[created]", [1]) == ("DATEPART(weekday, [created])", (1,))
    iso_dow_sql, iso_dow_params = ops.date_extract_sql("iso_week_day", "[created]", [])
    assert (iso_dow_sql, iso_dow_params) == ("((DATEPART(weekday, [created]) + @@DATEFIRST - 2) % 7) + 1", ())
    assert ops.date_extract_sql("iso_year", "[created]", ["2021-01-01"]) == (
        "YEAR(DATEADD(day, 26 - DATEPART(iso_week, [created]), [created]))",
        ("2021-01-01", "2021-01-01"),
    )
    raw_iso_cursor = StubCursor()
    wrapped_iso_cursor = MSSQLCursorWrapper(raw_iso_cursor)
    wrapped_iso_cursor.execute(f"SELECT {iso_dow_sql} FROM [t] WHERE [x] = %s", ("v",))
    wrapped_iso_cursor.execute(f"SELECT {iso_dow_sql} FROM [t]")
    assert raw_iso_cursor.executed == [
        (f"SELECT {iso_dow_sql} FROM [t] WHERE [x] = ?", ("v",)),
        (f"SELECT {iso_dow_sql} FROM [t]", None),
    ]
    assert ops.datetime_extract_sql("hour", "[ts]", [], "UTC") == ("DATEPART(hour, [ts])", ())
    assert ops.date_trunc_sql("month", "[created]", []) == ("DATETRUNC(month, [created])", ())
    assert ops.datetime_trunc_sql("day", "[ts]", [], "UTC") == ("DATETRUNC(day, [ts])", ())
    assert ops.time_trunc_sql("minute", "[t]", []) == ("DATETRUNC(minute, [t])", ())

    flush_stmts = ops.sql_flush(no_style(), ["mssql_item"], reset_sequences=True)
    assert flush_stmts[0] == "DELETE FROM [mssql_item];"
    assert "IF EXISTS (SELECT 1 FROM sys.identity_columns" in flush_stmts[1]
    assert "OBJECT_ID(N'[mssql_item]')" in flush_stmts[1]
    assert "last_value IS NOT NULL" in flush_stmts[1]
    assert "DBCC CHECKIDENT (N'[mssql_item]', RESEED, 0);" in flush_stmts[1]
    cascade_stmts = ops.sql_flush(no_style(), ["parent", "child"], reset_sequences=True, allow_cascade=True)
    assert cascade_stmts[0] == "ALTER TABLE [parent] NOCHECK CONSTRAINT ALL;"
    assert cascade_stmts[1] == "ALTER TABLE [child] NOCHECK CONSTRAINT ALL;"
    assert cascade_stmts[-2] == "ALTER TABLE [parent] WITH CHECK CHECK CONSTRAINT ALL;"
    assert cascade_stmts[-1] == "ALTER TABLE [child] WITH CHECK CHECK CONSTRAINT ALL;"
    assert ops.format_for_duration_arithmetic("[dur]") == "CAST([dur] AS BIGINT)"
    assert ops.fk_on_delete_sql("CASCADE") == " ON DELETE CASCADE"
    assert ops.fk_on_delete_sql("") == ""
    assert ops.prep_for_like_query(r"a\b%c_d[e") == r"a\\b\%c\_d\[e"
    assert ops.prep_for_iexact_query("abc") == "abc"
    assert ops.lookup_cast("iexact") == "UPPER(%s)"
    assert ops.lookup_cast("icontains") == "UPPER(%s)"
    assert ops.lookup_cast("istartswith") == "UPPER(%s)"
    assert ops.lookup_cast("iendswith") == "UPPER(%s)"
    assert ops.lookup_cast("exact") == "%s"
    assert ops.lookup_cast("contains") == "%s"

    iexact_query = Query(_MSSQLSampleItem)
    iexact_query.add_q(Q(name__iexact="Alice"))
    iexact_sql, iexact_params = iexact_query.get_compiler(connection=wrapper).as_sql()
    assert "UPPER([mssql_item].[name]) = UPPER(%s)" in iexact_sql
    assert iexact_params == ("Alice",)

    icontains_query = Query(_MSSQLSampleItem)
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
    assert wrapper.data_types_suffix == {
        "AutoField": "IDENTITY (1, 1)",
        "BigAutoField": "IDENTITY (1, 1)",
        "SmallAutoField": "IDENTITY (1, 1)",
    }
    assert wrapper.data_type_check_constraints["PositiveIntegerField"] == "[%(column)s] >= 0"


@pytest.mark.parametrize(
    ("table_name", "expected_quoted", "expected_escaped"),
    [
        ("mssql_item", "[mssql_item]", "[mssql_item]"),
        ("order", "[order]", "[order]"),
        ("user's item", "[user's item]", "[user''s item]"),
    ],
)
def test_mssql_sql_flush_quotes_dbcc_checkident_table_names(
    table_name: str,
    expected_quoted: str,
    expected_escaped: str,
) -> None:
    """Verify sql_flush passes bracket-quoted Unicode literals to OBJECT_ID and DBCC CHECKIDENT."""
    flush_stmts = cast("Any", _make_mssql_wrapper().ops).sql_flush(no_style(), [table_name], reset_sequences=True)
    assert flush_stmts[0] == f"DELETE FROM {expected_quoted};"
    assert f"OBJECT_ID(N'{expected_escaped}')" in flush_stmts[1]
    assert f"DBCC CHECKIDENT (N'{expected_escaped}', RESEED, 0);" in flush_stmts[1]


def test_mssql_schema_editor_tsql_ddl() -> None:
    """Verify T-SQL CREATE TABLE, ALTER COLUMN, DROP INDEX, sp_rename, default-constraint cleanup, and quote_value."""
    wrapper: Any = _make_mssql_wrapper()
    cursor = StubCursor(result_sets=[[("DF_mssql_item_count",)], [], [("DF_mssql_item_count_2",)], []])
    wrapper.cursor = lambda: cursor

    with MSSQLSchemaEditor(wrapper, collect_sql=True, atomic=False) as editor_raw:
        editor: Any = editor_raw
        editor.create_model(_MSSQLSampleItem)
        create_sql = editor.collected_sql[0]
        assert create_sql.startswith("CREATE TABLE [mssql_item] (")
        assert "IDENTITY (1, 1)" in create_sql
        assert "[name] nvarchar(120) NOT NULL" in create_sql
        assert "[count] int NOT NULL CHECK ([count] >= 0)" in create_sql
        extra_field = models.CharField(max_length=50, null=True)
        extra_field.set_attributes_from_name("label")
        editor.add_field(_MSSQLSampleItem, extra_field)
        assert any(sql.startswith("ALTER TABLE [mssql_item] ADD [label] nvarchar(50)") for sql in editor.collected_sql)
        nullable_name = models.CharField(max_length=120, null=True)
        nullable_name.set_attributes_from_name("name")
        assert editor._alter_column_null_sql(_MSSQLSampleItem, _mssql_field("name"), nullable_name) == (
            "ALTER COLUMN [name] nvarchar(120) NULL",
            [],
        )
        not_null_name = models.CharField(max_length=120, null=False)
        not_null_name.set_attributes_from_name("name")
        assert editor._alter_column_null_sql(_MSSQLSampleItem, nullable_name, not_null_name)[0] == (
            "ALTER COLUMN [name] nvarchar(120) NOT NULL"
        )
        assert editor.sql_delete_index == "DROP INDEX %(name)s ON %(table)s"
        assert editor.sql_rename_table == "EXEC sp_rename %(old_table)s, %(new_table)s"
        assert editor.sql_alter_column_type == "ALTER COLUMN %(column)s %(type)s%(collation)s%(null)s"
        editor.alter_db_table(_MSSQLSampleItem, "mssql_item", "mssql_item_v2")
        assert editor.collected_sql[-1] == "EXEC sp_rename N'[mssql_item]', N'mssql_item_v2';"
        editor.alter_db_table(_MSSQLSampleItem, "mssql_item", "mssql_item")
        assert len(editor.collected_sql) == 3
        assert editor.quote_value(None) == "NULL"
        assert editor.quote_value(True) == "1"
        assert editor.quote_value(False) == "0"
        assert editor.quote_value(42) == "42"
        assert editor.quote_value(Decimal("3.14")) == "3.14"
        assert editor.quote_value(b"\xde\xad\xbe\xef") == "0xDEADBEEF"
        assert editor.quote_value("O'Brien") == "N'O''Brien'"
        assert editor.prepare_default("hello") == "N'hello'"

    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as live_editor:
        live_editor.remove_field(_MSSQLSampleItem, _mssql_field("count"))
    executed_sqls = [stmt for stmt, _ in cursor.executed]
    assert any("SCHEMA_NAME(t.schema_id) = SCHEMA_NAME()" in s for s in executed_sqls)
    assert next(i for i, s in enumerate(executed_sqls) if "DF_mssql_item_count" in s) < next(
        i for i, s in enumerate(executed_sqls) if "DROP COLUMN [count]" in s
    )


@pytest.mark.parametrize(
    ("old_null", "new_null", "new_default", "expected_suffix"),
    [
        (False, False, models.NOT_PROVIDED, "NOT NULL"),
        (True, True, models.NOT_PROVIDED, "NULL"),
        (False, True, models.NOT_PROVIDED, "NULL"),
        (True, False, models.NOT_PROVIDED, "NOT NULL"),
        (True, False, "fallback", "NULL"),
    ],
)
def test_mssql_schema_editor_alter_column_type_preserves_nullability(
    old_null: bool,
    new_null: bool,
    new_default: Any,
    expected_suffix: str,
) -> None:
    """Verify _alter_column_type_sql emits explicit NULL/NOT NULL and defers NOT NULL on 4-way defaults."""
    wrapper: Any = _make_mssql_wrapper()
    old_field = models.CharField(max_length=50, null=old_null)
    old_field.set_attributes_from_name("title")
    old_field.model = _MSSQLSampleItem
    new_field = models.CharField(max_length=120, null=new_null, default=new_default)
    new_field.set_attributes_from_name("title")
    new_field.model = _MSSQLSampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=True, atomic=False) as editor_raw:
        fragment, extra = cast("Any", editor_raw)._alter_column_type_sql(
            _MSSQLSampleItem, old_field, new_field, "nvarchar(120)", None, None
        )
    assert fragment == (f"ALTER COLUMN [title] nvarchar(120) {expected_suffix}", [])
    assert extra == []


def test_mssql_schema_editor_alter_field_defaults_and_rename() -> None:
    """Verify alter_field generates valid single ALTER TABLE default DDL, skips empty drops, and uses sp_rename."""
    wrapper: Any = _make_mssql_wrapper()
    wrapper.introspection.get_constraints = lambda _cursor, _table: {}

    add_cursor = StubCursor(result_sets=[[]])
    wrapper.cursor = lambda: add_cursor
    old_plain = models.IntegerField()
    old_plain.set_attributes_from_name("qty")
    old_plain.model = _MSSQLSampleItem
    new_db_default = models.IntegerField(db_default=42)
    new_db_default.set_attributes_from_name("qty")
    new_db_default.model = _MSSQLSampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, old_plain, new_db_default)
    add_sqls = [stmt for stmt, _ in add_cursor.executed]
    assert "ALTER TABLE [mssql_item] ADD DEFAULT 42 FOR [qty]" in add_sqls
    assert not any(stmt.startswith("ALTER TABLE [mssql_item] ALTER TABLE") for stmt in add_sqls)

    change_cursor = StubCursor(result_sets=[[("DF_qty_old",)], []])
    wrapper.cursor = lambda: change_cursor
    updated_db_default = models.IntegerField(db_default=99)
    updated_db_default.set_attributes_from_name("qty")
    updated_db_default.model = _MSSQLSampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, new_db_default, updated_db_default)
    change_sqls = [stmt for stmt, _ in change_cursor.executed]
    assert change_sqls.index("ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_old]") < change_sqls.index(
        "ALTER TABLE [mssql_item] ADD DEFAULT 99 FOR [qty]"
    )

    drop_multi_cursor = StubCursor(result_sets=[[("DF_qty_1",), ("DF_qty_2",)], [], []])
    wrapper.cursor = lambda: drop_multi_cursor
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, updated_db_default, old_plain)
    drop_multi_sqls = [stmt for stmt, _ in drop_multi_cursor.executed]
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_1]" in drop_multi_sqls
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_qty_2]" in drop_multi_sqls
    assert not any("DROP DEFAULT" in stmt for stmt in drop_multi_sqls)

    drop_none_cursor = StubCursor(result_sets=[[]])
    wrapper.cursor = lambda: drop_none_cursor
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, updated_db_default, old_plain)
    drop_none_sqls = [stmt for stmt, _ in drop_none_cursor.executed]
    assert not any(stmt.strip() == "ALTER TABLE [mssql_item]" for stmt in drop_none_sqls)
    assert not any("DROP CONSTRAINT" in stmt for stmt in drop_none_sqls)

    four_way_cursor = StubCursor(result_sets=[[], [], [], [], [("DF_status_temp",)], []])
    wrapper.cursor = lambda: four_way_cursor
    old_nullable = models.IntegerField(null=True)
    old_nullable.set_attributes_from_name("status")
    old_nullable.model = _MSSQLSampleItem
    new_not_null = models.IntegerField(null=False, default=7)
    new_not_null.set_attributes_from_name("status")
    new_not_null.model = _MSSQLSampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, old_nullable, new_not_null)
    four_way_sqls = [stmt for stmt, _ in four_way_cursor.executed]
    assert "ALTER TABLE [mssql_item] ADD DEFAULT 7 FOR [status]" in four_way_sqls
    assert "ALTER TABLE [mssql_item] ALTER COLUMN [status] int NOT NULL" in four_way_sqls
    assert "ALTER TABLE [mssql_item] DROP CONSTRAINT [DF_status_temp]" in four_way_sqls
    assert not any(stmt.startswith("ALTER TABLE [mssql_item] ALTER TABLE") for stmt in four_way_sqls)

    rename_cursor = StubCursor()
    wrapper.cursor = lambda: rename_cursor
    old_name = models.CharField(max_length=120)
    old_name.set_attributes_from_name("name")
    old_name.model = _MSSQLSampleItem
    renamed_field = models.CharField(max_length=120)
    renamed_field.set_attributes_from_name("title")
    renamed_field.model = _MSSQLSampleItem
    with MSSQLSchemaEditor(wrapper, collect_sql=False, atomic=False) as editor:
        editor.alter_field(_MSSQLSampleItem, old_name, renamed_field)
    rename_sqls = [stmt for stmt, _ in rename_cursor.executed]
    assert "EXEC sp_rename N'[mssql_item].[name]', N'title', N'COLUMN'" in rename_sqls
    assert not any("RENAME COLUMN" in stmt for stmt in rename_sqls)


def test_mssql_introspection_catalog_queries_and_composite_fk() -> None:
    """Verify INFORMATION_SCHEMA and sys.* catalog introspection including Django 6.0 3-tuple relations and composite FKs."""
    wrapper = _make_mssql_wrapper()
    introspection: Any = wrapper.introspection
    cursor = StubCursor(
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
    assert [(t.name, t.type) for t in introspection.get_table_list(cursor)] == [("mssql_item", "t"), ("v_items", "v")]
    assert "TABLE_SCHEMA = SCHEMA_NAME()" in cursor.executed[0][0]
    desc = introspection.get_table_description(cursor, "mssql_item")
    assert "ic.TABLE_SCHEMA = SCHEMA_NAME()" in cursor.executed[1][0]
    assert "sys.objects o" in cursor.executed[1][0]
    assert "o.type IN ('U', 'V')" in cursor.executed[1][0]
    assert [col.name for col in desc] == ["id", "name", "body"]
    assert desc[0].is_identity is True
    assert desc[1].internal_size == 120
    assert desc[2].internal_size is None
    assert introspection.data_types_reverse["uniqueidentifier"] == "UUIDField"
    assert introspection.data_types_reverse["datetime2"] == "DateTimeField"
    assert introspection.get_sequences(cursor, "mssql_item") == [{"table": "mssql_item", "column": "id"}]
    assert "SCHEMA_NAME(t.schema_id) = SCHEMA_NAME()" in cursor.executed[2][0]

    relations = introspection.get_relations(cursor, "mssql_item")
    assert "SCHEMA_NAME(pt.schema_id) = SCHEMA_NAME()" in cursor.executed[3][0]
    assert "ORDER BY fk.name, fkc.constraint_column_id" in cursor.executed[3][0]
    assert relations["parent_id"] == ("id", "mssql_parent", introspection.on_delete_types["CASCADE"])
    assert relations["owner_id"] == ("id", "auth_user", introspection.on_delete_types["SET NULL"])
    assert relations["group_id"] == ("id", "auth_group", introspection.on_delete_types["NO ACTION"])

    constraints = introspection.get_constraints(cursor, "mssql_item")
    assert "kcu.TABLE_SCHEMA = tc.TABLE_SCHEMA" in cursor.executed[4][0]
    assert "tc.TABLE_SCHEMA = SCHEMA_NAME()" in cursor.executed[4][0]
    assert "SCHEMA_NAME(pt.schema_id) = SCHEMA_NAME()" in cursor.executed[5][0]
    assert "ORDER BY fk.name, fkc.constraint_column_id" in cursor.executed[5][0]
    assert "SCHEMA_NAME(t.schema_id) = SCHEMA_NAME()" in cursor.executed[6][0]
    assert "i.is_hypothetical = 0" in cursor.executed[6][0]
    assert constraints["PK_mssql_item"]["primary_key"] is True
    assert constraints["PK_mssql_item"]["orders"] == []
    assert constraints["UQ_mssql_item_name"]["unique"] is True
    assert constraints["FK_mssql_item_parent"]["foreign_key"] == ("mssql_parent", "id")
    assert constraints["CK_mssql_item_count"]["check"] is True
    assert constraints["IX_mssql_item_name"]["orders"] == ["DESC"]
    assert constraints["IX_mssql_item_name_count"]["columns"] == ["name", "count"]
    assert constraints["IX_mssql_item_name_count"]["orders"] == ["ASC", "DESC"]
    assert constraints["IX_mssql_item_name_count"]["type"] == "idx"

    comp_cursor = StubCursor(
        result_sets=[
            [("FK_comp", "FOREIGN KEY", "parent_a"), ("FK_comp", "FOREIGN KEY", "parent_b")],
            [("FK_comp", "parent_tbl", "id_a"), ("FK_comp", "parent_tbl", "id_b")],
            [],
        ]
    )
    assert introspection.get_constraints(comp_cursor, "child_tbl")["FK_comp"]["foreign_key"] == ("parent_tbl", "id_a")


@pytest.mark.parametrize(
    ("data_type", "is_identity", "expected_field_type"),
    [
        ("int", True, "AutoField"),
        ("bigint", True, "BigAutoField"),
        ("smallint", True, "SmallAutoField"),
        ("int", False, "IntegerField"),
        ("bigint", False, "BigIntegerField"),
        ("smallint", False, "SmallIntegerField"),
        ("uniqueidentifier", False, "UUIDField"),
    ],
)
def test_mssql_introspection_get_field_type_identity(
    data_type: str,
    is_identity: bool,
    expected_field_type: str,
) -> None:
    """Verify get_field_type maps SQL Server identity columns to AutoField variants."""
    introspection: Any = _make_mssql_wrapper().introspection
    assert introspection.get_field_type(data_type, SimpleNamespace(is_identity=is_identity)) == expected_field_type


def test_mssql_compiler_pagination_and_output_inserted() -> None:
    """Verify T-SQL ORDER BY (SELECT NULL), window/subquery slices, OUTPUT INSERTED, and SET IDENTITY_INSERT."""
    wrapper: Any = _make_mssql_wrapper()
    assert wrapper.ops.compiler_module == "vertebra.extensions.django.db.backends.mssql.compiler"
    assert wrapper.ops.compiler("SQLCompiler") is MSSQLCompiler
    assert wrapper.ops.compiler("SQLInsertCompiler") is MSSQLInsertCompiler
    assert wrapper.ops.compiler("SQLUpdateCompiler") is MSSQLUpdateCompiler
    assert wrapper.ops.compiler("SQLDeleteCompiler") is MSSQLDeleteCompiler
    assert wrapper.ops.compiler("SQLAggregateCompiler") is MSSQLAggregateCompiler

    unordered_query = Query(_MSSQLSampleItem)
    unordered_query.set_limits(0, 5)
    assert (
        unordered_query.get_compiler(connection=wrapper)
        .as_sql()[0]
        .endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    )

    ordered_query = Query(_MSSQLSampleItem)
    ordered_query.add_ordering("name")
    ordered_query.set_limits(10, 20)
    ordered_sql, _ = ordered_query.get_compiler(connection=wrapper).as_sql()
    assert "ORDER BY (SELECT NULL)" not in ordered_sql
    assert "ORDER BY [mssql_item].[name] ASC OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY" in ordered_sql

    literal_order_query = Query(_MSSQLSampleItem)
    literal_order_query.add_q(models.Q(name="ORDER BY fake"))
    literal_order_query.set_limits(0, 5)
    literal_sql, literal_params = literal_order_query.get_compiler(connection=wrapper).as_sql()
    assert literal_sql.endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    assert literal_params == ("ORDER BY fake",)

    qualify_ordered = Query(_MSSQLSampleItem)
    qualify_ordered.add_annotation(Window(expression=RowNumber(), order_by=F("id").asc()), "rn")
    qualify_ordered.add_q(Q(rn=1))
    qualify_ordered.add_ordering("name")
    qualify_ordered.set_limits(0, 5)
    qualify_sql, qualify_params = qualify_ordered.get_compiler(connection=wrapper).as_sql()
    assert "ORDER BY (SELECT NULL)" not in qualify_sql
    assert qualify_sql.endswith("ORDER BY [col2] ASC OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    assert qualify_params == (1,)

    qualify_unordered = Query(_MSSQLSampleItem)
    qualify_unordered.add_annotation(Window(expression=RowNumber(), order_by=F("id").asc()), "rn")
    qualify_unordered.add_q(Q(rn=1))
    qualify_unordered.set_limits(0, 5)
    assert (
        qualify_unordered.get_compiler(connection=wrapper)
        .as_sql()[0]
        .endswith("ORDER BY (SELECT NULL) OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY")
    )

    subquery_extra = Query(_MSSQLSampleItem)
    subquery_extra.set_values(["id"])
    subquery_extra.distinct = True
    subquery_extra.add_ordering("name")
    subquery_extra.subquery = True
    subquery_extra.set_limits(0, 5)
    subquery_sql, _ = subquery_extra.get_compiler(connection=wrapper).as_sql()
    assert subquery_sql.endswith("OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY) subquery")
    assert ") subquery OFFSET" not in subquery_sql

    zero_slice_query = Query(_MSSQLSampleItem)
    zero_slice_query.low_mark = 5
    zero_slice_query.high_mark = 5
    zero_sql, _ = zero_slice_query.get_compiler(connection=wrapper).as_sql()
    assert zero_sql.startswith("SELECT TOP (0) ")
    assert "FETCH NEXT 0" not in zero_sql

    insert_query = InsertQuery(_MSSQLSampleItem)
    insert_query.insert_values([_mssql_field("name"), _mssql_field("count")], [_MSSQLSampleItem(name="alpha", count=3)])
    compiler: Any = insert_query.get_compiler(connection=wrapper)
    compiler.returning_fields = [_MSSQLSampleItem._meta.pk]
    assert compiler.as_sql() == [
        ("INSERT INTO [mssql_item] ([name], [count]) OUTPUT INSERTED.[id] VALUES (%s, %s)", ("alpha", 3))
    ]

    empty_query = InsertQuery(_MSSQLSampleItem)
    empty_query.insert_values([], [_MSSQLSampleItem()])
    empty_compiler: Any = empty_query.get_compiler(connection=wrapper)
    empty_compiler.returning_fields = [_MSSQLSampleItem._meta.pk]
    assert empty_compiler.as_sql() == [("INSERT INTO [mssql_item] OUTPUT INSERTED.[id] DEFAULT VALUES", ())]

    explicit_query = InsertQuery(_MSSQLSampleItem)
    explicit_query.insert_values(
        [cast("Any", _MSSQLSampleItem._meta.pk), _mssql_field("name"), _mssql_field("count")],
        [_MSSQLSampleItem(id=99, name="explicit", count=1)],
    )
    expected_batch = (
        "SET IDENTITY_INSERT [mssql_item] ON; "
        "BEGIN TRY "
        "INSERT INTO [mssql_item] ([id], [name], [count]) OUTPUT INSERTED.[id] VALUES (%s, %s, %s); "
        "SET IDENTITY_INSERT [mssql_item] OFF; "
        "END TRY "
        "BEGIN CATCH SET IDENTITY_INSERT [mssql_item] OFF; THROW; END CATCH;"
    )
    ok_cursor = StubCursor(result_sets=[[(99,)]])
    wrapper.cursor = lambda: ok_cursor
    explicit_compiler: Any = explicit_query.get_compiler(connection=wrapper)
    assert explicit_compiler.execute_sql(returning_fields=[_MSSQLSampleItem._meta.pk]) == [(99,)]
    assert ok_cursor.executed == [(expected_batch, (99, "explicit", 1))]

    fail_cursor = StubCursor(fail_on_substring="INSERT INTO")
    wrapper.cursor = lambda: fail_cursor
    with pytest.raises(RuntimeError, match="Injected execution failure"):
        explicit_compiler.execute_sql(returning_fields=[_MSSQLSampleItem._meta.pk])
    assert fail_cursor.executed[0][0] == expected_batch

    class _MultiSetCursor(StubCursor):
        def __init__(self) -> None:
            super().__init__()
            self._sets: list[tuple[Any, list[tuple[Any, ...]]]] = [
                (None, []),
                ((("id", "int", None, None, None, None, False),), [(99,)]),
            ]

        def execute(self, statement: str, parameters: Any = None) -> None:
            self.executed.append((statement, parameters))
            self.description, self._rows = self._sets.pop(0)

        def nextset(self) -> bool:
            if not self._sets:
                self.description = None
                self._rows = []
                return False
            self.description, self._rows = self._sets.pop(0)
            return True

    multi_cursor = _MultiSetCursor()
    wrapper.cursor = lambda: multi_cursor
    assert explicit_compiler.execute_sql(returning_fields=[_MSSQLSampleItem._meta.pk]) == [(99,)]

    bulk_query = InsertQuery(_MSSQLSampleItem)
    bulk_query.insert_values(
        [_mssql_field("name"), _mssql_field("count")],
        [_MSSQLSampleItem(name="first", count=1), _MSSQLSampleItem(name="second", count=2)],
    )
    bulk_compiler: Any = bulk_query.get_compiler(connection=wrapper)
    bulk_compiler.returning_fields = [_MSSQLSampleItem._meta.pk]
    assert bulk_compiler.as_sql() == [
        ("INSERT INTO [mssql_item] ([name], [count]) OUTPUT INSERTED.[id] VALUES (%s, %s)", ("first", 1)),
        ("INSERT INTO [mssql_item] ([name], [count]) OUTPUT INSERTED.[id] VALUES (%s, %s)", ("second", 2)),
    ]
    bulk_empty_query = InsertQuery(_MSSQLSampleItem)
    bulk_empty_query.insert_values([], [_MSSQLSampleItem(), _MSSQLSampleItem()])
    bulk_empty_compiler: Any = bulk_empty_query.get_compiler(connection=wrapper)
    bulk_empty_compiler.returning_fields = [_MSSQLSampleItem._meta.pk]
    assert bulk_empty_compiler.as_sql() == [
        ("INSERT INTO [mssql_item] OUTPUT INSERTED.[id] DEFAULT VALUES", ()),
        ("INSERT INTO [mssql_item] OUTPUT INSERTED.[id] DEFAULT VALUES", ()),
    ]
    bulk_cursor = StubCursor(result_sets=[[(101,)], [(102,)]])
    wrapper.cursor = lambda: bulk_cursor
    assert bulk_compiler.execute_sql(returning_fields=[_MSSQLSampleItem._meta.pk]) == [(101,), (102,)]


@pytest.mark.parametrize(
    ("settings_dict", "expected_dialect"),
    [
        pytest.param({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"}, "googlesql", id="spanner-default-googlesql"),
        pytest.param(
            {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "POSTGRESQL"},
            "spangres",
            id="spangres-dialect-setting",
        ),
        pytest.param(
            {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "OPTIONS": {"dialect": "spangres"}},
            "spangres",
            id="spangres-options-dialect",
        ),
        pytest.param({"OPTIONS": {"dsn": "spangres://p1/i1/d1"}}, "spangres", id="spangres-dsn"),
        pytest.param({"OPTIONS": {"dsn": "spanner://p1/i1/d1?dialect=pg"}}, "spangres", id="spangres-dsn-query-pg"),
        pytest.param(
            {"OPTIONS": {"dsn": "spanner://p1/i1/d1", "dialect": "spangres"}},
            "spangres",
            id="spangres-dsn-options-override",
        ),
        pytest.param(
            {"NAME": "projects/p1/instances/i1/databases/d1", "DIALECT": "spangres"},
            "spangres",
            id="spangres-resource-name-override",
        ),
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
    wrapper = SpannerDatabaseWrapper(settings_dict)
    assert wrapper.dialect == expected_dialect
    assert wrapper.get_database_version() == (1, 0)
    cfg = wrapper.get_connection_params()["config"]
    assert (cfg.project_id, cfg.instance_id, cfg.database_id, cfg.dialect) == ("p1", "i1", "d1", expected_dialect)
    args, env = SpannerClient.settings_to_cmd_args_env(
        {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"}, ["--sql=SELECT 1"]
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


def test_spanner_dual_dialect_cursor_wrappers_create_cursor() -> None:
    """create_cursor returns SpannerCursorWrapper for GoogleSQL and SpangresCursorWrapper for Spangres."""
    gsql_db = SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"})
    gsql_db.connection = cast("Any", StubConnection(StubCursor()))
    assert isinstance(gsql_db.create_cursor(), SpannerCursorWrapper)
    pg_db = SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": "spangres"})
    pg_db.connection = cast("Any", StubConnection(StubCursor()))
    assert isinstance(pg_db.create_cursor(), SpangresCursorWrapper)
    pg_cur = StubCursor()
    pg_wrap = SpangresCursorWrapper(pg_cur)
    pg_wrap.execute("SELECT 1")
    pg_wrap.execute("SELECT $1", {"p1": 42})
    assert pg_cur.executed == [("SELECT 1", None), ("SELECT $1", {"p1": 42})]


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_operations_and_features_both_dialects(dialect: Literal["googlesql", "spangres"]) -> None:
    """SpannerOperations and SpannerFeatures produce dialect-accurate SQL and flags."""
    wrapper = SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    ops = cast("SpannerOperations", wrapper.ops)
    features = cast("SpannerFeatures", wrapper.features)
    assert features.supports_transactions is True
    assert features.uses_savepoints is False
    assert features.can_rollback_ddl is False
    assert features.supports_foreign_keys is True
    assert features.can_return_columns_from_insert is True
    assert features.can_return_rows_from_bulk_insert is True
    assert features.has_native_json_field is True
    assert features.requires_literal_defaults is True
    assert features.supports_ignore_conflicts is False
    assert features.implied_column_null is (dialect != "spangres")
    assert ops.lookup_cast("iexact") == "UPPER(%s)"
    assert ops.lookup_cast("icontains") == "UPPER(%s)"
    assert ops.lookup_cast("istartswith") == "UPPER(%s)"
    assert ops.lookup_cast("iendswith") == "UPPER(%s)"
    assert ops.lookup_cast("exact") == "%s"
    assert ops.lookup_cast("contains") == "%s"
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
    host: str | None, port: int | str, expected_endpoint: str
) -> None:
    """Verify localhost and IP hosts with ports resolve to emulator endpoints while empty host uses default."""
    cfg = SpannerDatabaseWrapper(
        {"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "HOST": host, "PORT": port, "OPTIONS": {"share_pool": False}}
    ).get_connection_params()["config"]
    assert cfg.endpoint == expected_endpoint


@pytest.mark.parametrize(
    "settings_base",
    [
        pytest.param({"OPTIONS": {"dsn": "spanner://p1/i1/d1"}}, id="spanner-dsn"),
        pytest.param({"NAME": "projects/p1/instances/i1/databases/d1"}, id="spanner-resource-name"),
        pytest.param({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1"}, id="spanner-structured"),
    ],
)
def test_spanner_get_connection_params_forwards_all_options(settings_base: dict[str, Any]) -> None:
    """Verify all SpannerConfig options and explicit broker overrides forward across every config branch."""
    custom_broker = LeaseBroker(pool_size=2)
    base_options = dict(settings_base.get("OPTIONS") or {})
    cfg = SpannerDatabaseWrapper(
        {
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
    ).get_connection_params()["config"]
    assert (cfg.project_id, cfg.instance_id, cfg.database_id) == ("p1", "i1", "d1")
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
    assert (
        SpannerDatabaseWrapper({**settings_base, "OPTIONS": {**base_options, "broker": None, "share_pool": True}})
        .get_connection_params()["config"]
        .broker
        is None
    )


@pytest.mark.parametrize(
    "settings_dict",
    [
        pytest.param({"INSTANCE": "i1", "NAME": "d1"}, id="spanner-missing-project"),
        pytest.param({"PROJECT": "p1", "NAME": "d1"}, id="spanner-missing-instance"),
        pytest.param({"PROJECT": "p1", "INSTANCE": "i1"}, id="spanner-missing-database"),
    ],
)
def test_spanner_get_connection_params_requires_identifiers(settings_dict: dict[str, Any]) -> None:
    """Missing project_id, instance_id, or database_id must raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        SpannerDatabaseWrapper(settings_dict).get_connection_params()


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_schema_editor_and_introspection_both_dialects(dialect: Literal["googlesql", "spangres"]) -> None:
    """SpannerSchemaEditor and SpannerIntrospection emit and parse GoogleSQL and Spangres DDL/metadata."""
    wrapper = SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    editor = SpannerSchemaEditor(wrapper, collect_sql=True, atomic=False)
    editor_any = cast("Any", editor)
    sql, params = editor.table_sql(_SpannerLedgerEntryModel)
    assert params == []
    default_field = models.CharField(max_length=16, default="open")
    default_field.set_attributes_from_name("status")
    col_sql, col_params = editor.column_sql(_SpannerLedgerEntryModel, default_field, include_default=True)
    assert col_params == []
    old_account = _SpannerLedgerEntryModel._meta.get_field("account")
    nullable_account = models.CharField(max_length=64, null=True)
    nullable_account.set_attributes_from_name("account")
    nullable_account.model = _SpannerLedgerEntryModel
    not_null_account = models.CharField(max_length=64, null=False)
    not_null_account.set_attributes_from_name("account")
    not_null_account.model = _SpannerLedgerEntryModel

    if dialect == "googlesql":
        assert sql == (
            "CREATE TABLE `ledger_entries` (`id` INT64 NOT NULL GENERATED BY DEFAULT AS IDENTITY "
            "(BIT_REVERSED_POSITIVE), `account` STRING(64) NOT NULL, `memo` STRING(MAX), "
            "`amount` NUMERIC NOT NULL) PRIMARY KEY (`id`)"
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
        assert editor_any._alter_column_null_sql(_SpannerLedgerEntryModel, old_account, nullable_account) == (
            "ALTER COLUMN `account` STRING(64)",
            [],
        )
        assert editor_any._alter_column_null_sql(_SpannerLedgerEntryModel, nullable_account, not_null_account) == (
            "ALTER COLUMN `account` STRING(64) NOT NULL",
            [],
        )
        assert (
            str(editor_any._create_unique_sql(_SpannerLedgerEntryModel, [old_account], name="uq_ledger_account"))
            == "CREATE UNIQUE INDEX `uq_ledger_account` ON `ledger_entries` (`account`)"
        )
        assert (
            str(editor_any._delete_unique_sql(_SpannerLedgerEntryModel, "uq_ledger_account"))
            == "DROP INDEX `uq_ledger_account`"
        )
        desc_rows: list[tuple[Any, ...]] = [
            ("id", "INT64", "NO", None),
            ("sku", "STRING(128)", "NO", None),
            ("notes", "STRING(MAX)", "YES", None),
            ("payload", "BYTES(MAX)", "YES", None),
            ("meta", "JSON", "YES", None),
        ]
        seq_rows: list[tuple[Any, ...]] = [("id", None, "BIT_REVERSED_POSITIVE")]
    else:
        assert sql == (
            'CREATE TABLE "ledger_entries" ("id" bigint NOT NULL PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, '
            '"account" varchar(64) NOT NULL, "memo" text NULL, "amount" numeric NOT NULL)'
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
        assert editor_any._alter_column_null_sql(_SpannerLedgerEntryModel, old_account, nullable_account) == (
            'ALTER COLUMN "account" DROP NOT NULL',
            [],
        )
        assert editor_any._alter_column_null_sql(_SpannerLedgerEntryModel, nullable_account, not_null_account) == (
            'ALTER COLUMN "account" SET NOT NULL',
            [],
        )
        assert (
            str(editor_any._create_unique_sql(_SpannerLedgerEntryModel, [old_account], name="uq_ledger_account"))
            == 'CREATE UNIQUE INDEX "uq_ledger_account" ON "ledger_entries" ("account")'
        )
        assert (
            str(editor_any._delete_unique_sql(_SpannerLedgerEntryModel, "uq_ledger_account"))
            == 'DROP INDEX "uq_ledger_account"'
        )
        desc_rows = [
            ("id", "bigint", "NO", None, None, None, None),
            ("sku", "character varying", "NO", None, 128, None, None),
            ("notes", "text", "YES", None, None, None, None),
            ("payload", "bytea", "YES", None, None, None, None),
            ("meta", "jsonb", "YES", None, None, None, None),
        ]
        seq_rows = [("id", "nextval('ledger_id_seq')", None)]

    assert editor.quote_value(None) == "NULL"
    assert editor.quote_value(True) == "TRUE"
    assert editor.quote_value(False) == "FALSE"
    assert editor.quote_value(Decimal("12.34")) == "12.34"
    assert editor.prepare_default(42) == "42"

    introspection = cast("SpannerIntrospection", wrapper.introspection)
    cursor = StubCursor(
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
    assert [(t.name, t.type) for t in introspection.get_table_list(cursor)] == [
        ("ledger_entries", "t"),
        ("ledger_summary", "v"),
    ]
    expected_schema = "public" if dialect == "spangres" else ""
    assert cursor.executed[0][1] == [expected_schema]
    fields: list[Any] = introspection.get_table_description(cursor, "ledger_entries")
    assert [f.name for f in fields] == ["id", "sku", "notes", "payload", "meta"]
    assert fields[1].internal_size == 128
    assert fields[2].internal_size is None
    assert introspection.get_field_type(fields[0].type_code, fields[0]) == "BigIntegerField"
    assert introspection.get_field_type(fields[1].type_code, fields[1]) == "CharField"
    assert introspection.get_field_type(fields[3].type_code, fields[3]) == "BinaryField"
    assert introspection.get_field_type(fields[4].type_code, fields[4]) == "JSONField"
    if dialect == "googlesql":
        assert (fields[1].type_code, fields[2].type_code, fields[3].type_code) == ("STRING", "STRING", "BYTES")
        assert introspection.get_field_type("STRING(64)", fields[1]) == "CharField"
        assert introspection.get_field_type("BYTES(MAX)", fields[3]) == "BinaryField"
    assert introspection.get_sequences(cursor, "ledger_entries") == [{"table": "ledger_entries", "column": "id"}]
    if dialect == "googlesql":
        assert "column_default" in cursor.executed[-1][0]
        assert "GET_NEXT_SEQUENCE_VALUE" in cursor.executed[-1][0]
    assert introspection.get_relations(cursor, "ledger_entries") == {
        "account_id": ("id", "accounts", introspection.on_delete_types["CASCADE"]),
        "owner_id": ("id", "users", introspection.on_delete_types["NO ACTION"]),
    }
    constraints = introspection.get_constraints(cursor, "ledger_entries")
    assert constraints["PK_ledger_entries"]["primary_key"] is True
    assert constraints["FK_ledger_account"]["foreign_key"] == ("accounts", "id")
    assert constraints["CK_ledger_positive"]["check"] is True
    assert constraints["idx_ledger_sku"]["unique"] is True
    assert constraints["idx_ledger_created"]["orders"] == ["DESC"]
    assert constraints["idx_ledger_composite"]["columns"] == ["account", "created_at"]
    assert constraints["idx_ledger_composite"]["orders"] == ["ASC", "DESC"]
    index_sql, index_params = cursor.executed[-1]
    assert "idx.table_schema = %s" in index_sql
    assert index_params == [expected_schema, "ledger_entries"]
    assert "idx.index_type != 'PRIMARY_KEY'" in index_sql
    assert ("COALESCE(idx.spanner_is_managed, FALSE) = FALSE" in index_sql) is (dialect == "googlesql")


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

    wrapper = SpannerDatabaseWrapper({"PROJECT": "p1", "INSTANCE": "i1", "NAME": "d1", "DIALECT": dialect})
    with SpannerSchemaEditor(wrapper, collect_sql=True, atomic=False) as editor:
        editor.create_model(_UniqueAccountModel)
    collected = "\n".join(str(stmt) for stmt in editor.collected_sql)
    assert "CREATE TABLE" in collected
    assert " UNIQUE," not in collected
    assert " UNIQUE)" not in collected
    assert "CREATE UNIQUE INDEX" in collected


def test_bigquery_wrapper_config_mapping_and_broker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify BigQueryConfig mapping from DATABASES settings, DSN overrides, and broker sharing."""
    wrapper = _make_bigquery_wrapper(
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
    assert wrapper.get_database_version() == (2, 0)
    params = wrapper.get_connection_params()
    cfg = params["config"]
    assert isinstance(cfg, BigQueryConfig)
    assert (cfg.project_id, cfg.dataset_id, cfg.location, cfg.quota_project_id) == (
        "analytics-proj",
        "warehouse_ds",
        "EU",
        "billing-proj",
    )
    assert (cfg.maximum_bytes_billed, cfg.job_timeout_ms, cfg.priority) == (5_000_000, 15_000, "BATCH")
    assert cfg.broker is wrapper.broker

    isolated_cfg = BigQueryDatabaseWrapper(
        {
            "NAME": "",
            "OPTIONS": {
                "dsn": "bigquery://dsn-proj/dsn_ds?location=US&rest_endpoint=http://127.0.0.1:19060",
                "access_token": "test-token-placeholder",
                "share_pool": False,
            },
        }
    ).get_connection_params()["config"]
    assert (isolated_cfg.project_id, isolated_cfg.dataset_id, isolated_cfg.location) == ("dsn-proj", "dsn_ds", "US")
    assert isolated_cfg.rest_endpoint == "http://127.0.0.1:19060"
    assert isolated_cfg.broker is None

    created_configs: list[BigQueryConfig] = []

    class _FakeSyncDBAPIConnection:
        def __init__(self, config: BigQueryConfig) -> None:
            created_configs.append(config)
            self.autocommit = False
            self.closed = False

        def cursor(self) -> StubCursor:
            return StubCursor(drain=False)

    monkeypatch.setattr("vertebra.extensions.django.db.backends.SyncDBAPIConnection", _FakeSyncDBAPIConnection)
    assert wrapper.get_new_connection(params).autocommit is True
    assert created_configs == [cfg]
    with pytest.raises(wrapper.Database.InterfaceError):
        wrapper.create_cursor()

    raw_cursor = StubCursor(drain=False)
    wrapper.connection = cast("Any", StubConnection(raw_cursor))
    assert isinstance(wrapper.create_cursor(), BigQueryCursorWrapper)
    assert isinstance(wrapper.creation, BigQueryCreation)
    test_db_name = wrapper.creation._create_test_db(verbosity=0, autoclobber=True)
    assert test_db_name == "test_warehouse_ds"
    wrapper.creation._destroy_test_db(test_db_name, verbosity=0)
    assert raw_cursor.executed[0][0] == "CREATE SCHEMA IF NOT EXISTS `test_warehouse_ds`"
    assert raw_cursor.executed[1][0] == "DROP SCHEMA IF EXISTS `test_warehouse_ds` CASCADE"
    assert isinstance(wrapper.Database, SyncDBAPIModule)

    custom_broker = LeaseBroker(pool_size=4)
    assert (
        _make_bigquery_wrapper(OPTIONS={"broker": custom_broker, "share_pool": False})
        .get_connection_params()["config"]
        .broker
        is custom_broker
    )
    assert (
        _make_bigquery_wrapper(OPTIONS={"broker": None, "share_pool": True}).get_connection_params()["config"].broker
        is None
    )
    with pytest.raises(ImproperConfigurationError, match="priority"):
        _make_bigquery_wrapper(OPTIONS={"priority": "URGENT"}).get_connection_params()
    with pytest.raises(ImproperConfigurationError, match="arrow_compression"):
        _make_bigquery_wrapper(OPTIONS={"arrow_compression": "GZIP"}).get_connection_params()

    fake_token_cache = SimpleNamespace(principal="sa@proj.iam.gserviceaccount.com", target_service_account=None)
    ca_bytes = b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n"
    full_cfg = _make_bigquery_wrapper(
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
    ).get_connection_params()["config"]
    assert (full_cfg.rest_endpoint, full_cfg.storage_endpoint, full_cfg.ca_pem) == (
        "https://bq-rest.example.com",
        "https://bq-storage.example.com:443",
        ca_bytes,
    )
    assert (full_cfg.tls_profile, full_cfg.use_gcloud_cli, full_cfg.pool_size, full_cfg.labels) == (
        "strict",
        True,
        9,
        {"env": "ci"},
    )
    assert (full_cfg.arrow_compression, full_cfg.max_read_streams, full_cfg.token_cache) == (
        "ZSTD",
        8,
        fake_token_cache,
    )
    assert (full_cfg.use_shm_cache, full_cfg.statement_cache_capacity) == (False, 128)
    assert full_cfg.scopes == (
        "https://www.googleapis.com/auth/bigquery",
        "https://www.googleapis.com/auth/cloud-platform",
    )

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
    creation = _make_bigquery_wrapper(**settings_overrides).creation
    assert isinstance(creation, BigQueryCreation)
    assert creation._get_test_db_name() == expected_name


def test_bigquery_features_and_operations() -> None:
    """Verify BigQueryFeatures capability flags and BigQueryOperations SQL helpers."""
    wrapper = _make_bigquery_wrapper()
    features, ops = wrapper.features, wrapper.ops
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
    assert features.supports_atomic_references_rename is False
    assert ops.quote_name("orders") == "`orders`"
    assert ops.quote_name("`orders`") == "`orders`"
    assert ops.quote_name("warehouse_ds.orders") == "`warehouse_ds`.`orders`"
    assert ops.quote_name("bad`col") == "`bad\\`col`"
    assert ops.quote_name("foo\\`bar") == "`foo\\\\\\`bar`"
    assert ops.quote_name("foo\\") == "`foo\\\\`"
    assert ops.quote_name("`") == "`\\``"
    assert ops.limit_offset_sql(0, 10) == "LIMIT 10"
    assert ops.limit_offset_sql(5, 25) == "LIMIT 20 OFFSET 5"
    assert ops.limit_offset_sql(5, None) == "LIMIT 9223372036854775807 OFFSET 5"
    assert ops.limit_offset_sql(0, None) == ""
    assert ops.last_insert_id(StubCursor(drain=False), "orders", "id") is None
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


def test_bigquery_schema_editor_ddl_composite_pk_and_quote_value() -> None:
    """Verify BigQuerySchemaEditor emits GoogleSQL DDL, composite PKs, skips unsupported ops, and escapes strings."""
    wrapper = _make_bigquery_wrapper()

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

    class _CompositeModel(models.Model):
        pk = models.CompositePrimaryKey("tenant_id", "item_id")
        tenant_id = models.IntegerField()
        item_id = models.IntegerField()
        label = models.CharField(max_length=32)

        class Meta:
            app_label = "bq_schema_test"
            db_table = "bq_composite_items"

    constraint_cursor = StubCursor(
        rows=[
            ("bq_metric_events_org_fk", "FOREIGN KEY", "org_id", "bq_orgs", "id"),
            ("bq_metric_events_code_uniq", "UNIQUE", "code", None, None),
        ],
        drain=False,
    )
    wrapper.connection = cast("Any", StubConnection(constraint_cursor))
    with wrapper.schema_editor(collect_sql=True) as editor:
        assert isinstance(editor, BigQuerySchemaEditor)
        editor.create_model(_MetricEvent)
        extra_field = models.TextField(null=True)
        extra_field.set_attributes_from_name("notes")
        editor.add_field(_MetricEvent, extra_field)
        old_score = cast("models.Field[Any, Any]", _MetricEvent._meta.get_field("score"))
        new_score_float = models.FloatField()
        new_score_float.set_attributes_from_name("score")
        new_score_float.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_score, new_score_float)
        old_title = cast("models.Field[Any, Any]", _MetricEvent._meta.get_field("title"))
        nullable_title = models.CharField(max_length=128, null=True)
        nullable_title.set_attributes_from_name("title")
        nullable_title.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_title, nullable_title)
        not_null_title = models.CharField(max_length=128, null=False)
        not_null_title.set_attributes_from_name("title")
        not_null_title.model = _MetricEvent
        with pytest.raises(NotSupportedError, match="NOT NULL"):
            editor.alter_field(_MetricEvent, nullable_title, not_null_title)
        old_code = cast("models.Field[Any, Any]", _MetricEvent._meta.get_field("code"))
        non_unique_code = models.CharField(max_length=32, unique=False)
        non_unique_code.set_attributes_from_name("code")
        non_unique_code.model = _MetricEvent
        editor.alter_field(_MetricEvent, old_code, non_unique_code)
        editor.remove_field(_MetricEvent, cast("models.Field[Any, Any]", _MetricEvent._meta.get_field("org")))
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
        assert editor.quote_value("line1\nline2\r\t'end\\") == "'line1\\nline2\\r\\t\\'end\\\\'"
        comp_sql, comp_params = editor.table_sql(_CompositeModel)
        assert comp_params == []
        assert (
            comp_sql
            == "CREATE TABLE `bq_composite_items` (`tenant_id` INT64 NOT NULL, `item_id` INT64 NOT NULL, `label` STRING NOT NULL, PRIMARY KEY (`tenant_id`, `item_id`) NOT ENFORCED)"
        )
        duck_meta = SimpleNamespace(
            db_table="bq_duck_items",
            db_tablespace=None,
            unique_together=(),
            local_fields=(_CompositeModel._meta.get_field("tenant_id"), _CompositeModel._meta.get_field("item_id")),
            constraints=(),
            pk=SimpleNamespace(columns=("tenant_id", "item_id")),
        )
        assert editor.table_sql(SimpleNamespace(_meta=duck_meta)) == (
            "CREATE TABLE `bq_duck_items` (`tenant_id` INT64 NOT NULL, `item_id` INT64 NOT NULL, PRIMARY KEY (`tenant_id`, `item_id`) NOT ENFORCED)",
            [],
        )
        collected = list(editor.collected_sql)

    joined = "\n".join(collected)
    assert (
        collected[0]
        == "CREATE TABLE `bq_metric_events` (`id` INT64 NOT NULL, `org_id` INT64 NOT NULL, `title` STRING NOT NULL, `code` STRING NOT NULL, `score` INT64 NOT NULL, PRIMARY KEY (`id`) NOT ENFORCED);"
    )
    assert "UNIQUE" not in collected[0]
    assert "FOREIGN KEY" not in joined
    assert "CREATE INDEX" not in joined
    assert "ALTER TABLE `bq_metric_events` ADD COLUMN `notes` STRING;" in collected
    assert "ALTER TABLE `bq_metric_events` ALTER COLUMN `score` SET DATA TYPE FLOAT64;" in collected
    assert "ALTER TABLE `bq_metric_events` ALTER COLUMN `title` DROP NOT NULL;" in collected
    assert "ALTER TABLE `bq_metric_events` DROP COLUMN `org_id`;" in collected
    assert "ALTER TABLE `bq_metric_events` DROP COLUMN `notes`;" in collected
    assert "DROP TABLE IF EXISTS `bq_metric_events`;" in collected
    assert "CASCADE" not in joined


def test_bigquery_introspection_information_schema_queries() -> None:
    """Verify dataset-scoped INFORMATION_SCHEMA introspection queries, type mapping, and validation."""
    introspection = _make_bigquery_wrapper().introspection
    assert isinstance(introspection, BigQueryIntrospection)
    tables_cursor = StubCursor(
        rows=[("events", "BASE TABLE"), ("events_daily", "VIEW"), ("events_mv", "MATERIALIZED VIEW")], drain=False
    )
    assert [(t.name, t.type) for t in introspection.get_table_list(tables_cursor)] == [
        ("events", "t"),
        ("events_daily", "v"),
        ("events_mv", "v"),
    ]
    assert "`analytics-proj`.`warehouse_ds`.INFORMATION_SCHEMA.TABLES" in tables_cursor.executed[0][0]

    cols_cursor = StubCursor(
        rows=[
            ("id", "INT64", "NO", None),
            ("amount", "NUMERIC(10, 2)", "YES", "0"),
            ("payload", "JSON", "YES", None),
            ("tags", "ARRAY<STRING>", "YES", None),
            ("meta", "STRUCT<k STRING, v INT64>", "YES", None),
            ("location", "GEOGRAPHY", "YES", None),
        ],
        drain=False,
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

    rel_cursor = StubCursor(rows=[("org_id", "id", "orgs"), ("parent_id", "id", "events")], drain=False)
    assert introspection.get_relations(rel_cursor, "events") == {
        "org_id": ("id", "orgs", None),
        "parent_id": ("id", "events", None),
    }
    assert "REFERENTIAL_CONSTRAINTS" not in rel_cursor.executed[0][0]
    assert "INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in rel_cursor.executed[0][0]
    assert "INFORMATION_SCHEMA.KEY_COLUMN_USAGE" in rel_cursor.executed[0][0]
    assert "INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE" in rel_cursor.executed[0][0]

    con_cursor = StubCursor(
        rows=[("events_pk", "PRIMARY KEY", "id", None, None), ("events_org_fk", "FOREIGN KEY", "org_id", "orgs", "id")],
        drain=False,
    )
    constraints = introspection.get_constraints(con_cursor, "events")
    assert "REFERENTIAL_CONSTRAINTS" not in con_cursor.executed[0][0]
    assert constraints["events_pk"]["primary_key"] is True
    assert constraints["events_pk"]["unique"] is True
    assert constraints["events_pk"]["columns"] == ["id"]
    assert constraints["events_org_fk"]["foreign_key"] == ("orgs", "id")

    dsn_cursor = StubCursor(rows=[("events", "BASE TABLE")], drain=False)
    dsn_introspection = BigQueryDatabaseWrapper(
        {"NAME": "", "OPTIONS": {"dsn": "bigquery://dsn-proj/dsn_ds?location=US"}}
    ).introspection
    assert isinstance(dsn_introspection, BigQueryIntrospection)
    assert dsn_introspection.get_table_list(dsn_cursor)[0].name == "events"
    assert "`dsn-proj`.`dsn_ds`.INFORMATION_SCHEMA.TABLES" in dsn_cursor.executed[0][0]
    with pytest.raises(ValueError, match="Invalid"):
        cast("Any", _make_bigquery_wrapper(NAME="warehouse_ds; DROP TABLE x").introspection).get_table_list(
            StubCursor(drain=False)
        )
    with pytest.raises(ImproperConfigurationError, match="dataset_id"):
        cast("Any", _make_bigquery_wrapper(NAME="", OPTIONS={"location": "US"}).introspection).get_table_list(
            StubCursor(drain=False)
        )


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


def test_duckdb_wrapper_config_and_live_connection(tmp_path: "Path") -> None:
    """Verify DuckDBConfig construction, live :memory: connection, version query, and creation lifecycle."""
    assert DuckDBDatabaseWrapper is DuckDBBaseDatabaseWrapper
    wrapper = _make_duckdb_wrapper(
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
    cfg = wrapper.get_connection_params()["config"]
    assert isinstance(cfg, DuckDBConfig)
    assert (cfg.resolved_path(), cfg.threads, cfg.memory_limit_mb) == (":memory:", 2, 256)
    assert (cfg.parquet_metadata_cache, cfg.httpfs_connection_caching, cfg.enable_http_metadata_cache) == (
        True,
        True,
        True,
    )
    assert cfg.config == {"preserve_insertion_order": "true"}
    version = wrapper.get_database_version()
    assert len(version) >= 2 and all(part >= 0 for part in version)
    wrapper.ensure_connection()
    assert wrapper.is_usable() is True
    wrapper.close()
    assert wrapper.is_usable() is False

    dsn_cfg = _make_duckdb_wrapper(
        {
            "NAME": "ignored.duckdb",
            "OPTIONS": {
                "threads": 1,
                "dsn": f"duckdb:///{tmp_path / 'explicit.duckdb'}",
                "read_only": False,
                "init_statements": ["SELECT 1"],
            },
        }
    ).get_connection_params()["config"]
    assert dsn_cfg.resolved_path().endswith("explicit.duckdb")
    assert dsn_cfg.init_statements == ("SELECT 1",)
    assert DuckDBClient.settings_to_cmd_args_env({"NAME": str(tmp_path / "cli.duckdb")}, ["-readonly"]) == (
        ["duckdb", str(tmp_path / "cli.duckdb"), "-readonly"],
        None,
    )
    assert isinstance(wrapper.creation, DuckDBCreation)
    assert wrapper.creation._get_test_db_name() == ":memory:"
    assert wrapper.creation._create_test_db(verbosity=0, autoclobber=True) == ":memory:"
    wrapper.creation._destroy_test_db(":memory:", verbosity=0)
    assert (
        cast("DuckDBCreation", _make_duckdb_wrapper({"NAME": "/tmp/app.duckdb"}).creation)._get_test_db_name()
        == "/tmp/test_app.duckdb"
    )
    assert (
        cast("DuckDBCreation", _make_duckdb_wrapper({"NAME": "app.duckdb"}).creation)._get_test_db_name()
        == "test_app.duckdb"
    )

    file_db = tmp_path / "test_lifecycle.duckdb"
    file_wrapper = _make_duckdb_wrapper(
        {"NAME": str(file_db), "TEST": {"NAME": str(file_db)}, "OPTIONS": {"threads": 1}}
    )
    file_creation = cast("DuckDBCreation", file_wrapper.creation)
    created_name = file_creation._create_test_db(verbosity=0, autoclobber=True)
    assert created_name == str(file_db)
    file_db.write_bytes(b"")
    file_creation._destroy_test_db(created_name, verbosity=0)
    assert not file_db.exists()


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
    """Verify DuckDB LIMIT/OFFSET SQL compilation across boundary slice bounds."""
    assert _make_duckdb_wrapper().ops.limit_offset_sql(low_mark, high_mark) == expected_sql


def test_duckdb_live_cursor_operations_and_features() -> None:
    """Verify live DuckDB cursor execution, DuckDBOperations helpers, and DuckDBFeatures flags."""
    wrapper = _make_duckdb_wrapper()
    try:
        with wrapper.cursor() as cursor:
            assert isinstance(cursor.cursor, DuckDBCursorWrapper)
            cursor.execute("SELECT %s, %s, 'literal %s'", [42, "duck"])
            assert cursor.fetchone() == (42, "duck", "literal %s")
            cursor.execute("CREATE TABLE batch_items (id INTEGER, label VARCHAR)")
            cursor.executemany("INSERT INTO batch_items (id, label) VALUES (%s, %s)", [(1, "alpha"), (2, "beta")])
            cursor.execute("SELECT id, label FROM batch_items ORDER BY id")
            assert cursor.fetchall() == [(1, "alpha"), (2, "beta")]

        ops = cast("DuckDBOperations", wrapper.ops)
        features = cast("DuckDBFeatures", wrapper.features)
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
        fake_field = SimpleNamespace(model=SimpleNamespace(_meta=SimpleNamespace(db_table="orders")), column="id")
        assert ops.returning_columns([fake_field]) == ('RETURNING "orders"."id"', ())
        assert ops.date_extract_sql("year", '"created_at"', []) == ('EXTRACT(YEAR FROM "created_at")', ())
        assert ops.date_extract_sql("week_day", '"created_at"', []) == ('EXTRACT(DOW FROM "created_at") + 1', ())
        assert ops.date_extract_sql("iso_week_day", '"created_at"', []) == ('EXTRACT(ISODOW FROM "created_at")', ())
        assert ops.date_extract_sql("iso_year", '"created_at"', []) == ('EXTRACT(ISOYEAR FROM "created_at")', ())
        assert ops.datetime_extract_sql("month", '"ts"', [], None) == ('EXTRACT(MONTH FROM "ts")', ())
        assert ops.datetime_cast_date_sql('"ts"', [], None) == ('CAST("ts" AS DATE)', ())
        assert ops.datetime_cast_time_sql('"ts"', [], None) == ('CAST("ts" AS TIME)', ())
        assert ops.datetime_cast_date_sql('"ts"', [], "UTC+02:00") == (
            'CAST(("ts" + (INTERVAL 1 SECOND * %s)) AS DATE)',
            (7200,),
        )
        with isolated_django_settings(USE_TZ=False):
            assert ops._convert_field_to_tz('"ts"', [], "UTC+02:00") == ('"ts"', ())
        with isolated_django_settings(USE_TZ=True, TIME_ZONE="UTC"):
            assert ops._convert_field_to_tz("created_at", [], "America/New_York") == (
                "((created_at AT TIME ZONE %s) AT TIME ZONE %s)",
                ("UTC", "America/New_York"),
            )
        with (
            isolated_django_settings(USE_TZ=True, TIME_ZONE="UTC"),
            pytest.raises(ValueError, match="Unknown timezone"),
        ):
            ops._convert_field_to_tz("created_at", [], "Invalid/Zone_Name")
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
        assert ops.sql_flush(style, ["items", "orders"]) == ['DELETE FROM "items";', 'DELETE FROM "orders";']
        assert ops.sequence_reset_by_name_sql(style, [{"table": "items", "column": "id", "name": "items_id_seq"}]) == [
            'ALTER TABLE "items" ALTER COLUMN "id" DROP DEFAULT;',
            'CREATE OR REPLACE SEQUENCE "items_id_seq" START 1;',
            'ALTER TABLE "items" ALTER COLUMN "id" SET DEFAULT nextval(\'items_id_seq\');',
        ]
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
    finally:
        wrapper.close()


def test_duckdb_schema_editor_and_live_orm_roundtrip() -> None:
    """Verify sequence-backed AutoField DDL, live ORM SQL compilation, savepoints, alter_field, and migrations."""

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

    class DuckAlterModel(models.Model):
        id = models.AutoField(primary_key=True)
        code = models.CharField(max_length=40, unique=True)
        tag = models.CharField(max_length=40, db_index=True)

        class Meta:
            app_label = "vertebra_django_duckdb_alter"
            db_table = "duck_alter_model"

    wrapper = _make_duckdb_wrapper()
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
            long_seq = editor._sequence_name("a" * 60, "very_long_primary_key_column")
            max_len = wrapper.ops.max_name_length()
            assert max_len is not None and len(long_seq) <= max_len and long_seq.endswith("_seq")
            editor.create_model(DuckItem)
            editor.create_model(DuckAlterModel)

        ts = datetime.datetime(2026, 4, 15, 12, 30, 0, tzinfo=datetime.UTC)
        uid1 = uuid.UUID("11111111-2222-3333-4444-555555555555")
        uid2 = uuid.UUID("66666666-7777-8888-9999-aaaaaaaaaaaa")
        insert_query = InsertQuery(DuckItem)
        insert_query.insert_values(
            [
                cast("models.Field[Any, Any]", DuckItem._meta.get_field(name))
                for name in ("name", "count", "active", "created_at", "payload", "external_id")
            ],
            [
                DuckItem(name="widget", count=3, active=True, created_at=ts, payload={"k": "v"}, external_id=uid1),
                DuckItem(name="gadget", count=7, active=False, created_at=ts, payload={"k": "v2"}, external_id=uid2),
            ],
        )
        assert insert_query.get_compiler(connection=wrapper).execute_sql(returning_fields=[DuckItem._meta.pk]) == [
            (1,),
            (2,),
        ]

        select_query = Query(DuckItem)
        select_query.add_fields(["id", "name", "count", "active"])
        select_sql, select_params = select_query.get_compiler(connection=wrapper).as_sql()
        with wrapper.cursor() as cursor:
            cursor.execute(f"{select_sql} ORDER BY id", select_params)
            assert cursor.fetchall() == [(1, "widget", 3, True), (2, "gadget", 7, False)]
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
        old_tag = DuckAlterModel._meta.get_field("tag")
        new_tag = models.CharField(max_length=40, db_index=False)
        new_tag.set_attributes_from_name("tag")
        auto_field = models.BigAutoField(null=True)
        auto_field.set_attributes_from_name("seq_num")
        with wrapper.schema_editor() as editor:
            editor.add_field(DuckItem, new_field)
            editor.remove_field(DuckItem, new_field)
            editor.delete_model(DuckItem)
            editor.alter_field(DuckAlterModel, old_tag, new_tag)
            editor.add_field(DuckAlterModel, auto_field)

        with wrapper.cursor() as cursor:
            assert "duck_items" not in [info.name for info in wrapper.introspection.get_table_list(cursor)]
            cursor.execute(
                "SELECT sequence_name FROM duckdb_sequences() WHERE sequence_name = %s", ["duck_items_id_seq"]
            )
            assert cursor.fetchall() == []
            constraints = wrapper.introspection.get_constraints(cursor, "duck_alter_model")
            assert not any(c["index"] and c["columns"] == ["tag"] for c in constraints.values())
            cursor.execute(
                "SELECT sequence_name FROM duckdb_sequences() WHERE sequence_name = %s",
                ["duck_alter_model_seq_num_seq"],
            )
            assert cursor.fetchall() == [("duck_alter_model_seq_num_seq",)]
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

    wrapper = _make_duckdb_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(DuckParent)
            editor.create_model(DuckChild)
            editor.add_index(DuckChild, models.Index(fields=["label"], name="idx_duck_child_label"))

        with wrapper.cursor() as cursor:
            cursor.execute("CREATE VIEW duck_parent_view AS SELECT id, code FROM duck_parent")
            tables = {info.name: info.type for info in wrapper.introspection.get_table_list(cursor)}
            assert (tables["duck_parent"], tables["duck_child"], tables["duck_parent_view"]) == ("t", "t", "v")
            desc = {col.name: col for col in wrapper.introspection.get_table_description(cursor, "duck_parent")}
            assert list(desc) == ["id", "code", "score"]
            assert wrapper.introspection.data_types_reverse[desc["id"].type_code] == "IntegerField"
            assert wrapper.introspection.data_types_reverse[desc["code"].type_code] == "CharField"
            assert desc["id"].null_ok is False and "nextval" in str(desc["id"].default).lower()
            assert wrapper.introspection.get_sequences(cursor, "duck_parent") == [
                {"table": "duck_parent", "column": "id", "name": "duck_parent_id_seq"}
            ]
            assert wrapper.introspection.get_sequences(cursor, "duck_child") == [
                {"table": "duck_child", "column": "id", "name": "duck_child_id_seq"}
            ]
            relations = cast("DuckDBIntrospection", wrapper.introspection).get_relations(cursor, "duck_child")
            assert relations["parent_id"] == ("id", "duck_parent", None)
            parent_constraints: dict[str, Any] = wrapper.introspection.get_constraints(cursor, "duck_parent")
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
            for stmt in wrapper.ops.sql_flush(no_style(), ["duck_child", "duck_parent"], reset_sequences=True):
                cursor.execute(stmt)
            cursor.execute("INSERT INTO duck_parent (code, score) VALUES (%s, %s) RETURNING id", ["p2", 9])
            assert cursor.fetchone() == (1,)
    finally:
        wrapper.close()


def test_duckdb_live_binary_like_escape_and_temporal_queries() -> None:
    """Verify binary literal round-trip, time_trunc_sql, TruncDate, and TruncTime."""
    duck_event = _duck_event_model()
    wrapper = _make_duckdb_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(duck_event)
            dead_literal, empty_literal = editor.quote_value(b"\xde\xad"), editor.quote_value(b"")
        with wrapper.cursor() as cursor:
            cursor.execute(f"SELECT {dead_literal}, {empty_literal}")
            assert cursor.fetchone() == (b"\xde\xad", b"")

        ts_utc = datetime.datetime(2026, 4, 15, 23, 34, 56, tzinfo=datetime.UTC)
        insert_query = InsertQuery(duck_event)
        insert_query.insert_values(
            [
                cast("models.Field[Any, Any]", duck_event._meta.get_field(name))
                for name in ("label", "occurred_at", "start_time")
            ],
            [duck_event(label="save 100% now", occurred_at=ts_utc, start_time=datetime.time(14, 45, 30))],
        )
        insert_query.get_compiler(connection=wrapper).execute_sql()
        ops = cast("DuckDBOperations", wrapper.ops)
        with wrapper.cursor() as cursor:
            t_sql, t_params = ops.time_trunc_sql("minute", '"start_time"', [])
            cursor.execute(f"SELECT {t_sql} FROM duck_events LIMIT 1", t_params)
            assert cursor.fetchone() == (datetime.time(14, 45, 0),)
            ts_trunc_sql, ts_trunc_params = ops.time_trunc_sql("hour", '"occurred_at"', [])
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


@pytest.mark.parametrize(("needle", "expected_labels"), [("100%", ["save 100% now"]), ("a_b", ["code a_b"])])
def test_duckdb_live_like_escape_contains(needle: str, expected_labels: list[str]) -> None:
    """Verify LIKE ESCAPE handling isolates literal percent and underscore characters."""
    duck_event = _duck_event_model()
    wrapper = _make_duckdb_wrapper()
    try:
        with wrapper.schema_editor() as editor:
            editor.create_model(duck_event)
        ts_utc = datetime.datetime(2026, 4, 15, 23, 34, 56, tzinfo=datetime.UTC)
        start_t = datetime.time(14, 45, 30)
        insert_query = InsertQuery(duck_event)
        insert_query.insert_values(
            [
                cast("models.Field[Any, Any]", duck_event._meta.get_field(name))
                for name in ("label", "occurred_at", "start_time")
            ],
            [
                duck_event(label=label, occurred_at=ts_utc, start_time=start_t)
                for label in ("save 100% now", "save 1000 now", "code a_b", "code axb")
            ],
        )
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


@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])
def test_spanner_time_trunc_sql_with_tzname(dialect: Literal["googlesql", "spangres"]) -> None:
    """Verify Spanner time_trunc_sql parses string TimeField values even when tzname is provided."""
    from vertebra.extensions.django.db.backends.spanner.base import SpannerOperations

    conn = cast("Any", SimpleNamespace(dialect=dialect, timezone_name="UTC"))
    ops = SpannerOperations(conn)
    sql, params = ops.time_trunc_sql("hour", "start_time", [], tzname="America/New_York")
    if dialect == "spangres":
        assert "CAST(('1970-01-01 ' || CAST(start_time AS text)) AS timestamptz)" in sql
        assert "AT TIME ZONE %s" in sql
        assert params == ("hour", "America/New_York")
    else:
        assert "PARSE_TIMESTAMP('%H:%M:%E*S', CAST(start_time AS STRING))" in sql
        assert sql == "TIMESTAMP_TRUNC(PARSE_TIMESTAMP('%H:%M:%E*S', CAST(start_time AS STRING)), HOUR, %s)"
        assert params == ("America/New_York",)


def test_oracle_quote_name_iso_week_day_and_standalone_indexes() -> None:
    """Verify Oracle preserves quoted lowercase identifiers, uses locale-independent ISO weekday, and lists indexes."""
    from vertebra.extensions.django.db.backends.oracle.base import _OracleIntrospection, _OracleOperations

    ops = _OracleOperations(cast("Any", SimpleNamespace()))
    assert ops.quote_name('"my_lower"') == '"my_lower"'
    assert ops.quote_name("my_table") == '"MY_TABLE"'
    assert ops.quote_name('a"b') == '"A""B"'
    assert ops.date_extract_sql("iso_week_day", "created_at", []) == (
        "(TRUNC(created_at) - TRUNC(created_at, 'IW') + 1)",
        (),
    )
    assert ops.date_extract_sql("iso_week_day", "COALESCE(created_at, %s)", ["fallback"]) == (
        "(TRUNC(COALESCE(created_at, %s)) - TRUNC(COALESCE(created_at, %s), 'IW') + 1)",
        ("fallback", "fallback"),
    )

    class _IndexCursor:
        def __init__(self) -> None:
            self.calls: list[tuple[str, Any]] = []

        def execute(self, query: str, params: Any = None) -> None:
            self.calls.append((query, params))

        def fetchall(self) -> list[tuple[Any, ...]]:
            if len(self.calls) == 1:
                return [("PK_ORDERS", "P", "ID", None, None)]
            return [
                ("IDX_ORDERS_SKU", "NORMAL", "UNIQUE", "SKU", "ASC"),
                ("IDX_ORDERS_SKU", "NORMAL", "UNIQUE", "CREATED_AT", "DESC"),
            ]

    introspection = _OracleIntrospection(cast("Any", SimpleNamespace()))
    cursor = _IndexCursor()
    constraints = introspection.get_constraints(cursor, "orders")
    assert constraints["pk_orders"]["primary_key"] is True
    assert constraints["idx_orders_sku"]["index"] is True
    assert constraints["idx_orders_sku"]["unique"] is False
    assert constraints["idx_orders_sku"]["columns"] == ["sku", "created_at"]
    assert constraints["idx_orders_sku"]["orders"] == ["ASC", "DESC"]


def test_postgres_sequence_reset_escaping_and_standalone_indexes() -> None:
    """Verify PostgreSQL escapes single quotes in sequence resets and includes standalone indexes."""
    from vertebra.extensions.django.db.backends.postgresql.base import _PostgreSQLIntrospection, _PostgreSQLOperations

    ops = _PostgreSQLOperations(cast("Any", SimpleNamespace()))
    stmts = ops.sequence_reset_by_name_sql(no_style(), [{"table": "user's_orders", "column": "id'col"}])
    assert "pg_get_serial_sequence('\"user''s_orders\"', 'id''col')" in stmts[0]

    class _PgIndexCursor:
        def __init__(self) -> None:
            self.calls = 0

        def execute(self, _query: str, _params: Any = None) -> None:
            self.calls += 1

        def fetchall(self) -> list[tuple[Any, ...]]:
            if self.calls == 1:
                return [("orders_pkey", "p", ["id"], None, None)]
            return [
                ("orders_pkey", ["id"], ["ASC"], True, True, "btree", None),
                ("idx_orders_created", ["created_at"], ["DESC"], False, False, "btree", None),
            ]

    constraints = _PostgreSQLIntrospection(cast("Any", SimpleNamespace())).get_constraints(_PgIndexCursor(), "orders")
    assert constraints["orders_pkey"]["primary_key"] is True
    assert constraints["idx_orders_created"]["index"] is True
    assert constraints["idx_orders_created"]["unique"] is False
    assert constraints["idx_orders_created"]["columns"] == ["created_at"]
    assert constraints["idx_orders_created"]["orders"] == ["DESC"]
    assert constraints["idx_orders_created"]["type"] == "idx"


def test_mysql_get_constraints_includes_standalone_indexes() -> None:
    """Verify MySQL get_constraints includes standalone indexes from information_schema.statistics."""
    from vertebra.extensions.django.db.backends.mysql.base import _MySQLIntrospection

    class _MySqlIndexCursor:
        def __init__(self) -> None:
            self.calls = 0

        def execute(self, _query: str, _params: Any = None) -> None:
            self.calls += 1

        def fetchall(self) -> list[tuple[Any, ...]]:
            if self.calls == 1:
                return [("PRIMARY", "PRIMARY KEY", "id", None, None)]
            return [
                ("PRIMARY", 0, "id", "A", "BTREE"),
                ("idx_orders_sku", 0, "sku", "D", "BTREE"),
            ]

    constraints = _MySQLIntrospection(cast("Any", SimpleNamespace())).get_constraints(_MySqlIndexCursor(), "orders")
    assert constraints["PRIMARY"]["primary_key"] is True
    assert constraints["PRIMARY"]["index"] is True
    assert constraints["PRIMARY"]["orders"] == ["ASC"]
    assert constraints["idx_orders_sku"]["index"] is True
    assert constraints["idx_orders_sku"]["unique"] is True
    assert constraints["idx_orders_sku"]["columns"] == ["sku"]
    assert constraints["idx_orders_sku"]["orders"] == ["DESC"]
    assert constraints["idx_orders_sku"]["type"] == "idx"
