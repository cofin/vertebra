"""Unit tests for Django ORM bridges, ArrowQuerySet, and native database backends."""

import dataclasses
import subprocess
import sys
import threading
from types import GenericAlias, MappingProxyType, SimpleNamespace
from typing import TYPE_CHECKING, Any, ClassVar, cast

import attrs
import msgspec
import pyarrow as pa
import pydantic
import pytest
from django.db import models
from django.db.backends.base.base import BaseDatabaseWrapper

from tests.unit.extensions.django._isolation import ensure_django_configured
from vertebra._vertebra import hydrate_rows_vectorcall, orm_to_struct_vectorcall
from vertebra.db import DatabaseRegistry, provide_driver
from vertebra.db.adapters.bigquery import BigQueryConfig
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.dbapi import SyncDBAPIConnection
from vertebra.extensions.django import (
    ArrowManager,
    ArrowQuerySet,
    ORMBridge,
    model_to_struct,
    models_to_structs,
    rows_to_structs,
)
from vertebra.extensions.django import orm as django_orm_module
from vertebra.extensions.django.db.backends._cursor import (
    _named_param_keys,
    _NamedFormatCursorWrapper,
    bind_named_args,
)
from vertebra.extensions.django.db.backends.bigquery import DatabaseWrapper as BigQueryDatabaseWrapper
from vertebra.extensions.django.db.backends.bigquery.base import BigQueryCursorWrapper, _format_to_bigquery
from vertebra.extensions.django.db.backends.duckdb import DatabaseWrapper as DuckDBDatabaseWrapper
from vertebra.extensions.django.db.backends.duckdb.base import DuckDBCursorWrapper
from vertebra.extensions.django.db.backends.mssql import DatabaseWrapper as MSSQLDatabaseWrapper
from vertebra.extensions.django.db.backends.mssql.base import MSSQLCursorWrapper, _format_to_qmark_mssql
from vertebra.extensions.django.db.backends.mysql import DatabaseWrapper as MySQLDatabaseWrapper
from vertebra.extensions.django.db.backends.mysql.base import MySQLCursorWrapper, _format_to_qmark
from vertebra.extensions.django.db.backends.oracle import DatabaseWrapper as OracleDatabaseWrapper
from vertebra.extensions.django.db.backends.oracle.base import OracleCursorWrapper, _format_to_named
from vertebra.extensions.django.db.backends.postgresql import DatabaseWrapper as PostgresDatabaseWrapper
from vertebra.extensions.django.db.backends.spanner import DatabaseWrapper as SpannerDatabaseWrapper
from vertebra.extensions.django.db.backends.spanner.base import (
    SpangresCursorWrapper,
    SpannerCursorWrapper,
    _format_to_spangres,
    _format_to_spanner,
)
from vertebra.extensions.django.db.backends.sqlite3 import DatabaseWrapper as SQLiteDatabaseWrapper
from vertebra.extensions.django.db.models import ArrowModel
from vertebra.extensions.fastapi import provide_driver as fastapi_provide_driver
from vertebra.extensions.flask import provide_driver as flask_provide_driver
from vertebra.extensions.litestar import provide_driver as litestar_provide_driver
from vertebra.extensions.sqlspec.adapters import PostgresSyncConfig, SQLiteSyncConfig
from vertebra.extensions.starlette import provide_driver as starlette_provide_driver
from vertebra.typing import LazyLoadError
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
    """Verify Django, SQLSpec, and SQLAlchemy (+vtb) share the same native driver pool, Cloud Dialer, and LeaseBroker."""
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
        f"postgresql+vtb://postgres@10.0.0.5:6432/appdb?pgbouncer=true&pooler_mode=transaction&alloydb_instance_uri={alloy_uri}"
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
    sa_sqlite = SyncDBAPIConnection(f"sqlite+vtb:///{db_file}")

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
    isolated_sa = SyncDBAPIConnection(f"sqlite+vtb:///{db_file}", share_pool=False)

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

    class _TestNamedCursorWrapper(_NamedFormatCursorWrapper):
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
