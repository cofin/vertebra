"""Live Docker emulator tests for BigQuery and Spanner SQLAlchemy dialects and Django backends."""

import contextlib
import os
import warnings
from collections.abc import Callable, Iterator, Mapping
from typing import Any, cast
from urllib.parse import quote

import django
import pytest
from django.conf import settings
from django.db import connections
from django.test import override_settings
from pytest_databases.docker.bigquery import BigQueryService
from pytest_databases.docker.spanner import SpannerService
from sqlalchemy import (
    Column,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    delete,
    insert,
    select,
    text,
    update,
)
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.ext.asyncio import create_async_engine

from vertebra.extensions.django.db.backends.bigquery import DatabaseWrapper as BigQueryDatabaseWrapper
from vertebra.extensions.django.db.backends.spanner import DatabaseWrapper as SpannerDatabaseWrapper
from vertebra.extensions.sqlalchemy.dialects import register_sqlalchemy_dialects
from vertebra.extensions.sqlalchemy.dialects.bigquery import AsyncBigQueryDialect, SyncBigQueryDialect
from vertebra.extensions.sqlalchemy.dialects.spanner import AsyncSpannerDialect, SyncSpannerDialect
from vertebra.typing import MissingDependencyError
from vertebra.utils.module_loader import ensure_module

_DOCKER_ENV = "VERTEBRA_CONFORMANCE_DOCKER"
_CONFORMANCE_ENGINES_ENV = "VERTEBRA_CONFORMANCE_ENGINES"
_LIVE_SPANNER_ENV = "VERTEBRA_LIVE_SPANNER"
_LIVE_BIGQUERY_ENV = "VERTEBRA_LIVE_BIGQUERY"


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


@contextlib.contextmanager
def _scoped_database_settings(db_settings: dict[str, Any]) -> Iterator[None]:
    """Scope ``DATABASES['default']`` via ``override_settings`` and close Django connections on exit."""
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=r"Overriding setting DATABASES can lead to unexpected behavior\.",
            category=UserWarning,
        )
        with override_settings(DATABASES={"default": db_settings}):
            try:
                yield
            finally:
                connections.close_all()


def _requested_conformance_engines(environ: Mapping[str, str] | None = None) -> frozenset[str]:
    """Parse normalized engine names from ``VERTEBRA_CONFORMANCE_ENGINES``."""
    env = os.environ if environ is None else environ
    raw = env.get(_CONFORMANCE_ENGINES_ENV, "")
    return frozenset(tok.strip().lower() for tok in raw.split(",") if tok.strip())


def _spanner_opted_in(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when live Spanner emulator tests are explicitly enabled."""
    env = os.environ if environ is None else environ
    if env.get(_DOCKER_ENV, "").strip() == "1":
        return True
    if env.get(_LIVE_SPANNER_ENV, "").strip() == "1":
        return True
    return "spanner" in _requested_conformance_engines(env)


def _bigquery_opted_in(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when live BigQuery emulator tests are explicitly enabled."""
    env = os.environ if environ is None else environ
    if env.get(_DOCKER_ENV, "").strip() == "1":
        return True
    if env.get(_LIVE_BIGQUERY_ENV, "").strip() == "1":
        return True
    return "bigquery" in _requested_conformance_engines(env)


def _ensure_native_extension(module_name: str, extra: str, engine: str) -> None:
    """Require compiled native module, failing under explicit conformance lanes and skipping otherwise."""
    try:
        ensure_module(module_name, package=f"vertebra-core[{extra}]", extra=extra)
    except MissingDependencyError:
        reason = f"{engine} emulator tests require the {module_name} native module"
        if os.environ.get(_DOCKER_ENV, "").strip() == "1" or engine in _requested_conformance_engines():
            pytest.fail(reason, pytrace=False)
        pytest.skip(reason)


@pytest.fixture
def live_spanner_service(request: pytest.FixtureRequest) -> SpannerService:
    """Gate Spanner Docker startup behind explicit opt-in flags before requesting ``spanner_service``."""
    if not _spanner_opted_in():
        pytest.skip(
            f"Spanner emulator tests require {_DOCKER_ENV}=1, {_LIVE_SPANNER_ENV}=1, "
            f"or spanner in {_CONFORMANCE_ENGINES_ENV}"
        )
    _ensure_native_extension("vertebra.db.adapters.spanner._native", "spanner", "spanner")
    return cast("SpannerService", request.getfixturevalue("spanner_service"))


@pytest.fixture
def live_bigquery_service(request: pytest.FixtureRequest) -> BigQueryService:
    """Gate BigQuery Docker startup behind explicit opt-in flags before requesting ``bigquery_service``."""
    if not _bigquery_opted_in():
        pytest.skip(
            f"BigQuery emulator tests require {_DOCKER_ENV}=1, {_LIVE_BIGQUERY_ENV}=1, "
            f"or bigquery in {_CONFORMANCE_ENGINES_ENV}"
        )
    _ensure_native_extension("vertebra.db.adapters.bigquery._native", "bigquery", "bigquery")
    return cast("BigQueryService", request.getfixturevalue("bigquery_service"))


def _spanner_table(table_name: str) -> tuple[MetaData, Table, Index]:
    metadata = MetaData()
    items = Table(
        table_name,
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(64), nullable=False),
    )
    idx = Index(f"idx_{table_name}_name", items.c.name)
    return metadata, items, idx


def _bigquery_table(dataset: str, table_name: str) -> tuple[MetaData, Table]:
    metadata = MetaData()
    items = Table(
        table_name,
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(64), nullable=False),
        schema=dataset,
    )
    return metadata, items


@pytest.mark.driver_engine("spanner")
def test_spanner_sync_sqlalchemy_emulator_roundtrip(
    live_spanner_service: SpannerService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify SyncSpannerDialect DDL, CRUD, isolation levels, and reflection against the Spanner emulator."""
    table_name = unique_table_name("sp_sync")
    metadata, items, idx = _spanner_table(table_name)
    dsn = (
        f"spanner+vertebra://{live_spanner_service.project}/"
        f"{live_spanner_service.instance_name}/{live_spanner_service.database_name}"
    )
    engine = create_engine(
        dsn,
        connect_args={
            "endpoint": f"http://{live_spanner_service.endpoint}",
            "admin_endpoint": f"http://{live_spanner_service.rest_endpoint}",
        },
    )
    try:
        assert isinstance(engine.dialect, SyncSpannerDialect)
        metadata.create_all(engine)
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            engine.dialect.set_isolation_level(dbapi_conn, "REPEATABLE READ")
            assert engine.dialect.get_isolation_level(dbapi_conn) == "REPEATABLE READ"
            engine.dialect.set_isolation_level(dbapi_conn, "AUTOCOMMIT")
            assert engine.dialect.get_isolation_level(dbapi_conn) == "AUTOCOMMIT"
            engine.dialect.set_isolation_level(dbapi_conn, "SERIALIZABLE")
            assert engine.dialect.get_isolation_level(dbapi_conn) == "SERIALIZABLE"

            conn.execute(insert(items).values(id=1, name="alpha"))
            conn.commit()
            assert conn.execute(select(items.c.id, items.c.name).where(items.c.id == 1)).fetchall() == [(1, "alpha")]
            conn.execute(update(items).where(items.c.id == 1).values(name="beta"))
            conn.commit()
            assert conn.execute(select(items.c.name).where(items.c.id == 1)).scalar_one() == "beta"
            conn.execute(delete(items).where(items.c.id == 1))
            conn.commit()
            assert conn.execute(select(items).where(items.c.id == 1)).fetchall() == []

        inspector = sa_inspect(engine)
        assert table_name in inspector.get_table_names()
        col_names = [col["name"] for col in inspector.get_columns(table_name)]
        assert col_names == ["id", "name"]
        assert inspector.get_pk_constraint(table_name)["constrained_columns"] == ["id"]
        idx_names = [entry["name"] for entry in inspector.get_indexes(table_name)]
        assert idx.name in idx_names
    finally:
        try:
            with contextlib.suppress(Exception):
                idx.drop(engine, checkfirst=True)
            with contextlib.suppress(Exception):
                metadata.drop_all(engine)
        finally:
            engine.dispose()


@pytest.mark.driver_engine("spanner")
async def test_spanner_async_sqlalchemy_emulator_roundtrip(
    live_spanner_service: SpannerService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify AsyncSpannerDialect DDL, CRUD, isolation levels, and reflection against the Spanner emulator."""
    table_name = unique_table_name("sp_async")
    metadata, items, idx = _spanner_table(table_name)
    dsn = (
        f"spanner+vertebra_async://{live_spanner_service.project}/"
        f"{live_spanner_service.instance_name}/{live_spanner_service.database_name}"
    )
    engine = create_async_engine(
        dsn,
        connect_args={
            "endpoint": f"http://{live_spanner_service.endpoint}",
            "admin_endpoint": f"http://{live_spanner_service.rest_endpoint}",
        },
    )
    try:
        assert isinstance(engine.dialect, AsyncSpannerDialect)
        async with engine.begin() as conn:
            await conn.run_sync(metadata.create_all)
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1

            def _check_isolation(sync_conn: Any) -> tuple[str, str, str]:
                dbapi_conn = sync_conn.connection.dbapi_connection
                assert dbapi_conn is not None
                engine.dialect.set_isolation_level(dbapi_conn, "REPEATABLE READ")
                rr = engine.dialect.get_isolation_level(dbapi_conn)
                engine.dialect.set_isolation_level(dbapi_conn, "AUTOCOMMIT")
                ac = engine.dialect.get_isolation_level(dbapi_conn)
                engine.dialect.set_isolation_level(dbapi_conn, "SERIALIZABLE")
                ser = engine.dialect.get_isolation_level(dbapi_conn)
                return str(rr), str(ac), str(ser)

            assert await conn.run_sync(_check_isolation) == ("REPEATABLE READ", "AUTOCOMMIT", "SERIALIZABLE")

            await conn.execute(insert(items).values(id=1, name="alpha"))
            await conn.commit()
            assert (await conn.execute(select(items.c.id, items.c.name).where(items.c.id == 1))).fetchall() == [
                (1, "alpha")
            ]
            await conn.execute(update(items).where(items.c.id == 1).values(name="beta"))
            await conn.commit()
            assert (await conn.execute(select(items.c.name).where(items.c.id == 1))).scalar_one() == "beta"
            await conn.execute(delete(items).where(items.c.id == 1))
            await conn.commit()
            assert (await conn.execute(select(items).where(items.c.id == 1))).fetchall() == []

            def _reflect(sync_conn: Any) -> tuple[list[str], list[str], list[str], list[str | None]]:
                insp = sa_inspect(sync_conn)
                return (
                    insp.get_table_names(),
                    [col["name"] for col in insp.get_columns(table_name)],
                    list(insp.get_pk_constraint(table_name)["constrained_columns"]),
                    [entry["name"] for entry in insp.get_indexes(table_name)],
                )

            table_names, col_names, pk_cols, idx_names = await conn.run_sync(_reflect)
            assert table_name in table_names
            assert col_names == ["id", "name"]
            assert pk_cols == ["id"]
            assert idx.name in idx_names
    finally:
        try:
            with contextlib.suppress(Exception):
                async with engine.begin() as conn:
                    await conn.run_sync(lambda sync_conn: idx.drop(sync_conn, checkfirst=True))
            with contextlib.suppress(Exception):
                async with engine.begin() as conn:
                    await conn.run_sync(metadata.drop_all)
        finally:
            await engine.dispose()


@pytest.mark.driver_engine("spanner")
def test_spanner_django_backend_emulator_roundtrip(
    live_spanner_service: SpannerService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify Django Spanner DatabaseWrapper connects via HOST/PORT, executes DDL/DML, and introspects."""
    table_name = unique_table_name("sp_dj")
    db_settings: dict[str, Any] = {
        "ENGINE": "vertebra.extensions.django.db.backends.spanner",
        "PROJECT": live_spanner_service.project,
        "INSTANCE": live_spanner_service.instance_name,
        "NAME": live_spanner_service.database_name,
        "HOST": live_spanner_service.host,
        "PORT": live_spanner_service.port,
        "OPTIONS": {
            "admin_endpoint": f"http://{live_spanner_service.rest_endpoint}",
            "share_pool": False,
        },
    }
    with _scoped_database_settings(db_settings):
        wrapper = SpannerDatabaseWrapper(db_settings)
        cfg = wrapper.get_connection_params()["config"]
        assert cfg.endpoint == f"http://{live_spanner_service.endpoint}"
        wrapper.connect()
        try:
            cursor = wrapper.create_cursor()
            try:
                cursor.execute("SELECT %s, %s", [7, "ok"])
                assert cursor.fetchone() == (7, "ok")
                cursor.execute(
                    f"CREATE TABLE `{table_name}` (id INT64 NOT NULL, name STRING(64) NOT NULL) PRIMARY KEY (id)"
                )
                cursor.execute(f"INSERT INTO `{table_name}` (id, name) VALUES (%s, %s)", [1, "alpha"])
                cursor.execute(f"SELECT id, name FROM `{table_name}` WHERE id = %s", [1])
                assert cursor.fetchall() == [(1, "alpha")]
                assert table_name in wrapper.introspection.table_names(cursor)
                desc = wrapper.introspection.get_table_description(cursor, table_name)
                assert [field.name for field in desc] == ["id", "name"]
            finally:
                try:
                    with contextlib.suppress(Exception):
                        cursor.execute(f"DROP TABLE `{table_name}`")
                finally:
                    cursor.close()
        finally:
            wrapper.close()


@pytest.mark.driver_engine("bigquery")
def test_bigquery_sync_sqlalchemy_emulator_roundtrip(
    live_bigquery_service: BigQueryService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify SyncBigQueryDialect query, parameterized SQL, and DDL/DML against the BigQuery emulator."""
    table_name = unique_table_name("bq_sync")
    metadata, items = _bigquery_table(live_bigquery_service.dataset, table_name)
    dsn = f"bigquery+vertebra://{live_bigquery_service.project}/{live_bigquery_service.dataset}"
    engine = create_engine(
        dsn,
        connect_args={"rest_endpoint": live_bigquery_service.endpoint, "autocommit": True},
    )
    try:
        assert isinstance(engine.dialect, SyncBigQueryDialect)
        metadata.create_all(engine, checkfirst=False)
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
            assert conn.execute(text("SELECT :val"), {"val": 42}).scalar_one() == 42
            conn.execute(insert(items).values(id=1, name="alpha"))
            assert conn.execute(select(items.c.id, items.c.name).where(items.c.id == 1)).fetchall() == [(1, "alpha")]
    finally:
        try:
            with contextlib.suppress(Exception):
                metadata.drop_all(engine, checkfirst=False)
        finally:
            engine.dispose()


@pytest.mark.driver_engine("bigquery")
async def test_bigquery_async_sqlalchemy_emulator_roundtrip(
    live_bigquery_service: BigQueryService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify AsyncBigQueryDialect query, parameterized SQL, and DDL/DML against the BigQuery emulator."""
    table_name = unique_table_name("bq_async")
    metadata, items = _bigquery_table(live_bigquery_service.dataset, table_name)
    dsn = f"bigquery+vertebra_async://{live_bigquery_service.project}/{live_bigquery_service.dataset}"
    engine = create_async_engine(
        dsn,
        connect_args={"rest_endpoint": live_bigquery_service.endpoint, "autocommit": True},
    )
    try:
        assert isinstance(engine.dialect, AsyncBigQueryDialect)
        async with engine.begin() as conn:
            await conn.run_sync(lambda sync_conn: metadata.create_all(sync_conn, checkfirst=False))
        async with engine.connect() as conn:
            assert (await conn.execute(text("SELECT 1"))).scalar_one() == 1
            assert (await conn.execute(text("SELECT :val"), {"val": 42})).scalar_one() == 42
            await conn.execute(insert(items).values(id=1, name="alpha"))
            assert (await conn.execute(select(items.c.id, items.c.name).where(items.c.id == 1))).fetchall() == [
                (1, "alpha")
            ]
    finally:
        try:
            with contextlib.suppress(Exception):
                async with engine.begin() as conn:
                    await conn.run_sync(lambda sync_conn: metadata.drop_all(sync_conn, checkfirst=False))
        finally:
            await engine.dispose()


@pytest.mark.driver_engine("bigquery")
def test_bigquery_django_backend_emulator_roundtrip(
    live_bigquery_service: BigQueryService,
    unique_table_name: Callable[..., str],
) -> None:
    """Verify Django BigQuery DatabaseWrapper executes SELECT 1, parameterized SQL, and DDL/DML."""
    table_name = f"`{live_bigquery_service.dataset}`.`{unique_table_name('bq_dj')}`"
    db_settings: dict[str, Any] = {
        "ENGINE": "vertebra.extensions.django.db.backends.bigquery",
        "PROJECT": live_bigquery_service.project,
        "NAME": live_bigquery_service.dataset,
        "OPTIONS": {
            "rest_endpoint": live_bigquery_service.endpoint,
            "share_pool": False,
        },
    }
    with _scoped_database_settings(db_settings):
        wrapper = BigQueryDatabaseWrapper(db_settings)
        wrapper.connect()
        try:
            cursor = wrapper.create_cursor()
            try:
                cursor.execute("SELECT 1")
                assert cursor.fetchone() == (1,)
                cursor.execute("SELECT %s", [42])
                assert cursor.fetchone() == (42,)
                cursor.execute(f"CREATE TABLE {table_name} (id INT64 NOT NULL, name STRING NOT NULL)")
                cursor.execute(f"INSERT INTO {table_name} (id, name) VALUES (%s, %s)", [1, "alpha"])
                cursor.execute(f"SELECT id, name FROM {table_name} WHERE id = %s", [1])
                assert cursor.fetchall() == [(1, "alpha")]
            finally:
                try:
                    with contextlib.suppress(Exception):
                        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
                finally:
                    cursor.close()
        finally:
            wrapper.close()


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_LIVE_BIGQUERY": "1"}, None),
        (
            {"VERTEBRA_LIVE_BIGQUERY": "1", "VERTEBRA_BIGQUERY_PROJECT": "proj", "VERTEBRA_BIGQUERY_DATASET": "ds"},
            "bigquery+vertebra://proj/ds",
        ),
        (
            {
                "BIGQUERY_EMULATOR_HOST": "localhost:9050",
                "VERTEBRA_BIGQUERY_PROJECT": "emu",
                "VERTEBRA_BIGQUERY_DATASET": "d",
            },
            "bigquery+vertebra://emu/d?rest_endpoint=http%3A%2F%2Flocalhost%3A9050",
        ),
        (
            {"VERTEBRA_CONFORMANCE_BIGQUERY_DSN": "bigquery://cfg-proj/cfg-ds"},
            "bigquery+vertebra://cfg-proj/cfg-ds",
        ),
    ],
)
def test_resolve_bigquery_live_url(env: dict[str, str], expected: str | None) -> None:
    """Verify BigQuery live URL resolver honors conformance DSN, emulator host, and live env vars."""
    assert _resolve_bigquery_live_url(env) == expected


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_LIVE_SPANNER": "1", "VERTEBRA_SPANNER_PROJECT": "proj"}, None),
        (
            {
                "VERTEBRA_LIVE_SPANNER": "1",
                "VERTEBRA_SPANNER_PROJECT": "proj",
                "VERTEBRA_SPANNER_INSTANCE": "inst",
                "VERTEBRA_SPANNER_DATABASE": "db",
            },
            "spanner+vertebra://proj/inst/db",
        ),
        (
            {"SPANNER_EMULATOR_HOST": "localhost:9010"},
            "spanner+vertebra://test-project/test-instance/test-database?endpoint=http%3A%2F%2Flocalhost%3A9010",
        ),
        (
            {"VERTEBRA_CONFORMANCE_SPANNER_DSN": "spanner://cfg-p/cfg-i/cfg-d"},
            "spanner+vertebra://cfg-p/cfg-i/cfg-d",
        ),
    ],
)
def test_resolve_spanner_live_url(env: dict[str, str], expected: str | None) -> None:
    """Verify Spanner live URL resolver honors conformance DSN, emulator host, and live env vars."""
    assert _resolve_spanner_live_url(env) == expected


@pytest.mark.live_cloud
@pytest.mark.driver_engine("bigquery")
def test_bigquery_live_roundtrip_and_reflection() -> None:
    """Verify live BigQuery round-trip execution and INFORMATION_SCHEMA reflection when opted in."""
    dsn = _resolve_bigquery_live_url()
    if dsn is None:
        pytest.skip(
            "Live BigQuery integration test requires VERTEBRA_CONFORMANCE_BIGQUERY_DSN, "
            "BIGQUERY_EMULATOR_HOST, or VERTEBRA_LIVE_BIGQUERY=1 with VERTEBRA_BIGQUERY_PROJECT"
        )
    _ensure_native_extension("vertebra.db.adapters.bigquery._native", "bigquery", "bigquery")
    register_sqlalchemy_dialects()
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        inspector = sa_inspect(engine)
        assert isinstance(inspector.get_schema_names(), list)
    finally:
        engine.dispose()


@pytest.mark.live_cloud
@pytest.mark.driver_engine("spanner")
def test_spanner_live_roundtrip_and_reflection() -> None:
    """Verify live Spanner GoogleSQL round-trip execution and INFORMATION_SCHEMA reflection when opted in."""
    dsn = _resolve_spanner_live_url()
    if dsn is None:
        pytest.skip(
            "Live Spanner integration test requires VERTEBRA_CONFORMANCE_SPANNER_DSN, "
            "SPANNER_EMULATOR_HOST, or VERTEBRA_LIVE_SPANNER=1 with project/instance/database env vars"
        )
    _ensure_native_extension("vertebra.db.adapters.spanner._native", "spanner", "spanner")
    register_sqlalchemy_dialects()
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        inspector = sa_inspect(engine)
        assert isinstance(inspector.get_table_names(), list)
    finally:
        engine.dispose()


def _resolve_bigquery_live_url(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live or emulator BigQuery SQLAlchemy URL from environment variables."""
    env = os.environ if environ is None else environ
    conformance_dsn = env.get("VERTEBRA_CONFORMANCE_BIGQUERY_DSN", "").strip()
    if conformance_dsn:
        if conformance_dsn.startswith("bigquery://"):
            return "bigquery+vertebra://" + conformance_dsn[len("bigquery://") :]
        if conformance_dsn.startswith("bq://"):
            return "bigquery+vertebra://" + conformance_dsn[len("bq://") :]
        return conformance_dsn
    emulator_host = env.get("BIGQUERY_EMULATOR_HOST", "").strip()
    if emulator_host:
        endpoint = emulator_host if emulator_host.startswith(("http://", "https://")) else f"http://{emulator_host}"
        project = (
            env.get("VERTEBRA_BIGQUERY_PROJECT", "").strip()
            or env.get("GOOGLE_CLOUD_PROJECT", "").strip()
            or "test-project"
        )
        dataset = env.get("VERTEBRA_BIGQUERY_DATASET", "").strip()
        path = f"{project}/{dataset}" if dataset else project
        return f"bigquery+vertebra://{path}?rest_endpoint={quote(endpoint, safe='')}"
    if env.get("VERTEBRA_LIVE_BIGQUERY") == "1" and env.get("VERTEBRA_BIGQUERY_PROJECT", "").strip():
        project = env["VERTEBRA_BIGQUERY_PROJECT"].strip()
        dataset = env.get("VERTEBRA_BIGQUERY_DATASET", "").strip()
        return f"bigquery+vertebra://{project}/{dataset}" if dataset else f"bigquery+vertebra://{project}"
    return None


def _resolve_spanner_live_url(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live or emulator Spanner SQLAlchemy URL from environment variables."""
    env = os.environ if environ is None else environ
    conformance_dsn = env.get("VERTEBRA_CONFORMANCE_SPANNER_DSN", "").strip()
    if conformance_dsn:
        if conformance_dsn.startswith("spanner://"):
            return "spanner+vertebra://" + conformance_dsn[len("spanner://") :]
        return conformance_dsn
    emulator_host = env.get("SPANNER_EMULATOR_HOST", "").strip()
    if emulator_host:
        endpoint = emulator_host if emulator_host.startswith(("http://", "https://")) else f"http://{emulator_host}"
        project = (
            env.get("VERTEBRA_SPANNER_PROJECT", "").strip()
            or env.get("GOOGLE_CLOUD_PROJECT", "").strip()
            or "test-project"
        )
        instance = (
            env.get("VERTEBRA_SPANNER_INSTANCE", "").strip()
            or env.get("SPANNER_INSTANCE_ID", "").strip()
            or "test-instance"
        )
        database = (
            env.get("VERTEBRA_SPANNER_DATABASE", "").strip()
            or env.get("SPANNER_DATABASE_ID", "").strip()
            or "test-database"
        )
        return f"spanner+vertebra://{project}/{instance}/{database}?endpoint={quote(endpoint, safe='')}"
    if (
        env.get("VERTEBRA_LIVE_SPANNER") == "1"
        and env.get("VERTEBRA_SPANNER_PROJECT", "").strip()
        and env.get("VERTEBRA_SPANNER_INSTANCE", "").strip()
        and env.get("VERTEBRA_SPANNER_DATABASE", "").strip()
    ):
        project = env["VERTEBRA_SPANNER_PROJECT"].strip()
        instance = env["VERTEBRA_SPANNER_INSTANCE"].strip()
        database = env["VERTEBRA_SPANNER_DATABASE"].strip()
        return f"spanner+vertebra://{project}/{instance}/{database}"
    return None
