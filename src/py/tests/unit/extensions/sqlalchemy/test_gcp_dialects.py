"""Unit tests for BigQuery, Spanner, and Spangres SQLAlchemy 2.1 +vtb dialects and Alembic batching."""

from __future__ import annotations

import importlib
import importlib.util
import io
import json
import sys
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, cast

import pytest
from alembic.ddl.impl import DefaultImpl
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, insert, select
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateTable

from tests.unit.db.adapters.spanner._doubles import (
    ClosableFakeSpannerClient,
)
from vertebra.db import (
    DatabaseRegistry,
)
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_sync_alchemy_config,
    normalize_alchemy_url,
)
from vertebra.extensions.broker.transport import AsyncSHMBrokerTransport, BrokerConfig, SyncSHMBrokerTransport
from vertebra.extensions.sqlalchemy import (
    ALL_DIALECT_SCHEMES,
    DIALECT_DESCRIPTORS,
    BigQueryAlembicImpl,
    CreateVectorIndexOp,
    MsgspecJSON,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    Vector,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import (
    ImproperConfigurationError,
    MissingDependencyError,
    reset_dependency_cache,
)

_HAS_SQLALCHEMY_GCP = (
    importlib.util.find_spec("sqlalchemy_bigquery") is not None
    and importlib.util.find_spec("google.cloud.sqlalchemy_spanner") is not None
)
AsyncBigQueryDialect: Any = None
AsyncSpangresDialect: Any = None
AsyncSpannerDialect: Any = None
SyncBigQueryDialect: Any = None
SyncSpangresDialect: Any = None
SyncSpannerDialect: Any = None
if _HAS_SQLALCHEMY_GCP:
    from vertebra.extensions.sqlalchemy import (
        AsyncBigQueryDialect as _AsyncBigQueryDialect,
    )
    from vertebra.extensions.sqlalchemy import (
        AsyncSpangresDialect as _AsyncSpangresDialect,
    )
    from vertebra.extensions.sqlalchemy import (
        AsyncSpannerDialect as _AsyncSpannerDialect,
    )
    from vertebra.extensions.sqlalchemy import (
        SyncBigQueryDialect as _SyncBigQueryDialect,
    )
    from vertebra.extensions.sqlalchemy import (
        SyncSpangresDialect as _SyncSpangresDialect,
    )
    from vertebra.extensions.sqlalchemy import (
        SyncSpannerDialect as _SyncSpannerDialect,
    )

    AsyncBigQueryDialect = _AsyncBigQueryDialect
    AsyncSpangresDialect = _AsyncSpangresDialect
    AsyncSpannerDialect = _AsyncSpannerDialect
    SyncBigQueryDialect = _SyncBigQueryDialect
    SyncSpangresDialect = _SyncSpangresDialect
    SyncSpannerDialect = _SyncSpannerDialect


@pytest.mark.parametrize(
    "scheme",
    [
        "bigquery+vtb",
        "bigquery+vertebra",
        "bigquery+vtb_async",
        "bigquery+vertebra_async",
        "spanner+vtb",
        "spanner+vertebra",
        "spanner+vtb_async",
        "spanner+vertebra_async",
        "spangres+vtb",
        "spangres+vertebra",
        "spangres+vtb_async",
        "spangres+vertebra_async",
    ],
)
def test_gcp_sqlalchemy_dialect_schemes_registered(scheme: str) -> None:
    """All sync and async BigQuery, Spanner, and Spangres SQLAlchemy schemes are registered."""
    assert scheme in ALL_DIALECT_SCHEMES
    assert scheme in DIALECT_DESCRIPTORS


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
def test_sqlalchemy_vtb_dialects_types_and_alembic_batching() -> None:
    """Verify SQLAlchemy 2.1 +vtb dialects, Vector/MsgspecJSON types, CreateVectorIndexOp, and SpannerAlembicImpl."""

    assert SyncBigQueryDialect.paramstyle == "named"
    assert AsyncBigQueryDialect.is_async is True

    assert SyncSpannerDialect.paramstyle == "named"
    assert AsyncSpannerDialect.is_async is True

    assert SyncSpangresDialect.paramstyle == "numeric_dollar"
    assert AsyncSpangresDialect.is_async is True

    vec32 = Vector(dimensions=768, precision="float32", column_name="embedding")
    vec64 = Vector(dimensions=768, precision="float64", column_name="embedding")
    assert vec32.get_col_spec(dialect_name="bigquery") == "ARRAY<FLOAT64>"
    assert vec32.get_col_spec(dialect_name="spanner") == "ARRAY<FLOAT32>(vector_length=>768)"
    assert vec64.get_col_spec(dialect_name="spanner") == "ARRAY<FLOAT64>(vector_length=>768)"
    assert vec32.get_col_spec(dialect_name="spangres") == "VECTOR(768)"

    tbl = Table("Documents", MetaData(), Column("embedding", vec32))
    bq_sql = str(
        select(tbl).where(tbl.c.embedding.cosine_distance([0.1, 0.2]) < 0.5).compile(dialect=SyncBigQueryDialect())
    )
    assert "COSINE_DISTANCE(`Documents`.`embedding`," in bq_sql

    sp_dialect: Any = SyncSpannerDialect()
    sp_sql = str(select(tbl).where(tbl.c.embedding.cosine_distance([0.1, 0.2]) < 0.5).compile(dialect=sp_dialect))
    assert "COSINE_DISTANCE(`Documents`.embedding," in sp_sql

    approx_sql = str(
        select(tbl)
        .order_by(tbl.c.embedding.approx_cosine_distance([0.1, 0.2], num_leaves_to_search=10))
        .compile(dialect=sp_dialect)
    )
    assert "APPROX_COSINE_DISTANCE(`Documents`.embedding," in approx_sql
    assert "options => JSON '{\"num_leaves_to_search\":10}'" in approx_sql

    mjson = MsgspecJSON()
    assert mjson.get_col_spec(dialect_name="bigquery") == "JSON"
    assert mjson.get_col_spec(dialect_name="spanner") == "JSON"
    assert mjson.get_col_spec(dialect_name="spangres") == "JSONB"

    spanner_idx = CreateVectorIndexOp(
        index_name="idx_docs_embedding",
        table_name="Documents",
        column_name="embedding",
        metric="cosine",
        storing=("title", "tenant_id"),
    )
    spanner_idx_sql = spanner_idx.to_sql(dialect_name="spanner")
    assert (
        spanner_idx_sql
        == "CREATE VECTOR INDEX idx_docs_embedding ON Documents (embedding) STORING (title, tenant_id) WHERE embedding IS NOT NULL OPTIONS (tree_type = 'SCANN', distance_type = 'COSINE')"
    )

    bq_idx = CreateVectorIndexOp(
        index_name="idx_events_embedding",
        table_name="analytics.events",
        column_name="embedding",
        metric="cosine",
    )
    bq_idx_sql = bq_idx.to_sql(dialect_name="bigquery")
    assert (
        bq_idx_sql
        == "CREATE VECTOR INDEX idx_events_embedding ON analytics.events(embedding) OPTIONS(index_type = 'IVF', distance_type = 'COSINE')"
    )

    assert DefaultImpl.get_by_dialect(SyncBigQueryDialect()) is BigQueryAlembicImpl
    assert BigQueryAlembicImpl.transactional_ddl is False
    assert DefaultImpl.get_by_dialect(sp_dialect) is SpannerAlembicImpl
    spangres_dialect: Any = cast("Any", SyncSpangresDialect)()
    assert DefaultImpl.get_by_dialect(spangres_dialect) is SpangresAlembicImpl

    assert normalize_alchemy_url("bigquery://proj/dataset", is_async=True) == "bigquery+vtb_async://proj/dataset"
    assert normalize_alchemy_url("bigquery://proj/dataset", is_async=False) == "bigquery+vtb://proj/dataset"
    assert normalize_alchemy_url("spanner://proj/inst/db", is_async=True) == "spanner+vtb_async://proj/inst/db"
    assert normalize_alchemy_url("spangres://proj/inst/db", is_async=False) == "spangres+vtb://proj/inst/db"

    async_cfg = create_async_alchemy_config("bigquery://proj/dataset")
    sync_cfg = create_sync_alchemy_config("spanner://proj/inst/db")
    assert async_cfg.connection_string == "bigquery+vtb_async://proj/dataset"
    assert sync_cfg.connection_string == "spanner+vtb://proj/inst/db"


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
def test_spanner_alembic_impl_batches_ddl_in_exec_and_offline_sql() -> None:
    """Verify SpannerAlembicImpl._exec batches online DDL until emit_commit/DML and emits offline SQL."""
    batched_calls: list[list[str]] = []
    executed_dml: list[Any] = []

    class _RecordingSpannerClient(ClosableFakeSpannerClient):
        def update_ddl(self, statements: Sequence[str] | str) -> str:
            stmt_list = [statements] if isinstance(statements, str) else list(statements)
            batched_calls.append(stmt_list)
            return super().update_ddl(stmt_list)

    sp_driver = SyncSpannerDriver(
        SpannerConfig(
            project_id="core-proj",
            instance_id="prod-inst",
            database_id="music-db",
            endpoint="http://localhost:9010",
        ),
        client=_RecordingSpannerClient(),
    )

    class _FakeSAConnection:
        def __init__(self, driver_obj: Any) -> None:
            self.connection = SimpleNamespace(dbapi_connection=SimpleNamespace(driver=driver_obj))

        def execution_options(self, **_kw: Any) -> _FakeSAConnection:
            return self

        def execute(self, construct: Any, params: Any = None) -> None:
            executed_dml.append((str(construct), params))

    sp_dialect: Any = SyncSpannerDialect()
    fake_conn: Any = _FakeSAConnection(sp_driver)
    online_impl = SpannerAlembicImpl(sp_dialect, fake_conn, False, False, None, {})

    meta = MetaData()
    singers = Table("Singers", meta, Column("SingerId", Integer, primary_key=True))
    albums = Table("Albums", meta, Column("AlbumId", Integer, primary_key=True), Column("Title", String(64)))
    version_tbl = online_impl.version_table_impl(
        version_table="alembic_version",
        version_table_schema=None,
        version_table_pk=True,
    )

    online_impl._exec(CreateTable(singers))
    online_impl._exec(CreateTable(albums))
    assert len(online_impl._ddl_buffer) == 2
    assert batched_calls == []

    online_impl.emit_commit()
    assert not online_impl._ddl_buffer
    assert len(batched_calls) == 1
    assert len(batched_calls[0]) == 2
    assert "CREATE TABLE" in batched_calls[0][0]
    assert "Singers" in batched_calls[0][0]
    assert "Albums" in batched_calls[0][1]

    online_impl._exec(CreateTable(singers))
    assert len(online_impl._ddl_buffer) == 1
    online_impl._exec(insert(version_tbl).values(version_num="rev001"))
    assert not online_impl._ddl_buffer
    assert len(batched_calls) == 2
    assert len(executed_dml) == 1
    assert "alembic_version" in executed_dml[0][0]

    sql_buf = io.StringIO()
    offline_impl = SpannerAlembicImpl(sp_dialect, None, True, False, sql_buf, {})
    offline_impl._exec(CreateTable(singers))
    offline_impl.emit_commit()
    offline_sql = sql_buf.getvalue()
    assert not offline_impl._ddl_buffer
    assert "CREATE TABLE" in offline_sql
    assert "Singers" in offline_sql
    assert ";" in offline_sql
    assert "COMMIT;" in offline_sql


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.anyio
async def test_gcp_alchemy_configs_use_broker_pool_and_stripped_dialects_module() -> None:
    """Verify BigQuery/Spanner configs wire SyncBrokerPool/AsyncBrokerPool and dialects expose PEP 249 interfaces."""
    assert SyncBigQueryDialect.import_dbapi().paramstyle == "named"
    assert AsyncSpannerDialect.import_dbapi().paramstyle == "named"

    sync_broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    async_broker = AsyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    bq_engine = None
    sp_engine = None
    try:
        bq_cfg = create_sync_alchemy_config("bigquery://analytics-proj/ds", broker=sync_broker)
        sp_cfg = create_async_alchemy_config("spanner://core-proj/prod-inst/orders", broker=async_broker)
        assert isinstance(bq_cfg.engine_config.poolclass, type)
        assert issubclass(bq_cfg.engine_config.poolclass, SyncBrokerPool)
        assert isinstance(sp_cfg.engine_config.poolclass, type)
        assert issubclass(sp_cfg.engine_config.poolclass, AsyncBrokerPool)
        assert isinstance(bq_cfg.engine_config.connect_args, dict)
        assert bq_cfg.engine_config.connect_args["broker"] is sync_broker
        assert isinstance(sp_cfg.engine_config.connect_args, dict)
        assert sp_cfg.engine_config.connect_args["broker"] is async_broker
        bq_engine = bq_cfg.get_engine()
        sp_engine = sp_cfg.get_engine()
        assert isinstance(bq_engine.pool, SyncBrokerPool)
        assert isinstance(sp_engine.pool, AsyncBrokerPool)
        assert SyncBigQueryDialect().create_connect_args(bq_engine.url) == (
            [],
            {"url": "bigquery+vtb://analytics-proj/ds"},
        )
        assert AsyncSpannerDialect().create_connect_args(sp_engine.url) == (
            [],
            {"url": "spanner+vtb_async://core-proj/prod-inst/orders"},
        )
    finally:
        if bq_engine is not None:
            bq_engine.dispose()
        if sp_engine is not None:
            await sp_engine.dispose()
        sync_broker.close()
        await async_broker.close()


class _ProtocolFakeGCPCursor:
    """PEP 249 cursor backed by `_ProtocolFakeGCPDriver`."""

    def __init__(self, driver: _ProtocolFakeGCPDriver) -> None:
        self._driver = driver
        self.description: Any = None
        self.rowcount: int = -1
        self.lastrowid: Any = None
        self.arraysize: int = 1
        self._rows: list[tuple[Any, ...]] = []
        self._idx: int = 0

    def execute(self, sql: str, parameters: Any = ()) -> Any:
        stripped = sql.lstrip().upper()
        if stripped.startswith(("SELECT", "WITH", "SHOW")):
            rows, desc = self._driver.execute_with_description(sql, parameters)
            self._rows = list(rows)
            self._idx = 0
            self.description = desc
            self.rowcount = len(self._rows)
            return self
        self._rows = []
        self._idx = 0
        self.description = None
        self.rowcount = self._driver.execute(sql, parameters)
        return self

    def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> Any:
        total = 0
        for params in seq_of_params:
            total += self._driver.execute(sql, params)
        self._rows = []
        self._idx = 0
        self.description = None
        self.rowcount = total
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        count = self.arraysize if size is None else size
        out = self._rows[self._idx : self._idx + count]
        self._idx += len(out)
        return out

    def fetchall(self) -> list[tuple[Any, ...]]:
        out = self._rows[self._idx :]
        self._idx = len(self._rows)
        return out

    def close(self) -> None:
        self._rows = []
        self.description = None


class _AsyncProtocolFakeGCPCursor:
    """Async PEP 249 cursor backed by `_ProtocolFakeGCPCursor`."""

    def __init__(self, cursor: _ProtocolFakeGCPCursor) -> None:
        self._cursor = cursor

    @property
    def description(self) -> Any:
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount

    @property
    def lastrowid(self) -> Any:
        return self._cursor.lastrowid

    @property
    def arraysize(self) -> int:
        return self._cursor.arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._cursor.arraysize = value

    async def execute(self, sql: str, parameters: Any = ()) -> Any:
        self._cursor.execute(sql, parameters)
        return self

    async def executemany(self, sql: str, seq_of_params: Sequence[Any]) -> Any:
        self._cursor.executemany(sql, seq_of_params)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._cursor.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._cursor.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._cursor.fetchall()

    async def close(self) -> None:
        self._cursor.close()


class _ProtocolFakeGCPDriver:
    """Protocol-fake synchronous SQL driver for BigQuery, Spanner, and Spangres SQLAlchemy tests."""

    def __init__(self, *, version_string: str = "PostgreSQL 14.1 on spangres") -> None:
        self.queries: list[tuple[str, Any]] = []
        self.version_string = version_string
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> _ProtocolFakeGCPCursor:
        _ = kwargs
        return _ProtocolFakeGCPCursor(self)

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        lowered = sql.lower()
        if "pg_catalog.version" in lowered:
            return [(self.version_string,)], (("version", None, None, None, None, None, None),)
        if "current_schema" in lowered:
            return [("public",)], (("current_schema", None, None, None, None, None, None),)
        if "show transaction isolation level" in lowered:
            return [("serializable",)], (("transaction_isolation", None, None, None, None, None, None),)
        if "select 1" in lowered:
            return [(1,)], (("col_0", None, None, None, None, None, None),)
        return list(self.rows), (
            ("id", None, None, None, None, None, None),
            ("name", None, None, None, None, None, None),
        )

    def execute(self, sql: str, parameters: Any = ()) -> int:
        self.queries.append((sql, parameters))
        return 1

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


class _AsyncProtocolFakeGCPDriver:
    """Protocol-fake asynchronous SQL driver wrapping _ProtocolFakeGCPDriver."""

    def __init__(self, *, version_string: str = "PostgreSQL 14.1 on spangres") -> None:
        self.sync_delegate = _ProtocolFakeGCPDriver(version_string=version_string)

    def cursor(self, **kwargs: Any) -> _AsyncProtocolFakeGCPCursor:
        _ = kwargs
        return _AsyncProtocolFakeGCPCursor(self.sync_delegate.cursor())

    @property
    def queries(self) -> list[tuple[str, Any]]:
        return self.sync_delegate.queries

    async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        return self.sync_delegate.execute_with_description(sql, parameters)

    async def execute(self, sql: str, parameters: Any = ()) -> int:
        return self.sync_delegate.execute(sql, parameters)

    async def commit(self) -> None:
        self.sync_delegate.commit()

    async def rollback(self) -> None:
        self.sync_delegate.rollback()

    async def close(self) -> None:
        self.sync_delegate.close()


class _GCPProtocolError(Exception):
    """Test error carrying optional SQLSTATE, vendor code, or gRPC StatusCode-like code."""

    def __init__(self, message: str, *, sqlstate: str | None = None, code: Any = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.code = code


class _FakeGrpcStatusCode:
    """Stub mimicking grpc.StatusCode with a .name attribute."""

    def __init__(self, name: str) -> None:
        self.name = name


class _BrokenStrGCPError(Exception):
    """Exception whose __str__ fails to verify is_disconnect never raises."""

    def __str__(self) -> str:
        raise RuntimeError("broken string conversion")


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_bigquery_sqlalchemy21_compilation_and_execution(asynchronous: bool) -> None:
    """Verify BigQuery SQLAlchemy 2.1 compilation, identifier quoting, JSON serializers, and execution."""
    events = Table(
        "user-events",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String(64)),
    )

    if asynchronous:
        async_driver = _AsyncProtocolFakeGCPDriver()
        async_engine = create_async_engine(
            "bigquery+vtb_async://analytics-proj/warehouse",
            json_serializer=json.dumps,
            json_deserializer=json.loads,
            async_creator=lambda: AsyncDBAPIConnection(
                "bigquery+vtb_async://analytics-proj/warehouse",
                driver=async_driver,
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncBigQueryDialect)
            assert async_engine.dialect._json_serializer is json.dumps
            assert async_engine.dialect._json_deserializer is json.loads
            assert async_engine.dialect.identifier_preparer.quote_identifier("user-events") == "`user-events`"
            compiled = str(select(events).where(events.c.id == 1).compile(dialect=async_engine.dialect))
            assert "`user-events`" in compiled
            async with async_engine.connect() as aconn:
                rows = (await aconn.execute(select(events).where(events.c.id == 1))).fetchall()
                assert rows == [(1, "alpha")]
                assert async_engine.dialect.server_version_info is None
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(events).values(id=2, name="beta"))
            assert any("INSERT INTO `user-events`" in sql for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeGCPDriver()
    sync_engine = create_engine(
        "bigquery+vtb://analytics-proj/warehouse",
        json_serializer=json.dumps,
        json_deserializer=json.loads,
        creator=lambda: SyncDBAPIConnection(
            "bigquery+vtb://analytics-proj/warehouse",
            driver=sync_driver,
        ),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncBigQueryDialect)
        assert sync_engine.dialect._json_serializer is json.dumps
        assert sync_engine.dialect._json_deserializer is json.loads
        assert sync_engine.dialect.identifier_preparer.quote_identifier("user-events") == "`user-events`"
        compiled = str(select(events).where(events.c.id == 1).compile(dialect=sync_engine.dialect))
        assert "`user-events`" in compiled
        with sync_engine.connect() as conn:
            rows = conn.execute(select(events).where(events.c.id == 1)).fetchall()
            assert rows == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info is None
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(events).values(id=2, name="beta"))
        assert any("INSERT INTO `user-events`" in sql for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.parametrize(
    ("scheme", "dialect_cls", "expected_broker_base"),
    [
        ("bigquery+vtb", SyncBigQueryDialect, SyncBrokerPool),
        ("bigquery+vtb_async", AsyncBigQueryDialect, AsyncBrokerPool),
        ("spanner+vtb", SyncSpannerDialect, SyncBrokerPool),
        ("spanner+vtb_async", AsyncSpannerDialect, AsyncBrokerPool),
        ("spangres+vtb", SyncSpangresDialect, SyncBrokerPool),
        ("spangres+vtb_async", AsyncSpangresDialect, AsyncBrokerPool),
    ],
)
def test_bigquery_broker_query_selects_broker_pool_or_null_pool(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    expected_broker_base: type[SyncBrokerPool],
) -> None:
    """Verify GCP dialects default to NullPool and select SyncBrokerPool/AsyncBrokerPool on ?broker=true."""
    base_url = f"{scheme}://analytics-proj/warehouse"
    assert dialect_cls.get_pool_class(make_url(base_url)) is NullPool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    fake_broker = SyncSHMBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        for query_param in ("broker=true", "broker_pool=true"):
            bound_cls = dialect_cls.get_pool_class(make_url(f"{base_url}?{query_param}"))
            assert issubclass(bound_cls, expected_broker_base)
            assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{base_url}?broker=true"))
    finally:
        fake_broker.close()


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.anyio
@pytest.mark.parametrize(
    ("scheme_prefix", "asynchronous"),
    [
        ("spanner", False),
        ("spanner", True),
        ("spangres", False),
        ("spangres", True),
    ],
)
async def test_spanner_and_spangres_sqlalchemy21_execution_and_pool(
    scheme_prefix: str,
    asynchronous: bool,
) -> None:
    """Verify Spanner and Spangres SQLAlchemy 2.1 engines execute queries, ping, and use NullPool by default."""
    items = Table(
        "singers",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String(64)),
    )
    scheme = f"{scheme_prefix}+vtb_async" if asynchronous else f"{scheme_prefix}+vtb"
    dsn = f"{scheme}://core-proj/prod-inst/music-db"

    if asynchronous:
        async_driver = _AsyncProtocolFakeGCPDriver()
        async_engine = create_async_engine(
            dsn,
            async_creator=lambda: AsyncDBAPIConnection(dsn, driver=async_driver),
        )
        try:
            assert isinstance(async_engine.pool, NullPool)
            async with async_engine.connect() as aconn:
                rows = (await aconn.execute(select(items).where(items.c.id == 1))).fetchall()
                assert rows == [(1, "alpha")]
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(items).values(id=2, name="beta"))
            assert any("INSERT INTO singers" in sql for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeGCPDriver()
    sync_engine = create_engine(
        dsn,
        creator=lambda: SyncDBAPIConnection(dsn, driver=sync_driver),
    )
    try:
        assert isinstance(sync_engine.pool, NullPool)
        with sync_engine.connect() as conn:
            rows = conn.execute(select(items).where(items.c.id == 1)).fetchall()
            assert rows == [(1, "alpha")]
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            assert sync_engine.dialect.get_isolation_level(dbapi_conn) in {"AUTOCOMMIT", "SERIALIZABLE"}
            conn.execute(insert(items).values(id=2, name="beta"))
        assert any("INSERT INTO singers" in sql for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.anyio
async def test_spangres_rejects_twophase_and_spanner_is_disconnect() -> None:
    """Verify Spangres rejects two-phase commit loudly without emitting PREPARE TRANSACTION."""
    assert SyncSpangresDialect.supports_twophase is False
    assert AsyncSpangresDialect.supports_twophase is False

    sync_driver = _ProtocolFakeGCPDriver()
    sync_engine = create_engine(
        "spangres+vtb://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection(
            "spangres+vtb://core-proj/prod-inst/music-db",
            driver=sync_driver,
        ),
    )
    try:
        with sync_engine.connect() as conn, pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
            conn.begin_twophase()
        with sync_engine.connect() as conn:
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                conn.recover_twophase()
            for method_call in (
                lambda: sync_engine.dialect.do_begin_twophase(conn, "xid-1"),
                lambda: sync_engine.dialect.do_prepare_twophase(conn, "xid-1"),
                lambda: sync_engine.dialect.do_commit_twophase(conn, "xid-1"),
                lambda: sync_engine.dialect.do_rollback_twophase(conn, "xid-1"),
                lambda: sync_engine.dialect.do_recover_twophase(conn),
            ):
                with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                    method_call()
        assert not any("PREPARE TRANSACTION" in sql.upper() for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()

    async_driver = _AsyncProtocolFakeGCPDriver()
    async_engine = create_async_engine(
        "spangres+vtb_async://core-proj/prod-inst/music-db",
        async_creator=lambda: AsyncDBAPIConnection(
            "spangres+vtb_async://core-proj/prod-inst/music-db",
            driver=async_driver,
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                await aconn.run_sync(lambda sc: sc.begin_twophase())
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                await aconn.run_sync(lambda sc: sc.recover_twophase())
        assert not any("PREPARE TRANSACTION" in sql.upper() for sql, _ in async_driver.queries)
    finally:
        await async_engine.dispose()


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.parametrize(
    "dialect_cls",
    [
        SyncBigQueryDialect,
        AsyncBigQueryDialect,
        SyncSpannerDialect,
        AsyncSpannerDialect,
        SyncSpangresDialect,
        AsyncSpangresDialect,
    ],
)
@pytest.mark.parametrize(
    ("exc_factory", "closed", "expected"),
    [
        (lambda: _GCPProtocolError("socket lost", sqlstate="08006"), False, True),
        (lambda: _GCPProtocolError("comm link", sqlstate="08S01"), False, True),
        (lambda: _GCPProtocolError("admin shutdown", sqlstate="57P01"), False, True),
        (lambda: _GCPProtocolError("endpoint unavailable", code=14), False, True),
        (lambda: _GCPProtocolError("rpc failed", code=_FakeGrpcStatusCode("UNAVAILABLE")), False, True),
        (lambda: _GCPProtocolError("503 UNAVAILABLE: channel closed"), False, True),
        (lambda: _GCPProtocolError("connection reset by peer"), False, True),
        (lambda: _GCPProtocolError("generic query error"), True, True),
        (lambda: _GCPProtocolError("aborted", sqlstate="40001"), False, False),
        (lambda: _GCPProtocolError("duplicate key", sqlstate="23505"), False, False),
        (lambda: type("SerializationFailure", (Exception,), {})("concurrent update"), False, False),
        (_BrokenStrGCPError, False, False),
    ],
)
def test_gcp_dialects_is_disconnect_classification(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed: bool,
    expected: bool,
) -> None:
    """Verify BigQuery, Spanner, and Spangres dialects classify 08*, gRPC UNAVAILABLE, and non-disconnects."""

    class _ConnStub:
        def __init__(self, is_closed: bool) -> None:
            self.closed = is_closed

    dialect = dialect_cls()
    assert dialect.is_disconnect(exc_factory(), _ConnStub(closed)) is expected


@pytest.mark.skipif(not _HAS_SQLALCHEMY_GCP, reason="sqlalchemy GCP dialects require Python < 3.14")
@pytest.mark.parametrize(
    ("dialect_module_name", "missing_dep", "install_package"),
    [
        ("vertebra.extensions.sqlalchemy.dialects.bigquery", "sqlalchemy_bigquery", "sqlalchemy-bigquery"),
        ("vertebra.extensions.sqlalchemy.dialects.spanner", "google.cloud.sqlalchemy_spanner", "sqlalchemy-spanner"),
    ],
)
def test_bigquery_and_spanner_missing_dependency_raises(
    monkeypatch: pytest.MonkeyPatch,
    dialect_module_name: str,
    missing_dep: str,
    install_package: str,
) -> None:
    """Verify importing BigQuery or Spanner dialects without required base packages raises MissingDependencyError."""
    dialect_mod = importlib.import_module(dialect_module_name)
    monkeypatch.setitem(sys.modules, missing_dep, None)
    reset_dependency_cache(missing_dep)
    try:
        with pytest.raises(MissingDependencyError, match=install_package):
            importlib.reload(dialect_mod)
    finally:
        monkeypatch.undo()
        reset_dependency_cache(missing_dep)
        importlib.reload(dialect_mod)
