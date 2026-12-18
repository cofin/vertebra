"""Unit tests for BigQuery, Spanner, and Spangres SQLAlchemy 2.1 +vtb dialects and Alembic batching."""

import io
import json
import os
import subprocess
import sys
import textwrap
from collections.abc import Mapping, Sequence
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import quote

import pytest
from alembic.ddl import impl as alembic_ddl_impl
from alembic.ddl.impl import DefaultImpl
from sqlalchemy import (
    ARRAY,
    JSON,
    REAL,
    TIMESTAMP,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Double,
    Enum,
    Float,
    ForeignKey,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    Time,
    Unicode,
    UniqueConstraint,
    Uuid,
    bindparam,
    create_engine,
    delete,
    func,
    insert,
    literal,
    select,
    text,
    try_cast,
    update,
)
from sqlalchemy import Sequence as SASequence
from sqlalchemy import cast as sa_cast
from sqlalchemy import exc as sa_exc
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateIndex, CreateSequence, CreateTable, DropSequence, DropTable
from sqlalchemy.types import UserDefinedType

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
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy import (
    ALL_DIALECT_SCHEMES,
    DIALECT_DESCRIPTORS,
    AsyncBigQueryDialect,
    AsyncSpangresDialect,
    AsyncSpannerDialect,
    BigQueryAlembicImpl,
    BigQueryGeography,
    CreateVectorIndexOp,
    SpangresAlembicImpl,
    SpannerAlembicImpl,
    StructuredJSON,
    SyncBigQueryDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery import (
    BigQueryCompiler,
    BigQueryDDLCompiler,
    BigQueryExecutionContext,
    BigQueryIdentifierPreparer,
    BigQueryTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.spanner import (
    SpannerDDLCompiler,
    SpannerExecutionContext,
    SpannerIdentifierPreparer,
    SpannerSQLCompiler,
    SpannerTypeCompiler,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError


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


def test_sqlalchemy_vtb_dialects_types_and_alembic_batching() -> None:
    """Verify SQLAlchemy 2.1 +vtb dialects, Vector/StructuredJSON types, CreateVectorIndexOp, and SpannerAlembicImpl."""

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

    mjson = StructuredJSON()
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

        def execution_options(self, **_kw: Any) -> "_FakeSAConnection":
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


@pytest.mark.anyio
async def test_gcp_alchemy_configs_use_broker_pool_and_stripped_dialects_module() -> None:
    """Verify BigQuery/Spanner configs wire SyncBrokerPool/AsyncBrokerPool and dialects expose PEP 249 interfaces."""
    assert SyncBigQueryDialect.import_dbapi().paramstyle == "named"
    assert AsyncSpannerDialect.import_dbapi().paramstyle == "named"

    sync_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    async_broker = AsyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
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

    def __init__(self, driver: "_ProtocolFakeGCPDriver") -> None:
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

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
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


def test_bigquery_and_spanner_load_and_compile_without_third_party_dialects() -> None:
    """Verify BigQuery and Spanner dialect modules cold-import and compile in a subprocess with third-party packages blocked."""
    script = textwrap.dedent(
        """
        import sys

        sys.modules["sqlalchemy_bigquery"] = None
        sys.modules["sqlalchemy_bigquery.base"] = None
        sys.modules["google.cloud.sqlalchemy_spanner"] = None

        from sqlalchemy import Column, Integer, MetaData, String, Table, insert, select
        from sqlalchemy.engine.default import DefaultDialect
        from sqlalchemy.schema import CreateTable

        import vertebra.extensions.sqlalchemy.dialects.bigquery as bq_mod
        import vertebra.extensions.sqlalchemy.dialects.spanner as sp_mod

        bq_sync = bq_mod.SyncBigQueryDialect()
        bq_async = bq_mod.AsyncBigQueryDialect()
        sp_sync = sp_mod.SyncSpannerDialect()
        sp_async = sp_mod.AsyncSpannerDialect()

        assert issubclass(bq_mod.SyncBigQueryDialect, DefaultDialect)
        assert issubclass(bq_mod.AsyncBigQueryDialect, DefaultDialect)
        assert issubclass(sp_mod.SyncSpannerDialect, DefaultDialect)
        assert issubclass(sp_mod.AsyncSpannerDialect, DefaultDialect)

        assert sp_sync.supports_alter is True
        assert sp_sync.supports_sane_rowcount is False
        assert sp_sync.supports_sane_multi_rowcount is False
        assert sp_sync.supports_default_values is False
        assert sp_sync.supports_sequences is True
        assert sp_sync.sequences_optional is False
        assert sp_sync.supports_identity_columns is True
        assert sp_sync.supports_native_boolean is True
        assert sp_sync.supports_native_decimal is True
        assert sp_sync.supports_native_uuid is False
        assert sp_sync.supports_statement_cache is True
        assert sp_async.supports_statement_cache is True
        assert sp_sync.supports_native_enum is False
        assert sp_sync.postfetch_lastrowid is False
        assert sp_sync.insert_returning is True
        assert sp_sync.update_returning is True
        assert sp_sync.delete_returning is True
        assert sp_sync.supports_multivalues_insert is True
        assert sp_sync.use_insertmanyvalues is False
        assert sp_sync.paramstyle == "named"
        assert sp_sync.default_paramstyle == "named"
        assert sp_sync.positional is False

        for type_name in (
            "INT64",
            "FLOAT64",
            "FLOAT32",
            "BOOL",
            "STRING",
            "BYTES",
            "NUMERIC",
            "DATE",
            "TIMESTAMP",
            "JSON",
        ):
            assert type_name in sp_sync.ischema_names

        tbl = Table(
            "Documents",
            MetaData(),
            Column("doc_id", Integer, primary_key=True),
            Column("title", String(64)),
        )
        bq_compiled = select(tbl).where(tbl.c.doc_id == 1).compile(dialect=bq_sync)
        assert "FROM `Documents`" in bq_compiled.string
        assert "@doc_id_1" in bq_compiled.string

        sp_compiled = insert(tbl).values(doc_id=1, title="hi").returning(tbl.c.doc_id).compile(dialect=sp_sync)
        assert "THEN RETURN doc_id" in sp_compiled.string
        assert "@doc_id" in sp_compiled.string

        sp_ddl = str(CreateTable(tbl).compile(dialect=sp_sync))
        assert ") PRIMARY KEY (doc_id)" in sp_ddl
        assert bq_async.is_async is True
        assert sp_async.is_async is True
        """
    )
    subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True)


class _StructStub(UserDefinedType[Any]):
    """Test-only STRUCT type stub carrying named BigQuery subfields."""

    __visit_name__ = "STRUCT"

    def __init__(self, fields: Sequence[tuple[str, Any]]) -> None:
        self.fields = fields

    def get_col_spec(self, **kw: Any) -> str:
        _ = kw
        return "STRUCT<>"


@pytest.mark.parametrize("dialect_cls_name", ["sync", "async"])
def test_bigquery_dialect_uses_self_contained_compilers(dialect_cls_name: str) -> None:
    """Verify SyncBigQueryDialect and AsyncBigQueryDialect wire self-contained BigQuery compilers."""
    dialect = SyncBigQueryDialect() if dialect_cls_name == "sync" else AsyncBigQueryDialect()
    assert isinstance(dialect.identifier_preparer, BigQueryIdentifierPreparer)
    assert isinstance(dialect.type_compiler_instance, BigQueryTypeCompiler)
    assert dialect.statement_compiler is BigQueryCompiler
    assert dialect.ddl_compiler is BigQueryDDLCompiler
    assert dialect.execution_ctx_cls is BigQueryExecutionContext
    assert dialect.paramstyle == "named"
    assert dialect.postfetch_lastrowid is False


@pytest.mark.parametrize(
    ("raw_ident", "expected_quoted"),
    [
        ("embedding", "`embedding`"),
        ("user-events", "`user-events`"),
        ("col`name", "`col\\`name`"),
        ("a\\b", "`a\\\\b`"),
    ],
)
def test_bigquery_identifier_preparer_quoting_and_escaping(raw_ident: str, expected_quoted: str) -> None:
    """Verify BigQueryIdentifierPreparer backtick-quotes all identifiers and escapes backticks/backslashes."""
    dialect = SyncBigQueryDialect()
    preparer = dialect.identifier_preparer
    assert preparer.quote(raw_ident) == expected_quoted
    assert preparer.quote_identifier(raw_ident) == expected_quoted


@pytest.mark.parametrize(
    ("table_name", "schema_name", "expected_sql"),
    [
        ("user-events", None, "`user-events`"),
        ("events", "analytics", "`analytics`.`events`"),
        ("events", "my-proj.analytics", "`my-proj`.`analytics`.`events`"),
        ("analytics.events", None, "`analytics`.`events`"),
        ("my-proj.analytics.events", None, "`my-proj`.`analytics`.`events`"),
    ],
)
def test_bigquery_identifier_preparer_table_formatting(
    table_name: str,
    schema_name: str | None,
    expected_sql: str,
) -> None:
    """Verify dataset.table and project.dataset.table formatting alongside hyphenated table names."""
    dialect = SyncBigQueryDialect()
    tbl = Table(table_name, MetaData(), Column("id", Integer), schema=schema_name)
    assert dialect.identifier_preparer.format_table(tbl) == expected_sql


@pytest.mark.parametrize(
    ("bad_table_name", "bad_schema_name"),
    [
        ("bad\nname", None),
        ("a..b", None),
        ("a.b.c.d", None),
        ("tbl", "p.d.extra"),
    ],
)
def test_bigquery_identifier_preparer_rejects_invalid_identifiers(
    bad_table_name: str,
    bad_schema_name: str | None,
) -> None:
    """Verify BigQueryIdentifierPreparer rejects control characters and invalid dotted table/schema parts."""
    dialect = SyncBigQueryDialect()
    tbl = Table(bad_table_name, MetaData(), Column("id", Integer), schema=bad_schema_name)
    with pytest.raises(sa_exc.CompileError):
        dialect.identifier_preparer.format_table(tbl)


@pytest.mark.parametrize(
    ("sa_type", "expected_bq_type"),
    [
        (Integer(), "INT64"),
        (SmallInteger(), "INT64"),
        (BigInteger(), "INT64"),
        (Float(), "FLOAT64"),
        (Boolean(), "BOOL"),
        (String(), "STRING"),
        (Text(), "STRING"),
        (Unicode(), "STRING"),
        (Enum("a", "b"), "STRING"),
        (LargeBinary(), "BYTES"),
        (Numeric(), "NUMERIC"),
        (Numeric(40, 2), "BIGNUMERIC"),
        (Numeric(12, 10), "BIGNUMERIC"),
        (Date(), "DATE"),
        (DateTime(), "DATETIME"),
        (Time(), "TIME"),
        (TIMESTAMP(), "TIMESTAMP"),
        (JSON(), "JSON"),
        (BigQueryGeography(), "GEOGRAPHY"),
        (Uuid(), "STRING"),
        (ARRAY(Integer()), "ARRAY<INT64>"),
        (_StructStub([("user-id", Integer()), ("tag", String())]), "STRUCT<`user-id` INT64, `tag` STRING>"),
    ],
)
def test_bigquery_type_compiler_mappings(sa_type: Any, expected_bq_type: str) -> None:
    """Verify BigQueryTypeCompiler maps generic SQLAlchemy types to BigQuery Standard SQL types."""
    dialect = SyncBigQueryDialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_bq_type


def test_bigquery_compiler_crud_hyphenated_names_and_at_binds() -> None:
    """Verify SELECT, INSERT, UPDATE, and DELETE preserve hyphenated identifiers and normalized @name binds."""
    dialect = SyncBigQueryDialect()
    events = Table(
        "user-events",
        MetaData(),
        Column("event-id", Integer, primary_key=True),
        Column("event-name", String(64)),
    )

    sel = select(events).where(events.c["event-id"] == 7).compile(dialect=dialect)
    assert "FROM `user-events`" in sel.string
    assert "WHERE `user-events`.`event-id` = @event_id_1" in sel.string
    assert sel.params == {"event_id_1": 7}

    ins = insert(events).values({"event-id": 1, "event-name": "click"}).compile(dialect=dialect)
    assert ins.string == "INSERT INTO `user-events` (`event-id`, `event-name`) VALUES (@event_id, @event_name)"
    assert ins.params == {"event_id": 1, "event_name": "click"}
    assert ins.postfetch == []

    upd = update(events).where(events.c["event-id"] == 1).values({"event-name": "view"}).compile(dialect=dialect)
    assert (
        upd.string == "UPDATE `user-events` SET `event-name`=@event_name WHERE `user-events`.`event-id` = @event_id_1"
    )
    assert upd.params == {"event_name": "view", "event_id_1": 1}

    dlt = delete(events).where(events.c["event-id"] == 1).compile(dialect=dialect)
    assert dlt.string == "DELETE FROM `user-events` WHERE `user-events`.`event-id` = @event_id_1"
    assert dlt.params == {"event_id_1": 1}

    digit_bind = (
        select(events)
        .where(events.c["event-id"] == bindparam("1st-id", value=99))
        .where(events.c["event-name"] == bindparam("a-b", value="x"))
        .where(events.c["event-name"] == bindparam("a_b", value="y"))
        .compile(dialect=dialect)
    )
    assert "@_1st_id" in digit_bind.string
    assert digit_bind.params["_1st_id"] == 99
    assert len({k for k in digit_bind.params if k.startswith("a_b")}) == 2


def test_bigquery_compiler_sql_constructs_and_operators() -> None:
    """Verify JSON_QUERY/JSON_VALUE, ARRAY OFFSET, IN UNNEST/expanding IN, REGEXP_CONTAINS, MOD, SAFE_CAST, and LIMIT/OFFSET."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "metrics",
        MetaData(),
        Column("id", Integer),
        Column("name", String),
        Column("payload", JSON),
        Column("tags", ARRAY(String)),
    )

    json_obj_cached = select(tbl.c.payload["meta"]).compile(dialect=dialect)
    assert "JSON_QUERY(`metrics`.`payload`, __[POSTCOMPILE_" in json_obj_cached.string
    json_obj = select(tbl.c.payload["meta"]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`metrics`.`payload`, '$.meta')" in json_obj.string

    json_str = select(tbl.c.payload["meta"].as_string()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_VALUE(`metrics`.`payload`, '$.meta')" in json_str.string

    json_int = select(tbl.c.payload[("items", 0, "count")].as_integer()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "CAST(JSON_VALUE(`metrics`.`payload`, '$.items[0].count') AS INT64)" in json_int.string

    arr_sub = select(tbl.c.tags[0]).compile(dialect=dialect)
    assert "`metrics`.`tags`[OFFSET(@tags_1)]" in arr_sub.string
    assert arr_sub.params == {"tags_1": 0}

    in_unnest = (
        select(tbl.c.id).where(tbl.c.name.in_(bindparam("tag_list", type_=ARRAY(String)))).compile(dialect=dialect)
    )
    assert "`metrics`.`name` IN UNNEST(@tag_list)" in in_unnest.string

    in_expanded = (
        select(tbl.c.id)
        .where(tbl.c.id.in_([10, 20]))
        .compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    )
    assert "`metrics`.`id` IN (@id_1_1, @id_1_2)" in in_expanded.string
    assert in_expanded.params == {"id_1_1": 10, "id_1_2": 20}

    regex_stmt = select(tbl.c.id).where(tbl.c.name.regexp_match("^evt_")).compile(dialect=dialect)
    assert "REGEXP_CONTAINS(`metrics`.`name`, @name_1)" in regex_stmt.string
    assert regex_stmt.params == {"name_1": "^evt_"}

    not_regex_stmt = select(tbl.c.id).where(~tbl.c.name.regexp_match("^tmp_")).compile(dialect=dialect)
    assert "NOT REGEXP_CONTAINS(`metrics`.`name`, @name_1)" in not_regex_stmt.string

    misc_stmt = (
        select(
            (tbl.c.id % 5).label("bucket"),
            func.now().label("ts"),
            try_cast(tbl.c.name, Integer).label("parsed"),
        )
        .limit(25)
        .offset(50)
        .compile(dialect=dialect)
    )
    assert "MOD(`metrics`.`id`, @id_1)" in misc_stmt.string
    assert "CURRENT_TIMESTAMP()" in misc_stmt.string
    assert "SAFE_CAST(`metrics`.`name` AS INT64)" in misc_stmt.string
    assert "LIMIT @param_1 OFFSET @param_2" in misc_stmt.string
    assert misc_stmt.params["param_1"] == 25
    assert misc_stmt.params["param_2"] == 50

    offset_only = select(tbl.c.id).offset(10).compile(dialect=dialect)
    assert "LIMIT -1" not in offset_only.string
    assert "OFFSET @param_1" in offset_only.string


def test_bigquery_ddl_compiler_create_table_options_partitioning_and_constraints() -> None:
    """Verify BigQueryDDLCompiler emits BigQuery types, NOT NULL, OPTIONS, partitioning/clustering, and NOT ENFORCED constraints."""
    prev_bq_impl = alembic_ddl_impl._impls.get("bigquery")
    dialect = SyncBigQueryDialect()
    meta = MetaData()
    users = Table("users", meta, Column("id", Integer, primary_key=True))
    try:
        events = Table(
            "user-events",
            meta,
            Column("id", Integer, primary_key=True),
            Column("user_id", Integer, ForeignKey("users.id"), nullable=False),
            Column("score", Float, nullable=False),
            Column("active", Boolean),
            Column("label", String(64), comment="Display label"),
            Column("payload", LargeBinary),
            Column("amount", Numeric(12, 2)),
            Column("created_at", TIMESTAMP),
            Column("attrs", JSON),
            Column("vec", ARRAY(Integer)),
            UniqueConstraint("label", name="uq_label"),
            comment="Event store table",
            bigquery_time_partitioning={"field": "created_at", "type": "DAY", "expiration_ms": 172_800_000},
            bigquery_clustering=["user_id", "label"],
        )

        ddl_sql = str(CreateTable(events).compile(dialect=dialect))
        assert "CREATE TABLE `user-events`" in ddl_sql
        assert "`id` INT64 NOT NULL" in ddl_sql
        assert "AUTO_INCREMENT" not in ddl_sql
        assert "SERIAL" not in ddl_sql
        assert "`score` FLOAT64 NOT NULL" in ddl_sql
        assert "`active` BOOL" in ddl_sql
        assert "`label` STRING(64) OPTIONS(description='Display label')" in ddl_sql
        assert "`payload` BYTES" in ddl_sql
        assert "`amount` NUMERIC(12, 2)" in ddl_sql
        assert "`created_at` TIMESTAMP" in ddl_sql
        assert "`attrs` JSON" in ddl_sql
        assert "`vec` ARRAY<INT64>" in ddl_sql
        assert "PRIMARY KEY (`id`) NOT ENFORCED" in ddl_sql
        assert "FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) NOT ENFORCED" in ddl_sql
        assert "UNIQUE" not in ddl_sql
        assert "PARTITION BY TIMESTAMP_TRUNC(`created_at`, DAY)" in ddl_sql
        assert "CLUSTER BY `user_id`, `label`" in ddl_sql
        assert "partition_expiration_days=2" in ddl_sql
        assert "description='Event store table'" in ddl_sql

        ranged = Table(
            "ranged",
            MetaData(),
            Column("bucket", Integer, primary_key=True),
            bigquery_range_partitioning={"field": "bucket", "start": 0, "end": 100, "interval": 10},
        )
        ranged_ddl = str(CreateTable(ranged).compile(dialect=dialect))
        assert "PARTITION BY RANGE_BUCKET(`bucket`, GENERATE_ARRAY(0, 100, 10))" in ranged_ddl

        assert "DROP TABLE `users`" in str(DropTable(users).compile(dialect=dialect))
    finally:
        if prev_bq_impl is not None:
            alembic_ddl_impl._impls["bigquery"] = prev_bq_impl


def test_bigquery_execution_context_defaults_and_pre_exec() -> None:
    """Verify BigQueryExecutionContext evaluates column insert defaults and executes DML without lastrowid."""
    driver = _ProtocolFakeGCPDriver()
    engine = create_engine(
        "bigquery+vtb://analytics-proj/warehouse",
        creator=lambda: SyncDBAPIConnection(
            "bigquery+vtb://analytics-proj/warehouse",
            driver=driver,
        ),
    )
    try:
        events = Table(
            "user-events",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("status", String(32), default="pending"),
        )
        with engine.connect() as conn:
            result = conn.execute(insert(events).values(id=11))
            assert getattr(result, "lastrowid", None) is None
        assert len(driver.queries) == 1
        sql_text, params = driver.queries[0]
        assert sql_text == "INSERT INTO `user-events` (`id`, `status`) VALUES (@id, @status)"
        assert params == {"id": 11, "status": "pending"}
    finally:
        engine.dispose()


class _BigQueryReflectionFakeDriver(_ProtocolFakeGCPDriver):
    """Protocol-fake BigQuery driver serving INFORMATION_SCHEMA reflection queries."""

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        params = parameters if isinstance(parameters, dict) else {}
        upper = sql.upper()

        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            return [("reporting",), ("warehouse",)], (("schema_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.VIEWS" in upper:
            if "VIEW_DEFINITION" in upper:
                if params.get("view_name") == "active_events":
                    return [("SELECT id, label FROM warehouse.events",)], (
                        ("view_definition", None, None, None, None, None, None),
                    )
                return [], (("view_definition", None, None, None, None, None, None),)
            return [("active_events",)], (("table_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.TABLES" in upper:
            if "SELECT 1" in upper:
                exists = params.get("table_name") in {"events", "active_events", "users", "daily_summary"}
                return ([(1,)] if exists else []), (("col_0", None, None, None, None, None, None),)
            if "REPORTING.INFORMATION_SCHEMA.TABLES" in upper:
                return [("daily_summary",)], (("table_name", None, None, None, None, None, None),)
            return [("events",), ("users",)], (("table_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            cols_desc = (
                ("column_name", None, None, None, None, None, None),
                ("data_type", None, None, None, None, None, None),
                ("is_nullable", None, None, None, None, None, None),
                ("column_default", None, None, None, None, None, None),
            )
            if params.get("table_name") == "events":
                return [
                    ("id", "INT64", "NO", None),
                    ("score", "FLOAT64", "NO", None),
                    ("active", "BOOL", "YES", "TRUE"),
                    ("label", "STRING(64)", "YES", None),
                    ("payload", "BYTES(16)", "YES", None),
                    ("amount", "NUMERIC(12, 2)", "YES", None),
                    ("big_amount", "BIGNUMERIC(50, 10)", "YES", None),
                    ("event_date", "DATE", "YES", None),
                    ("event_dt", "DATETIME", "YES", None),
                    ("event_time", "TIME", "YES", None),
                    ("created_at", "TIMESTAMP", "NO", None),
                    ("attrs", "JSON", "YES", None),
                    ("geo", "GEOGRAPHY", "YES", None),
                    ("tags", "ARRAY<INT64>", "YES", None),
                ], cols_desc
            return [], cols_desc

        if "PRIMARY KEY" in upper:
            pk_desc = (
                ("constraint_name", None, None, None, None, None, None),
                ("column_name", None, None, None, None, None, None),
            )
            if params.get("table_name") == "events":
                return [("pk_events", "id")], pk_desc
            return [], pk_desc

        if "REFERENTIAL_CONSTRAINTS" in upper:
            fk_desc = (
                ("constraint_name", None, None, None, None, None, None),
                ("column_name", None, None, None, None, None, None),
                ("referred_schema", None, None, None, None, None, None),
                ("referred_table", None, None, None, None, None, None),
                ("referred_column", None, None, None, None, None, None),
            )
            if params.get("table_name") == "events":
                return [
                    ("fk_events_user", "user_id", "warehouse", "users", "id"),
                    ("fk_events_org", "org_id", "shared", "orgs", "id"),
                ], fk_desc
            return [], fk_desc

        if "INFORMATION_SCHEMA.SEARCH_INDEXES" in upper:
            idx_desc = (
                ("index_name", None, None, None, None, None, None),
                ("column_name", None, None, None, None, None, None),
            )
            if params.get("table_name") == "events":
                return [("idx_events_label", "label")], idx_desc
            return [], idx_desc

        if "INFORMATION_SCHEMA.TABLE_OPTIONS" in upper:
            opt_desc = (("option_value", None, None, None, None, None, None),)
            if params.get("table_name") == "events":
                return [('"Event store table"',)], opt_desc
            return [], opt_desc

        return super().execute_with_description(sql, parameters)


def test_bigquery_works_without_sqlalchemy_bigquery() -> None:
    """Verify BigQuery dialects and BigQueryAlembicImpl cold-import in a subprocess with sqlalchemy_bigquery blocked."""
    script = textwrap.dedent(
        r"""
        import sys

        sys.modules["sqlalchemy_bigquery"] = None
        sys.modules["sqlalchemy_bigquery.base"] = None

        from alembic.ddl.impl import DefaultImpl
        from sqlalchemy import ARRAY, JSON, TIMESTAMP, Column, Date, MetaData, String, Table, select
        from sqlalchemy.engine.default import DefaultDialect

        from vertebra.extensions.alchemy import create_async_alchemy_config, normalize_alchemy_url
        from vertebra.extensions.sqlalchemy import CreateVectorIndexOp, StructuredJSON, Vector
        import vertebra.extensions.sqlalchemy.alembic.impl as alembic_impl_mod
        import vertebra.extensions.sqlalchemy.dialects.bigquery as bq_mod

        sync_dialect = bq_mod.SyncBigQueryDialect()
        async_dialect = bq_mod.AsyncBigQueryDialect()

        assert issubclass(bq_mod.SyncBigQueryDialect, DefaultDialect)
        assert issubclass(bq_mod.AsyncBigQueryDialect, DefaultDialect)
        assert sync_dialect.supports_alter is True
        assert sync_dialect.supports_comments is True
        assert sync_dialect.inline_comments is True
        assert sync_dialect.supports_pk_autoincrement is False
        assert sync_dialect.supports_default_values is False
        assert sync_dialect.supports_empty_insert is False
        assert sync_dialect.supports_multivalues_insert is True
        assert sync_dialect.supports_sequences is False
        assert sync_dialect.supports_identity_columns is False
        assert sync_dialect.supports_native_boolean is True
        assert sync_dialect.supports_native_decimal is True
        assert sync_dialect.supports_native_jsonb is False
        assert sync_dialect.postfetch_lastrowid is False
        assert sync_dialect.insert_returning is False
        assert sync_dialect.update_returning is False
        assert sync_dialect.delete_returning is False
        assert sync_dialect.supports_statement_cache is True
        assert async_dialect.supports_statement_cache is True
        assert sync_dialect.paramstyle == "named"
        assert sync_dialect.default_paramstyle == "named"
        assert sync_dialect.positional is False

        for type_name in (
            "INT64",
            "FLOAT64",
            "BOOL",
            "STRING",
            "BYTES",
            "NUMERIC",
            "BIGNUMERIC",
            "DATE",
            "DATETIME",
            "TIME",
            "TIMESTAMP",
            "JSON",
            "GEOGRAPHY",
        ):
            assert type_name in sync_dialect.ischema_names

        assert String in sync_dialect.colspecs
        assert Date in sync_dialect.colspecs
        assert TIMESTAMP in sync_dialect.colspecs
        assert ARRAY in sync_dialect.colspecs
        assert JSON.JSONPathType in sync_dialect.colspecs

        assert DefaultImpl.get_by_dialect(sync_dialect) is alembic_impl_mod.BigQueryAlembicImpl
        assert alembic_impl_mod.BigQueryAlembicImpl.transactional_ddl is False

        vec32 = Vector(dimensions=768, precision="float32", column_name="embedding")
        assert vec32.get_col_spec(dialect_name="bigquery") == "ARRAY<FLOAT64>"
        assert StructuredJSON().get_col_spec(dialect_name="bigquery") == "JSON"
        bq_idx_sql = CreateVectorIndexOp(
            index_name="idx_events_embedding",
            table_name="analytics.events",
            column_name="embedding",
            metric="cosine",
        ).to_sql(dialect_name="bigquery")
        assert (
            bq_idx_sql
            == "CREATE VECTOR INDEX idx_events_embedding ON analytics.events(embedding) OPTIONS(index_type = 'IVF', distance_type = 'COSINE')"
        )
        assert normalize_alchemy_url("bigquery://proj/dataset", is_async=True) == "bigquery+vtb_async://proj/dataset"
        assert normalize_alchemy_url("bigquery://proj/dataset", is_async=False) == "bigquery+vtb://proj/dataset"
        assert (
            create_async_alchemy_config("bigquery://proj/dataset").connection_string
            == "bigquery+vtb_async://proj/dataset"
        )

        tbl = Table(
            "lit",
            MetaData(),
            Column("name", String(32)),
            Column("ts", TIMESTAMP),
        )
        compiled_lit = str(
            select(tbl).where(tbl.c.name == "a'b").compile(dialect=sync_dialect, compile_kwargs={"literal_binds": True})
        )
        assert "'a\\'b'" in compiled_lit
        """
    )
    subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True)


def test_bigquery_information_schema_reflection() -> None:
    """Verify SyncBigQueryDialect INFORMATION_SCHEMA reflection through sqlalchemy.inspect."""
    driver = _BigQueryReflectionFakeDriver()
    engine = create_engine(
        "bigquery+vtb://analytics-proj/warehouse",
        creator=lambda: SyncDBAPIConnection(
            "bigquery+vtb://analytics-proj/warehouse",
            driver=driver,
        ),
    )
    try:
        inspector = sa_inspect(engine)
        assert inspector.get_schema_names() == ["reporting", "warehouse"]
        assert any("`analytics-proj`.`region-us`.INFORMATION_SCHEMA.SCHEMATA" in sql for sql, _ in driver.queries)

        assert inspector.get_table_names() == ["events", "users"]
        assert any("`analytics-proj.warehouse.INFORMATION_SCHEMA.TABLES`" in sql for sql, _ in driver.queries)

        assert inspector.get_table_names(schema="reporting") == ["daily_summary"]
        assert any("`analytics-proj.reporting.INFORMATION_SCHEMA.TABLES`" in sql for sql, _ in driver.queries)

        assert inspector.get_table_names(schema="other-proj.reporting") == ["daily_summary"]
        assert any("`other-proj.reporting.INFORMATION_SCHEMA.TABLES`" in sql for sql, _ in driver.queries)

        assert inspector.get_view_names() == ["active_events"]
        assert inspector.get_view_definition("active_events") == "SELECT id, label FROM warehouse.events"
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_view_definition("missing_view")

        assert inspector.has_table("events") is True
        assert inspector.has_table("missing_table") is False

        columns = inspector.get_columns("events")
        col_map = {col["name"]: col for col in columns}
        assert len(columns) == 14
        assert isinstance(col_map["id"]["type"], BigInteger)
        assert col_map["id"]["nullable"] is False
        assert isinstance(col_map["score"]["type"], Float)
        assert isinstance(col_map["active"]["type"], Boolean)
        assert col_map["active"]["nullable"] is True
        assert col_map["active"]["default"] == "TRUE"
        assert isinstance(col_map["label"]["type"], String)
        assert col_map["label"]["type"].length == 64
        assert isinstance(col_map["payload"]["type"], LargeBinary)
        assert isinstance(col_map["amount"]["type"], Numeric)
        assert col_map["amount"]["type"].precision == 12
        assert col_map["amount"]["type"].scale == 2
        assert isinstance(col_map["big_amount"]["type"], Numeric)
        assert col_map["big_amount"]["type"].precision == 50
        assert col_map["big_amount"]["type"].scale == 10
        assert isinstance(col_map["event_date"]["type"], Date)
        assert isinstance(col_map["event_dt"]["type"], DateTime)
        assert isinstance(col_map["event_time"]["type"], Time)
        assert isinstance(col_map["created_at"]["type"], TIMESTAMP)
        assert isinstance(col_map["attrs"]["type"], JSON)
        assert isinstance(col_map["geo"]["type"], BigQueryGeography)
        assert isinstance(col_map["tags"]["type"], ARRAY)

        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_columns("missing_table")

        assert inspector.get_pk_constraint("events") == {"constrained_columns": ["id"], "name": "pk_events"}
        assert inspector.get_pk_constraint("users") == {"constrained_columns": [], "name": None}

        fks = inspector.get_foreign_keys("events")
        assert fks == [
            {
                "name": "fk_events_user",
                "constrained_columns": ["user_id"],
                "referred_schema": None,
                "referred_table": "users",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_events_org",
                "constrained_columns": ["org_id"],
                "referred_schema": "shared",
                "referred_table": "orgs",
                "referred_columns": ["id"],
            },
        ]

        assert inspector.get_indexes("events") == [
            {"name": "idx_events_label", "column_names": ["label"], "unique": False}
        ]
        assert inspector.get_table_comment("events") == {"text": "Event store table"}
        assert inspector.get_table_comment("users") == {"text": None}

        queries_before_constraints = len(driver.queries)
        assert inspector.get_unique_constraints("events") == []
        assert inspector.get_check_constraints("events") == []
        new_queries = driver.queries[queries_before_constraints:]
        assert all("UNIQUE" not in sql.upper() and "CHECK" not in sql.upper() for sql, _ in new_queries)
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_unique_constraints("missing_table")
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_check_constraints("missing_table")

        with engine.connect() as conn:
            engine.dialect.do_rollback(conn.connection)
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_async_bigquery_information_schema_reflection() -> None:
    """Verify AsyncBigQueryDialect reflection works through AsyncEngine.run_sync."""
    async_driver = _AsyncProtocolFakeGCPDriver()
    async_driver.sync_delegate = _BigQueryReflectionFakeDriver()
    async_engine = create_async_engine(
        "bigquery+vtb_async://analytics-proj/warehouse",
        async_creator=lambda: AsyncDBAPIConnection(
            "bigquery+vtb_async://analytics-proj/warehouse",
            driver=async_driver,
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            tables = await aconn.run_sync(lambda sc: sa_inspect(sc).get_table_names())
            assert tables == ["events", "users"]
    finally:
        await async_engine.dispose()


def _resolve_bigquery_live_url(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live or emulator BigQuery SQLAlchemy URL from environment variables."""
    env = os.environ if environ is None else environ
    conformance_dsn = env.get("VERTEBRA_CONFORMANCE_BIGQUERY_DSN", "").strip()
    if conformance_dsn:
        if conformance_dsn.startswith("bigquery://"):
            return "bigquery+vtb://" + conformance_dsn[len("bigquery://") :]
        if conformance_dsn.startswith("bq://"):
            return "bigquery+vtb://" + conformance_dsn[len("bq://") :]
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
        return f"bigquery+vtb://{path}?rest_endpoint={quote(endpoint, safe='')}"
    if env.get("VERTEBRA_LIVE_BIGQUERY") == "1" and env.get("VERTEBRA_BIGQUERY_PROJECT", "").strip():
        project = env["VERTEBRA_BIGQUERY_PROJECT"].strip()
        dataset = env.get("VERTEBRA_BIGQUERY_DATASET", "").strip()
        return f"bigquery+vtb://{project}/{dataset}" if dataset else f"bigquery+vtb://{project}"
    return None


def _resolve_spanner_live_url(environ: Mapping[str, str] | None = None) -> str | None:
    """Resolve the opt-in live or emulator Spanner SQLAlchemy URL from environment variables."""
    env = os.environ if environ is None else environ
    conformance_dsn = env.get("VERTEBRA_CONFORMANCE_SPANNER_DSN", "").strip()
    if conformance_dsn:
        if conformance_dsn.startswith("spanner://"):
            return "spanner+vtb://" + conformance_dsn[len("spanner://") :]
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
        return f"spanner+vtb://{project}/{instance}/{database}?endpoint={quote(endpoint, safe='')}"
    if (
        env.get("VERTEBRA_LIVE_SPANNER") == "1"
        and env.get("VERTEBRA_SPANNER_PROJECT", "").strip()
        and env.get("VERTEBRA_SPANNER_INSTANCE", "").strip()
        and env.get("VERTEBRA_SPANNER_DATABASE", "").strip()
    ):
        project = env["VERTEBRA_SPANNER_PROJECT"].strip()
        instance = env["VERTEBRA_SPANNER_INSTANCE"].strip()
        database = env["VERTEBRA_SPANNER_DATABASE"].strip()
        return f"spanner+vtb://{project}/{instance}/{database}"
    return None


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, None),
        ({"VERTEBRA_LIVE_BIGQUERY": "1"}, None),
        (
            {"VERTEBRA_LIVE_BIGQUERY": "1", "VERTEBRA_BIGQUERY_PROJECT": "proj", "VERTEBRA_BIGQUERY_DATASET": "ds"},
            "bigquery+vtb://proj/ds",
        ),
        (
            {
                "BIGQUERY_EMULATOR_HOST": "localhost:9050",
                "VERTEBRA_BIGQUERY_PROJECT": "emu",
                "VERTEBRA_BIGQUERY_DATASET": "d",
            },
            "bigquery+vtb://emu/d?rest_endpoint=http%3A%2F%2Flocalhost%3A9050",
        ),
        (
            {"VERTEBRA_CONFORMANCE_BIGQUERY_DSN": "bigquery://cfg-proj/cfg-ds"},
            "bigquery+vtb://cfg-proj/cfg-ds",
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
            "spanner+vtb://proj/inst/db",
        ),
        (
            {"SPANNER_EMULATOR_HOST": "localhost:9010"},
            "spanner+vtb://test-project/test-instance/test-database?endpoint=http%3A%2F%2Flocalhost%3A9010",
        ),
        (
            {"VERTEBRA_CONFORMANCE_SPANNER_DSN": "spanner://cfg-p/cfg-i/cfg-d"},
            "spanner+vtb://cfg-p/cfg-i/cfg-d",
        ),
    ],
)
def test_resolve_spanner_live_url(env: dict[str, str], expected: str | None) -> None:
    """Verify Spanner live URL resolver honors conformance DSN, emulator host, and live env vars."""
    assert _resolve_spanner_live_url(env) == expected


@pytest.mark.skipif(
    _resolve_bigquery_live_url() is None,
    reason=(
        "Live BigQuery integration test requires VERTEBRA_CONFORMANCE_BIGQUERY_DSN, "
        "BIGQUERY_EMULATOR_HOST, or VERTEBRA_LIVE_BIGQUERY=1 with VERTEBRA_BIGQUERY_PROJECT (Refs #403)"
    ),
)
def test_bigquery_live_roundtrip_and_reflection() -> None:
    """Verify live BigQuery round-trip execution and INFORMATION_SCHEMA reflection when opted in (Refs #403)."""
    dsn = _resolve_bigquery_live_url()
    assert dsn is not None
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        inspector = sa_inspect(engine)
        assert isinstance(inspector.get_schema_names(), list)
    finally:
        engine.dispose()


@pytest.mark.parametrize("dialect_cls_name", ["sync", "async"])
def test_spanner_dialect_uses_self_contained_compilers(dialect_cls_name: str) -> None:
    """Verify SyncSpannerDialect and AsyncSpannerDialect wire self-contained Spanner compilers."""
    dialect = SyncSpannerDialect() if dialect_cls_name == "sync" else AsyncSpannerDialect()
    assert isinstance(dialect.identifier_preparer, SpannerIdentifierPreparer)
    assert isinstance(dialect.type_compiler_instance, SpannerTypeCompiler)
    assert dialect.statement_compiler is SpannerSQLCompiler
    assert dialect.ddl_compiler is SpannerDDLCompiler
    assert dialect.execution_ctx_cls is SpannerExecutionContext
    assert dialect.paramstyle == "named"
    assert dialect.insert_returning is True
    assert dialect.update_returning is True
    assert dialect.delete_returning is True
    assert dialect.postfetch_lastrowid is False


@pytest.mark.parametrize(
    ("raw_ident", "expected_quoted"),
    [
        ("embedding", "embedding"),
        ("Documents", "`Documents`"),
        ("select", "`select`"),
        ("unnest", "`unnest`"),
        ("user-events", "`user-events`"),
        ("col`name", "`col\\`name`"),
        ("a\\b", "`a\\\\b`"),
    ],
)
def test_spanner_identifier_preparer_quoting_and_escaping(raw_ident: str, expected_quoted: str) -> None:
    """Verify SpannerIdentifierPreparer quotes reserved/mixed-case/special names with backticks and escapes."""
    dialect = SyncSpannerDialect()
    preparer = dialect.identifier_preparer
    assert isinstance(preparer, SpannerIdentifierPreparer)
    assert preparer.quote(raw_ident) == expected_quoted
    assert preparer.format_collation('"unicode"') == '"unicode"'
    assert preparer.format_collation("en_US") == "`en_US`"
    with pytest.raises(sa_exc.CompileError):
        preparer.quote("bad\nident")


@pytest.mark.parametrize(
    ("sa_type", "expected_spanner_type"),
    [
        (Integer(), "INT64"),
        (SmallInteger(), "INT64"),
        (BigInteger(), "INT64"),
        (Float(), "FLOAT64"),
        (Float(precision=53), "FLOAT64"),
        (Float(precision=24), "FLOAT32"),
        (REAL(), "FLOAT32"),
        (Double(), "FLOAT64"),
        (Boolean(), "BOOL"),
        (String(), "STRING(MAX)"),
        (String(64), "STRING(64)"),
        (Text(), "STRING(MAX)"),
        (Unicode(), "STRING(MAX)"),
        (Unicode(32), "STRING(32)"),
        (LargeBinary(), "BYTES(MAX)"),
        (LargeBinary(16), "BYTES(16)"),
        (Numeric(), "NUMERIC"),
        (Numeric(12, 2), "NUMERIC"),
        (Date(), "DATE"),
        (DateTime(), "TIMESTAMP"),
        (TIMESTAMP(), "TIMESTAMP"),
        (JSON(), "JSON"),
        (Uuid(), "STRING(36)"),
        (ARRAY(Integer()), "ARRAY<INT64>"),
        (ARRAY(String(16)), "ARRAY<STRING(16)>"),
    ],
)
def test_spanner_type_compiler_mappings(sa_type: Any, expected_spanner_type: str) -> None:
    """Verify SpannerTypeCompiler maps SQLAlchemy types to Cloud Spanner GoogleSQL types."""
    dialect = SyncSpannerDialect()
    assert dialect.type_compiler_instance.process(sa_type) == expected_spanner_type


def test_spanner_sql_compiler_binds_then_return_and_safe_where_true() -> None:
    """Verify SpannerSQLCompiler emits @param binds, THEN RETURN, safe WHERE true, and consistent table quoting."""
    dialect = SyncSpannerDialect()
    docs = Table(
        "Documents",
        MetaData(),
        Column("doc_id", Integer, primary_key=True),
        Column("event-name", String(64)),
        Column("embedding", Vector(dimensions=768, precision="float32")),
    )

    sel = select(docs).where(docs.c["event-name"] == "click").compile(dialect=dialect)
    assert "FROM `Documents`" in sel.string
    assert "WHERE `Documents`.`event-name` = @event_name_1" in sel.string
    assert sel.params == {"event_name_1": "click"}

    ins_ret = (
        insert(docs)
        .values({"doc_id": 1, "event-name": "click"})
        .returning(docs.c.doc_id, docs.c["event-name"])
        .compile(dialect=dialect)
    )
    assert (
        ins_ret.string
        == "INSERT INTO `Documents` (doc_id, `event-name`) VALUES (@doc_id, @event_name) THEN RETURN doc_id, `event-name`"
    )
    assert ins_ret.params == {"doc_id": 1, "event_name": "click"}

    upd_where = (
        update(docs)
        .where(docs.c.doc_id == 1)
        .values({"event-name": "view"})
        .returning(docs.c["event-name"])
        .compile(dialect=dialect)
    )
    assert (
        upd_where.string
        == "UPDATE `Documents` SET `event-name`=@event_name WHERE `Documents`.doc_id = @doc_id_1 THEN RETURN `event-name`"
    )
    assert upd_where.params == {"event_name": "view", "doc_id_1": 1}

    upd_all = update(docs).values({"event-name": "all"}).compile(dialect=dialect)
    assert upd_all.string == "UPDATE `Documents` SET `event-name`=@event_name WHERE true"
    assert upd_all.params == {"event_name": "all"}

    dlt_where = delete(docs).where(docs.c.doc_id == 2).returning(docs.c.doc_id).compile(dialect=dialect)
    assert dlt_where.string == "DELETE FROM `Documents` WHERE `Documents`.doc_id = @doc_id_1 THEN RETURN doc_id"
    assert dlt_where.params == {"doc_id_1": 2}

    dlt_all = delete(docs).compile(dialect=dialect)
    assert dlt_all.string == "DELETE FROM `Documents` WHERE true"

    digit_bind = select(docs).where(docs.c.doc_id == bindparam("1st-id", value=42)).compile(dialect=dialect)
    assert "@_1st_id" in digit_bind.string
    assert digit_bind.params == {"_1st_id": 42}


def test_spanner_sql_compiler_json_sequence_limit_and_operators() -> None:
    """Verify JSON_QUERY/JSON_VALUE, GET_NEXT_SEQUENCE_VALUE, LIMIT/OFFSET, CURRENT_TIMESTAMP(), and GoogleSQL ops."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "metrics",
        MetaData(),
        Column("id", Integer),
        Column("name", String(64)),
        Column("payload", JSON),
        Column("tags", ARRAY(String(32))),
    )
    seq = SASequence("order_seq")

    json_obj_cached = select(tbl.c.payload["meta"]).compile(dialect=dialect)
    json_obj_other_cached = select(tbl.c.payload["other"]).compile(dialect=dialect)
    assert "JSON_QUERY(metrics.payload, __[POSTCOMPILE_" in json_obj_cached.string
    assert json_obj_cached.string == json_obj_other_cached.string

    json_obj = select(tbl.c.payload["meta"]).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_QUERY(metrics.payload, '$.meta')" in json_obj.string

    json_str = select(tbl.c.payload["meta"].as_string()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_VALUE(metrics.payload, '$.meta')" in json_str.string

    json_idx = select(tbl.c.payload[0]).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "JSON_QUERY(metrics.payload, '$[0]')" in json_idx.string

    json_int = select(tbl.c.payload[("items", 0, "count")].as_integer()).compile(
        dialect=dialect,
        compile_kwargs={"render_postcompile": True},
    )
    assert "CAST(JSON_VALUE(metrics.payload, '$.items[0].count') AS INT64)" in json_int.string

    seq_sql = str(select(seq.next_value()).compile(dialect=dialect))
    assert "GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq)" in seq_sql

    ins_seq = insert(tbl).values(id=seq.next_value(), name="x").compile(dialect=dialect)
    assert "VALUES (GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq), @name)" in ins_seq.string

    arr_sub = select(tbl.c.tags[0]).compile(dialect=dialect)
    assert "metrics.tags[OFFSET(@tags_1)]" in arr_sub.string
    assert arr_sub.params == {"tags_1": 0}

    in_unnest = (
        select(tbl.c.id).where(tbl.c.name.in_(bindparam("tag_list", type_=ARRAY(String)))).compile(dialect=dialect)
    )
    assert "metrics.name IN UNNEST(@tag_list)" in in_unnest.string

    misc = (
        select(
            (tbl.c.id % 5).label("bucket"),
            func.now().label("ts"),
            try_cast(tbl.c.name, Integer).label("parsed"),
        )
        .where(tbl.c.name.regexp_match("^evt_"))
        .limit(10)
        .offset(20)
        .compile(dialect=dialect)
    )
    assert "MOD(metrics.id, @id_1)" in misc.string
    assert "CURRENT_TIMESTAMP()" in misc.string
    assert "SAFE_CAST(metrics.name AS INT64)" in misc.string
    assert "REGEXP_CONTAINS(metrics.name, @name_1)" in misc.string
    assert "LIMIT @param_1 OFFSET @param_2" in misc.string

    offset_only = select(tbl.c.id).offset(5).compile(dialect=dialect)
    assert "LIMIT 9223372036854775807 OFFSET @param_1" in offset_only.string


def test_spanner_ddl_compiler_tables_interleave_indexes_and_sequences() -> None:
    """Verify SpannerDDLCompiler emits out-of-line PKs, INTERLEAVE IN PARENT, OPTIONS, INDEX STORING, and SEQUENCE."""
    dialect = SyncSpannerDialect()
    meta = MetaData()
    singers = Table(
        "Singers",
        meta,
        Column("SingerId", Integer, Identity(start=100), primary_key=True),
        Column("Name", String(), nullable=False),
        Column("Bio", Text()),
        Column("Avatar", LargeBinary()),
        Column(
            "UpdatedAt",
            TIMESTAMP,
            spanner_allow_commit_timestamp=True,
            server_default=text("PENDING_COMMIT_TIMESTAMP()"),
        ),
    )
    singers_ddl = str(CreateTable(singers).compile(dialect=dialect))
    assert (
        "`SingerId` INT64 NOT NULL GENERATED BY DEFAULT AS IDENTITY (BIT_REVERSED_POSITIVE START COUNTER WITH 100)"
        in singers_ddl
    )
    assert "`Name` STRING(MAX) NOT NULL" in singers_ddl
    assert "`Bio` STRING(MAX)" in singers_ddl
    assert "`Avatar` BYTES(MAX)" in singers_ddl
    assert (
        "`UpdatedAt` TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP()) OPTIONS (allow_commit_timestamp=true)"
        in singers_ddl
    )
    assert ") PRIMARY KEY (`SingerId`)" in singers_ddl

    albums = Table(
        "Albums",
        meta,
        Column("SingerId", Integer, ForeignKey("Singers.SingerId", ondelete="CASCADE"), primary_key=True),
        Column("AlbumId", Integer, primary_key=True),
        Column("Title", String(128)),
        Column("Rating", Float(precision=24)),
        CheckConstraint("AlbumId > 0", name="ck_album_pos"),
        spanner_interleave_in="Singers",
        spanner_interleave_on_delete_cascade=True,
    )
    albums_ddl = str(CreateTable(albums).compile(dialect=dialect))
    assert "FOREIGN KEY(`SingerId`) REFERENCES `Singers` (`SingerId`) ON DELETE CASCADE" in albums_ddl
    assert ") PRIMARY KEY (`SingerId`, `AlbumId`),\n  INTERLEAVE IN PARENT `Singers` ON DELETE CASCADE" in albums_ddl
    assert "`Rating` FLOAT32" in albums_ddl

    albums_no_action = Table(
        "AlbumTracks",
        meta,
        Column("SingerId", Integer, primary_key=True),
        Column("TrackId", Integer, primary_key=True),
        spanner_interleave_in=singers,
        spanner_interleave_on_delete="NO ACTION",
    )
    tracks_ddl = str(CreateTable(albums_no_action).compile(dialect=dialect))
    assert "INTERLEAVE IN PARENT `Singers` ON DELETE NO ACTION" in tracks_ddl

    null_filtered_idx = Index(
        "idx_albums_title",
        albums.c.Title,
        unique=True,
        spanner_null_filtered=True,
        spanner_storing=[albums.c.Rating],
    )
    idx_sql = str(CreateIndex(null_filtered_idx).compile(dialect=dialect))
    assert idx_sql == "CREATE UNIQUE NULL_FILTERED INDEX idx_albums_title ON `Albums` (`Title`) STORING (`Rating`)"

    seq = SASequence("album_seq", start=50)
    assert (
        str(CreateSequence(seq).compile(dialect=dialect))
        == "CREATE SEQUENCE album_seq OPTIONS (sequence_kind = 'bit_reversed_positive', start_with_counter = 50)"
    )
    assert str(DropSequence(seq).compile(dialect=dialect)) == "DROP SEQUENCE album_seq"


def test_spanner_execution_context_fire_sequence_and_pre_exec() -> None:
    """Verify SpannerExecutionContext executes fire_sequence and forwards execution options in pre_exec."""

    class _SpannerSeqFakeCursor(_ProtocolFakeGCPCursor):
        def __init__(self, driver: "_SpannerSeqFakeDriver") -> None:
            super().__init__(driver)
            self._seq_driver = driver
            self.request_tag: str | None = None
            self.timeout: float | None = None

        def execute(self, sql: str, parameters: Any = ()) -> Any:
            self._seq_driver.cursor_options.append((self.request_tag, self.timeout))
            if "THEN RETURN" in sql.upper():
                rows, desc = self._driver.execute_with_description(sql, parameters)
                self._rows = list(rows)
                self._idx = 0
                self.description = desc
                self.rowcount = len(self._rows)
                return self
            return super().execute(sql, parameters)

    class _SpannerSeqFakeDriver(_ProtocolFakeGCPDriver):
        def __init__(self) -> None:
            super().__init__()
            self.cursor_options: list[tuple[str | None, float | None]] = []

        def cursor(self, **kwargs: Any) -> _SpannerSeqFakeCursor:
            _ = kwargs
            return _SpannerSeqFakeCursor(self)

        def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            upper = sql.upper()
            if "GET_NEXT_SEQUENCE_VALUE" in upper or "THEN RETURN" in upper:
                self.queries.append((sql, parameters))
                return [(7001,)], (("SingerId", None, None, None, None, None, None),)
            return super().execute_with_description(sql, parameters)

    driver = _SpannerSeqFakeDriver()
    engine = create_engine(
        "spanner+vtb://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection(
            "spanner+vtb://core-proj/prod-inst/music-db",
            driver=driver,
        ),
    )
    try:
        seq = SASequence("singer_seq")
        singers = Table(
            "Singers",
            MetaData(),
            Column("SingerId", Integer, seq, primary_key=True),
            Column("Status", String(32), default="active"),
        )
        with engine.connect() as conn:
            next_val = conn.scalar(seq)
            assert next_val == 7001
            result = conn.execute(insert(singers).values().execution_options(request_tag="seed-singer", timeout=5.0))
            assert result.inserted_primary_key == (7001,)
        assert any(sql == "SELECT GET_NEXT_SEQUENCE_VALUE(SEQUENCE singer_seq)" for sql, _ in driver.queries)
        assert any(
            "INSERT INTO `Singers` (`SingerId`, `Status`) VALUES (GET_NEXT_SEQUENCE_VALUE(SEQUENCE singer_seq), @Status) THEN RETURN `SingerId`"
            in sql
            and params == {"Status": "active"}
            for sql, params in driver.queries
        )
        assert ("seed-singer", 5.0) in driver.cursor_options
    finally:
        engine.dispose()


class _SpannerReflectionFakeDriver(_ProtocolFakeGCPDriver):
    """Protocol-fake Spanner GoogleSQL driver serving INFORMATION_SCHEMA reflection queries."""

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        params = parameters if isinstance(parameters, dict) else {}
        upper = sql.upper()

        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            return [("",), ("analytics",)], (("schema_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.VIEWS" in upper:
            if "VIEW_DEFINITION" in upper:
                if params.get("view_name") == "active_singers":
                    return [("SELECT SingerId, Name FROM Singers",)], (
                        ("view_definition", None, None, None, None, None, None),
                    )
                return [], (("view_definition", None, None, None, None, None, None),)
            return [("active_singers",)], (("table_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.TABLES" in upper:
            if "SELECT 1" in upper:
                exists = params.get("table_name") in {"Singers", "Albums", "active_singers", "AuditLog"}
                return ([(1,)] if exists else []), (("col_0", None, None, None, None, None, None),)
            if params.get("schema_name") == "analytics":
                return [("AuditLog",)], (("table_name", None, None, None, None, None, None),)
            return [("Albums",), ("Singers",)], (("table_name", None, None, None, None, None, None),)

        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            cols_desc = (
                ("column_name", None, None, None, None, None, None),
                ("spanner_type", None, None, None, None, None, None),
                ("is_nullable", None, None, None, None, None, None),
                ("column_default", None, None, None, None, None, None),
                ("is_generated", None, None, None, None, None, None),
                ("generation_expression", None, None, None, None, None, None),
                ("is_identity", None, None, None, None, None, None),
            )
            if params.get("table_name") == "Singers":
                return [
                    ("SingerId", "INT64", "NO", None, "NEVER", None, "YES"),
                    ("Score", "FLOAT64", "YES", None, "NEVER", None, "NO"),
                    ("Rating", "FLOAT32", "YES", None, "NEVER", None, "NO"),
                    ("Active", "BOOL", "NO", "true", "NEVER", None, "NO"),
                    ("Name", "STRING(64)", "NO", None, "NEVER", None, "NO"),
                    ("Bio", "STRING(MAX)", "YES", None, "NEVER", None, "NO"),
                    ("Avatar", "BYTES(16)", "YES", None, "NEVER", None, "NO"),
                    ("BlobData", "BYTES(MAX)", "YES", None, "NEVER", None, "NO"),
                    ("Balance", "NUMERIC", "YES", None, "NEVER", None, "NO"),
                    ("BirthDate", "DATE", "YES", None, "NEVER", None, "NO"),
                    ("UpdatedAt", "TIMESTAMP", "YES", None, "NEVER", None, "NO"),
                    ("Meta", "JSON", "YES", None, "NEVER", None, "NO"),
                    ("Tags", "ARRAY<INT64>", "YES", None, "NEVER", None, "NO"),
                    ("Embedding", "ARRAY<FLOAT32>(vector_length=>768)", "YES", None, "NEVER", None, "NO"),
                    ("FullLabel", "STRING(MAX)", "YES", None, "ALWAYS", "CONCAT(Name, '!')", "NO"),
                ], cols_desc
            return [], cols_desc

        if "INFORMATION_SCHEMA.INDEX_COLUMNS" in upper and "PRIMARY_KEY" in upper and "INDEXES" not in upper:
            pk_desc = (("column_name", None, None, None, None, None, None),)
            if params.get("table_name") == "Albums":
                return [("SingerId",), ("AlbumId",)], pk_desc
            if params.get("table_name") == "Singers":
                return [("SingerId",)], pk_desc
            return [], pk_desc

        if "REFERENTIAL_CONSTRAINTS" in upper:
            fk_desc = (
                ("constraint_name", None, None, None, None, None, None),
                ("column_name", None, None, None, None, None, None),
                ("referred_schema", None, None, None, None, None, None),
                ("referred_table", None, None, None, None, None, None),
                ("referred_column", None, None, None, None, None, None),
                ("delete_rule", None, None, None, None, None, None),
            )
            if params.get("table_name") == "Albums":
                return [
                    ("fk_albums_singer", "SingerId", "", "Singers", "SingerId", "CASCADE"),
                    ("fk_albums_org", "OrgId", "analytics", "Orgs", "OrgId", "NO ACTION"),
                ], fk_desc
            return [], fk_desc

        if "INFORMATION_SCHEMA.INDEXES" in upper:
            idx_desc = (
                ("index_name", None, None, None, None, None, None),
                ("is_unique", None, None, None, None, None, None),
                ("is_null_filtered", None, None, None, None, None, None),
                ("column_name", None, None, None, None, None, None),
                ("ordinal_position", None, None, None, None, None, None),
                ("column_ordering", None, None, None, None, None, None),
            )
            if params.get("table_name") == "Albums":
                return [
                    ("idx_albums_title", True, True, "Title", 1, "ASC"),
                    ("idx_albums_title", True, True, "Rating", None, None),
                ], idx_desc
            return [], idx_desc

        if "INFORMATION_SCHEMA.SEQUENCES" in upper:
            if "SELECT 1" in upper:
                exists = params.get("sequence_name") == "singer_seq"
                return ([(1,)] if exists else []), (("col_0", None, None, None, None, None, None),)
            return [("album_seq",), ("singer_seq",)], (("name", None, None, None, None, None, None),)

        return super().execute_with_description(sql, parameters)


def test_spanner_information_schema_reflection() -> None:
    """Verify SyncSpannerDialect INFORMATION_SCHEMA reflection and empty default schema."""
    driver = _SpannerReflectionFakeDriver()
    engine = create_engine(
        "spanner+vtb://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection(
            "spanner+vtb://core-proj/prod-inst/music-db",
            driver=driver,
        ),
    )
    try:
        inspector = sa_inspect(engine)
        assert inspector.default_schema_name == ""
        assert not any("current_schema" in sql.lower() for sql, _ in driver.queries)

        assert inspector.get_schema_names() == ["", "analytics"]
        assert inspector.get_table_names() == ["Albums", "Singers"]
        assert inspector.get_table_names(schema="analytics") == ["AuditLog"]

        assert inspector.get_view_names() == ["active_singers"]
        assert inspector.get_view_definition("active_singers") == "SELECT SingerId, Name FROM Singers"
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_view_definition("missing_view")

        assert inspector.has_table("Singers") is True
        assert inspector.has_table("missing_table") is False

        columns = inspector.get_columns("Singers")
        col_map = {col["name"]: col for col in columns}
        assert len(columns) == 15
        assert isinstance(col_map["SingerId"]["type"], BigInteger)
        assert col_map["SingerId"]["nullable"] is False
        assert col_map["SingerId"].get("autoincrement") is True
        assert isinstance(col_map["Score"]["type"], Float)
        assert isinstance(col_map["Rating"]["type"], REAL)
        assert isinstance(col_map["Active"]["type"], Boolean)
        assert col_map["Active"]["default"] == "true"
        assert isinstance(col_map["Name"]["type"], String)
        assert col_map["Name"]["type"].length == 64
        assert isinstance(col_map["Bio"]["type"], String)
        assert col_map["Bio"]["type"].length is None
        assert isinstance(col_map["Avatar"]["type"], LargeBinary)
        assert col_map["Avatar"]["type"].length == 16
        assert isinstance(col_map["BlobData"]["type"], LargeBinary)
        assert col_map["BlobData"]["type"].length is None
        assert isinstance(col_map["Balance"]["type"], Numeric)
        assert isinstance(col_map["BirthDate"]["type"], Date)
        assert isinstance(col_map["UpdatedAt"]["type"], TIMESTAMP)
        assert isinstance(col_map["Meta"]["type"], JSON)
        assert isinstance(col_map["Tags"]["type"], ARRAY)
        assert isinstance(col_map["Embedding"]["type"], ARRAY)
        assert col_map["FullLabel"].get("computed") == {"sqltext": "CONCAT(Name, '!')", "persisted": True}

        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_columns("missing_table")

        assert inspector.get_pk_constraint("Albums") == {
            "constrained_columns": ["SingerId", "AlbumId"],
            "name": "PRIMARY_KEY",
        }
        assert inspector.get_pk_constraint("AuditLog") == {"constrained_columns": [], "name": None}
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_pk_constraint("missing_table")

        fks = inspector.get_foreign_keys("Albums")
        assert fks == [
            {
                "name": "fk_albums_singer",
                "constrained_columns": ["SingerId"],
                "referred_schema": None,
                "referred_table": "Singers",
                "referred_columns": ["SingerId"],
                "options": {"ondelete": "CASCADE"},
            },
            {
                "name": "fk_albums_org",
                "constrained_columns": ["OrgId"],
                "referred_schema": "analytics",
                "referred_table": "Orgs",
                "referred_columns": ["OrgId"],
            },
        ]
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_foreign_keys("missing_table")

        indexes = inspector.get_indexes("Albums")
        assert indexes == [
            {
                "name": "idx_albums_title",
                "column_names": ["Title"],
                "unique": True,
                "include_columns": ["Rating"],
                "dialect_options": {
                    "spanner_null_filtered": True,
                    "spanner_storing": ["Rating"],
                },
            }
        ]
        assert any(
            "INFORMATION_SCHEMA.INDEXES" in sql and "COALESCE(idx.spanner_is_managed, FALSE) = FALSE" in sql
            for sql, _ in driver.queries
        )
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_indexes("missing_table")

        assert inspector.get_unique_constraints("Albums") == []
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_unique_constraints("missing_table")

        assert inspector.get_sequence_names() == ["album_seq", "singer_seq"]
        assert inspector.has_sequence("singer_seq") is True
        assert inspector.has_sequence("missing_seq") is False

        assert engine.dialect.server_version_info is None
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_async_spanner_information_schema_reflection() -> None:
    """Verify AsyncSpannerDialect reflection works through AsyncEngine.run_sync."""
    async_driver = _AsyncProtocolFakeGCPDriver()
    async_driver.sync_delegate = _SpannerReflectionFakeDriver()
    async_engine = create_async_engine(
        "spanner+vtb_async://core-proj/prod-inst/music-db",
        async_creator=lambda: AsyncDBAPIConnection(
            "spanner+vtb_async://core-proj/prod-inst/music-db",
            driver=async_driver,
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            tables = await aconn.run_sync(lambda sc: sa_inspect(sc).get_table_names())
            assert tables == ["Albums", "Singers"]
            sequences = await aconn.run_sync(lambda sc: sa_inspect(sc).get_sequence_names())
            assert sequences == ["album_seq", "singer_seq"]
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize(
    ("level", "expected_autocommit"),
    [
        ("AUTOCOMMIT", True),
        ("SERIALIZABLE", False),
        ("REPEATABLE READ", False),
    ],
)
def test_spanner_isolation_levels(level: str, expected_autocommit: bool) -> None:
    """Verify Spanner dialect isolation-level enumeration, application, and invalid-level rejection."""
    dialect = SyncSpannerDialect()
    conn_stub = SimpleNamespace(autocommit=False, isolation_level=None)
    assert dialect.get_isolation_level_values(conn_stub) == ("AUTOCOMMIT", "SERIALIZABLE", "REPEATABLE READ")

    dialect.set_isolation_level(conn_stub, level)
    assert dialect.detect_autocommit_setting(conn_stub) is expected_autocommit
    assert dialect.get_isolation_level(conn_stub) == level

    with pytest.raises(sa_exc.ArgumentError, match="Invalid Cloud Spanner isolation level"):
        dialect.set_isolation_level(conn_stub, "READ UNCOMMITTED")


def test_spanner_isolation_levels_slotted_dbapi_connection() -> None:
    """Verify Spanner isolation levels persist and clear cleanly on slotted SyncDBAPIConnection objects."""
    dialect = SyncSpannerDialect()
    driver = _ProtocolFakeGCPDriver()
    conn = SyncDBAPIConnection("spanner+vtb://core-proj/prod-inst/music-db", driver=driver)
    assert not hasattr(conn, "__dict__")
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"

    dialect.set_isolation_level(conn, "REPEATABLE READ")
    assert dialect.detect_autocommit_setting(conn) is False
    assert dialect.get_isolation_level(conn) == "REPEATABLE READ"

    dialect.set_isolation_level(conn, "AUTOCOMMIT")
    assert dialect.detect_autocommit_setting(conn) is True
    assert dialect.get_isolation_level(conn) == "AUTOCOMMIT"

    dialect.set_isolation_level(conn, "REPEATABLE READ")
    assert dialect.get_isolation_level(conn) == "REPEATABLE READ"
    dialect.do_close(conn)
    assert not hasattr(dialect, "_slotted_isolation_levels")
    assert conn not in dialect._isolation_levels


def test_spanner_cast_and_safe_cast_unparameterized_types_vs_ddl() -> None:
    """Verify CAST and SAFE_CAST emit unparameterized STRING/BYTES/ARRAY<STRING> while DDL keeps lengths."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "items",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String()),
        Column("code", String(64)),
        Column("uid", Uuid()),
        Column("raw", LargeBinary()),
        Column("tags", ARRAY(String())),
    )

    cast_str = str(select(sa_cast(tbl.c.id, String)).compile(dialect=dialect))
    assert "CAST(items.id AS STRING)" in cast_str
    assert "STRING(" not in cast_str

    cast_str64 = str(select(sa_cast(tbl.c.id, String(64))).compile(dialect=dialect))
    assert "CAST(items.id AS STRING)" in cast_str64
    assert "STRING(" not in cast_str64

    cast_uuid = str(select(sa_cast(tbl.c.name, Uuid)).compile(dialect=dialect))
    assert "CAST(items.name AS STRING)" in cast_uuid
    assert "STRING(" not in cast_uuid

    safe_cast_str = str(select(try_cast(tbl.c.id, String)).compile(dialect=dialect))
    assert "SAFE_CAST(items.id AS STRING)" in safe_cast_str
    assert "STRING(" not in safe_cast_str

    cast_bytes = str(select(sa_cast(tbl.c.name, LargeBinary)).compile(dialect=dialect))
    assert "CAST(items.name AS BYTES)" in cast_bytes
    assert "BYTES(" not in cast_bytes

    cast_arr = str(select(sa_cast(tbl.c.tags, ARRAY(String))).compile(dialect=dialect))
    assert "CAST(items.tags AS ARRAY<STRING>)" in cast_arr
    assert "STRING(" not in cast_arr

    ddl_sql = str(CreateTable(tbl).compile(dialect=dialect))
    assert "name STRING(MAX)" in ddl_sql
    assert "code STRING(64)" in ddl_sql
    assert "uid STRING(36)" in ddl_sql
    assert "raw BYTES(MAX)" in ddl_sql


def test_spanner_bytes_and_array_literal_rendering() -> None:
    """Verify bytes literals preserve single % and ARRAY literals render None elements as NULL."""
    dialect = SyncSpannerDialect()
    bytes_sql = str(
        select(literal(b"50%", LargeBinary)).compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    )
    assert "b'50%'" in bytes_sql
    assert "b'50%%'" not in bytes_sql

    array_sql = str(
        select(literal(["a", None, "b"], ARRAY(String))).compile(
            dialect=dialect, compile_kwargs={"literal_binds": True}
        )
    )
    assert "['a', NULL, 'b']" in array_sql


def test_spanner_exclude_from_returning_and_standalone_column_compile_kwargs() -> None:
    """Verify spanner_exclude_from_returning is registered, handles empty RETURNING, and merges standalone compile_kwargs."""
    dialect = SyncSpannerDialect()
    tbl = Table(
        "audit",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("x", String(32), spanner_exclude_from_returning=True),
    )

    partial = insert(tbl).values(id=1, x="secret").returning(tbl.c.id, tbl.c.x).compile(dialect=dialect)
    assert partial.string == "INSERT INTO audit (id, x) VALUES (@id, @x) THEN RETURN id"

    all_excluded = insert(tbl).values(id=1, x="secret").returning(tbl.c.x).compile(dialect=dialect)
    assert "THEN RETURN" not in all_excluded.string
    assert all_excluded.string.strip() == "INSERT INTO audit (id, x) VALUES (@id, @x)"

    received_kwargs: dict[str, Any] = {}

    class _SpySpannerSQLCompiler(SpannerSQLCompiler):
        def process(self, obj: Any, **kwargs: Any) -> str:
            received_kwargs.update(kwargs)
            return super().process(obj, **kwargs)

    col_compiled = _SpySpannerSQLCompiler(dialect, tbl.c.x, compile_kwargs={"literal_binds": True})
    assert str(col_compiled) == "x"
    assert received_kwargs.get("literal_binds") is True
    assert received_kwargs.get("include_table") is False


def test_spanner_ddl_default_balanced_parens_and_index_interleave() -> None:
    """Verify compound server defaults are parenthesized and index INTERLEAVE IN formats schema-qualified Tables and skips empty strings."""
    dialect = SyncSpannerDialect()
    meta = MetaData()
    singers = Table(
        "Singers",
        meta,
        Column("SingerId", Integer, primary_key=True),
        schema="music",
    )
    albums = Table(
        "Albums",
        meta,
        Column("SingerId", Integer, primary_key=True),
        Column("AlbumId", Integer, primary_key=True),
        Column("SumCol", Integer, server_default=text("(1) + (2)")),
        Column("WrappedCol", TIMESTAMP, server_default=text("(PENDING_COMMIT_TIMESTAMP())")),
        Column("Title", String(64)),
        schema="music",
    )

    albums_ddl = str(CreateTable(albums).compile(dialect=dialect))
    assert "`SumCol` INT64 DEFAULT ((1) + (2))" in albums_ddl
    assert "`WrappedCol` TIMESTAMP DEFAULT (PENDING_COMMIT_TIMESTAMP())" in albums_ddl

    interleaved_idx = Index("idx_albums_title", albums.c.Title, spanner_interleave_in=singers)
    assert ", INTERLEAVE IN music.`Singers`" in str(CreateIndex(interleaved_idx).compile(dialect=dialect))

    empty_interleave_idx = Index("idx_albums_empty", albums.c.Title, spanner_interleave_in="")
    assert "INTERLEAVE IN" not in str(CreateIndex(empty_interleave_idx).compile(dialect=dialect))


def test_spanner_execution_context_restores_connection_options_in_post_exec() -> None:
    """Verify SpannerExecutionContext.pre_exec applies connection options and post_exec restores originals."""
    observed_during_exec: list[tuple[Any, Any, Any, Any]] = []

    class _OptionRecordingDriver(_ProtocolFakeGCPDriver):
        def __init__(self) -> None:
            super().__init__()
            self.conn_ref: Any = None

        def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            if self.conn_ref is not None:
                observed_during_exec.append(
                    (
                        self.conn_ref.read_only,
                        self.conn_ref.staleness,
                        self.conn_ref.request_priority,
                        self.conn_ref.transaction_tag,
                    )
                )
            return super().execute_with_description(sql, parameters)

    class _OptionConn(SyncDBAPIConnection):
        def __init__(self, dsn: str, driver: Any) -> None:
            super().__init__(dsn, driver=driver)
            self.read_only: bool = False
            self.staleness: str | None = "strong"
            self.request_priority: str = "PRIORITY_HIGH"
            self.transaction_tag: str | None = None

    driver = _OptionRecordingDriver()
    created_conns: list[_OptionConn] = []

    def _creator() -> _OptionConn:
        conn_obj = _OptionConn("spanner+vtb://core-proj/prod-inst/music-db", driver=driver)
        driver.conn_ref = conn_obj
        created_conns.append(conn_obj)
        return conn_obj

    engine = create_engine("spanner+vtb://core-proj/prod-inst/music-db", creator=_creator)
    try:
        tbl = Table("singers", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(32)))
        with engine.connect() as conn:
            conn.execute(
                select(tbl).execution_options(
                    read_only=True,
                    staleness="exact_staleness:5s",
                    request_priority="PRIORITY_LOW",
                    transaction_tag="tx-report",
                )
            ).fetchall()
            assert len(created_conns) == 1
            raw_conn = created_conns[0]
            assert observed_during_exec == [(True, "exact_staleness:5s", "PRIORITY_LOW", "tx-report")]
            assert raw_conn.read_only is False
            assert raw_conn.staleness == "strong"
            assert raw_conn.request_priority == "PRIORITY_HIGH"
            assert raw_conn.transaction_tag is None
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("schema_name", "expected_from"),
    [
        ("analytics", "`analytics`.`events`"),
        ("my-proj.analytics", "`my-proj`.`analytics`.`events`"),
    ],
)
def test_bigquery_compiler_omits_schema_prefix_from_column_qualifiers(
    schema_name: str,
    expected_from: str,
) -> None:
    """Verify BigQueryCompiler qualifies columns with the bare table name on schema-qualified tables."""
    dialect = SyncBigQueryDialect()
    events = Table(
        "events",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("label", String(64)),
        schema=schema_name,
    )
    compiled = select(events.c.id, events.c.label).where(events.c.id == 5).compile(dialect=dialect)
    assert f"FROM {expected_from}" in compiled.string
    assert "SELECT `events`.`id`, `events`.`label`" in compiled.string
    assert "WHERE `events`.`id` = @id_1" in compiled.string
    assert f"{expected_from}.`id`" not in compiled.string


def test_spanner_execution_context_commits_and_toggles_autocommit_for_ddl() -> None:
    """Verify SpannerExecutionContext enables autocommit during DDL, restores on success/error, and rejects active transactions."""
    observed: list[tuple[str, bool]] = []

    class _DDLRecordingDriver(_ProtocolFakeGCPDriver):
        def __init__(self, *, fail_ddl: bool = False) -> None:
            super().__init__()
            self.conn_ref: Any = None
            self.commits: int = 0
            self.rollbacks: int = 0
            self.in_transaction: bool = False
            self.fail_ddl = fail_ddl

        def commit(self) -> None:
            self.commits += 1
            self.in_transaction = False

        def rollback(self) -> None:
            self.rollbacks += 1
            self.in_transaction = False

        def execute(self, sql: str, parameters: Any = ()) -> int:
            if self.conn_ref is not None:
                observed.append(("execute", bool(self.conn_ref.autocommit)))
                if not self.conn_ref.autocommit:
                    self.in_transaction = True
            if self.fail_ddl and sql.lstrip().upper().startswith("CREATE"):
                raise RuntimeError("ddl failed")
            return super().execute(sql, parameters)

        def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            if self.conn_ref is not None:
                observed.append(("execute", bool(self.conn_ref.autocommit)))
                if not self.conn_ref.autocommit:
                    self.in_transaction = True
            return super().execute_with_description(sql, parameters)

        def cursor(self, **kwargs: Any) -> _ProtocolFakeGCPCursor:
            if self.conn_ref is not None:
                observed.append(("cursor", bool(self.conn_ref.autocommit)))
            return super().cursor(**kwargs)

    for fail_ddl in (False, True):
        observed.clear()
        driver = _DDLRecordingDriver(fail_ddl=fail_ddl)
        created_conns: list[SyncDBAPIConnection] = []

        def _creator(
            drv: _DDLRecordingDriver = driver, conns: list[SyncDBAPIConnection] = created_conns
        ) -> SyncDBAPIConnection:
            conn_obj = SyncDBAPIConnection("spanner+vtb://core-proj/prod-inst/music-db", driver=drv)
            conn_obj.autocommit = False
            drv.conn_ref = conn_obj
            conns.append(conn_obj)
            return conn_obj

        engine = create_engine("spanner+vtb://core-proj/prod-inst/music-db", creator=_creator)
        try:
            tbl = Table("ddl_check", MetaData(), Column("id", Integer, primary_key=True))
            with engine.connect() as conn:
                if fail_ddl:
                    with pytest.raises(RuntimeError, match="ddl failed"):
                        conn.execute(CreateTable(tbl))
                else:
                    conn.execute(CreateTable(tbl))
                assert len(created_conns) == 1
                assert driver.commits == 0
                assert ("cursor", True) in observed
                assert ("execute", True) in observed
                assert created_conns[0].autocommit is False
        finally:
            engine.dispose()

    active_driver = _DDLRecordingDriver()
    active_conns: list[SyncDBAPIConnection] = []

    def _active_creator() -> SyncDBAPIConnection:
        conn_obj = SyncDBAPIConnection("spanner+vtb://core-proj/prod-inst/music-db", driver=active_driver)
        conn_obj.autocommit = False
        active_driver.conn_ref = conn_obj
        active_conns.append(conn_obj)
        return conn_obj

    active_engine = create_engine("spanner+vtb://core-proj/prod-inst/music-db", creator=_active_creator)
    try:
        tbl = Table("ddl_active", MetaData(), Column("id", Integer, primary_key=True))
        with active_engine.connect() as conn:
            active_driver.in_transaction = True
            with pytest.raises(sa_exc.StatementError, match="active transaction") as exc_info:
                conn.execute(CreateTable(tbl))
            assert isinstance(exc_info.value.orig, sa_exc.InvalidRequestError)
            assert active_driver.commits == 0
            assert active_conns[0].autocommit is False
    finally:
        active_engine.dispose()

    ro_driver = _DDLRecordingDriver()
    ro_conns: list[SyncDBAPIConnection] = []

    def _ro_creator() -> SyncDBAPIConnection:
        conn_obj = SyncDBAPIConnection("spanner+vtb://core-proj/prod-inst/music-db", driver=ro_driver)
        conn_obj.autocommit = False
        ro_driver.conn_ref = conn_obj
        ro_conns.append(conn_obj)
        return conn_obj

    ro_engine = create_engine("spanner+vtb://core-proj/prod-inst/music-db", creator=_ro_creator)
    try:
        tbl = Table("ddl_after_ro", MetaData(), Column("id", Integer, primary_key=True))
        with ro_engine.connect() as conn:
            conn.execute(text("SELECT 1"))
            assert bool(ro_driver.in_transaction) is True
            rollbacks_before = ro_driver.rollbacks
            conn.execute(CreateTable(tbl))
            assert ro_driver.commits == 0
            assert ro_driver.rollbacks == rollbacks_before + 1
            assert ro_conns[0].autocommit is False

            conn.execute(text("INSERT INTO ddl_after_ro (id) VALUES (1)"))
            assert bool(ro_driver.in_transaction) is True
            with pytest.raises(sa_exc.StatementError, match="active transaction") as dml_exc:
                conn.execute(CreateTable(tbl))
            assert isinstance(dml_exc.value.orig, sa_exc.InvalidRequestError)
            assert ro_driver.commits == 0
    finally:
        ro_engine.dispose()


@pytest.mark.skipif(
    _resolve_spanner_live_url() is None,
    reason=(
        "Live Spanner integration test requires VERTEBRA_CONFORMANCE_SPANNER_DSN, "
        "SPANNER_EMULATOR_HOST, or VERTEBRA_LIVE_SPANNER=1 with project/instance/database env vars (Refs #405)"
    ),
)
def test_spanner_live_roundtrip_and_reflection() -> None:
    """Verify live Spanner GoogleSQL round-trip execution and INFORMATION_SCHEMA reflection when opted in (Refs #405)."""
    dsn = _resolve_spanner_live_url()
    assert dsn is not None
    engine = create_engine(dsn)
    try:
        with engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        inspector = sa_inspect(engine)
        assert isinstance(inspector.get_table_names(), list)
    finally:
        engine.dispose()
