"""Unit tests for BigQuery, Spanner, and Spangres SQLAlchemy 2.1 +vtb dialects and Alembic batching."""

import io
import json
import subprocess
import sys
import textwrap
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import (
    ARRAY,
    JSON,
    REAL,
    TIMESTAMP,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    String,
    Table,
    Time,
    create_engine,
    insert,
    select,
    text,
)
from sqlalchemy import Sequence as SASequence
from sqlalchemy import exc as sa_exc
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateTable

from tests._support.sql import DelegatingAsyncCursor, DelegatingSyncCursor
from tests._support.sql_adapters.spanner import ClosableFakeSpannerClient
from vertebra.db import (
    DatabaseRegistry,
)
from vertebra.db.adapters.spanner import SpannerConfig, SyncSpannerDriver
from vertebra.db.dbapi import AsyncDBAPIConnection, SyncDBAPIConnection
from vertebra.extensions.alchemy import (
    create_async_alchemy_config,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy import (
    AsyncBigQueryDialect,
    AsyncSpangresDialect,
    AsyncSpannerDialect,
    BigQueryGeography,
    SpannerAlembicImpl,
    SyncBigQueryDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.typing import ImproperConfigurationError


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


class _ProtocolFakeGCPCursor(DelegatingSyncCursor):
    """PEP 249 sync cursor built on shared ``DelegatingSyncCursor`` for GCP SQLAlchemy tests."""

    arraysize: int = 1

    def _populate_rows(self, rows: Sequence[Any], cols: Sequence[Any]) -> None:
        if cols and isinstance(cols[0], tuple) and len(cols[0]) == 7:
            self.description = tuple(cols)
            self._rows = [tuple(row) for row in rows]
            self.rowcount = len(self._rows)
            return
        super()._populate_rows(rows, cols)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Pop up to ``size`` (or ``arraysize``) buffered rows."""
        return super().fetchmany(self.arraysize if size is None else size)


class _AsyncProtocolFakeGCPCursor(DelegatingAsyncCursor):
    """PEP 249 async cursor built on shared ``DelegatingAsyncCursor`` for GCP SQLAlchemy tests."""

    arraysize: int = 1

    def _populate_rows(self, rows: Sequence[Any], cols: Sequence[Any]) -> None:
        if cols and isinstance(cols[0], tuple) and len(cols[0]) == 7:
            self.description = tuple(cols)
            self._rows = [tuple(row) for row in rows]
            self.rowcount = len(self._rows)
            return
        super()._populate_rows(rows, cols)

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        """Pop up to ``size`` (or ``arraysize``) buffered rows asynchronously."""
        return await super().fetchmany(self.arraysize if size is None else size)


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

    def execute_many(self, sql: str, seq_of_params: Sequence[Any]) -> int:
        return sum(self.execute(sql, params) for params in seq_of_params)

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
        return _AsyncProtocolFakeGCPCursor(self)

    @property
    def queries(self) -> list[tuple[str, Any]]:
        return self.sync_delegate.queries

    async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        return self.sync_delegate.execute_with_description(sql, parameters)

    async def execute(self, sql: str, parameters: Any = ()) -> int:
        return self.sync_delegate.execute(sql, parameters)

    async def execute_many(self, sql: str, seq_of_params: Sequence[Any]) -> int:
        return self.sync_delegate.execute_many(sql, seq_of_params)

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
@pytest.mark.parametrize("query_param", ["broker=true", "broker_pool=true"])
def test_bigquery_broker_query_selects_broker_pool_or_null_pool(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    expected_broker_base: type[SyncBrokerPool],
    query_param: str,
) -> None:
    """Verify GCP dialects default to NullPool and select SyncBrokerPool/AsyncBrokerPool on ?broker=true."""
    base_url = f"{scheme}://analytics-proj/warehouse"
    assert dialect_cls.get_pool_class(make_url(base_url)) is NullPool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        bound_cls = dialect_cls.get_pool_class(make_url(f"{base_url}?{query_param}"))
        assert issubclass(bound_cls, expected_broker_base)
        assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{base_url}?broker=true"))
    finally:
        fake_broker.close()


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
    subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True, timeout=60)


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


def test_spanner_execution_context_fire_sequence_and_pre_exec() -> None:
    """Verify SpannerExecutionContext executes fire_sequence and forwards execution options in pre_exec."""

    class _SpannerSeqFakeCursor(_ProtocolFakeGCPCursor):
        def __init__(self, driver: "_SpannerSeqFakeDriver") -> None:
            super().__init__(driver)
            self._seq_driver = driver
            self.request_tag: str | None = None
            self.timeout: float | None = None

        def execute(self, sql: str, parameters: Any = None) -> None:
            self._seq_driver.cursor_options.append((self.request_tag, self.timeout))
            super().execute(sql, parameters)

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

    with pytest.raises(NotImplementedError, match="SERIALIZABLE"):
        dialect.set_isolation_level(conn, "REPEATABLE READ")
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"

    dialect.set_isolation_level(conn, "SERIALIZABLE")
    assert dialect.detect_autocommit_setting(conn) is False
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"

    dialect.set_isolation_level(conn, "AUTOCOMMIT")
    assert dialect.detect_autocommit_setting(conn) is True
    assert dialect.get_isolation_level(conn) == "AUTOCOMMIT"

    dialect.set_isolation_level(conn, "SERIALIZABLE")
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"
    dialect.do_close(conn)
    assert not hasattr(dialect, "_slotted_isolation_levels")
    assert conn not in dialect._isolation_levels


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


class _DDLRecordingDriver(_ProtocolFakeGCPDriver):
    """Protocol fake GCP driver recording autocommit transitions during DDL execution."""

    def __init__(self, observed: list[tuple[str, bool]], *, fail_ddl: bool = False) -> None:
        super().__init__()
        self.observed = observed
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
            self.observed.append(("execute", bool(self.conn_ref.autocommit)))
            if not self.conn_ref.autocommit:
                self.in_transaction = True
        if self.fail_ddl and sql.lstrip().upper().startswith("CREATE"):
            raise RuntimeError("ddl failed")
        return super().execute(sql, parameters)

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        if self.conn_ref is not None:
            self.observed.append(("execute", bool(self.conn_ref.autocommit)))
            if not self.conn_ref.autocommit:
                self.in_transaction = True
        return super().execute_with_description(sql, parameters)

    def cursor(self, **kwargs: Any) -> _ProtocolFakeGCPCursor:
        if self.conn_ref is not None:
            self.observed.append(("cursor", bool(self.conn_ref.autocommit)))
        return super().cursor(**kwargs)


@pytest.mark.parametrize("fail_ddl", [False, True])
def test_spanner_execution_context_commits_and_toggles_autocommit_for_ddl(fail_ddl: bool) -> None:
    """Verify SpannerExecutionContext enables autocommit during DDL and restores it on success or failure."""
    observed: list[tuple[str, bool]] = []
    driver = _DDLRecordingDriver(observed, fail_ddl=fail_ddl)
    created_conns: list[SyncDBAPIConnection] = []

    def _creator() -> SyncDBAPIConnection:
        conn_obj = SyncDBAPIConnection("spanner+vtb://core-proj/prod-inst/music-db", driver=driver)
        conn_obj.autocommit = False
        driver.conn_ref = conn_obj
        created_conns.append(conn_obj)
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


def test_spanner_execution_context_rejects_ddl_in_active_transaction() -> None:
    """Verify SpannerExecutionContext rolls back read-only implicit transactions and rejects dirty-write DDL."""
    observed: list[tuple[str, bool]] = []
    active_driver = _DDLRecordingDriver(observed)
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

    ro_driver = _DDLRecordingDriver(observed)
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


def test_spanner_execution_options_restored_on_execution_error() -> None:
    """Connection-level Spanner execution options must restore in finally even when cursor.execute raises."""

    class _FailingSpannerDriver:
        def execute(self, sql: str, params: Any = None, **kwargs: Any) -> Any:
            _ = (sql, params, kwargs)
            raise RuntimeError("boom")

    class _RichConn:
        def __init__(self, driver: Any) -> None:
            self._driver = driver
            self.autocommit = True
            self.read_only = False
            self.staleness = None
            self.request_priority = "LOW"
            self.transaction_tag = None

        @property
        def driver_connection(self) -> "_RichConn":
            return self

        def cursor(self) -> Any:
            outer = self

            class _Cur:
                arraysize = 1

                def execute(self, sql: str, params: Any = None) -> None:
                    outer._driver.execute(sql, params)

                def close(self) -> None:
                    return

            return _Cur()

        def commit(self) -> None:
            return

        def rollback(self) -> None:
            return

        def close(self) -> None:
            return

    driver = _FailingSpannerDriver()
    conn_obj = _RichConn(driver)
    engine = create_engine("spanner+vtb://core-proj/prod-inst/music-db", creator=lambda: conn_obj, poolclass=NullPool)
    try:
        with engine.connect() as conn, pytest.raises(RuntimeError, match="boom"):
            conn.execution_options(read_only=True, request_priority="HIGH", transaction_tag="req-1").execute(
                text("SELECT 1")
            )
        assert conn_obj.read_only is False
        assert conn_obj.request_priority == "LOW"
        assert conn_obj.transaction_tag is None
    finally:
        engine.dispose()


def test_spangres_get_isolation_level_checks_autocommit_before_querying() -> None:
    """SpangresDialect.get_isolation_level returns AUTOCOMMIT without querying when autocommit=True."""
    dialect_cls: Any = SyncSpangresDialect
    dialect = dialect_cls()

    class _FailIfQueriedConn:
        autocommit = True

        def cursor(self) -> Any:
            raise AssertionError("SHOW TRANSACTION ISOLATION LEVEL should not run when autocommit=True")

    assert dialect.get_isolation_level(_FailIfQueriedConn()) == "AUTOCOMMIT"


def test_bigquery_info_schema_without_dataset_uses_region_qualifier() -> None:
    """Dataset-less BigQuery reflection queries use region-<location>.INFORMATION_SCHEMA."""
    dialect = SyncBigQueryDialect()

    class _StubEngine:
        def __init__(self, url_str: str) -> None:
            self.url = make_url(url_str)

    class _StubResult:
        def scalar(self) -> Any:
            return None

        def mappings(self) -> Any:
            return SimpleNamespace(first=lambda: None)

    class _StubConnection:
        def __init__(self, url_str: str) -> None:
            self.engine = _StubEngine(url_str)
            self.queries: list[str] = []

        def execute(self, stmt: Any, params: Any = None) -> _StubResult:
            _ = params
            self.queries.append(str(stmt))
            return _StubResult()

        def scalar(self, stmt: Any, params: Any = None) -> Any:
            _ = params
            self.queries.append(str(stmt))
            return None

    conn = _StubConnection("bigquery+vtb:///solo-proj?location=europe-west1")
    with pytest.raises(sa_exc.NoSuchTableError):
        dialect.get_table_comment(cast("Any", conn), "missing_tbl")
    assert "`solo-proj.region-europe-west1.INFORMATION_SCHEMA.TABLE_OPTIONS`" in conn.queries[0]
    assert "`solo-proj.region-europe-west1.INFORMATION_SCHEMA.TABLES`" in conn.queries[1]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT 1", True),
        ("  -- leading line comment\n/* block comment */\n  select id, updated_at from users", True),
        ("WITH active AS (SELECT id FROM users) SELECT * FROM active", True),
        ("/* cte */ WITH c AS (SELECT 1) SELECT * FROM c", True),
        ("SELECT * FROM users WHERE id = 1 FOR UPDATE", False),
        ("WITH d AS (DELETE FROM users RETURNING id) SELECT * FROM d", False),
        ("WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c", False),
        ("WITH c AS (SELECT 1) UPDATE t SET x = 1", False),
        ("INSERT INTO users (id) VALUES (1)", False),
        ("DELETE FROM users WHERE id = 1", False),
    ],
)
def test_spanner_is_readonly_statement_classification(sql: str, expected: bool) -> None:
    """Verify Spanner _is_readonly_statement handles comments, CTEs, FOR UPDATE, and DML."""
    ctx = SimpleNamespace(isddl=False, isinsert=False, isupdate=False, isdelete=False)
    assert SyncSpannerDialect._is_readonly_statement(sql, ctx) is expected
