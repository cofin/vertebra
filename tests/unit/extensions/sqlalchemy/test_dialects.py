"""Unit tests for SQLAlchemy 2.1 +vertebra dialects, native cursors, and PEP 249 DBAPI integration."""

import asyncio
import contextlib
import json
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal, cast

import msgspec
import pytest
from advanced_alchemy.base import UUIDAuditBase
from advanced_alchemy.repository import SQLAlchemyAsyncRepository
from advanced_alchemy.service import SQLAlchemyAsyncRepositoryService
from advanced_alchemy.types.file_object import FileObject, StoredObject
from sqlalchemy import (
    ARRAY,
    BINARY,
    DECIMAL,
    JSON,
    NUMERIC,
    REAL,
    TIMESTAMP,
    VARBINARY,
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    Double,
    Float,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Time,
    bindparam,
    create_engine,
    delete,
    insert,
    inspect,
    select,
    text,
    update,
)
from sqlalchemy import Sequence as SASequence
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects import registry
from sqlalchemy.dialects.postgresql.base import PGExecutionContext as _BasePGExecutionContext
from sqlalchemy.engine import Engine
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.pool import AsyncAdaptedQueuePool, QueuePool, StaticPool
from sqlalchemy.schema import CreateTable
from sqlalchemy.sql import quoted_name
from sqlalchemy.types import NullType
from sqlalchemy.util.concurrency import greenlet_spawn

import vertebra.db.adapters.oracle._native as _oracle_native
from tests._support import settle
from tests._support.broker import MockBroker
from tests._support.sql import (
    NativeBindConnection,
    ProtocolFakeAsyncCursor,
    ProtocolFakeSyncCursor,
    StubConnection,
    StubCursor,
    StubDBAPI,
    StubQmarkDBAPI,
)
from tests._support.sql_adapters.oracle import StubAsyncOracleClient, StubSyncOracleClient
from vertebra._vertebra import ConnectionFailure, SerializationFailure
from vertebra.db import (
    DatabaseRegistry,
)
from vertebra.db.adapters.mysql import (
    MySQLConfig,
    SyncMySQLDriver,
)
from vertebra.db.adapters.oracle import (
    AsyncOracleDriver,
    OracleConfig,
    SyncOracleDriver,
)
from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
    SQLiteConfig,
    SyncSQLiteDriver,
)
from vertebra.db.adapters.sqlite._native import SyncSQLiteCursor
from vertebra.db.cloud import DatabaseTokenProvider, aws_rds_root_ca_pem
from vertebra.db.dbapi import (
    NUMBER,
    AsyncDBAPIConnection,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    SyncDBAPIConnection,
)
from vertebra.extensions.alchemy import (
    AlchemyObjectStoreBackend,
    create_alchemy_plugin,
    create_async_alchemy_config,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.transport import AsyncBrokerTransport, BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy import (
    AsyncBigQueryDialect,
    AsyncSpangresDialect,
    AsyncSpannerDialect,
    BigQueryGeography,
    SyncBigQueryDialect,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSpangresDialect,
    SyncSpannerDialect,
    SyncSQLiteDialect,
)
from vertebra.extensions.sqlalchemy.async_adapter import (
    AsyncSQLAlchemyDBAPI,
    SQLAlchemyAsyncConnection,
)
from vertebra.extensions.sqlalchemy.dialects import (
    ALL_DIALECT_SCHEMES,
    AsyncDatabricksDialect,
    AsyncDB2Dialect,
    AsyncDuckDBDialect,
    AsyncMSSQLDialect,
    AsyncMySQLDialect,
    AsyncOracleDialect,
    AsyncPostgreSQLDialect,
    AsyncSnowflakeDialect,
    AsyncSQLiteDialect,
    AsyncSybaseDialect,
    NullPool,
    SyncDatabricksDialect,
    SyncDB2Dialect,
    SyncDuckDBDialect,
    SyncMSSQLDialect,
    SyncSnowflakeDialect,
    SyncSybaseDialect,
)
from vertebra.extensions.sqlalchemy.dialects.base import (
    DeclarativeTypeCompiler,
    NamedBindSQLCompiler,
    extract_vendor_code,
)
from vertebra.extensions.sqlalchemy.dialects.databricks import (
    MAP,
    STRUCT,
    TIMESTAMP_NTZ,
    TINYINT,
    VARIANT,
    DatabricksExecutionContext,
    DatabricksTypeCompiler,
)
from vertebra.extensions.sqlalchemy.dialects.db2 import (
    DECFLOAT,
    XML,
)
from vertebra.extensions.sqlalchemy.dialects.db2 import (
    TIMESTAMP as DB2_TIMESTAMP,
)
from vertebra.extensions.sqlalchemy.dialects.duckdb import (
    DuckDBExecutionContext,
    DuckDBIdentifierPreparer,
    DuckDBInspector,
)
from vertebra.extensions.sqlalchemy.dialects.mssql import MSSQLExecutionContext
from vertebra.extensions.sqlalchemy.dialects.sybase import (
    BIGDATETIME,
    BIT,
    IMAGE,
    MONEY,
    UNITEXT,
    UNIVARCHAR,
)
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.storage import SyncObjectStore
from vertebra.typing import ImproperConfigurationError

_DUCKDB_SKIP_REASON = "vertebra.db.adapters.duckdb._native native extension is not built"


@pytest.mark.parametrize("autocommit", [False, True])
def test_sync_dialect_sqlite_transaction_ownership(autocommit: bool) -> None:
    """SyncDBAPIConnection owns transactions for SQLite dialects and respects commit and rollback."""
    driver = SyncSQLiteDriver()
    driver.execute("CREATE TABLE transaction_items (id INTEGER)")
    conn = SyncDBAPIConnection(driver=driver, share_pool=False, autocommit=autocommit)
    try:
        conn.cursor().execute("INSERT INTO transaction_items VALUES (?)", (1,))
        if autocommit:
            assert driver.select_value("SELECT COUNT(*) FROM transaction_items") == 1
        else:
            conn.rollback()
            assert driver.select_value("SELECT COUNT(*) FROM transaction_items") == 0
    finally:
        conn.close()


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("autocommit", [False, True])
async def test_dbapi_native_dml_transaction_ownership(mode: Literal["sync", "async"], autocommit: bool) -> None:
    """Sync and async DB-API cursors honor implicit transaction boundaries for single and batched DML."""
    port: NativeBindConnection | None = None
    driver: Any
    conn: Any
    if mode == "sync":
        port = NativeBindConnection()
        port.raw.execute("CREATE TABLE transaction_items (id INTEGER)")
        driver = SyncMySQLDriver(MySQLConfig(dsn="mysql://localhost/db"), client=cast("Any", port))
        conn = SyncDBAPIConnection("mysql+vertebra://localhost/db", driver=driver, share_pool=False)
    else:
        driver = AsyncSQLiteDriver()
        await driver.execute("CREATE TABLE transaction_items (id INTEGER)")
        conn = AsyncDBAPIConnection(driver=driver, share_pool=False)
    conn.autocommit = autocommit
    try:
        cursor = conn.cursor()
        await settle(mode, cursor.execute("INSERT INTO transaction_items VALUES (?)", (1,)))
        await settle(mode, conn.commit())
        await settle(mode, cursor.executemany("INSERT INTO transaction_items VALUES (?)", [(2,), (3,)]))
        await settle(mode, conn.rollback())
        rows = (
            port.raw.execute("SELECT id FROM transaction_items ORDER BY id").fetchall()
            if port is not None
            else await driver.execute_tuples("SELECT id FROM transaction_items ORDER BY id")
        )
        assert rows == ([(1,), (2,), (3,)] if autocommit else [(1,)])
        await settle(mode, cursor.execute("INSERT INTO transaction_items VALUES (?) RETURNING id", (4,)))
        assert await settle(mode, cursor.fetchall()) == [(4,)]
        await settle(mode, conn.rollback())
        count = (
            port.raw.execute("SELECT COUNT(*) FROM transaction_items WHERE id = 4").fetchone()[0]
            if port is not None
            else await driver.select_value("SELECT COUNT(*) FROM transaction_items WHERE id = 4")
        )
        assert count == (1 if autocommit else 0)
    finally:
        await settle(mode, conn.close())


class BaseTestModel(DeclarativeBase):
    """Base declarative class for unit test models."""


class ItemRecord(BaseTestModel):
    """Declarative item model for engine verification."""

    __tablename__ = "test_items"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(64))


class DocumentAuditModel(UUIDAuditBase):
    """Advanced Alchemy UUIDAuditBase model with StoredObject column."""

    __tablename__ = "audit_docs"

    title: Mapped[str] = mapped_column(String(128))
    file: Mapped[FileObject] = mapped_column(StoredObject(backend="docs_store"))


class DocumentRepository(SQLAlchemyAsyncRepository[DocumentAuditModel]):
    """Advanced Alchemy asynchronous repository for DocumentAuditModel."""

    model_type = DocumentAuditModel


class DocumentService(SQLAlchemyAsyncRepositoryService[DocumentAuditModel]):
    """Advanced Alchemy asynchronous service for DocumentAuditModel."""

    repository_type = DocumentRepository


def test_sqlite_vtb_sync_engine_ddl_dml_and_rollback() -> None:
    """Verify create_engine with sqlite+vertebra:///:memory: persists schema and executes transactions."""
    engine = create_engine("sqlite+vertebra:///:memory:")

    with engine.begin() as conn:
        BaseTestModel.metadata.create_all(conn)

    with engine.connect() as conn:
        conn.execute(insert(ItemRecord).values(id=1, name="first"))
        conn.commit()

    with engine.connect() as conn:
        rows = conn.execute(select(ItemRecord).where(ItemRecord.id == 1)).fetchall()
        assert len(rows) == 1
        assert rows[0]._mapping["name"] == "first"

    with engine.connect() as conn:
        trans = conn.begin()
        conn.execute(insert(ItemRecord).values(id=2, name="rolled_back"))
        trans.rollback()

    with engine.connect() as conn:
        rows_after = conn.execute(select(ItemRecord)).fetchall()
        assert len(rows_after) == 1

    with engine.begin() as conn:
        upd_res = conn.execute(update(ItemRecord).where(ItemRecord.id == 1).values(name="updated"))
        assert upd_res.rowcount == 1
        del_res = conn.execute(delete(ItemRecord).where(ItemRecord.id == 1))
        assert del_res.rowcount == 1

    engine.dispose()


async def test_sqlite_vtb_async_engine_ddl_dml_and_rollback() -> None:
    """Verify create_async_engine with sqlite+vertebra_async:///:memory: persists across sessions."""
    engine = create_async_engine("sqlite+vertebra_async:///:memory:")

    async with engine.begin() as conn:
        await conn.run_sync(BaseTestModel.metadata.create_all)

    async with AsyncSession(engine) as session:
        session.add(ItemRecord(id=10, name="async_item"))
        await session.commit()

    async with AsyncSession(engine) as session:
        result = await session.execute(select(ItemRecord).where(ItemRecord.id == 10))
        item = result.scalar_one_or_none()
        assert item is not None
        assert item.name == "async_item"

    async with AsyncSession(engine) as session:
        session.add(ItemRecord(id=20, name="temp_item"))
        await session.flush()
        await session.rollback()

    async with AsyncSession(engine) as session:
        result_final = await session.execute(select(ItemRecord))
        items = result_final.scalars().all()
        assert len(items) == 1
        assert items[0].id == 10

    async with AsyncSession(engine) as session:
        upd_result = await session.execute(update(ItemRecord).where(ItemRecord.id == 10).values(name="async_updated"))
        assert getattr(upd_result, "rowcount", None) == 1
        del_result = await session.execute(delete(ItemRecord).where(ItemRecord.id == 10))
        assert getattr(del_result, "rowcount", None) == 1
        await session.commit()

    await engine.dispose()


@pytest.mark.parametrize("is_async", [False, True])
async def test_sqlite_vtb_autocommit_and_isolation_level_switching(is_async: bool) -> None:
    """Verify sqlite+vertebra and sqlite+vertebra_async support AUTOCOMMIT and switching back to SERIALIZABLE."""
    if not is_async:
        engine = create_engine("sqlite+vertebra:///:memory:", isolation_level="AUTOCOMMIT")
        sync_dialect: Any = engine.dialect
        try:
            assert set(sync_dialect.get_isolation_level_values(None)) == {
                "SERIALIZABLE",
                "READ UNCOMMITTED",
                "AUTOCOMMIT",
            }
            with engine.connect() as conn:
                conn.execute(text("CREATE TABLE ac_items (id INTEGER PRIMARY KEY, name TEXT)"))
                raw_conn = conn.connection.dbapi_connection
                assert raw_conn is not None
                assert sync_dialect.detect_autocommit_setting(raw_conn) is True
                assert conn.get_isolation_level() == "AUTOCOMMIT"
                conn.execute(text("INSERT INTO ac_items (id, name) VALUES (1, 'persisted')"))

            with engine.connect() as conn:
                rows = conn.execute(text("SELECT id, name FROM ac_items ORDER BY id")).fetchall()
                assert [(row[0], row[1]) for row in rows] == [(1, "persisted")]

            with engine.connect() as conn:
                serial_conn = conn.execution_options(isolation_level="SERIALIZABLE")
                raw_conn = serial_conn.connection.dbapi_connection
                assert raw_conn is not None
                assert sync_dialect.detect_autocommit_setting(raw_conn) is False
                assert serial_conn.get_isolation_level() == "SERIALIZABLE"
                serial_conn.execute(text("INSERT INTO ac_items (id, name) VALUES (2, 'uncommitted')"))

            with engine.connect() as conn:
                rows = conn.execute(text("SELECT id, name FROM ac_items ORDER BY id")).fetchall()
                assert [(row[0], row[1]) for row in rows] == [(1, "persisted")]
                conn.rollback()
                read_unc_conn = conn.execution_options(isolation_level="READ UNCOMMITTED")
                assert read_unc_conn.get_isolation_level() == "READ UNCOMMITTED"
                read_unc_raw = read_unc_conn.connection.dbapi_connection
                assert read_unc_raw is not None
                with pytest.raises(sa_exc.ArgumentError):
                    sync_dialect.set_isolation_level(read_unc_raw, "INVALID_LEVEL")
        finally:
            engine.dispose()
        return

    async_engine = create_async_engine("sqlite+vertebra_async:///:memory:", isolation_level="AUTOCOMMIT")
    async_dialect: Any = async_engine.dialect
    try:
        assert set(async_dialect.get_isolation_level_values(None)) == {
            "SERIALIZABLE",
            "READ UNCOMMITTED",
            "AUTOCOMMIT",
        }
        async with async_engine.connect() as aconn:
            await aconn.execute(text("CREATE TABLE ac_items (id INTEGER PRIMARY KEY, name TEXT)"))
            is_ac = await aconn.run_sync(
                lambda sc: async_dialect.detect_autocommit_setting(sc.connection.dbapi_connection)
            )
            assert is_ac is True
            lvl = await aconn.run_sync(lambda sc: sc.get_isolation_level())
            assert lvl == "AUTOCOMMIT"
            await aconn.execute(text("INSERT INTO ac_items (id, name) VALUES (1, 'persisted')"))

        async with async_engine.connect() as aconn:
            rows = (await aconn.execute(text("SELECT id, name FROM ac_items ORDER BY id"))).fetchall()
            assert [(row[0], row[1]) for row in rows] == [(1, "persisted")]

        async with async_engine.connect() as aconn:
            async_serial_conn = await aconn.execution_options(isolation_level="SERIALIZABLE")
            is_ac = await async_serial_conn.run_sync(
                lambda sc: async_dialect.detect_autocommit_setting(sc.connection.dbapi_connection)
            )
            assert is_ac is False
            lvl = await async_serial_conn.run_sync(lambda sc: sc.get_isolation_level())
            assert lvl == "SERIALIZABLE"
            await async_serial_conn.execute(text("INSERT INTO ac_items (id, name) VALUES (2, 'uncommitted')"))

        async with async_engine.connect() as aconn:
            rows = (await aconn.execute(text("SELECT id, name FROM ac_items ORDER BY id"))).fetchall()
            assert [(row[0], row[1]) for row in rows] == [(1, "persisted")]
            await aconn.rollback()
            async_read_unc_conn = await aconn.execution_options(isolation_level="READ UNCOMMITTED")
            assert (await async_read_unc_conn.run_sync(lambda sc: sc.get_isolation_level())) == "READ UNCOMMITTED"
            with pytest.raises(sa_exc.ArgumentError):
                await async_read_unc_conn.run_sync(
                    lambda sc: async_dialect.set_isolation_level(sc.connection.dbapi_connection, "INVALID_LEVEL")
                )
    finally:
        await async_engine.dispose()


async def test_advanced_alchemy_audit_and_stored_object_lifecycle() -> None:
    """Verify real UUIDAuditBase, SQLAlchemyAsyncRepositoryService CRUD, and StoredObject rollback cleanup."""
    object_store = SyncObjectStore("memory://")
    async_store = object_store.to_async()
    config = create_async_alchemy_config(
        "sqlite+vertebra_async:///:memory:",
        storage_backend=async_store,
        storage_key="docs_store",
        enable_file_object_listener=True,
    )
    plugin = create_alchemy_plugin(config)
    assert plugin is not None

    engine = config.get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(DocumentAuditModel.metadata.create_all)

    session_maker = config.create_session_maker()

    async with session_maker() as session:
        service = DocumentService(session=session)
        file_payload = b"Sample specification text"
        file_obj = FileObject(content=file_payload, filename="arch.txt", backend="docs_store")
        doc = await service.create(DocumentAuditModel(title="Architecture", file=file_obj), auto_commit=True)
        assert doc.id is not None
        assert doc.file.path == "arch.txt"

        stored_bytes = await async_store.get("arch.txt")
        assert stored_bytes == file_payload

        loaded = await service.get(doc.id)
        assert loaded.title == "Architecture"
        assert loaded.file.path == "arch.txt"

    async with session_maker() as session:
        service = DocumentService(session=session)
        temp_file = FileObject(content=b"temporary bytes", filename="temporary.bin", backend="docs_store")
        temp_doc = await service.create(DocumentAuditModel(title="Temp", file=temp_file))
        await session.flush()
        temp_path = temp_doc.file.path
        await session.rollback()

        with pytest.raises(FileNotFoundError):
            await async_store.get(temp_path)

    await engine.dispose()


def test_alchemy_sync_config_factory() -> None:
    """Verify create_sync_alchemy_config and storage backend integration."""
    store = SyncObjectStore("memory://")
    backend = AlchemyObjectStoreBackend(store=store, key="sync_docs")
    assert backend.store is store

    sync_cfg = create_sync_alchemy_config(
        "sqlite+vertebra:///:memory:",
        storage_backend=store,
        storage_key="sync_docs",
    )
    assert sync_cfg.connection_string == "sqlite+vertebra:///:memory:"


async def test_pep249_sync_and_async_dbapi_dml_rowcount_routing() -> None:
    """Verify non-row-returning UPDATE and DELETE statements report affected rowcount == 1 across sync and async cursors."""
    raw_sync = SyncDBAPIConnection("sqlite+vertebra:///:memory:")
    try:
        raw_cur = raw_sync.cursor()
        raw_cur.execute("CREATE TABLE dml_items (id INTEGER PRIMARY KEY, label TEXT)")
        raw_cur.execute("INSERT INTO dml_items (id, label) VALUES (?, ?)", (1, "v1"))
        raw_cur.execute("UPDATE dml_items SET label = 'RETURNING' WHERE id = ?", (1,))
        assert raw_cur.rowcount == 1
        raw_cur.execute("DELETE FROM dml_items WHERE id = ?", (1,))
        assert raw_cur.rowcount == 1
    finally:
        raw_sync.close()

    raw_async = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:")
    try:
        async_cur = raw_async.cursor()
        await async_cur.execute("CREATE TABLE dml_items (id INTEGER PRIMARY KEY, label TEXT)")
        await async_cur.execute("INSERT INTO dml_items (id, label) VALUES (?, ?)", (1, "v1"))
        await async_cur.execute("UPDATE dml_items SET label = 'RETURNING' WHERE id = ?", (1,))
        assert async_cur.rowcount == 1
        await async_cur.execute("DELETE FROM dml_items WHERE id = ?", (1,))
        assert async_cur.rowcount == 1
    finally:
        await raw_async.close()


@pytest.mark.parametrize(
    ("is_async", "plain_url", "vtb_url"),
    [
        (False, "sqlite+pysqlite:///plain.db", "sqlite+vertebra:///managed.db"),
        (True, "sqlite+aiosqlite:///plain.db", "sqlite+vertebra_async:///managed.db"),
    ],
    ids=["sync", "async"],
)
def test_alchemy_config_injects_broker_connect_args_only_for_vtb_urls(
    is_async: bool,
    plain_url: str,
    vtb_url: str,
) -> None:
    """Verify standard SQLAlchemy dialects exclude Vertebra-specific connect_args while +vertebra dialects inject them."""
    transport = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0))
    factory = create_async_alchemy_config if is_async else create_sync_alchemy_config
    try:
        plain_cfg = factory(plain_url, broker=transport)
        plain_connect_args = plain_cfg.engine_config.connect_args
        assert not isinstance(plain_connect_args, dict) or not any(
            key in plain_connect_args for key in ("url", "broker", "lease_managed")
        )

        vtb_cfg = factory(vtb_url, broker=transport)
        vtb_connect_args = vtb_cfg.engine_config.connect_args
        assert isinstance(vtb_connect_args, dict)
        assert vtb_connect_args["url"] == vtb_url
        assert vtb_connect_args["broker"] is transport
        assert vtb_connect_args["lease_managed"] is True
    finally:
        transport.close()


def test_sqlalchemy_and_alchemy_extensions_import_without_sqlspec() -> None:
    """Verify SQLAlchemy and Advanced Alchemy extensions operate cleanly with sqlspec blocked."""
    modules = (
        "vertebra.extensions.sqlalchemy",
        "vertebra.extensions.sqlalchemy.pool",
        "vertebra.extensions.sqlalchemy.dialects",
        "vertebra.extensions.alchemy",
    )
    script = (
        "import importlib, sys; "
        "sys.modules['sqlspec'] = None; "
        f"[importlib.import_module(name) for name in {modules!r}]; "
        "from vertebra.extensions.alchemy import create_sync_alchemy_config; "
        "from vertebra.extensions.sqlalchemy.pool import SyncBrokerPool; "
        "from vertebra.extensions.broker import BrokerConfig, SyncBrokerTransport; "
        "t = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0)); "
        "cfg = create_sync_alchemy_config('sqlite+vertebra:///:memory:', broker=t); "
        "p = SyncBrokerPool(broker=t, url='sqlite+vertebra:///%3Amemory%3A'); "
        "p.dispose(); t.close(); "
        "assert 'sqlspec' not in sys.modules or sys.modules['sqlspec'] is None"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr!r} stdout={proc.stdout!r}"


@pytest.mark.parametrize(
    ("sqlstate", "vendor_code", "is_transient", "expected"),
    [
        ("08006", None, True, True),
        ("08S01", None, False, True),
        ("57P01", None, False, True),
        ("57P02", None, False, True),
        ("57P03", None, False, True),
        (None, 3113, False, True),
        (None, 2006, False, True),
        ("40001", None, True, False),
        ("40P01", None, True, False),
    ],
)
def test_base_dialect_driver_connection_terminate_and_disconnect(
    sqlstate: str | None,
    vendor_code: int | None,
    is_transient: bool,
    expected: bool,
) -> None:
    """Verify get_driver_connection, do_terminate, import_dbapi metadata, and SQLSTATE disconnect matching."""

    class _FakeError(Exception):
        sqlstate: str | None
        vendor_code: int | None
        is_transient: bool

    err = _FakeError("transient database status")
    err.sqlstate = sqlstate
    err.vendor_code = vendor_code
    err.is_transient = is_transient

    sync_pg = cast("Any", SyncPostgreSQLDialect)()
    async_pg = cast("Any", AsyncPostgreSQLDialect)()
    sync_mysql = cast("Any", SyncMySQLDialect)()
    assert sync_pg.is_disconnect(err) is expected
    assert async_pg.is_disconnect(err) is expected
    assert sync_mysql.is_disconnect(err) is expected

    class _BrokenStrError(Exception):
        def __str__(self) -> str:
            raise RuntimeError("broken str")

    assert sync_mysql.is_disconnect(_BrokenStrError()) is False

    class _TerminableConn:
        def __init__(self) -> None:
            self.terminated = False
            self.closed = False

        def terminate(self) -> None:
            self.terminated = True

        def close(self) -> None:
            self.closed = True

    sync_conn = _TerminableConn()
    assert sync_pg.get_driver_connection(sync_conn) is sync_conn
    sync_pg.do_terminate(sync_conn)
    assert sync_conn.terminated is True

    raw_async = _TerminableConn()
    adapted_stub = type("_AdaptedStub", (), {"_connection": raw_async, "terminate": raw_async.terminate})()
    assert async_pg.get_driver_connection(adapted_stub) is raw_async
    raw_async.terminated = False
    async_pg.do_terminate(adapted_stub)
    assert raw_async.terminated is True

    assert not hasattr(SyncPostgreSQLDialect.import_dbapi(), "sqlite_version")
    assert not hasattr(AsyncPostgreSQLDialect.import_dbapi(), "sqlite_version")
    assert hasattr(SyncSQLiteDialect.import_dbapi(), "sqlite_version")
    assert hasattr(AsyncSQLiteDialect.import_dbapi(), "sqlite_version")


@pytest.mark.parametrize(
    ("asynchronous", "version_text", "expected_tuple", "expected_native_bool"),
    [
        (False, "23.4.0.24.05", (23, 4, 0, 24, 5), True),
        (False, "19.3.0.0.0", (19, 3, 0, 0, 0), False),
        (True, "23.4.0.24.05", (23, 4, 0, 24, 5), True),
        (True, "19.3.0.0.0", (19, 3, 0, 0, 0), False),
    ],
)
async def test_oracle_get_server_version_info_queries_and_initializes_capabilities(
    asynchronous: bool,
    version_text: str,
    expected_tuple: tuple[int, ...],
    expected_native_bool: bool,
) -> None:
    """Verify sync and async Oracle dialects query product_component_version and initialize capabilities."""

    class _SyncOracleVersionCursor:
        _rows: list[tuple[Any, ...]]
        description: tuple[tuple[Any, ...], ...] | None
        rowcount: int

        def __init__(self, driver: "_SyncOracleVersionDriver") -> None:
            self._driver = driver
            self._rows = []
            self.description = None
            self.rowcount = -1

        def execute(self, sql: str, parameters: Any = ()) -> "_SyncOracleVersionCursor":
            rows, cols = self._driver.execute_with_description(sql, parameters)
            self._rows = list(rows)
            self.description = tuple((c, None, None, None, None, None, None) for c in cols) if cols else None
            self.rowcount = len(self._rows)
            return self

        def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows.pop(0) if self._rows else None

        def fetchall(self) -> list[tuple[Any, ...]]:
            rows, self._rows = self._rows, []
            return rows

        def setinputsizes(self, *sizes: Any, **kw: Any) -> None:
            _ = (sizes, kw)

        def close(self) -> None:
            self._rows.clear()

    class _SyncOracleVersionDriver:
        def __init__(self, version_value: str | None) -> None:
            self._version_value = version_value
            self.queries: list[str] = []

        def cursor(self, *, lazy_begin: bool = False) -> _SyncOracleVersionCursor:
            _ = lazy_begin
            return _SyncOracleVersionCursor(self)

        def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            _ = parameters
            self.queries.append(sql)
            if "product_component_version" in sql:
                rows = [(self._version_value,)] if self._version_value is not None else []
                return rows, ("VERSION",)
            if "current_schema" in sql:
                return [("APP_OWNER",)], ("SCHEMA",)
            if "v$parameter" in sql:
                rows = [(self._version_value,)] if self._version_value is not None else []
                return rows, ("VALUE",)
            return [], None

        def commit(self) -> None:
            return None

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    class _AsyncOracleVersionCursor:
        _rows: list[tuple[Any, ...]]
        description: tuple[tuple[Any, ...], ...] | None
        rowcount: int

        def __init__(self, driver: "_AsyncOracleVersionDriver") -> None:
            self._driver = driver
            self._rows = []
            self.description = None
            self.rowcount = -1

        async def execute(self, sql: str, parameters: Any = ()) -> "_AsyncOracleVersionCursor":
            rows, cols = await self._driver.execute_with_description(sql, parameters)
            self._rows = list(rows)
            self.description = tuple((c, None, None, None, None, None, None) for c in cols) if cols else None
            self.rowcount = len(self._rows)
            return self

        async def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows.pop(0) if self._rows else None

        async def fetchall(self) -> list[tuple[Any, ...]]:
            rows, self._rows = self._rows, []
            return rows

        def setinputsizes(self, *sizes: Any, **kw: Any) -> None:
            _ = (sizes, kw)

        async def close(self) -> None:
            self._rows.clear()

    class _AsyncOracleVersionDriver:
        def __init__(self, version_value: str | None) -> None:
            self._version_value = version_value
            self.queries: list[str] = []

        def cursor(self, *, lazy_begin: bool = False) -> _AsyncOracleVersionCursor:
            _ = lazy_begin
            return _AsyncOracleVersionCursor(self)

        async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            _ = parameters
            self.queries.append(sql)
            if "product_component_version" in sql:
                rows = [(self._version_value,)] if self._version_value is not None else []
                return rows, ("VERSION",)
            if "current_schema" in sql:
                return [("APP_OWNER",)], ("SCHEMA",)
            if "v$parameter" in sql:
                rows = [(self._version_value,)] if self._version_value is not None else []
                return rows, ("VALUE",)
            return [], None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def close(self) -> None:
            return None

    if asynchronous:
        async_driver = _AsyncOracleVersionDriver(version_text)
        async_engine = create_async_engine(
            "oracle+vertebra_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vertebra_async://localhost", driver=async_driver),
        )
        try:
            async with async_engine.connect():
                assert async_engine.dialect.server_version_info == expected_tuple
                assert async_engine.dialect.supports_native_boolean is expected_native_bool
                assert any("product_component_version" in q for q in async_driver.queries)
        finally:
            await async_engine.dispose()

        bad_driver = _AsyncOracleVersionDriver("not-a-version")
        bad_engine = create_async_engine(
            "oracle+vertebra_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vertebra_async://localhost", driver=bad_driver),
        )
        try:
            with pytest.raises(sa_exc.DBAPIError):
                async with bad_engine.connect():
                    pass
        finally:
            await bad_engine.dispose()
        return

    sync_driver = _SyncOracleVersionDriver(version_text)
    sync_engine = create_engine(
        "oracle+vertebra://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vertebra://localhost", driver=sync_driver),
    )
    try:
        with sync_engine.connect():
            assert sync_engine.dialect.server_version_info == expected_tuple
            assert sync_engine.dialect.supports_native_boolean is expected_native_bool
            assert any("product_component_version" in q for q in sync_driver.queries)
    finally:
        sync_engine.dispose()

    bad_sync_driver = _SyncOracleVersionDriver(None)
    bad_sync_engine = create_engine(
        "oracle+vertebra://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vertebra://localhost", driver=bad_sync_driver),
    )
    try:
        with pytest.raises(sa_exc.DBAPIError), bad_sync_engine.connect():
            pass
    finally:
        bad_sync_engine.dispose()


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_oracle_execution_context_returning_into_cursor_var(asynchronous: bool) -> None:
    """Verify INSERT ... RETURNING ... INTO executes via cursor.var() and out_binds on sync and async Oracle."""
    meta = MetaData()
    items = Table(
        "items",
        meta,
        Column("id", Integer, primary_key=True),
        Column("name", String(64)),
    )

    class _FakeOutVar:
        def __init__(self, type_code: Any, size: int = 0, arraysize: int = 1, outconverter: Any = None) -> None:
            self.type_code = type_code
            self.size = size
            self.arraysize = arraysize
            self.outconverter = outconverter
            self.values: list[list[Any]] = [[]]

        def setvalue(self, pos: int, value: Any) -> None:
            while len(self.values) <= pos:
                self.values.append([])
            self.values[pos] = [value]

        def getvalue(self, pos: int = 0) -> Any:
            vals = self.values[pos]
            raw = vals[0] if vals else None
            if self.outconverter is not None and raw is not None:
                return self.outconverter(raw)
            return raw

    class _SyncOracleReturningCursor:
        _rows: list[tuple[Any, ...]]
        description: tuple[tuple[Any, ...], ...] | None
        rowcount: int

        def __init__(self, driver: "_SyncOracleReturningDriver") -> None:
            self._driver = driver
            self._rows = []
            self.description = None
            self.rowcount = -1

        def var(self, type_code: Any, size: int = 0, arraysize: int = 1, outconverter: Any = None) -> _FakeOutVar:
            return self._driver.var(type_code, size=size, arraysize=arraysize, outconverter=outconverter)

        def execute(self, sql: str, parameters: Any = ()) -> "_SyncOracleReturningCursor":
            rows, cols = self._driver.execute_with_description(sql, parameters)
            self._rows = list(rows)
            self.description = tuple((c, None, None, None, None, None, None) for c in cols) if cols else None
            self.rowcount = len(self._rows)
            return self

        def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows.pop(0) if self._rows else None

        def fetchall(self) -> list[tuple[Any, ...]]:
            rows, self._rows = self._rows, []
            return rows

        def setinputsizes(self, *sizes: Any, **kw: Any) -> None:
            _ = (sizes, kw)

        def close(self) -> None:
            self._rows.clear()

    class _SyncOracleReturningDriver:
        server_version_info = (23, 4, 0, 0, 0)

        def __init__(self) -> None:
            self.executed: list[tuple[str, Any]] = []
            self.var_calls: list[tuple[Any, int]] = []
            self.out_binds: dict[str, Any] = {}

        def cursor(self, *, lazy_begin: bool = False) -> _SyncOracleReturningCursor:
            _ = lazy_begin
            return _SyncOracleReturningCursor(self)

        def var(self, type_code: Any, size: int = 0, arraysize: int = 1, outconverter: Any = None) -> _FakeOutVar:
            self.var_calls.append((type_code, arraysize))
            return _FakeOutVar(type_code, size=size, arraysize=arraysize, outconverter=outconverter)

        def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            self.executed.append((sql, parameters))
            if "current_schema" in sql:
                return [("APP_OWNER",)], ("SCHEMA",)
            if "v$parameter" in sql:
                return [("23.4.0.0.0",)], ("VALUE",)
            if isinstance(parameters, dict):
                self.out_binds = {"ret_0": 101, "ret_1": parameters.get("name", "widget")}
                for key in ("ret_0", "ret_1"):
                    if key in parameters and hasattr(parameters[key], "setvalue"):
                        parameters[key].setvalue(0, self.out_binds[key])
            return [], None

        def commit(self) -> None:
            return None

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    class _AsyncOracleReturningCursor:
        _rows: list[tuple[Any, ...]]
        description: tuple[tuple[Any, ...], ...] | None
        rowcount: int

        def __init__(self, driver: "_AsyncOracleReturningDriver") -> None:
            self._driver = driver
            self._rows = []
            self.description = None
            self.rowcount = -1

        def var(self, type_code: Any, size: int = 0, arraysize: int = 1, outconverter: Any = None) -> _FakeOutVar:
            return self._driver.var(type_code, size=size, arraysize=arraysize, outconverter=outconverter)

        async def execute(self, sql: str, parameters: Any = ()) -> "_AsyncOracleReturningCursor":
            rows, cols = await self._driver.execute_with_description(sql, parameters)
            self._rows = list(rows)
            self.description = tuple((c, None, None, None, None, None, None) for c in cols) if cols else None
            self.rowcount = len(self._rows)
            return self

        async def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows.pop(0) if self._rows else None

        async def fetchall(self) -> list[tuple[Any, ...]]:
            rows, self._rows = self._rows, []
            return rows

        def setinputsizes(self, *sizes: Any, **kw: Any) -> None:
            _ = (sizes, kw)

        async def close(self) -> None:
            self._rows.clear()

    class _AsyncOracleReturningDriver:
        server_version_info = (23, 4, 0, 0, 0)

        def __init__(self) -> None:
            self.executed: list[tuple[str, Any]] = []
            self.var_calls: list[tuple[Any, int]] = []
            self.out_binds: dict[str, Any] = {}

        def cursor(self, *, lazy_begin: bool = False) -> _AsyncOracleReturningCursor:
            _ = lazy_begin
            return _AsyncOracleReturningCursor(self)

        def var(self, type_code: Any, size: int = 0, arraysize: int = 1, outconverter: Any = None) -> _FakeOutVar:
            self.var_calls.append((type_code, arraysize))
            return _FakeOutVar(type_code, size=size, arraysize=arraysize, outconverter=outconverter)

        async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
            self.executed.append((sql, parameters))
            if "current_schema" in sql:
                return [("APP_OWNER",)], ("SCHEMA",)
            if "v$parameter" in sql:
                return [("23.4.0.0.0",)], ("VALUE",)
            if isinstance(parameters, dict):
                self.out_binds = {"ret_0": 101, "ret_1": parameters.get("name", "widget")}
                for key in ("ret_0", "ret_1"):
                    if key in parameters and hasattr(parameters[key], "setvalue"):
                        parameters[key].setvalue(0, self.out_binds[key])
            return [], None

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def close(self) -> None:
            return None

    stmt_one = insert(items).values(name="widget").returning(items.c.id)
    stmt_two = insert(items).values(name="gadget").returning(items.c.id, items.c.name)

    if asynchronous:
        async_driver = _AsyncOracleReturningDriver()
        async_engine = create_async_engine(
            "oracle+vertebra_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vertebra_async://localhost", driver=async_driver),
        )
        try:
            async with async_engine.begin() as async_conn:
                async_res_one = await async_conn.execute(stmt_one)
                assert async_res_one.scalar_one() == 101
                async_res_two = await async_conn.execute(stmt_two)
                assert async_res_two.one() == (101, "gadget")
            returning_sqls = [sql for sql, _ in async_driver.executed if "INSERT INTO items" in sql]
            assert len(returning_sqls) == 2
            assert "RETURNING items.id INTO :ret_0" in returning_sqls[0]
            assert "RETURNING items.id, items.name INTO :ret_0, :ret_1" in returning_sqls[1]
            assert all(arraysize == 1 for _, arraysize in async_driver.var_calls)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _SyncOracleReturningDriver()
    sync_engine = create_engine(
        "oracle+vertebra://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vertebra://localhost", driver=sync_driver),
    )
    try:
        with sync_engine.begin() as sync_conn:
            sync_res_one = sync_conn.execute(stmt_one)
            assert sync_res_one.scalar_one() == 101
            sync_res_two = sync_conn.execute(stmt_two)
            assert sync_res_two.one() == (101, "gadget")
        returning_sqls = [sql for sql, _ in sync_driver.executed if "INSERT INTO items" in sql]
        assert len(returning_sqls) == 2
        assert "RETURNING items.id INTO :ret_0" in returning_sqls[0]
        assert "RETURNING items.id, items.name INTO :ret_0, :ret_1" in returning_sqls[1]
        assert all(arraysize == 1 for _, arraysize in sync_driver.var_calls)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize("dialect_cls", [SyncOracleDialect, AsyncOracleDialect])
@pytest.mark.parametrize(
    ("message", "vendor_code", "sqlstate", "expected"),
    [
        ("ORA-03113: end-of-file on communication channel", None, None, True),
        ("ORA-03114: not connected to ORACLE", None, None, True),
        ("ORA-01012: not logged on", None, None, True),
        ("not connected", None, None, True),
        ("session killed", 28, None, True),
        ("shutdown in progress", 1033, None, True),
        ("immediate shutdown", 1089, None, True),
        ("lost contact", 3135, None, True),
        ("listener closed connection", 12537, None, True),
        ("transport failure", None, "08006", True),
        ("ORA-00001: unique constraint violated", 1, "23000", False),
        ("duplicate key value", None, "23505", False),
        ("serialization failure", None, "40001", False),
    ],
)
def test_oracle_is_disconnect_codes(
    dialect_cls: type[Any],
    message: str,
    vendor_code: int | None,
    sqlstate: str | None,
    expected: bool,
) -> None:
    """Verify Oracle disconnect detection matches ORA codes and 08* SQLSTATEs without false positives."""

    class _OracleErr(Exception):
        vendor_code: int | None
        sqlstate: str | None

    err = _OracleErr(message)
    err.vendor_code = vendor_code
    err.sqlstate = sqlstate
    dialect = dialect_cls()
    assert dialect.is_disconnect(err) is expected


@pytest.mark.parametrize(
    ("is_async", "url_str", "expected_is_file", "expected_pool_name"),
    [
        (False, "sqlite+vertebra:///:memory:", False, "StaticPool"),
        (False, "sqlite+vertebra:///%3Amemory%3A", False, "StaticPool"),
        (False, "sqlite+vertebra:///file:memdb1?mode=memory&cache=shared", False, "StaticPool"),
        (False, "sqlite+vertebra://", False, "StaticPool"),
        (False, "sqlite+vertebra:///app_data.db", True, "QueuePool"),
        (False, "sqlite+vertebra:///app_data.db?shm_broker=true", True, "NullPool"),
        (True, "sqlite+vertebra_async:///:memory:", False, "StaticPool"),
        (True, "sqlite+vertebra_async:///%3Amemory%3A", False, "StaticPool"),
        (True, "sqlite+vertebra_async:///file:memdb1?mode=memory&cache=shared", False, "StaticPool"),
        (True, "sqlite+vertebra_async:///app_data.db", True, "AsyncAdaptedQueuePool"),
        (True, "sqlite+vertebra_async:///app_data.db?shm_broker=true", True, "NullPool"),
    ],
)
def test_sqlite_is_url_file_db_and_pool_selection(
    is_async: bool,
    url_str: str,
    expected_is_file: bool,
    expected_pool_name: str,
) -> None:
    """Verify SQLite _is_url_file_db and get_pool_class match SQLAlchemy memory and broker rules."""
    dialect_cls: Any = AsyncSQLiteDialect if is_async else SyncSQLiteDialect
    url = make_url(url_str)
    assert dialect_cls._is_url_file_db(url) is expected_is_file
    assert dialect_cls.get_pool_class(url).__name__ == expected_pool_name

    if not is_async and expected_pool_name == "StaticPool" and "mode=memory" in url_str:
        engine = create_engine(url_str)
        try:
            assert isinstance(engine.pool, StaticPool)
        finally:
            engine.dispose()


def test_sqlite_get_pool_class_broker_routes_to_bound_broker_pool(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify SQLite ?broker=true returns a bound SyncBrokerPool / AsyncBrokerPool from DatabaseRegistry."""
    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    db_path = tmp_path / "brokered.db"
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        sync_pool_cls = SyncSQLiteDialect.get_pool_class(make_url(f"sqlite+vertebra:///{db_path}?broker=true"))
        async_pool_cls = AsyncSQLiteDialect.get_pool_class(make_url(f"sqlite+vertebra_async:///{db_path}?broker=true"))
        assert issubclass(sync_pool_cls, SyncBrokerPool)
        assert issubclass(async_pool_cls, AsyncBrokerPool)
    finally:
        fake_broker.close()


async def test_sqlite_do_ping_leaves_no_open_transaction() -> None:
    """Verify SQLite do_ping with pool_pre_ping=True executes SELECT 1 without leaving an open transaction."""
    sync_dialect = cast("Any", SyncSQLiteDialect)()
    sync_conn = SyncDBAPIConnection("sqlite+vertebra:///:memory:", autocommit=False, share_pool=False)
    try:
        assert sync_conn.autocommit is False
        assert sync_dialect.do_ping(sync_conn) is True
        assert sync_conn.autocommit is False
        assert sync_conn.driver is not None
        assert getattr(sync_conn.driver, "in_transaction", None) is False
    finally:
        sync_conn.close()

    sync_engine = create_engine("sqlite+vertebra:///:memory:", pool_pre_ping=True)
    try:
        with sync_engine.connect() as conn:
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        with sync_engine.connect() as conn:
            raw_conn = conn.connection.dbapi_connection
            assert raw_conn is not None
            assert raw_conn.driver.in_transaction is False
            assert conn.exec_driver_sql("SELECT 2").scalar() == 2
    finally:
        sync_engine.dispose()

    async_dialect = cast("Any", AsyncSQLiteDialect)()
    async_driver = AsyncSQLiteDriver()
    async_raw_conn = AsyncDBAPIConnection(driver=async_driver, autocommit=False, share_pool=False)
    async_dbapi = AsyncSQLAlchemyDBAPI(dialect="sqlite")
    adapted = SQLAlchemyAsyncConnection(async_dbapi, cast("Any", async_raw_conn))
    try:
        assert await greenlet_spawn(async_dialect.do_ping, adapted) is True
        assert async_raw_conn.autocommit is False
        assert async_driver.in_transaction is False
    finally:
        await greenlet_spawn(adapted.close)

    async_engine = create_async_engine("sqlite+vertebra_async:///:memory:", pool_pre_ping=True)
    try:
        async with async_engine.connect() as aconn:
            res = await aconn.exec_driver_sql("SELECT 1")
            assert res.scalar() == 1
        async with async_engine.connect() as aconn:
            res = await aconn.exec_driver_sql("SELECT 2")
            assert res.scalar() == 2
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize("dialect_cls", [SyncSQLiteDialect, AsyncSQLiteDialect])
async def test_sqlite_is_disconnect_closed_connection(dialect_cls: type[Any]) -> None:
    """Verify SQLite is_disconnect matches closed-database errors and 08* SQLSTATEs cleanly."""
    dialect = dialect_cls()
    assert dialect.is_disconnect(ProgrammingError("Cannot operate on a closed database.")) is True
    assert dialect.is_disconnect(OperationalError("Cannot operate on a closed database.")) is True
    assert dialect.is_disconnect(InterfaceError("Cannot operate on a closed connection.")) is True
    assert dialect.is_disconnect(ProgrammingError("near syntax error")) is False

    class _SqlstateErr(Exception):
        sqlstate: str

    err_08 = _SqlstateErr("broken")
    err_08.sqlstate = "08006"
    assert dialect.is_disconnect(err_08) is True

    err_constraint = _SqlstateErr("unique")
    err_constraint.sqlstate = "23505"
    assert dialect.is_disconnect(err_constraint) is False

    if dialect_cls is SyncSQLiteDialect:
        conn = SyncDBAPIConnection("sqlite+vertebra:///:memory:", share_pool=False)
        conn.close()
        with pytest.raises(Exception) as exc_info:
            conn.cursor().execute("SELECT 1")
        assert dialect.is_disconnect(exc_info.value) is True
    else:
        aconn = AsyncDBAPIConnection("sqlite+vertebra_async:///:memory:", share_pool=False)
        await aconn.close()
        with pytest.raises(Exception) as aexc_info:
            await aconn.cursor().execute("SELECT 1")
        assert dialect.is_disconnect(aexc_info.value) is True


@pytest.mark.parametrize(
    ("mode", "url"),
    [
        pytest.param("sync", "sqlite+vertebra:///:memory:", id="sync-sqlite"),
        pytest.param("sync", "duckdb+vertebra:///:memory:", id="sync-duckdb"),
        pytest.param("async", "sqlite+vertebra_async:///:memory:", id="async-sqlite"),
        pytest.param("async", "duckdb+vertebra_async:///:memory:", id="async-duckdb"),
    ],
)
async def test_sqlalchemy_engines_run_on_native_cursor(mode: Literal["sync", "async"], url: str) -> None:
    """Verify sync and async sqlite/duckdb SQLAlchemy engines execute on native cursors with rollback support."""
    if mode == "sync":
        engine = create_engine(url)
        try:
            raw_conn = engine.raw_connection()
            try:
                raw_conn.cursor().close()
            finally:
                raw_conn.close()
            with engine.begin() as conn:
                conn.execute(text("CREATE TABLE native_items (id INTEGER, name VARCHAR(64))"))
                conn.execute(text("INSERT INTO native_items (id, name) VALUES (1, 'alpha')"))
                conn.execute(text("INSERT INTO native_items (id, name) VALUES (2, 'beta')"))
            with engine.connect() as conn:
                assert conn.execute(text("SELECT id, name FROM native_items ORDER BY id")).fetchall() == [
                    (1, "alpha"),
                    (2, "beta"),
                ]
                conn.execute(text("INSERT INTO native_items (id, name) VALUES (3, 'rolled_back')"))
                conn.rollback()
                assert conn.execute(text("SELECT id, name FROM native_items ORDER BY id")).fetchall() == [
                    (1, "alpha"),
                    (2, "beta"),
                ]
        finally:
            engine.dispose()
        return

    aengine = create_async_engine(url)
    try:
        async with aengine.connect() as aconn:
            araw = await aconn.get_raw_connection()
            driver_conn: Any = araw.driver_connection
            assert driver_conn is not None
            native_cursor = driver_conn.cursor()
            assert type(native_cursor).__name__ in {"AsyncSQLiteCursor", "AsyncDuckDBCursor"}
            await native_cursor.close()
        async with aengine.begin() as aconn:
            await aconn.execute(text("CREATE TABLE native_async_items (id INTEGER, name VARCHAR(64))"))
            await aconn.execute(text("INSERT INTO native_async_items (id, name) VALUES (1, 'alpha')"))
            await aconn.execute(text("INSERT INTO native_async_items (id, name) VALUES (2, 'beta')"))
        async with aengine.connect() as aconn:
            assert (await aconn.execute(text("SELECT id, name FROM native_async_items ORDER BY id"))).fetchall() == [
                (1, "alpha"),
                (2, "beta"),
            ]
            await aconn.execute(text("INSERT INTO native_async_items (id, name) VALUES (3, 'rolled_back')"))
            await aconn.rollback()
            assert (await aconn.execute(text("SELECT id, name FROM native_async_items ORDER BY id"))).fetchall() == [
                (1, "alpha"),
                (2, "beta"),
            ]
    finally:
        await aengine.dispose()


def test_sqlalchemy_native_cursor_integrity_error_and_lastrowid() -> None:
    """Verify sqlite+vertebra surfaces sqlalchemy.exc.IntegrityError and populated inserted_primary_key."""
    metadata = MetaData()
    items = Table(
        "native_pk_items",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(64), nullable=False),
    )

    engine = create_engine("sqlite+vertebra:///:memory:")
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)

        with engine.begin() as conn:
            first_res = conn.execute(items.insert().values(name="alpha"))
            assert first_res.inserted_primary_key == (1,)
            second_res = conn.execute(items.insert().values(name="beta"))
            assert second_res.inserted_primary_key == (2,)

        with engine.connect() as conn:
            with pytest.raises(sa_exc.IntegrityError):
                conn.execute(items.insert().values(id=1, name="duplicate"))
            conn.rollback()
    finally:
        engine.dispose()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_oracle_dbapi_native_cursor_type_and_out_bind_var(asynchronous: bool) -> None:
    """Verify Oracle DB-API connections return native cursors and cursor.var(NUMBER) yields OracleOutBindVar."""

    class _OutBindBlockClient(StubSyncOracleClient):
        def execute(
            self,
            sql: str,
            params: Any = None,
            *,
            out_binds: Any = None,
            fetch_decimals: bool = False,
            enable_lowercase_column_names: bool | None = None,
        ) -> _oracle_native.OracleQueryResult:
            _ = (fetch_decimals, enable_lowercase_column_names)
            self.calls.append(("execute", {"sql": sql, "params": params, "out_binds": out_binds}))
            return _oracle_native.OracleQueryResult([], [], rowcount=1, out_binds={"out_val": 99})

    if not asynchronous:
        sync_driver = SyncOracleDriver(OracleConfig(), client=_OutBindBlockClient())
        conn = SyncDBAPIConnection(
            "oracle+vertebra://scott:test-token-placeholder@localhost:1521/freepdb1",
            driver=sync_driver,
            share_pool=False,
        )
        try:
            cur = conn.cursor()
            out_var = cur.var(NUMBER)
            assert isinstance(out_var, _oracle_native.OracleOutBindVar)
            cur.execute("BEGIN :out_val := 99; END;", {"out_val": out_var})
            assert out_var.getvalue() == 99
        finally:
            conn.close()
        return

    async_stub = StubAsyncOracleClient()
    async_stub._sync = _OutBindBlockClient()
    async_driver = AsyncOracleDriver(OracleConfig(), client=async_stub)
    async_conn = AsyncDBAPIConnection(
        "oracle+vertebra_async://scott:test-token-placeholder@localhost:1521/freepdb1",
        driver=async_driver,
        share_pool=False,
    )
    try:
        acur = async_conn.cursor()
        aout_var = acur.var(NUMBER)
        assert isinstance(aout_var, _oracle_native.OracleOutBindVar)
        await acur.execute("BEGIN :out_val := 99; END;", {"out_val": aout_var})
        assert aout_var.getvalue() == 99
    finally:
        await async_conn.close()


def test_sqlite_vtb_engine_cursor_is_native_cursor() -> None:
    """Verify sqlite+vertebra raw_connection().cursor() returns SyncSQLiteCursor and execute scalar works."""
    engine = create_engine("sqlite+vertebra:///:memory:")
    try:
        raw_conn = engine.raw_connection()
        try:
            raw_cur = raw_conn.cursor()
            try:
                cur_obj: object = raw_cur
                assert isinstance(cur_obj, SyncSQLiteCursor)
            finally:
                raw_cur.close()
        finally:
            raw_conn.close()

        with engine.connect() as connection:
            assert connection.execute(text("select 1")).scalar() == 1
    finally:
        engine.dispose()


def test_sqlite_dialect_defaults_max_readers_zero_and_respects_override(tmp_path: Path) -> None:
    """Verify SQLite +vertebra/+vertebra_async dialects default max_readers=0, extract URL overrides, and honor connect_args."""
    db_path = tmp_path / "dialect_readers.db"
    sync_dialect = cast("Any", SyncSQLiteDialect)()
    async_dialect = cast("Any", AsyncSQLiteDialect)()

    _, default_kwargs = sync_dialect.create_connect_args(make_url(f"sqlite+vertebra:///{db_path}"))
    assert default_kwargs["max_readers"] == 0

    _, url_override_kwargs = async_dialect.create_connect_args(
        make_url(f"sqlite+vertebra_async:///{db_path}?max_readers=3")
    )
    assert url_override_kwargs["max_readers"] == 3
    assert "max_readers" not in url_override_kwargs["url"]

    engine = create_engine(f"sqlite+vertebra:///{db_path}", connect_args={"share_pool": False})
    try:
        raw = engine.raw_connection()
        try:
            driver = cast("Any", raw.driver_connection).driver
            assert driver.config.max_readers == 0
        finally:
            raw.close()
    finally:
        engine.dispose()

    override_engine = create_engine(
        f"sqlite+vertebra:///{db_path}",
        connect_args={"share_pool": False, "max_readers": 2},
    )
    try:
        raw_override = override_engine.raw_connection()
        try:
            override_driver = cast("Any", raw_override.driver_connection).driver
            assert override_driver.config.max_readers == 2
        finally:
            raw_override.close()
    finally:
        override_engine.dispose()


async def test_async_sqlite_sqlalchemy_reads_succeed_while_writer_holds_lock(tmp_path: Path) -> None:
    """Verify sqlite+vertebra_async concurrent SELECTs do not block when another WAL connection holds BEGIN IMMEDIATE."""
    db_path = tmp_path / "wal_read_concurrency.db"
    setup = SyncSQLiteDriver(SQLiteConfig(path=str(db_path), wal_mode=True, max_readers=0))
    try:
        setup.execute("CREATE TABLE world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)")
        for idx in range(1, 21):
            setup.execute("INSERT INTO world (id, randomnumber) VALUES (?, ?)", (idx, idx * 7))
        setup.begin()
        setup.execute("UPDATE world SET randomnumber = 999 WHERE id = 1")

        engine = create_async_engine(
            f"sqlite+vertebra_async:///{db_path}",
            pool_size=8,
            connect_args={"share_pool": False},
        )
        try:

            async def _read_one(row_id: int) -> int:
                async with engine.connect() as conn:
                    res = await conn.execute(text("SELECT randomnumber FROM world WHERE id = :id"), {"id": row_id})
                    return int(res.scalar_one())

            values = await asyncio.wait_for(
                asyncio.gather(*(_read_one((i % 20) + 1) for i in range(40))),
                timeout=2.0,
            )
            assert values == [((i % 20) + 1) * 7 for i in range(40)]
        finally:
            await engine.dispose()
    finally:
        with contextlib.suppress(Exception):
            setup.rollback()
        setup.close()


async def test_async_sqlite_sqlalchemy_concurrent_read_modify_write_sessions(tmp_path: Path) -> None:
    """Verify concurrent sqlite+vertebra_async read-then-write sessions commit cleanly without SQLITE_BUSY upgrades."""
    db_path = tmp_path / "wal_rmw.db"
    setup = SyncSQLiteDriver(SQLiteConfig(path=str(db_path), wal_mode=True, max_readers=0))
    try:
        setup.execute("CREATE TABLE world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)")
        for idx in range(1, 21):
            setup.execute("INSERT INTO world (id, randomnumber) VALUES (?, ?)", (idx, idx))
    finally:
        setup.close()

    engine = create_async_engine(
        f"sqlite+vertebra_async:///{db_path}",
        pool_size=6,
        connect_args={"share_pool": False},
    )
    try:

        async def _update_row(row_id: int, new_val: int) -> int:
            async with engine.begin() as conn:
                current = int(
                    (
                        await conn.execute(text("SELECT randomnumber FROM world WHERE id = :id"), {"id": row_id})
                    ).scalar_one()
                )
                assert current == row_id
                await conn.execute(
                    text("UPDATE world SET randomnumber = :val WHERE id = :id"),
                    {"val": new_val, "id": row_id},
                )
                return new_val

        results = await asyncio.gather(*(_update_row(i, i * 100) for i in range(1, 21)))
        assert results == [i * 100 for i in range(1, 21)]
        async with engine.connect() as verify_conn:
            rows = (await verify_conn.execute(text("SELECT id, randomnumber FROM world ORDER BY id"))).all()
            assert [(int(r[0]), int(r[1])) for r in rows] == [(i, i * 100) for i in range(1, 21)]
    finally:
        await engine.dispose()


async def test_sqlite_sqlalchemy_begin_nested_savepoint_and_outer_rollback(tmp_path: Path) -> None:
    """Verify SQLAlchemy begin_nested SAVEPOINT opens an outer transaction and rolls back on outer abort."""
    sync_db = tmp_path / "nested_sync.db"
    sync_engine = create_engine(f"sqlite+vertebra:///{sync_db}", connect_args={"share_pool": False})
    try:
        with sync_engine.begin() as conn:
            conn.execute(text("CREATE TABLE nested_items (id INTEGER PRIMARY KEY)"))
        with sync_engine.connect() as conn:
            with conn.begin_nested():
                conn.execute(text("INSERT INTO nested_items VALUES (1)"))
            conn.rollback()
        with sync_engine.connect() as verify_conn:
            assert int(verify_conn.execute(text("SELECT COUNT(*) FROM nested_items")).scalar_one()) == 0
    finally:
        sync_engine.dispose()

    async_db = tmp_path / "nested_async.db"
    async_engine = create_async_engine(f"sqlite+vertebra_async:///{async_db}", connect_args={"share_pool": False})
    try:
        async with async_engine.begin() as conn:
            await conn.execute(text("CREATE TABLE nested_items (id INTEGER PRIMARY KEY)"))
        async with async_engine.connect() as conn:
            async with conn.begin_nested():
                await conn.execute(text("INSERT INTO nested_items VALUES (1)"))
            await conn.rollback()
        async with async_engine.connect() as verify_conn:
            count = int((await verify_conn.execute(text("SELECT COUNT(*) FROM nested_items"))).scalar_one())
            assert count == 0
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize(
    "dialect_name",
    [
        "postgresql.vertebra",
        "mysql.vertebra",
        "sqlite.vertebra",
        "oracle.vertebra",
        "mssql.vertebra",
        "duckdb.vertebra",
        "db2.vertebra",
        "sybase.vertebra",
        "databricks.vertebra",
        "snowflake.vertebra",
    ],
)
def test_sqlalchemy_vtb_dialect_nullpool_selection(dialect_name: str) -> None:
    """Verify SQLAlchemy +vertebra dialects select NullPool when shm_broker=true is enabled."""
    assert len(ALL_DIALECT_SCHEMES) == 26
    assert registry.load("mssql.vertebra") is SyncMSSQLDialect
    assert registry.load("duckdb.vertebra") is SyncDuckDBDialect
    dialect_cls = registry.load(dialect_name)
    broker_url = URL.create(dialect_name.replace(".", "+"), host="localhost", query={"shm_broker": "true"})
    assert dialect_cls.get_pool_class(broker_url) is NullPool


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+vertebra:///:memory:",
        "duckdb+vertebra:///:memory:",
    ],
)
def test_sqlalchemy_dbapi_embedded_engines_take_no_broker_lease(url: str) -> None:
    """Verify embedded DB-API connections run statements on the native cursor and take no broker lease."""
    if url.startswith("duckdb"):
        pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    broker = MockBroker()
    conn = SyncDBAPIConnection(url, broker=broker)
    cur = conn.cursor()
    cur.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    cur.execute("INSERT INTO items VALUES (1, 'vtb')")
    cur.execute("SELECT id, name FROM items")
    assert cur.fetchone() == (1, "vtb")
    cur.close()
    conn.close()
    assert broker.acquired == 0
    assert broker.released == 0


class _FakeMSSQLProtocolError(Exception):
    """Error double carrying sqlstate and vendor_code for dialect tests."""

    def __init__(self, message: str, *, sqlstate: str | None = None, vendor_code: int | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.vendor_code = vendor_code


class _FakeMSSQLProtocolCursor:
    """Minimal PEP 249 sync cursor backed by _FakeMSSQLSyncProtocolDriver."""

    def __init__(self, driver: "_FakeMSSQLSyncProtocolDriver") -> None:
        self._driver = driver
        self._rows: list[tuple[Any, ...]] = []
        self._pos = 0
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount = -1
        self.arraysize = 1

    def execute(self, sql: str, parameters: Any = ()) -> "_FakeMSSQLProtocolCursor":
        self._rows, self.description = self._driver.execute_with_description(sql, parameters)
        self._pos = 0
        self.rowcount = len(self._rows)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        n = self.arraysize if size is None else size
        batch = self._rows[self._pos : self._pos + n]
        self._pos += len(batch)
        return batch

    def fetchall(self) -> list[tuple[Any, ...]]:
        rest = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rest

    def nextset(self) -> bool | None:
        result = self._driver.nextset()
        if isinstance(result, tuple):
            self._rows, self.description = result
            self._pos = 0
            self.rowcount = len(self._rows)
            return True
        if result:
            return True
        self._rows = []
        self.description = None
        self._pos = 0
        self.rowcount = -1
        return None

    def close(self) -> None:
        self._rows = []


class _FakeMSSQLAsyncProtocolCursor:
    """Minimal PEP 249 async cursor backed by _FakeMSSQLAsyncProtocolDriver."""

    def __init__(self, sync_cursor: _FakeMSSQLProtocolCursor) -> None:
        self._sync = sync_cursor

    @property
    def description(self) -> tuple[tuple[Any, ...], ...] | None:
        return self._sync.description

    @property
    def rowcount(self) -> int:
        return self._sync.rowcount

    async def execute(self, sql: str, parameters: Any = ()) -> "_FakeMSSQLAsyncProtocolCursor":
        self._sync.execute(sql, parameters)
        return self

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._sync.fetchone()

    async def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._sync.fetchmany(size)

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return self._sync.fetchall()

    async def nextset(self) -> bool | None:
        return self._sync.nextset()

    async def close(self) -> None:
        self._sync.close()


class _FakeMSSQLSyncProtocolDriver:
    """Protocol-fake sync SQL Server driver supporting metadata, OUTPUT, and nextset()."""

    def __init__(
        self,
        *,
        fail_serverproperty: bool = False,
        server_version_info: tuple[int, ...] | None = None,
        leading_empty_sets: int = 0,
        spin_forever: bool = False,
    ) -> None:
        self.fail_serverproperty = fail_serverproperty
        if server_version_info is not None:
            self.server_version_info = server_version_info
        self.leading_empty_sets = leading_empty_sets
        self.spin_forever = spin_forever
        self.nextset_calls = 0
        self._pending_sets: list[tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]] = []
        self.queries: list[str] = []

    def cursor(self, *, lazy_begin: bool = False) -> _FakeMSSQLProtocolCursor:
        _ = lazy_begin
        return _FakeMSSQLProtocolCursor(self)

    def begin(self, isolation_level: str | None = None) -> None:
        _ = isolation_level

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None

    def nextset(self) -> Any:
        self.nextset_calls += 1
        if self.spin_forever:
            return ([], None)
        if not self._pending_sets:
            return False
        return self._pending_sets.pop(0)

    def execute_with_description(
        self,
        sql: str,
        parameters: Any = (),
    ) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]:
        _ = parameters
        self.queries.append(sql)
        upper = sql.upper()
        if "SERVERPROPERTY" in upper:
            if self.fail_serverproperty:
                raise ProgrammingError("SERVERPROPERTY unsupported")
            return [("16.0.1000.6",)], (("version", None, None, None, None, None, None),)
        if "@@VERSION" in upper:
            return (
                [("Microsoft SQL Server 2022 (RTM-CU12) - 16.0.4115.5 (X64)",)],
                (("version", None, None, None, None, None, None),),
            )
        if "CAST('TEST MAX SUPPORT'" in upper:
            return [("test max support",)], (("val", None, None, None, None, None, None),)
        if "FN_LISTEXTENDEDPROPERTY" in upper:
            return [(1,)], (("val", None, None, None, None, None, None),)
        if "SCHEMA_NAME()" in upper:
            return [("dbo",)], (("schema_name", None, None, None, None, None, None),)
        if "OUTPUT INSERTED." in upper or "OUTPUT DELETED." in upper:
            output_set = ([(42,)], (("id", None, None, None, None, None, None),))
            if self.spin_forever:
                return [], None
            if self.leading_empty_sets > 0:
                self._pending_sets = [([], None) for _ in range(self.leading_empty_sets - 1)]
                self._pending_sets.append(output_set)
                return [], None
            return output_set
        return [], None


class _FakeMSSQLAsyncProtocolDriver:
    """Protocol-fake async SQL Server driver delegating to _FakeMSSQLSyncProtocolDriver."""

    def __init__(self, sync_driver: _FakeMSSQLSyncProtocolDriver) -> None:
        self._sync = sync_driver
        if hasattr(sync_driver, "server_version_info"):
            self.server_version_info = sync_driver.server_version_info

    def cursor(self, *, lazy_begin: bool = False) -> _FakeMSSQLAsyncProtocolCursor:
        _ = lazy_begin
        return _FakeMSSQLAsyncProtocolCursor(_FakeMSSQLProtocolCursor(self._sync))

    async def begin(self, isolation_level: str | None = None) -> None:
        self._sync.begin(isolation_level)

    async def commit(self) -> None:
        self._sync.commit()

    async def rollback(self) -> None:
        self._sync.rollback()

    async def close(self) -> None:
        self._sync.close()

    async def nextset(self) -> Any:
        return self._sync.nextset()

    async def execute_with_description(
        self,
        sql: str,
        parameters: Any = (),
    ) -> tuple[list[tuple[Any, ...]], tuple[tuple[Any, ...], ...] | None]:
        return self._sync.execute_with_description(sql, parameters)


@pytest.mark.parametrize(
    ("fail_serverproperty", "preset_version", "expected_version"),
    [
        (False, None, (16, 0, 1000, 6)),
        (True, None, (16, 0, 4115, 5)),
        (False, (15, 0, 2000, 5), (15, 0, 2000, 5)),
    ],
)
async def test_mssql_get_server_version_info_queries_and_falls_back_to_version(
    fail_serverproperty: bool,
    preset_version: tuple[int, ...] | None,
    expected_version: tuple[int, ...],
) -> None:
    """Verify SERVERPROPERTY parsing, @@VERSION fallback, and raw server_version_info on sync and async MSSQL."""
    sync_driver = _FakeMSSQLSyncProtocolDriver(
        fail_serverproperty=fail_serverproperty,
        server_version_info=preset_version,
    )
    sync_engine = create_engine(
        "mssql+vertebra://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vertebra://localhost:1433/master",
            driver=sync_driver,
            share_pool=False,
        ),
    )
    try:
        with sync_engine.connect():
            assert sync_engine.dialect.server_version_info == expected_version
            assert sync_engine.dialect.execution_ctx_cls is MSSQLExecutionContext
    finally:
        sync_engine.dispose()

    async_inner = _FakeMSSQLSyncProtocolDriver(
        fail_serverproperty=fail_serverproperty,
        server_version_info=preset_version,
    )
    async_driver = _FakeMSSQLAsyncProtocolDriver(async_inner)
    async_engine = create_async_engine(
        "mssql+vertebra_async://localhost:1433/master",
        async_creator=lambda: AsyncDBAPIConnection(
            "mssql+vertebra_async://localhost:1433/master",
            driver=async_driver,
            share_pool=False,
        ),
    )
    try:
        async with async_engine.connect():
            assert async_engine.dialect.server_version_info == expected_version
            assert async_engine.dialect.execution_ctx_cls is MSSQLExecutionContext
    finally:
        await async_engine.dispose()


async def test_mssql_execution_context_output_and_nextset() -> None:
    """Verify OUTPUT inserted/deleted advance cursor.nextset() across sync and async MSSQL engines."""
    metadata = MetaData()
    tbl = Table(
        "mssql_items",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(64)),
    )

    sync_driver = _FakeMSSQLSyncProtocolDriver(leading_empty_sets=2)
    sync_engine = create_engine(
        "mssql+vertebra://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vertebra://localhost:1433/master",
            driver=sync_driver,
            share_pool=False,
        ),
    )
    try:
        with sync_engine.begin() as conn:
            inserted_rows = conn.execute(insert(tbl).values(name="alpha").returning(tbl.c.id)).fetchall()
            assert inserted_rows == [(42,)]
            deleted_rows = conn.execute(delete(tbl).where(tbl.c.id == 42).returning(tbl.c.id)).fetchall()
            assert deleted_rows == [(42,)]
    finally:
        sync_engine.dispose()

    async_driver = _FakeMSSQLAsyncProtocolDriver(_FakeMSSQLSyncProtocolDriver(leading_empty_sets=2))
    async_engine = create_async_engine(
        "mssql+vertebra_async://localhost:1433/master",
        async_creator=lambda: AsyncDBAPIConnection(
            "mssql+vertebra_async://localhost:1433/master",
            driver=async_driver,
            share_pool=False,
        ),
    )
    try:
        async with async_engine.begin() as aconn:
            inserted_rows = (await aconn.execute(insert(tbl).values(name="beta").returning(tbl.c.id))).fetchall()
            assert inserted_rows == [(42,)]
            deleted_rows = (await aconn.execute(delete(tbl).where(tbl.c.id == 42).returning(tbl.c.id))).fetchall()
            assert deleted_rows == [(42,)]
    finally:
        await async_engine.dispose()

    spinning_driver = _FakeMSSQLSyncProtocolDriver(spin_forever=True)
    spinning_engine = create_engine(
        "mssql+vertebra://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vertebra://localhost:1433/master",
            driver=spinning_driver,
            share_pool=False,
        ),
    )
    try:
        with spinning_engine.begin() as conn:
            res = conn.execute(insert(tbl).values(name="spin").returning(tbl.c.id))
            assert res.returns_rows is False
            assert 1 <= spinning_driver.nextset_calls <= 32
    finally:
        spinning_engine.dispose()


@pytest.mark.parametrize(
    "dialect_cls",
    [SyncMSSQLDialect, AsyncMSSQLDialect],
)
@pytest.mark.parametrize(
    ("sqlstate", "vendor_code", "expected"),
    [
        ("08S01", None, True),
        ("08001", None, True),
        ("HYT00", None, True),
        ("HY010", None, True),
        (None, 10054, True),
        ("23505", None, False),
        ("40001", None, False),
        (None, 2627, False),
    ],
)
def test_mssql_is_disconnect_codes(
    dialect_cls: type[SyncMSSQLDialect | AsyncMSSQLDialect],
    sqlstate: str | None,
    vendor_code: int | None,
    expected: bool,
) -> None:
    """Verify SyncMSSQLDialect and AsyncMSSQLDialect classify SQLSTATE and vendor disconnect codes."""
    dialect = dialect_cls()
    err = _FakeMSSQLProtocolError("mssql failure", sqlstate=sqlstate, vendor_code=vendor_code)
    assert dialect.is_disconnect(err) is expected


async def test_duckdb_sqlalchemy21_real_execution() -> None:
    """Verify self-contained sync and async DuckDB dialects run DDL, DML, reflection, and do_ping."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)

    def serializer(value: Any) -> str:
        return msgspec.json.encode(value).decode("utf-8")

    deserializer = msgspec.json.decode

    sync_dialect = SyncDuckDBDialect(json_serializer=serializer, json_deserializer=deserializer)
    assert sync_dialect._json_serializer is serializer
    assert sync_dialect._json_deserializer is deserializer
    assert sync_dialect.paramstyle == "qmark"
    assert sync_dialect.default_paramstyle == "qmark"
    assert sync_dialect.positional is True
    assert issubclass(DuckDBExecutionContext, _BasePGExecutionContext)
    assert sync_dialect.preparer is DuckDBIdentifierPreparer
    assert sync_dialect.inspector is DuckDBInspector
    assert sync_dialect.create_connect_args(make_url("duckdb+vertebra:///:memory:?shm_broker=true")) == (
        (),
        {"url": "duckdb+vertebra:///:memory:"},
    )
    for expected_type in (
        "hugeint",
        "uhugeint",
        "tinyint",
        "utinyint",
        "usmallint",
        "uinteger",
        "ubigint",
        "varint",
        "timestamptz",
        "timestamp_ns",
        "jsonb",
    ):
        assert expected_type in sync_dialect.ischema_names

    preparer = cast("DuckDBIdentifierPreparer", sync_dialect.identifier_preparer)
    assert preparer.quote("qualify") == '"qualify"'
    assert preparer.quote("summarize") == '"summarize"'
    assert preparer.format_schema("mydb.myschema") == "mydb.myschema"
    assert preparer.quote_schema("my db.pivot") == '"my db"."pivot"'

    sync_engine = create_engine(
        "duckdb+vertebra:///:memory:",
        json_serializer=serializer,
        json_deserializer=deserializer,
    )
    metadata = MetaData()
    sync_parents = Table(
        "duck_sync_parents",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("label", String(64), nullable=False),
    )
    sync_items = Table(
        "duck_sync_items",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("parent_id", Integer, ForeignKey("duck_sync_parents.id")),
        Column("name", String(64)),
        Column("payload", JSON),
    )
    Index("ix_duck_sync_items_name", sync_items.c.name)
    try:
        assert sync_engine.dialect._json_serializer is serializer
        assert sync_engine.dialect._json_deserializer is deserializer
        with sync_engine.begin() as conn:
            metadata.create_all(conn)
            conn.execute(text("CREATE VIEW duck_sync_view AS SELECT id, name FROM duck_sync_items"))
            conn.execute(insert(sync_parents).values(id=10, label="parent"))
            conn.execute(insert(sync_items).values(id=1, parent_id=10, name="alpha", payload={"ok": True}))
            rows = conn.execute(select(sync_items)).fetchall()
            assert rows == [(1, 10, "alpha", {"ok": True})]
            assert sync_engine.dialect.server_version_info == (8, 0)
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True

        inspector = inspect(sync_engine)
        assert "main" in inspector.get_schema_names()
        table_names = inspector.get_table_names()
        assert "duck_sync_parents" in table_names
        assert "duck_sync_items" in table_names
        assert "duck_sync_view" in inspector.get_view_names()
        assert inspector.has_table("duck_sync_items") is True
        assert inspector.has_table("duck_sync_view") is True
        assert inspector.has_table("missing_duck_table") is False

        cols = inspector.get_columns("duck_sync_items")
        assert [col["name"] for col in cols] == ["id", "parent_id", "name", "payload"]
        assert cols[0]["nullable"] is False

        pk = inspector.get_pk_constraint("duck_sync_items")
        assert pk["constrained_columns"] == ["id"]

        fks = inspector.get_foreign_keys("duck_sync_items")
        assert len(fks) == 1
        assert fks[0]["constrained_columns"] == ["parent_id"]
        assert fks[0]["referred_table"] == "duck_sync_parents"
        assert fks[0]["referred_columns"] == ["id"]

        indexes = inspector.get_indexes("duck_sync_items")
        assert any(idx["name"] == "ix_duck_sync_items_name" and idx["column_names"] == ["name"] for idx in indexes)
        with sync_engine.connect() as conn:
            assert cast("SyncDuckDBDialect", sync_engine.dialect).get_table_oid(conn, "duck_sync_items") > 0

        reflected = MetaData()
        reflected.reflect(sync_engine)
        assert "duck_sync_items" in reflected.tables
        assert "duck_sync_parents" in reflected.tables

        assert inspector.get_check_constraints("duck_sync_items") == []

        checked_tbl = Table(
            "duck_checked_items",
            MetaData(),
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column("qty", Integer, CheckConstraint("qty >= 0", name="ck_duck_qty_nonneg")),
        )
        with sync_engine.begin() as conn:
            checked_tbl.metadata.create_all(conn)
        inspector.clear_cache()
        checks = inspector.get_check_constraints("duck_checked_items")
        assert len(checks) == 1
        assert "qty" in checks[0]["sqltext"]
        assert "0" in checks[0]["sqltext"]
    finally:
        sync_engine.dispose()

    async_items = Table(
        "duck_async_items",
        MetaData(),
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("name", String(64)),
    )
    async_engine = create_async_engine("duckdb+vertebra_async:///:memory:")
    try:
        async with async_engine.begin() as aconn:
            await aconn.run_sync(async_items.metadata.create_all)
            await aconn.execute(insert(async_items).values(id=2, name="beta"))
            rows = (await aconn.execute(select(async_items))).fetchall()
            assert rows == [(2, "beta")]
            assert async_engine.dialect.server_version_info == (8, 0)
            ping_ok = await aconn.run_sync(
                lambda sc: (
                    sc.connection.dbapi_connection is not None
                    and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                )
            )
            assert ping_ok is True
    finally:
        await async_engine.dispose()


def test_duckdb_dialect_works_without_duckdb_engine() -> None:
    """Verify duckdb+vertebra:///:memory: works in a cold subprocess with duckdb_engine and psycopg2 blocked."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    script = (
        "import sys\n"
        "sys.modules['duckdb_engine'] = None\n"
        "sys.modules['psycopg2'] = None\n"
        "from sqlalchemy import create_engine, inspect, text\n"
        "from vertebra.extensions.sqlalchemy.dialects.duckdb import AsyncDuckDBDialect, SyncDuckDBDialect\n"
        "assert SyncDuckDBDialect.paramstyle == 'qmark'\n"
        "assert AsyncDuckDBDialect.paramstyle == 'qmark'\n"
        "engine = create_engine('duckdb+vertebra:///:memory:')\n"
        "try:\n"
        "    with engine.begin() as conn:\n"
        "        conn.execute(text('CREATE TABLE isolated_duck (id INTEGER PRIMARY KEY, label VARCHAR)'))\n"
        "        conn.execute(text(\"INSERT INTO isolated_duck (id, label) VALUES (1, 'self-contained')\"))\n"
        "        row = conn.execute(text('SELECT id, label FROM isolated_duck')).fetchone()\n"
        "        assert row == (1, 'self-contained'), row\n"
        "    assert 'isolated_duck' in inspect(engine).get_table_names()\n"
        "finally:\n"
        "    engine.dispose()\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    "dialect_cls",
    [SyncDuckDBDialect, AsyncDuckDBDialect],
)
@pytest.mark.parametrize(
    ("sqlstate", "message", "closed", "expected"),
    [
        ("08006", "socket error", False, True),
        ("08S01", "comm link failure", False, True),
        (None, "database operation failed", True, True),
        (None, "connection closed unexpectedly", False, True),
        ("40001", "serialization failure", False, False),
        ("23505", "unique violation", False, False),
    ],
)
def test_duckdb_is_disconnect_codes(
    dialect_cls: type[SyncDuckDBDialect | AsyncDuckDBDialect],
    sqlstate: str | None,
    message: str,
    closed: bool,
    expected: bool,
) -> None:
    """Verify DuckDB dialects classify SQLSTATE 08*, closed connections, and non-disconnect codes."""

    class _ConnStub:
        def __init__(self, is_closed: bool) -> None:
            self.closed = is_closed

    dialect = dialect_cls()
    err = _FakeMSSQLProtocolError(message, sqlstate=sqlstate)
    assert dialect.is_disconnect(err, _ConnStub(closed)) is expected


class _StaticTokenProvider(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Deterministic `DatabaseTokenProvider` fixture returning a static placeholder token."""

    token: str = "test-token-placeholder"

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return self.token

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        _ = force_refresh
        return self.token

    def invalidate(self) -> None:
        return None


@pytest.mark.parametrize(
    ("sync_dialect_cls", "async_dialect_cls", "sync_url", "async_url", "ca_kwarg", "ca_is_bytes"),
    [
        (
            SyncPostgreSQLDialect,
            AsyncPostgreSQLDialect,
            "postgresql+vertebra://iam_user@localhost:5432/app",
            "postgresql+vertebra_async://iam_user@localhost:5432/app",
            "ca_pem",
            False,
        ),
        (
            SyncMySQLDialect,
            AsyncMySQLDialect,
            "mysql+vertebra://iam_user@localhost:3306/app",
            "mysql+vertebra_async://iam_user@localhost:3306/app",
            "ssl_ca",
            False,
        ),
        (
            SyncMSSQLDialect,
            AsyncMSSQLDialect,
            "mssql+vertebra://iam_user@localhost:1433/app",
            "mssql+vertebra_async://iam_user@localhost:1433/app",
            "ca_pem",
            True,
        ),
    ],
    ids=["postgresql+vertebra", "mysql+vertebra", "mssql+vertebra"],
)
async def test_sqlalchemy_vtb_dialects_forward_token_provider_and_ca_connect_args(
    sync_dialect_cls: type[Any],
    async_dialect_cls: type[Any],
    sync_url: str,
    async_url: str,
    ca_kwarg: str,
    ca_is_bytes: bool,
) -> None:
    """Verify SQLAlchemy +vertebra and +vertebra_async dialects forward token_provider and CA options into DBAPI configs."""
    provider = _StaticTokenProvider()
    assert isinstance(provider, DatabaseTokenProvider)
    ca_pem_text = aws_rds_root_ca_pem()
    ca_value: str | bytes = ca_pem_text.encode("utf-8") if ca_is_bytes else ca_pem_text
    ca_kwargs: dict[str, Any] = {ca_kwarg: ca_value}

    sync_dialect = sync_dialect_cls()
    sync_args, sync_params = sync_dialect.create_connect_args(make_url(sync_url))
    sync_dbapi = sync_dialect.import_dbapi()
    sync_conn = sync_dbapi.connect(
        *sync_args,
        **sync_params,
        share_pool=False,
        token_provider=provider,
        **ca_kwargs,
    )
    try:
        assert sync_conn.config is not None
        sync_cfg: Any = sync_conn.config
        assert sync_cfg.token_provider is provider
        assert getattr(sync_cfg, ca_kwarg) == ca_value
    finally:
        sync_conn.close()

    async_dialect = async_dialect_cls()
    async_args, async_params = async_dialect.create_connect_args(make_url(async_url))
    assert async_args == []
    async_conn = AsyncDBAPIConnection(
        async_params["url"],
        share_pool=False,
        token_provider=provider,
        **ca_kwargs,
    )
    try:
        assert async_conn.config is not None
        async_cfg = cast("Any", async_conn.config)
        assert async_cfg.token_provider is provider
        assert getattr(async_cfg, ca_kwarg) == ca_value
    finally:
        await async_conn.close()

    with pytest.raises(InterfaceError, match="unsupported_cloud_arg"):
        sync_dbapi.connect(*sync_args, **sync_params, share_pool=False, unsupported_cloud_arg=True)


def test_duckdb_sequences_temp_tables_and_quoted_schema_reflection() -> None:
    """Verify DuckDB reflects sequences, temp tables, multi-table existence, and preserves quoted_name schemas."""
    pytest.importorskip("vertebra.db.adapters.duckdb._native", reason=_DUCKDB_SKIP_REASON)
    dialect = SyncDuckDBDialect()
    assert dialect._split_schema(quoted_name("my.schema", quote=True)) == (None, "my.schema")
    assert dialect._split_schema("other_db.analytics") == ("other_db", "analytics")

    engine = create_engine("duckdb+vertebra:///:memory:")
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE SEQUENCE orders_id_seq"))
            conn.execute(text("CREATE TABLE perm_items (id INTEGER PRIMARY KEY, label VARCHAR)"))
            conn.execute(text("CREATE TEMP TABLE tmp_items (id INTEGER PRIMARY KEY, note VARCHAR)"))

            inspector = inspect(conn)
            assert "orders_id_seq" in inspector.get_sequence_names()
            assert inspector.has_sequence("orders_id_seq") is True
            assert inspector.has_sequence("missing_seq") is False

            assert "tmp_items" in inspector.get_temp_table_names()
            assert inspector.has_table("tmp_items") is True
            assert inspector.has_table("perm_items") is True
            assert inspector.has_table("missing_tbl") is False

            multi = dict(
                cast("SyncDuckDBDialect", engine.dialect).has_multi_table(
                    conn,
                    ["perm_items", "tmp_items", "missing_tbl"],
                )
            )
            assert multi == {
                (None, "perm_items"): True,
                (None, "tmp_items"): True,
                (None, "missing_tbl"): False,
            }

            tmp_cols = inspector.get_columns("tmp_items")
            assert [col["name"] for col in tmp_cols] == ["id", "note"]
            tmp_pk = inspector.get_pk_constraint("tmp_items")
            assert tmp_pk["constrained_columns"] == ["id"]
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("raw_code", "expected"),
    [
        ("+-1", None),
        ("--5", None),
        ("++5", None),
        ("²", None),
        ("-42", -42),
        ("+7", 7),
        (" 1062 ", 1062),
    ],
)
def test_extract_vendor_code_strict_ascii_signed_integers(raw_code: str, expected: int | None) -> None:
    """_extract_vendor_code rejects malformed signs and non-ASCII Unicode digits."""
    exc = RuntimeError("vendor failure")
    cast("Any", exc).vendor_code = raw_code
    assert extract_vendor_code(exc) == expected


def test_declarative_type_compiler_two_level_subclass_preserves_override() -> None:
    """A grandchild of _DeclarativeTypeCompiler does not overwrite a parent's explicit visit_* override."""

    class _BaseTypes(DeclarativeTypeCompiler):
        _STATIC_TYPES = {"WIDGET": "BASE_WIDGET", "GADGET": "BASE_GADGET"}

    class _ChildTypes(_BaseTypes):
        def visit_WIDGET(self, _type: Any, **_kw: Any) -> str:
            return "CHILD_WIDGET"

    class _GrandchildTypes(_ChildTypes):
        pass

    compiled = cast("Any", _GrandchildTypes(DefaultDialect()))
    assert compiled.visit_WIDGET(None) == "CHILD_WIDGET"
    assert compiled.visit_GADGET(None) == "BASE_GADGET"


class _ProtocolError(Exception):
    """Test exception carrying optional SQLSTATE, vendor, HTTP, SQLCODE, or gRPC code attributes."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        code: Any = None,
        http_status: int | None = None,
        vendor_code: int | None = None,
        sqlcode: int | str | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.code = code
        if http_status is not None:
            self.http_status = http_status
        if vendor_code is not None:
            self.vendor_code = vendor_code
        if sqlcode is not None:
            self.sqlcode = sqlcode


class _FakeGrpcStatusCode:
    """Stub mimicking grpc.StatusCode with a .name attribute."""

    def __init__(self, name: str) -> None:
        self.name = name


class _BrokenStrProtocolError(Exception):
    """Exception whose __str__ raises to verify is_disconnect never propagates formatting errors."""

    def __str__(self) -> str:
        raise RuntimeError("broken string formatting")


def _col_desc(*names: str) -> tuple[tuple[Any, ...], ...]:
    return tuple((name, None, None, None, None, None, None) for name in names)


class _AsyncDelegateDriver:
    """Generic async protocol-fake wrapper delegating cursor and execution methods to a sync fake driver."""

    def __init__(self, sync_delegate: Any) -> None:
        self.sync_delegate = sync_delegate
        self.closed: bool = False

    def cursor(self, **kwargs: Any) -> ProtocolFakeAsyncCursor:
        _ = kwargs
        return ProtocolFakeAsyncCursor(self.sync_delegate.cursor())

    @property
    def queries(self) -> list[tuple[str, Any]]:
        return cast("list[tuple[str, Any]]", self.sync_delegate.queries)

    @property
    def begins(self) -> int:
        return int(getattr(self.sync_delegate, "begins", 0))

    @property
    def commits(self) -> int:
        return int(getattr(self.sync_delegate, "commits", 0))

    @property
    def rollbacks(self) -> int:
        return int(getattr(self.sync_delegate, "rollbacks", 0))

    @property
    def current_isolation(self) -> Any:
        return self.sync_delegate.current_isolation

    @property
    def server_version_info(self) -> Any:
        return getattr(self.sync_delegate, "server_version_info", None)

    async def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        return cast("tuple[list[tuple[Any, ...]], Any]", self.sync_delegate.execute_with_description(sql, parameters))

    async def execute(self, sql: str, parameters: Any = ()) -> int:
        return int(self.sync_delegate.execute(sql, parameters))

    async def begin(self) -> None:
        if hasattr(self.sync_delegate, "begin"):
            self.sync_delegate.begin()

    async def commit(self) -> None:
        self.sync_delegate.commit()

    async def rollback(self) -> None:
        self.sync_delegate.rollback()

    async def close(self) -> None:
        self.closed = True
        self.sync_delegate.close()


class _ProtocolFakeGCPDriver:
    """Protocol-fake synchronous SQL driver for BigQuery, Spanner, and Spangres SQLAlchemy tests."""

    def __init__(self, *, version_string: str = "PostgreSQL 14.1 on spangres") -> None:
        self.queries: list[tuple[str, Any]] = []
        self.version_string = version_string
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> ProtocolFakeSyncCursor:
        _ = kwargs
        return ProtocolFakeSyncCursor(self)

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        lowered = sql.lower()
        if "pg_catalog.version" in lowered:
            return [(self.version_string,)], _col_desc("version")
        if "current_schema" in lowered:
            return [("public",)], _col_desc("current_schema")
        if "show transaction isolation level" in lowered:
            return [("serializable",)], _col_desc("transaction_isolation")
        if "select 1" in lowered:
            return [(1,)], _col_desc("col_0")
        return list(self.rows), _col_desc("id", "name")

    def execute(self, sql: str, parameters: Any = ()) -> int:
        self.queries.append((sql, parameters))
        return 1

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


class _BigQueryReflectionFakeDriver(_ProtocolFakeGCPDriver):
    """Protocol-fake BigQuery driver serving INFORMATION_SCHEMA reflection queries."""

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        params = parameters if isinstance(parameters, dict) else {}
        upper = sql.upper()
        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            return [("reporting",), ("warehouse",)], _col_desc("schema_name")
        if "INFORMATION_SCHEMA.VIEWS" in upper:
            if "VIEW_DEFINITION" in upper:
                if params.get("view_name") == "active_events":
                    return [("SELECT id, label FROM warehouse.events",)], _col_desc("view_definition")
                return [], _col_desc("view_definition")
            return [("active_events",)], _col_desc("table_name")
        if "INFORMATION_SCHEMA.TABLES" in upper:
            if "SELECT 1" in upper:
                exists = params.get("table_name") in {"events", "active_events", "users", "daily_summary"}
                return ([(1,)] if exists else []), _col_desc("col_0")
            if "REPORTING.INFORMATION_SCHEMA.TABLES" in upper:
                return [("daily_summary",)], _col_desc("table_name")
            return [("events",), ("users",)], _col_desc("table_name")
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            cols_desc = _col_desc("column_name", "data_type", "is_nullable", "column_default")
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
            pk_desc = _col_desc("constraint_name", "column_name")
            return ([("pk_events", "id")] if params.get("table_name") == "events" else []), pk_desc
        if "REFERENTIAL_CONSTRAINTS" in upper:
            fk_desc = _col_desc(
                "constraint_name",
                "column_name",
                "referred_schema",
                "referred_table",
                "referred_column",
            )
            if params.get("table_name") == "events":
                return [
                    ("fk_events_user", "user_id", "warehouse", "users", "id"),
                    ("fk_events_org", "org_id", "shared", "orgs", "id"),
                ], fk_desc
            return [], fk_desc
        if "INFORMATION_SCHEMA.SEARCH_INDEXES" in upper:
            idx_desc = _col_desc("index_name", "column_name")
            return ([("idx_events_label", "label")] if params.get("table_name") == "events" else []), idx_desc
        if "INFORMATION_SCHEMA.TABLE_OPTIONS" in upper:
            opt_desc = _col_desc("option_value")
            return ([('"Event store table"',)] if params.get("table_name") == "events" else []), opt_desc
        return super().execute_with_description(sql, parameters)


class _SpannerReflectionFakeDriver(_ProtocolFakeGCPDriver):
    """Protocol-fake Spanner GoogleSQL driver serving INFORMATION_SCHEMA reflection queries."""

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        params = parameters if isinstance(parameters, dict) else {}
        upper = sql.upper()
        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            return [("",), ("analytics",)], _col_desc("schema_name")
        if "INFORMATION_SCHEMA.VIEWS" in upper:
            if "VIEW_DEFINITION" in upper:
                if params.get("view_name") == "active_singers":
                    return [("SELECT SingerId, Name FROM Singers",)], _col_desc("view_definition")
                return [], _col_desc("view_definition")
            return [("active_singers",)], _col_desc("table_name")
        if "INFORMATION_SCHEMA.TABLES" in upper:
            if "SELECT 1" in upper:
                exists = params.get("table_name") in {"Singers", "Albums", "active_singers", "AuditLog"}
                return ([(1,)] if exists else []), _col_desc("col_0")
            if params.get("schema_name") == "analytics":
                return [("AuditLog",)], _col_desc("table_name")
            return [("Albums",), ("Singers",)], _col_desc("table_name")
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            cols_desc = _col_desc(
                "column_name",
                "spanner_type",
                "is_nullable",
                "column_default",
                "is_generated",
                "generation_expression",
                "is_identity",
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
            pk_desc = _col_desc("column_name")
            if params.get("table_name") == "Albums":
                return [("SingerId",), ("AlbumId",)], pk_desc
            if params.get("table_name") == "Singers":
                return [("SingerId",)], pk_desc
            return [], pk_desc
        if "REFERENTIAL_CONSTRAINTS" in upper:
            fk_desc = _col_desc(
                "constraint_name",
                "column_name",
                "referred_schema",
                "referred_table",
                "referred_column",
                "delete_rule",
            )
            if params.get("table_name") == "Albums":
                return [
                    ("fk_albums_singer", "SingerId", "", "Singers", "SingerId", "CASCADE"),
                    ("fk_albums_org", "OrgId", "analytics", "Orgs", "OrgId", "NO ACTION"),
                ], fk_desc
            return [], fk_desc
        if "INFORMATION_SCHEMA.INDEXES" in upper:
            idx_desc = _col_desc(
                "index_name",
                "is_unique",
                "is_null_filtered",
                "column_name",
                "ordinal_position",
                "column_ordering",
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
                return ([(1,)] if exists else []), _col_desc("col_0")
            return [("album_seq",), ("singer_seq",)], _col_desc("name")
        return super().execute_with_description(sql, parameters)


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
        if self.fail_ddl and sql.lstrip().upper().startswith("CREATE"):
            raise RuntimeError("ddl failed")
        return super().execute_with_description(sql, parameters)

    def cursor(self, **kwargs: Any) -> ProtocolFakeSyncCursor:
        if self.conn_ref is not None:
            self.observed.append(("cursor", bool(self.conn_ref.autocommit)))
        return super().cursor(**kwargs)


class _ProtocolFakeDatabricksDriver:
    """Protocol-fake synchronous Databricks SQL driver for execution and Unity Catalog reflection."""

    def __init__(
        self,
        *,
        dbr_version: str | None = "15.4.x-scala2.12",
        raise_on_version: bool = False,
        current_schema: str = "default",
        protocol: str = "rest",
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.begins: int = 0
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.dbr_version = dbr_version
        self.raise_on_version = raise_on_version
        self.current_schema = current_schema
        self.protocol = protocol
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> ProtocolFakeSyncCursor:
        _ = kwargs
        return ProtocolFakeSyncCursor(self)

    @staticmethod
    def _param(parameters: Any, key: str) -> Any:
        return parameters.get(key) if isinstance(parameters, dict) else None

    def execute_with_description(self, sql: str, parameters: Any = None) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()
        if "CURRENT_VERSION().DBR_VERSION" in upper:
            if self.raise_on_version:
                raise RuntimeError("current_version() unavailable on stub")
            return [(self.dbr_version,)], _col_desc("dbr_version")
        if "SELECT CURRENT_SCHEMA()" in upper:
            return [(self.current_schema,)], _col_desc("current_schema")
        if upper == "SELECT 1":
            return [(1,)], _col_desc("col_0")
        if "INFORMATION_SCHEMA.SCHEMATA" in upper:
            if "LIMIT 1" in upper:
                schema_arg = str(self._param(parameters, "schema_name") or "")
                return ([(1,)] if schema_arg in {"default", "analytics"} else []), _col_desc("col_0")
            if "`MAIN`.INFORMATION_SCHEMA.SCHEMATA" in upper:
                return [("analytics",), ("default",), ("staging",)], _col_desc("schema_name")
            return [("analytics",), ("default",)], _col_desc("schema_name")
        if "INFORMATION_SCHEMA.TABLES" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.TABLES" in upper
            if "SELECT COMMENT" in upper:
                table_arg = str(self._param(parameters, "table_name") or "")
                if is_main and schema_arg == "analytics" and table_arg == "events":
                    return [("Analytics event stream",)], _col_desc("comment")
                if not is_main and schema_arg == "default" and table_arg == "items":
                    return [(None,)], _col_desc("comment")
                return [], _col_desc("comment")
            if "SELECT 1" in upper:
                table_arg = str(self._param(parameters, "table_name") or "")
                exists = (is_main and schema_arg == "analytics" and table_arg in {"events", "tenants"}) or (
                    not is_main and schema_arg == "default" and table_arg in {"items", "active_items"}
                )
                return ([(1,)] if exists else []), _col_desc("col_0")
            if is_main and schema_arg == "analytics":
                return [("events",), ("tenants",)], _col_desc("table_name")
            return ([("items",)] if not is_main and schema_arg == "default" else []), _col_desc("table_name")
        if "INFORMATION_SCHEMA.VIEWS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.VIEWS" in upper
            if "VIEW_DEFINITION" in upper:
                view_arg = str(self._param(parameters, "view_name") or "")
                if is_main and schema_arg == "analytics" and view_arg == "active_events":
                    return [("SELECT id, name FROM `main`.`analytics`.`events`",)], _col_desc("view_definition")
                if not is_main and schema_arg == "default" and view_arg == "active_items":
                    return [("SELECT id, name FROM `items`",)], _col_desc("view_definition")
                return [], _col_desc("view_definition")
            if is_main and schema_arg == "analytics":
                return [("active_events",)], _col_desc("table_name")
            return ([("active_items",)] if not is_main and schema_arg == "default" else []), _col_desc("table_name")
        if "INFORMATION_SCHEMA.COLUMNS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.COLUMNS" in upper
            col_desc = _col_desc(
                "column_name",
                "data_type",
                "full_data_type",
                "is_nullable",
                "column_default",
                "character_maximum_length",
                "numeric_precision",
                "numeric_scale",
                "is_identity",
                "identity_generation",
                "identity_start",
                "identity_increment",
                "comment",
            )
            if is_main and schema_arg == "analytics" and table_arg == "events":
                return [
                    ("id", "BIGINT", "BIGINT", "NO", None, None, None, None, "YES", "ALWAYS", 10, 2, "Event ID"),
                    ("tenant_id", "LONG", "LONG", "NO", None, None, None, None, "NO", None, None, None, None),
                    ("flag", "BOOLEAN", "BOOLEAN", "NO", "true", None, None, None, "NO", None, None, None, None),
                    ("tiny_b", "TINYINT", "TINYINT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("byte_b", "BYTE", "BYTE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("small_s", "SMALLINT", "SMALLINT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("short_s", "SHORT", "SHORT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("count_i", "INT", "INT", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "count_integer",
                        "INTEGER",
                        "INTEGER",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("flt", "FLOAT", "FLOAT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("rl", "REAL", "REAL", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("dbl", "DOUBLE", "DOUBLE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("amount", "DECIMAL", "DECIMAL(18, 4)", "NO", "0", None, 18, 4, "NO", None, None, None, None),
                    ("label", "STRING", "STRING", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("raw_bytes", "BINARY", "BINARY", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("event_date", "DATE", "DATE", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("event_ts", "TIMESTAMP", "TIMESTAMP", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "event_ntz",
                        "TIMESTAMP_NTZ",
                        "TIMESTAMP_NTZ",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("payload", "VARIANT", "VARIANT", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("empty_col", "VOID", "VOID", "YES", None, None, None, None, "NO", None, None, None, None),
                    ("tags", "ARRAY", "ARRAY<STRING>", "YES", None, None, None, None, "NO", None, None, None, None),
                    (
                        "attrs",
                        "MAP",
                        "MAP<STRING, BIGINT>",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    (
                        "profile",
                        "STRUCT",
                        "STRUCT<id: BIGINT, tags: ARRAY<STRING>, meta: MAP<STRING, DECIMAL(10, 2)>, nested: STRUCT<`a:b`: INT>>",
                        "YES",
                        None,
                        None,
                        None,
                        None,
                        "NO",
                        None,
                        None,
                        None,
                        None,
                    ),
                    ("bare_struct", "STRUCT", "STRUCT", "YES", None, None, None, None, "NO", None, None, None, None),
                ], col_desc
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [
                    ("id", "BIGINT", "BIGINT", "NO", None, None, None, None, "YES", "BY DEFAULT", 1, 1, None),
                    ("name", "STRING", "STRING", "YES", None, None, None, None, "NO", None, None, None, None),
                ], col_desc
            return [], col_desc
        if "INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.TABLE_CONSTRAINTS" in upper
            if is_main and schema_arg == "analytics" and table_arg == "events":
                return [("pk_events", "id")], _col_desc("constraint_name", "column_name")
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [("pk_items", "id")], _col_desc("constraint_name", "column_name")
            return [], _col_desc("constraint_name", "column_name")
        if "INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS" in upper:
            schema_arg = str(self._param(parameters, "schema_name") or "")
            table_arg = str(self._param(parameters, "table_name") or "")
            is_main = "`MAIN`.INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS" in upper
            fk_desc = _col_desc(
                "constraint_name",
                "column_name",
                "table_catalog",
                "referred_catalog",
                "referred_schema",
                "referred_table",
                "referred_column",
            )
            if is_main and schema_arg == "analytics" and table_arg == "events":
                return [("fk_events_tenant", "tenant_id", "main", "main", "analytics", "tenants", "id")], fk_desc
            if not is_main and schema_arg == "default" and table_arg == "items":
                return [
                    ("fk_items_self", "parent_id", "main", "main", "default", "items", "id"),
                    ("fk_items_analytics", "event_id", "main", "main", "analytics", "events", "id"),
                    ("fk_items_other_cat", "ext_id", "main", "other_cat", "shared", "external_refs", "id"),
                ], fk_desc
            return [], fk_desc
        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            return [], None
        return list(self.rows), _col_desc("id", "name")

    def execute(self, sql: str, parameters: Any = None) -> int:
        self.queries.append((sql, parameters))
        return 1

    def begin(self) -> None:
        if self.protocol == "rest":
            msg = "Databricks transactions are not supported in stateless 'rest' mode"
            raise NotSupportedError(msg)
        self.begins += 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _ProtocolFakeDB2Driver:
    """Protocol-fake synchronous IBM Db2 driver supporting execution, isolation, and SYSCAT reflection."""

    def __init__(
        self,
        *,
        service_level: str | None = "DB2 v11.5.9.0",
        raise_on_sysproc: bool = False,
        server_version_info: tuple[int, ...] | None = None,
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.current_isolation: str = "CS"
        self.current_schema: str = "DB2INST1"
        self.service_level = service_level
        self.raise_on_sysproc = raise_on_sysproc
        if server_version_info is not None:
            self.server_version_info = server_version_info
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> ProtocolFakeSyncCursor:
        _ = kwargs
        return ProtocolFakeSyncCursor(self)

    @staticmethod
    def _param(parameters: Any, index: int) -> Any:
        return parameters[index] if isinstance(parameters, (list, tuple)) and len(parameters) > index else None

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()
        if "SYSPROC.ENV_GET_INST_INFO" in upper:
            if self.raise_on_sysproc:
                raise RuntimeError("SYSPROC.ENV_GET_INST_INFO is unavailable on stub")
            return [(self.service_level,)], _col_desc("service_level")
        if "SELECT CURRENT SCHEMA FROM SYSIBM.SYSDUMMY1" in upper:
            return [(self.current_schema,)], _col_desc("current_schema")
        if "SELECT CURRENT ISOLATION FROM SYSIBM.SYSDUMMY1" in upper:
            return [(self.current_isolation,)], _col_desc("current_isolation")
        if upper.startswith("SET CURRENT ISOLATION = "):
            self.current_isolation = upper.rsplit("=", 1)[-1].strip()
            return [], None
        if "SELECT 1 FROM SYSIBM.SYSDUMMY1" in upper:
            return [(1,)], _col_desc("col_0")
        if "FROM SYSCAT.SCHEMATA" in upper:
            if "FETCH FIRST 1 ROWS ONLY" in upper:
                schema_arg = str(self._param(parameters, 0) or "")
                return ([(1,)] if schema_arg in {"DB2INST1", "APP"} else []), _col_desc("col_0")
            return [("APP",), ("DB2INST1",)], _col_desc("schemaname")
        if "FROM SYSCAT.TABLES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "TYPE IN ('T', 'V')" in upper:
                table_arg = str(self._param(parameters, 1) or "")
                exists = schema_arg == "APP" and table_arg in {"ORDERS", "ACTIVE_ORDERS"}
                return ([(1,)] if exists else []), _col_desc("col_0")
            if "TYPE = 'V'" in upper:
                return ([("ACTIVE_ORDERS",)] if schema_arg == "APP" else []), _col_desc("tabname")
            return ([("CUSTOMERS",), ("ORDERS",)] if schema_arg == "APP" else []), _col_desc("tabname")
        if "FROM SYSCAT.VIEWS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            view_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and view_arg == "ACTIVE_ORDERS":
                return [("SELECT ID, TOTAL FROM APP.ORDERS WHERE STATUS = 'OPEN'",)], _col_desc("text")
            return [], _col_desc("text")
        if "FROM SYSCAT.COLUMNS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            col_desc = _col_desc(
                "colname",
                "typename",
                "length",
                "scale",
                "nulls",
                "default",
                "identity",
                "generated",
                "text",
                "remarks",
                "codepage",
            )
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [
                    ("ID", "BIGINT", 8, 0, "N", None, "Y", "A", None, "Primary order identifier", 0),
                    ("CUSTOMER_ID", "INTEGER", 4, 0, "N", None, "N", " ", None, None, 0),
                    ("TOTAL", "DECIMAL", 12, 2, "N", "0.00", "N", " ", None, None, 0),
                    ("TAG", "VARCHAR", 64, 0, "Y", None, "N", " ", None, None, 1208),
                    ("IS_ACTIVE", "BOOLEAN", 1, 0, "N", None, "N", " ", None, None, 0),
                    ("WEIGHT", "DECFLOAT", 8, 0, "Y", None, "N", " ", None, None, 0),
                    ("PRECISE_WEIGHT", "DECFLOAT", 16, 0, "Y", None, "N", " ", None, None, 0),
                    ("PAYLOAD", "XML", 0, 0, "Y", None, "N", " ", None, None, 1208),
                    ("CREATED_AT", "TIMESTAMP", 10, 6, "N", "CURRENT TIMESTAMP", "N", " ", None, None, 0),
                    ("DOUBLE_TOTAL", "DECIMAL", 12, 2, "Y", None, "N", "A", "TOTAL * 2", None, 0),
                    ("FIXED_HASH", "CHARACTER", 16, 0, "N", None, "N", " ", None, None, 0),
                    ("RAW_TOKEN", "VARCHAR", 32, 0, "Y", None, "N", " ", None, None, 0),
                ], col_desc
            return [], col_desc
        if "FROM SYSCAT.TABCONST" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                if "TC.TYPE = 'P'" in upper:
                    return [("PK_ORDERS", "ID")], _col_desc("constname", "colname")
                if "TC.TYPE = 'U'" in upper:
                    return [("UQ_ORDERS_TAG", "TAG")], _col_desc("constname", "colname")
            return [], _col_desc("constname", "colname")
        if "FROM SYSCAT.REFERENCES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            fk_desc = _col_desc(
                "constname",
                "colname",
                "reftabschema",
                "reftabname",
                "pk_col",
                "deleterule",
                "updaterule",
            )
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [("FK_ORDERS_CUSTOMER", "CUSTOMER_ID", "APP", "CUSTOMERS", "ID", "C", "A")], fk_desc
            return [], fk_desc
        if "FROM SYSCAT.INDEXES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            idx_desc = _col_desc("indname", "uniquerule", "colname", "colorder")
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "CUSTOMER_ID", "A"),
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "CREATED_AT", "D"),
                    ("IDX_ORDERS_CUSTOMER_CREATED", "D", "TOTAL", "I"),
                    ("IDX_ORDERS_TAG", "U", "TAG", "A"),
                ], idx_desc
            return [], idx_desc
        if "FROM SYSCAT.CHECKS" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "APP" and table_arg == "ORDERS":
                return [("CK_ORDERS_TOTAL", "TOTAL >= 0")], _col_desc("constname", "text")
            return [], _col_desc("constname", "text")
        if "FROM SYSCAT.SEQUENCES" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "FETCH FIRST 1 ROWS ONLY" in upper:
                seq_arg = str(self._param(parameters, 1) or "")
                found = schema_arg == "APP" and seq_arg == "ORDER_SEQ"
                return ([(1,)] if found else []), _col_desc("col_0")
            return ([("ORDER_SEQ",)] if schema_arg == "APP" else []), _col_desc("seqname")
        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            return [], None
        return list(self.rows), _col_desc("id", "name")

    def execute(self, sql: str, parameters: Any = ()) -> int:
        self.queries.append((sql, parameters))
        return 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _ProtocolFakeSybaseDriver:
    """Protocol-fake synchronous SAP ASE driver supporting execution, @@identity, isolation, and catalog reflection."""

    def __init__(
        self,
        *,
        version_banner: Any = "Adaptive Server Enterprise/16.0.4/EBF 30456 SMP/P/x86_64/64-bit",
        raise_on_version: bool = False,
        server_version_info: Any = None,
    ) -> None:
        self.queries: list[tuple[str, Any]] = []
        self.commits: int = 0
        self.rollbacks: int = 0
        self.closed: bool = False
        self.current_isolation: int = 1
        self.next_identity: int = 100
        self.version_banner = version_banner
        self.raise_on_version = raise_on_version
        if server_version_info is not None:
            self.server_version_info = server_version_info
        self.rows: list[tuple[Any, ...]] = [(1, "alpha")]

    def cursor(self, **kwargs: Any) -> ProtocolFakeSyncCursor:
        _ = kwargs
        return ProtocolFakeSyncCursor(self)

    @staticmethod
    def _param(parameters: Any, index: int) -> Any:
        return parameters[index] if isinstance(parameters, (list, tuple)) and len(parameters) > index else None

    def execute_with_description(self, sql: str, parameters: Any = ()) -> tuple[list[tuple[Any, ...]], Any]:
        self.queries.append((sql, parameters))
        upper = " ".join(sql.split()).upper()
        if "SELECT @@VERSION" in upper:
            if self.raise_on_version:
                raise RuntimeError("@@version unavailable on stub")
            return [(self.version_banner,)], _col_desc("version")
        if "SELECT @@IDENTITY" in upper:
            return [(Decimal(self.next_identity),)], _col_desc("identity")
        if "SELECT @@ISOLATION" in upper:
            return [(self.current_isolation,)], _col_desc("isolation")
        if upper.startswith("SET TRANSACTION ISOLATION LEVEL "):
            self.current_isolation = int(upper.rsplit(" ", 1)[-1].strip())
            return [], None
        if upper == "SELECT 1":
            return [(1,)], _col_desc("col_0")
        if "FROM SYSUSERS" in upper and "SYSOBJECTS" not in upper:
            return [("dbo",), ("sales",)], _col_desc("name")
        if "FROM SYSOBJECTS AS O JOIN SYSUSERS AS U" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            if "O.TYPE IN ('U', 'V')" in upper:
                table_arg = str(self._param(parameters, 1) or "")
                exists = schema_arg == "sales" and table_arg in {"orders", "customers", "active_orders"}
                return ([(1,)] if exists else []), _col_desc("col_0")
            if "O.TYPE = 'V'" in upper:
                return ([("active_orders",)] if schema_arg == "sales" else []), _col_desc("name")
            return ([("customers",), ("orders",)] if schema_arg == "sales" else []), _col_desc("name")
        if "FROM SYSCOMMENTS AS C JOIN SYSOBJECTS AS O" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            view_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and view_arg == "active_orders":
                return [("SELECT id, total ",), ("FROM sales.orders WHERE is_active = 1",)], _col_desc("text")
            return [], _col_desc("text")
        if "FROM SYSCOLUMNS AS C JOIN SYSOBJECTS AS O" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            col_desc = _col_desc("name", "type_name", "length", "prec", "scale", "status", "default_text")
            if schema_arg == "sales" and table_arg == "orders":
                return [
                    ("id", "int", 4, 0, 0, 128, None),
                    ("customer_id", "int", 4, 0, 0, 0, None),
                    ("total", "numeric", 9, 12, 2, 0, "DEFAULT 0.00"),
                    ("tag", "univarchar", 64, 0, 0, 8, None),
                    ("is_active", "bit", 1, 0, 0, 0, "DEFAULT 1"),
                    ("amount", "money", 8, 0, 0, 8, None),
                    ("created_at", "bigdatetime", 8, 0, 0, 0, None),
                    ("notes", "unitext", 16, 0, 0, 8, None),
                    ("payload", "image", 16, 0, 0, 8, None),
                ], col_desc
            return [], col_desc
        if "FROM SYSINDEXES AS I" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            col_desc = _col_desc(
                "name", "indid", "status", "keycnt", "status2", *(f"col_{pos}" for pos in range(1, 32))
            )
            if schema_arg == "sales" and table_arg == "orders":
                idx_key_cols: dict[int, tuple[str, ...]] = {
                    1: ("id",),
                    2: ("tag",),
                    3: ("customer_id", "created_at"),
                }
                base_rows: list[tuple[Any, ...]] = [
                    ("pk_orders", 1, 2050, 1, 2),
                    ("uq_orders_tag", 2, 2, 1, 2),
                    ("ix_orders_cust_created", 3, 0, 3, 0),
                ]
                return [
                    (*row, *idx_key_cols[row[1]], *((None,) * (31 - len(idx_key_cols[row[1]])))) for row in base_rows
                ], col_desc
            return [], col_desc
        if "FROM SYSREFERENCES AS R" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            fk_desc = tuple((f"col_{i}", None, None, None, None, None, None) for i in range(38))
            if schema_arg == "sales" and table_arg == "orders":
                fk_row: tuple[Any, ...] = (
                    "fk_orders_customer",
                    "customers",
                    "sales",
                    1,
                    101,
                    102,
                    2,
                    *((0,) * 15),
                    1,
                    *((0,) * 15),
                )
                return [fk_row], fk_desc
            return [], fk_desc
        if "SELECT C.COLID, C.NAME FROM SYSCOLUMNS AS C WHERE C.ID =" in upper:
            obj_id = int(self._param(parameters, 0) or 0)
            col_maps: dict[int, list[tuple[int, str]]] = {
                101: [(1, "id"), (2, "customer_id")],
                102: [(1, "id"), (2, "email")],
            }
            return col_maps.get(obj_id, []), _col_desc("colid", "name")
        if "FROM SYSCONSTRAINTS AS C" in upper:
            schema_arg = str(self._param(parameters, 0) or "")
            table_arg = str(self._param(parameters, 1) or "")
            if schema_arg == "sales" and table_arg == "orders":
                return [("ck_orders_total", "CHECK (total >= "), ("ck_orders_total", "0)")], _col_desc("name", "text")
            return [], _col_desc("name", "text")
        if upper.startswith("INSERT "):
            self.next_identity += 1
            return [], None
        if upper.startswith(("UPDATE ", "DELETE ")):
            return [], None
        return list(self.rows), _col_desc("id", "name")

    def execute(self, sql: str, parameters: Any = ()) -> int:
        self.queries.append((sql, parameters))
        return 1

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    ("scheme", "dialect_cls", "default_pool", "broker_base", "url_suffix"),
    [
        pytest.param(
            "bigquery+vertebra",
            SyncBigQueryDialect,
            NullPool,
            SyncBrokerPool,
            "analytics-proj/warehouse",
            id="bigquery-sync",
        ),
        pytest.param(
            "bigquery+vertebra_async",
            AsyncBigQueryDialect,
            NullPool,
            AsyncBrokerPool,
            "analytics-proj/warehouse",
            id="bigquery-async",
        ),
        pytest.param(
            "spanner+vertebra",
            SyncSpannerDialect,
            NullPool,
            SyncBrokerPool,
            "core-proj/prod-inst/music-db",
            id="spanner-sync",
        ),
        pytest.param(
            "spanner+vertebra_async",
            AsyncSpannerDialect,
            NullPool,
            AsyncBrokerPool,
            "core-proj/prod-inst/music-db",
            id="spanner-async",
        ),
        pytest.param(
            "spangres+vertebra",
            SyncSpangresDialect,
            NullPool,
            SyncBrokerPool,
            "core-proj/prod-inst/music-db",
            id="spangres-sync",
        ),
        pytest.param(
            "spangres+vertebra_async",
            AsyncSpangresDialect,
            NullPool,
            AsyncBrokerPool,
            "core-proj/prod-inst/music-db",
            id="spangres-async",
        ),
        pytest.param(
            "databricks+vertebra",
            SyncDatabricksDialect,
            NullPool,
            SyncBrokerPool,
            "token:test-token-placeholder@adb-12345.azuredatabricks.net/main/analytics",
            id="databricks-sync",
        ),
        pytest.param(
            "databricks+vertebra_async",
            AsyncDatabricksDialect,
            NullPool,
            AsyncBrokerPool,
            "token:test-token-placeholder@adb-12345.azuredatabricks.net/main/analytics",
            id="databricks-async",
        ),
        pytest.param(
            "snowflake+vertebra",
            SyncSnowflakeDialect,
            NullPool,
            SyncBrokerPool,
            "alice:test-token-placeholder@xy12345.us-east-1/analytics/public",
            id="snowflake-sync",
        ),
        pytest.param(
            "snowflake+vertebra_async",
            AsyncSnowflakeDialect,
            NullPool,
            AsyncBrokerPool,
            "alice:test-token-placeholder@xy12345.us-east-1/analytics/public",
            id="snowflake-async",
        ),
        pytest.param(
            "db2+vertebra",
            SyncDB2Dialect,
            QueuePool,
            SyncBrokerPool,
            "db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            id="db2-sync",
        ),
        pytest.param(
            "db2+vertebra_async",
            AsyncDB2Dialect,
            AsyncAdaptedQueuePool,
            AsyncBrokerPool,
            "db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            id="db2-async",
        ),
        pytest.param(
            "sybase+vertebra",
            SyncSybaseDialect,
            QueuePool,
            SyncBrokerPool,
            "sa:test-token-placeholder@127.0.0.1:5000/master",
            id="sybase-sync",
        ),
        pytest.param(
            "sybase+vertebra_async",
            AsyncSybaseDialect,
            AsyncAdaptedQueuePool,
            AsyncBrokerPool,
            "sa:test-token-placeholder@127.0.0.1:5000/master",
            id="sybase-async",
        ),
    ],
)
@pytest.mark.parametrize("query_param", ["broker=true", "broker_pool=true"])
def test_extended_dialects_broker_pool_selection_and_shm_broker(
    monkeypatch: pytest.MonkeyPatch,
    scheme: str,
    dialect_cls: type[Any],
    default_pool: type[Any],
    broker_base: type[Any],
    url_suffix: str,
    query_param: str,
) -> None:
    """Verify GCP, Databricks, Db2, and Sybase dialects select default, NullPool, and bound broker pools."""
    base_url = f"{scheme}://{url_suffix}"
    assert dialect_cls.get_pool_class(make_url(base_url)) is default_pool
    assert dialect_cls.get_pool_class(make_url(f"{base_url}?shm_broker=true")) is NullPool

    if scheme.startswith(("db2", "sybase")):
        dialect = dialect_cls(dbapi=cast("Any", StubQmarkDBAPI))
        args, kwargs = dialect.create_connect_args(make_url(f"{base_url}?shm_broker=true"))
        assert args == []
        assert "shm_broker" not in kwargs["url"]

    fake_broker = SyncBrokerTransport(BrokerConfig(pool_size=2, max_overflow=0))
    try:
        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: fake_broker))
        bound_cls = dialect_cls.get_pool_class(make_url(f"{base_url}?{query_param}"))
        assert issubclass(bound_cls, broker_base)
        assert bound_cls._bound_broker is fake_broker

        monkeypatch.setattr(DatabaseRegistry, "default_broker", classmethod(lambda cls: None))
        with pytest.raises(ImproperConfigurationError, match="default broker"):
            dialect_cls.get_pool_class(make_url(f"{base_url}?broker=true"))
    finally:
        fake_broker.close()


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
            {"url": "bigquery+vertebra://analytics-proj/ds"},
        )
        assert AsyncSpannerDialect().create_connect_args(sp_engine.url) == (
            [],
            {"url": "spanner+vertebra_async://core-proj/prod-inst/orders"},
        )
    finally:
        if bq_engine is not None:
            bq_engine.dispose()
        if sp_engine is not None:
            await sp_engine.dispose()
        sync_broker.close()
        await async_broker.close()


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
        async_driver = _AsyncDelegateDriver(_ProtocolFakeGCPDriver())
        async_engine = create_async_engine(
            "bigquery+vertebra_async://analytics-proj/warehouse",
            json_serializer=json.dumps,
            json_deserializer=json.loads,
            async_creator=lambda: AsyncDBAPIConnection(
                "bigquery+vertebra_async://analytics-proj/warehouse",
                driver=async_driver,
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncBigQueryDialect)
            assert async_engine.dialect._json_serializer is json.dumps
            assert async_engine.dialect._json_deserializer is json.loads
            assert async_engine.dialect.identifier_preparer.quote_identifier("user-events") == "`user-events`"
            assert "`user-events`" in str(select(events).where(events.c.id == 1).compile(dialect=async_engine.dialect))
            async with async_engine.connect() as aconn:
                assert (await aconn.execute(select(events).where(events.c.id == 1))).fetchall() == [(1, "alpha")]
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
        "bigquery+vertebra://analytics-proj/warehouse",
        json_serializer=json.dumps,
        json_deserializer=json.loads,
        creator=lambda: SyncDBAPIConnection("bigquery+vertebra://analytics-proj/warehouse", driver=sync_driver),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncBigQueryDialect)
        assert sync_engine.dialect._json_serializer is json.dumps
        assert sync_engine.dialect._json_deserializer is json.loads
        assert sync_engine.dialect.identifier_preparer.quote_identifier("user-events") == "`user-events`"
        assert "`user-events`" in str(select(events).where(events.c.id == 1).compile(dialect=sync_engine.dialect))
        with sync_engine.connect() as conn:
            assert conn.execute(select(events).where(events.c.id == 1)).fetchall() == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info is None
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(events).values(id=2, name="beta"))
        assert any("INSERT INTO `user-events`" in sql for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("scheme_prefix", "asynchronous"),
    [
        pytest.param("spanner", False, id="spanner-sync"),
        pytest.param("spanner", True, id="spanner-async"),
        pytest.param("spangres", False, id="spangres-sync"),
        pytest.param("spangres", True, id="spangres-async"),
    ],
)
async def test_spanner_and_spangres_sqlalchemy21_execution_and_pool(
    scheme_prefix: str,
    asynchronous: bool,
) -> None:
    """Verify Spanner and Spangres SQLAlchemy 2.1 engines execute queries, ping, and use NullPool by default."""
    items = Table("singers", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(64)))
    dsn = f"{scheme_prefix}+{'vertebra_async' if asynchronous else 'vertebra'}://core-proj/prod-inst/music-db"
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeGCPDriver())
        async_engine = create_async_engine(dsn, async_creator=lambda: AsyncDBAPIConnection(dsn, driver=async_driver))
        try:
            assert isinstance(async_engine.pool, NullPool)
            async with async_engine.connect() as aconn:
                assert (await aconn.execute(select(items).where(items.c.id == 1))).fetchall() == [(1, "alpha")]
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
    sync_engine = create_engine(dsn, creator=lambda: SyncDBAPIConnection(dsn, driver=sync_driver))
    try:
        assert isinstance(sync_engine.pool, NullPool)
        with sync_engine.connect() as conn:
            assert conn.execute(select(items).where(items.c.id == 1)).fetchall() == [(1, "alpha")]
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
        "spangres+vertebra://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection("spangres+vertebra://core-proj/prod-inst/music-db", driver=sync_driver),
    )
    try:
        with sync_engine.connect() as conn, pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
            conn.begin_twophase()
        with sync_engine.connect() as conn:
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                conn.recover_twophase()
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                sync_engine.dialect.do_begin_twophase(conn, "xid-1")
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                sync_engine.dialect.do_prepare_twophase(conn, "xid-1")
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                sync_engine.dialect.do_commit_twophase(conn, "xid-1")
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                sync_engine.dialect.do_rollback_twophase(conn, "xid-1")
            with pytest.raises(sa_exc.NotSupportedError, match="two-phase"):
                sync_engine.dialect.do_recover_twophase(conn)
        assert not any("PREPARE TRANSACTION" in sql.upper() for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()

    async_driver = _AsyncDelegateDriver(_ProtocolFakeGCPDriver())
    async_engine = create_async_engine(
        "spangres+vertebra_async://core-proj/prod-inst/music-db",
        async_creator=lambda: AsyncDBAPIConnection(
            "spangres+vertebra_async://core-proj/prod-inst/music-db", driver=async_driver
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
        pytest.param(SyncBigQueryDialect, id="bigquery-sync"),
        pytest.param(AsyncBigQueryDialect, id="bigquery-async"),
        pytest.param(SyncSpannerDialect, id="spanner-sync"),
        pytest.param(AsyncSpannerDialect, id="spanner-async"),
        pytest.param(SyncSpangresDialect, id="spangres-sync"),
        pytest.param(AsyncSpangresDialect, id="spangres-async"),
    ],
)
@pytest.mark.parametrize(
    ("exc_factory", "closed", "expected"),
    [
        (lambda: _ProtocolError("socket lost", sqlstate="08006"), False, True),
        (lambda: _ProtocolError("comm link", sqlstate="08S01"), False, True),
        (lambda: _ProtocolError("admin shutdown", sqlstate="57P01"), False, True),
        (lambda: _ProtocolError("endpoint unavailable", code=14), False, True),
        (lambda: _ProtocolError("rpc failed", code=_FakeGrpcStatusCode("UNAVAILABLE")), False, True),
        (lambda: _ProtocolError("503 UNAVAILABLE: channel closed"), False, True),
        (lambda: _ProtocolError("connection reset by peer"), False, True),
        (lambda: _ProtocolError("generic query error"), True, True),
        (lambda: _ProtocolError("aborted", sqlstate="40001"), False, False),
        (lambda: _ProtocolError("duplicate key", sqlstate="23505"), False, False),
        (lambda: type("SerializationFailure", (Exception,), {})("concurrent update"), False, False),
        (_BrokenStrProtocolError, False, False),
    ],
)
def test_gcp_dialects_is_disconnect_classification(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed: bool,
    expected: bool,
) -> None:
    """Verify BigQuery, Spanner, and Spangres dialects classify 08*, gRPC UNAVAILABLE, and non-disconnects."""
    dialect = dialect_cls()
    assert dialect.is_disconnect(exc_factory(), SimpleNamespace(closed=closed)) is expected


def test_bigquery_execution_context_defaults_and_pre_exec() -> None:
    """Verify BigQueryExecutionContext evaluates column insert defaults and executes DML without lastrowid."""
    driver = _ProtocolFakeGCPDriver()
    engine = create_engine(
        "bigquery+vertebra://analytics-proj/warehouse",
        creator=lambda: SyncDBAPIConnection("bigquery+vertebra://analytics-proj/warehouse", driver=driver),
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
        assert driver.queries == [
            ("INSERT INTO `user-events` (`id`, `status`) VALUES (@id, @status)", {"id": 11, "status": "pending"})
        ]
    finally:
        engine.dispose()


def test_bigquery_information_schema_reflection() -> None:
    """Verify SyncBigQueryDialect INFORMATION_SCHEMA reflection through sqlalchemy.inspect."""
    driver = _BigQueryReflectionFakeDriver()
    engine = create_engine(
        "bigquery+vertebra://analytics-proj/warehouse",
        creator=lambda: SyncDBAPIConnection("bigquery+vertebra://analytics-proj/warehouse", driver=driver),
    )
    try:
        inspector = inspect(engine)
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
        assert inspector.get_foreign_keys("events") == [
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

        queries_before = len(driver.queries)
        assert inspector.get_unique_constraints("events") == []
        assert inspector.get_check_constraints("events") == []
        assert all(
            "UNIQUE" not in sql.upper() and "CHECK" not in sql.upper() for sql, _ in driver.queries[queries_before:]
        )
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
    async_driver = _AsyncDelegateDriver(_BigQueryReflectionFakeDriver())
    async_engine = create_async_engine(
        "bigquery+vertebra_async://analytics-proj/warehouse",
        async_creator=lambda: AsyncDBAPIConnection(
            "bigquery+vertebra_async://analytics-proj/warehouse", driver=async_driver
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            assert await aconn.run_sync(lambda sc: inspect(sc).get_table_names()) == ["events", "users"]
    finally:
        await async_engine.dispose()


def test_bigquery_info_schema_without_dataset_uses_region_qualifier() -> None:
    """Dataset-less BigQuery reflection queries use region-<location>.INFORMATION_SCHEMA."""
    dialect = SyncBigQueryDialect()

    class _StubResult:
        def scalar(self) -> Any:
            return None

        def mappings(self) -> Any:
            return SimpleNamespace(first=lambda: None)

    class _StubConn:
        def __init__(self, url_str: str) -> None:
            self.engine = SimpleNamespace(url=make_url(url_str))
            self.queries: list[str] = []

        def execute(self, stmt: Any, params: Any = None) -> _StubResult:
            _ = params
            self.queries.append(str(stmt))
            return _StubResult()

        def scalar(self, stmt: Any, params: Any = None) -> Any:
            _ = params
            self.queries.append(str(stmt))
            return None

    conn = _StubConn("bigquery+vertebra:///solo-proj?location=europe-west1")
    with pytest.raises(sa_exc.NoSuchTableError):
        dialect.get_table_comment(cast("Any", conn), "missing_tbl")
    assert "`solo-proj.region-europe-west1.INFORMATION_SCHEMA.TABLE_OPTIONS`" in conn.queries[0]
    assert "`solo-proj.region-europe-west1.INFORMATION_SCHEMA.TABLES`" in conn.queries[1]


def test_spanner_execution_context_fire_sequence_and_pre_exec() -> None:
    """Verify SpannerExecutionContext executes fire_sequence and forwards execution options in pre_exec."""

    class _SpannerSeqFakeCursor(ProtocolFakeSyncCursor):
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
                return [(7001,)], _col_desc("SingerId")
            return super().execute_with_description(sql, parameters)

    driver = _SpannerSeqFakeDriver()
    engine = create_engine(
        "spanner+vertebra://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=driver),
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
            assert conn.scalar(seq) == 7001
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


def test_spanner_information_schema_reflection() -> None:
    """Verify SyncSpannerDialect INFORMATION_SCHEMA reflection and empty default schema."""
    driver = _SpannerReflectionFakeDriver()
    engine = create_engine(
        "spanner+vertebra://core-proj/prod-inst/music-db",
        creator=lambda: SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=driver),
    )
    try:
        inspector = inspect(engine)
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
        assert inspector.get_foreign_keys("Albums") == [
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
        assert inspector.get_indexes("Albums") == [
            {
                "name": "idx_albums_title",
                "column_names": ["Title"],
                "unique": True,
                "include_columns": ["Rating"],
                "dialect_options": {"spanner_null_filtered": True, "spanner_storing": ["Rating"]},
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
    async_driver = _AsyncDelegateDriver(_SpannerReflectionFakeDriver())
    async_engine = create_async_engine(
        "spanner+vertebra_async://core-proj/prod-inst/music-db",
        async_creator=lambda: AsyncDBAPIConnection(
            "spanner+vertebra_async://core-proj/prod-inst/music-db", driver=async_driver
        ),
    )
    try:
        async with async_engine.connect() as aconn:
            assert await aconn.run_sync(lambda sc: inspect(sc).get_table_names()) == ["Albums", "Singers"]
            assert await aconn.run_sync(lambda sc: inspect(sc).get_sequence_names()) == ["album_seq", "singer_seq"]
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
    conn = SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=_ProtocolFakeGCPDriver())
    assert not hasattr(conn, "__dict__")
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"
    with pytest.raises(NotImplementedError, match="SERIALIZABLE"):
        dialect.set_isolation_level(conn, "REPEATABLE READ")
    assert dialect.get_isolation_level(conn) == "SERIALIZABLE"
    dialect.set_isolation_level(conn, "SERIALIZABLE")
    assert dialect.detect_autocommit_setting(conn) is False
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
        conn_obj = _OptionConn("spanner+vertebra://core-proj/prod-inst/music-db", driver=driver)
        driver.conn_ref = conn_obj
        created_conns.append(conn_obj)
        return conn_obj

    engine = create_engine("spanner+vertebra://core-proj/prod-inst/music-db", creator=_creator)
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
            raw_conn = created_conns[0]
            assert observed_during_exec == [(True, "exact_staleness:5s", "PRIORITY_LOW", "tx-report")]
            assert raw_conn.read_only is False
            assert raw_conn.staleness == "strong"
            assert raw_conn.request_priority == "PRIORITY_HIGH"
            assert raw_conn.transaction_tag is None
    finally:
        engine.dispose()


@pytest.mark.parametrize("fail_ddl", [False, True])
def test_spanner_execution_context_commits_and_toggles_autocommit_for_ddl(fail_ddl: bool) -> None:
    """Verify SpannerExecutionContext enables autocommit during DDL and restores it on success or failure."""
    observed: list[tuple[str, bool]] = []
    driver = _DDLRecordingDriver(observed, fail_ddl=fail_ddl)
    created_conns: list[SyncDBAPIConnection] = []

    def _creator() -> SyncDBAPIConnection:
        conn_obj = SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=driver)
        conn_obj.autocommit = False
        driver.conn_ref = conn_obj
        created_conns.append(conn_obj)
        return conn_obj

    engine = create_engine("spanner+vertebra://core-proj/prod-inst/music-db", creator=_creator)
    try:
        tbl = Table("ddl_check", MetaData(), Column("id", Integer, primary_key=True))
        with engine.connect() as conn:
            if fail_ddl:
                with pytest.raises(RuntimeError, match="ddl failed"):
                    conn.execute(CreateTable(tbl))
            else:
                conn.execute(CreateTable(tbl))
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
        conn_obj = SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=active_driver)
        conn_obj.autocommit = False
        active_driver.conn_ref = conn_obj
        active_conns.append(conn_obj)
        return conn_obj

    active_engine = create_engine("spanner+vertebra://core-proj/prod-inst/music-db", creator=_active_creator)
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
        conn_obj = SyncDBAPIConnection("spanner+vertebra://core-proj/prod-inst/music-db", driver=ro_driver)
        conn_obj.autocommit = False
        ro_driver.conn_ref = conn_obj
        ro_conns.append(conn_obj)
        return conn_obj

    ro_engine = create_engine("spanner+vertebra://core-proj/prod-inst/music-db", creator=_ro_creator)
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

    conn_obj = _RichConn(_FailingSpannerDriver())
    engine = create_engine(
        "spanner+vertebra://core-proj/prod-inst/music-db", creator=lambda: conn_obj, poolclass=NullPool
    )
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

    class _FailIfQueriedConn:
        autocommit = True

        def cursor(self) -> Any:
            raise AssertionError("SHOW TRANSACTION ISOLATION LEVEL should not run when autocommit=True")

    assert cast("Any", SyncSpangresDialect)().get_isolation_level(cast("Any", _FailIfQueriedConn())) == "AUTOCOMMIT"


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


@pytest.mark.parametrize("mode", ["rest", "thrift"])
def test_databricks_execution_context_pre_exec_and_insert_defaults(mode: str) -> None:
    """Verify DatabricksExecutionContext handles pre_exec and insert defaults in REST and Thrift modes."""
    cursor = StubCursor(rowcount=1, select_column="VAL")
    stub_conn = StubConnection(cursor, mode=mode)
    dialect = SyncDatabricksDialect(arraysize=250, dbapi=cast("Any", StubDBAPI))
    engine = Engine(StaticPool(cast("Any", lambda: stub_conn)), dialect, make_url("databricks://"))
    tbl = Table(
        "items",
        MetaData(),
        Column("id", BigInteger, primary_key=True),
        Column("label", String(), default="default-label"),
        Column("token", String(), default=lambda: "test-token-placeholder"),
    )
    with engine.begin() as conn:
        assert conn.execute(insert(tbl).values(id=1)).rowcount == 1
    assert cursor.arraysize == 250
    assert len(cursor.executed) == 1
    assert "INSERT INTO `items`" in cursor.executed[0][0]
    assert cursor.executed[0][1] == {"id": 1, "label": "default-label", "token": "test-token-placeholder"}

    ctx = DatabricksExecutionContext.__new__(DatabricksExecutionContext)
    ctx.cursor = cast("Any", SimpleNamespace(lastrowid=None))
    assert ctx.get_lastrowid() == 0
    ctx.cursor = cast("Any", SimpleNamespace(lastrowid=42))
    assert ctx.get_lastrowid() == 42


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_databricks_engine_execution_ping_rollback_and_version(asynchronous: bool) -> None:
    """Verify SyncDatabricksDialect and AsyncDatabricksDialect execute SELECT/:name INSERT, ping, and rollback."""
    items = Table("items", MetaData(), Column("id", BigInteger, primary_key=True), Column("name", String()))
    dsn_sync = "databricks+vertebra://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    dsn_async = "databricks+vertebra_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeDatabricksDriver(protocol="thrift"))
        async_engine = create_async_engine(
            dsn_async, async_creator=lambda: AsyncDBAPIConnection(dsn_async, driver=async_driver)
        )
        try:
            assert isinstance(async_engine.dialect, AsyncDatabricksDialect)
            assert async_engine.dialect.positional is False
            assert async_engine.dialect.paramstyle == "named"
            assert async_engine.pool.__class__ is NullPool
            async with async_engine.connect() as aconn:
                assert (
                    await aconn.execute(select(items).where(items.c.id == bindparam("item_id", value=1)))
                ).fetchall() == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (15, 4)
                assert async_engine.dialect.default_schema_name == "default"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(items).values(id=2, name="beta"))
                await aconn.rollback()
            assert async_driver.rollbacks >= 1
            assert any(
                "INSERT INTO `items`" in sql and params == {"id": 2, "name": "beta"}
                for sql, params in async_driver.queries
            )
            assert any(sql == "SELECT 1" for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDatabricksDriver(protocol="thrift")
    sync_engine = create_engine(dsn_sync, creator=lambda: SyncDBAPIConnection(dsn_sync, driver=sync_driver))
    try:
        assert isinstance(sync_engine.dialect, SyncDatabricksDialect)
        assert sync_engine.dialect.positional is False
        assert sync_engine.dialect.paramstyle == "named"
        assert sync_engine.pool.__class__ is NullPool
        with sync_engine.connect() as conn:
            assert conn.execute(select(items).where(items.c.id == bindparam("item_id", value=1))).fetchall() == [
                (1, "alpha")
            ]
            assert sync_engine.dialect.server_version_info == (15, 4)
            assert sync_engine.dialect.default_schema_name == "default"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(items).values(id=2, name="beta"))
            conn.rollback()
        assert sync_driver.rollbacks >= 1
        assert any(
            "INSERT INTO `items`" in sql and params == {"id": 2, "name": "beta"} for sql, params in sync_driver.queries
        )
        assert any(sql == "SELECT 1" for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"dbr_version": "15.4.x-scala2.12"}, (15, 4)),
        ({"dbr_version": "14.3.2"}, (14, 3, 2)),
        ({"dbr_version": None}, None),
        ({"raise_on_version": True}, None),
    ],
)
def test_databricks_server_version_info_and_fallback(
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...] | None,
) -> None:
    """Verify server_version_info parses current_version().dbr_version and falls back safely to None."""
    dsn = "databricks+vertebra://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    driver = _ProtocolFakeDatabricksDriver(**driver_kwargs)
    engine = create_engine(dsn, creator=lambda: SyncDBAPIConnection(dsn, driver=driver, autocommit=True))
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


async def test_databricks_unity_catalog_reflection_two_and_three_part() -> None:
    """Verify active INFORMATION_SCHEMA and 3-part catalog.schema reflection across sync and async dialects."""
    dsn_sync = "databricks+vertebra://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    dsn_async = "databricks+vertebra_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    sync_driver = _ProtocolFakeDatabricksDriver()
    sync_engine = create_engine(
        dsn_sync, creator=lambda: SyncDBAPIConnection(dsn_sync, driver=sync_driver, autocommit=True)
    )
    try:
        inspector = inspect(sync_engine)
        assert inspector.default_schema_name == "default"
        assert inspector.get_schema_names() == ["analytics", "default"]
        assert inspector.has_schema("analytics") is True
        assert inspector.has_schema("missing_schema") is False
        assert inspector.get_table_names() == ["items"]
        assert inspector.get_view_names() == ["active_items"]
        assert inspector.get_view_definition("active_items") == "SELECT id, name FROM `items`"
        assert inspector.has_table("items") is True
        assert inspector.has_table("missing_tbl") is False
        assert inspector.get_table_comment("items") == {"text": None}
        assert inspector.get_indexes("items") == []
        assert inspector.get_pk_constraint("items") == {"constrained_columns": ["id"], "name": "pk_items"}
        assert inspector.get_foreign_keys("items") == [
            {
                "name": "fk_items_self",
                "constrained_columns": ["parent_id"],
                "referred_schema": None,
                "referred_table": "items",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_analytics",
                "constrained_columns": ["event_id"],
                "referred_schema": "analytics",
                "referred_table": "events",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_other_cat",
                "constrained_columns": ["ext_id"],
                "referred_schema": "other_cat.shared",
                "referred_table": "external_refs",
                "referred_columns": ["id"],
            },
        ]
        assert inspector.get_foreign_keys("items", schema="default") == [
            {
                "name": "fk_items_self",
                "constrained_columns": ["parent_id"],
                "referred_schema": "default",
                "referred_table": "items",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_analytics",
                "constrained_columns": ["event_id"],
                "referred_schema": "analytics",
                "referred_table": "events",
                "referred_columns": ["id"],
            },
            {
                "name": "fk_items_other_cat",
                "constrained_columns": ["ext_id"],
                "referred_schema": "other_cat.shared",
                "referred_table": "external_refs",
                "referred_columns": ["id"],
            },
        ]
        assert inspector.get_table_names(schema="main.analytics") == ["events", "tenants"]
        assert any("`main`.INFORMATION_SCHEMA.TABLES" in sql for sql, _ in sync_driver.queries)
        assert inspector.get_view_names(schema="main.analytics") == ["active_events"]
        assert (
            inspector.get_view_definition("active_events", schema="main.analytics")
            == "SELECT id, name FROM `main`.`analytics`.`events`"
        )
        assert inspector.has_table("events", schema="main.analytics") is True
        assert inspector.get_table_comment("events", schema="main.analytics") == {"text": "Analytics event stream"}
        assert inspector.get_indexes("events", schema="main.analytics") == []
        assert inspector.get_unique_constraints("events", schema="main.analytics") == []
        assert inspector.get_check_constraints("events", schema="main.analytics") == []

        col_map = {col["name"]: col for col in inspector.get_columns("events", schema="main.analytics")}
        assert isinstance(col_map["id"]["type"], BigInteger)
        assert col_map["id"].get("autoincrement") is True
        id_identity = col_map["id"].get("identity")
        assert id_identity is not None
        assert id_identity["always"] is True
        assert id_identity["start"] == 10
        assert id_identity["increment"] == 2
        assert col_map["id"].get("comment") == "Event ID"
        assert isinstance(col_map["tenant_id"]["type"], BigInteger)
        assert isinstance(col_map["flag"]["type"], Boolean)
        assert isinstance(col_map["tiny_b"]["type"], TINYINT)
        assert isinstance(col_map["byte_b"]["type"], TINYINT)
        assert isinstance(col_map["small_s"]["type"], SmallInteger)
        assert isinstance(col_map["short_s"]["type"], SmallInteger)
        assert isinstance(col_map["count_i"]["type"], Integer)
        assert isinstance(col_map["count_integer"]["type"], Integer)
        assert isinstance(col_map["flt"]["type"], Float)
        assert isinstance(col_map["rl"]["type"], REAL)
        assert isinstance(col_map["dbl"]["type"], Double)
        assert isinstance(col_map["amount"]["type"], Numeric)
        assert col_map["amount"]["type"].precision == 18
        assert col_map["amount"]["type"].scale == 4
        assert isinstance(col_map["label"]["type"], String)
        assert isinstance(col_map["raw_bytes"]["type"], LargeBinary)
        assert isinstance(col_map["event_date"]["type"], Date)
        assert isinstance(col_map["event_ts"]["type"], TIMESTAMP)
        assert isinstance(col_map["event_ntz"]["type"], TIMESTAMP_NTZ)
        assert isinstance(col_map["payload"]["type"], VARIANT)
        assert isinstance(col_map["empty_col"]["type"], NullType)
        assert isinstance(col_map["tags"]["type"], ARRAY)
        assert isinstance(col_map["attrs"]["type"], MAP)
        profile_type = col_map["profile"]["type"]
        assert isinstance(profile_type, STRUCT)
        assert [name for name, _ in profile_type.fields] == ["id", "tags", "meta", "nested"]
        assert isinstance(profile_type.fields[0][1], BigInteger)
        assert isinstance(profile_type.fields[1][1], ARRAY)
        assert isinstance(profile_type.fields[2][1], MAP)
        assert isinstance(profile_type.fields[3][1], STRUCT)
        assert profile_type.fields[3][1].fields[0][0] == "a:b"
        assert isinstance(profile_type.fields[3][1].fields[0][1], Integer)
        assert isinstance(col_map["bare_struct"]["type"], STRUCT)
        assert col_map["bare_struct"]["type"].fields == ()
        assert DatabricksTypeCompiler(sync_engine.dialect).process(profile_type) == (
            "STRUCT<`id`: BIGINT, `tags`: ARRAY<STRING>, `meta`: MAP<STRING, DECIMAL(10, 2)>, `nested`: STRUCT<`a:b`: INT>>"
        )
        assert inspector.get_pk_constraint("events", schema="main.analytics") == {
            "constrained_columns": ["id"],
            "name": "pk_events",
        }
        assert inspector.get_foreign_keys("events", schema="main.analytics") == [
            {
                "name": "fk_events_tenant",
                "constrained_columns": ["tenant_id"],
                "referred_schema": "main.analytics",
                "referred_table": "tenants",
                "referred_columns": ["id"],
            }
        ]
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_columns("missing_tbl", schema="main.analytics")
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_indexes("missing_tbl", schema="main.analytics")
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_view_definition("missing_view", schema="main.analytics")
    finally:
        sync_engine.dispose()

    async_driver = _AsyncDelegateDriver(_ProtocolFakeDatabricksDriver())
    async_engine = create_async_engine(
        dsn_async, async_creator=lambda: AsyncDBAPIConnection(dsn_async, driver=async_driver, autocommit=True)
    )
    try:
        async with async_engine.connect() as aconn:
            assert await aconn.run_sync(lambda sc: inspect(sc).get_table_names(schema="main.analytics")) == [
                "events",
                "tenants",
            ]
    finally:
        await async_engine.dispose()


@pytest.mark.parametrize(
    ("query", "expected_autocommit"),
    [
        ("?shm_broker=true", True),
        ("?protocol=rest", True),
        ("?http_path=/sql/1.0/warehouses/abc123", True),
        ("?protocol=thrift", None),
        ("?http_path=/sql/protocolv1/o/123/456", None),
        ("?autocommit=false", None),
    ],
)
@pytest.mark.parametrize(
    ("scheme", "dialect_cls"),
    [
        pytest.param("databricks+vertebra", SyncDatabricksDialect, id="databricks-sync"),
        pytest.param("databricks+vertebra_async", AsyncDatabricksDialect, id="databricks-async"),
    ],
)
def test_databricks_create_connect_args_autocommit_defaults(
    scheme: str,
    dialect_cls: type[Any],
    query: str,
    expected_autocommit: bool | None,
) -> None:
    """Verify Databricks create_connect_args strips shm_broker and defaults REST/warehouse mode to autocommit=True."""
    url = f"{scheme}://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/analytics{query}"
    args, kwargs = dialect_cls(dbapi=cast("Any", StubDBAPI)).create_connect_args(make_url(url))
    assert args == []
    assert "shm_broker" not in kwargs["url"]
    if expected_autocommit is None:
        assert "autocommit" not in kwargs
    else:
        assert kwargs.get("autocommit") is expected_autocommit


async def test_databricks_rest_autocommit_default_avoids_begin_error_while_thrift_begins() -> None:
    """Verify REST mode defaults to autocommit=True (no NotSupportedError on begin) while Thrift retains transactions."""
    rest_dsn = "databricks+vertebra://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    rest_driver = _ProtocolFakeDatabricksDriver(protocol="rest")
    rest_dialect = SyncDatabricksDialect(dbapi=cast("Any", StubDBAPI))
    _, rest_kwargs = rest_dialect.create_connect_args(make_url(rest_dsn))
    assert rest_kwargs.get("autocommit") is True

    rest_conn = SyncDBAPIConnection(rest_kwargs["url"], driver=rest_driver, autocommit=rest_kwargs.get("autocommit"))
    rest_conn.begin()
    assert rest_driver.begins == 0
    rest_conn.close()

    rest_tx_conn = SyncDBAPIConnection(
        rest_dsn, driver=_ProtocolFakeDatabricksDriver(protocol="rest"), autocommit=False
    )
    with pytest.raises(NotSupportedError, match="stateless 'rest' mode"):
        rest_tx_conn.begin()
    rest_tx_conn.close()

    thrift_driver = _ProtocolFakeDatabricksDriver(protocol="thrift")
    _, thrift_kwargs = rest_dialect.create_connect_args(make_url(f"{rest_dsn}?protocol=thrift"))
    assert "autocommit" not in thrift_kwargs
    thrift_conn = SyncDBAPIConnection(
        thrift_kwargs["url"], driver=thrift_driver, autocommit=thrift_kwargs.get("autocommit")
    )
    thrift_conn.begin()
    assert thrift_driver.begins == 1
    thrift_conn.close()

    async_rest_dsn = (
        "databricks+vertebra_async://token:test-token-placeholder@adb-12345.azuredatabricks.net/main/default"
    )
    async_rest_driver = _AsyncDelegateDriver(_ProtocolFakeDatabricksDriver(protocol="rest"))
    _, async_rest_kwargs = AsyncDatabricksDialect(dbapi=cast("Any", StubDBAPI)).create_connect_args(
        make_url(async_rest_dsn)
    )
    assert async_rest_kwargs.get("autocommit") is True
    async_rest_conn = AsyncDBAPIConnection(
        async_rest_kwargs["url"], driver=async_rest_driver, autocommit=async_rest_kwargs.get("autocommit")
    )
    await async_rest_conn.begin()
    assert async_rest_driver.begins == 0
    await async_rest_conn.close()


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: ConnectionFailure("network dropped"), False, True),
        (
            lambda: sa_exc.OperationalError("SELECT 1", {}, cast("Any", ConnectionFailure("transport lost"))),
            False,
            True,
        ),
        (lambda: _ProtocolError("connection link failure", sqlstate="08001"), False, True),
        (lambda: _ProtocolError("connection failure", sqlstate="08006"), False, True),
        (lambda: _ProtocolError("communication link failure", sqlstate="08S01"), False, True),
        (lambda: _ProtocolError("Databricks API error (HTTP 502): Bad Gateway", http_status=502), False, True),
        (lambda: _ProtocolError("Databricks API error (HTTP 503): Service Unavailable"), False, True),
        (lambda: _ProtocolError("Gateway timeout", http_status=504), False, True),
        (lambda: _ProtocolError("Databricks Thrift error: transport closed"), False, True),
        (lambda: _ProtocolError("TTransportException: Thrift transport closed"), False, True),
        (lambda: _ProtocolError("HTTP transport error: connection reset by peer"), False, True),
        (lambda: _ProtocolError("Databricks client is closed"), False, True),
        (
            lambda: sa_exc.OperationalError("SELECT 1", {}, cast("Any", _ProtocolError("Thrift transport closed"))),
            False,
            True,
        ),
        (lambda: _ProtocolError("query cancelled", sqlstate="57014"), False, False),
        (lambda: _ProtocolError("deadlock", sqlstate="40001"), False, False),
        (lambda: _ProtocolError("unauthorized", http_status=401), False, False),
        (lambda: _ProtocolError("forbidden", http_status=403), False, False),
        (lambda: _ProtocolError("syntax error", http_status=400, sqlstate="42601"), False, False),
        (lambda: _ProtocolError("connection dropped"), True, True),
        (_BrokenStrProtocolError, False, False),
    ],
)
@pytest.mark.parametrize(
    "dialect_cls",
    [
        pytest.param(SyncDatabricksDialect, id="databricks-sync"),
        pytest.param(AsyncDatabricksDialect, id="databricks-async"),
    ],
)
def test_databricks_is_disconnect_classification(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Databricks disconnect classification for 08* SQLSTATEs, HTTP 502/503/504, and Thrift transport errors."""
    dialect = dialect_cls(dbapi=cast("Any", StubDBAPI))
    assert dialect.is_disconnect(exc_factory(), connection=SimpleNamespace(closed=closed_conn)) is expected


def test_db2_execution_context_fire_sequence_and_lastrowid() -> None:
    """Verify DB2ExecutionContext fires NEXT VALUE FOR sequences and falls back to IDENTITY_VAL_LOCAL()."""
    val_desc = _col_desc("VAL")
    seq_cursor = StubCursor(rows=[(42,)], description=val_desc)
    seq_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(seq_cursor))),
        SyncDB2Dialect(dbapi=cast("Any", StubQmarkDBAPI)),
        make_url("db2://user@host/db"),
    )
    with seq_engine.connect() as conn:
        assert conn.scalar(SASequence("seq_orders")) == 42
    assert seq_cursor.executed == [("SELECT NEXT VALUE FOR seq_orders FROM SYSIBM.SYSDUMMY1", ())]

    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    fallback_cursor = StubCursor(rows=[(Decimal(99),)], description=val_desc, lastrowid=None)
    fallback_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(fallback_cursor))),
        SyncDB2Dialect(dbapi=cast("Any", StubQmarkDBAPI)),
        make_url("db2://user@host/db"),
    )
    fallback_engine.dialect.insert_returning = False
    with fallback_engine.connect() as conn:
        assert conn.execute(insert(items).values(name="widget")).inserted_primary_key == (99,)
    assert fallback_cursor.executed == [
        ("INSERT INTO items (name) VALUES (?)", ("widget",)),
        ("SELECT IDENTITY_VAL_LOCAL() FROM SYSIBM.SYSDUMMY1", ()),
    ]

    direct_cursor = StubCursor(description=val_desc, lastrowid=17)
    direct_engine = Engine(
        StaticPool(cast("Any", lambda: StubConnection(direct_cursor))),
        SyncDB2Dialect(dbapi=cast("Any", StubQmarkDBAPI)),
        make_url("db2://user@host/db"),
    )
    direct_engine.dialect.insert_returning = False
    with direct_engine.connect() as conn:
        assert conn.execute(insert(items).values(name="gadget")).inserted_primary_key == (17,)
    assert direct_cursor.executed == [("INSERT INTO items (name) VALUES (?)", ("gadget",))]


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_db2_engine_execution_ping_transactions_and_version(asynchronous: bool) -> None:
    """Verify SyncDB2Dialect and AsyncDB2Dialect execute SELECT/INSERT, commit/rollback, ping, and detect version."""
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeDB2Driver())
        async_engine = create_async_engine(
            "db2+vertebra_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            async_creator=lambda: AsyncDBAPIConnection(
                "db2+vertebra_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
                driver=async_driver,
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncDB2Dialect)
            assert async_engine.dialect.positional is True
            assert async_engine.dialect.paramstyle == "qmark"
            async with async_engine.connect() as aconn:
                assert (await aconn.execute(select(items).where(items.c.id == 1))).fetchall() == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (11, 5, 9, 0)
                assert async_engine.dialect.default_schema_name == "db2inst1"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                await aconn.execute(insert(items).values(id=2, name="beta"))
                await aconn.commit()
                await aconn.execute(insert(items).values(id=3, name="gamma"))
                await aconn.rollback()
            assert async_driver.commits >= 1
            assert async_driver.rollbacks >= 1
            assert any("INSERT INTO items" in sql and params == (2, "beta") for sql, params in async_driver.queries)
            assert any("SELECT 1 FROM SYSIBM.SYSDUMMY1" in sql for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDB2Driver()
    sync_engine = create_engine(
        "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            driver=sync_driver,
        ),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncDB2Dialect)
        assert sync_engine.dialect.positional is True
        assert sync_engine.dialect.paramstyle == "qmark"
        with sync_engine.connect() as conn:
            assert conn.execute(select(items).where(items.c.id == 1)).fetchall() == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info == (11, 5, 9, 0)
            assert sync_engine.dialect.default_schema_name == "db2inst1"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            conn.execute(insert(items).values(id=2, name="beta"))
            conn.commit()
            conn.execute(insert(items).values(id=3, name="gamma"))
            conn.rollback()
        assert sync_driver.commits >= 1
        assert sync_driver.rollbacks >= 1
        assert any("INSERT INTO items" in sql and params == (2, "beta") for sql, params in sync_driver.queries)
        assert any("SELECT 1 FROM SYSIBM.SYSDUMMY1" in sql for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"server_version_info": (12, 1, 0)}, (12, 1, 0)),
        ({"service_level": "DB2 v11.5.9.0"}, (11, 5, 9, 0)),
        ({"raise_on_sysproc": True}, (11, 5, 0)),
        ({"service_level": None}, (11, 5, 0)),
    ],
)
def test_db2_server_version_info_detection_and_fallback(
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...],
) -> None:
    """Verify server_version_info uses driver metadata, SYSPROC.ENV_GET_INST_INFO, or (11, 5, 0) fallback."""
    driver = _ProtocolFakeDB2Driver(**driver_kwargs)
    engine = create_engine(
        "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb", driver=driver
        ),
    )
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


def test_db2_syscat_reflection() -> None:
    """Verify SYSCAT.* reflection for schemas, tables, views, columns, PKs, FKs, indexes, checks, and sequences."""
    driver = _ProtocolFakeDB2Driver()
    engine = create_engine(
        "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb", driver=driver
        ),
    )
    try:
        inspector = inspect(engine)
        assert inspector.get_schema_names() == ["app", "db2inst1"]
        assert inspector.has_schema("app") is True
        assert inspector.has_schema("MISSING") is False
        assert inspector.get_table_names(schema="app") == ["customers", "orders"]
        assert inspector.get_view_names(schema="APP") == ["active_orders"]
        assert inspector.has_table("orders", schema="app") is True
        assert inspector.has_table("active_orders", schema="APP") is True
        assert inspector.has_table("missing_tbl", schema="app") is False
        assert (
            inspector.get_view_definition("active_orders", schema="app")
            == "SELECT ID, TOTAL FROM APP.ORDERS WHERE STATUS = 'OPEN'"
        )
        assert inspector.get_sequence_names(schema="app") == ["order_seq"]
        assert inspector.has_sequence("order_seq", schema="app") is True

        columns = inspector.get_columns("orders", schema="app")
        assert [col["name"] for col in columns] == [
            "id",
            "customer_id",
            "total",
            "tag",
            "is_active",
            "weight",
            "precise_weight",
            "payload",
            "created_at",
            "double_total",
            "fixed_hash",
            "raw_token",
        ]
        assert isinstance(columns[0]["type"], BigInteger)
        assert columns[0].get("autoincrement") is True
        identity_info = columns[0].get("identity")
        assert identity_info is not None
        assert identity_info["always"] is True
        assert columns[0].get("comment") == "Primary order identifier"
        assert isinstance(columns[2]["type"], DECIMAL)
        assert columns[2]["type"].precision == 12
        assert columns[2]["type"].scale == 2
        assert columns[2]["default"] == "0.00"
        assert isinstance(columns[3]["type"], String)
        assert columns[3]["type"].length == 64
        assert isinstance(columns[5]["type"], DECFLOAT)
        assert columns[5]["type"].precision == 16
        assert isinstance(columns[6]["type"], DECFLOAT)
        assert columns[6]["type"].precision == 34
        assert isinstance(columns[7]["type"], XML)
        assert isinstance(columns[8]["type"], DB2_TIMESTAMP)
        assert columns[8]["type"].precision == 6
        assert columns[9].get("computed") == {"sqltext": "TOTAL * 2", "persisted": True}
        assert isinstance(columns[10]["type"], BINARY)
        assert columns[10]["type"].length == 16
        assert isinstance(columns[11]["type"], VARBINARY)
        assert columns[11]["type"].length == 32
        assert inspector.get_pk_constraint("orders", schema="app") == {
            "constrained_columns": ["id"],
            "name": "pk_orders",
        }
        assert inspector.get_foreign_keys("orders", schema="app") == [
            {
                "name": "fk_orders_customer",
                "constrained_columns": ["customer_id"],
                "referred_schema": "app",
                "referred_table": "customers",
                "referred_columns": ["id"],
                "options": {"ondelete": "CASCADE"},
            }
        ]
        assert inspector.get_indexes("orders", schema="app") == [
            {
                "name": "idx_orders_customer_created",
                "column_names": ["customer_id", "created_at"],
                "unique": False,
                "include_columns": ["total"],
                "column_sorting": {"created_at": ("desc",)},
            },
            {
                "name": "idx_orders_tag",
                "column_names": ["tag"],
                "unique": True,
                "duplicates_constraint": "uq_orders_tag",
            },
        ]
        assert inspector.get_unique_constraints("orders", schema="app") == [
            {"name": "uq_orders_tag", "column_names": ["tag"]}
        ]
        assert inspector.get_check_constraints("orders", schema="app") == [
            {"name": "ck_orders_total", "sqltext": "TOTAL >= 0"}
        ]
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_columns("nonexistent", schema="app")
    finally:
        engine.dispose()


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_db2_isolation_level_switching(asynchronous: bool) -> None:
    """Verify AUTOCOMMIT and UR/CS/RS/RR isolation level switching on sync and async Db2 dialects."""
    expected_levels = ("AUTOCOMMIT", "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE")
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeDB2Driver())
        async_engine = create_async_engine(
            "db2+vertebra_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
            async_creator=lambda: AsyncDBAPIConnection(
                "db2+vertebra_async://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb", driver=async_driver
            ),
        )
        try:
            assert async_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
            async with async_engine.connect() as aconn:
                assert await aconn.run_sync(lambda sc: sc.get_isolation_level()) == "READ COMMITTED"
                s_conn = await aconn.execution_options(isolation_level="SERIALIZABLE")
                assert await s_conn.run_sync(lambda sc: sc.get_isolation_level()) == "SERIALIZABLE"
                assert async_driver.current_isolation == "RR"
                ur_conn = await s_conn.execution_options(isolation_level="READ UNCOMMITTED")
                assert await ur_conn.run_sync(lambda sc: sc.get_isolation_level()) == "READ UNCOMMITTED"
                assert async_driver.current_isolation == "UR"
                ac_conn = await ur_conn.execution_options(isolation_level="AUTOCOMMIT")
                assert await ac_conn.run_sync(lambda sc: sc.get_isolation_level()) == "AUTOCOMMIT"
                rs_conn = await ac_conn.execution_options(isolation_level="REPEATABLE READ")
                assert await rs_conn.run_sync(lambda sc: sc.get_isolation_level()) == "REPEATABLE READ"
                assert async_driver.current_isolation == "RS"
                with pytest.raises(sa_exc.ArgumentError, match="Invalid Db2 isolation level"):
                    await rs_conn.run_sync(
                        lambda sc: async_engine.dialect.set_isolation_level(
                            cast("Any", sc.connection.dbapi_connection), cast("Any", "SNAPSHOT")
                        )
                    )
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeDB2Driver()
    sync_engine = create_engine(
        "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb", driver=sync_driver
        ),
    )
    try:
        assert sync_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
        with sync_engine.connect() as conn:
            assert conn.get_isolation_level() == "READ COMMITTED"
            sync_s_conn = conn.execution_options(isolation_level="SERIALIZABLE")
            assert sync_s_conn.get_isolation_level() == "SERIALIZABLE"
            assert sync_driver.current_isolation == "RR"
            sync_ur_conn = sync_s_conn.execution_options(isolation_level="READ UNCOMMITTED")
            assert sync_ur_conn.get_isolation_level() == "READ UNCOMMITTED"
            assert sync_driver.current_isolation == "UR"
            sync_ac_conn = sync_ur_conn.execution_options(isolation_level="AUTOCOMMIT")
            assert sync_ac_conn.get_isolation_level() == "AUTOCOMMIT"
            sync_rs_conn = sync_ac_conn.execution_options(isolation_level="REPEATABLE READ")
            assert sync_rs_conn.get_isolation_level() == "REPEATABLE READ"
            assert sync_driver.current_isolation == "RS"
            assert sync_rs_conn.connection.dbapi_connection is not None
            with pytest.raises(sa_exc.ArgumentError, match="Invalid Db2 isolation level"):
                sync_engine.dialect.set_isolation_level(
                    sync_rs_conn.connection.dbapi_connection, cast("Any", "SNAPSHOT")
                )
    finally:
        sync_engine.dispose()


def _make_serialization_failure(
    message: str,
    *,
    sqlstate: str | None = None,
    vendor_code: int | None = None,
) -> SerializationFailure:
    err = SerializationFailure(message)
    if sqlstate is not None:
        err.sqlstate = sqlstate
    if vendor_code is not None:
        err.vendor_code = vendor_code
    return err


def test_db2_quoted_name_preserved_for_case_sensitive_identifiers() -> None:
    """Verify _get_default_schema_name and _norm_ident preserve quoted_name(quote=True) for lowercase Db2 names."""
    dialect = SyncDB2Dialect(dbapi=cast("Any", StubQmarkDBAPI))
    lower_ident = dialect._norm_ident("lowercase_col")
    assert isinstance(lower_ident, quoted_name)
    assert lower_ident.quote is True
    assert lower_ident == "lowercase_col"
    assert dialect._norm_ident("ORDERS") == "orders"

    driver = _ProtocolFakeDB2Driver()
    driver.current_schema = "lowercase_schema"
    engine = create_engine(
        "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb",
        creator=lambda: SyncDBAPIConnection(
            "db2+vertebra://db2inst1:test-token-placeholder@127.0.0.1:50000/testdb", driver=driver
        ),
    )
    try:
        with engine.connect():
            default_schema = engine.dialect.default_schema_name
            assert isinstance(default_schema, quoted_name)
            assert default_schema.quote is True
            assert default_schema == "lowercase_schema"
    finally:
        engine.dispose()


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: _ProtocolError("comm failure", vendor_code=-30081), False, True),
        (lambda: _ProtocolError("db manager not available", sqlcode=-1224), False, True),
        (lambda: _ProtocolError("rollback on disconnect", sqlcode="-1229"), False, True),
        (lambda: _ProtocolError("connection failure", sqlstate="08006"), False, True),
        (lambda: _ProtocolError("client unable to connect", sqlstate="08001"), False, True),
        (lambda: _ProtocolError("unit of work rolled back", sqlstate="40003"), False, True),
        (lambda: _ProtocolError("resource unavailable", sqlstate="57019"), False, True),
        (lambda: _make_serialization_failure("uow rollback", sqlstate="40003"), False, True),
        (lambda: _make_serialization_failure("session dropped", vendor_code=-1229), False, True),
        (lambda: _make_serialization_failure("deadlock rollback", sqlstate="40001", vendor_code=-911), False, False),
        (
            lambda: sa_exc.OperationalError("SELECT 1", {}, cast("Any", _ProtocolError("dropped", vendor_code=-30081))),
            False,
            True,
        ),
        (lambda: _ProtocolError("query cancelled", vendor_code=-952, sqlstate="57014"), False, False),
        (lambda: _ProtocolError("cancelled with transport state", vendor_code=-952, sqlstate="08001"), False, False),
        (lambda: _ProtocolError("statement cancelled", sqlstate="57014"), False, False),
        (lambda: _ProtocolError("auth failure", vendor_code=-30082, sqlstate="08001"), False, False),
        (lambda: _ProtocolError("unique violation", vendor_code=-803, sqlstate="23505"), False, False),
        (lambda: _ProtocolError("deadlock rollback", vendor_code=-911, sqlstate="40001"), False, False),
        (lambda: _ProtocolError("lock timeout", vendor_code=-913), False, False),
        (lambda: _ProtocolError("connection dropped"), True, True),
        (_BrokenStrProtocolError, False, False),
    ],
)
@pytest.mark.parametrize(
    "dialect_cls",
    [
        pytest.param(SyncDB2Dialect, id="db2-sync"),
        pytest.param(AsyncDB2Dialect, id="db2-async"),
    ],
)
def test_db2_is_disconnect_codes_and_sqlstates(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Db2 disconnect rules handle negative SQLCODEs, SQLSTATEs, and non-disconnect overrides."""
    dialect = dialect_cls(dbapi=cast("Any", StubQmarkDBAPI))
    assert dialect.is_disconnect(exc_factory(), connection=SimpleNamespace(closed=closed_conn)) is expected


def test_sybase_execution_context_identity_postfetch() -> None:
    """Verify SybaseExecutionContext fetches SELECT @@identity only on implicit-PK inserts without cursor.lastrowid."""
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))

    def _sybase_engine(cursor: StubCursor) -> Engine:
        return Engine(
            StaticPool(cast("Any", lambda: StubConnection(cursor))),
            SyncSybaseDialect(dbapi=cast("Any", StubQmarkDBAPI)),
            make_url("sybase://sa@127.0.0.1:5000/master"),
        )

    fallback_cursor = StubCursor(rows=[(Decimal(42),)], select_column="IDENTITY")
    with _sybase_engine(fallback_cursor).connect() as conn:
        result = conn.execute(insert(items).values(name="widget"))
        assert result.inserted_primary_key == (42,)
        assert result.rowcount == 1
    assert fallback_cursor.executed == [("INSERT INTO items (name) VALUES (?)", ("widget",)), ("SELECT @@identity", ())]

    direct_cursor = StubCursor(lastrowid=17, select_column="IDENTITY")
    with _sybase_engine(direct_cursor).connect() as conn:
        assert conn.execute(insert(items).values(name="gadget")).inserted_primary_key == (17,)
    assert direct_cursor.executed == [("INSERT INTO items (name) VALUES (?)", ("gadget",))]

    explicit_cursor = StubCursor(rows=[(99,)], select_column="IDENTITY")
    with _sybase_engine(explicit_cursor).connect() as conn:
        assert conn.execute(insert(items).values(id=5, name="explicit")).inserted_primary_key == (5,)
    assert explicit_cursor.executed == [("INSERT INTO items (id, name) VALUES (?, ?)", (5, "explicit"))]

    non_insert_cursor = StubCursor(rows=[(1, "alpha")], select_column="IDENTITY")
    with _sybase_engine(non_insert_cursor).connect() as conn:
        conn.execute(update(items).where(items.c.id == 1).values(name="updated"))
        conn.execute(delete(items).where(items.c.id == 1))
        conn.execute(select(items.c.id, items.c.name))
    assert [stmt for stmt, _ in non_insert_cursor.executed] == [
        "UPDATE items SET name=? WHERE items.id = ?",
        "DELETE FROM items WHERE items.id = ?",
        "SELECT items.id, items.name \nFROM items",
    ]

    bulk_cursor = StubCursor(rows=[(77,)], select_column="IDENTITY", record_executemany_in_executed=True)
    with _sybase_engine(bulk_cursor).connect() as conn:
        conn.execute(insert(items), [{"name": "one"}, {"name": "two"}])
    assert bulk_cursor.executed == [("INSERT INTO items (name) VALUES (?)", [("one",), ("two",)])]

    composite_items = Table(
        "composite_items",
        MetaData(),
        Column("tenant_id", Integer, primary_key=True, autoincrement=False),
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(50)),
    )
    comp_cursor = StubCursor(rows=[(Decimal(88),)], select_column="IDENTITY")
    with _sybase_engine(comp_cursor).connect() as conn:
        assert conn.execute(insert(composite_items).values(tenant_id=10, name="comp")).inserted_primary_key == (10, 88)
    assert comp_cursor.executed == [
        ("INSERT INTO composite_items (tenant_id, name) VALUES (?, ?)", (10, "comp")),
        ("SELECT @@identity", ()),
    ]

    comp_explicit_cursor = StubCursor(rows=[(Decimal(99),)], select_column="IDENTITY")
    with _sybase_engine(comp_explicit_cursor).connect() as conn:
        assert conn.execute(
            insert(composite_items).values(tenant_id=10, id=7, name="explicit")
        ).inserted_primary_key == (10, 7)
    assert comp_explicit_cursor.executed == [
        ("INSERT INTO composite_items (tenant_id, id, name) VALUES (?, ?, ?)", (10, 7, "explicit")),
    ]


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sybase_engine_execution_identity_ping_and_transactions(asynchronous: bool) -> None:
    """Verify SyncSybaseDialect and AsyncSybaseDialect execute SELECT/INSERT+identity, commit/rollback, and ping."""
    items = Table("items", MetaData(), Column("id", Integer, primary_key=True), Column("name", String(50)))
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeSybaseDriver())
        async_engine = create_async_engine(
            "sybase+vertebra_async://sa:test-token-placeholder@127.0.0.1:5000/master",
            async_creator=lambda: AsyncDBAPIConnection(
                "sybase+vertebra_async://sa:test-token-placeholder@127.0.0.1:5000/master", driver=async_driver
            ),
        )
        try:
            assert isinstance(async_engine.dialect, AsyncSybaseDialect)
            assert async_engine.dialect.name == "sybase"
            assert async_engine.dialect.driver == "vertebra_async"
            assert async_engine.dialect.positional is True
            assert async_engine.dialect.paramstyle == "qmark"
            async with async_engine.connect() as aconn:
                assert (await aconn.execute(select(items).where(items.c.id == 1))).fetchall() == [(1, "alpha")]
                assert async_engine.dialect.server_version_info == (16, 0, 4)
                assert async_engine.dialect.default_schema_name == "dbo"
                ping_ok = await aconn.run_sync(
                    lambda sc: (
                        sc.connection.dbapi_connection is not None
                        and async_engine.dialect.do_ping(sc.connection.dbapi_connection)
                    )
                )
                assert ping_ok is True
                assert (await aconn.execute(insert(items).values(name="beta"))).inserted_primary_key == (101,)
                await aconn.commit()
                await aconn.execute(insert(items).values(name="gamma"))
                await aconn.rollback()
            assert async_driver.commits >= 1
            assert async_driver.rollbacks >= 1
            assert any("INSERT INTO items" in sql and params == ("beta",) for sql, params in async_driver.queries)
            assert any("SELECT @@identity" in sql for sql, _ in async_driver.queries)
            assert any(sql == "SELECT 1" for sql, _ in async_driver.queries)
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeSybaseDriver()
    sync_engine = create_engine(
        "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master", driver=sync_driver
        ),
    )
    try:
        assert isinstance(sync_engine.dialect, SyncSybaseDialect)
        assert sync_engine.dialect.name == "sybase"
        assert sync_engine.dialect.driver == "vertebra"
        assert sync_engine.dialect.positional is True
        assert sync_engine.dialect.paramstyle == "qmark"
        with sync_engine.connect() as conn:
            assert conn.execute(select(items).where(items.c.id == 1)).fetchall() == [(1, "alpha")]
            assert sync_engine.dialect.server_version_info == (16, 0, 4)
            assert sync_engine.dialect.default_schema_name == "dbo"
            dbapi_conn = conn.connection.dbapi_connection
            assert dbapi_conn is not None
            assert sync_engine.dialect.do_ping(dbapi_conn) is True
            assert conn.execute(insert(items).values(name="beta")).inserted_primary_key == (101,)
            conn.commit()
            conn.execute(insert(items).values(name="gamma"))
            conn.rollback()
        assert sync_driver.commits >= 1
        assert sync_driver.rollbacks >= 1
        assert any("INSERT INTO items" in sql and params == ("beta",) for sql, params in sync_driver.queries)
        assert any("SELECT @@identity" in sql for sql, _ in sync_driver.queries)
        assert any(sql == "SELECT 1" for sql, _ in sync_driver.queries)
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("driver_kwargs", "expected_version"),
    [
        ({"server_version_info": (16, 0, 4, 2)}, (16, 0, 4, 2)),
        ({"version_banner": "Adaptive Server Enterprise/16.0.4/EBF 30456"}, (16, 0, 4)),
        ({"version_banner": "Adaptive Server Enterprise/15.7/EBF 24645 SMP"}, (15, 7)),
        ({"version_banner": "Non-ASE Stub Banner 9.9"}, (16, 0, 0)),
        ({"version_banner": None}, (16, 0, 0)),
        ({"server_version_info": ("bad", "tuple"), "version_banner": "not-ase"}, (16, 0, 0)),
        ({"raise_on_version": True}, (16, 0, 0)),
    ],
)
def test_sybase_server_version_info_detection_and_fallback(
    driver_kwargs: dict[str, Any],
    expected_version: tuple[int, ...],
) -> None:
    """Verify server_version_info parses driver metadata and @@version safely, defaulting to (16, 0, 0)."""
    driver = _ProtocolFakeSybaseDriver(**driver_kwargs)
    engine = create_engine(
        "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master", driver=driver
        ),
    )
    try:
        with engine.connect():
            assert engine.dialect.server_version_info == expected_version
    finally:
        engine.dispose()


def test_sybase_catalog_reflection() -> None:
    """Verify SAP ASE catalog reflection across sysusers, sysobjects, syscomments, syscolumns, sysindexes, and sysreferences."""
    driver = _ProtocolFakeSybaseDriver()
    engine = create_engine(
        "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master", driver=driver
        ),
    )
    try:
        inspector = inspect(engine)
        assert inspector.get_schema_names() == ["dbo", "sales"]
        assert inspector.get_table_names(schema="sales") == ["customers", "orders"]
        assert inspector.get_view_names(schema="sales") == ["active_orders"]
        assert inspector.has_table("orders", schema="sales") is True
        assert inspector.has_table("active_orders", schema="sales") is True
        assert inspector.has_table("missing_tbl", schema="sales") is False
        assert (
            inspector.get_view_definition("active_orders", schema="sales")
            == "SELECT id, total FROM sales.orders WHERE is_active = 1"
        )
        columns = inspector.get_columns("orders", schema="sales")
        assert [col["name"] for col in columns] == [
            "id",
            "customer_id",
            "total",
            "tag",
            "is_active",
            "amount",
            "created_at",
            "notes",
            "payload",
        ]
        assert isinstance(columns[0]["type"], Integer)
        assert columns[0]["nullable"] is False
        assert columns[0].get("autoincrement") is True
        assert columns[0].get("identity") is not None
        assert isinstance(columns[2]["type"], NUMERIC)
        assert columns[2]["type"].precision == 12
        assert columns[2]["type"].scale == 2
        assert columns[2]["default"] == "0.00"
        assert isinstance(columns[3]["type"], UNIVARCHAR)
        assert columns[3]["type"].length == 32
        assert columns[3]["nullable"] is True
        assert isinstance(columns[4]["type"], BIT)
        assert columns[4]["default"] == "1"
        assert isinstance(columns[5]["type"], MONEY)
        assert isinstance(columns[6]["type"], BIGDATETIME)
        assert isinstance(columns[7]["type"], UNITEXT)
        assert isinstance(columns[8]["type"], IMAGE)
        assert inspector.get_pk_constraint("orders", schema="sales") == {
            "constrained_columns": ["id"],
            "name": "pk_orders",
        }
        assert inspector.get_foreign_keys("orders", schema="sales") == [
            {
                "name": "fk_orders_customer",
                "constrained_columns": ["customer_id"],
                "referred_schema": "sales",
                "referred_table": "customers",
                "referred_columns": ["id"],
            }
        ]
        assert inspector.get_indexes("orders", schema="sales") == [
            {
                "name": "uq_orders_tag",
                "column_names": ["tag"],
                "unique": True,
                "duplicates_constraint": "uq_orders_tag",
            },
            {"name": "ix_orders_cust_created", "column_names": ["customer_id", "created_at"], "unique": False},
        ]
        assert inspector.get_unique_constraints("orders", schema="sales") == [
            {"name": "uq_orders_tag", "column_names": ["tag"]}
        ]
        assert inspector.get_check_constraints("orders", schema="sales") == [
            {"name": "ck_orders_total", "sqltext": "CHECK (total >= 0)"}
        ]
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_columns("nonexistent", schema="sales")
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_check_constraints("nonexistent", schema="sales")
        with pytest.raises(sa_exc.NoSuchTableError):
            inspector.get_view_definition("nonexistent_view", schema="sales")
        with pytest.raises(sa_exc.ArgumentError, match="Cross-database"):
            inspector.get_table_names(schema="otherdb.sales")

        col_queries = [sql for sql, _ in driver.queries if "FROM syscolumns AS c JOIN sysobjects AS o" in sql]
        assert col_queries
        assert all("o.type IN ('U', 'V')" in sql and "d.colid = 1 AND d.colid2 = 0" in sql for sql in col_queries)
        idx_queries = [sql for sql, _ in driver.queries if "FROM sysindexes AS i" in sql]
        assert idx_queries
        assert all("o.type IN ('U', 'V')" in sql for sql in idx_queries)
        index_col_queries = [sql for sql, _ in driver.queries if "index_col(" in sql]
        assert index_col_queries
        assert all("USER_ID(" in sql for sql in index_col_queries)
    finally:
        engine.dispose()


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_sybase_isolation_level_switching(asynchronous: bool) -> None:
    """Verify AUTOCOMMIT and SAP ASE 0..3 isolation levels on sync and async dialects."""
    expected_levels = ("AUTOCOMMIT", "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE")
    if asynchronous:
        async_driver = _AsyncDelegateDriver(_ProtocolFakeSybaseDriver())
        async_engine = create_async_engine(
            "sybase+vertebra_async://sa:test-token-placeholder@127.0.0.1:5000/master",
            async_creator=lambda: AsyncDBAPIConnection(
                "sybase+vertebra_async://sa:test-token-placeholder@127.0.0.1:5000/master", driver=async_driver
            ),
        )
        try:
            assert async_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
            async with async_engine.connect() as aconn:
                assert await aconn.run_sync(lambda sc: sc.get_isolation_level()) == "READ COMMITTED"
                s_conn = await aconn.execution_options(isolation_level="SERIALIZABLE")
                assert await s_conn.run_sync(lambda sc: sc.get_isolation_level()) == "SERIALIZABLE"
                assert async_driver.current_isolation == 3
                ur_conn = await s_conn.execution_options(isolation_level="READ UNCOMMITTED")
                assert await ur_conn.run_sync(lambda sc: sc.get_isolation_level()) == "READ UNCOMMITTED"
                assert async_driver.current_isolation == 0
                ac_conn = await ur_conn.execution_options(isolation_level="AUTOCOMMIT")
                assert await ac_conn.run_sync(lambda sc: sc.get_isolation_level()) == "AUTOCOMMIT"
                rr_conn = await ac_conn.execution_options(isolation_level="REPEATABLE READ")
                assert await rr_conn.run_sync(lambda sc: sc.get_isolation_level()) == "REPEATABLE READ"
                assert async_driver.current_isolation == 2
                with pytest.raises(sa_exc.ArgumentError, match="Invalid SAP ASE / Sybase isolation level"):
                    await rr_conn.run_sync(
                        lambda sc: async_engine.dialect.set_isolation_level(
                            cast("Any", sc.connection.dbapi_connection), cast("Any", "SNAPSHOT")
                        )
                    )
        finally:
            await async_engine.dispose()
        return

    sync_driver = _ProtocolFakeSybaseDriver()
    sync_engine = create_engine(
        "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master", driver=sync_driver
        ),
    )
    try:
        assert sync_engine.dialect.get_isolation_level_values(cast("Any", None)) == expected_levels
        with sync_engine.connect() as conn:
            assert conn.get_isolation_level() == "READ COMMITTED"
            sync_s_conn = conn.execution_options(isolation_level="SERIALIZABLE")
            assert sync_s_conn.get_isolation_level() == "SERIALIZABLE"
            assert sync_driver.current_isolation == 3
            sync_ur_conn = sync_s_conn.execution_options(isolation_level="READ UNCOMMITTED")
            assert sync_ur_conn.get_isolation_level() == "READ UNCOMMITTED"
            assert sync_driver.current_isolation == 0
            sync_ac_conn = sync_ur_conn.execution_options(isolation_level="AUTOCOMMIT")
            assert sync_ac_conn.get_isolation_level() == "AUTOCOMMIT"
            sync_rr_conn = sync_ac_conn.execution_options(isolation_level="REPEATABLE READ")
            assert sync_rr_conn.get_isolation_level() == "REPEATABLE READ"
            assert sync_driver.current_isolation == 2
            assert sync_rr_conn.connection.dbapi_connection is not None
            with pytest.raises(sa_exc.ArgumentError, match="Invalid SAP ASE / Sybase isolation level"):
                sync_engine.dialect.set_isolation_level(
                    sync_rr_conn.connection.dbapi_connection, cast("Any", "SNAPSHOT")
                )
    finally:
        sync_engine.dispose()


@pytest.mark.parametrize(
    ("exc_factory", "closed_conn", "expected"),
    [
        (lambda: _ProtocolError("tds link dropped", sqlstate="08S01"), False, True),
        (lambda: _ProtocolError("unable to connect", sqlstate="08001"), False, True),
        (lambda: _ProtocolError("connection already closed", sqlstate="JZ0C0"), False, True),
        (lambda: _ProtocolError("caught ioexception", sqlstate="JZ006"), False, True),
        (lambda: _ProtocolError("network error", vendor_code=1608), False, True),
        (lambda: _ProtocolError("tds pipe closed", vendor_code=2754), False, True),
        (lambda: _ProtocolError("connection reset by peer", vendor_code=10054), False, True),
        (
            lambda: sa_exc.OperationalError("SELECT 1", {}, cast("Any", _ProtocolError("dropped", sqlstate="JZ0C0"))),
            False,
            True,
        ),
        (lambda: _ProtocolError("query cancelled", sqlstate="57014"), False, False),
        (lambda: _ProtocolError("deadlock victim", vendor_code=1205, sqlstate="40001"), False, False),
        (
            lambda: sa_exc.OperationalError(
                "UPDATE t SET x=1",
                {},
                cast("Any", _ProtocolError("deadlock victim", vendor_code=1205, sqlstate="08001")),
            ),
            False,
            False,
        ),
        (lambda: _ProtocolError("login failed", vendor_code=4002, sqlstate="28000"), False, False),
        (lambda: _ProtocolError("duplicate key", vendor_code=2601, sqlstate="23505"), False, False),
        (lambda: _ProtocolError("connection dropped"), True, True),
        (_BrokenStrProtocolError, False, False),
    ],
)
@pytest.mark.parametrize(
    "dialect_cls",
    [
        pytest.param(SyncSybaseDialect, id="sybase-sync"),
        pytest.param(AsyncSybaseDialect, id="sybase-async"),
    ],
)
def test_sybase_is_disconnect_codes_and_sqlstates(
    dialect_cls: type[Any],
    exc_factory: Any,
    closed_conn: bool,
    expected: bool,
) -> None:
    """Verify Sybase / TDS disconnect rules handle 08*, JZ0C0, JZ006, and codes 1608/2754/10054."""
    dialect = dialect_cls(dbapi=cast("Any", StubQmarkDBAPI))
    assert dialect.is_disconnect(exc_factory(), connection=SimpleNamespace(closed=closed_conn)) is expected


def test_sybase_batched_index_reflection_avoids_n_plus_one() -> None:
    """Verify Sybase get_indexes, get_unique_constraints, and get_pk_constraint each execute one batched query."""
    driver = _ProtocolFakeSybaseDriver()
    engine = create_engine(
        "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master",
        creator=lambda: SyncDBAPIConnection(
            "sybase+vertebra://sa:test-token-placeholder@127.0.0.1:5000/master", driver=driver
        ),
    )
    try:
        inspector = inspect(engine)
        driver.queries.clear()
        indexes = inspector.get_indexes("orders", schema="sales")
        assert len(indexes) == 2
        assert indexes[1]["column_names"] == ["customer_id", "created_at"]
        assert len(driver.queries) == 1

        driver.queries.clear()
        assert inspector.get_unique_constraints("orders", schema="sales") == [
            {"name": "uq_orders_tag", "column_names": ["tag"]}
        ]
        assert len(driver.queries) == 1

        driver.queries.clear()
        assert inspector.get_pk_constraint("orders", schema="sales") == {
            "name": "pk_orders",
            "constrained_columns": ["id"],
        }
        assert len(driver.queries) == 1
    finally:
        engine.dispose()


def test_named_bind_sql_compiler_normalizes_invalid_name_preserving_escaped_from() -> None:
    """_NamedBindSQLCompiler normalizes invalid bind names while keeping an explicit escaped_from key."""
    compiled = NamedBindSQLCompiler(DefaultDialect(paramstyle="named"), None)
    rendered = compiled.bindparam_string("1bad-name", escaped_from="orig_col")
    assert rendered == "@_1bad_name"
    assert dict(compiled.escaped_bind_names) == {"orig_col": "_1bad_name"}
