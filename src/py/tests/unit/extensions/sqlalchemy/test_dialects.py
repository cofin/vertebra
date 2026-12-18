"""Unit tests for SQLAlchemy 2.1 +vtb dialects, native cursors, and PEP 249 DBAPI integration."""

import asyncio
import contextlib
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import msgspec
import pytest
from advanced_alchemy.base import UUIDAuditBase
from advanced_alchemy.repository import SQLAlchemyAsyncRepository
from advanced_alchemy.service import SQLAlchemyAsyncRepositoryService
from advanced_alchemy.types.file_object import FileObject, StoredObject
from sqlalchemy import (
    JSON,
    CheckConstraint,
    Column,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    PrimaryKeyConstraint,
    Sequence,
    String,
    Table,
    create_engine,
    delete,
    insert,
    inspect,
    literal,
    select,
    text,
    update,
)
from sqlalchemy import exc as sa_exc
from sqlalchemy.dialects import registry
from sqlalchemy.dialects.mssql.base import MSExecutionContext as _BaseMSExecutionContext
from sqlalchemy.dialects.oracle.base import OracleExecutionContext as _BaseOracleExecutionContext
from sqlalchemy.dialects.postgresql.base import PGExecutionContext as _BasePGExecutionContext
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.pool import StaticPool
from sqlalchemy.schema import CreateTable
from sqlalchemy.sql import quoted_name
from sqlalchemy.util.concurrency import greenlet_spawn

import vertebra._oracle as _oracle_native
from tests.unit.db.adapters.oracle._doubles import _StubAsyncOracleClient, _StubSyncOracleClient
from tests.unit.db.adapters.postgres._doubles.ports import (
    FakePostgresCluster,
    FakeSyncPostgresPool,
)
from tests.unit.extensions.sqlspec._doubles import NativeBindConnection
from vertebra._sqlite import SyncSQLiteCursor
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
from vertebra.db.adapters.postgres import (
    PostgreSQLConfig,
    SyncPostgreSQLDriver,
)
from vertebra.db.adapters.sqlite import (
    AsyncSQLiteDriver,
    SQLiteConfig,
    SyncSQLiteDriver,
)
from vertebra.db.cloud import DatabaseTokenProvider, aws_rds_root_ca_pem
from vertebra.db.dbapi import (
    NUMBER,
    AsyncDBAPIConnection,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    SyncDBAPIConnection,
)
from vertebra.extensions.alchemy import (
    ObjectStoreBackend,
    create_alchemy_plugin,
    create_async_alchemy_config,
    create_sync_alchemy_config,
)
from vertebra.extensions.broker.transport import BrokerConfig, SyncBrokerTransport
from vertebra.extensions.sqlalchemy import (
    StructuredJSON,
    SyncMySQLDialect,
    SyncOracleDialect,
    SyncPostgreSQLDialect,
    SyncSQLiteDialect,
    Vector,
)
from vertebra.extensions.sqlalchemy.async_adapter import (
    AsyncSQLAlchemyDBAPI,
    SQLAlchemyAsyncConnection,
)
from vertebra.extensions.sqlalchemy.dialects import (
    ALL_DIALECT_SCHEMES,
    AsyncDuckDBDialect,
    AsyncMSSQLDialect,
    AsyncMySQLDialect,
    AsyncOracleDialect,
    AsyncPostgreSQLDialect,
    AsyncSpangresDialect,
    AsyncSQLiteDialect,
    NullPool,
    SyncBigQueryDialect,
    SyncDuckDBDialect,
    SyncMSSQLDialect,
    SyncSpangresDialect,
)
from vertebra.extensions.sqlalchemy.dialects.bigquery import _clean_bq_scope_part
from vertebra.extensions.sqlalchemy.dialects.duckdb import (
    DuckDBDDLCompiler,
    DuckDBExecutionContext,
    DuckDBIdentifierPreparer,
    DuckDBInspector,
)
from vertebra.extensions.sqlalchemy.dialects.mssql import MSSQLExecutionContext
from vertebra.extensions.sqlalchemy.dialects.oracle import OracleExecutionContext
from vertebra.extensions.sqlalchemy.pool import AsyncBrokerPool, SyncBrokerPool
from vertebra.storage import SyncObjectStore

_DUCKDB_SKIP_REASON = "vertebra._duckdb native extension is not built"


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


@pytest.mark.parametrize("autocommit", [False, True])
def test_sync_dbapi_native_dml_transaction_ownership(autocommit: bool) -> None:
    """DBAPI cursors pin MySQL connections and respect commit, rollback, and autocommit."""
    port = NativeBindConnection()
    port.raw.execute("CREATE TABLE transaction_items (id INTEGER)")
    driver = SyncMySQLDriver(MySQLConfig(dsn="mysql://localhost/db"), client=cast("Any", port))
    conn = SyncDBAPIConnection("mysql+vtb://localhost/db", driver=driver, share_pool=False)
    conn.autocommit = autocommit
    try:
        cursor = conn.cursor()
        cursor.execute("INSERT INTO transaction_items VALUES (?)", (1,))
        conn.commit()
        cursor.executemany("INSERT INTO transaction_items VALUES (?)", [(2,), (3,)])
        conn.rollback()
        assert port.raw.execute("SELECT id FROM transaction_items ORDER BY id").fetchall() == (
            [(1,), (2,), (3,)] if autocommit else [(1,)]
        )
        cursor.execute("INSERT INTO transaction_items VALUES (?) RETURNING id", (4,))
        assert cursor.fetchall() == [(4,)]
        conn.rollback()
        assert port.raw.execute("SELECT COUNT(*) FROM transaction_items WHERE id = 4").fetchone() == (
            (1,) if autocommit else (0,)
        )
    finally:
        conn.close()


@pytest.mark.anyio
@pytest.mark.parametrize("autocommit", [False, True])
async def test_async_dbapi_native_dml_transaction_ownership(autocommit: bool) -> None:
    """Async cursors honor implicit transaction boundaries for single and batched DML."""
    driver = AsyncSQLiteDriver()
    await driver.execute("CREATE TABLE transaction_items (id INTEGER)")
    conn = AsyncDBAPIConnection(driver=driver, share_pool=False)
    conn.autocommit = autocommit
    try:
        cursor = conn.cursor()
        await cursor.execute("INSERT INTO transaction_items VALUES (?)", (1,))
        await conn.commit()
        await cursor.executemany("INSERT INTO transaction_items VALUES (?)", [(2,), (3,)])
        await conn.rollback()
        assert await driver.execute_tuples("SELECT id FROM transaction_items ORDER BY id") == (
            [(1,), (2,), (3,)] if autocommit else [(1,)]
        )
        await cursor.execute("INSERT INTO transaction_items VALUES (?) RETURNING id", (4,))
        assert await cursor.fetchall() == [(4,)]
        await conn.rollback()
        assert await driver.select_value("SELECT COUNT(*) FROM transaction_items WHERE id = 4") == (
            1 if autocommit else 0
        )
    finally:
        await conn.close()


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
    """Verify create_engine with sqlite+vtb:///:memory: persists schema and executes transactions."""
    engine = create_engine("sqlite+vtb:///:memory:")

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


@pytest.mark.anyio
async def test_sqlite_vtb_async_engine_ddl_dml_and_rollback() -> None:
    """Verify create_async_engine with sqlite+vtb_async:///:memory: persists across sessions."""
    engine = create_async_engine("sqlite+vtb_async:///:memory:")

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


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True])
async def test_sqlite_vtb_autocommit_and_isolation_level_switching(is_async: bool) -> None:
    """Verify sqlite+vtb and sqlite+vtb_async support AUTOCOMMIT and switching back to SERIALIZABLE."""
    if not is_async:
        engine = create_engine("sqlite+vtb:///:memory:", isolation_level="AUTOCOMMIT")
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

    async_engine = create_async_engine("sqlite+vtb_async:///:memory:", isolation_level="AUTOCOMMIT")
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


@pytest.mark.anyio
async def test_advanced_alchemy_audit_and_stored_object_lifecycle() -> None:
    """Verify real UUIDAuditBase, SQLAlchemyAsyncRepositoryService CRUD, and StoredObject rollback cleanup."""
    object_store = SyncObjectStore("memory://")
    async_store = object_store.to_async()
    config = create_async_alchemy_config(
        "sqlite+vtb_async:///:memory:",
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


def test_postgres_vtb_dialect_dbapi_and_compiler_features() -> None:
    """Verify SyncPostgreSQLDialect, SyncDBAPIModule paramstyles, compiler hooks, and cursor descriptions."""
    pg_dbapi = SyncPostgreSQLDialect.import_dbapi()
    assert SyncPostgreSQLDialect.default_paramstyle == "numeric_dollar"
    assert SyncPostgreSQLDialect.paramstyle == "numeric_dollar"
    assert pg_dbapi.paramstyle == "numeric_dollar"
    assert SyncSQLiteDialect.import_dbapi().paramstyle == "qmark"
    assert SyncMySQLDialect.import_dbapi().paramstyle == "qmark"
    assert SyncOracleDialect.import_dbapi().paramstyle == "named"

    cluster = FakePostgresCluster()
    cluster._conn.execute("CREATE TABLE items (id INTEGER, name TEXT)")
    cluster._conn.execute("INSERT INTO items (id, name) VALUES (1, 'item1'), (2, 'item2')")
    driver = SyncPostgreSQLDriver(
        PostgreSQLConfig(dsn="postgresql://localhost:5432/app"),
        pool=FakeSyncPostgresPool(cluster),
    )

    conn = pg_dbapi.connect("postgresql+vtb://localhost:5432/app", driver=driver)
    cur = conn.cursor()
    cur.execute("SELECT id, name FROM items")
    assert cur.description is not None
    assert [d[0] for d in cur.description] == ["id", "name"]
    assert cur.fetchall() == [(1, "item1"), (2, "item2")]
    conn.commit()
    conn.rollback()
    conn.close()
    assert conn.closed is True

    vec = Vector(768)
    mjson = StructuredJSON()
    pg_dialect = cast("Any", SyncPostgreSQLDialect)()
    assert pg_dialect.type_descriptor(vec) is vec
    assert pg_dialect.type_descriptor(mjson) is mjson


def test_alchemy_sync_config_factory() -> None:
    """Verify create_sync_alchemy_config and storage backend integration."""
    store = SyncObjectStore("memory://")
    backend = ObjectStoreBackend(store=store, key="sync_docs")
    assert backend.store is store

    sync_cfg = create_sync_alchemy_config(
        "sqlite+vtb:///:memory:",
        storage_backend=store,
        storage_key="sync_docs",
    )
    assert sync_cfg.connection_string == "sqlite+vtb:///:memory:"


@pytest.mark.anyio
async def test_pep249_sync_and_async_dbapi_dml_rowcount_routing() -> None:
    """Verify non-row-returning UPDATE and DELETE statements report affected rowcount == 1 across sync and async cursors."""
    raw_sync = SyncDBAPIConnection("sqlite+vtb:///:memory:")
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

    raw_async = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:")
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
        (False, "sqlite+pysqlite:///plain.db", "sqlite+vtb:///managed.db"),
        (True, "sqlite+aiosqlite:///plain.db", "sqlite+vtb_async:///managed.db"),
    ],
    ids=["sync", "async"],
)
def test_alchemy_config_injects_broker_connect_args_only_for_vtb_urls(
    is_async: bool,
    plain_url: str,
    vtb_url: str,
) -> None:
    """Verify standard SQLAlchemy dialects exclude Vertebra-specific connect_args while +vtb dialects inject them."""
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


@pytest.mark.parametrize(
    "module_name",
    [
        "vertebra.extensions.sqlalchemy",
        "vertebra.extensions.sqlalchemy.pool",
        "vertebra.extensions.sqlalchemy.dialects",
        "vertebra.extensions.alchemy",
    ],
)
def test_sqlalchemy_and_alchemy_extensions_import_without_sqlspec(module_name: str) -> None:
    """Verify SQLAlchemy and Advanced Alchemy extensions operate cleanly with sqlspec blocked."""
    script = (
        "import importlib, sys; "
        "sys.modules['sqlspec'] = None; "
        f"importlib.import_module({module_name!r}); "
        "from vertebra.extensions.alchemy import create_sync_alchemy_config; "
        "from vertebra.extensions.sqlalchemy.pool import SyncBrokerPool; "
        "from vertebra.extensions.broker import BrokerConfig, SyncBrokerTransport; "
        "t = SyncBrokerTransport(BrokerConfig(pool_size=1, max_overflow=0)); "
        "cfg = create_sync_alchemy_config('sqlite+vtb:///:memory:', broker=t); "
        "p = SyncBrokerPool(broker=t, url='sqlite+vtb:///%3Amemory%3A'); "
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


@pytest.mark.parametrize("spangres_cls", [SyncSpangresDialect, AsyncSpangresDialect])
def test_sqlalchemy_dialects_spangres_numeric_dollar_compilation(spangres_cls: type[Any]) -> None:
    """Spangres dialects compile positional numeric_dollar ($1..$N) placeholders."""
    meta = MetaData()
    tbl = Table("accounts", meta, Column("id", Integer), Column("email", String))
    sp_dialect = cast("Any", spangres_cls)()
    assert sp_dialect.paramstyle == "numeric_dollar"
    assert sp_dialect.default_paramstyle == "numeric_dollar"
    assert sp_dialect.positional is True
    compiled_sel = select(tbl).where(tbl.c.id == 42, tbl.c.email == "a@b.c").compile(dialect=sp_dialect)
    sql_text = str(compiled_sel)
    assert "$1" in sql_text and "$2" in sql_text
    assert "%(" not in sql_text
    compiled_ins = insert(tbl).values(id=1, email="x@y.z").compile(dialect=sp_dialect)
    ins_text = str(compiled_ins)
    assert "$1" in ins_text and "$2" in ins_text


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


@pytest.mark.anyio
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
            "oracle+vtb_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vtb_async://localhost", driver=async_driver),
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
            "oracle+vtb_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vtb_async://localhost", driver=bad_driver),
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
        "oracle+vtb://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vtb://localhost", driver=sync_driver),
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
        "oracle+vtb://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vtb://localhost", driver=bad_sync_driver),
    )
    try:
        with pytest.raises(sa_exc.DBAPIError), bad_sync_engine.connect():
            pass
    finally:
        bad_sync_engine.dispose()


@pytest.mark.anyio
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
            "oracle+vtb_async://scott:tiger@localhost:1521/freepdb1",
            async_creator=lambda: AsyncDBAPIConnection("oracle+vtb_async://localhost", driver=async_driver),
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
        "oracle+vtb://scott:tiger@localhost:1521/freepdb1",
        creator=lambda: SyncDBAPIConnection("oracle+vtb://localhost", driver=sync_driver),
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
        (False, "sqlite+vtb:///:memory:", False, "StaticPool"),
        (False, "sqlite+vtb:///%3Amemory%3A", False, "StaticPool"),
        (False, "sqlite+vtb:///file:memdb1?mode=memory&cache=shared", False, "StaticPool"),
        (False, "sqlite+vtb://", False, "StaticPool"),
        (False, "sqlite+vtb:///app_data.db", True, "QueuePool"),
        (False, "sqlite+vtb:///app_data.db?shm_broker=true", True, "NullPool"),
        (True, "sqlite+vtb_async:///:memory:", False, "StaticPool"),
        (True, "sqlite+vtb_async:///%3Amemory%3A", False, "StaticPool"),
        (True, "sqlite+vtb_async:///file:memdb1?mode=memory&cache=shared", False, "StaticPool"),
        (True, "sqlite+vtb_async:///app_data.db", True, "AsyncAdaptedQueuePool"),
        (True, "sqlite+vtb_async:///app_data.db?shm_broker=true", True, "NullPool"),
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
        sync_pool_cls = SyncSQLiteDialect.get_pool_class(make_url(f"sqlite+vtb:///{db_path}?broker=true"))
        async_pool_cls = AsyncSQLiteDialect.get_pool_class(make_url(f"sqlite+vtb_async:///{db_path}?broker=true"))
        assert issubclass(sync_pool_cls, SyncBrokerPool)
        assert issubclass(async_pool_cls, AsyncBrokerPool)
    finally:
        fake_broker.close()


@pytest.mark.anyio
async def test_sqlite_do_ping_leaves_no_open_transaction() -> None:
    """Verify SQLite do_ping with pool_pre_ping=True executes SELECT 1 without leaving an open transaction."""
    sync_dialect = cast("Any", SyncSQLiteDialect)()
    sync_conn = SyncDBAPIConnection("sqlite+vtb:///:memory:", autocommit=False, share_pool=False)
    try:
        assert sync_conn.autocommit is False
        assert sync_dialect.do_ping(sync_conn) is True
        assert sync_conn.autocommit is False
        assert sync_conn.driver is not None
        assert getattr(sync_conn.driver, "in_transaction", None) is False
    finally:
        sync_conn.close()

    sync_engine = create_engine("sqlite+vtb:///:memory:", pool_pre_ping=True)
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

    async_engine = create_async_engine("sqlite+vtb_async:///:memory:", pool_pre_ping=True)
    try:
        async with async_engine.connect() as aconn:
            res = await aconn.exec_driver_sql("SELECT 1")
            assert res.scalar() == 1
        async with async_engine.connect() as aconn:
            res = await aconn.exec_driver_sql("SELECT 2")
            assert res.scalar() == 2
    finally:
        await async_engine.dispose()


@pytest.mark.anyio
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
        conn = SyncDBAPIConnection("sqlite+vtb:///:memory:", share_pool=False)
        conn.close()
        with pytest.raises(Exception) as exc_info:
            conn.cursor().execute("SELECT 1")
        assert dialect.is_disconnect(exc_info.value) is True
    else:
        aconn = AsyncDBAPIConnection("sqlite+vtb_async:///:memory:", share_pool=False)
        await aconn.close()
        with pytest.raises(Exception) as aexc_info:
            await aconn.cursor().execute("SELECT 1")
        assert dialect.is_disconnect(aexc_info.value) is True


@pytest.mark.parametrize(
    "url",
    [
        pytest.param("sqlite+vtb:///:memory:", id="sqlite"),
        pytest.param("duckdb+vtb:///:memory:", id="duckdb"),
    ],
)
def test_sqlalchemy_sync_engines_run_on_native_cursor(url: str) -> None:
    """Verify sync sqlite+vtb and duckdb+vtb engines execute on native cursors with rollback support."""
    engine = create_engine(url)
    try:
        raw_conn = engine.raw_connection()
        try:
            raw_cursor = raw_conn.cursor()
            raw_cursor.close()
        finally:
            raw_conn.close()

        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE native_items (id INTEGER, name VARCHAR(64))"))
            conn.execute(text("INSERT INTO native_items (id, name) VALUES (1, 'alpha')"))
            conn.execute(text("INSERT INTO native_items (id, name) VALUES (2, 'beta')"))

        with engine.connect() as conn:
            rows = conn.execute(text("SELECT id, name FROM native_items ORDER BY id")).fetchall()
            assert rows == [(1, "alpha"), (2, "beta")]

            conn.execute(text("INSERT INTO native_items (id, name) VALUES (3, 'rolled_back')"))
            conn.rollback()

            after_rollback = conn.execute(text("SELECT id, name FROM native_items ORDER BY id")).fetchall()
            assert after_rollback == [(1, "alpha"), (2, "beta")]
    finally:
        engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "url",
    [
        pytest.param("sqlite+vtb_async:///:memory:", id="sqlite"),
        pytest.param("duckdb+vtb_async:///:memory:", id="duckdb"),
    ],
)
async def test_sqlalchemy_async_engines_run_on_native_cursor(url: str) -> None:
    """Verify asyncio sqlite+vtb_async and duckdb+vtb_async engines execute on native cursors with rollback support."""
    engine = create_async_engine(url)
    try:
        async with engine.connect() as conn:
            raw_conn = await conn.get_raw_connection()
            driver_conn: Any = raw_conn.driver_connection
            assert driver_conn is not None
            native_cursor = driver_conn.cursor()
            assert type(native_cursor).__name__ in {"AsyncSQLiteCursor", "AsyncDuckDBCursor"}
            await native_cursor.close()

        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE native_async_items (id INTEGER, name VARCHAR(64))"))
            await conn.execute(text("INSERT INTO native_async_items (id, name) VALUES (1, 'alpha')"))
            await conn.execute(text("INSERT INTO native_async_items (id, name) VALUES (2, 'beta')"))

        async with engine.connect() as conn:
            rows = (await conn.execute(text("SELECT id, name FROM native_async_items ORDER BY id"))).fetchall()
            assert rows == [(1, "alpha"), (2, "beta")]

            await conn.execute(text("INSERT INTO native_async_items (id, name) VALUES (3, 'rolled_back')"))
            await conn.rollback()

            after_rollback = (
                await conn.execute(text("SELECT id, name FROM native_async_items ORDER BY id"))
            ).fetchall()
            assert after_rollback == [(1, "alpha"), (2, "beta")]
    finally:
        await engine.dispose()


def test_sqlalchemy_native_cursor_integrity_error_and_lastrowid() -> None:
    """Verify sqlite+vtb surfaces sqlalchemy.exc.IntegrityError and populated inserted_primary_key."""
    metadata = MetaData()
    items = Table(
        "native_pk_items",
        metadata,
        Column("id", Integer, primary_key=True, autoincrement=True),
        Column("name", String(64), nullable=False),
    )

    engine = create_engine("sqlite+vtb:///:memory:")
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


@pytest.mark.anyio
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_oracle_dbapi_native_cursor_type_and_out_bind_var(asynchronous: bool) -> None:
    """Verify Oracle DB-API connections return native cursors and cursor.var(NUMBER) yields OracleOutBindVar."""

    class _OutBindBlockClient(_StubSyncOracleClient):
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
            "oracle+vtb://scott:test-token-placeholder@localhost:1521/freepdb1",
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

    async_stub = _StubAsyncOracleClient()
    async_stub._sync = _OutBindBlockClient()
    async_driver = AsyncOracleDriver(OracleConfig(), client=async_stub)
    async_conn = AsyncDBAPIConnection(
        "oracle+vtb_async://scott:test-token-placeholder@localhost:1521/freepdb1",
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
    """Verify sqlite+vtb raw_connection().cursor() returns SyncSQLiteCursor and execute scalar works."""
    engine = create_engine("sqlite+vtb:///:memory:")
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
    """Verify SQLite +vtb/+vtb_async dialects default max_readers=0, extract URL overrides, and honor connect_args."""
    db_path = tmp_path / "dialect_readers.db"
    sync_dialect = cast("Any", SyncSQLiteDialect)()
    async_dialect = cast("Any", AsyncSQLiteDialect)()

    _, default_kwargs = sync_dialect.create_connect_args(make_url(f"sqlite+vtb:///{db_path}"))
    assert default_kwargs["max_readers"] == 0

    _, url_override_kwargs = async_dialect.create_connect_args(make_url(f"sqlite+vtb_async:///{db_path}?max_readers=3"))
    assert url_override_kwargs["max_readers"] == 3
    assert "max_readers" not in url_override_kwargs["url"]

    engine = create_engine(f"sqlite+vtb:///{db_path}", connect_args={"share_pool": False})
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
        f"sqlite+vtb:///{db_path}",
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


@pytest.mark.anyio
async def test_async_sqlite_sqlalchemy_reads_succeed_while_writer_holds_lock(tmp_path: Path) -> None:
    """Verify sqlite+vtb_async concurrent SELECTs do not block when another WAL connection holds BEGIN IMMEDIATE."""
    db_path = tmp_path / "wal_read_concurrency.db"
    setup = SyncSQLiteDriver(SQLiteConfig(path=str(db_path), wal_mode=True, max_readers=0))
    try:
        setup.execute("CREATE TABLE world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)")
        for idx in range(1, 21):
            setup.execute("INSERT INTO world (id, randomnumber) VALUES (?, ?)", (idx, idx * 7))
        setup.begin()
        setup.execute("UPDATE world SET randomnumber = 999 WHERE id = 1")

        engine = create_async_engine(
            f"sqlite+vtb_async:///{db_path}",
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


@pytest.mark.anyio
async def test_async_sqlite_sqlalchemy_concurrent_read_modify_write_sessions(tmp_path: Path) -> None:
    """Verify concurrent sqlite+vtb_async read-then-write sessions commit cleanly without SQLITE_BUSY upgrades."""
    db_path = tmp_path / "wal_rmw.db"
    setup = SyncSQLiteDriver(SQLiteConfig(path=str(db_path), wal_mode=True, max_readers=0))
    try:
        setup.execute("CREATE TABLE world (id INTEGER PRIMARY KEY, randomnumber INTEGER NOT NULL)")
        for idx in range(1, 21):
            setup.execute("INSERT INTO world (id, randomnumber) VALUES (?, ?)", (idx, idx))
    finally:
        setup.close()

    engine = create_async_engine(
        f"sqlite+vtb_async:///{db_path}",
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


@pytest.mark.anyio
async def test_sqlite_sqlalchemy_begin_nested_savepoint_and_outer_rollback(tmp_path: Path) -> None:
    """Verify SQLAlchemy begin_nested SAVEPOINT opens an outer transaction and rolls back on outer abort."""
    sync_db = tmp_path / "nested_sync.db"
    sync_engine = create_engine(f"sqlite+vtb:///{sync_db}", connect_args={"share_pool": False})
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
    async_engine = create_async_engine(f"sqlite+vtb_async:///{async_db}", connect_args={"share_pool": False})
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


class _MockLeaseGrant:
    __slots__ = ("_broker", "generation", "slot_index")

    def __init__(self, broker: "_MockBroker | None" = None, slot_index: int = 0, generation: int = 1) -> None:
        self._broker = broker
        self.slot_index = slot_index
        self.generation = generation

    def release(self) -> None:
        if self._broker is not None:
            self._broker.release(self.slot_index, self.generation)


class _MockStatementEntry:
    __slots__ = ("compiled_sql", "param_count", "param_plan")

    def __init__(self, param_count: int, compiled_sql: bytes, param_plan: bytes) -> None:
        self.param_count = param_count
        self.compiled_sql = compiled_sql
        self.param_plan = param_plan


class _MockStatementCache:
    def __init__(self) -> None:
        self.entries: dict[tuple[int, bytes], _MockStatementEntry] = {}
        self.hits: int = 0
        self.misses: int = 0

    def lookup(self, dialect_tag: int, raw_sql: object) -> _MockStatementEntry | None:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        key = (dialect_tag, raw_sql)
        if key in self.entries:
            self.hits += 1
            return self.entries[key]
        self.misses += 1
        return None

    def insert(
        self,
        dialect_tag: int,
        raw_sql: object,
        param_count: int,
        compiled_sql: bytes,
        param_plan: bytes,
    ) -> bool:
        if not isinstance(raw_sql, bytes):
            msg = "raw_sql must be bytes"
            raise TypeError(msg)
        self.entries[(dialect_tag, raw_sql)] = _MockStatementEntry(param_count, compiled_sql, param_plan)
        return True


class _MockBroker:
    def __init__(self) -> None:
        self.acquired: int = 0
        self.released: int = 0
        self._statement_cache = _MockStatementCache()

    def acquire(
        self,
        *,
        bind_key: str | None = "default",
        worker_id: int | None = None,
    ) -> _MockLeaseGrant:
        _ = (bind_key, worker_id)
        self.acquired += 1
        return _MockLeaseGrant(self, slot_index=0, generation=self.acquired)

    def release(self, slot_index: int, generation: int) -> bool:
        _ = (slot_index, generation)
        self.released += 1
        return True

    def quarantine(self, lease: Any, /) -> None:
        _ = lease

    def statement_cache(self) -> _MockStatementCache:
        return self._statement_cache


@pytest.mark.parametrize(
    "dialect_name",
    [
        "postgresql.vtb",
        "mysql.vtb",
        "sqlite.vtb",
        "oracle.vtb",
        "mssql.vtb",
        "duckdb.vtb",
        "db2.vtb",
        "sybase.vtb",
        "databricks.vtb",
    ],
)
def test_sqlalchemy_vtb_dialect_nullpool_selection(dialect_name: str) -> None:
    """Verify SQLAlchemy +vtb dialects select NullPool when shm_broker=true is enabled."""
    assert len(ALL_DIALECT_SCHEMES) == 48
    assert registry.load("mssql.vtb") is SyncMSSQLDialect
    assert registry.load("duckdb.vtb") is SyncDuckDBDialect
    dialect_cls = registry.load(dialect_name)
    broker_url = URL.create(dialect_name.replace(".", "+"), host="localhost", query={"shm_broker": "true"})
    assert dialect_cls.get_pool_class(broker_url) is NullPool


@pytest.mark.parametrize(
    "url",
    [
        "sqlite+vtb:///:memory:",
        "duckdb+vtb:///:memory:",
    ],
)
def test_sqlalchemy_dbapi_embedded_engines_take_no_broker_lease(url: str) -> None:
    """Verify embedded DB-API connections run statements on the native cursor and take no broker lease."""
    if url.startswith("duckdb"):
        pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)
    broker = _MockBroker()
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
@pytest.mark.anyio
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
        "mssql+vtb://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vtb://localhost:1433/master",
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
        "mssql+vtb_async://localhost:1433/master",
        async_creator=lambda: AsyncDBAPIConnection(
            "mssql+vtb_async://localhost:1433/master",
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


@pytest.mark.anyio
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
        "mssql+vtb://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vtb://localhost:1433/master",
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
        "mssql+vtb_async://localhost:1433/master",
        async_creator=lambda: AsyncDBAPIConnection(
            "mssql+vtb_async://localhost:1433/master",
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
        "mssql+vtb://localhost:1433/master",
        creator=lambda: SyncDBAPIConnection(
            "mssql+vtb://localhost:1433/master",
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


@pytest.mark.anyio
async def test_duckdb_sqlalchemy21_real_execution() -> None:
    """Verify self-contained sync and async DuckDB dialects run DDL, DML, reflection, and do_ping."""
    pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)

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
    assert sync_dialect.create_connect_args(make_url("duckdb+vtb:///:memory:?shm_broker=true")) == (
        (),
        {"url": "duckdb+vtb:///:memory:"},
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
        "duckdb+vtb:///:memory:",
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
    async_engine = create_async_engine("duckdb+vtb_async:///:memory:")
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
    """Verify duckdb+vtb:///:memory: works in a cold subprocess with duckdb_engine and psycopg2 blocked."""
    pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)
    script = (
        "import sys\n"
        "sys.modules['duckdb_engine'] = None\n"
        "sys.modules['psycopg2'] = None\n"
        "from sqlalchemy import create_engine, inspect, text\n"
        "from vertebra.extensions.sqlalchemy.dialects.duckdb import AsyncDuckDBDialect, SyncDuckDBDialect\n"
        "assert SyncDuckDBDialect.paramstyle == 'qmark'\n"
        "assert AsyncDuckDBDialect.paramstyle == 'qmark'\n"
        "engine = create_engine('duckdb+vtb:///:memory:')\n"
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("sync_dialect_cls", "async_dialect_cls", "sync_url", "async_url", "ca_kwarg", "ca_is_bytes"),
    [
        (
            SyncPostgreSQLDialect,
            AsyncPostgreSQLDialect,
            "postgresql+vtb://iam_user@localhost:5432/app",
            "postgresql+vtb_async://iam_user@localhost:5432/app",
            "ca_pem",
            False,
        ),
        (
            SyncMySQLDialect,
            AsyncMySQLDialect,
            "mysql+vtb://iam_user@localhost:3306/app",
            "mysql+vtb_async://iam_user@localhost:3306/app",
            "ssl_ca",
            False,
        ),
        (
            SyncMSSQLDialect,
            AsyncMSSQLDialect,
            "mssql+vtb://iam_user@localhost:1433/app",
            "mssql+vtb_async://iam_user@localhost:1433/app",
            "ca_pem",
            True,
        ),
    ],
    ids=["postgresql+vtb", "mysql+vtb", "mssql+vtb"],
)
async def test_sqlalchemy_vtb_dialects_forward_token_provider_and_ca_connect_args(
    sync_dialect_cls: type[Any],
    async_dialect_cls: type[Any],
    sync_url: str,
    async_url: str,
    ca_kwarg: str,
    ca_is_bytes: bool,
) -> None:
    """Verify SQLAlchemy +vtb and +vtb_async dialects forward token_provider and CA options into DBAPI configs."""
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


@pytest.mark.parametrize(
    ("dialect_cls", "expected_ctx", "base_ctx"),
    [
        (SyncMSSQLDialect, MSSQLExecutionContext, _BaseMSExecutionContext),
        (AsyncMSSQLDialect, MSSQLExecutionContext, _BaseMSExecutionContext),
        (SyncOracleDialect, OracleExecutionContext, _BaseOracleExecutionContext),
        (AsyncOracleDialect, OracleExecutionContext, _BaseOracleExecutionContext),
    ],
)
def test_execution_context_classes_inherit_upstream_without_shadowing(
    dialect_cls: type[Any],
    expected_ctx: type[Any],
    base_ctx: type[Any],
) -> None:
    """Verify MSSQL and Oracle dialects bind renamed execution contexts subclassing upstream SQLAlchemy bases."""
    assert dialect_cls.execution_ctx_cls is expected_ctx
    assert expected_ctx is not base_ctx
    assert issubclass(expected_ctx, base_ctx)


def test_duckdb_ddl_pk_without_autoincrement_false_and_explicit_sequence() -> None:
    """Verify DuckDB emits INTEGER (not SERIAL) for PK columns and supports explicit Sequence defaults."""
    pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)
    assert SyncDuckDBDialect.ddl_compiler is DuckDBDDLCompiler
    assert AsyncDuckDBDialect.ddl_compiler is DuckDBDDLCompiler
    assert SyncDuckDBDialect._supports_create_index_concurrently is False

    metadata = MetaData()
    items = Table(
        "duck_pk_items",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String(64), nullable=False),
    )
    seq_items = Table(
        "duck_seq_items",
        metadata,
        Column("id", Integer, Sequence("duck_seq_items_id_seq"), primary_key=True),
        Column("name", String(64), nullable=False),
    )

    ddl_sql = str(CreateTable(items).compile(dialect=SyncDuckDBDialect()))
    assert "SERIAL" not in ddl_sql.upper()
    assert "INTEGER NOT NULL" in ddl_sql

    engine = create_engine("duckdb+vtb:///:memory:")
    try:
        with engine.begin() as conn:
            metadata.create_all(conn)
            conn.execute(insert(items).values(id=42, name="explicit-pk"))
            assert conn.execute(select(items)).fetchall() == [(42, "explicit-pk")]

            conn.execute(insert(seq_items).values(name="seq-first"))
            conn.execute(insert(seq_items).values(name="seq-second"))
            assert conn.execute(select(seq_items).order_by(seq_items.c.id)).fetchall() == [
                (1, "seq-first"),
                (2, "seq-second"),
            ]
    finally:
        engine.dispose()


def test_duckdb_sequences_temp_tables_and_quoted_schema_reflection() -> None:
    """Verify DuckDB reflects sequences, temp tables, multi-table existence, and preserves quoted_name schemas."""
    pytest.importorskip("vertebra._duckdb", reason=_DUCKDB_SKIP_REASON)
    dialect = SyncDuckDBDialect()
    assert dialect._split_schema(quoted_name("my.schema", quote=True)) == (None, "my.schema")
    assert dialect._split_schema("other_db.analytics") == ("other_db", "analytics")

    engine = create_engine("duckdb+vtb:///:memory:")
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


def test_bigquery_json_subscript_avoids_statement_cache_poisoning() -> None:
    """Verify BigQuery JSON subscripting uses literal_execute postcompile params instead of caching literal keys."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "events",
        MetaData(),
        Column("payload", JSON),
    )

    stmt_alpha = select(tbl.c.payload["alpha"])
    stmt_beta = select(tbl.c.payload["beta"])
    cached_alpha = stmt_alpha.compile(dialect=dialect)
    cached_beta = stmt_beta.compile(dialect=dialect)

    assert "$.alpha" not in cached_alpha.string
    assert "$.beta" not in cached_beta.string
    assert cached_alpha.string == cached_beta.string

    rendered_alpha = stmt_alpha.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    rendered_beta = stmt_beta.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`events`.`payload`, '$.alpha')" in rendered_alpha.string
    assert "JSON_QUERY(`events`.`payload`, '$.beta')" in rendered_beta.string

    rendered_idx_0 = select(tbl.c.payload[0]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    rendered_idx_1 = select(tbl.c.payload[1]).compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    assert "JSON_QUERY(`events`.`payload`, '$[0]')" in rendered_idx_0.string
    assert "JSON_QUERY(`events`.`payload`, '$[1]')" in rendered_idx_1.string


def test_bigquery_ddl_constraints_binary_literal_and_unqualified_dml() -> None:
    """Verify BigQuery unnamed PKs, omitted CHECK constraints, BYTES % literals, unqualified DML, and range step."""
    dialect = SyncBigQueryDialect()
    tbl = Table(
        "orders",
        MetaData(),
        Column("id", Integer, nullable=False),
        Column("name", String(64)),
        Column("blob", LargeBinary),
        PrimaryKeyConstraint("id", name="pk_orders"),
        CheckConstraint("id > 0", name="ck_orders_positive"),
    )

    ddl_sql = str(CreateTable(tbl).compile(dialect=dialect))
    assert "PRIMARY KEY (`id`) NOT ENFORCED" in ddl_sql
    assert "CONSTRAINT `pk_orders`" not in ddl_sql
    assert "CHECK" not in ddl_sql

    bytes_sql = str(
        select(literal(b"50%", type_=LargeBinary)).compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    )
    assert "b'50%'" in bytes_sql
    assert "b'50%%'" not in bytes_sql

    upd_all = update(tbl).values(name="updated").compile(dialect=dialect)
    assert upd_all.string == "UPDATE `orders` SET `name`=@name WHERE true"

    del_all = delete(tbl).compile(dialect=dialect)
    assert del_all.string == "DELETE FROM `orders` WHERE true"

    col_compiled = tbl.c.id.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
    assert col_compiled.string == "`id`"

    for bad_interval, expected_exc in ((0, ValueError), (-5, ValueError), (True, TypeError), ("2", TypeError)):
        bad_tbl = Table(
            "bad_range",
            MetaData(),
            Column("id", Integer),
            bigquery_range_partitioning={"field": "id", "start": 0, "end": 100, "interval": bad_interval},
        )
        with pytest.raises(expected_exc):
            CreateTable(bad_tbl).compile(dialect=dialect)


def test_bigquery_schemata_region_qualifier_and_scope_validation() -> None:
    """Verify BigQuery get_schema_names emits region-<location> and URL/scope parsers reject invalid paths."""
    dialect = SyncBigQueryDialect()

    class _StubScalars:
        def __init__(self, values: list[str]) -> None:
            self._values = values

        def all(self) -> list[str]:
            return self._values

    class _StubEngine:
        def __init__(self, url_str: str) -> None:
            self.url = make_url(url_str)

    class _StubConnection:
        def __init__(self, url_str: str) -> None:
            self.engine = _StubEngine(url_str)
            self.queries: list[str] = []

        def scalars(self, stmt: Any) -> _StubScalars:
            self.queries.append(str(stmt))
            return _StubScalars(["analytics"])

    default_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse")
    assert dialect.get_schema_names(cast("Any", default_conn)) == ["analytics"]
    assert "`analytics-proj`.`region-us`.INFORMATION_SCHEMA.SCHEMATA" in default_conn.queries[0]

    eu_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse?location=europe-west1")
    assert dialect.get_schema_names(cast("Any", eu_conn)) == ["analytics"]
    assert "`analytics-proj`.`region-europe-west1`.INFORMATION_SCHEMA.SCHEMATA" in eu_conn.queries[0]

    invalid_loc_conn = _StubConnection("bigquery+vtb://analytics-proj/warehouse?location=us;DROP")
    with pytest.raises(ValueError, match="Invalid BigQuery location"):
        dialect.get_schema_names(cast("Any", invalid_loc_conn))

    path_only_conn = _StubConnection("bigquery+vtb:///solo-proj")
    assert dialect._get_url_project_dataset(cast("Any", path_only_conn)) == ("solo-proj", None)

    three_part_conn = _StubConnection("bigquery+vtb:///proj/ds/extra")
    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery URL path"):
        dialect._get_url_project_dataset(cast("Any", three_part_conn))

    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery schema identifier"):
        dialect._resolve_bq_scope(cast("Any", default_conn), "proj..dataset")

    with pytest.raises(sa_exc.ArgumentError, match="Invalid BigQuery metadata identifier"):
        _clean_bq_scope_part("proj; DROP TABLE")
