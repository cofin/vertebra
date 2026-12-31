"""Live Docker integration tests for IBM Db2 and SAP ASE / Sybase SQLAlchemy dialects and SQLSpec adapters."""

import contextlib
import os
import platform
from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    ForeignKey,
    Identity,
    Index,
    Integer,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    String,
    Table,
    UniqueConstraint,
    create_engine,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import URL, Connection
from sqlalchemy.ext.asyncio import create_async_engine
from sqlspec.extensions.events import SyncEventChannel

from vertebra.db.adapters.db2 import DB2Config
from vertebra.db.adapters.sybase import SybaseConfig
from vertebra.extensions.sqlalchemy.dialects import register_sqlalchemy_dialects
from vertebra.extensions.sqlspec.adapters.db2 import (
    DB2AsyncConfig,
    DB2EventQueueStore,
    DB2LitestarStore,
    DB2SyncConfig,
)
from vertebra.extensions.sqlspec.adapters.sybase import (
    SybaseAsyncConfig,
    SybaseEventQueueStore,
    SybaseLitestarStore,
    SybaseSyncConfig,
)
from vertebra.utils.module_loader import ensure_module

_AMD64_MACHINES = frozenset({"x86_64", "amd64"})


def _row_value(row: Any, key: str) -> Any:
    """Read ``key`` from a mapping row accommodating uppercase or lowercase column casing."""
    if isinstance(row, dict):
        if key in row:
            return row[key]
        upper = key.upper()
        if upper in row:
            return row[upper]
        lower = key.lower()
        if lower in row:
            return row[lower]
    raise KeyError(key)


def _is_db2_missing_table(exc: BaseException) -> bool:
    """Return True when ``exc`` corresponds to Db2 SQLSTATE ``42704`` or SQLCODE ``-204``."""
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate == "42704":
        return True
    return "42704" in str(exc) or "-204" in str(exc)


def _build_db2_sa_url(cfg: DB2Config, *, asynchronous: bool) -> URL:
    """Build a SQLAlchemy ``db2+vertebra`` or ``db2+vertebra_async`` URL from ``DB2Config``."""
    drivername = "db2+vertebra_async" if asynchronous else "db2+vertebra"
    return URL.create(
        drivername=drivername,
        username=cfg.user or None,
        password=cfg.password or None,
        host=cfg.host,
        port=cfg.port,
        database=cfg.database,
    )


def _build_sybase_sa_url(cfg: SybaseConfig, *, asynchronous: bool) -> URL:
    """Build a SQLAlchemy ``sybase+vertebra`` or ``sybase+vertebra_async`` URL from ``SybaseConfig``."""
    drivername = "sybase+vertebra_async" if asynchronous else "sybase+vertebra"
    return URL.create(
        drivername=drivername,
        username=cfg.user or None,
        password=cfg.password or None,
        host=cfg.host,
        port=cfg.port,
        database=cfg.database,
    )


def _db2_drop_table_if_exists(conn: Connection, table_name: str) -> None:
    """Drop a Db2 table on a SQLAlchemy sync connection, ignoring undefined-object errors."""
    try:
        conn.execute(text(f"DROP TABLE {table_name}"))
        conn.commit()
    except Exception as exc:
        if not _is_db2_missing_table(exc):
            raise
        conn.rollback()


def _db2_inspect_and_verify(
    conn: Connection,
    dialect: Any,
    parent_name: str,
    child_name: str,
    uq_name: str,
    idx_name: str,
    fk_name: str,
) -> None:
    """Verify Db2 SQLAlchemy reflection and isolation-level switching on an open sync connection."""
    dbapi_conn = conn.connection.dbapi_connection
    assert dbapi_conn is not None
    assert dialect.do_ping(dbapi_conn) is True

    inspector = inspect(conn)
    schemas = [name.lower() for name in inspector.get_schema_names()]
    assert len(schemas) >= 1
    tables = {name.lower() for name in inspector.get_table_names()}
    assert parent_name.lower() in tables
    assert child_name.lower() in tables

    columns = inspector.get_columns(child_name)
    col_names = [col["name"].lower() for col in columns]
    assert col_names == ["id", "parent_id", "tag", "amount"]
    assert columns[0].get("identity") is not None

    pk = inspector.get_pk_constraint(child_name)
    assert [col.lower() for col in pk["constrained_columns"]] == ["id"]

    uniques = inspector.get_unique_constraints(child_name)
    assert any(
        (uq["name"] or "").lower() == uq_name.lower() and [col.lower() for col in uq["column_names"]] == ["tag"]
        for uq in uniques
    )

    indexes = inspector.get_indexes(child_name)
    idx_by_name = {(idx["name"] or "").lower(): idx for idx in indexes}
    assert idx_name.lower() in idx_by_name
    assert [col.lower() for col in idx_by_name[idx_name.lower()]["column_names"] if col] == ["parent_id"]
    assert idx_by_name[idx_name.lower()].get("duplicates_constraint") is None

    backing_unique_indexes = [
        idx for idx in indexes if idx["unique"] and [col.lower() for col in idx["column_names"] if col] == ["tag"]
    ]
    assert len(backing_unique_indexes) == 1
    assert (backing_unique_indexes[0].get("duplicates_constraint") or "").lower() == uq_name.lower()

    fks = inspector.get_foreign_keys(child_name)
    assert any(
        (fk.get("name") or "").lower() == fk_name.lower()
        and [col.lower() for col in fk["constrained_columns"]] == ["parent_id"]
        and fk["referred_table"].lower() == parent_name.lower()
        and [col.lower() for col in fk["referred_columns"]] == ["id"]
        for fk in fks
    )

    original_level = dialect.get_isolation_level(dbapi_conn)
    dialect.set_isolation_level(dbapi_conn, "READ UNCOMMITTED")
    try:
        assert dialect.get_isolation_level(dbapi_conn) == "READ UNCOMMITTED"
    finally:
        dialect.set_isolation_level(dbapi_conn, original_level)


def _sybase_inspect_and_verify(
    conn: Connection,
    dialect: Any,
    table_name: str,
    pk_name: str,
    uq_name: str,
    ck_name: str,
    idx_name: str,
) -> None:
    """Verify Sybase SQLAlchemy reflection and isolation-level switching on an open sync connection."""
    dbapi_conn = conn.connection.dbapi_connection
    assert dbapi_conn is not None
    assert dialect.do_ping(dbapi_conn) is True

    inspector = inspect(conn)
    tables = {name.lower() for name in inspector.get_table_names()}
    assert table_name.lower() in tables

    columns = inspector.get_columns(table_name)
    assert [col["name"].lower() for col in columns] == ["id", "tag", "amount"]
    assert columns[0].get("identity") is not None

    pk = inspector.get_pk_constraint(table_name)
    assert (pk["name"] or "").lower() == pk_name.lower()
    assert [col.lower() for col in pk["constrained_columns"]] == ["id"]

    uniques = inspector.get_unique_constraints(table_name)
    assert any(
        (uq["name"] or "").lower() == uq_name.lower() and [col.lower() for col in uq["column_names"]] == ["tag"]
        for uq in uniques
    )

    indexes = inspector.get_indexes(table_name)
    idx_by_name = {(idx["name"] or "").lower(): idx for idx in indexes}
    assert idx_name.lower() in idx_by_name
    assert idx_by_name[idx_name.lower()].get("duplicates_constraint") is None
    assert uq_name.lower() in idx_by_name
    assert (idx_by_name[uq_name.lower()].get("duplicates_constraint") or "").lower() == uq_name.lower()

    checks = inspector.get_check_constraints(table_name)
    assert any((ck.get("name") or "").lower() == ck_name.lower() and "amount" in ck["sqltext"].lower() for ck in checks)

    original_level = dialect.get_isolation_level(dbapi_conn)
    dialect.set_isolation_level(dbapi_conn, "READ UNCOMMITTED")
    try:
        assert dialect.get_isolation_level(dbapi_conn) == "READ UNCOMMITTED"
    finally:
        dialect.set_isolation_level(dbapi_conn, original_level)


@pytest.fixture
def db2_config(request: pytest.FixtureRequest) -> DB2Config:
    """Resolve a live ``DB2Config`` from ``VERTEBRA_CONFORMANCE_DB2_DSN`` or ``vtb_db2_config``."""
    dsn = os.environ.get("VERTEBRA_CONFORMANCE_DB2_DSN", "").strip()
    if dsn:
        ensure_module(
            "vertebra.db.adapters.db2._native",
            package="vertebra-core[db2]",
            install_package="vertebra-core[db2]",
            extra="db2",
        )
        register_sqlalchemy_dialects()
        return DB2Config.from_url(dsn)
    machine = platform.machine().lower()
    if machine not in _AMD64_MACHINES:
        pytest.skip(
            f"Db2 container image requires linux/amd64 (host is {machine}); "
            "set VERTEBRA_CONFORMANCE_DB2_DSN to test against a remote Db2 instance"
        )
    selected_engines = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    if os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") == "1" or "db2" in selected_engines:
        ensure_module(
            "vertebra.db.adapters.db2._native",
            package="vertebra-core[db2]",
            install_package="vertebra-core[db2]",
            extra="db2",
        )
        register_sqlalchemy_dialects()
        fixture_cfg = request.getfixturevalue("vtb_db2_config")
        assert isinstance(fixture_cfg, DB2Config)
        return fixture_cfg
    pytest.skip("Db2 live extension suite requires VERTEBRA_CONFORMANCE_DB2_DSN or VERTEBRA_CONFORMANCE_DOCKER=1")


@pytest.fixture
def sybase_config(request: pytest.FixtureRequest) -> SybaseConfig:
    """Resolve a live ``SybaseConfig`` from ``VERTEBRA_CONFORMANCE_SYBASE_DSN`` or ``vtb_sybase_config``."""
    dsn = os.environ.get("VERTEBRA_CONFORMANCE_SYBASE_DSN", "").strip()
    selected_engines = {
        token.strip().lower()
        for token in os.environ.get("VERTEBRA_CONFORMANCE_ENGINES", "").split(",")
        if token.strip()
    }
    docker_enabled = os.environ.get("VERTEBRA_CONFORMANCE_DOCKER") == "1" or "sybase" in selected_engines
    if not dsn and not docker_enabled:
        pytest.skip(
            "Sybase live extension suite requires VERTEBRA_CONFORMANCE_SYBASE_DSN or VERTEBRA_CONFORMANCE_DOCKER=1"
        )
    ensure_module("vertebra.db.adapters.sybase._native", package="vertebra-core[sybase]", extra="sybase")
    register_sqlalchemy_dialects()
    if dsn:
        return SybaseConfig.from_url(dsn)
    fixture_cfg = request.getfixturevalue("vtb_sybase_config")
    assert isinstance(fixture_cfg, SybaseConfig)
    return fixture_cfg


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_db2_sqlalchemy_dialect_live(
    db2_config: DB2Config,
    asynchronous: bool,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Db2 sync and async SQLAlchemy DDL, identity/FINAL TABLE, reflection, and isolation levels."""
    suffix = "a" if asynchronous else "s"
    parent_name = unique_table_name(f"db2p_{suffix}", max_len=30)
    child_name = unique_table_name(f"db2c_{suffix}", max_len=30)
    uq_name = unique_table_name(f"uq_{suffix}", max_len=30)
    idx_name = unique_table_name(f"ix_{suffix}", max_len=30)
    fk_name = unique_table_name(f"fk_{suffix}", max_len=30)

    metadata = MetaData()
    parent_tbl = Table(parent_name, metadata, Column("id", Integer, primary_key=True, autoincrement=False))
    child_tbl = Table(
        child_name,
        metadata,
        Column("id", BigInteger, Identity(always=False), primary_key=True),
        Column("parent_id", Integer, ForeignKey(f"{parent_name}.id", name=fk_name), nullable=False),
        Column("tag", String(64), nullable=False),
        Column("amount", Numeric(12, 2), nullable=False),
        UniqueConstraint("tag", name=uq_name),
        Index(idx_name, "parent_id"),
    )
    sa_url = _build_db2_sa_url(db2_config, asynchronous=asynchronous)

    if asynchronous:
        async_engine = create_async_engine(sa_url)
        try:
            async with async_engine.connect() as aconn:
                await aconn.run_sync(lambda sc: _db2_drop_table_if_exists(sc, child_name))
                await aconn.run_sync(lambda sc: _db2_drop_table_if_exists(sc, parent_name))
                await aconn.run_sync(metadata.create_all)
                await aconn.commit()
                try:
                    await aconn.execute(insert(parent_tbl).values(id=1))
                    ins_res = await aconn.execute(
                        insert(child_tbl).values(parent_id=1, tag="alpha", amount=Decimal("12.50"))
                    )
                    assert ins_res.inserted_primary_key is not None
                    first_id = int(ins_res.inserted_primary_key[0])
                    ret_row = (
                        await aconn.execute(
                            insert(child_tbl)
                            .values(parent_id=1, tag="beta", amount=Decimal("25.00"))
                            .returning(child_tbl.c.id)
                        )
                    ).one()
                    second_id = int(ret_row[0])
                    assert second_id > first_id
                    await aconn.commit()

                    rows = (await aconn.execute(select(child_tbl).order_by(child_tbl.c.id))).fetchall()
                    assert [(int(r[0]), int(r[1]), r[2], r[3]) for r in rows] == [
                        (first_id, 1, "alpha", Decimal("12.50")),
                        (second_id, 1, "beta", Decimal("25.00")),
                    ]
                    await aconn.run_sync(
                        lambda sc: _db2_inspect_and_verify(
                            sc,
                            async_engine.dialect.sync_dialect
                            if hasattr(async_engine.dialect, "sync_dialect")
                            else async_engine.dialect,
                            parent_name,
                            child_name,
                            uq_name,
                            idx_name,
                            fk_name,
                        )
                    )
                finally:
                    await aconn.run_sync(lambda sc: _db2_drop_table_if_exists(sc, child_name))
                    await aconn.run_sync(lambda sc: _db2_drop_table_if_exists(sc, parent_name))
        finally:
            await async_engine.dispose()
        return

    sync_engine = create_engine(sa_url)
    try:
        with sync_engine.connect() as conn:
            _db2_drop_table_if_exists(conn, child_name)
            _db2_drop_table_if_exists(conn, parent_name)
            metadata.create_all(conn)
            conn.commit()
            try:
                conn.execute(insert(parent_tbl).values(id=1))
                ins_res = conn.execute(insert(child_tbl).values(parent_id=1, tag="alpha", amount=Decimal("12.50")))
                assert ins_res.inserted_primary_key is not None
                first_id = int(ins_res.inserted_primary_key[0])
                ret_row = conn.execute(
                    insert(child_tbl).values(parent_id=1, tag="beta", amount=Decimal("25.00")).returning(child_tbl.c.id)
                ).one()
                second_id = int(ret_row[0])
                assert second_id > first_id
                conn.commit()

                rows = conn.execute(select(child_tbl).order_by(child_tbl.c.id)).fetchall()
                assert [(int(r[0]), int(r[1]), r[2], r[3]) for r in rows] == [
                    (first_id, 1, "alpha", Decimal("12.50")),
                    (second_id, 1, "beta", Decimal("25.00")),
                ]
                _db2_inspect_and_verify(conn, sync_engine.dialect, parent_name, child_name, uq_name, idx_name, fk_name)
            finally:
                _db2_drop_table_if_exists(conn, child_name)
                _db2_drop_table_if_exists(conn, parent_name)
    finally:
        sync_engine.dispose()


@pytest.mark.driver_engine("db2")
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_db2_sqlspec_driver_arrow_and_data_dictionary_live(
    db2_config: DB2Config,
    asynchronous: bool,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Db2 SQLSpec sync and async queries, savepoints, Arrow export, and data dictionary."""
    suffix = "a" if asynchronous else "s"
    table_name = unique_table_name(f"db2sp_{suffix}", max_len=30, uppercase=True)
    ddl = f"CREATE TABLE {table_name} (ID INT NOT NULL PRIMARY KEY, LABEL VARCHAR(64) NOT NULL)"

    if asynchronous:
        async_cfg = DB2AsyncConfig(db2_config)
        try:
            async with async_cfg.provide_session() as driver:
                with contextlib.suppress(Exception):
                    await driver.execute(f"DROP TABLE {table_name}")
                    await driver.commit()
                await driver.execute(ddl)
                await driver.commit()
                try:
                    scalar_row = await driver.select_one(
                        "SELECT CAST(? AS INT) AS id, CAST(? AS VARCHAR(64)) AS label FROM SYSIBM.SYSDUMMY1",
                        7,
                        "ok",
                    )
                    assert _row_value(scalar_row, "id") == 7
                    assert _row_value(scalar_row, "label") == "ok"

                    async with driver.transaction():
                        await driver.execute(f"INSERT INTO {table_name} (ID, LABEL) VALUES (?, ?)", 1, "kept")
                        await driver.create_savepoint("sp_db2_ext")
                        await driver.execute(f"INSERT INTO {table_name} (ID, LABEL) VALUES (?, ?)", 2, "reverted")
                        await driver.rollback_to_savepoint("sp_db2_ext")
                        await driver.release_savepoint("sp_db2_ext")

                    rows = await driver.select(f"SELECT ID, LABEL FROM {table_name} ORDER BY ID")
                    assert len(rows) == 1
                    assert _row_value(rows[0], "id") == 1
                    assert _row_value(rows[0], "label") == "kept"

                    arrow_result = await driver.select_to_arrow(f"SELECT ID, LABEL FROM {table_name} ORDER BY ID")
                    assert arrow_result.num_rows == 1

                    version_info = await driver.data_dictionary.get_version(driver)
                    assert version_info is not None
                    tables = await driver.data_dictionary.get_tables(driver)
                    assert any(str(t.get("table_name", "")).upper() == table_name for t in tables)
                finally:
                    with contextlib.suppress(Exception):
                        await driver.execute(f"DROP TABLE {table_name}")
                        await driver.commit()
        finally:
            await async_cfg.close_pool()
        return

    sync_cfg = DB2SyncConfig(db2_config)
    try:
        with sync_cfg.provide_session() as driver:
            with contextlib.suppress(Exception):
                driver.execute(f"DROP TABLE {table_name}")
                driver.commit()
            driver.execute(ddl)
            driver.commit()
            try:
                scalar_row = driver.select_one(
                    "SELECT CAST(? AS INT) AS id, CAST(? AS VARCHAR(64)) AS label FROM SYSIBM.SYSDUMMY1",
                    7,
                    "ok",
                )
                assert _row_value(scalar_row, "id") == 7
                assert _row_value(scalar_row, "label") == "ok"

                with driver.transaction():
                    driver.execute(f"INSERT INTO {table_name} (ID, LABEL) VALUES (?, ?)", 1, "kept")
                    driver.create_savepoint("sp_db2_ext")
                    driver.execute(f"INSERT INTO {table_name} (ID, LABEL) VALUES (?, ?)", 2, "reverted")
                    driver.rollback_to_savepoint("sp_db2_ext")
                    driver.release_savepoint("sp_db2_ext")

                rows = driver.select(f"SELECT ID, LABEL FROM {table_name} ORDER BY ID")
                assert len(rows) == 1
                assert _row_value(rows[0], "id") == 1
                assert _row_value(rows[0], "label") == "kept"

                arrow_result = driver.select_to_arrow(f"SELECT ID, LABEL FROM {table_name} ORDER BY ID")
                assert arrow_result.num_rows == 1

                version_info = driver.data_dictionary.get_version(driver)
                assert version_info is not None
                tables = driver.data_dictionary.get_tables(driver)
                assert any(str(t.get("table_name", "")).upper() == table_name for t in tables)
            finally:
                with contextlib.suppress(Exception):
                    driver.execute(f"DROP TABLE {table_name}")
                    driver.commit()
    finally:
        sync_cfg.close()


@pytest.mark.driver_engine("db2")
async def test_db2_sqlspec_events_and_litestar_store_live(
    db2_config: DB2Config,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Db2 ``DB2EventQueueStore`` / ``SyncEventChannel`` and ``DB2LitestarStore`` roundtrips."""
    queue_table = unique_table_name("db2_ev", max_len=30)
    session_table = unique_table_name("db2_ss", max_len=30)
    cfg = DB2SyncConfig(
        db2_config,
        extension_config={
            "events": {"queue_table": queue_table},
            "litestar": {"session_table": session_table},
        },
    )
    event_store = DB2EventQueueStore(cfg)
    litestar_store = DB2LitestarStore(cfg)
    try:
        with cfg.provide_session() as driver:
            for stmt in event_store.drop_statements():
                driver.execute(stmt)
            for stmt in event_store.create_statements():
                driver.execute(stmt)
            driver.commit()
        channel = SyncEventChannel(cfg)
        try:
            event_id = channel.publish("orders", {"order_id": 42}, metadata={"source": "live-test"})
            event = next(iter(channel.iter_events("orders", poll_interval=0.05)))
            assert event.event_id == event_id
            assert event.payload == {"order_id": 42}
            channel.ack(event.event_id)
        finally:
            channel.shutdown()
            with cfg.provide_session() as driver:
                for stmt in event_store.drop_statements():
                    driver.execute(stmt)
                driver.commit()

        await litestar_store.create_table()
        try:
            await litestar_store.set("sid-db2-1", b"session-payload", expires_in=timedelta(minutes=5))
            assert await litestar_store.exists("sid-db2-1") is True
            assert await litestar_store.get("sid-db2-1") == b"session-payload"
            ttl = await litestar_store.expires_in("sid-db2-1")
            assert ttl is not None and ttl > 0
            await litestar_store.delete("sid-db2-1")
            assert await litestar_store.get("sid-db2-1") is None
        finally:
            with cfg.provide_session() as driver:
                for stmt in litestar_store._drop_table_sql():
                    driver.execute(stmt)
                driver.commit()
    finally:
        cfg.close()


@pytest.mark.driver_engine("sybase")
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_sybase_sqlalchemy_dialect_live(
    sybase_config: SybaseConfig,
    asynchronous: bool,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Sybase sync and async SQLAlchemy DDL, ``@@identity``, ``TOP``, reflection, and isolation levels."""
    suffix = "a" if asynchronous else "s"
    table_name = unique_table_name(f"syb_{suffix}", max_len=30)
    pk_name = unique_table_name(f"pk_{suffix}", max_len=30)
    uq_name = unique_table_name(f"uq_{suffix}", max_len=30)
    ck_name = unique_table_name(f"ck_{suffix}", max_len=30)
    idx_name = unique_table_name(f"ix_{suffix}", max_len=30)

    metadata = MetaData()
    tbl = Table(
        table_name,
        metadata,
        Column("id", Integer, Identity()),
        Column("tag", String(64), nullable=False),
        Column("amount", Numeric(12, 2), nullable=False),
        PrimaryKeyConstraint("id", name=pk_name),
        UniqueConstraint("tag", name=uq_name),
        CheckConstraint("amount >= 0", name=ck_name),
        Index(idx_name, "amount"),
    )
    drop_sql = f"IF OBJECT_ID('{table_name}') IS NOT NULL DROP TABLE {table_name}"
    sa_url = _build_sybase_sa_url(sybase_config, asynchronous=asynchronous)

    if asynchronous:
        async_engine = create_async_engine(sa_url, isolation_level="AUTOCOMMIT")
        try:
            async with async_engine.connect() as aconn:
                await aconn.execute(text(drop_sql))
                await aconn.run_sync(metadata.create_all)
                try:
                    ins1 = await aconn.execute(insert(tbl).values(tag="alpha", amount=Decimal("10.25")))
                    ins2 = await aconn.execute(insert(tbl).values(tag="beta", amount=Decimal("20.50")))
                    assert ins1.inserted_primary_key is not None
                    assert ins2.inserted_primary_key is not None
                    assert int(ins2.inserted_primary_key[0]) > int(ins1.inserted_primary_key[0])

                    top_rows = (await aconn.execute(select(tbl).order_by(tbl.c.id).limit(1))).fetchall()
                    assert len(top_rows) == 1
                    assert top_rows[0][1] == "alpha"

                    await aconn.run_sync(
                        lambda sc: _sybase_inspect_and_verify(
                            sc,
                            async_engine.dialect.sync_dialect
                            if hasattr(async_engine.dialect, "sync_dialect")
                            else async_engine.dialect,
                            table_name,
                            pk_name,
                            uq_name,
                            ck_name,
                            idx_name,
                        )
                    )
                finally:
                    with contextlib.suppress(Exception):
                        await aconn.run_sync(metadata.drop_all)
        finally:
            await async_engine.dispose()
        return

    sync_engine = create_engine(sa_url, isolation_level="AUTOCOMMIT")
    try:
        with sync_engine.connect() as conn:
            conn.execute(text(drop_sql))
            metadata.create_all(conn)
            try:
                ins1 = conn.execute(insert(tbl).values(tag="alpha", amount=Decimal("10.25")))
                ins2 = conn.execute(insert(tbl).values(tag="beta", amount=Decimal("20.50")))
                assert ins1.inserted_primary_key is not None
                assert ins2.inserted_primary_key is not None
                assert int(ins2.inserted_primary_key[0]) > int(ins1.inserted_primary_key[0])

                top_rows = conn.execute(select(tbl).order_by(tbl.c.id).limit(1)).fetchall()
                assert len(top_rows) == 1
                assert top_rows[0][1] == "alpha"

                _sybase_inspect_and_verify(conn, sync_engine.dialect, table_name, pk_name, uq_name, ck_name, idx_name)
            finally:
                with contextlib.suppress(Exception):
                    metadata.drop_all(conn)
    finally:
        sync_engine.dispose()


@pytest.mark.driver_engine("sybase")
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_sybase_sqlspec_driver_savepoints_and_data_dictionary_live(
    sybase_config: SybaseConfig,
    asynchronous: bool,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Sybase SQLSpec sync and async queries, ``SAVE TRANSACTION`` savepoints, and data dictionary."""
    suffix = "a" if asynchronous else "s"
    table_name = unique_table_name(f"sybsp_{suffix}", max_len=30)
    drop_sql = f"IF OBJECT_ID('{table_name}') IS NOT NULL DROP TABLE {table_name}"
    ddl = f"CREATE TABLE {table_name} (id INT PRIMARY KEY, label VARCHAR(64) NOT NULL)"

    if asynchronous:
        async_cfg = SybaseAsyncConfig(sybase_config)
        try:
            async with async_cfg.provide_session() as driver:
                await driver.execute(drop_sql)
                await driver.execute(ddl)
                try:
                    scalar_row = await driver.select_one(
                        "SELECT CAST(? AS INT) AS id, CAST(? AS VARCHAR(64)) AS label",
                        7,
                        "ok",
                    )
                    assert _row_value(scalar_row, "id") == 7
                    assert _row_value(scalar_row, "label") == "ok"

                    async with driver.transaction():
                        await driver.execute(f"INSERT INTO {table_name} (id, label) VALUES (?, ?)", 1, "kept")
                        await driver.create_savepoint("sp_syb_ext")
                        await driver.execute(f"INSERT INTO {table_name} (id, label) VALUES (?, ?)", 2, "reverted")
                        await driver.rollback_to_savepoint("sp_syb_ext")
                        await driver.release_savepoint("sp_syb_ext")

                    rows = await driver.select(f"SELECT id, label FROM {table_name} ORDER BY id")
                    assert len(rows) == 1
                    assert _row_value(rows[0], "id") == 1
                    assert _row_value(rows[0], "label") == "kept"

                    version_info = await driver.data_dictionary.get_version(driver)
                    assert version_info is not None
                    tables = await driver.data_dictionary.get_tables(driver)
                    assert any(str(t.get("table_name", "")).lower() == table_name for t in tables)
                finally:
                    await driver.execute(drop_sql)
        finally:
            await async_cfg.close_pool()
        return

    sync_cfg = SybaseSyncConfig(sybase_config)
    try:
        with sync_cfg.provide_session() as driver:
            driver.execute(drop_sql)
            driver.execute(ddl)
            try:
                scalar_row = driver.select_one(
                    "SELECT CAST(? AS INT) AS id, CAST(? AS VARCHAR(64)) AS label",
                    7,
                    "ok",
                )
                assert _row_value(scalar_row, "id") == 7
                assert _row_value(scalar_row, "label") == "ok"

                with driver.transaction():
                    driver.execute(f"INSERT INTO {table_name} (id, label) VALUES (?, ?)", 1, "kept")
                    driver.create_savepoint("sp_syb_ext")
                    driver.execute(f"INSERT INTO {table_name} (id, label) VALUES (?, ?)", 2, "reverted")
                    driver.rollback_to_savepoint("sp_syb_ext")
                    driver.release_savepoint("sp_syb_ext")

                rows = driver.select(f"SELECT id, label FROM {table_name} ORDER BY id")
                assert len(rows) == 1
                assert _row_value(rows[0], "id") == 1
                assert _row_value(rows[0], "label") == "kept"

                version_info = driver.data_dictionary.get_version(driver)
                assert version_info is not None
                tables = driver.data_dictionary.get_tables(driver)
                assert any(str(t.get("table_name", "")).lower() == table_name for t in tables)
            finally:
                driver.execute(drop_sql)
    finally:
        sync_cfg.close()


@pytest.mark.driver_engine("sybase")
async def test_sybase_sqlspec_events_and_litestar_store_live(
    sybase_config: SybaseConfig,
    unique_table_name: Callable[..., str],
) -> None:
    """Exercise Sybase ``SybaseEventQueueStore`` schema/publish and ``SybaseLitestarStore`` CRUD roundtrip.

    Note: ``SyncEventChannel.iter_events`` is omitted here because upstream
    ``sqlspec.extensions.events.primitives`` currently emits ``LIMIT 1`` instead
    of ``TOP 1`` for ``dialect='sybase'``.
    """
    queue_bare = unique_table_name("syb_ev", max_len=30)
    session_bare = unique_table_name("syb_ss", max_len=30)
    queue_table = f"dbo.{queue_bare}"
    session_table = f"dbo.{session_bare}"
    cfg = SybaseSyncConfig(
        sybase_config,
        extension_config={
            "events": {"queue_table": queue_table},
            "litestar": {"session_table": session_table},
        },
    )
    event_store = SybaseEventQueueStore(cfg)
    litestar_store = SybaseLitestarStore(cfg)
    try:
        with cfg.provide_session() as driver:
            for stmt in event_store.drop_statements():
                driver.execute(stmt)
            for stmt in event_store.create_statements():
                driver.execute(stmt)
        channel = SyncEventChannel(cfg)
        try:
            event_id = channel.publish("orders", {"order_id": 99}, metadata={"source": "live-test"})
            with cfg.provide_session() as driver:
                stored = driver.select_one(
                    f"SELECT event_id, channel, status FROM [dbo].[{queue_bare}] WHERE event_id = ?",
                    event_id,
                )
                assert _row_value(stored, "event_id") == event_id
                assert _row_value(stored, "channel") == "orders"
                assert _row_value(stored, "status") == "pending"
        finally:
            channel.shutdown()
            with cfg.provide_session() as driver:
                for stmt in event_store.drop_statements():
                    driver.execute(stmt)

        await litestar_store.create_table()
        try:
            await litestar_store.set("sid-syb-1", b"session-payload", expires_in=timedelta(minutes=5))
            assert await litestar_store.exists("sid-syb-1") is True
            assert await litestar_store.get("sid-syb-1") == b"session-payload"
            ttl = await litestar_store.expires_in("sid-syb-1")
            assert ttl is not None and ttl > 0
            await litestar_store.delete("sid-syb-1")
            assert await litestar_store.get("sid-syb-1") is None
        finally:
            with cfg.provide_session() as driver:
                for stmt in litestar_store._drop_table_sql():
                    driver.execute(stmt)
    finally:
        cfg.close()
