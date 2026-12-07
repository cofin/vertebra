"""Unit tests for KeyValueStoreProtocol, ExpirableStoreProtocol, SQLSpecStore, and SQLAlchemyStore."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import anyio
import pytest
from sqlalchemy import MetaData, create_engine
from sqlalchemy.dialects import registry as sa_dialect_registry
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.sqlite import SqliteConfig

from vertebra.extensions.sqlalchemy import SQLAlchemyStore as ExtSQLAlchemyStore
from vertebra.extensions.sqlalchemy.store import SQLAlchemyStore
from vertebra.extensions.sqlspec import SQLSpecStore as ExtSQLSpecStore
from vertebra.extensions.sqlspec.adapters.sqlite import SQLiteAsyncConfig, SQLiteSyncConfig
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.framework._app import Vertebra
from vertebra.framework.stores import (
    BaseKeyValueStore,
    ExpirableStoreProtocol,
    KeyValueStoreProtocol,
    MemoryStore,
    NamespacedStore,
    StoresPlugin,
)
from vertebra.framework.stores import (
    SQLAlchemyStore as FrameworkSQLAlchemyStore,
)
from vertebra.framework.stores import (
    SQLSpecStore as FrameworkSQLSpecStore,
)


class _CustomInMemoryStore:
    """Minimal standalone store satisfying KeyValueStoreProtocol without inheriting BaseKeyValueStore."""

    def __init__(self) -> None:
        self._data: dict[str, tuple[bytes, datetime | None]] = {}
        self.closed = 0

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        entry = self._data.get(key)
        if entry is None:
            return None
        val, exp = entry
        now = datetime.now(UTC)
        if exp is not None and exp <= now:
            self._data.pop(key, None)
            return None
        if renew_for is not None:
            secs = renew_for.total_seconds() if isinstance(renew_for, timedelta) else float(renew_for)
            self._data[key] = (val, now + timedelta(seconds=secs))
        return val

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        exp: datetime | None = None
        if expires_in is not None:
            secs = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
            exp = datetime.now(UTC) + timedelta(seconds=secs)
        self._data[key] = (raw, exp)

    async def delete(self, key: str) -> None:
        self._data.pop(key, None)

    async def delete_all(self) -> None:
        self._data.clear()

    async def exists(self, key: str) -> bool:
        return (await self.get(key)) is not None

    async def expires_in(self, key: str) -> int | None:
        entry = self._data.get(key)
        if entry is None or entry[1] is None:
            return None
        remaining = (entry[1] - datetime.now(UTC)).total_seconds()
        return None if remaining <= 0 else int(remaining)

    async def aclose(self) -> None:
        self.closed += 1


class _CustomExpirableStore(_CustomInMemoryStore):
    """Minimal standalone store satisfying ExpirableStoreProtocol."""

    async def delete_expired(self) -> int:
        now = datetime.now(UTC)
        expired = [k for k, (_v, exp) in self._data.items() if exp is not None and exp <= now]
        for k in expired:
            self._data.pop(k, None)
        return len(expired)


class _StubSQLSpecConfig:
    """Minimal config stub exposing dialect metadata for SQL generation checks."""

    def __init__(self, *, dialect: str | None = None, spanner_dialect: str | None = None) -> None:
        self.is_async = True
        self.dialect = dialect
        if spanner_dialect is not None:
            self.spanner_dialect = spanner_dialect


async def _exercise_expirable_store(store: ExpirableStoreProtocol) -> None:
    """Run full CRUD, TTL, renewal, exists, expires_in, and delete_expired assertions against any store."""
    assert await store.get("missing") is None
    assert await store.exists("missing") is False
    assert await store.expires_in("missing") is None

    await store.set("text-key", "hello-utf8")
    assert await store.get("text-key") == b"hello-utf8"
    assert await store.exists("text-key") is True
    assert await store.expires_in("text-key") is None

    await store.set("bytes-key", b"\x00\x01\xfe\xff")
    assert await store.get("bytes-key") == b"\x00\x01\xfe\xff"

    await store.set("bytes-key", b"overwritten")
    assert await store.get("bytes-key") == b"overwritten"

    await store.set("ttl-key", b"ephemeral", expires_in=15)
    assert await store.exists("ttl-key") is True
    remaining = await store.expires_in("ttl-key")
    assert remaining is not None
    assert 0 <= remaining <= 15

    renewed = await store.get("ttl-key", renew_for=timedelta(seconds=90))
    assert renewed == b"ephemeral"
    extended = await store.expires_in("ttl-key")
    assert extended is not None
    assert extended >= 75

    await store.set("short-lived", b"gone-soon", expires_in=timedelta(milliseconds=40))
    await store.set("already-expired", b"stale", expires_in=0)
    await anyio.sleep(0.08)

    assert await store.get("short-lived") is None
    assert await store.exists("short-lived") is False
    assert await store.expires_in("short-lived") is None
    assert await store.get("already-expired") is None
    assert await store.exists("already-expired") is False

    removed = await store.delete_expired()
    assert removed == 2
    assert await store.delete_expired() == 0

    await store.delete("text-key")
    assert await store.get("text-key") is None
    assert await store.exists("bytes-key") is True

    await store.delete_all()
    assert await store.exists("bytes-key") is False
    assert await store.exists("ttl-key") is False


def test_store_protocols_and_lazy_exports() -> None:
    """Verify structural protocol conformance and lazy re-export identity across modules."""
    mem = MemoryStore()
    ns = NamespacedStore(mem, ":tenant-a:")
    custom = _CustomInMemoryStore()
    expirable = _CustomExpirableStore()
    sqlspec_store = SQLSpecStore(SqliteConfig(connection_config={"database": ":memory:"}))
    sa_engine = create_engine("sqlite:///:memory:")
    sa_store = SQLAlchemyStore(sa_engine)
    sa_engine.dispose()

    assert isinstance(mem, KeyValueStoreProtocol)
    assert isinstance(ns, KeyValueStoreProtocol)
    assert isinstance(custom, KeyValueStoreProtocol)
    assert not isinstance(custom, ExpirableStoreProtocol)
    assert isinstance(expirable, ExpirableStoreProtocol)
    assert isinstance(sqlspec_store, KeyValueStoreProtocol)
    assert isinstance(sqlspec_store, ExpirableStoreProtocol)
    assert isinstance(sa_store, KeyValueStoreProtocol)
    assert isinstance(sa_store, ExpirableStoreProtocol)

    assert FrameworkSQLSpecStore is SQLSpecStore
    assert ExtSQLSpecStore is SQLSpecStore
    assert FrameworkSQLAlchemyStore is SQLAlchemyStore
    assert ExtSQLAlchemyStore is SQLAlchemyStore


@pytest.mark.anyio
async def test_namespaced_store_full_protocol_and_scoped_delete_all() -> None:
    """NamespacedStore wraps any KeyValueStoreProtocol and scopes delete_all on BaseKeyValueStore."""
    base = MemoryStore()
    ns_a = base.namespace(":alpha:")
    ns_b = base.namespace("beta")
    assert ns_a.namespace == "alpha"

    await ns_a.set("k1", "v1", expires_in=30)
    await ns_b.set("k1", "v2", expires_in=30)
    assert await ns_a.get("k1") == b"v1"
    assert await ns_b.get("k1") == b"v2"
    assert await ns_a.exists("k1") is True
    ttl = await ns_a.expires_in("k1")
    assert ttl is not None
    assert ttl >= 25

    await ns_a.delete_all()
    assert await ns_a.exists("k1") is False
    assert await ns_b.get("k1") == b"v2"

    custom = _CustomInMemoryStore()
    async with NamespacedStore(custom, "svc") as custom_ns:
        await custom_ns.set("token", b"abc", expires_in=20)
        assert await custom_ns.exists("token") is True
        assert await custom_ns.get("token") == b"abc"
        assert await custom_ns.expires_in("token") is not None
        await custom_ns.delete("token")
        assert await custom_ns.exists("token") is False
        await custom_ns.set("other", b"1")
        await custom_ns.delete_all()
        assert await custom_ns.exists("other") is False
    assert custom.closed == 1


@pytest.mark.anyio
async def test_stores_plugin_registers_protocol_and_custom_stores_in_di() -> None:
    """StoresPlugin accepts any KeyValueStoreProtocol, wires DI, and invokes aclose on shutdown."""
    custom = _CustomExpirableStore()
    secondary = _CustomInMemoryStore()
    app = Vertebra(plugins=[StoresPlugin({"default": custom, "sessions": secondary})])
    assert app.dependency_context is not None
    solve = app.dependency_context.solve_sync

    assert solve(KeyValueStoreProtocol) is custom
    assert solve(ExpirableStoreProtocol) is custom
    assert solve(_CustomExpirableStore) is custom
    assert solve("store") is custom
    assert solve("sessions_store") is secondary
    assert BaseKeyValueStore not in app.dependency_context._registry.providers

    await app.shutdown()
    assert custom.closed == 1
    assert secondary.closed == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    "config_factory",
    [
        pytest.param(
            lambda: SQLiteAsyncConfig(connection_config={"database": ":memory:"}, share_pool=False),
            id="vertebra-sqlite-async",
        ),
        pytest.param(
            lambda: SQLiteSyncConfig(connection_config={"database": ":memory:"}, share_pool=False),
            id="vertebra-sqlite-sync",
        ),
        pytest.param(lambda: AiosqliteConfig(connection_config={"database": ":memory:"}), id="sqlspec-aiosqlite"),
        pytest.param(lambda: SqliteConfig(connection_config={"database": ":memory:"}), id="sqlspec-sqlite-sync"),
    ],
)
async def test_sqlspec_store_sqlite_end_to_end(config_factory: Callable[[], Any]) -> None:
    """SQLSpecStore executes full KV lifecycle against async and sync SQLite SQLSpec configs."""
    config = config_factory()
    async with SQLSpecStore(config, table_name="kv_entries") as store:
        assert store.dialect == "sqlite"
        assert store.table_name == "kv_entries"
        ddl_statements = store.ddl()
        assert len(ddl_statements) == 2
        assert "CREATE TABLE IF NOT EXISTS kv_entries" in ddl_statements[0]
        assert "CREATE INDEX IF NOT EXISTS idx_kv_entries_expires_at" in ddl_statements[1]

        await store.create_table()
        await _exercise_expirable_store(store)
        await store.drop_table()
        await store.create_table()
        await store.set("after-recreate", b"ok")
        assert await store.get("after-recreate") == b"ok"


def test_sqlspec_store_dialect_ddl_and_queries() -> None:
    """Verify dialect-specific DDL and upsert/delete SQL generation across all supported engines."""
    pg_store = SQLSpecStore(_StubSQLSpecConfig(dialect="postgres"), table_name="app.kv_store")
    assert pg_store.dialect == "postgres"
    pg_ddl = pg_store.ddl()
    assert "BYTEA NOT NULL" in pg_ddl[0]
    assert "TIMESTAMPTZ" in pg_ddl[0]
    assert "WHERE expires_at IS NOT NULL" in pg_ddl[1]
    pg_set_sql, pg_set_params = pg_store._set_query("k", b"v", None)
    assert "$1, $2, $3" in pg_set_sql
    assert "ON CONFLICT (key) DO UPDATE" in pg_set_sql
    assert pg_set_params == ("k", b"v", None)

    oracle_store = SQLSpecStore(_StubSQLSpecConfig(dialect="oracle"), table_name="kv_store")
    assert oracle_store.dialect == "oracle"
    oracle_ddl = oracle_store.ddl()
    assert "EXECUTE IMMEDIATE" in oracle_ddl[0]
    assert "VARCHAR2(255)" in oracle_ddl[0]
    assert "BLOB NOT NULL" in oracle_ddl[0]
    oracle_set_sql, oracle_set_params = oracle_store._set_query("k", b"v", None)
    assert "MERGE INTO kv_store target" in oracle_set_sql
    assert ":key" in oracle_set_sql
    assert oracle_set_params == ({"key": "k", "value": b"v", "expires_at": None},)

    spanner_store = SQLSpecStore(_StubSQLSpecConfig(spanner_dialect="googlesql"), table_name="kv_store")
    assert spanner_store.dialect == "spanner"
    spanner_ddl = spanner_store.ddl()
    assert "STRING(255)" in spanner_ddl[0]
    assert "BYTES(MAX)" in spanner_ddl[0]
    assert "ROW DELETION POLICY" in spanner_ddl[0]
    assert "CREATE NULL_FILTERED INDEX" in spanner_ddl[1]
    spanner_set_sql, _ = spanner_store._set_query("k", b"v", None)
    assert "MERGE INTO kv_store AS target" in spanner_set_sql
    assert "@key" in spanner_set_sql
    assert spanner_store._delete_all_query()[0] == "DELETE FROM kv_store WHERE TRUE"

    spangres_store = SQLSpecStore(_StubSQLSpecConfig(spanner_dialect="spangres"), table_name="kv_store")
    assert spangres_store.dialect == "spangres"
    spangres_ddl = spangres_store.ddl()
    assert "TTL INTERVAL '0 days' ON expires_at" in spangres_ddl[0]
    spangres_set_sql, _ = spangres_store._set_query("k", b"v", None)
    assert "ON CONFLICT (key) DO UPDATE" in spangres_set_sql
    assert "@key" in spangres_set_sql
    assert spangres_store._delete_all_query()[0] == "DELETE FROM kv_store WHERE TRUE"

    mysql_store = SQLSpecStore(_StubSQLSpecConfig(dialect="mariadb"), table_name="kv_store")
    assert mysql_store.dialect == "mysql"
    mysql_ddl = mysql_store.ddl()
    assert "`key` VARCHAR(255) PRIMARY KEY" in mysql_ddl[0]
    assert "LONGBLOB NOT NULL" in mysql_ddl[0]
    assert "DATETIME(6)" in mysql_ddl[0]
    mysql_set_sql, _ = mysql_store._set_query("k", b"v", None)
    assert "ON DUPLICATE KEY UPDATE" in mysql_set_sql

    std_store = SQLSpecStore(_StubSQLSpecConfig(dialect="duckdb"), table_name="kv_store")
    assert std_store.dialect == "standard"
    assert "CREATE TABLE IF NOT EXISTS kv_store" in std_store.ddl()[0]
    assert "ON CONFLICT" in std_store._set_query("k", b"v", None)[0]


def test_sqlspec_store_rejects_unsafe_table_names() -> None:
    """SQLSpecStore rejects invalid or SQL-injection table names at construction time."""
    cfg = _StubSQLSpecConfig(dialect="sqlite")
    for bad_name in ("", "kv; DROP TABLE users", "bad name", "123starts_with_digit"):
        with pytest.raises(ValueError, match="table_name"):
            SQLSpecStore(cfg, table_name=bad_name)


def test_sqlspec_and_sqlalchemy_stores_import_isolation() -> None:
    """Verify stores never pull optional frameworks into sys.modules and run with litestar blocked."""
    script = """
import sys
from importlib.abc import MetaPathFinder

class _BlockOptional(MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        top = fullname.split(".", 1)[0]
        if top in {"litestar", "advanced_alchemy"}:
            raise ModuleNotFoundError(f"blocked {fullname}")
        return None

sys.meta_path.insert(0, _BlockOptional())

import anyio
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool
from sqlspec.adapters.sqlite import SqliteConfig
from vertebra.extensions.sqlspec.store import SQLSpecStore
from vertebra.extensions.sqlalchemy.store import SQLAlchemyStore

assert "litestar" not in sys.modules
assert "advanced_alchemy" not in sys.modules

async def run():
    s1 = SQLSpecStore(SqliteConfig(connection_config={"database": ":memory:"}))
    await s1.create_table()
    await s1.set("a", "1", expires_in=30)
    assert await s1.get("a") == b"1"
    await s1.aclose()

    eng = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    s2 = SQLAlchemyStore(eng, create_table_if_not_exists=True)
    await s2.set("b", b"2", expires_in=30)
    assert await s2.get("b") == b"2"
    await s2.aclose()
    eng.dispose()

anyio.run(run)
assert "litestar" not in sys.modules
assert "advanced_alchemy" not in sys.modules
"""
    proc = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr

    lazy_script = """
import sys
from importlib.abc import MetaPathFinder

class _BlockDeps(MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        top = fullname.split(".", 1)[0]
        if top in {"litestar", "sqlspec", "sqlalchemy", "advanced_alchemy"}:
            raise ModuleNotFoundError(f"blocked {fullname}")
        return None

sys.meta_path.insert(0, _BlockDeps())

import vertebra.framework.stores as stores
assert "sqlspec" not in sys.modules
assert "sqlalchemy" not in sys.modules
assert "vertebra.extensions.sqlspec.store" not in sys.modules
assert "vertebra.extensions.sqlalchemy.store" not in sys.modules
assert "SQLSpecStore" in dir(stores)
assert "SQLAlchemyStore" in dir(stores)
"""
    lazy_proc = subprocess.run([sys.executable, "-c", lazy_script], check=False, capture_output=True, text=True)
    assert lazy_proc.returncode == 0, lazy_proc.stderr


async def _run_sa_async_engine(url: str, **kwargs: Any) -> None:
    engine = create_async_engine(url, **kwargs)
    try:
        async with SQLAlchemyStore(engine, create_table_if_not_exists=True) as store:
            await _exercise_expirable_store(store)
        await SQLAlchemyStore(engine).set("still-open", b"yes")
        assert await SQLAlchemyStore(engine).get("still-open") == b"yes"
    finally:
        await engine.dispose()


async def _run_sa_async_sessionmaker() -> None:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    try:
        async with SQLAlchemyStore(factory, table_name="sa_async_sessions") as store:
            await store.create_table()
            await _exercise_expirable_store(store)
            await store.drop_table()
    finally:
        await engine.dispose()


async def _run_sa_sync_engine() -> None:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    try:
        async with SQLAlchemyStore(engine, create_table_if_not_exists=True) as store:
            await _exercise_expirable_store(store)
        async with SQLAlchemyStore(engine) as second:
            await second.set("after-aclose", b"alive")
            assert await second.get("after-aclose") == b"alive"
    finally:
        engine.dispose()


async def _run_sa_sync_sessionmaker() -> None:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        async with SQLAlchemyStore(factory, table_name="sa_sync_sessions") as store:
            await store.create_table()
            await _exercise_expirable_store(store)
            await store.drop_table()
    finally:
        engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "runner",
    [
        pytest.param(
            lambda: _run_sa_async_engine("sqlite+vtb_async:///:memory:", connect_args={"share_pool": False}),
            id="async-engine-vtb",
        ),
        pytest.param(
            lambda: _run_sa_async_engine("sqlite+aiosqlite:///:memory:"),
            id="async-engine-aiosqlite",
        ),
        pytest.param(_run_sa_async_sessionmaker, id="async-sessionmaker"),
        pytest.param(_run_sa_sync_engine, id="sync-engine"),
        pytest.param(_run_sa_sync_sessionmaker, id="sync-sessionmaker"),
    ],
)
async def test_sqlalchemy_store_end_to_end(runner: Callable[[], Awaitable[None]]) -> None:
    """SQLAlchemyStore supports sync/async engines and sessionmakers with full TTL semantics."""
    await runner()


def test_sqlalchemy_store_metadata_alembic_and_dialect_upserts() -> None:
    """SQLAlchemyStore exposes Core Table/MetaData for Alembic and compiles dialect upserts."""
    shared_meta = MetaData()
    engine = create_engine("sqlite:///:memory:")
    try:
        store = SQLAlchemyStore(engine, table_name="custom_kv", schema="auth", metadata=shared_meta)
        assert store.metadata is shared_meta
        assert store.table is shared_meta.tables["auth.custom_kv"]
        assert store.table.schema == "auth"
        assert store.table.name == "custom_kv"
        assert list(store.table.columns.keys()) == ["key", "value", "expires_at"]
        assert store.table.c.key.primary_key is True
        assert store.table.c.value.nullable is False
        assert store.table.c.expires_at.nullable is True
        assert store.table.c.expires_at.index is True

        reused = SQLAlchemyStore(engine, table_name="auth.custom_kv", metadata=shared_meta)
        assert reused.table is store.table

        pg_stmt = store._build_upsert_stmt("k", b"v", None, "postgresql")
        assert pg_stmt is not None
        pg_dialect_cls: Any = sa_dialect_registry.load("postgresql")
        pg_sql = str(pg_stmt.compile(dialect=pg_dialect_cls()))
        assert "ON CONFLICT" in pg_sql
        assert "DO UPDATE" in pg_sql

        sqlite_stmt = store._build_upsert_stmt("k", b"v", None, "sqlite")
        assert sqlite_stmt is not None
        sqlite_dialect_cls: Any = sa_dialect_registry.load("sqlite")
        sqlite_sql = str(sqlite_stmt.compile(dialect=sqlite_dialect_cls()))
        assert "ON CONFLICT" in sqlite_sql

        mysql_stmt = store._build_upsert_stmt("k", b"v", None, "mysql")
        assert mysql_stmt is not None
        mysql_dialect_cls: Any = sa_dialect_registry.load("mysql")
        mysql_sql = str(mysql_stmt.compile(dialect=mysql_dialect_cls()))
        assert "ON DUPLICATE KEY UPDATE" in mysql_sql

        assert store._build_upsert_stmt("k", b"v", None, "oracle") is None

        with pytest.raises(TypeError, match="engine_or_sessionmaker"):
            SQLAlchemyStore("not-an-engine")

        with pytest.raises(ValueError, match="table_name"):
            SQLAlchemyStore(engine, table_name="bad; DROP TABLE x")
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_sqlalchemy_store_portable_upsert_fallback() -> None:
    """Portable UPDATE-then-INSERT fallback inserts and updates rows when dialect has no native upsert."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    try:
        store = SQLAlchemyStore(engine, table_name="portable_kv")
        await store.create_table()
        with engine.begin() as conn:
            store._upsert_sync(conn, "k1", b"first", None, "oracle")
            store._upsert_sync(conn, "k1", b"second", None, "oracle")
        assert await store.get("k1") == b"second"
    finally:
        engine.dispose()
