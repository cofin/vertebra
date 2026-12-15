"""Unit tests for KeyValueStoreProtocol, ExpirableStoreProtocol, SQLSpecStore, and SQLAlchemyStore."""

import importlib.metadata
import inspect
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import anyio
import pytest
from sqlalchemy import MetaData, create_engine, select
from sqlalchemy.dialects import registry as sa_dialect_registry
from sqlalchemy.exc import IntegrityError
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
from vertebra.framework.app import Vertebra
from vertebra.framework.stores import (
    BaseKeyValueStore,
    ExpirableStoreProtocol,
    KeyValueStoreProtocol,
    MemoryStore,
    NamespacedStore,
    StoresPlugin,
    TableBackedStoreProtocol,
    register_store_factory,
    resolve_store_factory,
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


class _RecordingSQLSpecDriver:
    """Fake async SQLSpec driver recording executed SQL statements and parameters."""

    def __init__(self, *, select_row: dict[str, Any] | None = None) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.selected: list[tuple[str, tuple[Any, ...]]] = []
        self.commits = 0
        self._select_row = select_row

    async def execute(self, sql: str, *params: Any) -> Any:
        self.executed.append((sql, params))
        return None

    async def select_one_or_none(self, sql: str, *params: Any) -> Any:
        self.selected.append((sql, params))
        return self._select_row

    async def commit(self) -> None:
        self.commits += 1


class _RecordingSQLSpecConfig:
    """Fake async SQLSpec config exposing dialect metadata and yielding a recording driver."""

    def __init__(
        self,
        *,
        dialect: str | None = None,
        spanner_dialect: str | None = None,
        select_row: dict[str, Any] | None = None,
    ) -> None:
        self.is_async = True
        self.dialect = dialect
        if spanner_dialect is not None:
            self.spanner_dialect = spanner_dialect
        self.driver = _RecordingSQLSpecDriver(select_row=select_row)
        self.session_kwargs: list[dict[str, Any]] = []

    @asynccontextmanager
    async def provide_session(
        self,
        *,
        transaction: bool = True,
        read_only: bool = False,
    ) -> AsyncIterator[_RecordingSQLSpecDriver]:
        self.session_kwargs.append({"transaction": transaction, "read_only": read_only})
        yield self.driver


class _RacingSyncExecutor:
    """Session wrapper simulating a concurrent insert between UPDATE and INSERT in fallback upserts."""

    def __init__(self, session: Any, table: Any, key: str, raced_value: bytes) -> None:
        self._session = session
        self._table = table
        self._key = key
        self._raced_value = raced_value
        self._injected = False
        self.nested_calls = 0
        self.integrity_errors = 0

    def begin_nested(self) -> Any:
        self.nested_calls += 1
        return self._session.begin_nested()

    def execute(self, stmt: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            result = self._session.execute(stmt, *args, **kwargs)
        except IntegrityError:
            self.integrity_errors += 1
            raise
        if not self._injected:
            self._injected = True
            self._session.execute(self._table.insert().values(key=self._key, value=self._raced_value, expires_at=None))
        return result


class _RacingAsyncExecutor:
    """AsyncSession wrapper simulating a concurrent insert between UPDATE and INSERT in fallback upserts."""

    def __init__(self, session: Any, table: Any, key: str, raced_value: bytes) -> None:
        self._session = session
        self._table = table
        self._key = key
        self._raced_value = raced_value
        self._injected = False
        self.nested_calls = 0
        self.integrity_errors = 0

    def begin_nested(self) -> Any:
        self.nested_calls += 1
        return self._session.begin_nested()

    async def execute(self, stmt: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            result = await self._session.execute(stmt, *args, **kwargs)
        except IntegrityError:
            self.integrity_errors += 1
            raise
        if not self._injected:
            self._injected = True
            await self._session.execute(
                self._table.insert().values(key=self._key, value=self._raced_value, expires_at=None)
            )
        return result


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
    await store.set("also-short-lived", b"stale", expires_in=timedelta(milliseconds=25))
    await anyio.sleep(0.08)

    assert await store.get("short-lived") is None
    assert await store.exists("short-lived") is False
    assert await store.expires_in("short-lived") is None
    assert await store.get("also-short-lived") is None
    assert await store.exists("also-short-lived") is False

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
    assert isinstance(sqlspec_store, TableBackedStoreProtocol)
    assert isinstance(sa_store, KeyValueStoreProtocol)
    assert isinstance(sa_store, ExpirableStoreProtocol)
    assert isinstance(sa_store, TableBackedStoreProtocol)
    assert not isinstance(expirable, TableBackedStoreProtocol)

    assert ExtSQLSpecStore is SQLSpecStore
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
    try:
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
    finally:
        close_result = config.close_pool()
        if inspect.isawaitable(close_result):
            await close_result


@pytest.mark.anyio
@pytest.mark.parametrize(
    (
        "config_kwargs",
        "table_name",
        "expected_dialect",
        "ddl_fragments",
        "drop_fragments",
        "set_fragments",
        "expected_set_params",
        "get_fragment",
        "expected_delete_all",
    ),
    [
        pytest.param(
            {"dialect": "postgres"},
            "app.kv_store",
            "postgres",
            ("BYTEA NOT NULL", "TIMESTAMPTZ", "WHERE expires_at IS NOT NULL"),
            ("DROP INDEX IF EXISTS app.idx_app_kv_store_expires_at", "DROP TABLE IF EXISTS app.kv_store"),
            ("$1, $2, $3", "ON CONFLICT (key) DO UPDATE"),
            ("k", b"v", None),
            "WHERE key = $1",
            "DELETE FROM app.kv_store",
            id="postgres",
        ),
        pytest.param(
            {"dialect": "oracle"},
            "kv_store",
            "oracle",
            ("EXECUTE IMMEDIATE", "VARCHAR2(255)", "BLOB NOT NULL"),
            ("DROP INDEX idx_kv_store_expires_at", "DROP TABLE kv_store"),
            ("MERGE INTO kv_store target", ":key"),
            ({"key": "k", "value": b"v", "expires_at": None},),
            "WHERE key = :key",
            "DELETE FROM kv_store",
            id="oracle",
        ),
        pytest.param(
            {"spanner_dialect": "googlesql"},
            "kv_store",
            "spanner",
            ("STRING(255)", "BYTES(MAX)", "ROW DELETION POLICY", "CREATE NULL_FILTERED INDEX"),
            ("DROP INDEX IF EXISTS idx_kv_store_expires_at", "DROP TABLE IF EXISTS kv_store"),
            ("MERGE INTO kv_store AS target", "@key"),
            ({"key": "k", "value": b"v", "expires_at": None},),
            "WHERE key = @key",
            "DELETE FROM kv_store WHERE TRUE",
            id="spanner",
        ),
        pytest.param(
            {"spanner_dialect": "spangres"},
            "kv_store",
            "spangres",
            ("TTL INTERVAL '0 days' ON expires_at", "WHERE expires_at IS NOT NULL"),
            ("DROP INDEX IF EXISTS idx_kv_store_expires_at", "DROP TABLE IF EXISTS kv_store"),
            ("ON CONFLICT (key) DO UPDATE", "@key"),
            ({"key": "k", "value": b"v", "expires_at": None},),
            "WHERE key = @key",
            "DELETE FROM kv_store WHERE TRUE",
            id="spangres",
        ),
        pytest.param(
            {"dialect": "mariadb"},
            "kv_store",
            "mysql",
            ("`key` VARCHAR(255) PRIMARY KEY", "LONGBLOB NOT NULL", "DATETIME(6)"),
            ("DROP TABLE IF EXISTS kv_store",),
            ("ON DUPLICATE KEY UPDATE", "`key`"),
            ("k", b"v", None),
            "WHERE `key` = ?",
            "DELETE FROM kv_store",
            id="mysql",
        ),
        pytest.param(
            {"dialect": "duckdb"},
            "kv_store",
            "standard",
            ("CREATE TABLE IF NOT EXISTS kv_store", "CREATE INDEX IF NOT EXISTS idx_kv_store_expires_at"),
            ("DROP INDEX IF EXISTS idx_kv_store_expires_at", "DROP TABLE IF EXISTS kv_store"),
            ("ON CONFLICT", '"key"'),
            ("k", b"v", None),
            'WHERE "key" = ?',
            "DELETE FROM kv_store",
            id="standard",
        ),
    ],
)
async def test_sqlspec_store_dialect_ddl_and_queries(
    config_kwargs: dict[str, Any],
    table_name: str,
    expected_dialect: str,
    ddl_fragments: tuple[str, ...],
    drop_fragments: tuple[str, ...],
    set_fragments: tuple[str, ...],
    expected_set_params: tuple[Any, ...],
    get_fragment: str,
    expected_delete_all: str,
) -> None:
    """Verify dialect-specific DDL, drop DDL, and executed SQL across supported engines via public APIs."""
    cfg = _RecordingSQLSpecConfig(**config_kwargs, select_row={"value": b"v", "expires_at": None})
    store = SQLSpecStore(cfg, table_name=table_name)
    assert store.dialect == expected_dialect

    ddl_sql = "\n".join(store.ddl())
    for fragment in ddl_fragments:
        assert fragment in ddl_sql

    drop_sql = "\n".join(store.drop_ddl())
    for fragment in drop_fragments:
        assert fragment in drop_sql

    await store.set("k", b"v")
    set_sql, set_params = cfg.driver.executed[-1]
    for fragment in set_fragments:
        assert fragment in set_sql
    assert set_params == expected_set_params

    assert await store.get("k") == b"v"
    get_sql, _get_params = cfg.driver.selected[-1]
    assert get_fragment in get_sql

    await store.delete_all()
    delete_all_sql, delete_all_params = cfg.driver.executed[-1]
    assert delete_all_sql == expected_delete_all
    assert delete_all_params == ()


@pytest.mark.parametrize(
    "bad_name",
    [
        pytest.param("", id="empty"),
        pytest.param("kv; DROP TABLE users", id="sql-injection"),
        pytest.param("bad name", id="whitespace"),
        pytest.param("123starts_with_digit", id="leading-digit"),
    ],
)
def test_sqlspec_store_rejects_unsafe_table_names(bad_name: str) -> None:
    """SQLSpecStore rejects invalid or SQL-injection table names at construction time."""
    cfg = _RecordingSQLSpecConfig(dialect="sqlite")
    with pytest.raises(ValueError, match="table_name"):
        SQLSpecStore(cfg, table_name=bad_name)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_duration",
    [
        pytest.param(0, id="zero-int"),
        pytest.param(-5, id="negative-int"),
        pytest.param(0.0, id="zero-float"),
        pytest.param(-0.5, id="negative-float"),
        pytest.param(timedelta(0), id="zero-timedelta"),
        pytest.param(timedelta(seconds=-1), id="negative-timedelta"),
    ],
)
async def test_sql_stores_reject_non_positive_ttl_and_renew_for(bad_duration: int | float | timedelta) -> None:
    """SQLSpecStore and SQLAlchemyStore reject non-positive expires_in and renew_for durations."""
    sqlspec_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        async with SQLSpecStore(sqlspec_cfg, table_name="ttl_validation") as sqlspec_store:
            await sqlspec_store.create_table()
            await sqlspec_store.set("existing", b"ok", expires_in=30)

            with pytest.raises(ValueError, match="expires_in"):
                await sqlspec_store.set("k", b"v", expires_in=bad_duration)
            with pytest.raises(ValueError, match="renew_for"):
                await sqlspec_store.get("existing", renew_for=bad_duration)
            with pytest.raises(ValueError, match="renew_for"):
                await sqlspec_store.get("missing", renew_for=bad_duration)
    finally:
        await sqlspec_cfg.close_pool()

    sa_engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with SQLAlchemyStore(sa_engine, table_name="ttl_validation", create_table_if_not_exists=True) as sa_store:
            await sa_store.set("existing", b"ok", expires_in=30)

            with pytest.raises(ValueError, match="expires_in"):
                await sa_store.set("k", b"v", expires_in=bad_duration)
            with pytest.raises(ValueError, match="renew_for"):
                await sa_store.get("existing", renew_for=bad_duration)
            with pytest.raises(ValueError, match="renew_for"):
                await sa_store.get("missing", renew_for=bad_duration)
    finally:
        await sa_engine.dispose()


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

import vertebra.extensions.sqlalchemy as sqlalchemy_ext
import vertebra.extensions.sqlspec as sqlspec_ext
import vertebra.framework.stores as stores
assert "sqlspec" not in sys.modules
assert "sqlalchemy" not in sys.modules
assert "vertebra.extensions.sqlspec.store" not in sys.modules
assert "vertebra.extensions.sqlalchemy.store" not in sys.modules
assert "SQLSpecStore" not in dir(stores)
assert "SQLAlchemyStore" not in dir(stores)
assert "SQLSpecStore" in dir(sqlspec_ext)
assert "SQLAlchemyStore" in dir(sqlalchemy_ext)
"""
    lazy_proc = subprocess.run([sys.executable, "-c", lazy_script], check=False, capture_output=True, text=True)
    assert lazy_proc.returncode == 0, lazy_proc.stderr


def test_store_factory_registry_and_entry_point_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify store factory registration, validation, entry-point fallback, and sqlspec auto-registration."""
    import vertebra.framework.stores as stores_mod

    monkeypatch.setattr(stores_mod, "_STORE_FACTORIES", dict(stores_mod._STORE_FACTORIES))
    assert resolve_store_factory("sqlspec") is SQLSpecStore

    class _DummyTableStore(_CustomExpirableStore):
        async def create_table(self) -> None:
            return None

    register_store_factory("custom_kv_test", _DummyTableStore)
    assert resolve_store_factory("custom_kv_test") is _DummyTableStore

    with pytest.raises(ValueError, match="non-empty"):
        register_store_factory("   ", _DummyTableStore)
    with pytest.raises(ValueError, match="callable"):
        register_store_factory("bad_factory", cast("Any", "not-callable"))
    with pytest.raises(ValueError, match="non-empty"):
        resolve_store_factory("")

    class _FakeEntryPoint:
        name = "ep_dummy_store"

        def load(self) -> type[_DummyTableStore]:
            return _DummyTableStore

    monkeypatch.setattr(importlib.metadata, "entry_points", lambda *, group="": [_FakeEntryPoint()])
    assert resolve_store_factory("ep_dummy_store") is _DummyTableStore

    with pytest.raises(LookupError, match="missing_backend"):
        resolve_store_factory("missing_backend")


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


@pytest.mark.anyio
async def test_sqlalchemy_store_fallback_upsert_savepoint_rollback_sync() -> None:
    """Sync fallback upsert isolates IntegrityError inside a savepoint so outer Session stays healthy."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        store = SQLAlchemyStore(factory, table_name="portable_race_sync")
        await store.create_table()
        with factory() as session, session.begin():
            racing = _RacingSyncExecutor(session, store.table, "k1", b"raced")
            store._upsert_sync(racing, "k1", b"winner", None, "oracle")
            assert racing.nested_calls == 1
            assert racing.integrity_errors == 1
            in_tx_val = session.execute(select(store.table.c.value).where(store.table.c.key == "k1")).scalar_one()
            assert in_tx_val == b"winner"
        assert await store.get("k1") == b"winner"
    finally:
        engine.dispose()


@pytest.mark.anyio
async def test_sqlalchemy_store_fallback_upsert_savepoint_rollback_async() -> None:
    """Async fallback upsert isolates IntegrityError inside a savepoint so outer AsyncSession stays healthy."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    try:
        store = SQLAlchemyStore(factory, table_name="portable_race_async")
        await store.create_table()
        async with factory() as session, session.begin():
            racing = _RacingAsyncExecutor(session, store.table, "k1", b"raced")
            await store._upsert_async(racing, "k1", b"winner", None, "oracle")
            assert racing.nested_calls == 1
            assert racing.integrity_errors == 1
            in_tx_val = (
                await session.execute(select(store.table.c.value).where(store.table.c.key == "k1"))
            ).scalar_one()
            assert in_tx_val == b"winner"
        assert await store.get("k1") == b"winner"
    finally:
        await engine.dispose()
