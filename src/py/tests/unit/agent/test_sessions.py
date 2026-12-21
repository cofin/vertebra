"""Unit tests for AgentSessionStore backends, key encoding, buffered sessions, and lock management."""

import asyncio
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import text as sa_text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from vertebra.agent import (
    AgentMessage,
    AlchemySessionStore,
    KVSessionStore,
    MemorySessionStore,
    ObjectStoreSessionStore,
    SQLSpecSessionStore,
)
from vertebra.agent.sessions import (
    APP_STATE_PREFIX,
    TEMP_STATE_PREFIX,
    USER_STATE_PREFIX,
    AgentSessionStore,
    BufferedSessionStore,
    ScopedSessionStore,
    SessionRevisionConflictError,
)
from vertebra.agent.sessions.sql import _next_cas_timestamp
from vertebra.framework.security import KVSessionStore as SecurityKVSessionStore
from vertebra.framework.stores import KeyValueStore
from vertebra.storage import AsyncObjectStore, MemoryConfig
from vertebra.typing import UnsupportedBackendError
from vertebra.utils.concurrency import TaskGroup
from vertebra.utils.serializers import encode_json_bytes


async def test_all_five_session_stores() -> None:
    """Verify all 5 AgentSessionStore backends round-trip messages and isolate owners."""
    msgs = [
        AgentMessage(role="user", content="Hello, agent!"),
        AgentMessage(role="assistant", content="Greetings, engineer!"),
    ]

    mem_store = MemorySessionStore(max_sessions=10, ttl_seconds=3600.0)
    await mem_store.save("alice", "s1", msgs)
    loaded_mem = await mem_store.load("alice", "s1")
    assert loaded_mem is not None
    assert loaded_mem[0].content == "Hello, agent!"
    assert await mem_store.load("bob", "s1") is None
    await mem_store.delete("alice", "s1")
    assert await mem_store.load("alice", "s1") is None

    backing_mem = KeyValueStore()
    cache_store = KVSessionStore(backing_mem, ttl_seconds=60)
    await cache_store.save("charlie", "s2", msgs)
    loaded_cache = await cache_store.load("charlie", "s2")
    assert loaded_cache is not None
    assert loaded_cache[1].content == "Greetings, engineer!"
    assert await cache_store.load("david", "s2") is None
    await cache_store.delete("charlie", "s2")
    assert await cache_store.load("charlie", "s2") is None

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE vertebra_agent_sessions ("
            "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
            "PRIMARY KEY (owner, session_id))"
        )
        sql_store = SQLSpecSessionStore(cast("Any", _RealSQLiteDriver(conn)))
        await sql_store.save("elena", "s3", msgs)
        loaded_sql = await sql_store.load("elena", "s3")
        assert loaded_sql is not None
        assert loaded_sql[0].content == "Hello, agent!"
        updated_msgs = [*msgs, AgentMessage(role="user", content="Follow-up")]
        await sql_store.save("elena", "s3", updated_msgs)
        reloaded_sql = await sql_store.load("elena", "s3")
        assert reloaded_sql is not None
        assert len(reloaded_sql) == 3
        assert reloaded_sql[2].content == "Follow-up"
        assert await sql_store.load("frank", "s3") is None
        await sql_store.delete("elena", "s3")
        assert await sql_store.load("elena", "s3") is None

    class MockAsyncSession:
        def __init__(self, storage_dict: dict[str, str]) -> None:
            self.storage = storage_dict

        async def __aenter__(self) -> "MockAsyncSession":
            return self

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

        async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
            text_str = str(statement)
            if "SELECT" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                val = self.storage.get(key)
                if not val:
                    return SimpleNamespace(fetchone=lambda: None)
                row: tuple[Any, ...] = (val, None) if "updated_at" in text_str else (val,)
                return SimpleNamespace(fetchone=lambda: row)
            if "UPDATE" in text_str or "INSERT" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                self.storage[key] = params["messages"]
                return SimpleNamespace(rowcount=1)
            if "DELETE" in text_str:
                key = f"{params['owner']}:{params['session_id']}"
                self.storage.pop(key, None)
                return SimpleNamespace(rowcount=1)
            return SimpleNamespace(rowcount=0)

        async def commit(self) -> None:
            pass

    alchemy_storage: dict[str, str] = {}
    alchemy_store = AlchemySessionStore(lambda: MockAsyncSession(alchemy_storage))
    await alchemy_store.save("grace", "s4", msgs)
    loaded_alchemy = await alchemy_store.load("grace", "s4")
    assert loaded_alchemy is not None
    assert loaded_alchemy[0].content == "Hello, agent!"
    assert await alchemy_store.load("heidi", "s4") is None
    await alchemy_store.delete("grace", "s4")
    assert await alchemy_store.load("grace", "s4") is None

    class MockObjectStore:
        def __init__(self) -> None:
            self.objects: dict[str, bytes] = {}

        async def put(self, path: str, data: bytes) -> None:
            self.objects[path] = data

        async def get(self, path: str) -> bytes:
            if path not in self.objects:
                raise FileNotFoundError(path)
            return self.objects[path]

        async def delete(self, path: str) -> None:
            self.objects.pop(path, None)

    object_store = ObjectStoreSessionStore(cast("Any", MockObjectStore()), prefix="sessions/")
    await object_store.save("ivan", "s5", msgs)
    loaded_obj = await object_store.load("ivan", "s5")
    assert loaded_obj is not None
    assert loaded_obj[1].content == "Greetings, engineer!"
    assert await object_store.load("judy", "s5") is None
    await object_store.delete("ivan", "s5")
    assert await object_store.load("ivan", "s5") is None


class _DummyAsyncDriver:
    """Minimal async SQLSpec driver double for table-name and lock-manager unit tests."""

    async def execute(self, query: str, params: dict[str, Any]) -> Any:
        return SimpleNamespace(rows_affected=0)

    async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
        return None


@pytest.mark.parametrize(
    "bad_table",
    ["bad; DROP TABLE x", "sessions--", "123invalid", ""],
    ids=["semicolon-drop", "sql-comment", "leading-digit", "empty"],
)
def test_sqlspec_session_store_rejects_invalid_table_name(bad_table: str) -> None:
    """Verify SQLSpecSessionStore validates table_name at initialization."""
    with pytest.raises(ValueError):
        SQLSpecSessionStore(cast("Any", _DummyAsyncDriver()), table_name=bad_table)


async def test_sqlspec_session_store_lock_manager_serializes_and_evicts() -> None:
    """Verify _LockManager serializes concurrent tasks on the same session and evicts idle locks."""
    store = SQLSpecSessionStore(cast("Any", _DummyAsyncDriver()), table_name="valid_sessions")
    active = 0
    max_active = 0
    completed = 0

    async def worker(idx: int) -> None:
        nonlocal active, max_active, completed
        async with store.lock("owner-1", "sess-1"):
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.005)
            active -= 1
            completed += 1
        async with store.lock("owner-2", f"sess-{idx}"):
            await asyncio.sleep(0)

    async with TaskGroup() as tg:
        for i in range(6):
            tg.start_soon(worker, i)

    assert completed == 6
    assert max_active == 1
    assert store._locks._entries == {}


def test_session_store_keys_percent_encode_owner_and_session() -> None:
    """KVSessionStore and ObjectStoreSessionStore percent-encode delimiters in keys and paths."""
    cache_store = KVSessionStore(object())
    assert cache_store._format_key("a:b", "c:d") == "vertebra:agent:session:a%3Ab:c%3Ad"
    obj_store = ObjectStoreSessionStore(cast("Any", object()))
    assert obj_store._format_path("a/b", "../escape") == "agent-sessions/a%2Fb/..%2Fescape.json"


def test_sqlspec_session_store_requires_driver_and_rejects_adk_store() -> None:
    """SQLSpecSessionStore requires a driver argument and rejects the removed adk_store keyword."""
    with pytest.raises(TypeError):
        cast("Any", SQLSpecSessionStore)()
    with pytest.raises(TypeError):
        cast("Any", SQLSpecSessionStore)(_DummyAsyncDriver(), adk_store=object())


async def test_object_store_session_store_missing_returns_none_and_errors_propagate() -> None:
    """ObjectStoreSessionStore maps FileNotFoundError to None and propagates other backend errors."""

    class _ErroringObjectStore:
        def __init__(self, exc: Exception) -> None:
            self.exc = exc

        async def get(self, path: str) -> bytes:
            raise self.exc

        async def put(self, path: str, data: bytes) -> None:
            return None

        async def delete(self, path: str) -> None:
            return None

    missing_store = ObjectStoreSessionStore(cast("Any", _ErroringObjectStore(FileNotFoundError("missing"))))
    assert await missing_store.load("alice", "s1") is None

    denied_store = ObjectStoreSessionStore(cast("Any", _ErroringObjectStore(PermissionError("access denied"))))
    with pytest.raises(PermissionError, match="access denied"):
        await denied_store.load("alice", "s1")


def test_agent_and_security_kv_session_stores_coexist() -> None:
    """Agent and security KVSessionStore exports resolve to distinct classes without collision."""
    agent_store: type[Any] = KVSessionStore
    security_store: type[Any] = SecurityKVSessionStore
    assert agent_store is not security_store
    assert agent_store.__module__ == "vertebra.agent.sessions.kv"
    assert security_store.__module__ == "vertebra.framework.security.sessions"


class _RealSQLiteDriver:
    """Async SQLSpec driver double executing directly against a real sqlite3 connection."""

    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db

    async def execute(self, query: str, params: dict[str, Any]) -> Any:
        cur = self.db.execute(query, params)
        self.db.commit()
        return SimpleNamespace(rows_affected=cur.rowcount)

    async def select(self, query: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        cur = self.db.execute(query, params)
        columns = [col[0] for col in cur.description]
        return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]

    async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
        cur = self.db.execute(query, params)
        row = cur.fetchone()
        if row is None:
            return None
        columns = [col[0] for col in cur.description]
        return dict(zip(columns, row, strict=True))


@asynccontextmanager
async def _open_backend(kind: str, tmp_path: Path) -> AsyncIterator[tuple[ScopedSessionStore, Any]]:
    """Provision a real backend instance and its raw storage handle for parameterized tests."""
    if kind == "memory":
        store = MemorySessionStore(max_sessions=32, ttl_seconds=3600.0)
        yield store, store
        return
    if kind == "kv":
        kv = KeyValueStore()
        yield KVSessionStore(kv, ttl_seconds=3600), kv
        return
    if kind == "sqlspec":
        db_file = tmp_path / "sqlspec_sessions.sqlite"
        conn = sqlite3.connect(str(db_file), timeout=30.0)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS vertebra_agent_sessions ("
            "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
            "PRIMARY KEY (owner, session_id))"
        )
        conn.commit()
        try:
            yield SQLSpecSessionStore(cast("Any", _RealSQLiteDriver(conn))), conn
        finally:
            conn.close()
        return
    if kind == "alchemy":
        db_file = tmp_path / "alchemy_sessions.sqlite"
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}", connect_args={"timeout": 30.0})
        async with engine.begin() as sa_conn:
            await sa_conn.execute(
                sa_text(
                    "CREATE TABLE IF NOT EXISTS vertebra_agent_sessions ("
                    "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
                    "PRIMARY KEY (owner, session_id))"
                )
            )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        try:
            yield AlchemySessionStore(factory), factory
        finally:
            await engine.dispose()
        return
    if kind == "object":
        obj_store = AsyncObjectStore(MemoryConfig())
        yield ObjectStoreSessionStore(obj_store, prefix="sessions/"), obj_store
        return
    msg = f"Unknown backend kind {kind!r}"
    raise ValueError(msg)


class _LegacyFourMethodStore:
    """Minimal 4-method AgentSessionStore implementation for compatibility tests."""

    def __init__(self, *, fail_times: int = 0) -> None:
        self.data: dict[tuple[str, str], list[AgentMessage]] = {}
        self.save_calls = 0
        self.fail_times = fail_times
        self.lock_entries = 0

    @asynccontextmanager
    async def lock(self, owner: str, session_id: str) -> AsyncIterator[None]:
        _ = (owner, session_id)
        self.lock_entries += 1
        yield

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        stored = self.data.get((owner, session_id))
        return list(stored) if stored is not None else None

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        self.save_calls += 1
        if self.save_calls <= self.fail_times:
            raise OSError("transient storage failure")
        self.data[(owner, session_id)] = list(messages)

    async def delete(self, owner: str, session_id: str) -> None:
        self.data.pop((owner, session_id), None)


def test_scoped_protocol_and_prefix_exports() -> None:
    """Verify prefix constants and runtime_checkable protocol compatibility."""
    assert APP_STATE_PREFIX == "app:"
    assert USER_STATE_PREFIX == "user:"
    assert TEMP_STATE_PREFIX == "temp:"
    legacy = _LegacyFourMethodStore()
    legacy_ref: Any = legacy
    assert isinstance(legacy, AgentSessionStore)
    assert not isinstance(legacy_ref, ScopedSessionStore)
    mem = MemorySessionStore()
    assert isinstance(mem, AgentSessionStore)
    assert isinstance(mem, ScopedSessionStore)
    buffered = BufferedSessionStore(mem)
    assert isinstance(buffered, AgentSessionStore)
    assert isinstance(buffered, ScopedSessionStore)


@pytest.mark.parametrize("backend_kind", ["memory", "kv", "sqlspec", "alchemy", "object"])
async def test_scoped_state_prefixes_and_temp_exclusion(backend_kind: str, tmp_path: Path) -> None:
    """Scoped prefixes isolate app, user, and session scopes while never persisting temp keys."""
    async with _open_backend(backend_kind, tmp_path) as (store, _):
        await store.save_state(
            "alice",
            "s1",
            {
                "app:model": "gemini-4",
                "user:theme": "dark",
                "turn": 1,
                "temp:scratch": "ephemeral",
            },
        )
        assert await store.get_revision("alice", "s1") == 0
        assert await store.load("alice", "s1") is None

        alice_s1 = await store.load_state("alice", "s1")
        assert alice_s1 == {"app:model": "gemini-4", "user:theme": "dark", "turn": 1}
        assert "temp:scratch" not in alice_s1
        alice_s1["mutated"] = True
        assert "mutated" not in await store.load_state("alice", "s1")

        assert await store.load_state("alice", "s2") == {"app:model": "gemini-4", "user:theme": "dark"}
        assert await store.load_state("bob", "s1") == {"app:model": "gemini-4"}

        await store.save("alice", "s1", [AgentMessage(role="user", content="hello")], expected_revision=0)
        assert await store.get_revision("alice", "s1") == 1
        assert await store.load_state("alice", "s1") == {"app:model": "gemini-4", "user:theme": "dark", "turn": 1}

        await store.delete("alice", "s1")
        assert await store.load_state("alice", "s1") == {"app:model": "gemini-4", "user:theme": "dark"}


@pytest.mark.parametrize("backend_kind", ["memory", "kv", "sqlspec", "alchemy", "object"])
async def test_reserved_scope_identities_do_not_collide_with_ordinary_sessions(
    backend_kind: str,
    tmp_path: Path,
) -> None:
    """Ordinary sessions named scope/app or _scopes/app or with slashes/colons never alter shared state."""
    async with _open_backend(backend_kind, tmp_path) as (store, _):
        await store.save_state("alice", "s1", {"app:global": "intact", "user:flag": "yes"})
        msg_a = [AgentMessage(role="user", content="scope-app")]
        msg_b = [AgentMessage(role="user", content="underscore-scopes-app")]
        msg_c = [AgentMessage(role="user", content="slash-colon")]

        await store.save("scope", "app", msg_a)
        await store.save("_scopes", "app", msg_b)
        await store.save("org/team:alpha", "sess:1/2", msg_c)

        loaded_c = await store.load("org/team:alpha", "sess:1/2")
        assert loaded_c is not None
        assert loaded_c[0].content == "slash-colon"

        await store.delete("scope", "app")
        await store.delete("_scopes", "app")

        assert await store.load("scope", "app") is None
        assert await store.load("_scopes", "app") is None
        assert await store.load_state("alice", "s1") == {"app:global": "intact", "user:flag": "yes"}


@pytest.mark.parametrize("bad_owner", ["", "__scope__:app", "__scope__:user:alice"])
async def test_sql_stores_reject_reserved_owners_before_writing(bad_owner: str) -> None:
    """SQLSpecSessionStore and AlchemySessionStore reject empty and __scope__: owners."""
    calls: list[str] = []

    class _TrackingDriver:
        async def execute(self, query: str, params: dict[str, Any]) -> Any:
            calls.append(query)
            return SimpleNamespace(rows_affected=0)

        async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
            calls.append(query)
            return None

    class _TrackingSession:
        async def __aenter__(self) -> "_TrackingSession":
            return self

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            return None

        async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
            calls.append(str(statement))
            return SimpleNamespace(rowcount=0, fetchone=lambda: None)

        async def commit(self) -> None:
            calls.append("COMMIT")

    sql_store = SQLSpecSessionStore(cast("Any", _TrackingDriver()))
    alchemy_store = AlchemySessionStore(_TrackingSession)

    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        sql_store.lock(bad_owner, "s1")
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await sql_store.load(bad_owner, "s1")
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await sql_store.save(bad_owner, "s1", [])
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await sql_store.save_state(bad_owner, "s1", {"k": 1})
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await sql_store.rewind("s1", 0, owner_id=bad_owner)

    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        alchemy_store.lock(bad_owner, "s1")
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await alchemy_store.load(bad_owner, "s1")
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await alchemy_store.save(bad_owner, "s1", [])
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await alchemy_store.save_state(bad_owner, "s1", {"k": 1})
    with pytest.raises(ValueError, match="Invalid SQL session owner"):
        await alchemy_store.rewind("s1", 0, owner_id=bad_owner)

    assert calls == []


@pytest.mark.parametrize("backend_kind", ["memory", "kv", "sqlspec", "alchemy", "object"])
async def test_optimistic_revision_check_and_conflict(backend_kind: str, tmp_path: Path) -> None:
    """Revision increments monotonically, matching expected_revision writes, and stale writes conflict."""
    async with _open_backend(backend_kind, tmp_path) as (store, _):
        assert await store.get_revision("alice", "s1") == 0

        with pytest.raises(SessionRevisionConflictError) as missing_exc:
            await store.save("alice", "s1", [AgentMessage(role="user", content="nope")], expected_revision=2)
        assert missing_exc.value.owner == "alice"
        assert missing_exc.value.session_id == "s1"
        assert missing_exc.value.expected_revision == 2
        assert missing_exc.value.actual_revision == 0
        assert await store.load("alice", "s1") is None

        m1 = [AgentMessage(role="user", content="turn-1")]
        await store.save("alice", "s1", m1, expected_revision=0)
        assert await store.get_revision("alice", "s1") == 1

        m2 = [*m1, AgentMessage(role="assistant", content="turn-2")]
        await store.save("alice", "s1", m2, expected_revision=1)
        assert await store.get_revision("alice", "s1") == 2

        m_stale = [AgentMessage(role="user", content="stale-overwrite")]
        with pytest.raises(SessionRevisionConflictError) as stale_exc:
            await store.save("alice", "s1", m_stale, expected_revision=1)
        assert stale_exc.value.expected_revision == 1
        assert stale_exc.value.actual_revision == 2

        preserved = await store.load("alice", "s1")
        assert preserved is not None
        assert [m.content for m in preserved] == ["turn-1", "turn-2"]


@pytest.mark.parametrize("backend_kind", ["sqlspec", "alchemy", "object"])
async def test_shared_store_barrier_race_yields_one_winner_and_one_conflict(
    backend_kind: str,
    tmp_path: Path,
) -> None:
    """Two independent store instances racing at a barrier yield one success and one conflict."""
    if backend_kind == "sqlspec":
        db_file = tmp_path / "race_sqlspec.sqlite"
        conn_a = sqlite3.connect(str(db_file), timeout=30.0)
        conn_a.execute(
            "CREATE TABLE vertebra_agent_sessions ("
            "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
            "PRIMARY KEY (owner, session_id))"
        )
        conn_a.commit()
        conn_b = sqlite3.connect(str(db_file), timeout=30.0)
        store_a: ScopedSessionStore = SQLSpecSessionStore(cast("Any", _RealSQLiteDriver(conn_a)), distributed=True)
        store_b: ScopedSessionStore = SQLSpecSessionStore(cast("Any", _RealSQLiteDriver(conn_b)), distributed=True)

        async def cleanup() -> None:
            conn_a.close()
            conn_b.close()
    elif backend_kind == "alchemy":
        db_file = tmp_path / "race_alchemy.sqlite"
        engine_a = create_async_engine(f"sqlite+aiosqlite:///{db_file}", connect_args={"timeout": 30.0})
        engine_b = create_async_engine(f"sqlite+aiosqlite:///{db_file}", connect_args={"timeout": 30.0})
        async with engine_a.begin() as conn:
            await conn.execute(
                sa_text(
                    "CREATE TABLE vertebra_agent_sessions ("
                    "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
                    "PRIMARY KEY (owner, session_id))"
                )
            )
        store_a = AlchemySessionStore(async_sessionmaker(engine_a, expire_on_commit=False), distributed=True)
        store_b = AlchemySessionStore(async_sessionmaker(engine_b, expire_on_commit=False), distributed=True)

        async def cleanup() -> None:
            await engine_a.dispose()
            await engine_b.dispose()
    else:
        shared_obj = AsyncObjectStore(MemoryConfig())
        store_a = ObjectStoreSessionStore(shared_obj, prefix="race/", distributed=True)
        store_b = ObjectStoreSessionStore(shared_obj, prefix="race/", distributed=True)

        async def cleanup() -> None:
            return None

    try:
        ready = asyncio.Event()
        waiting = 0
        outcomes_create: list[str] = []

        async def race_create(store: ScopedSessionStore, tag: str) -> None:
            nonlocal waiting
            waiting += 1
            if waiting == 2:
                ready.set()
            await ready.wait()
            try:
                await store.save("alice", "raced", [AgentMessage(role="user", content=tag)], expected_revision=0)
            except SessionRevisionConflictError:
                outcomes_create.append("conflict")
            else:
                outcomes_create.append("ok")

        async with TaskGroup() as tg:
            tg.start_soon(race_create, store_a, "from-a")
            tg.start_soon(race_create, store_b, "from-b")

        assert sorted(outcomes_create) == ["conflict", "ok"]
        assert await store_a.get_revision("alice", "raced") == 1

        ready_update = asyncio.Event()
        waiting_update = 0
        outcomes_update: list[str] = []

        async def race_update(store: ScopedSessionStore, tag: str) -> None:
            nonlocal waiting_update
            waiting_update += 1
            if waiting_update == 2:
                ready_update.set()
            await ready_update.wait()
            try:
                await store.save("alice", "raced", [AgentMessage(role="user", content=tag)], expected_revision=1)
            except SessionRevisionConflictError:
                outcomes_update.append("conflict")
            else:
                outcomes_update.append("ok")

        async with TaskGroup() as tg:
            tg.start_soon(race_update, store_a, "update-a")
            tg.start_soon(race_update, store_b, "update-b")

        assert sorted(outcomes_update) == ["conflict", "ok"]
        assert await store_a.get_revision("alice", "raced") == 2
    finally:
        await cleanup()


def test_distributed_mode_rejects_backends_without_atomic_comparison() -> None:
    """Backends lacking storage-native atomic comparison reject distributed mode before writing."""
    with pytest.raises(UnsupportedBackendError):
        MemorySessionStore(distributed=True)

    with pytest.raises(UnsupportedBackendError):
        KVSessionStore(KeyValueStore(), distributed=True)

    class _NoEtagObjectStore:
        async def get(self, path: str) -> bytes:
            raise FileNotFoundError(path)

        async def put(self, path: str, data: bytes) -> None:
            _ = (path, data)

        async def delete(self, path: str) -> None:
            _ = path

    with pytest.raises(UnsupportedBackendError):
        ObjectStoreSessionStore(cast("Any", _NoEtagObjectStore()), distributed=True)


@pytest.mark.parametrize("backend_kind", ["memory", "kv", "sqlspec", "alchemy", "object"])
async def test_session_rewind_and_bounds_validation(backend_kind: str, tmp_path: Path) -> None:
    """Rewind truncates history, preserves state, increments revision, and validates bounds."""
    async with _open_backend(backend_kind, tmp_path) as (store, _):
        with pytest.raises(KeyError):
            await store.rewind("missing", 0, owner_id="alice")

        await store.save_state("alice", "s1", {"step": "kept"})
        with pytest.raises(KeyError):
            await store.rewind("s1", 0, owner_id="alice")

        msgs = [
            AgentMessage(role="user", content="m0"),
            AgentMessage(role="assistant", content="m1"),
            AgentMessage(role="user", content="m2"),
        ]
        await store.save("alice", "s1", msgs)
        assert await store.get_revision("alice", "s1") == 1

        with pytest.raises(ValueError, match="Invalid rewind index"):
            await store.rewind("s1", -1, owner_id="alice")
        with pytest.raises(ValueError, match="Invalid rewind index"):
            await store.rewind("s1", cast("int", True), owner_id="alice")
        with pytest.raises(ValueError, match="Invalid rewind index"):
            await store.rewind("s1", 4, owner_id="alice")
        assert await store.get_revision("alice", "s1") == 1

        rewound = await store.rewind("s1", 2, owner_id="alice")
        assert [m.content for m in rewound] == ["m0", "m1"]
        assert await store.get_revision("alice", "s1") == 2
        reloaded = await store.load("alice", "s1")
        assert reloaded is not None
        assert [m.content for m in reloaded] == ["m0", "m1"]
        assert await store.load_state("alice", "s1") == {"step": "kept"}


async def test_stale_buffered_flush_cannot_resurrect_rewound_history() -> None:
    """An external rewind bumps revision so a stale buffered flush fails and preserves rewound state."""
    backing = MemorySessionStore()
    initial = [
        AgentMessage(role="user", content="m0"),
        AgentMessage(role="assistant", content="m1"),
    ]
    await backing.save("alice", "s1", initial)
    buffered = BufferedSessionStore(backing)

    await buffered.save(
        "alice",
        "s1",
        [*initial, AgentMessage(role="user", content="m2-stale")],
        expected_revision=1,
    )
    await backing.rewind("s1", 1, owner_id="alice")
    assert await backing.get_revision("alice", "s1") == 2

    with pytest.raises(SessionRevisionConflictError) as exc_info:
        await buffered.flush()
    assert exc_info.value.expected_revision == 1
    assert exc_info.value.actual_revision == 2

    after = await backing.load("alice", "s1")
    assert after is not None
    assert [m.content for m in after] == ["m0"]


@pytest.mark.parametrize("bad_value", [0, -1, True, False])
async def test_buffered_session_store_rejects_invalid_numeric_config(bad_value: Any) -> None:
    """BufferedSessionStore validates max_attempts and flush_threshold with require_positive_int."""
    backing = MemorySessionStore()
    with pytest.raises(ValueError):
        BufferedSessionStore(backing, max_attempts=bad_value)
    with pytest.raises(ValueError):
        BufferedSessionStore(backing, flush_threshold=bad_value)


async def test_buffered_session_store_batching_read_your_writes_and_flush() -> None:
    """BufferedSessionStore batches writes, serves read-your-writes, and flushes on flush() and aclose()."""

    class _CountingMemoryStore(MemorySessionStore):
        def __init__(self) -> None:
            super().__init__()
            self.save_calls = 0

        async def save(
            self,
            owner: str,
            session_id: str,
            messages: Sequence[AgentMessage],
            *,
            expected_revision: int | None = None,
        ) -> None:
            self.save_calls += 1
            await super().save(owner, session_id, messages, expected_revision=expected_revision)

    backing = _CountingMemoryStore()
    buffered = BufferedSessionStore(backing)

    await buffered.save("alice", "s1", [AgentMessage(role="user", content="first")], expected_revision=0)
    await buffered.append_events("alice", "s1", [AgentMessage(role="assistant", content="second")])
    await buffered.append_events("alice", "s1", [AgentMessage(role="user", content="third")])
    await buffered.save_state(
        "alice",
        "s1",
        {"app:env": "prod", "user:role": "admin", "step": 3, "temp:skip": "never"},
    )

    assert backing.save_calls == 0
    assert await backing.load("alice", "s1") is None
    assert await buffered.get_revision("alice", "s1") == 1

    ry_writes = await buffered.load("alice", "s1")
    assert ry_writes is not None
    assert [m.content for m in ry_writes] == ["first", "second", "third"]
    assert backing.save_calls == 0

    assert await buffered.load_state("alice", "s1") == {"app:env": "prod", "user:role": "admin", "step": 3}

    await buffered.flush(session_id="s1")
    assert backing.save_calls == 1
    persisted = await backing.load("alice", "s1")
    assert persisted is not None
    assert [m.content for m in persisted] == ["first", "second", "third"]
    assert await backing.load_state("alice", "s1") == {"app:env": "prod", "user:role": "admin", "step": 3}

    await buffered.append_events("alice", "s1", [AgentMessage(role="assistant", content="fourth")])
    merged_before_flush = await buffered.load("alice", "s1")
    assert merged_before_flush is not None
    assert [m.content for m in merged_before_flush] == ["first", "second", "third", "fourth"]
    assert backing.save_calls == 1

    await buffered.aclose()
    assert backing.save_calls == 2
    persisted_after_close = await backing.load("alice", "s1")
    assert persisted_after_close is not None
    assert [m.content for m in persisted_after_close] == ["first", "second", "third", "fourth"]

    threshold_store = BufferedSessionStore(backing, flush_threshold=2)
    await threshold_store.append_events("bob", "s2", [AgentMessage(role="user", content="a")])
    assert backing.save_calls == 2
    await threshold_store.append_events("bob", "s2", [AgentMessage(role="assistant", content="b")])
    assert backing.save_calls == 3

    await threshold_store.save("bob", "s2", [AgentMessage(role="user", content="discarded")])
    await threshold_store.delete("bob", "s2")
    assert await threshold_store.load("bob", "s2") is None

    legacy = _LegacyFourMethodStore()
    buffered_legacy = BufferedSessionStore(legacy)
    await buffered_legacy.save(
        "carol", "s3", [AgentMessage(role="user", content="a"), AgentMessage(role="assistant", content="b")]
    )
    rewound = await buffered_legacy.rewind("s3", 1, owner_id="carol")
    assert [m.content for m in rewound] == ["a"]
    assert legacy.save_calls == 2


async def test_buffered_session_store_max_attempts_and_conflict_handling() -> None:
    """Default max_attempts=1 retains dirty buffers on error, max_attempts=2 retries, conflicts never retry."""
    flaky_once = _LegacyFourMethodStore(fail_times=1)
    buffered_default = BufferedSessionStore(flaky_once)
    await buffered_default.save("alice", "s1", [AgentMessage(role="user", content="unsaved")])

    with pytest.raises(OSError, match="transient storage failure"):
        await buffered_default.flush()
    assert flaky_once.save_calls == 1

    await buffered_default.flush()
    assert flaky_once.save_calls == 2
    saved = await flaky_once.load("alice", "s1")
    assert saved is not None
    assert [m.content for m in saved] == ["unsaved"]

    flaky_retry = _LegacyFourMethodStore(fail_times=1)
    buffered_retry = BufferedSessionStore(flaky_retry, max_attempts=2)
    await buffered_retry.save("alice", "s1", [AgentMessage(role="user", content="retried")])
    await buffered_retry.flush()
    assert flaky_retry.save_calls == 2
    retried = await flaky_retry.load("alice", "s1")
    assert retried is not None
    assert [m.content for m in retried] == ["retried"]

    class _CountingConflictStore(MemorySessionStore):
        def __init__(self) -> None:
            super().__init__()
            self.save_calls = 0

        async def save(
            self,
            owner: str,
            session_id: str,
            messages: Sequence[AgentMessage],
            *,
            expected_revision: int | None = None,
        ) -> None:
            self.save_calls += 1
            await super().save(owner, session_id, messages, expected_revision=expected_revision)

    conflict_backing = _CountingConflictStore()
    await conflict_backing.save("alice", "s1", [AgentMessage(role="user", content="v1")])
    conflict_backing.save_calls = 0

    buffered_conflict = BufferedSessionStore(conflict_backing, max_attempts=3)
    await buffered_conflict.save(
        "alice",
        "s1",
        [AgentMessage(role="user", content="stale")],
        expected_revision=0,
    )
    with pytest.raises(SessionRevisionConflictError):
        await buffered_conflict.flush()
    assert conflict_backing.save_calls == 1
    still_buffered = await buffered_conflict.load("alice", "s1")
    assert still_buffered is not None
    assert [m.content for m in still_buffered] == ["stale"]


@pytest.mark.parametrize("backend_kind", ["kv", "sqlspec", "alchemy", "object"])
async def test_legacy_json_array_payload_decodes_as_revision_one(backend_kind: str, tmp_path: Path) -> None:
    """Legacy JSON message arrays stored by prior versions decode as revision 1 across shared backends."""
    legacy_bytes = encode_json_bytes([AgentMessage(role="user", content="legacy-hello")])
    legacy_text = legacy_bytes.decode("utf-8")

    async with _open_backend(backend_kind, tmp_path) as (store, raw_handle):
        if backend_kind == "kv":
            key = cast("KVSessionStore", store)._format_key("alice", "s1")
            await cast("KeyValueStore", raw_handle).set(key, legacy_bytes)
        elif backend_kind == "sqlspec":
            conn = cast("sqlite3.Connection", raw_handle)
            conn.execute(
                "INSERT INTO vertebra_agent_sessions (owner, session_id, messages, updated_at) VALUES (?, ?, ?, ?)",
                ("alice", "s1", legacy_text, "2026-01-01T00:00:00+00:00"),
            )
            conn.commit()
        elif backend_kind == "alchemy":
            factory = cast("Any", raw_handle)
            async with factory() as session:
                await session.execute(
                    sa_text(
                        "INSERT INTO vertebra_agent_sessions (owner, session_id, messages, updated_at) "
                        "VALUES (:owner, :session_id, :messages, :updated_at)"
                    ),
                    {
                        "owner": "alice",
                        "session_id": "s1",
                        "messages": legacy_text,
                        "updated_at": "2026-01-01T00:00:00+00:00",
                    },
                )
                await session.commit()
        elif backend_kind == "object":
            path = cast("ObjectStoreSessionStore", store)._format_path("alice", "s1")
            await cast("AsyncObjectStore", raw_handle).put(path, legacy_bytes)

        loaded = await store.load("alice", "s1")
        assert loaded is not None
        assert [m.content for m in loaded] == ["legacy-hello"]
        assert await store.get_revision("alice", "s1") == 1
        assert await store.load_state("alice", "s1") == {}

        await store.save(
            "alice",
            "s1",
            [*loaded, AgentMessage(role="assistant", content="upgraded")],
            expected_revision=1,
        )
        assert await store.get_revision("alice", "s1") == 2
        upgraded = await store.load("alice", "s1")
        assert upgraded is not None
        assert [m.content for m in upgraded] == ["legacy-hello", "upgraded"]


async def test_buffered_session_store_concurrent_flush_and_save_generation() -> None:
    """Concurrent flushes serialize per session and concurrent save() bumps generation so append flush does not slice."""
    append_started = asyncio.Event()
    allow_append_finish = asyncio.Event()

    class _SlowSaveStore(MemorySessionStore):
        def __init__(self) -> None:
            super().__init__()
            self.save_calls = 0

        async def save(
            self,
            owner: str,
            session_id: str,
            messages: Sequence[AgentMessage],
            *,
            expected_revision: int | None = None,
        ) -> None:
            self.save_calls += 1
            if self.save_calls == 1:
                append_started.set()
                await allow_append_finish.wait()
            await super().save(owner, session_id, messages, expected_revision=expected_revision)

    backing = _SlowSaveStore()
    buffered = BufferedSessionStore(backing, flush_threshold=100)
    await buffered.append_events("alice", "s1", [AgentMessage(role="user", content="m1")])
    await buffered.append_events("alice", "s1", [AgentMessage(role="assistant", content="m2")])

    async def _run_flush() -> None:
        await buffered.flush()

    async def _concurrent_save_then_release() -> None:
        await append_started.wait()
        await buffered.save("alice", "s1", [AgentMessage(role="user", content="rewritten")])
        await buffered.append_events("alice", "s1", [AgentMessage(role="assistant", content="after-rewrite")])
        allow_append_finish.set()

    async with TaskGroup() as tg:
        tg.start_soon(_run_flush)
        tg.start_soon(_run_flush)
        tg.start_soon(_concurrent_save_then_release)

    await buffered.flush()
    final_msgs = await backing.load("alice", "s1")
    assert final_msgs is not None
    assert [m.content for m in final_msgs] == ["rewritten", "after-rewrite"]


async def test_sql_load_state_executes_single_select_and_uses_payload_cas() -> None:
    """SQLSpecSessionStore.load_state executes one 3-row SELECT without MAX() and updates use payload CAS."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE vertebra_agent_sessions ("
        "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
        "PRIMARY KEY (owner, session_id))"
    )
    executed_queries: list[str] = []
    selected_row_counts: list[int] = []

    class _RecordingSQLiteDriver:
        def __init__(self, db: sqlite3.Connection) -> None:
            self.db = db

        async def execute(self, query: str, params: dict[str, Any]) -> Any:
            executed_queries.append(query)
            cur = self.db.execute(query, params)
            self.db.commit()
            return SimpleNamespace(rows_affected=cur.rowcount)

        async def select(self, query: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            executed_queries.append(query)
            cur = self.db.execute(query, params)
            columns = [col[0] for col in cur.description]
            rows = [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]
            selected_row_counts.append(len(rows))
            return rows

        async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
            executed_queries.append(query)
            cur = self.db.execute(query, params)
            row = cur.fetchone()
            if row is None:
                return None
            columns = [col[0] for col in cur.description]
            return dict(zip(columns, row, strict=True))

    try:
        store = SQLSpecSessionStore(cast("Any", _RecordingSQLiteDriver(conn)))
        await store.save_state("alice", "s1", {"app:k": "a", "user:k": "u", "local": "s"})
        await store.save("alice", "s1", [AgentMessage(role="user", content="v1")])
        await store.save("alice", "s1", [AgentMessage(role="user", content="v2")], expected_revision=1)

        update_queries = [q for q in executed_queries if q.startswith("UPDATE")]
        assert update_queries
        assert all("expected_messages" in q for q in update_queries)
        assert all("updated_at" in q for q in update_queries)

        executed_queries.clear()
        merged = await store.load_state("alice", "s1")
        assert merged == {"app:k": "a", "user:k": "u", "local": "s"}
        assert len(executed_queries) == 1
        assert "MAX(" not in executed_queries[0]
        assert selected_row_counts == [3]
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("existing", "expected"),
    [
        ("2099-05-01 12:00:00.000000", "2099-05-01T12:00:00.000001+00:00"),
        ("2099-05-01T12:00:00Z", "2099-05-01T12:00:00.000001+00:00"),
        ("2099-05-01T14:00:00+02:00", "2099-05-01T12:00:00.000001+00:00"),
    ],
    ids=["space-naive", "z-suffix", "tz-offset"],
)
def test_next_cas_timestamp_normalizes_space_z_and_offset(existing: str, expected: str) -> None:
    """_next_cas_timestamp parses space-separated, Z-suffixed, and offset ISO timestamps into UTC."""
    assert _next_cas_timestamp(existing) == expected
