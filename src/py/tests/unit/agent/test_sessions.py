"""Unit tests for AgentSessionStore backends, key encoding, and lock management."""

import sqlite3
from types import SimpleNamespace
from typing import Any, cast

import anyio
import pytest

from vertebra.agent import (
    AgentMessage,
    AlchemySessionStore,
    KVSessionStore,
    MemorySessionStore,
    ObjectStoreSessionStore,
    SQLSpecSessionStore,
)
from vertebra.framework.security import KVSessionStore as SecurityKVSessionStore
from vertebra.framework.stores import KeyValueStore


@pytest.mark.anyio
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

    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE vertebra_agent_sessions ("
        "owner VARCHAR, session_id VARCHAR, messages TEXT, updated_at TIMESTAMP, "
        "PRIMARY KEY (owner, session_id))"
    )

    class AsyncSQLiteDriver:
        def __init__(self, db: sqlite3.Connection) -> None:
            self.db = db

        async def execute(self, query: str, params: dict[str, Any]) -> Any:
            cur = self.db.execute(query, params)
            return SimpleNamespace(rows_affected=cur.rowcount)

        async def select_one_or_none(self, query: str, params: dict[str, Any]) -> dict[str, Any] | None:
            cur = self.db.execute(query, params)
            row = cur.fetchone()
            if row is None:
                return None
            columns = [col[0] for col in cur.description]
            return dict(zip(columns, row, strict=True))

    sql_store = SQLSpecSessionStore(cast("Any", AsyncSQLiteDriver(conn)))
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
                return SimpleNamespace(fetchone=lambda: (val,) if val else None)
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


@pytest.mark.anyio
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
            await anyio.sleep(0.005)
            active -= 1
            completed += 1
        async with store.lock("owner-2", f"sess-{idx}"):
            await anyio.sleep(0)

    async with anyio.create_task_group() as tg:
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


@pytest.mark.anyio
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
    assert agent_store.__module__ == "vertebra.agent.sessions"
    assert security_store.__module__ == "vertebra.framework.security.sessions"
