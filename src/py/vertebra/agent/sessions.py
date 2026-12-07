"""Pluggable AgentSessionStore implementations across memory, cache, SQL, and object storage.

This module provides the owner-scoped AgentSessionStore protocol and 5 production backends:
MemorySessionStore, CacheSessionStore, SQLSpecSessionStore, AlchemySessionStore, and
ObjectStoreSessionStore, serializing conversation history via vertebra.utils.serializers.
"""

from __future__ import annotations

import logging
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable
from urllib.parse import quote

import anyio
import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core._validation import require_positive_finite, require_positive_int
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase

    from vertebra.storage import AsyncObjectStore

__all__ = [
    "ANONYMOUS_OWNER",
    "AgentSessionStore",
    "AlchemySessionStore",
    "CacheSessionStore",
    "MemorySessionStore",
    "ObjectStoreSessionStore",
    "SQLSpecSessionStore",
]

ANONYMOUS_OWNER = "anonymous"
_logger = logging.getLogger(__name__)


@runtime_checkable
class AgentSessionStore(Protocol):
    """Protocol for owner-scoped agent session persistence."""

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation history for an owner and session identifier."""
        ...

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Persist conversation history for an owner and session identifier."""
        ...

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete conversation history for an owner and session identifier."""
        ...

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Return an async context manager acquiring a mutual exclusion lock on session."""
        ...


class MemorySessionStore:
    """Process-local monotonic-TTL LRU OrderedDict session store with per-session locking."""

    def __init__(self, max_sessions: int = 1024, ttl_seconds: float = 3600.0) -> None:
        self.max_sessions = require_positive_int(max_sessions, "max_sessions")
        self.ttl_seconds = require_positive_finite(ttl_seconds, "ttl_seconds")
        self._sessions: OrderedDict[tuple[str, str], tuple[float, bytes]] = OrderedDict()
        self._locks = _LockManager()
        self._store_lock = anyio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load and deserialize conversation history for owner and session."""
        key = (owner, session_id)
        now = time.monotonic()
        async with self._store_lock:
            entry = self._sessions.get(key)
            if entry is None:
                return None
            expiry, data = entry
            if now >= expiry:
                self._sessions.pop(key, None)
                return None
            self._sessions.move_to_end(key)
        raw_list = decode_json(data)
        return [msgspec.convert(item, AgentMessage) for item in raw_list]

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Serialize and save conversation history with monotonic TTL."""
        key = (owner, session_id)
        now = time.monotonic()
        expiry = now + self.ttl_seconds
        data = encode_json_bytes(messages)
        async with self._store_lock:
            if key in self._sessions:
                self._sessions.pop(key)
            elif len(self._sessions) >= self.max_sessions:
                self._sessions.popitem(last=False)
            self._sessions[key] = (expiry, data)

    async def delete(self, owner: str, session_id: str) -> None:
        """Remove a session from memory."""
        key = (owner, session_id)
        async with self._store_lock:
            self._sessions.pop(key, None)


class CacheSessionStore:
    """Session store backed by MemoryStore or any Litestar Store implementation."""

    def __init__(
        self,
        store: Any,
        *,
        ttl_seconds: int = 3600,
        key_prefix: str = "vertebra:agent:session",
    ) -> None:
        self.store = store
        self.ttl_seconds = require_positive_int(ttl_seconds, "ttl_seconds")
        self.key_prefix = key_prefix
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation history from the backing cache store."""
        key = self._format_key(owner, session_id)
        val = await self.store.get(key)
        if val is None:
            return None
        raw_list = decode_json(val)
        return [msgspec.convert(item, AgentMessage) for item in raw_list]

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Store serialized conversation history with configured expiration."""
        key = self._format_key(owner, session_id)
        data = encode_json_bytes(messages)
        await self.store.set(key, data, expires_in=self.ttl_seconds)

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete session key from the cache store."""
        key = self._format_key(owner, session_id)
        await self.store.delete(key)

    def _format_key(self, owner: str, session_id: str) -> str:
        return f"{self.key_prefix}:{quote(owner, safe='')}:{quote(session_id, safe='')}"


class SQLSpecSessionStore:
    """Session store persisting conversation history via an async SQLSpec driver."""

    def __init__(
        self,
        driver: AsyncDriverAdapterBase,
        *,
        table_name: str = "vertebra_agent_sessions",
    ) -> None:
        """Initialize a SQLSpec-backed session store.

        Args:
            driver: Async SQLSpec driver adapter implementing ``execute`` and ``select_one_or_none``.
            table_name: Validated SQL table name storing session rows.
        """
        self.driver = driver
        self.table_name = validate_identifier(table_name, "table_name")
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load session messages from the configured SQL table."""
        query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        params = {"owner": owner, "session_id": session_id}
        row = await self.driver.select_one_or_none(query, params)
        if row is None:
            return None
        data = row.get("messages")
        if data is None:
            return None
        raw_list = decode_json(data)
        return [msgspec.convert(item, AgentMessage) for item in raw_list]

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Upsert conversation history in the configured SQL table."""
        serialized = encode_json_bytes(messages).decode("utf-8")
        now_iso = datetime.now(UTC).isoformat()

        update_query = (
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id"
        )
        params = {
            "owner": owner,
            "session_id": session_id,
            "messages": serialized,
            "updated_at": now_iso,
        }
        result = await self.driver.execute(update_query, params)
        if result.rows_affected <= 0:
            insert_query = (
                f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
                f"VALUES (:owner, :session_id, :messages, :updated_at)"
            )
            try:
                await self.driver.execute(insert_query, params)
            except Exception:
                _logger.debug("SQLSpec session insert failed; falling back to update", exc_info=True)
                await self.driver.execute(update_query, params)

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete the session row from the configured SQL table."""
        query = f"DELETE FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        params = {"owner": owner, "session_id": session_id}
        await self.driver.execute(query, params)


class AlchemySessionStore:
    """Session store persisting session rows via an SQLAlchemy async session factory."""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        table_name: str = "vertebra_agent_sessions",
    ) -> None:
        self.session_factory = session_factory
        self.table_name = validate_identifier(table_name, "table_name")
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation messages using SQLAlchemy async session."""
        query = _sql_text(f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        params = {"owner": owner, "session_id": session_id}

        async with self.session_factory() as session:
            result = await session.execute(query, params)
            row = result.fetchone()
            if row is None:
                return None
            data = row[0]
            if data is None:
                return None
            raw_list = decode_json(data)
            return [msgspec.convert(item, AgentMessage) for item in raw_list]

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Upsert conversation messages using SQLAlchemy async session."""
        serialized = encode_json_bytes(messages).decode("utf-8")
        now_iso = datetime.now(UTC).isoformat()
        params = {
            "owner": owner,
            "session_id": session_id,
            "messages": serialized,
            "updated_at": now_iso,
        }

        update_query = _sql_text(
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id"
        )
        insert_query = _sql_text(
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            f"VALUES (:owner, :session_id, :messages, :updated_at)"
        )

        async with self.session_factory() as session:
            result = await session.execute(update_query, params)
            if result.rowcount == 0:
                try:
                    await session.execute(insert_query, params)
                except Exception:
                    _logger.debug("SQLAlchemy session insert failed; falling back to update", exc_info=True)
                    await session.execute(update_query, params)
            await session.commit()

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete conversation row using SQLAlchemy async session."""
        query = _sql_text(f"DELETE FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        params = {"owner": owner, "session_id": session_id}

        async with self.session_factory() as session:
            await session.execute(query, params)
            await session.commit()


class ObjectStoreSessionStore:
    """Session store persisting session objects via an ``AsyncObjectStore``."""

    def __init__(
        self,
        bucket_store: AsyncObjectStore,
        *,
        prefix: str = "agent-sessions/",
    ) -> None:
        """Initialize an object-storage-backed session store.

        Args:
            bucket_store: Async object store implementing ``get``, ``put``, and ``delete``.
            prefix: Object key prefix prepended to serialized session paths.
        """
        self.bucket_store = bucket_store
        self.prefix = prefix
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load session messages from object storage, returning ``None`` when absent."""
        path = self._format_path(owner, session_id)
        try:
            val = await self.bucket_store.get(path)
        except FileNotFoundError:
            return None
        raw_list = decode_json(val)
        return [msgspec.convert(item, AgentMessage) for item in raw_list]

    async def save(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Write serialized session messages to object storage."""
        path = self._format_path(owner, session_id)
        data = encode_json_bytes(messages)
        await self.bucket_store.put(path, data)

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete the session object from object storage."""
        path = self._format_path(owner, session_id)
        await self.bucket_store.delete(path)

    def _format_path(self, owner: str, session_id: str) -> str:
        return f"{self.prefix}{quote(owner, safe='')}/{quote(session_id, safe='')}.json"


class _LockEntry:
    """Reference-counted per-session lock entry."""

    __slots__ = ("lock", "waiters")

    def __init__(self) -> None:
        self.lock = anyio.Lock()
        self.waiters = 0


class _LockManager:
    """Manages per-session async mutual exclusion locks with refcounted idle eviction."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], _LockEntry] = {}
        self._meta_lock = anyio.Lock()

    @asynccontextmanager
    async def acquire(self, owner: str, session_id: str) -> AsyncGenerator[None]:
        """Acquire the lock for a specific (owner, session_id) pair and evict when idle."""
        key = (owner, session_id)
        async with self._meta_lock:
            entry = self._entries.get(key)
            if entry is None:
                entry = _LockEntry()
                self._entries[key] = entry
            entry.waiters += 1
        try:
            async with entry.lock:
                yield
        finally:
            with anyio.CancelScope(shield=True):
                async with self._meta_lock:
                    entry.waiters -= 1
                    if entry.waiters <= 0 and self._entries.get(key) is entry:
                        del self._entries[key]


def _sql_text(statement: str) -> Any:
    """Safely build a SQLAlchemy text clause if sqlalchemy is installed, else return statement."""
    sa = import_optional("sqlalchemy")
    if sa is not None and hasattr(sa, "text"):
        return sa.text(statement)
    return statement
