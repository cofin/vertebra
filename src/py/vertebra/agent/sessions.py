"""Pluggable AgentSessionStore implementations across memory, cache, SQL, and object storage.

This module provides the owner-scoped AgentSessionStore and ScopedSessionStore protocols,
BufferedSessionStore write-behind batching, and 5 production backends: MemorySessionStore,
KVSessionStore, SQLSpecSessionStore, AlchemySessionStore, and ObjectStoreSessionStore.
"""

import inspect
import logging
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable
from urllib.parse import quote

import anyio
import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.typing import PreconditionError, UnsupportedBackendError, VertebraError
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase

    from vertebra.storage import AsyncObjectStore

__all__ = [
    "ANONYMOUS_OWNER",
    "APP_STATE_PREFIX",
    "TEMP_STATE_PREFIX",
    "USER_STATE_PREFIX",
    "AgentSessionStore",
    "AlchemySessionStore",
    "BufferedSessionStore",
    "KVSessionStore",
    "MemorySessionStore",
    "ObjectStoreSessionStore",
    "SQLSpecSessionStore",
    "ScopedSessionStore",
    "SessionRevisionConflictError",
]

ANONYMOUS_OWNER = "anonymous"
APP_STATE_PREFIX = "app:"
USER_STATE_PREFIX = "user:"
TEMP_STATE_PREFIX = "temp:"

_ENVELOPE_VERSION = 2
_CAS_MAX_ATTEMPTS = 8
_SQL_SCOPE_OWNER_PREFIX = "__scope__:"
_SQL_APP_OWNER = ""
_SQL_APP_SESSION_ID = "__scope__:app"
_SQL_USER_SESSION_ID = "__scope__:user"
_logger = logging.getLogger(__name__)


class SessionRevisionConflictError(VertebraError, RuntimeError):
    """Raised when an optimistic session write observes a stale revision."""

    def __init__(
        self,
        owner: str,
        session_id: str,
        expected_revision: int,
        actual_revision: int,
    ) -> None:
        self.owner = owner
        self.session_id = session_id
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        msg = (
            f"Session revision conflict for owner={owner!r}, session_id={session_id!r}: "
            f"expected revision {expected_revision}, actual revision {actual_revision}"
        )
        super().__init__(msg)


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


@runtime_checkable
class ScopedSessionStore(AgentSessionStore, Protocol):
    """Extended session store supporting scoped state, optimistic revisions, and rewind."""

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Persist conversation history with optional optimistic revision checking."""
        ...

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current monotonic revision number for a session, or 0 if absent."""
        ...

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Load merged app, user, and session-local state as a fresh dictionary."""
        ...

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping invocation-local temp keys."""
        ...

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate session history to ``to_index`` messages and return the retained slice."""
        ...


def _encode_envelope(
    messages: Sequence[AgentMessage],
    revision: int,
    state: Mapping[str, Any],
) -> bytes:
    """Encode messages, monotonic revision, and session-local state into a v2 JSON envelope."""
    return encode_json_bytes(
        {
            "__v": _ENVELOPE_VERSION,
            "revision": revision,
            "messages": list(messages),
            "state": dict(state),
        }
    )


def _decode_envelope(raw: bytes | str) -> tuple[list[AgentMessage], int, dict[str, Any]]:
    """Decode either a legacy JSON message array or a v2 session envelope."""
    payload = decode_json(raw)
    if isinstance(payload, list):
        return [msgspec.convert(item, AgentMessage) for item in payload], 1, {}
    if isinstance(payload, dict) and payload.get("__v") == _ENVELOPE_VERSION:
        raw_messages = payload.get("messages")
        messages = (
            [msgspec.convert(item, AgentMessage) for item in raw_messages] if isinstance(raw_messages, list) else []
        )
        raw_revision = payload.get("revision", 1)
        revision = raw_revision if isinstance(raw_revision, int) and not isinstance(raw_revision, bool) else 1
        raw_state = payload.get("state")
        state = dict(raw_state) if isinstance(raw_state, dict) else {}
        return messages, revision, state
    msg = "Unsupported session payload format"
    raise ValueError(msg)


def _encode_scope_state(state: Mapping[str, Any]) -> bytes:
    """Encode scoped state dictionary as a v2 scope JSON payload."""
    return encode_json_bytes({"__v": _ENVELOPE_VERSION, "state": dict(state)})


def _decode_scope_state(raw: bytes | str) -> dict[str, Any]:
    """Decode a v2 scope JSON payload into a plain dictionary."""
    payload = decode_json(raw)
    if isinstance(payload, dict):
        inner = payload.get("state") if "__v" in payload else payload
        if isinstance(inner, dict):
            return dict(inner)
    return {}


def _partition_state(state: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Split state updates into app, user, and session dictionaries while dropping temp keys."""
    app_updates: dict[str, Any] = {}
    user_updates: dict[str, Any] = {}
    session_updates: dict[str, Any] = {}
    for key, value in state.items():
        if key.startswith(TEMP_STATE_PREFIX):
            continue
        if key.startswith(APP_STATE_PREFIX):
            app_updates[key] = value
        elif key.startswith(USER_STATE_PREFIX):
            user_updates[key] = value
        else:
            session_updates[key] = value
    return app_updates, user_updates, session_updates


def _validate_rewind_index(to_index: Any, length: int) -> None:
    """Validate that ``to_index`` is a non-boolean integer within ``[0, length]``."""
    if isinstance(to_index, bool) or not isinstance(to_index, int) or to_index < 0 or to_index > length:
        msg = f"Invalid rewind index {to_index!r} for session history of length {length}"
        raise ValueError(msg)


def _validate_sql_owner(owner: Any) -> None:
    """Reject empty owners and internal ``__scope__:`` prefixes at public SQL entry points."""
    if not isinstance(owner, str) or not owner or owner.startswith(_SQL_SCOPE_OWNER_PREFIX):
        msg = (
            f"Invalid SQL session owner {owner!r}: "
            f"must be non-empty and must not start with {_SQL_SCOPE_OWNER_PREFIX!r}"
        )
        raise ValueError(msg)


def _sql_user_owner(owner: str) -> str:
    """Format the internal SQL row owner identifier for user-scoped state."""
    return f"{_SQL_SCOPE_OWNER_PREFIX}user:{quote(owner, safe='')}"


def _is_absent_session(messages: Sequence[AgentMessage], revision: int) -> bool:
    """Return True when a stored envelope only holds state before any messages were saved."""
    return revision == 0 and not messages


class MemorySessionStore:
    """Process-local monotonic-TTL LRU OrderedDict session store with per-session locking."""

    def __init__(
        self,
        max_sessions: int = 1024,
        ttl_seconds: float = 3600.0,
        *,
        distributed: bool = False,
    ) -> None:
        if distributed:
            msg = "MemorySessionStore is process-local and cannot guarantee distributed atomic comparison"
            raise UnsupportedBackendError(msg)
        self.max_sessions = require_positive_int(max_sessions, "max_sessions")
        self.ttl_seconds = require_positive_finite(ttl_seconds, "ttl_seconds")
        self._sessions: OrderedDict[tuple[str, str], tuple[float, bytes]] = OrderedDict()
        self._app_state: dict[str, Any] = {}
        self._user_state: dict[str, dict[str, Any]] = {}
        self._locks = _LockManager()
        self._store_lock = anyio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    def _read_unlocked(
        self, owner: str, session_id: str, now: float
    ) -> tuple[list[AgentMessage], int, dict[str, Any], bool]:
        key = (owner, session_id)
        entry = self._sessions.get(key)
        if entry is None:
            return [], 0, {}, False
        expiry, data = entry
        if now >= expiry:
            self._sessions.pop(key, None)
            return [], 0, {}, False
        self._sessions.move_to_end(key)
        messages, revision, state = _decode_envelope(data)
        return messages, revision, state, True

    def _write_unlocked(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        revision: int,
        state: Mapping[str, Any],
        now: float,
    ) -> None:
        key = (owner, session_id)
        expiry = now + self.ttl_seconds
        data = _encode_envelope(messages, revision, state)
        if key in self._sessions:
            self._sessions.pop(key)
        elif len(self._sessions) >= self.max_sessions:
            self._sessions.popitem(last=False)
        self._sessions[key] = (expiry, data)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load and deserialize conversation history for owner and session."""
        now = time.monotonic()
        async with self._store_lock:
            messages, revision, _, found = self._read_unlocked(owner, session_id, now)
        if not found or _is_absent_session(messages, revision):
            return None
        return messages

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Serialize and save conversation history with monotonic TTL and optional revision check."""
        now = time.monotonic()
        async with self._store_lock:
            _, current_revision, existing_state, _ = self._read_unlocked(owner, session_id, now)
            if expected_revision is not None and current_revision != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_revision)
            self._write_unlocked(owner, session_id, messages, current_revision + 1, existing_state, now)

    async def delete(self, owner: str, session_id: str) -> None:
        """Remove a session from memory while leaving app and user scopes intact."""
        key = (owner, session_id)
        async with self._store_lock:
            self._sessions.pop(key, None)

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current session revision or 0 if absent or expired."""
        now = time.monotonic()
        async with self._store_lock:
            _, revision, _, found = self._read_unlocked(owner, session_id, now)
        return revision if found else 0

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        now = time.monotonic()
        async with self._store_lock:
            _, _, session_state, _ = self._read_unlocked(owner, session_id, now)
            app_state = dict(self._app_state)
            user_state = dict(self._user_state.get(owner, ()))
        return {**app_state, **user_state, **session_state}

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = _partition_state(state)
        now = time.monotonic()
        async with self._store_lock:
            if app_updates:
                self._app_state.update(app_updates)
            if user_updates:
                self._user_state.setdefault(owner, {}).update(user_updates)
            if session_updates:
                messages, revision, existing_state, _ = self._read_unlocked(owner, session_id, now)
                merged_session = {**existing_state, **session_updates}
                self._write_unlocked(owner, session_id, messages, revision, merged_session, now)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate conversation history to ``to_index`` messages under the session lock."""
        async with self.lock(owner_id, session_id):
            now = time.monotonic()
            async with self._store_lock:
                messages, revision, existing_state, found = self._read_unlocked(owner_id, session_id, now)
                if not found or _is_absent_session(messages, revision):
                    raise KeyError(session_id)
                _validate_rewind_index(to_index, len(messages))
                truncated = list(messages[:to_index])
                self._write_unlocked(owner_id, session_id, truncated, revision + 1, existing_state, now)
                return list(truncated)


def _kv_supports_atomic_cas(store: Any) -> bool:
    """Return True when a KV store exposes an atomic compare-and-set primitive."""
    return callable(getattr(store, "compare_and_set", None)) or callable(getattr(store, "set_if_match", None))


class KVSessionStore:
    """Session store backed by KeyValueStore or any Litestar Store implementation."""

    def __init__(
        self,
        store: Any,
        *,
        ttl_seconds: int = 3600,
        key_prefix: str = "vertebra:agent:session",
        distributed: bool = False,
    ) -> None:
        if distributed and not _kv_supports_atomic_cas(store):
            msg = f"{type(store).__name__} cannot guarantee atomic conditional comparison in distributed mode"
            raise UnsupportedBackendError(msg)
        self.store = store
        self.ttl_seconds = require_positive_int(ttl_seconds, "ttl_seconds")
        self.key_prefix = key_prefix
        self.distributed = distributed
        self._locks = _LockManager()
        self._write_lock = anyio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation history from the backing cache store."""
        key = self._format_key(owner, session_id)
        val = await self.store.get(key)
        if val is None:
            return None
        messages, revision, _ = _decode_envelope(val)
        if _is_absent_session(messages, revision):
            return None
        return messages

    async def _write_kv_session(
        self,
        owner: str,
        session_id: str,
        *,
        messages: Sequence[AgentMessage] | None = None,
        expected_revision: int | None = None,
        state_updates: Mapping[str, Any] | None = None,
        rewind_to: int | None = None,
    ) -> list[AgentMessage] | None:
        key = self._format_key(owner, session_id)
        if self.distributed:
            cas_fn: Any = getattr(self.store, "compare_and_set", None) or getattr(self.store, "set_if_match", None)
            if not callable(cas_fn):
                msg = f"{type(self.store).__name__} cannot guarantee atomic conditional comparison"
                raise UnsupportedBackendError(msg)
            attempts = 1 if expected_revision is not None or rewind_to is not None else _CAS_MAX_ATTEMPTS
            for _ in range(attempts):
                raw_existing = await self.store.get(key)
                if raw_existing is None:
                    current_msgs: list[AgentMessage] = []
                    current_rev = 0
                    current_state: dict[str, Any] = {}
                else:
                    current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
                if expected_revision is not None and current_rev != expected_revision:
                    raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
                if rewind_to is not None:
                    if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                        raise KeyError(session_id)
                    _validate_rewind_index(rewind_to, len(current_msgs))
                    next_msgs: list[AgentMessage] = list(current_msgs[:rewind_to])
                    next_rev = current_rev + 1
                    next_state = current_state
                elif messages is not None:
                    next_msgs = list(messages)
                    next_rev = current_rev + 1
                    next_state = current_state
                else:
                    next_msgs = current_msgs
                    next_rev = current_rev
                    next_state = {**current_state, **(state_updates or {})}
                payload = _encode_envelope(next_msgs, next_rev, next_state)
                if raw_existing is None and callable(getattr(self.store, "set_if_absent", None)):
                    claimed = await self.store.set_if_absent(key, payload, expires_in=self.ttl_seconds)
                    if claimed:
                        return list(next_msgs) if rewind_to is not None else None
                else:
                    cas_result: Any = cas_fn(key, raw_existing, payload, expires_in=self.ttl_seconds)
                    swapped = await cas_result
                    if swapped:
                        return list(next_msgs) if rewind_to is not None else None
                if expected_revision is not None or rewind_to is not None:
                    latest = await self.store.get(key)
                    actual_rev = _decode_envelope(latest)[1] if latest is not None else 0
                    target_rev = expected_revision if expected_revision is not None else current_rev
                    raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
            msg = f"Failed to commit KV session CAS for ({owner!r}, {session_id!r})"
            raise RuntimeError(msg)

        async with self._write_lock:
            raw_existing = await self.store.get(key)
            if raw_existing is None:
                current_msgs = []
                current_rev = 0
                current_state = {}
            else:
                current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                    raise KeyError(session_id)
                _validate_rewind_index(rewind_to, len(current_msgs))
                next_msgs = list(current_msgs[:rewind_to])
                next_rev = current_rev + 1
                next_state = current_state
            elif messages is not None:
                next_msgs = list(messages)
                next_rev = current_rev + 1
                next_state = current_state
            else:
                next_msgs = current_msgs
                next_rev = current_rev
                next_state = {**current_state, **(state_updates or {})}
            payload = _encode_envelope(next_msgs, next_rev, next_state)
            if raw_existing is None and expected_revision == 0 and callable(getattr(self.store, "set_if_absent", None)):
                claimed = await self.store.set_if_absent(key, payload, expires_in=self.ttl_seconds)
                if not claimed:
                    latest = await self.store.get(key)
                    actual_rev = _decode_envelope(latest)[1] if latest is not None else 0
                    raise SessionRevisionConflictError(owner, session_id, 0, actual_rev)
            else:
                await self.store.set(key, payload, expires_in=self.ttl_seconds)
            return list(next_msgs) if rewind_to is not None else None

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Store serialized conversation history with configured expiration and revision check."""
        await self._write_kv_session(
            owner,
            session_id,
            messages=messages,
            expected_revision=expected_revision,
        )

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete session key from the cache store."""
        key = self._format_key(owner, session_id)
        await self.store.delete(key)

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        key = self._format_key(owner, session_id)
        val = await self.store.get(key)
        if val is None:
            return 0
        _, revision, _ = _decode_envelope(val)
        return revision

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        app_raw = await self.store.get(self._format_app_state_key())
        user_raw = await self.store.get(self._format_user_state_key(owner))
        session_raw = await self.store.get(self._format_key(owner, session_id))
        app_state = _decode_scope_state(app_raw) if app_raw is not None else {}
        user_state = _decode_scope_state(user_raw) if user_raw is not None else {}
        session_state = _decode_envelope(session_raw)[2] if session_raw is not None else {}
        return {**app_state, **user_state, **session_state}

    async def _merge_kv_scope_state(self, key: str, updates: Mapping[str, Any]) -> None:
        async with self._write_lock:
            raw = await self.store.get(key)
            existing = _decode_scope_state(raw) if raw is not None else {}
            merged = {**existing, **updates}
            await self.store.set(key, _encode_scope_state(merged), expires_in=self.ttl_seconds)

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = _partition_state(state)
        if app_updates:
            await self._merge_kv_scope_state(self._format_app_state_key(), app_updates)
        if user_updates:
            await self._merge_kv_scope_state(self._format_user_state_key(owner), user_updates)
        if session_updates:
            await self._write_kv_session(owner, session_id, state_updates=session_updates)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate conversation history to ``to_index`` messages under the session lock."""
        async with self.lock(owner_id, session_id):
            result = await self._write_kv_session(owner_id, session_id, rewind_to=to_index)
        return result if result is not None else []

    def _format_key(self, owner: str, session_id: str) -> str:
        return f"{self.key_prefix}:{quote(owner, safe='')}:{quote(session_id, safe='')}"

    def _format_app_state_key(self) -> str:
        return f"{self.key_prefix}:scope:app:state"

    def _format_user_state_key(self, owner: str) -> str:
        return f"{self.key_prefix}:scope:user:{quote(owner, safe='')}"


class SQLSpecSessionStore:
    """Session store persisting conversation history via an async SQLSpec driver."""

    def __init__(
        self,
        driver: "AsyncDriverAdapterBase",
        *,
        table_name: str = "vertebra_agent_sessions",
        distributed: bool = False,
    ) -> None:
        """Initialize a SQLSpec-backed session store.

        Args:
            driver: Async SQLSpec driver adapter implementing ``execute`` and ``select_one_or_none``.
            table_name: Validated SQL table name storing session rows.
            distributed: Accepted for interface parity; SQL updates always use atomic payload comparison.
        """
        self.driver = driver
        self.table_name = validate_identifier(table_name, "table_name")
        self.distributed = distributed
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        _validate_sql_owner(owner)
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load session messages from the configured SQL table."""
        _validate_sql_owner(owner)
        query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        row = await self.driver.select_one_or_none(query, {"owner": owner, "session_id": session_id})
        if row is None:
            return None
        data = row.get("messages")
        if data is None:
            return None
        messages, revision, _ = _decode_envelope(data)
        if _is_absent_session(messages, revision):
            return None
        return messages

    async def _write_sql_session(
        self,
        owner: str,
        session_id: str,
        *,
        messages: Sequence[AgentMessage] | None = None,
        expected_revision: int | None = None,
        state_updates: Mapping[str, Any] | None = None,
        rewind_to: int | None = None,
    ) -> list[AgentMessage] | None:
        select_query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        update_query = (
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id AND messages = :expected_messages"
        )
        insert_query = (
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            f"VALUES (:owner, :session_id, :messages, :updated_at)"
        )
        attempts = 1 if expected_revision is not None or rewind_to is not None else _CAS_MAX_ATTEMPTS
        for _ in range(attempts):
            row = await self.driver.select_one_or_none(select_query, {"owner": owner, "session_id": session_id})
            raw_existing = row.get("messages") if row is not None else None
            if raw_existing is None:
                current_msgs: list[AgentMessage] = []
                current_rev = 0
                current_state: dict[str, Any] = {}
            else:
                current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                    raise KeyError(session_id)
                _validate_rewind_index(rewind_to, len(current_msgs))
                next_msgs: list[AgentMessage] = list(current_msgs[:rewind_to])
                next_rev = current_rev + 1
                next_state = current_state
            elif messages is not None:
                next_msgs = list(messages)
                next_rev = current_rev + 1
                next_state = current_state
            else:
                next_msgs = current_msgs
                next_rev = current_rev
                next_state = {**current_state, **(state_updates or {})}
            serialized = _encode_envelope(next_msgs, next_rev, next_state).decode("utf-8")
            now_iso = datetime.now(UTC).isoformat()
            if raw_existing is None:
                insert_params = {
                    "owner": owner,
                    "session_id": session_id,
                    "messages": serialized,
                    "updated_at": now_iso,
                }
                try:
                    await self.driver.execute(insert_query, insert_params)
                except Exception as exc:
                    _logger.debug("SQLSpec session insert failed; checking concurrent row", exc_info=True)
                    after_row = await self.driver.select_one_or_none(
                        select_query,
                        {"owner": owner, "session_id": session_id},
                    )
                    after_raw = after_row.get("messages") if after_row is not None else None
                    if after_raw is None:
                        raise exc
                    if expected_revision is not None:
                        actual_rev = _decode_envelope(after_raw)[1]
                        raise SessionRevisionConflictError(owner, session_id, expected_revision, actual_rev) from exc
                    continue
                return list(next_msgs) if rewind_to is not None else None
            update_params = {
                "owner": owner,
                "session_id": session_id,
                "messages": serialized,
                "updated_at": now_iso,
                "expected_messages": raw_existing,
            }
            result = await self.driver.execute(update_query, update_params)
            if result.rows_affected > 0:
                return list(next_msgs) if rewind_to is not None else None
            if expected_revision is not None or rewind_to is not None:
                after_row = await self.driver.select_one_or_none(
                    select_query,
                    {"owner": owner, "session_id": session_id},
                )
                after_raw = after_row.get("messages") if after_row is not None else None
                actual_rev = _decode_envelope(after_raw)[1] if after_raw is not None else 0
                target_rev = expected_revision if expected_revision is not None else current_rev
                raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
        msg = f"SQLSpec session CAS exhausted retries for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Upsert conversation history in the configured SQL table with atomic revision check."""
        _validate_sql_owner(owner)
        await self._write_sql_session(
            owner,
            session_id,
            messages=messages,
            expected_revision=expected_revision,
        )

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete the session row from the configured SQL table."""
        _validate_sql_owner(owner)
        query = f"DELETE FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        await self.driver.execute(query, {"owner": owner, "session_id": session_id})

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        _validate_sql_owner(owner)
        query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        row = await self.driver.select_one_or_none(query, {"owner": owner, "session_id": session_id})
        if row is None:
            return 0
        data = row.get("messages")
        if data is None:
            return 0
        _, revision, _ = _decode_envelope(data)
        return revision

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        _validate_sql_owner(owner)
        query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        app_row = await self.driver.select_one_or_none(
            query,
            {"owner": _SQL_APP_OWNER, "session_id": _SQL_APP_SESSION_ID},
        )
        user_row = await self.driver.select_one_or_none(
            query,
            {"owner": _sql_user_owner(owner), "session_id": _SQL_USER_SESSION_ID},
        )
        session_row = await self.driver.select_one_or_none(query, {"owner": owner, "session_id": session_id})
        app_raw = app_row.get("messages") if app_row is not None else None
        user_raw = user_row.get("messages") if user_row is not None else None
        session_raw = session_row.get("messages") if session_row is not None else None
        app_state = _decode_scope_state(app_raw) if app_raw is not None else {}
        user_state = _decode_scope_state(user_raw) if user_raw is not None else {}
        session_state = _decode_envelope(session_raw)[2] if session_raw is not None else {}
        return {**app_state, **user_state, **session_state}

    async def _merge_sql_scope_state(self, scope_owner: str, scope_session_id: str, updates: Mapping[str, Any]) -> None:
        select_query = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        update_query = (
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id AND messages = :expected_messages"
        )
        insert_query = (
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            f"VALUES (:owner, :session_id, :messages, :updated_at)"
        )
        for _ in range(_CAS_MAX_ATTEMPTS):
            row = await self.driver.select_one_or_none(
                select_query,
                {"owner": scope_owner, "session_id": scope_session_id},
            )
            raw_existing = row.get("messages") if row is not None else None
            existing = _decode_scope_state(raw_existing) if raw_existing is not None else {}
            serialized = _encode_scope_state({**existing, **updates}).decode("utf-8")
            now_iso = datetime.now(UTC).isoformat()
            if raw_existing is None:
                try:
                    await self.driver.execute(
                        insert_query,
                        {
                            "owner": scope_owner,
                            "session_id": scope_session_id,
                            "messages": serialized,
                            "updated_at": now_iso,
                        },
                    )
                except Exception:
                    _logger.debug("SQLSpec scope insert failed; retrying CAS", exc_info=True)
                    continue
                return
            result = await self.driver.execute(
                update_query,
                {
                    "owner": scope_owner,
                    "session_id": scope_session_id,
                    "messages": serialized,
                    "updated_at": now_iso,
                    "expected_messages": raw_existing,
                },
            )
            if result.rows_affected > 0:
                return
        msg = f"SQLSpec scope CAS exhausted retries for ({scope_owner!r}, {scope_session_id!r})"
        raise RuntimeError(msg)

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        _validate_sql_owner(owner)
        app_updates, user_updates, session_updates = _partition_state(state)
        if app_updates:
            await self._merge_sql_scope_state(_SQL_APP_OWNER, _SQL_APP_SESSION_ID, app_updates)
        if user_updates:
            await self._merge_sql_scope_state(_sql_user_owner(owner), _SQL_USER_SESSION_ID, user_updates)
        if session_updates:
            await self._write_sql_session(owner, session_id, state_updates=session_updates)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate conversation history to ``to_index`` messages under the session lock."""
        _validate_sql_owner(owner_id)
        async with self.lock(owner_id, session_id):
            result = await self._write_sql_session(owner_id, session_id, rewind_to=to_index)
        return result if result is not None else []


class AlchemySessionStore:
    """Session store persisting session rows via an SQLAlchemy async session factory."""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        table_name: str = "vertebra_agent_sessions",
        distributed: bool = False,
    ) -> None:
        self.session_factory = session_factory
        self.table_name = validate_identifier(table_name, "table_name")
        self.distributed = distributed
        self._locks = _LockManager()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        _validate_sql_owner(owner)
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation messages using SQLAlchemy async session."""
        _validate_sql_owner(owner)
        query = _sql_text(f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        async with self.session_factory() as session:
            result = await session.execute(query, {"owner": owner, "session_id": session_id})
            row = result.fetchone()
            if row is None:
                return None
            data = row[0]
            if data is None:
                return None
            messages, revision, _ = _decode_envelope(data)
        if _is_absent_session(messages, revision):
            return None
        return messages

    async def _write_alchemy_session(
        self,
        owner: str,
        session_id: str,
        *,
        messages: Sequence[AgentMessage] | None = None,
        expected_revision: int | None = None,
        state_updates: Mapping[str, Any] | None = None,
        rewind_to: int | None = None,
    ) -> list[AgentMessage] | None:
        select_query = _sql_text(
            f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        )
        update_query = _sql_text(
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id AND messages = :expected_messages"
        )
        insert_query = _sql_text(
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            f"VALUES (:owner, :session_id, :messages, :updated_at)"
        )
        attempts = 1 if expected_revision is not None or rewind_to is not None else _CAS_MAX_ATTEMPTS
        for _ in range(attempts):
            async with self.session_factory() as session:
                res = await session.execute(select_query, {"owner": owner, "session_id": session_id})
                row = res.fetchone()
                raw_existing = row[0] if row is not None else None
                if raw_existing is None:
                    current_msgs: list[AgentMessage] = []
                    current_rev = 0
                    current_state: dict[str, Any] = {}
                else:
                    current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
                if expected_revision is not None and current_rev != expected_revision:
                    raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
                if rewind_to is not None:
                    if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                        raise KeyError(session_id)
                    _validate_rewind_index(rewind_to, len(current_msgs))
                    next_msgs: list[AgentMessage] = list(current_msgs[:rewind_to])
                    next_rev = current_rev + 1
                    next_state = current_state
                elif messages is not None:
                    next_msgs = list(messages)
                    next_rev = current_rev + 1
                    next_state = current_state
                else:
                    next_msgs = current_msgs
                    next_rev = current_rev
                    next_state = {**current_state, **(state_updates or {})}
                serialized = _encode_envelope(next_msgs, next_rev, next_state).decode("utf-8")
                now_iso = datetime.now(UTC).isoformat()
                if raw_existing is None:
                    try:
                        await session.execute(
                            insert_query,
                            {
                                "owner": owner,
                                "session_id": session_id,
                                "messages": serialized,
                                "updated_at": now_iso,
                            },
                        )
                        await session.commit()
                    except Exception as exc:
                        _logger.debug("SQLAlchemy session insert failed; checking concurrent row", exc_info=True)
                        await _rollback_session(session)
                        after_res = await session.execute(select_query, {"owner": owner, "session_id": session_id})
                        after_row = after_res.fetchone()
                        after_raw = after_row[0] if after_row is not None else None
                        if after_raw is None:
                            raise exc
                        if expected_revision is not None:
                            actual_rev = _decode_envelope(after_raw)[1]
                            raise SessionRevisionConflictError(
                                owner,
                                session_id,
                                expected_revision,
                                actual_rev,
                            ) from exc
                        continue
                    return list(next_msgs) if rewind_to is not None else None
                result = await session.execute(
                    update_query,
                    {
                        "owner": owner,
                        "session_id": session_id,
                        "messages": serialized,
                        "updated_at": now_iso,
                        "expected_messages": raw_existing,
                    },
                )
                if result.rowcount > 0:
                    await session.commit()
                    return list(next_msgs) if rewind_to is not None else None
                await _rollback_session(session)
                if expected_revision is not None or rewind_to is not None:
                    after_res = await session.execute(select_query, {"owner": owner, "session_id": session_id})
                    after_row = after_res.fetchone()
                    after_raw = after_row[0] if after_row is not None else None
                    actual_rev = _decode_envelope(after_raw)[1] if after_raw is not None else 0
                    target_rev = expected_revision if expected_revision is not None else current_rev
                    raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
        msg = f"SQLAlchemy session CAS exhausted retries for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Upsert conversation messages using SQLAlchemy async session with atomic revision check."""
        _validate_sql_owner(owner)
        await self._write_alchemy_session(
            owner,
            session_id,
            messages=messages,
            expected_revision=expected_revision,
        )

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete conversation row using SQLAlchemy async session."""
        _validate_sql_owner(owner)
        query = _sql_text(f"DELETE FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        async with self.session_factory() as session:
            await session.execute(query, {"owner": owner, "session_id": session_id})
            await session.commit()

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        _validate_sql_owner(owner)
        query = _sql_text(f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        async with self.session_factory() as session:
            result = await session.execute(query, {"owner": owner, "session_id": session_id})
            row = result.fetchone()
            if row is None or row[0] is None:
                return 0
            _, revision, _ = _decode_envelope(row[0])
            return revision

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        _validate_sql_owner(owner)
        query = _sql_text(f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id")
        async with self.session_factory() as session:
            app_res = await session.execute(query, {"owner": _SQL_APP_OWNER, "session_id": _SQL_APP_SESSION_ID})
            app_row = app_res.fetchone()
            user_res = await session.execute(
                query,
                {"owner": _sql_user_owner(owner), "session_id": _SQL_USER_SESSION_ID},
            )
            user_row = user_res.fetchone()
            session_res = await session.execute(query, {"owner": owner, "session_id": session_id})
            session_row = session_res.fetchone()
        app_raw = app_row[0] if app_row is not None else None
        user_raw = user_row[0] if user_row is not None else None
        session_raw = session_row[0] if session_row is not None else None
        app_state = _decode_scope_state(app_raw) if app_raw is not None else {}
        user_state = _decode_scope_state(user_raw) if user_raw is not None else {}
        session_state = _decode_envelope(session_raw)[2] if session_raw is not None else {}
        return {**app_state, **user_state, **session_state}

    async def _merge_alchemy_scope_state(
        self,
        scope_owner: str,
        scope_session_id: str,
        updates: Mapping[str, Any],
    ) -> None:
        select_query = _sql_text(
            f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        )
        update_query = _sql_text(
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            f"WHERE owner = :owner AND session_id = :session_id AND messages = :expected_messages"
        )
        insert_query = _sql_text(
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            f"VALUES (:owner, :session_id, :messages, :updated_at)"
        )
        for _ in range(_CAS_MAX_ATTEMPTS):
            async with self.session_factory() as session:
                res = await session.execute(select_query, {"owner": scope_owner, "session_id": scope_session_id})
                row = res.fetchone()
                raw_existing = row[0] if row is not None else None
                existing = _decode_scope_state(raw_existing) if raw_existing is not None else {}
                serialized = _encode_scope_state({**existing, **updates}).decode("utf-8")
                now_iso = datetime.now(UTC).isoformat()
                if raw_existing is None:
                    try:
                        await session.execute(
                            insert_query,
                            {
                                "owner": scope_owner,
                                "session_id": scope_session_id,
                                "messages": serialized,
                                "updated_at": now_iso,
                            },
                        )
                        await session.commit()
                    except Exception:
                        _logger.debug("SQLAlchemy scope insert failed; retrying CAS", exc_info=True)
                        await _rollback_session(session)
                        continue
                    return
                result = await session.execute(
                    update_query,
                    {
                        "owner": scope_owner,
                        "session_id": scope_session_id,
                        "messages": serialized,
                        "updated_at": now_iso,
                        "expected_messages": raw_existing,
                    },
                )
                if result.rowcount > 0:
                    await session.commit()
                    return
                await _rollback_session(session)
        msg = f"SQLAlchemy scope CAS exhausted retries for ({scope_owner!r}, {scope_session_id!r})"
        raise RuntimeError(msg)

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        _validate_sql_owner(owner)
        app_updates, user_updates, session_updates = _partition_state(state)
        if app_updates:
            await self._merge_alchemy_scope_state(_SQL_APP_OWNER, _SQL_APP_SESSION_ID, app_updates)
        if user_updates:
            await self._merge_alchemy_scope_state(_sql_user_owner(owner), _SQL_USER_SESSION_ID, user_updates)
        if session_updates:
            await self._write_alchemy_session(owner, session_id, state_updates=session_updates)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate conversation history to ``to_index`` messages under the session lock."""
        _validate_sql_owner(owner_id)
        async with self.lock(owner_id, session_id):
            result = await self._write_alchemy_session(owner_id, session_id, rewind_to=to_index)
        return result if result is not None else []


def _object_store_supports_cas(bucket_store: Any) -> bool:
    """Return True when an object store exposes ``head()`` and conditional ``put()`` parameters."""
    head_fn = getattr(bucket_store, "head", None)
    put_fn = getattr(bucket_store, "put", None)
    if not callable(head_fn) or not callable(put_fn):
        return False
    try:
        params = inspect.signature(put_fn).parameters
    except (TypeError, ValueError):
        return False
    return "if_not_exists" in params and "if_match" in params


class ObjectStoreSessionStore:
    """Session store persisting session objects via an ``AsyncObjectStore``."""

    def __init__(
        self,
        bucket_store: "AsyncObjectStore",
        *,
        prefix: str = "agent-sessions/",
        distributed: bool = False,
    ) -> None:
        """Initialize an object-storage-backed session store.

        Args:
            bucket_store: Async object store implementing ``get``, ``put``, and ``delete``.
            prefix: Object key prefix prepended to serialized session paths.
            distributed: When True, require conditional ``head`` and ``if_not_exists``/``if_match`` support.
        """
        supports_cas = _object_store_supports_cas(bucket_store)
        if distributed and not supports_cas:
            msg = f"{type(bucket_store).__name__} lacks head()/if_not_exists/if_match conditional ETag support"
            raise UnsupportedBackendError(msg)
        self.bucket_store = bucket_store
        self.prefix = prefix
        self.distributed = distributed
        self._supports_cas = supports_cas
        self._locks = _LockManager()
        self._write_lock = anyio.Lock()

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
        messages, revision, _ = _decode_envelope(val)
        if _is_absent_session(messages, revision):
            return None
        return messages

    async def _read_object_envelope(self, path: str) -> tuple[str | None, bytes | None]:
        if self._supports_cas:
            try:
                meta = await self.bucket_store.head(path)
                raw = await self.bucket_store.get(path)
            except FileNotFoundError:
                return None, None
            return meta.etag, raw
        try:
            raw = await self.bucket_store.get(path)
        except FileNotFoundError:
            return None, None
        return None, raw

    async def _read_revision_unlocked(self, path: str) -> int:
        try:
            raw = await self.bucket_store.get(path)
        except FileNotFoundError:
            return 0
        return _decode_envelope(raw)[1]

    async def _write_object_session(
        self,
        owner: str,
        session_id: str,
        *,
        messages: Sequence[AgentMessage] | None = None,
        expected_revision: int | None = None,
        state_updates: Mapping[str, Any] | None = None,
        rewind_to: int | None = None,
    ) -> list[AgentMessage] | None:
        path = self._format_path(owner, session_id)
        if not self._supports_cas:
            async with self._write_lock:
                _, raw_existing = await self._read_object_envelope(path)
                if raw_existing is None:
                    current_msgs: list[AgentMessage] = []
                    current_rev = 0
                    current_state: dict[str, Any] = {}
                else:
                    current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
                if expected_revision is not None and current_rev != expected_revision:
                    raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
                if rewind_to is not None:
                    if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                        raise KeyError(session_id)
                    _validate_rewind_index(rewind_to, len(current_msgs))
                    next_msgs: list[AgentMessage] = list(current_msgs[:rewind_to])
                    next_rev = current_rev + 1
                    next_state = current_state
                elif messages is not None:
                    next_msgs = list(messages)
                    next_rev = current_rev + 1
                    next_state = current_state
                else:
                    next_msgs = current_msgs
                    next_rev = current_rev
                    next_state = {**current_state, **(state_updates or {})}
                await self.bucket_store.put(path, _encode_envelope(next_msgs, next_rev, next_state))
                return list(next_msgs) if rewind_to is not None else None

        attempts = 1 if expected_revision is not None or rewind_to is not None else _CAS_MAX_ATTEMPTS
        for _ in range(attempts):
            etag, raw_existing = await self._read_object_envelope(path)
            if raw_existing is None:
                current_msgs = []
                current_rev = 0
                current_state = {}
            else:
                if etag is None and (expected_revision is not None or self.distributed):
                    msg = f"{type(self.bucket_store).__name__} returned no ETag for conditional object update"
                    raise UnsupportedBackendError(msg)
                current_msgs, current_rev, current_state = _decode_envelope(raw_existing)
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if raw_existing is None or _is_absent_session(current_msgs, current_rev):
                    raise KeyError(session_id)
                _validate_rewind_index(rewind_to, len(current_msgs))
                next_msgs = list(current_msgs[:rewind_to])
                next_rev = current_rev + 1
                next_state = current_state
            elif messages is not None:
                next_msgs = list(messages)
                next_rev = current_rev + 1
                next_state = current_state
            else:
                next_msgs = current_msgs
                next_rev = current_rev
                next_state = {**current_state, **(state_updates or {})}
            data = _encode_envelope(next_msgs, next_rev, next_state)
            if raw_existing is None:
                try:
                    await self.bucket_store.put(path, data, if_not_exists=True)
                except FileExistsError as exc:
                    if expected_revision is not None:
                        actual_rev = await self._read_revision_unlocked(path)
                        raise SessionRevisionConflictError(owner, session_id, expected_revision, actual_rev) from exc
                    continue
                return list(next_msgs) if rewind_to is not None else None
            if etag is None:
                await self.bucket_store.put(path, data)
                return list(next_msgs) if rewind_to is not None else None
            try:
                await self.bucket_store.put(path, data, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError) as exc:
                if expected_revision is not None or rewind_to is not None:
                    actual_rev = await self._read_revision_unlocked(path)
                    target_rev = expected_revision if expected_revision is not None else current_rev
                    raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev) from exc
                continue
            return list(next_msgs) if rewind_to is not None else None
        msg = f"ObjectStore session CAS exhausted retries for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Write serialized session messages to object storage with conditional ETag checking."""
        await self._write_object_session(
            owner,
            session_id,
            messages=messages,
            expected_revision=expected_revision,
        )

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete the session object from object storage."""
        path = self._format_path(owner, session_id)
        await self.bucket_store.delete(path)

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        return await self._read_revision_unlocked(self._format_path(owner, session_id))

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        app_state = await self._read_scope_state(self._format_app_state_path())
        user_state = await self._read_scope_state(self._format_user_state_path(owner))
        try:
            session_raw = await self.bucket_store.get(self._format_path(owner, session_id))
        except FileNotFoundError:
            session_state: dict[str, Any] = {}
        else:
            session_state = _decode_envelope(session_raw)[2]
        return {**app_state, **user_state, **session_state}

    async def _read_scope_state(self, path: str) -> dict[str, Any]:
        try:
            raw = await self.bucket_store.get(path)
        except FileNotFoundError:
            return {}
        return _decode_scope_state(raw)

    async def _merge_object_scope_state(self, path: str, updates: Mapping[str, Any]) -> None:
        if not self._supports_cas:
            async with self._write_lock:
                existing = await self._read_scope_state(path)
                await self.bucket_store.put(path, _encode_scope_state({**existing, **updates}))
            return
        for _ in range(_CAS_MAX_ATTEMPTS):
            etag, raw_existing = await self._read_object_envelope(path)
            existing = _decode_scope_state(raw_existing) if raw_existing is not None else {}
            data = _encode_scope_state({**existing, **updates})
            if raw_existing is None:
                try:
                    await self.bucket_store.put(path, data, if_not_exists=True)
                except FileExistsError:
                    continue
                return
            if etag is None:
                if self.distributed:
                    msg = f"{type(self.bucket_store).__name__} returned no ETag for conditional scope update"
                    raise UnsupportedBackendError(msg)
                await self.bucket_store.put(path, data)
                return
            try:
                await self.bucket_store.put(path, data, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError):
                continue
            return
        msg = f"ObjectStore scope CAS exhausted retries for {path!r}"
        raise RuntimeError(msg)

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = _partition_state(state)
        if app_updates:
            await self._merge_object_scope_state(self._format_app_state_path(), app_updates)
        if user_updates:
            await self._merge_object_scope_state(self._format_user_state_path(owner), user_updates)
        if session_updates:
            await self._write_object_session(owner, session_id, state_updates=session_updates)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Truncate conversation history to ``to_index`` messages under the session lock."""
        async with self.lock(owner_id, session_id):
            result = await self._write_object_session(owner_id, session_id, rewind_to=to_index)
        return result if result is not None else []

    def _format_path(self, owner: str, session_id: str) -> str:
        return f"{self.prefix}{quote(owner, safe='')}/{quote(session_id, safe='')}.json"

    def _format_app_state_path(self) -> str:
        return f"{self.prefix}_scopes/app/state.json"

    def _format_user_state_path(self, owner: str) -> str:
        return f"{self.prefix}_scopes/user/{quote(owner, safe='')}.json"


class _SessionBuffer:
    """Mutable in-memory write-behind buffer for one ``(owner, session_id)`` pair."""

    __slots__ = (
        "appended",
        "expected_revision",
        "has_expected_revision",
        "has_snapshot",
        "pending_events",
        "pending_state",
        "snapshot",
        "snapshot_gen",
        "state_gen",
    )

    def __init__(self) -> None:
        self.has_snapshot: bool = False
        self.snapshot: list[AgentMessage] | None = None
        self.snapshot_gen: int = 0
        self.appended: list[AgentMessage] = []
        self.has_expected_revision: bool = False
        self.expected_revision: int | None = None
        self.pending_state: dict[str, Any] = {}
        self.state_gen: int = 0
        self.pending_events: int = 0


class BufferedSessionStore:
    """Write-behind batching wrapper over any ``AgentSessionStore`` implementation."""

    def __init__(
        self,
        store: AgentSessionStore,
        *,
        max_attempts: int = 1,
        flush_threshold: int | None = None,
    ) -> None:
        self.store = store
        self.max_attempts = require_positive_int(max_attempts, "max_attempts")
        self.flush_threshold = (
            require_positive_int(flush_threshold, "flush_threshold") if flush_threshold is not None else None
        )
        self._buffers: dict[tuple[str, str], _SessionBuffer] = {}
        self._pending_app_state: dict[str, Any] = {}
        self._app_state_gen: int = 0
        self._pending_user_state: dict[str, dict[str, Any]] = {}
        self._user_state_gen: dict[str, int] = {}
        self._local_app_state: dict[str, Any] = {}
        self._local_user_state: dict[str, dict[str, Any]] = {}
        self._local_session_state: dict[tuple[str, str], dict[str, Any]] = {}
        self._buffer_lock = anyio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Delegate session mutual exclusion lock acquisition to the backing store."""
        return self.store.lock(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load messages with read-your-writes consistency without triggering a backing flush."""
        key = (owner, session_id)
        async with self._buffer_lock:
            buf = self._buffers.get(key)
            if buf is not None and buf.has_snapshot:
                return [*(buf.snapshot or ()), *buf.appended]
            appended = list(buf.appended) if buf is not None else []
        base = await self.store.load(owner, session_id)
        if not appended:
            return base
        return [*(base or ()), *appended]

    async def save(
        self,
        owner: str,
        session_id: str,
        messages: Sequence[AgentMessage],
        *,
        expected_revision: int | None = None,
    ) -> None:
        """Buffer a session snapshot without immediate persistence unless ``flush_threshold`` is met."""
        key = (owner, session_id)
        should_flush = False
        async with self._buffer_lock:
            buf = self._buffers.setdefault(key, _SessionBuffer())
            buf.snapshot = list(messages)
            buf.has_snapshot = True
            buf.appended.clear()
            buf.snapshot_gen += 1
            if expected_revision is not None:
                if not buf.has_expected_revision:
                    buf.has_expected_revision = True
                    buf.expected_revision = expected_revision
                elif buf.expected_revision is not None and expected_revision != buf.expected_revision + 1:
                    buf.expected_revision = expected_revision
            buf.pending_events += 1
            if self.flush_threshold is not None and buf.pending_events >= self.flush_threshold:
                should_flush = True
        if should_flush:
            await self.flush(session_id, owner=owner)

    async def append_events(self, owner: str, session_id: str, messages: Sequence[AgentMessage]) -> None:
        """Append incremental messages into the session write buffer and auto-flush on threshold."""
        if not messages:
            return
        key = (owner, session_id)
        should_flush = False
        async with self._buffer_lock:
            buf = self._buffers.setdefault(key, _SessionBuffer())
            buf.appended.extend(messages)
            buf.pending_events += len(messages)
            if self.flush_threshold is not None and buf.pending_events >= self.flush_threshold:
                should_flush = True
        if should_flush:
            await self.flush(session_id, owner=owner)

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the read-your-writes session revision including buffered pending writes."""
        key = (owner, session_id)
        async with self._buffer_lock:
            buf = self._buffers.get(key)
            has_dirty_msgs = buf is not None and (buf.has_snapshot or bool(buf.appended))
        if isinstance(self.store, ScopedSessionStore):
            base_rev = await self.store.get_revision(owner, session_id)
        else:
            base_rev = 1 if await self.store.load(owner, session_id) is not None else 0
        return base_rev + 1 if has_dirty_msgs else base_rev

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged scoped state combining backing state and un-flushed local buffers."""
        key = (owner, session_id)
        if isinstance(self.store, ScopedSessionStore):
            base_state = await self.store.load_state(owner, session_id)
        else:
            async with self._buffer_lock:
                base_state = {
                    **self._local_app_state,
                    **self._local_user_state.get(owner, {}),
                    **self._local_session_state.get(key, {}),
                }
        async with self._buffer_lock:
            buf = self._buffers.get(key)
            pending_session = dict(buf.pending_state) if buf is not None else {}
            pending_user = dict(self._pending_user_state.get(owner, {}))
            pending_app = dict(self._pending_app_state)
        return {**base_state, **pending_app, **pending_user, **pending_session}

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Buffer scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = _partition_state(state)
        key = (owner, session_id)
        async with self._buffer_lock:
            if app_updates:
                self._pending_app_state.update(app_updates)
                self._app_state_gen += 1
            if user_updates:
                self._pending_user_state.setdefault(owner, {}).update(user_updates)
                self._user_state_gen[owner] = self._user_state_gen.get(owner, 0) + 1
            if session_updates:
                buf = self._buffers.setdefault(key, _SessionBuffer())
                buf.pending_state.update(session_updates)
                buf.state_gen += 1

    async def _flush_session(self, owner: str, session_id: str) -> None:
        key = (owner, session_id)
        async with self._buffer_lock:
            buf = self._buffers.get(key)
            if buf is None:
                return
            has_snapshot = buf.has_snapshot
            snapshot = list(buf.snapshot) if buf.snapshot is not None else []
            snapshot_gen = buf.snapshot_gen
            appended = list(buf.appended)
            has_expected_revision = buf.has_expected_revision
            expected_revision = buf.expected_revision
            pending_state = dict(buf.pending_state)
            state_gen = buf.state_gen
            pending_app = dict(self._pending_app_state)
            app_gen = self._app_state_gen
            pending_user = dict(self._pending_user_state.get(owner, {}))
            user_gen = self._user_state_gen.get(owner, 0)

        messages_flushed = not (has_snapshot or appended)
        if (
            not messages_flushed
            and has_expected_revision
            and expected_revision is not None
            and not isinstance(self.store, ScopedSessionStore)
        ):
            msg = f"{type(self.store).__name__} does not support optimistic expected_revision"
            raise UnsupportedBackendError(msg)
        combined_state = {**pending_app, **pending_user, **pending_state}
        state_flushed = not combined_state

        for attempt in range(self.max_attempts):
            try:
                if not messages_flushed:
                    async with self.store.lock(owner, session_id):
                        if has_snapshot:
                            to_write = [*snapshot, *appended]
                        else:
                            existing = await self.store.load(owner, session_id)
                            to_write = [*(existing or ()), *appended]
                        if (
                            has_expected_revision
                            and expected_revision is not None
                            and isinstance(self.store, ScopedSessionStore)
                        ):
                            await self.store.save(owner, session_id, to_write, expected_revision=expected_revision)
                        else:
                            await self.store.save(owner, session_id, to_write)
                    messages_flushed = True
                    async with self._buffer_lock:
                        live_buf = self._buffers.get(key)
                        if live_buf is not None:
                            if appended:
                                live_buf.appended = live_buf.appended[len(appended) :]
                            if has_snapshot and live_buf.snapshot_gen == snapshot_gen:
                                live_buf.has_snapshot = False
                                live_buf.snapshot = None
                                live_buf.has_expected_revision = False
                                live_buf.expected_revision = None
                            live_buf.pending_events = len(live_buf.appended) + (1 if live_buf.has_snapshot else 0)

                if not state_flushed:
                    if isinstance(self.store, ScopedSessionStore):
                        await self.store.save_state(owner, session_id, combined_state)
                    else:
                        async with self._buffer_lock:
                            self._local_app_state.update(pending_app)
                            if pending_user:
                                self._local_user_state.setdefault(owner, {}).update(pending_user)
                            if pending_state:
                                self._local_session_state.setdefault(key, {}).update(pending_state)
                    state_flushed = True
                    async with self._buffer_lock:
                        live_buf = self._buffers.get(key)
                        if live_buf is not None and live_buf.state_gen == state_gen:
                            live_buf.pending_state.clear()
                        if pending_app and self._app_state_gen == app_gen:
                            self._pending_app_state.clear()
                        if pending_user and self._user_state_gen.get(owner) == user_gen:
                            self._pending_user_state.pop(owner, None)
            except SessionRevisionConflictError:
                raise
            except Exception:
                if attempt + 1 >= self.max_attempts:
                    raise
            else:
                async with self._buffer_lock:
                    live_buf = self._buffers.get(key)
                    if (
                        live_buf is not None
                        and not live_buf.has_snapshot
                        and not live_buf.appended
                        and not live_buf.pending_state
                    ):
                        self._buffers.pop(key, None)
                return

    async def _flush_standalone_scopes(self, *, owner: str | None = None) -> None:
        async with self._buffer_lock:
            pending_app = dict(self._pending_app_state)
            app_gen = self._app_state_gen
            if owner is not None:
                user_items = (
                    [(owner, dict(self._pending_user_state[owner]))] if owner in self._pending_user_state else []
                )
            else:
                user_items = [(u_owner, dict(u_state)) for u_owner, u_state in self._pending_user_state.items()]
            user_gens = {u_owner: self._user_state_gen.get(u_owner, 0) for u_owner, _ in user_items}

        if not pending_app and not user_items:
            return

        if not isinstance(self.store, ScopedSessionStore):
            async with self._buffer_lock:
                self._local_app_state.update(pending_app)
                for u_owner, u_state in user_items:
                    self._local_user_state.setdefault(u_owner, {}).update(u_state)
                if pending_app and self._app_state_gen == app_gen:
                    self._pending_app_state.clear()
                for u_owner, _ in user_items:
                    if self._user_state_gen.get(u_owner) == user_gens[u_owner]:
                        self._pending_user_state.pop(u_owner, None)
            return

        if user_items:
            first_owner, first_user_state = user_items[0]
            first_payload = {**pending_app, **first_user_state}
            await self._retry_scope_save(first_owner, "__scope_flush__", first_payload)
            async with self._buffer_lock:
                if pending_app and self._app_state_gen == app_gen:
                    self._pending_app_state.clear()
                if self._user_state_gen.get(first_owner) == user_gens[first_owner]:
                    self._pending_user_state.pop(first_owner, None)
            for u_owner, u_state in user_items[1:]:
                await self._retry_scope_save(u_owner, "__scope_flush__", u_state)
                async with self._buffer_lock:
                    if self._user_state_gen.get(u_owner) == user_gens[u_owner]:
                        self._pending_user_state.pop(u_owner, None)
            return

        if pending_app:
            await self._retry_scope_save(ANONYMOUS_OWNER, "__scope_flush__", pending_app)
            async with self._buffer_lock:
                if self._app_state_gen == app_gen:
                    self._pending_app_state.clear()

    async def _retry_scope_save(self, owner: str, session_id: str, payload: Mapping[str, Any]) -> None:
        if not isinstance(self.store, ScopedSessionStore):
            return
        for attempt in range(self.max_attempts):
            try:
                await self.store.save_state(owner, session_id, payload)
            except SessionRevisionConflictError:
                raise
            except Exception:
                if attempt + 1 >= self.max_attempts:
                    raise
            else:
                return

    async def flush(self, session_id: str | None = None, *, owner: str | None = None) -> None:
        """Persist buffered messages and scoped state for one session or all dirty sessions."""
        async with self._buffer_lock:
            if session_id is not None and owner is not None:
                keys = [(owner, session_id)] if (owner, session_id) in self._buffers else []
            elif session_id is not None:
                keys = [key for key in self._buffers if key[1] == session_id]
            elif owner is not None:
                keys = [key for key in self._buffers if key[0] == owner]
            else:
                keys = list(self._buffers.keys())
        for key_owner, key_session_id in keys:
            await self._flush_session(key_owner, key_session_id)
        if session_id is None:
            await self._flush_standalone_scopes(owner=owner)

    async def delete(self, owner: str, session_id: str) -> None:
        """Discard buffered session writes and delete the session from the backing store."""
        key = (owner, session_id)
        async with self._buffer_lock:
            self._buffers.pop(key, None)
            self._local_session_state.pop(key, None)
        await self.store.delete(owner, session_id)

    async def rewind(
        self,
        session_id: str,
        to_index: int,
        *,
        owner_id: str = ANONYMOUS_OWNER,
    ) -> list[AgentMessage]:
        """Flush buffered writes for ``(owner_id, session_id)`` then rewind conversation history."""
        await self.flush(session_id, owner=owner_id)
        if isinstance(self.store, ScopedSessionStore):
            return await self.store.rewind(session_id, to_index, owner_id=owner_id)
        async with self.store.lock(owner_id, session_id):
            existing = await self.store.load(owner_id, session_id)
            if existing is None:
                raise KeyError(session_id)
            _validate_rewind_index(to_index, len(existing))
            truncated = list(existing[:to_index])
            await self.store.save(owner_id, session_id, truncated)
            return truncated

    async def aclose(self) -> None:
        """Flush all pending buffered session writes before closing."""
        await self.flush()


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


async def _rollback_session(session: Any) -> None:
    """Roll back an async SQLAlchemy session when it exposes a rollback method."""
    rollback_fn: Any = getattr(session, "rollback", None)
    if callable(rollback_fn):
        res = rollback_fn()
        if inspect.isawaitable(res):
            await res
