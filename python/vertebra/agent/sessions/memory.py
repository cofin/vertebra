"""In-memory LRU session store with monotonic TTL and scoped state."""

import asyncio
import time
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.agent.sessions._codec import (
    LockManager,
    decode_envelope,
    encode_envelope,
    is_absent_session,
    partition_state,
    validate_rewind_index,
)
from vertebra.agent.sessions.protocol import ANONYMOUS_OWNER, SessionRevisionConflictError
from vertebra.typing import UnsupportedBackendError

__all__ = ("MemorySessionStore",)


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
        self._locks = LockManager()
        self._store_lock = asyncio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load and deserialize conversation history for owner and session."""
        now = time.monotonic()
        async with self._store_lock:
            messages, revision, _, found = self._read_unlocked(owner, session_id, now)
        if not found or is_absent_session(messages, revision):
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
            raw_user_state = self._user_state.get(owner)
            user_state = dict(raw_user_state) if raw_user_state is not None else {}
        return {**app_state, **user_state, **session_state}

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = partition_state(state)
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
                if not found or is_absent_session(messages, revision):
                    raise KeyError(session_id)
                validate_rewind_index(to_index, len(messages))
                truncated = list(messages[:to_index])
                self._write_unlocked(owner_id, session_id, truncated, revision + 1, existing_state, now)
                return list(truncated)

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
        messages, revision, state = decode_envelope(data)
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
        data = encode_envelope(messages, revision, state)
        if key in self._sessions:
            self._sessions.pop(key)
        elif len(self._sessions) >= self.max_sessions:
            self._sessions.popitem(last=False)
        self._sessions[key] = (expiry, data)
