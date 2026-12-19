"""Key-value store backed agent session persistence with distributed CAS support."""

import asyncio
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any
from urllib.parse import quote

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.sessions._codec import (
    CAS_MAX_ATTEMPTS,
    LockManager,
    decode_envelope,
    decode_scope_state,
    encode_envelope,
    encode_scope_state,
    is_absent_session,
    partition_state,
    validate_rewind_index,
)
from vertebra.agent.sessions.protocol import ANONYMOUS_OWNER, SessionRevisionConflictError
from vertebra.typing import UnsupportedBackendError

__all__ = ("KVSessionStore",)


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
        self._locks = LockManager()
        self._write_lock = asyncio.Lock()

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        return self._locks.acquire(owner, session_id)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation history from the backing cache store."""
        key = self._format_key(owner, session_id)
        val = await self.store.get(key)
        if val is None:
            return None
        messages, revision, _ = decode_envelope(val)
        if is_absent_session(messages, revision):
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
        _, revision, _ = decode_envelope(val)
        return revision

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        app_raw = await self.store.get(self._format_app_state_key())
        user_raw = await self.store.get(self._format_user_state_key(owner))
        session_raw = await self.store.get(self._format_key(owner, session_id))
        app_state = decode_scope_state(app_raw) if app_raw is not None else {}
        user_state = decode_scope_state(user_raw) if user_raw is not None else {}
        session_state = decode_envelope(session_raw)[2] if session_raw is not None else {}
        return {**app_state, **user_state, **session_state}

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = partition_state(state)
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
            attempts = 1 if expected_revision is not None or rewind_to is not None else CAS_MAX_ATTEMPTS
            for _ in range(attempts):
                raw_existing = await self.store.get(key)
                if raw_existing is None:
                    current_msgs: list[AgentMessage] = []
                    current_rev = 0
                    current_state: dict[str, Any] = {}
                else:
                    current_msgs, current_rev, current_state = decode_envelope(raw_existing)
                if expected_revision is not None and current_rev != expected_revision:
                    raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
                if rewind_to is not None:
                    if raw_existing is None or is_absent_session(current_msgs, current_rev):
                        raise KeyError(session_id)
                    validate_rewind_index(rewind_to, len(current_msgs))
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
                payload = encode_envelope(next_msgs, next_rev, next_state)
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
                    actual_rev = decode_envelope(latest)[1] if latest is not None else 0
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
                current_msgs, current_rev, current_state = decode_envelope(raw_existing)
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if raw_existing is None or is_absent_session(current_msgs, current_rev):
                    raise KeyError(session_id)
                validate_rewind_index(rewind_to, len(current_msgs))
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
            payload = encode_envelope(next_msgs, next_rev, next_state)
            if raw_existing is None and expected_revision == 0 and callable(getattr(self.store, "set_if_absent", None)):
                claimed = await self.store.set_if_absent(key, payload, expires_in=self.ttl_seconds)
                if not claimed:
                    latest = await self.store.get(key)
                    actual_rev = decode_envelope(latest)[1] if latest is not None else 0
                    raise SessionRevisionConflictError(owner, session_id, 0, actual_rev)
            else:
                await self.store.set(key, payload, expires_in=self.ttl_seconds)
            return list(next_msgs) if rewind_to is not None else None

    async def _merge_kv_scope_state(self, key: str, updates: Mapping[str, Any]) -> None:
        if self.distributed:
            cas_fn: Any = getattr(self.store, "compare_and_set", None) or getattr(self.store, "set_if_match", None)
            if not callable(cas_fn):
                msg = f"{type(self.store).__name__} cannot guarantee atomic conditional comparison"
                raise UnsupportedBackendError(msg)
            for _ in range(CAS_MAX_ATTEMPTS):
                raw = await self.store.get(key)
                existing = decode_scope_state(raw) if raw is not None else {}
                payload = encode_scope_state({**existing, **updates})
                if raw is None and callable(getattr(self.store, "set_if_absent", None)):
                    if await self.store.set_if_absent(key, payload, expires_in=self.ttl_seconds):
                        return
                else:
                    cas_result: Any = cas_fn(key, raw, payload, expires_in=self.ttl_seconds)
                    if await cas_result:
                        return
            msg = f"Failed to commit KV scope state CAS for {key!r}"
            raise RuntimeError(msg)

        async with self._write_lock:
            raw = await self.store.get(key)
            existing = decode_scope_state(raw) if raw is not None else {}
            merged = {**existing, **updates}
            await self.store.set(key, encode_scope_state(merged), expires_in=self.ttl_seconds)

    def _format_key(self, owner: str, session_id: str) -> str:
        return f"{self.key_prefix}:{quote(owner, safe='')}:{quote(session_id, safe='')}"

    def _format_app_state_key(self) -> str:
        return f"{self.key_prefix}:scope:app:state"

    def _format_user_state_key(self, owner: str) -> str:
        return f"{self.key_prefix}:scope:user:{quote(owner, safe='')}"


def _kv_supports_atomic_cas(store: Any) -> bool:
    """Return True when a KV store exposes an atomic compare-and-set primitive."""
    return callable(getattr(store, "compare_and_set", None)) or callable(getattr(store, "set_if_match", None))
