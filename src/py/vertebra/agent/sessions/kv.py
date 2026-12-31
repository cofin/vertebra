"""Key-value store backed agent session persistence with distributed CAS support."""

import asyncio
import inspect
import time
from collections.abc import Callable, Mapping, Sequence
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
from vertebra.cache.lease import CLAIM_LEASE_S, CLAIM_WRITE_WINDOW_S, AsyncLeaseStore, claim_revision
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
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if distributed and not _kv_supports_atomic_cas(store):
            msg = f"{type(store).__name__} cannot guarantee atomic conditional comparison in distributed mode"
            raise UnsupportedBackendError(msg)
        self.store = store
        self.ttl_seconds = require_positive_int(ttl_seconds, "ttl_seconds")
        self.key_prefix = key_prefix
        self.distributed = distributed
        self._clock = clock
        self._use_ttl_kwarg = _store_uses_ttl_kwarg(store)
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
                if isinstance(self.store, AsyncLeaseStore):
                    return await self._write_leased_session(
                        owner,
                        session_id,
                        key,
                        messages=messages,
                        expected_revision=expected_revision,
                        state_updates=state_updates,
                        rewind_to=rewind_to,
                    )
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
                await self._store_set(key, payload)
            return list(next_msgs) if rewind_to is not None else None

    async def _write_leased_session(
        self,
        owner: str,
        session_id: str,
        key: str,
        *,
        messages: Sequence[AgentMessage] | None = None,
        expected_revision: int | None = None,
        state_updates: Mapping[str, Any] | None = None,
        rewind_to: int | None = None,
    ) -> list[AgentMessage] | None:
        rev_key = f"{key}:rev_num"
        initial_rev: int | None = None
        for _ in range(CAS_MAX_ATTEMPTS):
            raw_write_rev = await self.store.get(rev_key)
            current_write_rev = int(raw_write_rev) if raw_write_rev is not None else 0
            raw_existing = await self.store.get(key)
            if raw_existing is None:
                current_msgs: list[AgentMessage] = []
                current_rev = 0
                current_state: dict[str, Any] = {}
            else:
                current_msgs, current_rev, current_state = decode_envelope(raw_existing)
            if initial_rev is None:
                initial_rev = current_rev
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if current_rev != initial_rev:
                    raise SessionRevisionConflictError(owner, session_id, initial_rev, current_rev)
                if raw_existing is None or is_absent_session(current_msgs, current_rev):
                    raise KeyError(session_id)
                validate_rewind_index(rewind_to, len(current_msgs))
            next_write_rev = current_write_rev + 1
            started = self._clock()
            if not await claim_revision(self.store, key, next_write_rev, ttl=float(self.ttl_seconds)):
                await asyncio.sleep(0)
                continue
            recheck_write_rev_raw = await self.store.get(rev_key)
            recheck_write_rev = int(recheck_write_rev_raw) if recheck_write_rev_raw is not None else 0
            if recheck_write_rev != current_write_rev:
                continue
            recheck_existing = await self.store.get(key)
            if recheck_existing is None:
                current_msgs = []
                current_rev = 0
                current_state = {}
            else:
                current_msgs, current_rev, current_state = decode_envelope(recheck_existing)
            if expected_revision is not None and current_rev != expected_revision:
                raise SessionRevisionConflictError(owner, session_id, expected_revision, current_rev)
            if rewind_to is not None:
                if current_rev != initial_rev:
                    raise SessionRevisionConflictError(owner, session_id, initial_rev, current_rev)
                if recheck_existing is None or is_absent_session(current_msgs, current_rev):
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
            if self._clock() - started >= CLAIM_WRITE_WINDOW_S:
                continue
            payload = encode_envelope(next_msgs, next_rev, next_state)
            await self._store_set(key, payload)
            await self._store_set(rev_key, str(next_write_rev).encode("ascii"))
            if self._clock() - started < CLAIM_LEASE_S:
                return list(next_msgs) if rewind_to is not None else None
        if expected_revision is not None or rewind_to is not None:
            latest = await self.store.get(key)
            actual_rev = decode_envelope(latest)[1] if latest is not None else 0
            target_rev = expected_revision if expected_revision is not None else (initial_rev or 0)
            raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
        msg = f"Failed to commit leased KV session update for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def _merge_kv_scope_state(self, key: str, updates: Mapping[str, Any]) -> None:
        if self.distributed:
            cas_fn: Any = getattr(self.store, "compare_and_set", None) or getattr(self.store, "set_if_match", None)
            if not callable(cas_fn):
                if isinstance(self.store, AsyncLeaseStore):
                    await self._merge_leased_scope_state(key, updates)
                    return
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
            await self._store_set(key, encode_scope_state(merged))

    async def _merge_leased_scope_state(self, key: str, updates: Mapping[str, Any]) -> None:
        rev_key = f"{key}:rev_num"
        for _ in range(CAS_MAX_ATTEMPTS):
            raw_rev = await self.store.get(rev_key)
            current_rev = int(raw_rev) if raw_rev is not None else 0
            next_rev = current_rev + 1
            started = self._clock()
            if not await claim_revision(self.store, key, next_rev, ttl=float(self.ttl_seconds)):
                await asyncio.sleep(0)
                continue
            recheck_rev_raw = await self.store.get(rev_key)
            recheck_rev = int(recheck_rev_raw) if recheck_rev_raw is not None else 0
            if recheck_rev != current_rev:
                continue
            raw = await self.store.get(key)
            existing = decode_scope_state(raw) if raw is not None else {}
            if self._clock() - started >= CLAIM_WRITE_WINDOW_S:
                continue
            await self._store_set(key, encode_scope_state({**existing, **updates}))
            await self._store_set(rev_key, str(next_rev).encode("ascii"))
            if self._clock() - started < CLAIM_LEASE_S:
                return
        msg = f"Failed to commit leased KV scope state for {key!r}"
        raise RuntimeError(msg)

    async def _store_set(self, key: str, payload: bytes) -> None:
        if self._use_ttl_kwarg:
            await self.store.set(key, payload, ttl=float(self.ttl_seconds))
        else:
            await self.store.set(key, payload, expires_in=self.ttl_seconds)

    def _format_key(self, owner: str, session_id: str) -> str:
        return f"{self.key_prefix}:{quote(owner, safe='')}:{quote(session_id, safe='')}"

    def _format_app_state_key(self) -> str:
        return f"{self.key_prefix}:scope:app:state"

    def _format_user_state_key(self, owner: str) -> str:
        return f"{self.key_prefix}:scope:user:{quote(owner, safe='')}"


def _kv_supports_atomic_cas(store: Any) -> bool:
    """Return True when a KV store exposes atomic compare-and-set or atomic lease ``add``."""
    return (
        callable(getattr(store, "compare_and_set", None))
        or callable(getattr(store, "set_if_match", None))
        or isinstance(store, AsyncLeaseStore)
    )


def _store_uses_ttl_kwarg(store: Any) -> bool:
    """Return True when ``store.set`` accepts a ``ttl`` keyword rather than ``expires_in``."""
    set_fn = getattr(store, "set", None)
    if not callable(set_fn):
        return isinstance(store, AsyncLeaseStore)
    try:
        params = inspect.signature(set_fn).parameters
    except (TypeError, ValueError):
        return isinstance(store, AsyncLeaseStore)
    ttl_param = params.get("ttl")
    accepts_ttl = ttl_param is not None and ttl_param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )
    expires_param = params.get("expires_in")
    accepts_expires_in = expires_param is not None and expires_param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    )
    if accepts_ttl and not accepts_expires_in:
        return True
    if accepts_expires_in and not accepts_ttl:
        return False
    if accepts_ttl and accepts_expires_in:
        return isinstance(store, AsyncLeaseStore)
    has_var_keyword = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in params.values())
    if has_var_keyword:
        return isinstance(store, AsyncLeaseStore)
    return False
