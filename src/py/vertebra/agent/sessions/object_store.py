"""Object-storage backed agent session store with conditional ETag CAS."""

import asyncio
import inspect
import threading
import types
import weakref
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import TYPE_CHECKING, Any, Final
from urllib.parse import quote

from vertebra.agent.agents import AgentMessage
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
from vertebra.typing import PreconditionError, UnsupportedBackendError

if TYPE_CHECKING:
    from vertebra.storage import AsyncObjectStore

__all__ = ("ObjectStoreSessionStore",)

_CAS_SIG_LOCK: Final[threading.Lock] = threading.Lock()
_CAS_SIG_CACHE: dict[tuple[int, str], tuple[weakref.ref[Any], bool]] = {}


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
        self._locks = LockManager()
        self._write_lock = asyncio.Lock()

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
            session_state = decode_envelope(session_raw)[2]
        return {**app_state, **user_state, **session_state}

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        app_updates, user_updates, session_updates = partition_state(state)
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
        return decode_envelope(raw)[1]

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
                await self.bucket_store.put(path, encode_envelope(next_msgs, next_rev, next_state))
                return list(next_msgs) if rewind_to is not None else None

        attempts = 1 if expected_revision is not None or rewind_to is not None else CAS_MAX_ATTEMPTS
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
            data = encode_envelope(next_msgs, next_rev, next_state)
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

    async def _read_scope_state(self, path: str) -> dict[str, Any]:
        try:
            raw = await self.bucket_store.get(path)
        except FileNotFoundError:
            return {}
        return decode_scope_state(raw)

    async def _merge_object_scope_state(self, path: str, updates: Mapping[str, Any]) -> None:
        if not self._supports_cas:
            async with self._write_lock:
                existing = await self._read_scope_state(path)
                await self.bucket_store.put(path, encode_scope_state({**existing, **updates}))
            return
        for _ in range(CAS_MAX_ATTEMPTS):
            etag, raw_existing = await self._read_object_envelope(path)
            existing = decode_scope_state(raw_existing) if raw_existing is not None else {}
            data = encode_scope_state({**existing, **updates})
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

    def _format_path(self, owner: str, session_id: str) -> str:
        return f"{self.prefix}{quote(owner, safe='')}/{quote(session_id, safe='')}.json"

    def _format_app_state_path(self) -> str:
        return f"{self.prefix}_scopes/app/state.json"

    def _format_user_state_path(self, owner: str) -> str:
        return f"{self.prefix}_scopes/user/{quote(owner, safe='')}.json"


def _put_cache_target(put_fn: Any) -> tuple[Any, str]:
    """Return a weakref-friendly cache target and binding tag for an object-store ``put`` callable."""
    if isinstance(put_fn, types.MethodType):
        return put_fn.__func__, "bound"
    if isinstance(put_fn, types.BuiltinMethodType):
        owner = put_fn.__self__
        if owner is not None and not isinstance(owner, types.ModuleType):
            target = owner if isinstance(owner, type) else type(owner)
            kind = "builtin_cls" if isinstance(owner, type) else "builtin"
            return target, f"{kind}:{put_fn.__name__}"
    return put_fn, "direct"


def _put_fn_supports_cas(put_fn: Any) -> bool:
    """Return whether ``put_fn`` exposes ``if_not_exists`` and ``if_match`` parameters, cached by identity."""
    target, tag = _put_cache_target(put_fn)
    key = (id(target), tag)
    with _CAS_SIG_LOCK:
        entry = _CAS_SIG_CACHE.get(key)
        if entry is not None and entry[0]() is target:
            return entry[1]

    try:
        params = inspect.signature(put_fn).parameters
    except (TypeError, ValueError):
        supports_cas = False
    else:
        supports_cas = "if_not_exists" in params and "if_match" in params

    entry_box: list[tuple[weakref.ref[Any], bool]] = []

    def _evict(_ref: weakref.ref[Any]) -> None:
        with _CAS_SIG_LOCK:
            if entry_box and _CAS_SIG_CACHE.get(key) is entry_box[0]:
                del _CAS_SIG_CACHE[key]

    try:
        ref = weakref.ref(target, _evict)
    except TypeError:
        return supports_cas
    entry = (ref, supports_cas)
    entry_box.append(entry)
    with _CAS_SIG_LOCK:
        _CAS_SIG_CACHE[key] = entry
    return supports_cas


def _object_store_supports_cas(bucket_store: Any) -> bool:
    """Return True when an object store exposes ``head()`` and conditional ``put()`` parameters."""
    head_fn = getattr(bucket_store, "head", None)
    put_fn = getattr(bucket_store, "put", None)
    if not callable(head_fn) or not callable(put_fn):
        return False
    return _put_fn_supports_cas(put_fn)
