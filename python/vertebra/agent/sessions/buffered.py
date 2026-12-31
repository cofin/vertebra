"""Write-behind buffered session store wrapper with per-session flush serialization."""

import asyncio
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any

from vertebra.agent.agents import AgentMessage
from vertebra.agent.core.validation import require_positive_int
from vertebra.agent.sessions._codec import LockManager, partition_state, validate_rewind_index
from vertebra.agent.sessions.protocol import (
    ANONYMOUS_OWNER,
    AgentSessionStore,
    ScopedSessionStore,
    SessionRevisionConflictError,
)
from vertebra.typing import UnsupportedBackendError

__all__ = ("BufferedSessionStore",)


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
        self._buffer_lock = asyncio.Lock()
        self._flush_locks = LockManager()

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
            buf.generation += 1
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
        app_updates, user_updates, session_updates = partition_state(state)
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
        async with self._flush_locks.acquire(owner, session_id):
            async with self._buffer_lock:
                existing = self._buffers.pop(key, None)
                if existing is not None:
                    existing.generation += 1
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
            validate_rewind_index(to_index, len(existing))
            truncated = list(existing[:to_index])
            await self.store.save(owner_id, session_id, truncated)
            return truncated

    async def aclose(self) -> None:
        """Flush all pending buffered session writes before closing."""
        await self.flush()

    async def _flush_session(self, owner: str, session_id: str) -> None:
        key = (owner, session_id)
        async with self._flush_locks.acquire(owner, session_id):
            async with self._buffer_lock:
                buf = self._buffers.get(key)
                if buf is None:
                    return
                captured_generation = buf.generation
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
                                if live_buf.generation == captured_generation:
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


class _SessionBuffer:
    """Mutable in-memory write-behind buffer for one ``(owner, session_id)`` pair."""

    __slots__ = (
        "appended",
        "expected_revision",
        "generation",
        "has_expected_revision",
        "has_snapshot",
        "pending_events",
        "pending_state",
        "snapshot",
        "snapshot_gen",
        "state_gen",
    )

    def __init__(self) -> None:
        self.generation: int = 0
        self.has_snapshot: bool = False
        self.snapshot: list[AgentMessage] | None = None
        self.snapshot_gen: int = 0
        self.appended: list[AgentMessage] = []
        self.has_expected_revision: bool = False
        self.expected_revision: int | None = None
        self.pending_state: dict[str, Any] = {}
        self.state_gen: int = 0
        self.pending_events: int = 0
