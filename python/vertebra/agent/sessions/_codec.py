"""Internal locking and envelope codec helpers shared by agent session stores."""

import asyncio
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

import msgspec

from vertebra.agent.agents import AgentMessage
from vertebra.agent.sessions.protocol import (
    APP_STATE_PREFIX,
    TEMP_STATE_PREFIX,
    USER_STATE_PREFIX,
)
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = (
    "CAS_MAX_ATTEMPTS",
    "LockManager",
    "decode_envelope",
    "decode_scope_state",
    "encode_envelope",
    "encode_scope_state",
    "is_absent_session",
    "partition_state",
    "validate_rewind_index",
)

CAS_MAX_ATTEMPTS = 8
_ENVELOPE_VERSION = 2


class LockManager:
    """Manages per-session async mutual exclusion locks with refcounted idle eviction."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], _LockEntry] = {}
        self._meta_lock = asyncio.Lock()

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

            async def _release() -> None:
                async with self._meta_lock:
                    entry.waiters -= 1
                    if entry.waiters <= 0 and self._entries.get(key) is entry:
                        del self._entries[key]

            await shield_cleanup(_release())


def encode_envelope(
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


def decode_envelope(raw: bytes | str) -> tuple[list[AgentMessage], int, dict[str, Any]]:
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


def encode_scope_state(state: Mapping[str, Any]) -> bytes:
    """Encode scoped state dictionary as a v2 scope JSON payload."""
    return encode_json_bytes({"__v": _ENVELOPE_VERSION, "state": dict(state)})


def decode_scope_state(raw: bytes | str) -> dict[str, Any]:
    """Decode a v2 scope JSON payload into a plain dictionary."""
    payload = decode_json(raw)
    if isinstance(payload, dict):
        inner = payload.get("state") if "__v" in payload else payload
        if isinstance(inner, dict):
            return dict(inner)
    return {}


def partition_state(state: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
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


def validate_rewind_index(to_index: Any, length: int) -> None:
    """Validate that ``to_index`` is a non-boolean integer within ``[0, length]``."""
    if isinstance(to_index, bool) or not isinstance(to_index, int) or to_index < 0 or to_index > length:
        msg = f"Invalid rewind index {to_index!r} for session history of length {length}"
        raise ValueError(msg)


def is_absent_session(messages: Sequence[AgentMessage], revision: int) -> bool:
    """Return True when a stored envelope only holds state before any messages were saved."""
    return revision == 0 and not messages


class _LockEntry:
    __slots__ = ("lock", "waiters")

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.waiters = 0
