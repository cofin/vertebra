"""Pluggable AgentSessionStore implementations across memory, cache, SQL, and object storage."""

from typing import TYPE_CHECKING

from vertebra.agent.lazy import agent_lazy_exports

if TYPE_CHECKING:
    from vertebra.agent.sessions.buffered import BufferedSessionStore
    from vertebra.agent.sessions.kv import KVSessionStore
    from vertebra.agent.sessions.memory import MemorySessionStore
    from vertebra.agent.sessions.object_store import ObjectStoreSessionStore
    from vertebra.agent.sessions.protocol import (
        ANONYMOUS_OWNER,
        APP_STATE_PREFIX,
        TEMP_STATE_PREFIX,
        USER_STATE_PREFIX,
        AgentSessionStore,
        ScopedSessionStore,
        SessionRevisionConflictError,
    )
    from vertebra.agent.sessions.sql import AlchemySessionStore, SQLSpecSessionStore

__all__ = (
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
)

__lazy_modules__ = [
    "vertebra.agent.sessions.buffered",
    "vertebra.agent.sessions.kv",
    "vertebra.agent.sessions.memory",
    "vertebra.agent.sessions.object_store",
    "vertebra.agent.sessions.protocol",
    "vertebra.agent.sessions.sql",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "ANONYMOUS_OWNER": ("vertebra.agent.sessions.protocol", "ANONYMOUS_OWNER"),
    "APP_STATE_PREFIX": ("vertebra.agent.sessions.protocol", "APP_STATE_PREFIX"),
    "TEMP_STATE_PREFIX": ("vertebra.agent.sessions.protocol", "TEMP_STATE_PREFIX"),
    "USER_STATE_PREFIX": ("vertebra.agent.sessions.protocol", "USER_STATE_PREFIX"),
    "AgentSessionStore": ("vertebra.agent.sessions.protocol", "AgentSessionStore"),
    "AlchemySessionStore": ("vertebra.agent.sessions.sql", "AlchemySessionStore"),
    "BufferedSessionStore": ("vertebra.agent.sessions.buffered", "BufferedSessionStore"),
    "KVSessionStore": ("vertebra.agent.sessions.kv", "KVSessionStore"),
    "MemorySessionStore": ("vertebra.agent.sessions.memory", "MemorySessionStore"),
    "ObjectStoreSessionStore": ("vertebra.agent.sessions.object_store", "ObjectStoreSessionStore"),
    "SQLSpecSessionStore": ("vertebra.agent.sessions.sql", "SQLSpecSessionStore"),
    "ScopedSessionStore": ("vertebra.agent.sessions.protocol", "ScopedSessionStore"),
    "SessionRevisionConflictError": ("vertebra.agent.sessions.protocol", "SessionRevisionConflictError"),
}

__getattr__, __dir__ = agent_lazy_exports(__name__, __all__, _EXPORT_MAP)
