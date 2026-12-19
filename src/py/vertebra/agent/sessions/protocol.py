"""Session store protocols, scope prefixes, and revision conflict errors."""

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any, Protocol, runtime_checkable

from vertebra.agent.agents import AgentMessage
from vertebra.typing import VertebraError

__all__ = (
    "ANONYMOUS_OWNER",
    "APP_STATE_PREFIX",
    "TEMP_STATE_PREFIX",
    "USER_STATE_PREFIX",
    "AgentSessionStore",
    "ScopedSessionStore",
    "SessionRevisionConflictError",
)

ANONYMOUS_OWNER = "anonymous"
APP_STATE_PREFIX = "app:"
USER_STATE_PREFIX = "user:"
TEMP_STATE_PREFIX = "temp:"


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
