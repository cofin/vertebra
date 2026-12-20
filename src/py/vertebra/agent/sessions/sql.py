"""SQLSpec and SQLAlchemy async agent session store implementations."""

import functools
import inspect
import logging
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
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
from vertebra.utils.module_loader import import_optional
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase

__all__ = (
    "AlchemySessionStore",
    "SQLSpecSessionStore",
)

_SQL_SCOPE_OWNER_PREFIX = "__scope__:"
_SQL_APP_OWNER = ""
_SQL_APP_SESSION_ID = "__scope__:app"
_SQL_USER_SESSION_ID = "__scope__:user"
_logger = logging.getLogger(__name__)


@functools.lru_cache(maxsize=1)
def _sql_integrity_error_types() -> tuple[type[Exception], ...]:
    types: list[type[Exception]] = [sqlite3.IntegrityError]
    vertebra_mod = import_optional("vertebra._vertebra")
    if vertebra_mod is not None:
        cls = getattr(vertebra_mod, "IntegrityError", None)
        if isinstance(cls, type) and issubclass(cls, Exception):
            types.append(cls)
    sqlspec_exc = import_optional("sqlspec.exceptions")
    if sqlspec_exc is not None:
        for attr in ("IntegrityError", "UniqueViolationError"):
            cls = getattr(sqlspec_exc, attr, None)
            if isinstance(cls, type) and issubclass(cls, Exception):
                types.append(cls)
    sqlalchemy_exc = import_optional("sqlalchemy.exc")
    if sqlalchemy_exc is not None:
        cls = getattr(sqlalchemy_exc, "IntegrityError", None)
        if isinstance(cls, type) and issubclass(cls, Exception):
            types.append(cls)
    return tuple(dict.fromkeys(types))


class _BaseSQLSessionStore:
    """Shared SQL query templates, locking, and CAS transition logic for SQL session stores."""

    def __init__(self, *, table_name: str, distributed: bool) -> None:
        self.table_name = validate_identifier(table_name, "table_name")
        self.distributed = distributed
        self._locks = LockManager()
        self._select_sql = f"SELECT messages FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        self._select_cas_sql = (
            f"SELECT messages, updated_at FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        )
        self._load_state_sql = (
            "SELECT "
            "MAX(CASE WHEN owner = :app_owner AND session_id = :app_session_id THEN messages END) AS app_messages, "
            "MAX(CASE WHEN owner = :user_owner AND session_id = :user_session_id THEN messages END) AS user_messages, "
            "MAX(CASE WHEN owner = :owner AND session_id = :session_id THEN messages END) AS session_messages "
            f"FROM {self.table_name} "
            "WHERE (owner = :app_owner AND session_id = :app_session_id) "
            "OR (owner = :user_owner AND session_id = :user_session_id) "
            "OR (owner = :owner AND session_id = :session_id)"
        )
        self._delete_sql = f"DELETE FROM {self.table_name} WHERE owner = :owner AND session_id = :session_id"
        self._insert_sql = (
            f"INSERT INTO {self.table_name} (owner, session_id, messages, updated_at) "
            "VALUES (:owner, :session_id, :messages, :updated_at)"
        )
        self._update_cas_sql = (
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            "WHERE owner = :owner AND session_id = :session_id AND updated_at = :expected_updated_at"
        )
        self._update_null_cas_sql = (
            f"UPDATE {self.table_name} SET messages = :messages, updated_at = :updated_at "
            "WHERE owner = :owner AND session_id = :session_id AND updated_at IS NULL"
        )

    def lock(self, owner: str, session_id: str) -> AbstractAsyncContextManager[None]:
        """Acquire a per-session lock for mutual exclusion."""
        _validate_sql_owner(owner)
        return self._locks.acquire(owner, session_id)

    @staticmethod
    def _load_state_params(owner: str, session_id: str) -> dict[str, str]:
        return {
            "app_owner": _SQL_APP_OWNER,
            "app_session_id": _SQL_APP_SESSION_ID,
            "user_owner": _sql_user_owner(owner),
            "user_session_id": _SQL_USER_SESSION_ID,
            "owner": owner,
            "session_id": session_id,
        }

    @staticmethod
    def _decode_loaded(data: Any) -> list[AgentMessage] | None:
        if data is None:
            return None
        messages, revision, _ = decode_envelope(data)
        if is_absent_session(messages, revision):
            return None
        return messages

    @staticmethod
    def _decode_merged_state(app_raw: Any, user_raw: Any, session_raw: Any) -> dict[str, Any]:
        app_state = decode_scope_state(app_raw) if app_raw is not None else {}
        user_state = decode_scope_state(user_raw) if user_raw is not None else {}
        session_state = decode_envelope(session_raw)[2] if session_raw is not None else {}
        return {**app_state, **user_state, **session_state}

    @staticmethod
    def _prepare_session_transition(
        owner: str,
        session_id: str,
        raw_existing: Any,
        existing_updated_at: Any,
        *,
        messages: Sequence[AgentMessage] | None,
        expected_revision: int | None,
        state_updates: Mapping[str, Any] | None,
        rewind_to: int | None,
    ) -> tuple[list[AgentMessage], int, str, str]:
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
        serialized = encode_envelope(next_msgs, next_rev, next_state).decode("utf-8")
        next_updated_at = _next_cas_timestamp(existing_updated_at)
        return next_msgs, current_rev, serialized, next_updated_at


class SQLSpecSessionStore(_BaseSQLSessionStore):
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
            distributed: Accepted for interface parity; SQL updates always use atomic timestamp CAS.
        """
        super().__init__(table_name=table_name, distributed=distributed)
        self.driver = driver

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load session messages from the configured SQL table."""
        _validate_sql_owner(owner)
        row = await self.driver.select_one_or_none(self._select_sql, {"owner": owner, "session_id": session_id})
        return self._decode_loaded(row.get("messages") if row is not None else None)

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
        await self.driver.execute(self._delete_sql, {"owner": owner, "session_id": session_id})

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        _validate_sql_owner(owner)
        row = await self.driver.select_one_or_none(self._select_sql, {"owner": owner, "session_id": session_id})
        data = row.get("messages") if row is not None else None
        return decode_envelope(data)[1] if data is not None else 0

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        _validate_sql_owner(owner)
        row = await self.driver.select_one_or_none(self._load_state_sql, self._load_state_params(owner, session_id))
        if row is None:
            return {}
        return self._decode_merged_state(
            row.get("app_messages"),
            row.get("user_messages"),
            row.get("session_messages"),
        )

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        _validate_sql_owner(owner)
        app_updates, user_updates, session_updates = partition_state(state)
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
        attempts = 1 if expected_revision is not None or rewind_to is not None else CAS_MAX_ATTEMPTS
        for _ in range(attempts):
            row = await self.driver.select_one_or_none(
                self._select_cas_sql,
                {"owner": owner, "session_id": session_id},
            )
            raw_existing = row.get("messages") if row is not None else None
            existing_updated_at = row.get("updated_at") if row is not None else None
            next_msgs, current_rev, serialized, next_updated_at = self._prepare_session_transition(
                owner,
                session_id,
                raw_existing,
                existing_updated_at,
                messages=messages,
                expected_revision=expected_revision,
                state_updates=state_updates,
                rewind_to=rewind_to,
            )
            if raw_existing is None:
                try:
                    await self.driver.execute(
                        self._insert_sql,
                        {
                            "owner": owner,
                            "session_id": session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                        },
                    )
                except Exception as exc:
                    if not isinstance(exc, _sql_integrity_error_types()):
                        raise
                    _logger.debug("SQLSpec session insert hit integrity conflict; checking concurrent row")
                    after_row = await self.driver.select_one_or_none(
                        self._select_sql,
                        {"owner": owner, "session_id": session_id},
                    )
                    after_raw = after_row.get("messages") if after_row is not None else None
                    if after_raw is None:
                        raise
                    if expected_revision is not None:
                        actual_rev = decode_envelope(after_raw)[1]
                        raise SessionRevisionConflictError(owner, session_id, expected_revision, actual_rev) from exc
                    continue
                return list(next_msgs) if rewind_to is not None else None
            if existing_updated_at is None:
                result = await self.driver.execute(
                    self._update_null_cas_sql,
                    {
                        "owner": owner,
                        "session_id": session_id,
                        "messages": serialized,
                        "updated_at": next_updated_at,
                    },
                )
            else:
                result = await self.driver.execute(
                    self._update_cas_sql,
                    {
                        "owner": owner,
                        "session_id": session_id,
                        "messages": serialized,
                        "updated_at": next_updated_at,
                        "expected_updated_at": existing_updated_at,
                    },
                )
            if result.rows_affected > 0:
                return list(next_msgs) if rewind_to is not None else None
            if expected_revision is not None or rewind_to is not None:
                after_row = await self.driver.select_one_or_none(
                    self._select_sql,
                    {"owner": owner, "session_id": session_id},
                )
                after_raw = after_row.get("messages") if after_row is not None else None
                actual_rev = decode_envelope(after_raw)[1] if after_raw is not None else 0
                target_rev = expected_revision if expected_revision is not None else current_rev
                raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
        msg = f"SQLSpec session CAS exhausted retries for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def _merge_sql_scope_state(self, scope_owner: str, scope_session_id: str, updates: Mapping[str, Any]) -> None:
        for _ in range(CAS_MAX_ATTEMPTS):
            row = await self.driver.select_one_or_none(
                self._select_cas_sql,
                {"owner": scope_owner, "session_id": scope_session_id},
            )
            raw_existing = row.get("messages") if row is not None else None
            existing_updated_at = row.get("updated_at") if row is not None else None
            existing = decode_scope_state(raw_existing) if raw_existing is not None else {}
            serialized = encode_scope_state({**existing, **updates}).decode("utf-8")
            next_updated_at = _next_cas_timestamp(existing_updated_at)
            if raw_existing is None:
                try:
                    await self.driver.execute(
                        self._insert_sql,
                        {
                            "owner": scope_owner,
                            "session_id": scope_session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                        },
                    )
                except Exception:
                    _logger.debug("SQLSpec scope insert failed; retrying CAS", exc_info=True)
                    continue
                return
            if existing_updated_at is None:
                result = await self.driver.execute(
                    self._update_null_cas_sql,
                    {
                        "owner": scope_owner,
                        "session_id": scope_session_id,
                        "messages": serialized,
                        "updated_at": next_updated_at,
                    },
                )
            else:
                result = await self.driver.execute(
                    self._update_cas_sql,
                    {
                        "owner": scope_owner,
                        "session_id": scope_session_id,
                        "messages": serialized,
                        "updated_at": next_updated_at,
                        "expected_updated_at": existing_updated_at,
                    },
                )
            if result.rows_affected > 0:
                return
        msg = f"SQLSpec scope CAS exhausted retries for ({scope_owner!r}, {scope_session_id!r})"
        raise RuntimeError(msg)


class AlchemySessionStore(_BaseSQLSessionStore):
    """Session store persisting session rows via an SQLAlchemy async session factory."""

    def __init__(
        self,
        session_factory: Callable[[], Any],
        *,
        table_name: str = "vertebra_agent_sessions",
        distributed: bool = False,
    ) -> None:
        super().__init__(table_name=table_name, distributed=distributed)
        self.session_factory = session_factory
        self._select_clause = _sql_text(self._select_sql)
        self._select_cas_clause = _sql_text(self._select_cas_sql)
        self._load_state_clause = _sql_text(self._load_state_sql)
        self._delete_clause = _sql_text(self._delete_sql)
        self._insert_clause = _sql_text(self._insert_sql)
        self._update_cas_clause = _sql_text(self._update_cas_sql)
        self._update_null_cas_clause = _sql_text(self._update_null_cas_sql)

    async def load(self, owner: str, session_id: str) -> list[AgentMessage] | None:
        """Load conversation messages using SQLAlchemy async session."""
        _validate_sql_owner(owner)
        async with self.session_factory() as session:
            result = await session.execute(self._select_clause, {"owner": owner, "session_id": session_id})
            row = result.fetchone()
            return self._decode_loaded(row[0] if row is not None else None)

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
        async with self.session_factory() as session:
            await session.execute(self._delete_clause, {"owner": owner, "session_id": session_id})
            await session.commit()

    async def get_revision(self, owner: str, session_id: str) -> int:
        """Return the current stored revision for a session, or 0 if absent."""
        _validate_sql_owner(owner)
        async with self.session_factory() as session:
            result = await session.execute(self._select_clause, {"owner": owner, "session_id": session_id})
            row = result.fetchone()
            if row is None or row[0] is None:
                return 0
            return decode_envelope(row[0])[1]

    async def load_state(self, owner: str, session_id: str) -> dict[str, Any]:
        """Return merged app, user, and session-local state as a fresh dictionary."""
        _validate_sql_owner(owner)
        async with self.session_factory() as session:
            res = await session.execute(self._load_state_clause, self._load_state_params(owner, session_id))
            row = res.fetchone()
        if row is None:
            return {}
        return self._decode_merged_state(row[0], row[1], row[2])

    async def save_state(self, owner: str, session_id: str, state: Mapping[str, Any]) -> None:
        """Persist scoped state updates while stripping ``temp:`` keys."""
        _validate_sql_owner(owner)
        app_updates, user_updates, session_updates = partition_state(state)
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
        attempts = 1 if expected_revision is not None or rewind_to is not None else CAS_MAX_ATTEMPTS
        for _ in range(attempts):
            async with self.session_factory() as session:
                res = await session.execute(self._select_cas_clause, {"owner": owner, "session_id": session_id})
                row = res.fetchone()
                raw_existing = row[0] if row is not None else None
                existing_updated_at = row[1] if row is not None and len(row) > 1 else None
                next_msgs, current_rev, serialized, next_updated_at = self._prepare_session_transition(
                    owner,
                    session_id,
                    raw_existing,
                    existing_updated_at,
                    messages=messages,
                    expected_revision=expected_revision,
                    state_updates=state_updates,
                    rewind_to=rewind_to,
                )
                if raw_existing is None:
                    try:
                        await session.execute(
                            self._insert_clause,
                            {
                                "owner": owner,
                                "session_id": session_id,
                                "messages": serialized,
                                "updated_at": next_updated_at,
                            },
                        )
                        await session.commit()
                    except Exception as exc:
                        _logger.debug("SQLAlchemy session insert failed; checking concurrent row", exc_info=True)
                        await _rollback_session(session)
                        after_res = await session.execute(
                            self._select_clause,
                            {"owner": owner, "session_id": session_id},
                        )
                        after_row = after_res.fetchone()
                        after_raw = after_row[0] if after_row is not None else None
                        if after_raw is None:
                            raise
                        if expected_revision is not None:
                            actual_rev = decode_envelope(after_raw)[1]
                            raise SessionRevisionConflictError(
                                owner,
                                session_id,
                                expected_revision,
                                actual_rev,
                            ) from exc
                        continue
                    return list(next_msgs) if rewind_to is not None else None
                if existing_updated_at is None:
                    result = await session.execute(
                        self._update_null_cas_clause,
                        {
                            "owner": owner,
                            "session_id": session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                        },
                    )
                else:
                    result = await session.execute(
                        self._update_cas_clause,
                        {
                            "owner": owner,
                            "session_id": session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                            "expected_updated_at": existing_updated_at,
                        },
                    )
                if result.rowcount > 0:
                    await session.commit()
                    return list(next_msgs) if rewind_to is not None else None
                await _rollback_session(session)
                if expected_revision is not None or rewind_to is not None:
                    after_res = await session.execute(
                        self._select_clause,
                        {"owner": owner, "session_id": session_id},
                    )
                    after_row = after_res.fetchone()
                    after_raw = after_row[0] if after_row is not None else None
                    actual_rev = decode_envelope(after_raw)[1] if after_raw is not None else 0
                    target_rev = expected_revision if expected_revision is not None else current_rev
                    raise SessionRevisionConflictError(owner, session_id, target_rev, actual_rev)
        msg = f"SQLAlchemy session CAS exhausted retries for ({owner!r}, {session_id!r})"
        raise RuntimeError(msg)

    async def _merge_alchemy_scope_state(
        self,
        scope_owner: str,
        scope_session_id: str,
        updates: Mapping[str, Any],
    ) -> None:
        for _ in range(CAS_MAX_ATTEMPTS):
            async with self.session_factory() as session:
                res = await session.execute(
                    self._select_cas_clause,
                    {"owner": scope_owner, "session_id": scope_session_id},
                )
                row = res.fetchone()
                raw_existing = row[0] if row is not None else None
                existing_updated_at = row[1] if row is not None and len(row) > 1 else None
                existing = decode_scope_state(raw_existing) if raw_existing is not None else {}
                serialized = encode_scope_state({**existing, **updates}).decode("utf-8")
                next_updated_at = _next_cas_timestamp(existing_updated_at)
                if raw_existing is None:
                    try:
                        await session.execute(
                            self._insert_clause,
                            {
                                "owner": scope_owner,
                                "session_id": scope_session_id,
                                "messages": serialized,
                                "updated_at": next_updated_at,
                            },
                        )
                        await session.commit()
                    except Exception:
                        _logger.debug("SQLAlchemy scope insert failed; retrying CAS", exc_info=True)
                        await _rollback_session(session)
                        continue
                    return
                if existing_updated_at is None:
                    result = await session.execute(
                        self._update_null_cas_clause,
                        {
                            "owner": scope_owner,
                            "session_id": scope_session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                        },
                    )
                else:
                    result = await session.execute(
                        self._update_cas_clause,
                        {
                            "owner": scope_owner,
                            "session_id": scope_session_id,
                            "messages": serialized,
                            "updated_at": next_updated_at,
                            "expected_updated_at": existing_updated_at,
                        },
                    )
                if result.rowcount > 0:
                    await session.commit()
                    return
                await _rollback_session(session)
        msg = f"SQLAlchemy scope CAS exhausted retries for ({scope_owner!r}, {scope_session_id!r})"
        raise RuntimeError(msg)


def _next_cas_timestamp(existing: Any) -> str:
    """Return a UTC ISO-8601 timestamp strictly greater than ``existing`` for optimistic CAS."""
    now = datetime.now(UTC)
    now_iso = now.isoformat()
    if isinstance(existing, str) and existing >= now_iso:
        try:
            prev = datetime.fromisoformat(existing)
        except ValueError:
            return now_iso
        if prev.tzinfo is None:
            prev = prev.replace(tzinfo=UTC)
        return (prev + timedelta(microseconds=1)).isoformat()
    if isinstance(existing, datetime):
        prev = existing if existing.tzinfo is not None else existing.replace(tzinfo=UTC)
        if prev >= now:
            return (prev + timedelta(microseconds=1)).isoformat()
    return now_iso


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
