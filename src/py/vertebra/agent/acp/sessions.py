"""Owner-scoped ACP session metadata index backends paired with AgentSessionStore."""

from __future__ import annotations

import base64
from collections import OrderedDict
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, cast, runtime_checkable

import anyio
import msgspec

from vertebra.agent.core._validation import require_positive_int
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from sqlspec.driver import AsyncDriverAdapterBase

__all__ = (
    "ACPSessionIndex",
    "ACPSessionMetadata",
    "ACPSessionPage",
    "KVACPSessionIndex",
    "MemoryACPSessionIndex",
    "SQLSpecACPSessionIndex",
)


class ACPSessionMetadata(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Persistent metadata for one ACP interactive session."""

    session_id: str
    owner: str
    cwd: str
    title: str | None = None
    mode_id: str | None = None
    config_values: dict[str, str] = msgspec.field(default_factory=dict)
    created_at: str = ""
    updated_at: str = ""

    def to_session_info(self) -> dict[str, Any]:
        """Serialize into the ACP ``SessionInfo`` wire object."""
        info: dict[str, Any] = {
            "sessionId": self.session_id,
            "cwd": self.cwd,
        }
        if self.title is not None:
            info["title"] = self.title
        if self.updated_at:
            info["updatedAt"] = self.updated_at
        return info


class ACPSessionPage(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Cursor-paginated slice of ``ACPSessionMetadata`` records."""

    sessions: tuple[ACPSessionMetadata, ...] = ()
    next_cursor: str | None = None


@runtime_checkable
class ACPSessionIndex(Protocol):
    """Owner-scoped index for listing and inspecting ACP session metadata."""

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Create or update session metadata."""
        ...

    async def get(self, owner: str, session_id: str) -> ACPSessionMetadata | None:
        """Fetch metadata for one owner-scoped session."""
        ...

    async def delete(self, owner: str, session_id: str) -> None:
        """Remove metadata for one owner-scoped session."""
        ...

    async def list_sessions(
        self,
        owner: str,
        *,
        cwd: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> ACPSessionPage:
        """Return cursor-paginated session metadata ordered by ``updated_at`` descending."""
        ...


class MemoryACPSessionIndex:
    """In-memory owner-scoped ``ACPSessionIndex`` with bounded per-owner capacity."""

    def __init__(self, *, max_sessions: int = 4096) -> None:
        self._max_sessions = require_positive_int(max_sessions, "max_sessions")
        self._entries_by_owner: dict[str, OrderedDict[str, ACPSessionMetadata]] = {}
        self._lock = anyio.Lock()

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Upsert ``metadata`` and bump recency within the owner's bounded bucket."""
        async with self._lock:
            owner_entries = self._entries_by_owner.setdefault(metadata.owner, OrderedDict())
            if metadata.session_id in owner_entries:
                owner_entries.pop(metadata.session_id)
            elif len(owner_entries) >= self._max_sessions:
                owner_entries.popitem(last=False)
            owner_entries[metadata.session_id] = metadata

    async def get(self, owner: str, session_id: str) -> ACPSessionMetadata | None:
        """Return stored metadata for ``(owner, session_id)`` or ``None``."""
        async with self._lock:
            owner_entries = self._entries_by_owner.get(owner)
            return owner_entries.get(session_id) if owner_entries is not None else None

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete stored metadata for ``(owner, session_id)``."""
        async with self._lock:
            owner_entries = self._entries_by_owner.get(owner)
            if owner_entries is not None:
                owner_entries.pop(session_id, None)
                if not owner_entries:
                    self._entries_by_owner.pop(owner, None)

    async def list_sessions(
        self,
        owner: str,
        *,
        cwd: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> ACPSessionPage:
        """List owner sessions with optional ``cwd`` filter and opaque offset cursor."""
        page_limit = require_positive_int(limit, "limit")
        offset = _decode_offset_cursor(cursor)
        async with self._lock:
            owner_entries = self._entries_by_owner.get(owner)
            items = (
                [entry for entry in owner_entries.values() if cwd is None or entry.cwd == cwd]
                if owner_entries is not None
                else []
            )
        items.sort(key=lambda entry: (entry.updated_at, entry.created_at, entry.session_id), reverse=True)
        sliced = items[offset : offset + page_limit]
        next_cursor = _encode_offset_cursor(offset + page_limit) if offset + page_limit < len(items) else None
        return ACPSessionPage(sessions=tuple(sliced), next_cursor=next_cursor)


class KVACPSessionIndex:
    """Key-value store backed ``ACPSessionIndex`` compatible with Litestar/Vertebra KV stores."""

    def __init__(self, store: Any, *, prefix: str = "vertebra:acp:meta:", ttl_seconds: int = 86_400) -> None:
        self._store = store
        self._prefix = prefix
        self._ttl_seconds = require_positive_int(ttl_seconds, "ttl_seconds")
        self._lock = anyio.Lock()

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Persist session metadata, prune expired owner IDs, and refresh the owner index."""
        async with self._lock:
            await self._store.set(
                self._entry_key(metadata.owner, metadata.session_id),
                encode_json_bytes(metadata),
                expires_in=self._ttl_seconds,
            )
            ids = await self._load_owner_ids(metadata.owner)
            live_ids: list[str] = []
            seen: set[str] = set()
            for sid in ids:
                if sid in seen:
                    continue
                if sid == metadata.session_id:
                    seen.add(sid)
                    live_ids.append(sid)
                    continue
                if await self._store.get(self._entry_key(metadata.owner, sid)) is not None:
                    seen.add(sid)
                    live_ids.append(sid)
            if metadata.session_id not in seen:
                live_ids.append(metadata.session_id)
            await self._store.set(
                self._owner_key(metadata.owner),
                encode_json_bytes(live_ids),
                expires_in=self._ttl_seconds,
            )

    async def get(self, owner: str, session_id: str) -> ACPSessionMetadata | None:
        """Load session metadata from the KV store."""
        raw = await self._store.get(self._entry_key(owner, session_id))
        if raw is None:
            return None
        return cast("ACPSessionMetadata", decode_json(raw, type=ACPSessionMetadata))

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete session metadata and remove its ID from the owner's index."""
        async with self._lock:
            await self._store.delete(self._entry_key(owner, session_id))
            ids = await self._load_owner_ids(owner)
            if session_id in ids:
                remaining = [sid for sid in ids if sid != session_id]
                if remaining:
                    await self._store.set(
                        self._owner_key(owner),
                        encode_json_bytes(remaining),
                        expires_in=self._ttl_seconds,
                    )
                else:
                    await self._store.delete(self._owner_key(owner))

    async def list_sessions(
        self,
        owner: str,
        *,
        cwd: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> ACPSessionPage:
        """List owner sessions from the KV store while pruning missing or expired entries."""
        page_limit = require_positive_int(limit, "limit")
        offset = _decode_offset_cursor(cursor)
        async with self._lock:
            ids = await self._load_owner_ids(owner)
            live_ids: list[str] = []
            items: list[ACPSessionMetadata] = []
            for sid in ids:
                meta = await self.get(owner, sid)
                if meta is None:
                    continue
                live_ids.append(sid)
                if cwd is None or meta.cwd == cwd:
                    items.append(meta)
            if len(live_ids) != len(ids):
                if live_ids:
                    await self._store.set(
                        self._owner_key(owner),
                        encode_json_bytes(live_ids),
                        expires_in=self._ttl_seconds,
                    )
                else:
                    await self._store.delete(self._owner_key(owner))
        items.sort(key=lambda entry: (entry.updated_at, entry.created_at, entry.session_id), reverse=True)
        sliced = items[offset : offset + page_limit]
        next_cursor = _encode_offset_cursor(offset + page_limit) if offset + page_limit < len(items) else None
        return ACPSessionPage(sessions=tuple(sliced), next_cursor=next_cursor)

    def _entry_key(self, owner: str, session_id: str) -> str:
        return f"{self._prefix}entry:{owner}:{session_id}"

    def _owner_key(self, owner: str) -> str:
        return f"{self._prefix}owner:{owner}"

    async def _load_owner_ids(self, owner: str) -> list[str]:
        raw = await self._store.get(self._owner_key(owner))
        if raw is None:
            return []
        decoded = decode_json(raw)
        if isinstance(decoded, list):
            return [str(item) for item in decoded]
        return []


class SQLSpecACPSessionIndex:
    """SQLSpec-backed ``ACPSessionIndex`` storing metadata rows in a validated table."""

    def __init__(self, driver: AsyncDriverAdapterBase, *, table_name: str = "vertebra_acp_sessions") -> None:
        self._driver = driver
        self._table = validate_identifier(table_name)
        self._initialized = False

    async def ensure_table(self) -> None:
        """Create the ACP session metadata table if it does not yet exist."""
        if self._initialized:
            return
        await self._driver.execute(
            f"CREATE TABLE IF NOT EXISTS {self._table} ("
            "owner TEXT NOT NULL, "
            "session_id TEXT NOT NULL, "
            "cwd TEXT NOT NULL, "
            "title TEXT, "
            "mode_id TEXT, "
            "config_json TEXT NOT NULL, "
            "created_at TEXT NOT NULL, "
            "updated_at TEXT NOT NULL, "
            "PRIMARY KEY (owner, session_id))"
        )
        self._initialized = True

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Insert or update a session metadata row."""
        await self.ensure_table()
        config_json = encode_json_bytes(metadata.config_values).decode("utf-8")
        await self._driver.execute(
            f"DELETE FROM {self._table} WHERE owner = :owner AND session_id = :session_id",
            {"owner": metadata.owner, "session_id": metadata.session_id},
        )
        await self._driver.execute(
            f"INSERT INTO {self._table} "
            "(owner, session_id, cwd, title, mode_id, config_json, created_at, updated_at) "
            "VALUES (:owner, :session_id, :cwd, :title, :mode_id, :config_json, :created_at, :updated_at)",
            {
                "owner": metadata.owner,
                "session_id": metadata.session_id,
                "cwd": metadata.cwd,
                "title": metadata.title,
                "mode_id": metadata.mode_id,
                "config_json": config_json,
                "created_at": metadata.created_at,
                "updated_at": metadata.updated_at,
            },
        )

    async def get(self, owner: str, session_id: str) -> ACPSessionMetadata | None:
        """Fetch one session metadata row."""
        await self.ensure_table()
        row = await self._driver.select_one_or_none(
            f"SELECT owner, session_id, cwd, title, mode_id, config_json, created_at, updated_at "
            f"FROM {self._table} WHERE owner = :owner AND session_id = :session_id",
            {"owner": owner, "session_id": session_id},
        )
        return _row_to_metadata(row) if row is not None else None

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete one session metadata row."""
        await self.ensure_table()
        await self._driver.execute(
            f"DELETE FROM {self._table} WHERE owner = :owner AND session_id = :session_id",
            {"owner": owner, "session_id": session_id},
        )

    async def list_sessions(
        self,
        owner: str,
        *,
        cwd: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> ACPSessionPage:
        """Query owner sessions ordered by ``updated_at`` descending."""
        await self.ensure_table()
        page_limit = require_positive_int(limit, "limit")
        offset = _decode_offset_cursor(cursor)
        params: dict[str, Any] = {"owner": owner, "limit": page_limit + 1, "offset": offset}
        where = "WHERE owner = :owner"
        if cwd is not None:
            where += " AND cwd = :cwd"
            params["cwd"] = cwd
        rows = await self._driver.select(
            f"SELECT owner, session_id, cwd, title, mode_id, config_json, created_at, updated_at "
            f"FROM {self._table} {where} ORDER BY updated_at DESC, session_id DESC LIMIT :limit OFFSET :offset",
            params,
        )
        has_more = len(rows) > page_limit
        selected = [_row_to_metadata(row) for row in rows[:page_limit]]
        next_cursor = _encode_offset_cursor(offset + page_limit) if has_more else None
        return ACPSessionPage(sessions=tuple(selected), next_cursor=next_cursor)


def now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(tz=UTC).isoformat()


def _encode_offset_cursor(offset: int) -> str:
    return base64.urlsafe_b64encode(str(offset).encode("ascii")).decode("ascii")


def _decode_offset_cursor(cursor: str | None) -> int:
    if not cursor:
        return 0
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("ascii")
        value = int(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        msg = f"Invalid ACP session cursor: {cursor!r}"
        raise ValueError(msg) from exc
    if value < 0:
        msg = f"Invalid ACP session cursor: {cursor!r}"
        raise ValueError(msg)
    return value


def _row_to_metadata(row: Mapping[str, Any]) -> ACPSessionMetadata:
    raw_cfg = row.get("config_json")
    cfg = decode_json(raw_cfg) if isinstance(raw_cfg, (str, bytes)) and raw_cfg else {}
    return ACPSessionMetadata(
        session_id=str(row["session_id"]),
        owner=str(row["owner"]),
        cwd=str(row["cwd"]),
        title=str(row["title"]) if row.get("title") is not None else None,
        mode_id=str(row["mode_id"]) if row.get("mode_id") is not None else None,
        config_values={str(k): str(v) for k, v in cfg.items()} if isinstance(cfg, Mapping) else {},
        created_at=str(row.get("created_at") or ""),
        updated_at=str(row.get("updated_at") or ""),
    )
