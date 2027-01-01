"""Owner-scoped ACP session metadata index backends paired with AgentSessionStore."""

import asyncio
import base64
from collections import OrderedDict
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import msgspec

from vertebra.agent.core.validation import require_positive_int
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


class ACPSessionMetadata(msgspec.Struct, frozen=True, kw_only=True):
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


class ACPSessionPage(msgspec.Struct, frozen=True, kw_only=True):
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
    """In-memory owner-scoped ``ACPSessionIndex`` with per-owner and global capacity bounds."""

    def __init__(self, *, max_sessions: int = 4096, max_total_sessions: int = 65_536) -> None:
        self._max_sessions = require_positive_int(max_sessions, "max_sessions")
        self._max_total_sessions = require_positive_int(max_total_sessions, "max_total_sessions")
        self._entries_by_owner: dict[str, OrderedDict[str, ACPSessionMetadata]] = {}
        self._global_order: OrderedDict[tuple[str, str], None] = OrderedDict()
        self._lock = asyncio.Lock()

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Upsert ``metadata``, bumping recency and enforcing per-owner and global limits."""
        async with self._lock:
            owner = metadata.owner
            session_id = metadata.session_id
            global_key = (owner, session_id)
            owner_entries = self._entries_by_owner.get(owner)
            if owner_entries is not None and session_id in owner_entries:
                owner_entries[session_id] = metadata
                owner_entries.move_to_end(session_id)
                self._global_order.move_to_end(global_key)
                return
            if owner_entries is not None and len(owner_entries) >= self._max_sessions:
                evicted_sid, _ = owner_entries.popitem(last=False)
                self._global_order.pop((owner, evicted_sid), None)
                if not owner_entries:
                    self._entries_by_owner.pop(owner, None)
                    owner_entries = None
            while len(self._global_order) >= self._max_total_sessions:
                oldest_owner, oldest_sid = self._global_order.popitem(last=False)[0]
                oldest_entries = self._entries_by_owner.get(oldest_owner)
                if oldest_entries is not None:
                    oldest_entries.pop(oldest_sid, None)
                    if not oldest_entries:
                        self._entries_by_owner.pop(oldest_owner, None)
                        if oldest_owner == owner:
                            owner_entries = None
            if owner_entries is None:
                owner_entries = OrderedDict()
                self._entries_by_owner[owner] = owner_entries
            owner_entries[session_id] = metadata
            self._global_order[global_key] = None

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
            self._global_order.pop((owner, session_id), None)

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

    def __init__(
        self,
        store: Any,
        *,
        prefix: str = "vertebra:acp:meta:",
        ttl_seconds: int = 86_400,
        max_sessions: int = 4096,
    ) -> None:
        self._store = store
        self._prefix = prefix
        self._ttl_seconds = require_positive_int(ttl_seconds, "ttl_seconds")
        self._max_sessions = require_positive_int(max_sessions, "max_sessions")
        self._lock = asyncio.Lock()

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Persist session metadata and update the bounded owner index.

        Rewrites the owner's ID list without scanning individual entry keys
        while the list stays within ``max_sessions``. When a new insert pushes
        the list past ``max_sessions``, oldest entries are probed up to a
        bounded budget until enough missing entries are removed, and any
        remaining overflow drops the oldest IDs.
        """
        async with self._lock:
            await self._store.set(
                self._entry_key(metadata.owner, metadata.session_id),
                encode_json_bytes(metadata),
                expires_in=self._ttl_seconds,
            )
            ids = await self._load_owner_ids(metadata.owner)
            if metadata.session_id in ids:
                ids = [sid for sid in ids if sid != metadata.session_id]
            ids.append(metadata.session_id)
            if len(ids) > self._max_sessions:
                ids = await self._prune_owner_ids(metadata.owner, ids, keep_id=metadata.session_id)
                if len(ids) > self._max_sessions:
                    ids = ids[-self._max_sessions :]
            await self._store.set(
                self._owner_key(metadata.owner),
                encode_json_bytes(ids),
                expires_in=self._ttl_seconds,
            )

    async def get(self, owner: str, session_id: str) -> ACPSessionMetadata | None:
        """Load session metadata from the KV store."""
        raw = await self._store.get(self._entry_key(owner, session_id))
        if raw is None:
            return None
        return decode_json(raw, type=ACPSessionMetadata)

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
            seen: set[str] = set()
            items: list[ACPSessionMetadata] = []
            for sid in ids:
                if sid in seen:
                    continue
                seen.add(sid)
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

    async def _prune_owner_ids(self, owner: str, ids: list[str], *, keep_id: str) -> list[str]:
        unique_ids = list(dict.fromkeys(ids))
        overflow = len(unique_ids) - self._max_sessions
        if overflow <= 0:
            return unique_ids
        probe_budget = min(len(unique_ids), max(_MIN_PRUNE_PROBES, overflow * _PRUNE_PROBES_PER_OVERFLOW))
        live_ids: list[str] = []
        dropped = 0
        probed = 0
        for idx, sid in enumerate(unique_ids):
            if dropped >= overflow or probed >= probe_budget:
                live_ids.extend(unique_ids[idx:])
                break
            if sid == keep_id:
                live_ids.append(sid)
                continue
            probed += 1
            if await self._store.get(self._entry_key(owner, sid)) is not None:
                live_ids.append(sid)
            else:
                dropped += 1
        return live_ids


class SQLSpecACPSessionIndex:
    """SQLSpec-backed ``ACPSessionIndex`` storing metadata rows in a validated table.

    Uses ``TEXT`` primary keys, ``CREATE INDEX IF NOT EXISTS ... DESC``, and
    ``INSERT ... ON CONFLICT ... DO UPDATE SET ... = EXCLUDED....``. Supported
    dialects are SQLite, PostgreSQL, DuckDB, CockroachDB, and Spanner PostgreSQL.
    """

    def __init__(self, driver: "AsyncDriverAdapterBase", *, table_name: str = "vertebra_acp_sessions") -> None:
        self._driver = driver
        self._table = validate_identifier(table_name)
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._create_table_sql = (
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
        self._create_index_sql = (
            f"CREATE INDEX IF NOT EXISTS idx_{self._table}_owner_updated "
            f"ON {self._table} (owner, updated_at DESC, session_id DESC)"
        )
        self._upsert_sql = (
            f"INSERT INTO {self._table} "
            "(owner, session_id, cwd, title, mode_id, config_json, created_at, updated_at) "
            "VALUES (:owner, :session_id, :cwd, :title, :mode_id, :config_json, :created_at, :updated_at) "
            "ON CONFLICT (owner, session_id) DO UPDATE SET "
            "cwd = EXCLUDED.cwd, "
            "title = EXCLUDED.title, "
            "mode_id = EXCLUDED.mode_id, "
            "config_json = EXCLUDED.config_json, "
            "created_at = EXCLUDED.created_at, "
            "updated_at = EXCLUDED.updated_at"
        )
        self._get_sql = (
            f"SELECT owner, session_id, cwd, title, mode_id, config_json, created_at, updated_at "
            f"FROM {self._table} WHERE owner = :owner AND session_id = :session_id"
        )
        self._delete_sql = f"DELETE FROM {self._table} WHERE owner = :owner AND session_id = :session_id"

    async def ensure_table(self) -> None:
        """Create the ACP session metadata table and owner-recency index if they do not exist."""
        if self._initialized:
            return
        await self._ensure_table_locked()

    async def put(self, metadata: ACPSessionMetadata) -> None:
        """Atomically insert or update a session metadata row."""
        await self.ensure_table()
        config_json = encode_json_bytes(metadata.config_values).decode("utf-8")
        await self._driver.execute(
            self._upsert_sql,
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
            self._get_sql,
            {"owner": owner, "session_id": session_id},
        )
        return _row_to_metadata(row) if row is not None else None

    async def delete(self, owner: str, session_id: str) -> None:
        """Delete one session metadata row."""
        await self.ensure_table()
        await self._driver.execute(
            self._delete_sql,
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

    async def _ensure_table_locked(self) -> None:
        async with self._init_lock:
            if self._initialized:
                return
            await self._driver.execute(self._create_table_sql)
            await self._driver.execute(self._create_index_sql)
            self._initialized = True


def now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(tz=UTC).isoformat()


_MIN_PRUNE_PROBES = 64
_PRUNE_PROBES_PER_OVERFLOW = 8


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
