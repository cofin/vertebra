"""Owner-scoped session stores for stateful MCP Streamable HTTP sessions.

``MCPSessionStore`` keeps sessions in process and expires them from the front of their
deadline order. ``CacheMCPSessionStore`` keeps them in a shared cache through awaited,
atomic calls. Both enforce owner isolation, a fixed session lifetime, a capacity limit, and
a reverse index from resource URI to subscribed sessions.
"""

import hashlib
import secrets
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import anyio
import msgspec

from vertebra.agent.mcp._cache_index import (
    CLAIM_LEASE_S,
    CLAIM_WRITE_WINDOW_S,
    CacheSlotIndex,
    SlotPosition,
    claim_revision,
)
from vertebra.agent.mcp.models import MCPLogLevel
from vertebra.cache import AsyncCacheStore
from vertebra.cache._prefix import resolve_relative_key_prefix
from vertebra.typing import VertebraError
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = [
    "CacheMCPSessionStore",
    "MCPSession",
    "MCPSessionStore",
    "SessionLimitExceededError",
]

_INDEX_BUCKETS = 16
_UPDATE_ATTEMPTS = 3
_UPDATE_RETRY_DELAY_S = 0.002
_REMOVAL_MIN_TTL_S = 1.0


class SessionLimitExceededError(VertebraError):
    """Raised when creating a new MCP session would exceed max_sessions capacity."""


class MCPSession(msgspec.Struct, frozen=True, kw_only=True):
    """Immutable snapshot of a stateful MCP protocol session."""

    session_id: str
    """Opaque session identifier exchanged via the `Mcp-Session-Id` header."""
    owner_id: str | None = None
    """Canonical caller ownership key isolating session visibility across principals."""
    protocol_version: str
    """Negotiated MCP protocol version bound to this session."""
    client_capabilities: dict[str, Any] = msgspec.field(default_factory=dict)
    """Client capability dictionary advertised during `initialize`."""
    client_info: dict[str, Any] = msgspec.field(default_factory=dict)
    """Client implementation descriptor advertised during `initialize`."""
    log_level: MCPLogLevel = "info"
    """Active minimum log severity configured via `logging/setLevel`."""
    subscriptions: frozenset[str] = msgspec.field(default_factory=frozenset)
    """Resource URIs currently subscribed to by this session."""
    created_at_unix_ms: int
    """Unix epoch creation timestamp in milliseconds."""
    expires_at_unix_ms: int
    """Unix epoch expiration timestamp in milliseconds."""
    revision: int = 0
    """Number of updates applied to this session since creation."""


class MCPSessionStore:
    """Owner-scoped in-memory session store with a fixed session lifetime and a capacity limit.

    Every session lives ``ttl_seconds`` from creation, so insertion order is deadline order.
    Each call drops expired sessions from the front of that order and stops at the first live
    one. State is guarded by a ``threading.Lock`` held across synchronous work only, so one
    store serves several event loops and free-threaded builds.
    """

    def __init__(
        self,
        ttl_seconds: float = 3600.0,
        max_sessions: int = 10_000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Configure the session lifetime and capacity.

        Args:
            ttl_seconds: Seconds a session lives after creation.
            max_sessions: Maximum number of live sessions.
            clock: Callable returning seconds used for deadlines; defaults to ``time.monotonic``.

        Raises:
            ValueError: When ``ttl_seconds`` is not positive or ``max_sessions`` is negative.
        """
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if max_sessions < 0:
            raise ValueError("max_sessions must be non-negative")
        self.ttl_seconds = float(ttl_seconds)
        self.max_sessions = max_sessions
        self._clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._sessions: OrderedDict[str, tuple[MCPSession, float]] = OrderedDict()
        self._uri_subscribers: dict[str, set[str]] = {}

    async def create(
        self,
        *,
        owner_id: str | None,
        protocol_version: str,
        client_capabilities: Mapping[str, Any] | None = None,
        client_info: Mapping[str, Any] | None = None,
        log_level: MCPLogLevel = "info",
    ) -> MCPSession:
        """Create and persist a new owner-scoped session if within capacity.

        Raises:
            SessionLimitExceededError: When ``max_sessions`` sessions are live.
        """
        now_unix_ms = int(time.time() * 1000)
        session = MCPSession(
            session_id=f"mcp_{secrets.token_hex(16)}",
            owner_id=owner_id,
            protocol_version=protocol_version,
            client_capabilities=dict(client_capabilities) if client_capabilities is not None else {},
            client_info=dict(client_info) if client_info is not None else {},
            log_level=log_level,
            subscriptions=frozenset(),
            created_at_unix_ms=now_unix_ms,
            expires_at_unix_ms=now_unix_ms + int(self.ttl_seconds * 1000),
        )
        with self._lock:
            now = self._clock()
            self._expire_front(now)
            if len(self._sessions) >= self.max_sessions:
                raise SessionLimitExceededError(f"Maximum active MCP sessions ({self.max_sessions}) exceeded")
            self._sessions[session.session_id] = (session, now + self.ttl_seconds)
        return session

    async def get(self, session_id: str, owner_id: str | None) -> MCPSession | None:
        """Retrieve an active session if it exists and matches owner_id exactly."""
        with self._lock:
            entry = self._live_entry(session_id, owner_id)
            return entry[0] if entry is not None else None

    async def update(
        self,
        session_id: str,
        owner_id: str | None,
        *,
        log_level: MCPLogLevel | None = None,
        subscriptions: frozenset[str] | None = None,
    ) -> MCPSession | None:
        """Update mutable session attributes while preserving owner isolation, position, and deadline."""
        with self._lock:
            entry = self._live_entry(session_id, owner_id)
            if entry is None:
                return None
            current, deadline = entry
            next_level = log_level if log_level is not None else current.log_level
            next_subs = subscriptions if subscriptions is not None else current.subscriptions
            if next_subs != current.subscriptions:
                self._remove_subscriptions_from_index(session_id, current.subscriptions - next_subs)
                self._add_subscriptions_to_index(session_id, next_subs - current.subscriptions)
            updated = msgspec.structs.replace(
                current,
                log_level=next_level,
                subscriptions=next_subs,
                revision=current.revision + 1,
            )
            self._sessions[session_id] = (updated, deadline)
            return updated

    async def delete(self, session_id: str, owner_id: str | None) -> MCPSession | None:
        """Delete an active session and clear its subscription index entries."""
        with self._lock:
            entry = self._live_entry(session_id, owner_id)
            if entry is None:
                return None
            session = entry[0]
            del self._sessions[session_id]
            self._remove_subscriptions_from_index(session_id, session.subscriptions)
            return session

    async def subscribed_session_ids(self, uri: str) -> tuple[str, ...]:
        """Return active session IDs currently subscribed to the specified resource URI."""
        with self._lock:
            self._expire_front(self._clock())
            subscribers = self._uri_subscribers.get(uri)
            if not subscribers:
                return ()
            return tuple(sorted(subscribers))

    async def active_session_ids(self) -> tuple[str, ...]:
        """Return all non-expired session IDs currently tracked by the store, oldest first."""
        with self._lock:
            self._expire_front(self._clock())
            return tuple(self._sessions)

    async def active_sessions(self) -> tuple[MCPSession, ...]:
        """Return all non-expired session snapshots currently tracked by the store, oldest first."""
        with self._lock:
            self._expire_front(self._clock())
            return tuple(session for session, _ in self._sessions.values())

    async def log_levels(self, session_ids: Sequence[str]) -> dict[str, MCPLogLevel]:
        """Return the minimum log severity of each live session among ``session_ids``.

        Args:
            session_ids: Session identifiers to look up.

        Returns:
            Mapping of session identifier to log level; expired and unknown identifiers are absent.
        """
        levels: dict[str, MCPLogLevel] = {}
        with self._lock:
            now = self._clock()
            self._expire_front(now)
            for session_id in session_ids:
                entry = self._sessions.get(session_id)
                if entry is not None and not now >= entry[1]:
                    levels[session_id] = entry[0].log_level
        return levels

    def _live_entry(self, session_id: str, owner_id: str | None) -> tuple[MCPSession, float] | None:
        """Return the session and deadline for ``session_id`` when it is live and owned by ``owner_id``.

        The entry's own deadline is checked as well as the front of the queue, so a clock that
        moves backwards between calls cannot return an expired session.
        """
        now = self._clock()
        self._expire_front(now)
        entry = self._sessions.get(session_id)
        if entry is None or now >= entry[1] or entry[0].owner_id != owner_id:
            return None
        return entry

    def _expire_front(self, now: float) -> None:
        """Drop sessions from the front of the deadline order while ``now`` has reached their deadline."""
        sessions = self._sessions
        while sessions:
            session_id = next(iter(sessions))
            session, deadline = sessions[session_id]
            if not now >= deadline:
                return
            del sessions[session_id]
            self._remove_subscriptions_from_index(session_id, session.subscriptions)

    def _remove_subscriptions_from_index(self, session_id: str, subscriptions: frozenset[str]) -> None:
        for uri in subscriptions:
            subscribers = self._uri_subscribers.get(uri)
            if subscribers is not None:
                subscribers.discard(session_id)
                if not subscribers:
                    self._uri_subscribers.pop(uri, None)

    def _add_subscriptions_to_index(self, session_id: str, subscriptions: frozenset[str]) -> None:
        for uri in subscriptions:
            self._uri_subscribers.setdefault(uri, set()).add(session_id)


class CacheMCPSessionStore:
    """Distributed owner-scoped MCP session store backed by AsyncCacheStore.

    The store holds no lock. Each session is one cache item that expires with the session,
    live sessions are listed by a :class:`CacheSlotIndex`, and concurrent updates are ordered
    by a leased claim on the next ``revision``, so workers that share a cache keep every
    session and every change. A worker that stops between its claim and its write blocks
    updates of that one session for ``CLAIM_LEASE_S`` seconds, not for the session's lifetime.

    ``max_sessions`` is never exceeded and can refuse early. ``create`` reserves a place in the
    index, counts, and gives the place back when the count is over the limit, so workers that
    race for the last place admit at most one session and can all be refused. Capacity is
    counted per time bucket, one sixteenth of the session lifetime wide, and an expired
    session keeps counting until its bucket leaves the index, between one and two bucket
    widths after it expires. A worker that stops between reserving a place and storing the
    session leaves that place counted for the same time.
    """

    def __init__(
        self,
        store: AsyncCacheStore | None = None,
        *,
        cache_url: str = "memory://",
        key_prefix: str = "vtb:mcp:sess:",
        default_ttl: float = 3600.0,
        max_sessions: int = 10_000,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Bind the session store to a cache store.

        Args:
            store: Cache store to use; one is created from ``cache_url`` when omitted.
            cache_url: Backend URL of the cache store created when ``store`` is omitted.
            key_prefix: Namespace of this store's keys inside the cache store.
            default_ttl: Seconds a session lives after creation.
            max_sessions: Approximate maximum number of live sessions.
            clock: Callable returning Unix seconds; defaults to ``time.time``. It stamps
                sessions, places them in index buckets, and drives a cache store created
                here. A ``store`` passed in must expire entries on the same clock. When
                given, it also measures revision claim leases, which otherwise run on
                ``time.monotonic``.

        Raises:
            ValueError: When ``default_ttl`` is not positive, ``max_sessions`` is negative, or
                ``key_prefix`` contains ``*``, ``?``, or ``[``.
        """
        if default_ttl <= 0:
            raise ValueError("default_ttl must be positive")
        if max_sessions < 0:
            raise ValueError("max_sessions must be non-negative")
        self.default_ttl = float(default_ttl)
        self.ttl_seconds = self.default_ttl
        self.max_sessions = max_sessions
        self.key_prefix = key_prefix
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._lease_clock: Callable[[], float] = clock if clock is not None else time.monotonic
        self._owns_store = store is None
        self._store: AsyncCacheStore = (
            store
            if store is not None
            else AsyncCacheStore(
                cache_url,
                default_ttl=self.default_ttl,
                key_prefix=key_prefix,
                _clock=clock,
            )
        )
        self._relative_prefix = resolve_relative_key_prefix(self._store, key_prefix, owns_store=self._owns_store)
        self._bucket_width = self.default_ttl / _INDEX_BUCKETS
        self._active = self._index("active")

    async def create(
        self,
        *,
        owner_id: str | None,
        protocol_version: str,
        client_capabilities: Mapping[str, Any] | None = None,
        client_info: Mapping[str, Any] | None = None,
        log_level: MCPLogLevel = "info",
    ) -> MCPSession:
        """Create and persist a new owner-scoped session if within capacity.

        A full store refuses after one count and writes nothing. Otherwise the session
        reserves its place in the index, counts again, and releases the place when workers
        creating at the same moment took the count over the limit.

        Raises:
            SessionLimitExceededError: When the index counts ``max_sessions`` sessions.
        """
        limit_message = f"Maximum active MCP sessions ({self.max_sessions}) exceeded"
        if await self._active.count() >= self.max_sessions:
            raise SessionLimitExceededError(limit_message)
        session_id = f"mcp_{secrets.token_hex(16)}"
        now_unix_ms = int(self._clock() * 1000)
        place = await self._active.append(session_id, at=now_unix_ms / 1000.0)
        if await self._active.count() > self.max_sessions:
            await self._active.mark_removed(place)
            raise SessionLimitExceededError(limit_message)
        session = MCPSession(
            session_id=session_id,
            owner_id=owner_id,
            protocol_version=protocol_version,
            client_capabilities=dict(client_capabilities) if client_capabilities is not None else {},
            client_info=dict(client_info) if client_info is not None else {},
            log_level=log_level,
            subscriptions=frozenset(),
            created_at_unix_ms=now_unix_ms,
            expires_at_unix_ms=now_unix_ms + int(self.default_ttl * 1000),
        )
        await self._store.set(self._item_key(session_id), encode_json_bytes(session), ttl=self.default_ttl)
        return session

    async def get(self, session_id: str, owner_id: str | None) -> MCPSession | None:
        """Retrieve an active session if it exists and matches owner_id exactly."""
        session = await self._load_session(session_id)
        if session is None or session.owner_id != owner_id:
            return None
        return session

    async def update(
        self,
        session_id: str,
        owner_id: str | None,
        *,
        log_level: MCPLogLevel | None = None,
        subscriptions: frozenset[str] | None = None,
    ) -> MCPSession | None:
        """Update mutable session attributes while preserving owner isolation and expiry.

        The writer that claims the next revision stores the record, following the lease
        steps of :func:`claim_revision`. It checks the removal marker that ``delete`` claims
        before and after its write; a write that lands after a delete is removed again and
        the update returns ``None``. A writer that loses the claim, finds the revision
        already written, or outlives its lease reloads the session and applies its change to
        the stored record.

        Raises:
            VertebraError: When three attempts each fail to store the next revision. A
                claim abandoned by a stopped worker causes this for ``CLAIM_LEASE_S`` seconds.
        """
        item_key = self._item_key(session_id)
        for attempt in range(_UPDATE_ATTEMPTS):
            if attempt:
                await anyio.sleep(_UPDATE_RETRY_DELAY_S * attempt)
            current = await self._load_session(session_id)
            if current is None or current.owner_id != owner_id:
                return None
            next_level = log_level if log_level is not None else current.log_level
            next_subs = subscriptions if subscriptions is not None else current.subscriptions
            if next_level == current.log_level and next_subs == current.subscriptions:
                return current
            remaining = current.expires_at_unix_ms / 1000.0 - self._clock()
            if remaining <= 0:
                return None
            revision = current.revision + 1
            claimed_at = self._lease_clock()
            if not await claim_revision(self._store, item_key, revision, ttl=remaining):
                continue
            stored = await self._load_session(session_id)
            if stored is None:
                return None
            if stored.revision != current.revision:
                continue
            remaining = stored.expires_at_unix_ms / 1000.0 - self._clock()
            if remaining <= 0:
                return None
            if self._lease_clock() - claimed_at >= CLAIM_WRITE_WINDOW_S:
                continue
            updated = msgspec.structs.replace(
                stored,
                log_level=next_level,
                subscriptions=next_subs,
                revision=revision,
            )
            if await self._store.get(self._removal_key(session_id)) is not None:
                return None
            await self._store.set(item_key, encode_json_bytes(updated), ttl=remaining)
            if await self._store.get(self._removal_key(session_id)) is not None:
                await self._store.delete(item_key)
                return None
            for uri in next_subs - stored.subscriptions:
                await self._index(_subscription_index_name(uri)).append(session_id)
            if self._lease_clock() - claimed_at >= CLAIM_LEASE_S:
                continue
            return updated
        msg = f"MCP session {session_id!r} changed during {_UPDATE_ATTEMPTS} consecutive update attempts"
        raise VertebraError(msg)

    async def delete(self, session_id: str, owner_id: str | None) -> MCPSession | None:
        """Delete an active session and stop counting it toward capacity.

        The first caller to ``add`` the session's removal marker owns the removal: it deletes
        the record and gives the capacity place back exactly once. Concurrent and repeated
        deletes return ``None``. The marker lives as long as the session would have, and
        ``update`` checks it around its write, so an update racing this delete cannot
        restore the session.
        """
        current = await self._load_session(session_id)
        if current is None or current.owner_id != owner_id:
            return None
        remaining = current.expires_at_unix_ms / 1000.0 - self._clock()
        if not await self._store.add(self._removal_key(session_id), b"1", ttl=max(remaining, _REMOVAL_MIN_TTL_S)):
            return None
        await self._store.delete(self._item_key(session_id))
        bucket = int(current.created_at_unix_ms / 1000.0 // self._bucket_width)
        await self._active.mark_removed(SlotPosition(bucket, 0))
        return current

    async def subscribed_session_ids(self, uri: str) -> tuple[str, ...]:
        """Return active session IDs currently subscribed to the specified resource URI."""
        members = await self._index(_subscription_index_name(uri)).members()
        candidates = list(dict.fromkeys(session_id for _, session_id in members))
        return tuple(
            sorted(
                session.session_id for session in await self._load_sessions(candidates) if uri in session.subscriptions
            )
        )

    async def active_session_ids(self) -> tuple[str, ...]:
        """Return all non-expired session IDs currently tracked by the store, oldest first."""
        return tuple(session.session_id for session in await self.active_sessions())

    async def active_sessions(self) -> tuple[MCPSession, ...]:
        """Return all non-expired session snapshots currently tracked by the store, oldest first."""
        members = await self._active.members()
        return tuple(await self._load_sessions([session_id for _, session_id in reversed(members)]))

    async def log_levels(self, session_ids: Sequence[str]) -> dict[str, MCPLogLevel]:
        """Return the minimum log severity of each live session among ``session_ids``.

        Args:
            session_ids: Session identifiers to look up.

        Returns:
            Mapping of session identifier to log level; expired and unknown identifiers are absent.
        """
        return {session.session_id: session.log_level for session in await self._load_sessions(session_ids)}

    async def aclose(self) -> None:
        """Release the backing AsyncCacheStore if owned by this session store."""
        if self._owns_store:
            await self._store.aclose()

    def _item_key(self, session_id: str) -> str:
        return f"{self._relative_prefix}item:{session_id}"

    def _removal_key(self, session_id: str) -> str:
        return f"{self._relative_prefix}removed:{session_id}"

    def _index(self, name: str) -> CacheSlotIndex:
        """Build the slot index ``name`` under this store's key prefix, one session lifetime long."""
        return CacheSlotIndex(
            self._store,
            f"{self._relative_prefix}{name}",
            horizon_s=self.default_ttl,
            buckets=_INDEX_BUCKETS,
            clock=self._clock,
        )

    async def _load_session(self, session_id: str) -> MCPSession | None:
        raw = await self._store.get(self._item_key(session_id))
        return _decode_session(raw) if raw is not None else None

    async def _load_sessions(self, session_ids: Sequence[str]) -> list[MCPSession]:
        """Load the live sessions among ``session_ids`` in the given order."""
        if not session_ids:
            return []
        keys = [self._item_key(session_id) for session_id in session_ids]
        found = await self._store.get_many(keys)
        return [_decode_session(found[key]) for key in keys if key in found]


def _decode_session(raw: bytes) -> MCPSession:
    session: MCPSession = decode_json(raw, type=MCPSession)
    return session


def _subscription_index_name(uri: str) -> str:
    """Name the slot index that lists sessions subscribed to ``uri``."""
    return f"sub:{hashlib.sha256(uri.encode('utf-8')).hexdigest()[:32]}"
