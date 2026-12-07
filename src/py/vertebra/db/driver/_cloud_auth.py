"""Shared cloud database token snapshot, provider protocol, and cache helpers."""

from __future__ import annotations

import inspect
import threading
import time
import weakref
from typing import TYPE_CHECKING, Final, Protocol, runtime_checkable

import anyio
import msgspec
from anyio.lowlevel import RunVar

from vertebra.typing import ImproperConfigurationError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

AZURE_POSTGRES_SCOPE: Final[str] = "https://ossrdbms-aad.database.windows.net/.default"
AZURE_MYSQL_SCOPE: Final[str] = "https://ossrdbms-aad.database.windows.net/.default"
AZURE_MSSQL_SCOPE: Final[str] = "https://database.windows.net/.default"
AZURE_REDIS_SCOPE: Final[str] = "https://redis.azure.com/.default"

__all__ = (
    "AZURE_MSSQL_SCOPE",
    "AZURE_MYSQL_SCOPE",
    "AZURE_POSTGRES_SCOPE",
    "AZURE_REDIS_SCOPE",
    "DatabaseTokenProvider",
    "TokenSnapshot",
    "_reject_awaitable",
    "_resolve_snapshot_async",
    "_resolve_snapshot_sync",
)


class TokenSnapshot(msgspec.Struct, frozen=True, gc=False):
    """Cached cloud database authentication token and its expiration epoch timestamp."""

    token: str
    expires_at: float

    def __repr__(self) -> str:
        """Return a redacted representation that omits the cached token secret."""
        return f"TokenSnapshot(token='<redacted>', expires_at={self.expires_at!r})"


@runtime_checkable
class DatabaseTokenProvider(Protocol):
    """Protocol implemented by short-lived cloud database authentication token providers."""

    def resolve_sync(self, *, force_refresh: bool = False) -> str:
        """Synchronously return a valid token, refreshing if missing, forced, or within margin."""
        ...

    async def resolve_async(self, *, force_refresh: bool = False) -> str:
        """Asynchronously return a valid token, refreshing if missing, forced, or within margin."""
        ...

    def invalidate(self) -> None:
        """Clear any cached token snapshot so the next resolution mints a fresh token."""
        ...


class _TokenCacheSlot:
    """Cached token snapshot plus refresh serialization shared by one frozen token provider.

    `state_lock` guards only the cached-snapshot read and write and is never held across I/O or an
    await, so taking it on an event-loop thread cannot stall the loop. `sync_refresh_lock` keeps one
    `resolve_sync` refresh in flight and is held across network I/O, so only blocking callers take it.
    Async refreshes are serialized per running event loop through `async_refresh_lock()`, because an
    async lock cannot be shared between event loops.
    """

    __slots__ = ("__weakref__", "snapshot", "state_lock", "sync_refresh_lock")

    def __init__(self) -> None:
        self.state_lock = threading.Lock()
        self.sync_refresh_lock = threading.Lock()
        self.snapshot: TokenSnapshot | None = None

    def fresh_token(self, now: float, refresh_margin_seconds: float) -> str | None:
        """Return the cached token when it stays valid beyond the refresh margin."""
        with self.state_lock:
            snap = self.snapshot
        if snap is not None and now + refresh_margin_seconds < snap.expires_at:
            return snap.token
        return None

    def store(self, snapshot: TokenSnapshot) -> None:
        """Replace the cached token snapshot."""
        with self.state_lock:
            self.snapshot = snapshot

    def clear(self) -> None:
        """Discard any cached token snapshot."""
        with self.state_lock:
            self.snapshot = None

    def async_refresh_lock(self) -> anyio.Lock:
        """Return the refresh lock owned by the running event loop, creating it on first use."""
        try:
            loop_locks = _LOOP_REFRESH_LOCKS.get()
        except LookupError:
            loop_locks = weakref.WeakKeyDictionary()
            _LOOP_REFRESH_LOCKS.set(loop_locks)
        lock = loop_locks.get(self)
        if lock is None:
            lock = anyio.Lock()
            loop_locks[self] = lock
        return lock


_LOOP_REFRESH_LOCKS: Final[RunVar[weakref.WeakKeyDictionary[_TokenCacheSlot, anyio.Lock]]] = RunVar(
    "vertebra_db_token_refresh_locks"
)


def _reject_awaitable(raw: object, msg: str) -> None:
    """Close a rejected coroutine and raise `ImproperConfigurationError` when `raw` is awaitable."""
    if not inspect.isawaitable(raw):
        return
    close_coro = getattr(raw, "close", None)
    if callable(close_coro):
        close_coro()
    raise ImproperConfigurationError(msg)


def _resolve_snapshot_sync(
    slot: _TokenCacheSlot,
    clock: Callable[[], float] | None,
    refresh_margin_seconds: float,
    fetch_fn: Callable[[float], TokenSnapshot],
    *,
    force_refresh: bool,
) -> str:
    """Resolve or synchronously mint and cache a `TokenSnapshot` with one sync refresh in flight."""
    now_fn = clock or time.time
    if not force_refresh:
        cached = slot.fresh_token(float(now_fn()), refresh_margin_seconds)
        if cached is not None:
            return cached
    with slot.sync_refresh_lock:
        now = float(now_fn())
        if force_refresh:
            slot.clear()
        else:
            cached = slot.fresh_token(now, refresh_margin_seconds)
            if cached is not None:
                return cached
        snapshot = fetch_fn(now)
        slot.store(snapshot)
        return snapshot.token


async def _resolve_snapshot_async(
    slot: _TokenCacheSlot,
    clock: Callable[[], float] | None,
    refresh_margin_seconds: float,
    fetch_fn: Callable[[float], Awaitable[TokenSnapshot]],
    *,
    force_refresh: bool,
) -> str:
    """Resolve or asynchronously mint and cache a `TokenSnapshot` with one refresh in flight per event loop."""
    now_fn = clock or time.time
    if not force_refresh:
        cached = slot.fresh_token(float(now_fn()), refresh_margin_seconds)
        if cached is not None:
            return cached
    async with slot.async_refresh_lock():
        now = float(now_fn())
        if force_refresh:
            slot.clear()
        else:
            cached = slot.fresh_token(now, refresh_margin_seconds)
            if cached is not None:
                return cached
        snapshot = await fetch_fn(now)
        slot.store(snapshot)
        return snapshot.token
