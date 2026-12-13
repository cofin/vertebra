"""Thread-safe bounded in-memory LRU state and capped logs for ``vertebra.cache``."""

from __future__ import annotations

import collections
import threading
from typing import TYPE_CHECKING

from vertebra.cache._keys import _parse_int_bytes
from vertebra.cache._types import CacheStats

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("_MemoryState",)


class _CappedLog:
    """Bounded append log of one ``memory://`` key."""

    __slots__ = ("entries", "expires_at", "seq")

    def __init__(self, maxlen: int) -> None:
        self.seq = 0
        self.entries: collections.deque[bytes] = collections.deque(maxlen=maxlen)
        self.expires_at: float | None = None


class _MemoryEntry:
    """Mutable LRU entry holding cached bytes and optional clock expiration."""

    __slots__ = ("expires_at", "value")

    def __init__(self, value: bytes, expires_at: float | None) -> None:
        self.value = value
        self.expires_at = expires_at

    def is_expired(self, now: float) -> bool:
        """Return True when the entry has an elapsed expiration timestamp."""
        return self.expires_at is not None and now >= self.expires_at


class _MemoryState:
    """Thread-safe bounded LRU state shared between sync and async memory stores."""

    __slots__ = (
        "capacity",
        "capped",
        "clock",
        "entries",
        "evictions",
        "expirations",
        "hits",
        "lock",
        "misses",
    )

    def __init__(self, capacity: int, clock: Callable[[], float]) -> None:
        self.capacity = capacity
        self.clock = clock
        self.entries: collections.OrderedDict[str, _MemoryEntry] = collections.OrderedDict()
        self.capped: dict[str, _CappedLog] = {}
        self.lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expirations = 0

    def snapshot_entries(self, *, key_prefix: str = "") -> dict[str, tuple[bytes, float | None]]:
        """Copy live entries in least-to-most recently used order."""
        with self.lock:
            self._purge_expired_locked(self.clock())
            return {f"{key_prefix}{key}": (entry.value, entry.expires_at) for key, entry in self.entries.items()}

    def record_hit(self) -> None:
        """Increment hit counter under lock."""
        with self.lock:
            self.hits += 1

    def record_miss(self) -> None:
        """Increment miss counter under lock."""
        with self.lock:
            self.misses += 1

    def get_with_expiry(self, key: str, *, record_stats: bool = True) -> tuple[bytes, float | None] | None:
        """Fetch live bytes and optional expiration timestamp under lock."""
        with self.lock:
            entry = self.entries.get(key)
            if entry is None:
                if record_stats:
                    self.misses += 1
                return None
            expires_at = entry.expires_at
            if expires_at is not None and self.clock() >= expires_at:
                del self.entries[key]
                self.expirations += 1
                if record_stats:
                    self.misses += 1
                return None
            if record_stats:
                self.entries.move_to_end(key)
                self.hits += 1
            return entry.value, expires_at

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``key`` and ``value`` with optional TTL, evicting LRU entries if full."""
        with self.lock:
            if not self.capacity or (effective_ttl is not None and effective_ttl <= 0):
                self.entries.pop(key, None)
                return
            now: float | None = None
            if effective_ttl is not None:
                now = self.clock()
                expires_at: float | None = now + effective_ttl
            else:
                expires_at = None
            existing = self.entries.get(key)
            if existing is not None:
                existing.value = value
                existing.expires_at = expires_at
                self.entries.move_to_end(key)
                return
            self.entries[key] = _MemoryEntry(value=value, expires_at=expires_at)
            if len(self.entries) > self.capacity:
                self._evict_locked(self.clock() if now is None else now)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``key`` only when missing or expired."""
        with self.lock:
            now: float | None = None
            entry = self.entries.get(key)
            if entry is not None:
                if entry.expires_at is not None:
                    now = self.clock()
                    if now >= entry.expires_at:
                        del self.entries[key]
                        self.expirations += 1
                    else:
                        return False
                else:
                    return False
            if not self.capacity or (effective_ttl is not None and effective_ttl <= 0):
                return True
            if effective_ttl is not None:
                if now is None:
                    now = self.clock()
                expires_at: float | None = now + effective_ttl
            else:
                expires_at = None
            self.entries[key] = _MemoryEntry(value=value, expires_at=expires_at)
            if len(self.entries) > self.capacity:
                self._evict_locked(self.clock() if now is None else now)
            return True

    def delete(self, key: str) -> bool:
        """Remove ``key`` and return True if it existed and had not expired."""
        with self.lock:
            entry = self.entries.pop(key, None)
            if entry is None:
                return False
            if entry.expires_at is not None and self.clock() >= entry.expires_at:
                self.expirations += 1
                return False
            return True

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and is unexpired without mutating hit/miss stats."""
        return self.get_with_expiry(key, record_stats=False) is not None

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update TTL on an existing live entry."""
        with self.lock:
            entry = self.entries.get(key)
            if entry is None:
                return False
            now: float | None = None
            if entry.expires_at is not None:
                now = self.clock()
                if now >= entry.expires_at:
                    del self.entries[key]
                    self.expirations += 1
                    return False
            if effective_ttl is not None and effective_ttl <= 0:
                del self.entries[key]
                return True
            if effective_ttl is not None:
                if now is None:
                    now = self.clock()
                entry.expires_at = now + effective_ttl
            else:
                entry.expires_at = None
            self.entries.move_to_end(key)
            return True

    def incr(self, key: str, delta: int, default_ttl: float | None) -> tuple[int, float | None]:
        """Atomically increment integer UTF-8 bytes or initialize with ``delta``."""
        with self.lock:
            now: float | None = None
            entry = self.entries.get(key)
            if entry is not None and entry.expires_at is not None:
                now = self.clock()
                if now >= entry.expires_at:
                    del self.entries[key]
                    self.expirations += 1
                    entry = None
            if entry is not None:
                cur = _parse_int_bytes(entry.value, key)
                new_val = cur + delta
                entry.value = str(new_val).encode("utf-8")
                self.entries.move_to_end(key)
                return new_val, entry.expires_at
            if default_ttl is not None and default_ttl <= 0:
                return delta, None
            if default_ttl is not None:
                if now is None:
                    now = self.clock()
                expires_at: float | None = now + default_ttl
            else:
                expires_at = None
            self.entries[key] = _MemoryEntry(value=str(delta).encode("utf-8"), expires_at=expires_at)
            if len(self.entries) > self.capacity:
                self._evict_locked(self.clock() if now is None else now)
            return delta, expires_at

    def delete_prefix(self, prefix: str) -> int:
        """Remove all live entries whose logical keys start with ``prefix``."""
        with self.lock:
            now = self.clock()
            self._purge_expired_locked(now)
            to_remove = [k for k in self.entries if k.startswith(prefix)]
            for k in to_remove:
                del self.entries[k]
            return len(to_remove)

    def clear(self) -> None:
        """Remove all entries and capped logs from this memory store."""
        with self.lock:
            self.entries.clear()
            self.capped.clear()

    def stats(self) -> CacheStats:
        """Return a snapshot of current memory store counters."""
        with self.lock:
            self._purge_expired_locked(self.clock())
            return CacheStats(
                hits=self.hits,
                misses=self.misses,
                evictions=self.evictions,
                expirations=self.expirations,
                size=len(self.entries),
                capacity=self.capacity,
            )

    def append_capped(self, key: str, value: bytes, maxlen: int, effective_ttl: float | None) -> int:
        """Append to the capped log at ``key`` and return the new entry's sequence."""
        with self.lock:
            now = self.clock()
            log = self._live_capped_locked(key, now)
            if log is None or log.entries.maxlen != maxlen:
                fresh = _CappedLog(maxlen)
                if log is not None:
                    fresh.seq = log.seq
                    fresh.entries.extend(log.entries)
                log = self.capped[key] = fresh
            log.seq += 1
            log.entries.append(value)
            log.expires_at = now + effective_ttl if effective_ttl is not None else None
            return log.seq

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return the last sequence and retained entries of the capped log at ``key``."""
        with self.lock:
            log = self._live_capped_locked(key, self.clock())
            return (0, []) if log is None else (log.seq, list(log.entries))

    def delete_capped(self, key: str) -> bool:
        """Delete the capped log at ``key``, returning whether a live log existed."""
        with self.lock:
            live = self._live_capped_locked(key, self.clock()) is not None
            self.capped.pop(key, None)
            return live

    def _live_capped_locked(self, key: str, now: float) -> _CappedLog | None:
        log = self.capped.get(key)
        if log is not None and log.expires_at is not None and now >= log.expires_at:
            del self.capped[key]
            return None
        return log

    def _purge_expired_locked(self, now: float) -> None:
        expired = [k for k, entry in self.entries.items() if entry.is_expired(now)]
        for k in expired:
            del self.entries[k]
            self.expirations += 1

    def _evict_locked(self, now: float) -> None:
        if len(self.entries) <= self.capacity:
            return
        self._purge_expired_locked(now)
        while len(self.entries) > self.capacity:
            self.entries.popitem(last=False)
            self.evictions += 1
