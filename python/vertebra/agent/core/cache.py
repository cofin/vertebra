"""Bounded thread-safe LRU/TTL cache and deduplication set helpers for agent subsystems."""

import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable
from typing import Final, cast

__all__ = ("BoundedDedupSet", "BoundedTTLCache")

_MISSING: Final[object] = object()


class BoundedTTLCache[K, V]:
    """Thread-safe bounded LRU cache with per-entry monotonic TTL expiration."""

    __slots__ = ("_clock", "_entries", "_lock", "_max_size", "_ttl_seconds")

    def __init__(
        self,
        *,
        max_size: int,
        ttl_seconds: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_size < 1:
            msg = f"max_size must be at least 1, got {max_size}"
            raise ValueError(msg)
        if ttl_seconds is not None and ttl_seconds <= 0:
            msg = f"ttl_seconds must be positive when set, got {ttl_seconds}"
            raise ValueError(msg)
        self._max_size = max_size
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._entries: OrderedDict[K, tuple[V, float | None]] = OrderedDict()
        self._lock = threading.Lock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def __contains__(self, key: object) -> bool:
        with self._lock:
            return self._lookup_locked(cast("K", key), now=self._clock(), touch=False) is not _MISSING

    def get(self, key: K, default: V | None = None, *, now: float | None = None) -> V | None:
        """Return the live value for ``key`` or ``default`` when absent or expired."""
        current = self._clock() if now is None else now
        with self._lock:
            found = self._lookup_locked(key, now=current, touch=True)
            if found is _MISSING:
                return default
            return cast("V", found)

    def set(self, key: K, value: V, *, ttl_seconds: float | None = None, now: float | None = None) -> None:
        """Insert or update ``key`` and evict expired and oldest entries above ``max_size``."""
        current = self._clock() if now is None else now
        effective_ttl = self._ttl_seconds if ttl_seconds is None else ttl_seconds
        expires_at = None if effective_ttl is None else current + effective_ttl
        with self._lock:
            self._prune_expired_locked(current)
            self._entries[key] = (value, expires_at)
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_size:
                self._entries.popitem(last=False)

    def delete(self, key: K) -> V | None:
        """Remove and return the value stored under ``key`` if present."""
        with self._lock:
            entry = self._entries.pop(key, None)
            return None if entry is None else entry[0]

    def clear(self) -> None:
        """Remove all entries from the cache."""
        with self._lock:
            self._entries.clear()

    def _lookup_locked(self, key: K, *, now: float, touch: bool) -> V | object:
        entry = self._entries.get(key)
        if entry is None:
            return _MISSING
        value, expires_at = entry
        if expires_at is not None and expires_at <= now:
            del self._entries[key]
            return _MISSING
        if touch:
            self._entries.move_to_end(key)
        return value

    def _prune_expired_locked(self, now: float) -> None:
        if self._ttl_seconds is None:
            return
        while self._entries:
            oldest_key, (_, expires_at) = next(iter(self._entries.items()))
            if expires_at is None or expires_at > now:
                break
            del self._entries[oldest_key]


class BoundedDedupSet[K]:
    """Thread-safe bounded set of recently seen keys with monotonic TTL expiration."""

    __slots__ = ("_clock", "_lock", "_max_size", "_seen", "_ttl_seconds")

    def __init__(
        self,
        *,
        max_size: int,
        ttl_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_size < 1:
            msg = f"max_size must be at least 1, got {max_size}"
            raise ValueError(msg)
        if ttl_seconds <= 0:
            msg = f"ttl_seconds must be positive, got {ttl_seconds}"
            raise ValueError(msg)
        self._max_size = max_size
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._seen: OrderedDict[K, float] = OrderedDict()
        self._lock = threading.Lock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._seen)

    def __contains__(self, key: object) -> bool:
        with self._lock:
            return key in self._seen

    def keys(self) -> tuple[K, ...]:
        """Return a snapshot of recorded keys in insertion order."""
        with self._lock:
            return tuple(self._seen.keys())

    def seen_or_add(self, key: K, *, now: float | None = None) -> bool:
        """Return ``True`` if ``key`` is still unexpired, otherwise record it and return ``False``.

        Preserves original insertion order on duplicate hits so head-based TTL pruning
        remains monotonic with respect to insertion timestamps.
        """
        current = self._clock() if now is None else now
        with self._lock:
            self._prune_locked(current)
            if key in self._seen:
                return True
            self._seen[key] = current
            self._evict_overflow_locked()
            return False

    def any_seen_or_add(self, keys: Iterable[K], *, now: float | None = None) -> bool:
        """Atomically check ``keys`` and record all of them when none are currently unexpired."""
        key_tuple = tuple(keys)
        if not key_tuple:
            return False
        current = self._clock() if now is None else now
        with self._lock:
            self._prune_locked(current)
            if any(key in self._seen for key in key_tuple):
                return True
            for key in key_tuple:
                self._seen[key] = current
            self._evict_overflow_locked()
            return False

    def clear(self) -> None:
        """Remove all recorded keys."""
        with self._lock:
            self._seen.clear()

    def _prune_locked(self, now: float) -> None:
        cutoff = now - self._ttl_seconds
        while self._seen:
            oldest_key, oldest_ts = next(iter(self._seen.items()))
            if oldest_ts >= cutoff:
                break
            del self._seen[oldest_key]

    def _evict_overflow_locked(self) -> None:
        while len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
