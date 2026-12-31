"""Thread-safe bounded in-memory LRU state and capped logs for ``vertebra.cache``."""

import collections
import threading
from typing import TYPE_CHECKING

import msgspec

from vertebra.cache.keys import parse_int_bytes

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

__all__ = ("CacheStats",)


class CacheStats(msgspec.Struct, frozen=True, gc=False):
    """Immutable snapshot of cache hit, miss, eviction, expiration, and capacity counters."""

    hits: int = 0
    misses: int = 0
    evictions: int = 0
    expirations: int = 0
    size: int = 0
    capacity: int = 0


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


class MemoryState:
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

    def __init__(self, capacity: int, clock: "Callable[[], float]") -> None:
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
            entry, _ = self._live_entry_locked(key)
            if entry is None:
                if record_stats:
                    self.misses += 1
                return None
            if record_stats:
                self.entries.move_to_end(key)
                self.hits += 1
            return entry.value, entry.expires_at

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``key`` and ``value`` with optional TTL, evicting LRU entries if full."""
        with self.lock:
            if not self.capacity or (effective_ttl is not None and effective_ttl <= 0):
                self.entries.pop(key, None)
                return
            if effective_ttl is None:
                now = expires_at = None
            else:
                now = self.clock()
                expires_at = now + effective_ttl
            existing = self.entries.get(key)
            if existing is not None:
                existing.value = value
                existing.expires_at = expires_at
                self.entries.move_to_end(key)
                return
            self._insert_locked(key, value, expires_at, now)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``key`` only when missing or expired."""
        with self.lock:
            entry, now = self._live_entry_locked(key)
            if entry is not None:
                return False
            if not self.capacity or (effective_ttl is not None and effective_ttl <= 0):
                return True
            expires_at, now = self._compute_expiry(effective_ttl, now)
            self._insert_locked(key, value, expires_at, now)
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
            entry, now = self._live_entry_locked(key)
            if entry is None:
                return False
            if effective_ttl is not None and effective_ttl <= 0:
                del self.entries[key]
                return True
            entry.expires_at, _ = self._compute_expiry(effective_ttl, now)
            self.entries.move_to_end(key)
            return True

    def incr(self, key: str, delta: int, default_ttl: float | None) -> tuple[int, float | None]:
        """Atomically increment integer UTF-8 bytes or initialize with ``delta``."""
        with self.lock:
            entry, now = self._live_entry_locked(key)
            if entry is not None:
                new_val = parse_int_bytes(entry.value, key) + delta
                entry.value = str(new_val).encode("utf-8")
                self.entries.move_to_end(key)
                return new_val, entry.expires_at
            if default_ttl is not None and default_ttl <= 0:
                return delta, None
            expires_at, now = self._compute_expiry(default_ttl, now)
            self._insert_locked(key, str(delta).encode("utf-8"), expires_at, now)
            return delta, expires_at

    def incr_existing(self, key: str, delta: int = 1) -> tuple[int, float | None] | None:
        """Atomically increment an existing live integer entry without creating missing keys."""
        with self.lock:
            hit = self._incr_existing_locked(key, delta)
            return None if hit is None else (hit[0], hit[1])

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

    def _live_entry_locked(self, key: str) -> tuple[_MemoryEntry | None, float | None]:
        entry = self.entries.get(key)
        if entry is None or entry.expires_at is None:
            return entry, None
        now = self.clock()
        if now >= entry.expires_at:
            del self.entries[key]
            self.expirations += 1
            return None, now
        return entry, now

    def _incr_existing_locked(self, key: str, delta: int) -> tuple[int, float | None, float | None] | None:
        entry, now = self._live_entry_locked(key)
        if entry is None:
            return None
        new_val = parse_int_bytes(entry.value, key) + delta
        if delta != 0:
            entry.value = str(new_val).encode("utf-8")
        self.entries.move_to_end(key)
        return new_val, entry.expires_at, now

    def _compute_expiry(self, ttl: float | None, now: float | None) -> tuple[float | None, float | None]:
        if ttl is None:
            return None, now
        if now is None:
            now = self.clock()
        return now + ttl, now

    def _insert_locked(self, key: str, value: bytes, expires_at: float | None, now: float | None) -> None:
        self.entries[key] = _MemoryEntry(value=value, expires_at=expires_at)
        if len(self.entries) > self.capacity:
            self._evict_locked(self.clock() if now is None else now)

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
        self._purge_expired_locked(now)
        while len(self.entries) > self.capacity:
            self.entries.popitem(last=False)
            self.evictions += 1


class BaseMemoryBackend:
    """Shared in-memory LRU state, TTL math, and metrics helpers for sync and async backends."""

    __slots__ = ("_clock", "_default_ttl", "_state")

    def __init__(self, state: MemoryState, *, default_ttl: float | None, clock: "Callable[[], float]") -> None:
        self._state = state
        self._default_ttl = default_ttl
        self._clock = clock

    def stats(self) -> CacheStats:
        """Return a snapshot of in-memory cache metrics."""
        return self._state.stats()

    def record_hit(self) -> None:
        """Record an L1 hit against the shared memory state."""
        self._state.record_hit()

    def _get_sync(self, key: str) -> bytes | None:
        state = self._state
        with state.lock:
            entry = state.entries.get(key)
            if entry is None:
                state.misses += 1
                return None
            expires_at = entry.expires_at
            if expires_at is not None and state.clock() >= expires_at:
                del state.entries[key]
                state.expirations += 1
                state.misses += 1
                return None
            state.entries.move_to_end(key)
            state.hits += 1
            return entry.value

    def _remaining_ttl(self, expires_at: float | None) -> float | None:
        return max(0.0, expires_at - self._clock()) if expires_at is not None else None

    def _get_with_ttl_sync(self, key: str) -> tuple[bytes, float | None] | None:
        hit = self._state.get_with_expiry(key, record_stats=True)
        return None if hit is None else (hit[0], self._remaining_ttl(hit[1]))

    def _incr_sync(self, key: str, delta: int) -> tuple[int, float | None]:
        new_val, expires_at = self._state.incr(key, delta, self._default_ttl)
        return new_val, self._remaining_ttl(expires_at)

    def _incr_existing_sync(self, key: str, delta: int) -> tuple[int, float | None] | None:
        hit = self._state.incr_existing(key, delta)
        return None if hit is None else (hit[0], self._remaining_ttl(hit[1]))

    def _get_many_sync(self, keys: "Sequence[str]") -> dict[str, bytes]:
        return {key: val for key in keys if (val := self._get_sync(key)) is not None}

    def _delete_many_sync(self, unique_keys: "Sequence[str]") -> int:
        return sum(1 for key in unique_keys if self._state.delete(key))

    def _append_capped_sync(self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None) -> int:
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        return self._state.append_capped(key, value, maxlen, effective_ttl)


class SyncMemoryBackend(BaseMemoryBackend):
    """Synchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ()

    get = BaseMemoryBackend._get_sync
    get_with_ttl = BaseMemoryBackend._get_with_ttl_sync
    incr = BaseMemoryBackend._incr_sync
    incr_existing = BaseMemoryBackend._incr_existing_sync
    get_many = BaseMemoryBackend._get_many_sync
    delete_many = BaseMemoryBackend._delete_many_sync

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        self._state.set(key, value, effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        return self._state.add(key, value, effective_ttl)

    def delete(self, key: str) -> bool:
        return self._state.delete(key)

    def has(self, key: str) -> bool:
        return self._state.has(key)

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        return self._state.touch(key, effective_ttl)

    def delete_prefix(self, prefix: str) -> int:
        return self._state.delete_prefix(prefix)

    def clear(self) -> None:
        self._state.clear()

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        del channel
        return self._append_capped_sync(key, value, maxlen=maxlen, effective_ttl=effective_ttl)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        return self._state.read_capped(key)

    def delete_capped(self, key: str) -> bool:
        return self._state.delete_capped(key)

    def close(self) -> None:
        return None
