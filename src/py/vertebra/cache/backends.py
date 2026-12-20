"""Synchronous and asynchronous cache storage backends for ``SyncCacheStore`` and ``AsyncCacheStore``."""

from datetime import timedelta
from typing import TYPE_CHECKING, Any, Protocol

from vertebra.cache import keys as _keys
from vertebra.cache._sql import _AsyncSqlBackend, _SyncSqlBackend
from vertebra.cache._types import CacheStats
from vertebra.typing import PreconditionError
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Sequence

    from vertebra._vertebra import LeaseBroker, SharedCache
    from vertebra.cache._memory import _MemoryState
    from vertebra.db.adapters.redis import AsyncRedisDriver, SyncRedisDriver
    from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver
    from vertebra.storage import AsyncObjectStore, SyncObjectStore

__all__ = (
    "_AsyncCacheBackend",
    "_AsyncMemoryBackend",
    "_AsyncObjectBackend",
    "_AsyncRespBackend",
    "_AsyncSharedBackend",
    "_AsyncSqlBackend",
    "_SyncCacheBackend",
    "_SyncMemoryBackend",
    "_SyncObjectBackend",
    "_SyncRespBackend",
    "_SyncSharedBackend",
    "_SyncSqlBackend",
    "ttl_milliseconds",
    "ttl_seconds",
)


def ttl_milliseconds(expires_in: int | timedelta | None) -> int | None:
    """Round a positive key-value lifetime up to a whole millisecond."""
    if expires_in is None:
        return None
    seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else expires_in
    if seconds <= 0:
        raise ValueError("expires_in must be a positive duration")
    return _keys._resolve_px_ms(seconds)


def ttl_seconds(expires_in: int | timedelta | None) -> float | None:
    """Convert a key-value lifetime to seconds at the driver's precision."""
    ms = ttl_milliseconds(expires_in)
    return None if ms is None else ms / 1000


class _SyncCacheBackend(Protocol):
    """Internal synchronous backend protocol delegated to by ``SyncCacheStore``."""

    def get(self, key: str) -> bytes | None:
        """Return live cached bytes for ``key`` or ``None``, updating backend stats."""
        ...

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Return ``(value, remaining_ttl)`` for ``key`` or ``None``, updating backend stats."""
        ...

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` with an already-resolved positive or ``None`` TTL."""
        ...

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` only when ``key`` is absent or expired."""
        ...

    def delete(self, key: str) -> bool:
        """Delete ``key`` and return whether a live entry was removed."""
        ...

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        ...

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for ``key``."""
        ...

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes at ``key`` and return ``(new_value, remaining_ttl)``."""
        ...

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        ...

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` and return the count removed."""
        ...

    def delete_prefix(self, prefix: str) -> int:
        """Delete all entries matching ``prefix`` within the backend namespace."""
        ...

    def clear(self) -> None:
        """Remove all entries within the backend namespace."""
        ...

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded log at ``key`` and return its 1-based sequence."""
        ...

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded log at ``key``."""
        ...

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded log at ``key`` and return whether it existed."""
        ...

    def stats(self) -> CacheStats:
        """Return a snapshot of backend cache metrics."""
        ...

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        ...

    def close(self) -> None:
        """Release underlying backend resources."""
        ...


class _AsyncCacheBackend(Protocol):
    """Internal asynchronous backend protocol delegated to by ``AsyncCacheStore``."""

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds when available."""
        ...

    async def get(self, key: str) -> bytes | None:
        """Return live cached bytes for ``key`` or ``None``, updating backend stats."""
        ...

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Return ``(value, remaining_ttl)`` for ``key`` or ``None``, updating backend stats."""
        ...

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` with an already-resolved positive or ``None`` TTL."""
        ...

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` only when ``key`` is absent or expired."""
        ...

    async def delete(self, key: str) -> bool:
        """Delete ``key`` and return whether a live entry was removed."""
        ...

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        ...

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or clear the expiration timestamp for ``key``."""
        ...

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes at ``key`` and return ``(new_value, remaining_ttl)``."""
        ...

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        ...

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` and return the count removed."""
        ...

    async def delete_prefix(self, prefix: str) -> int:
        """Delete all entries matching ``prefix`` within the backend namespace."""
        ...

    async def clear(self) -> None:
        """Remove all entries within the backend namespace."""
        ...

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded log at ``key`` and return its 1-based sequence."""
        ...

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded log at ``key``."""
        ...

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded log at ``key`` and return whether it existed."""
        ...

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Yield ``(channel, payload)`` messages matching ``pattern`` on RESP backends."""
        ...

    def stats(self) -> CacheStats:
        """Return a snapshot of backend cache metrics."""
        ...

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        ...

    async def aclose(self) -> None:
        """Asynchronously release underlying backend resources."""
        ...


class _BaseMemoryBackend:
    """Shared in-memory LRU state, TTL math, and metrics helpers for sync and async backends."""

    __slots__ = ("_clock", "_default_ttl", "_state")

    def __init__(
        self,
        state: "_MemoryState",
        *,
        default_ttl: float | None,
        clock: "Callable[[], float]",
    ) -> None:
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
        """Return live cached bytes for ``key`` or ``None``, updating memory stats."""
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
        if hit is None:
            return None
        value, expires_at = hit
        return value, self._remaining_ttl(expires_at)

    def _incr_sync(self, key: str, delta: int) -> tuple[int, float | None]:
        new_val, expires_at = self._state.incr(key, delta, self._default_ttl)
        return new_val, self._remaining_ttl(expires_at)

    def _get_many_sync(self, keys: "Sequence[str]") -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        for key in keys:
            val = self._get_sync(key)
            if val is not None:
                result[key] = val
        return result

    def _delete_many_sync(self, unique_keys: "Sequence[str]") -> int:
        removed = 0
        for key in unique_keys:
            if self._state.delete(key):
                removed += 1
        return removed

    def _append_capped_sync(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
    ) -> int:
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        return self._state.append_capped(key, value, maxlen, effective_ttl)


class _SyncMemoryBackend(_BaseMemoryBackend):
    """Synchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ()

    get = _BaseMemoryBackend._get_sync
    get_with_ttl = _BaseMemoryBackend._get_with_ttl_sync
    incr = _BaseMemoryBackend._incr_sync
    get_many = _BaseMemoryBackend._get_many_sync
    delete_many = _BaseMemoryBackend._delete_many_sync

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` in memory with optional TTL."""
        self._state.set(key, value, effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` only when ``key`` is absent or expired."""
        return self._state.add(key, value, effective_ttl)

    def delete(self, key: str) -> bool:
        """Remove ``key`` and return True if a live entry was removed."""
        return self._state.delete(key)

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        return self._state.has(key)

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update the expiration timestamp for ``key``."""
        return self._state.touch(key, effective_ttl)

    def delete_prefix(self, prefix: str) -> int:
        """Remove all live entries whose logical keys start with ``prefix``."""
        return self._state.delete_prefix(prefix)

    def clear(self) -> None:
        """Remove all entries and capped logs from this memory backend."""
        self._state.clear()

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded in-memory log at ``key``."""
        del channel
        return self._append_capped_sync(key, value, maxlen=maxlen, effective_ttl=effective_ttl)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded in-memory log at ``key``."""
        return self._state.read_capped(key)

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded in-memory log at ``key``."""
        return self._state.delete_capped(key)

    def close(self) -> None:
        """No-op close for in-memory cache backend."""


class _AsyncMemoryBackend(_BaseMemoryBackend):
    """Asynchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ()

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds when available."""
        hit = self._state.get_with_expiry(key, record_stats=False)
        return None if hit is None else self._remaining_ttl(hit[1])

    async def get(self, key: str) -> bytes | None:
        """Return live cached bytes for ``key`` or ``None``, updating memory stats."""
        return self._get_sync(key)

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Return ``(value, remaining_ttl)`` for ``key`` or ``None``."""
        return self._get_with_ttl_sync(key)

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` in memory with optional TTL."""
        self._state.set(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` only when ``key`` is absent or expired."""
        return self._state.add(key, value, effective_ttl)

    async def delete(self, key: str) -> bool:
        """Remove ``key`` and return True if a live entry was removed."""
        return self._state.delete(key)

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        return self._state.has(key)

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update the expiration timestamp for ``key``."""
        return self._state.touch(key, effective_ttl)

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes at ``key`` and return ``(new_value, remaining_ttl)``."""
        return self._incr_sync(key, delta)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        return self._get_many_sync(keys)

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` and return the count removed."""
        return self._delete_many_sync(unique_keys)

    async def delete_prefix(self, prefix: str) -> int:
        """Remove all live entries whose logical keys start with ``prefix``."""
        return self._state.delete_prefix(prefix)

    async def clear(self) -> None:
        """Remove all entries and capped logs from this memory backend."""
        self._state.clear()

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded in-memory log at ``key``."""
        del channel
        return self._append_capped_sync(key, value, maxlen=maxlen, effective_ttl=effective_ttl)

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded in-memory log at ``key``."""
        return self._state.read_capped(key)

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded in-memory log at ``key``."""
        return self._state.delete_capped(key)

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Reject relay subscriptions on ``memory://`` stores."""
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        """No-op close for in-memory cache backend."""


class _BaseSharedBackend:
    """Shared POSIX shared-memory key encoding, operations, and stats helpers."""

    __slots__ = ("_capacity", "_default_ttl", "_key_prefix", "_max_value_bytes", "_ns_prefix", "_shm")

    def __init__(
        self,
        shm: "SharedCache",
        *,
        key_prefix: str,
        ns_prefix: bytes,
        max_value_bytes: int,
        default_ttl: float | None,
        capacity: int,
    ) -> None:
        self._shm = shm
        self._key_prefix = key_prefix
        self._ns_prefix = ns_prefix
        self._max_value_bytes = max_value_bytes
        self._default_ttl = default_ttl
        self._capacity = capacity

    def stats(self) -> CacheStats:
        """Return a snapshot of shared-memory cache metrics."""
        raw = self._shm.stats()
        return CacheStats(
            hits=raw.hits,
            misses=raw.misses,
            evictions=raw.evictions,
            expirations=raw.expirations,
            size=0,
            capacity=self._capacity,
        )

    def record_hit(self) -> None:
        """No-op L1 hit hook because SHM stats come directly from the shared segment."""

    def attach_lease_table(self, broker: "LeaseBroker") -> None:
        """Attach a ``LeaseBroker`` shared-memory channel table for invalidation frames."""
        self._shm.attach_lease_table(broker)

    def drain_invalidations(self, max_frames: int = 64) -> list[bytes]:
        """Drain pending invalidation frames from the attached SHM channel ring."""
        return self._shm.drain_invalidations(max_frames)

    def _get_sync(self, key: str) -> bytes | None:
        return self._shm.get(_keys._encode_shm_key(self._key_prefix, key))

    def _get_with_ttl_sync(self, key: str) -> tuple[bytes, float | None] | None:
        raw = self._shm.get(_keys._encode_shm_key(self._key_prefix, key))
        return (raw, None) if raw is not None else None

    def _set_sync(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if len(value) > self._max_value_bytes:
            self._shm.delete(shm_key)
        else:
            self._shm.set(shm_key, value, ttl=effective_ttl)

    def _add_sync(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if effective_ttl is not None and effective_ttl <= 0:
            return not self._shm.has_key(shm_key)
        if len(value) > self._max_value_bytes:
            return False
        return bool(self._shm.add(shm_key, value, ttl=effective_ttl))

    def _delete_sync(self, key: str) -> bool:
        return bool(self._shm.delete(_keys._encode_shm_key(self._key_prefix, key)))

    def _has_sync(self, key: str) -> bool:
        return bool(self._shm.has_key(_keys._encode_shm_key(self._key_prefix, key)))

    def _touch_sync(self, key: str, effective_ttl: float | None) -> bool:
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if effective_ttl is not None and effective_ttl <= 0:
            return bool(self._shm.delete(shm_key))
        return bool(self._shm.touch(shm_key, ttl=effective_ttl))

    def _incr_sync(self, key: str, delta: int) -> tuple[int, float | None]:
        return _incr_shm_handle(self._shm, self._key_prefix, self._default_ttl, key, delta), self._default_ttl

    def _get_many_sync(self, keys: "Sequence[str]") -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        for key in keys:
            val = self._get_sync(key)
            if val is not None:
                result[key] = val
        return result

    def _delete_many_sync(self, unique_keys: "Sequence[str]") -> int:
        removed = 0
        for key in unique_keys:
            if self._delete_sync(key):
                removed += 1
        return removed

    def _delete_prefix_sync(self, prefix: str) -> int:
        pattern = self._ns_prefix + prefix.encode("utf-8")
        if len(pattern) > _keys._SHM_MAX_KEY_BYTES:
            return 0
        return int(self._shm.invalidate_prefix(pattern))

    def _clear_sync(self) -> None:
        self._shm.invalidate_prefix(self._ns_prefix)


class _SyncSharedBackend(_BaseSharedBackend):
    """Synchronous POSIX shared-memory cache backend holding a non-optional ``SharedCache``."""

    __slots__ = ()

    get = _BaseSharedBackend._get_sync
    get_with_ttl = _BaseSharedBackend._get_with_ttl_sync
    set = _BaseSharedBackend._set_sync
    add = _BaseSharedBackend._add_sync
    delete = _BaseSharedBackend._delete_sync
    has = _BaseSharedBackend._has_sync
    touch = _BaseSharedBackend._touch_sync
    incr = _BaseSharedBackend._incr_sync
    get_many = _BaseSharedBackend._get_many_sync
    delete_many = _BaseSharedBackend._delete_many_sync
    delete_prefix = _BaseSharedBackend._delete_prefix_sync
    clear = _BaseSharedBackend._clear_sync

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Reject capped appends on ``shm://`` stores."""
        del key, value, maxlen, effective_ttl, channel
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Reject capped reads on ``shm://`` stores."""
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def delete_capped(self, key: str) -> bool:
        """Reject capped deletes on ``shm://`` stores."""
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def close(self) -> None:
        """Release the POSIX shared-memory handle."""
        self._shm.close()


class _AsyncSharedBackend(_BaseSharedBackend):
    """Asynchronous POSIX shared-memory cache backend holding a non-optional ``SharedCache``."""

    __slots__ = ()

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds when available."""
        return None

    async def get(self, key: str) -> bytes | None:
        """Retrieve cached bytes for ``key`` from shared memory."""
        return self._get_sync(key)

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve cached bytes for ``key`` from shared memory without remaining TTL."""
        return self._get_with_ttl_sync(key)

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` in shared memory or evict ``key`` when ``value`` exceeds the SHM limit."""
        self._set_sync(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` into shared memory only when ``key`` is absent or expired."""
        return self._add_sync(key, value, effective_ttl)

    async def delete(self, key: str) -> bool:
        """Delete ``key`` from shared memory."""
        return self._delete_sync(key)

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists in shared memory and has not expired."""
        return self._has_sync(key)

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or remove the shared-memory entry for ``key``."""
        return self._touch_sync(key, effective_ttl)

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment an integer entry in shared memory."""
        return self._incr_sync(key, delta)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live shared-memory entries among ``keys``."""
        return self._get_many_sync(keys)

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` from shared memory."""
        return self._delete_many_sync(unique_keys)

    async def delete_prefix(self, prefix: str) -> int:
        """Invalidate all shared-memory entries matching ``prefix`` within the namespace."""
        return self._delete_prefix_sync(prefix)

    async def clear(self) -> None:
        """Invalidate all shared-memory entries within this namespace."""
        self._clear_sync()

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Reject capped appends on ``shm://`` stores."""
        del key, value, maxlen, effective_ttl, channel
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Reject capped reads on ``shm://`` stores."""
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    async def delete_capped(self, key: str) -> bool:
        """Reject capped deletes on ``shm://`` stores."""
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Reject relay subscriptions on ``shm://`` stores."""
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        """Release the POSIX shared-memory handle."""
        self._shm.close()


class _BaseRespBackend:
    """Shared key building, TTL conversion, reply decoding, and stats helpers for RESP backends."""

    __slots__ = ("_capacity", "_default_ttl", "_hits", "_key_prefix", "_misses")

    def __init__(
        self,
        *,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
    ) -> None:
        self._key_prefix = key_prefix
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._hits = 0
        self._misses = 0

    def stats(self) -> CacheStats:
        """Return a snapshot of RESP backend counters."""
        return CacheStats(
            hits=self._hits,
            misses=self._misses,
            evictions=0,
            expirations=0,
            size=0,
            capacity=self._capacity,
        )

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        self._hits += 1

    def _driver_key(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _record_get(self, raw: bytes | None) -> bytes | None:
        if raw is None:
            self._misses += 1
            return None
        self._hits += 1
        return raw

    def _remaining_pttl(self, pttl_ms: int) -> float | None:
        return pttl_ms / 1000.0 if pttl_ms > 0 else None

    def _decode_pipeline_gets(self, unique_keys: "Sequence[str]", replies: "Sequence[Any]") -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        for key, reply in zip(unique_keys, replies, strict=True):
            if isinstance(reply, Exception):
                raise reply
            if reply is None:
                self._misses += 1
            else:
                self._hits += 1
                result[key] = bytes(reply)
        return result

    def _scan_pattern(self, prefix: str) -> tuple[str, str]:
        full_prefix = f"{self._key_prefix}{prefix}"
        return full_prefix, f"{_keys._escape_redis_glob(full_prefix)}*"

    def _append_capped_spec(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None,
    ) -> tuple[tuple[str, str], tuple[bytes, int, int, str]]:
        px = _keys._resolve_px_ms(effective_ttl) if effective_ttl is not None else 0
        return _keys._capped_driver_keys(f"{self._key_prefix}{key}"), (value, maxlen, px, channel or "")

    def _capped_keys(self, key: str) -> tuple[str, str]:
        return _keys._capped_driver_keys(f"{self._key_prefix}{key}")

    def _raise_if_int_error(self, key: str, exc: Exception) -> None:
        if _keys._is_redis_int_error(exc):
            msg = f"Cache value for key {key!r} is not a valid integer"
            raise ValueError(msg) from exc


class _SyncRespBackend(_BaseRespBackend):
    """Synchronous Redis/Valkey cache backend holding a non-optional RESP driver."""

    __slots__ = ("_driver",)

    def __init__(
        self,
        driver: "SyncValkeyDriver | SyncRedisDriver",
        *,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
    ) -> None:
        super().__init__(key_prefix=key_prefix, default_ttl=default_ttl, capacity=capacity)
        self._driver = driver

    @property
    def driver(self) -> "SyncValkeyDriver | SyncRedisDriver":
        """Return the underlying synchronous Redis or Valkey driver."""
        return self._driver

    def get(self, key: str) -> bytes | None:
        """Fetch ``key`` from the RESP server and update hit/miss counters."""
        return self._record_get(self._driver.get(self._driver_key(key)))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Fetch ``key`` and its remaining TTL from the RESP server."""
        dkey = self._driver_key(key)
        raw = self._record_get(self._driver.get(dkey))
        if raw is None:
            return None
        pttl_ms = self._driver.pttl(dkey)
        if pttl_ms == -2:
            return None
        return raw, self._remaining_pttl(pttl_ms)

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` with optional millisecond ``PX`` expiry."""
        dkey = self._driver_key(key)
        if effective_ttl is not None:
            self._driver.set(dkey, value, px=_keys._resolve_px_ms(effective_ttl))
        else:
            self._driver.set(dkey, value)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` using ``SET ... NX`` when ``key`` is absent."""
        dkey = self._driver_key(key)
        if effective_ttl is not None and effective_ttl <= 0:
            return not bool(self._driver.execute_command("EXISTS", dkey))
        if effective_ttl is not None:
            res = self._driver.execute_command("SET", dkey, value, "PX", _keys._resolve_px_ms(effective_ttl), "NX")
        else:
            res = self._driver.execute_command("SET", dkey, value, "NX")
        return res is not None and res is not False

    def delete(self, key: str) -> bool:
        """Delete ``key`` from the RESP server."""
        return bool(self._driver.delete(self._driver_key(key)))

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists on the RESP server."""
        return bool(self._driver.execute_command("EXISTS", self._driver_key(key)))

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update or persist the TTL for ``key`` on the RESP server."""
        dkey = self._driver_key(key)
        if effective_ttl is not None and effective_ttl <= 0:
            return bool(self._driver.delete(dkey))
        if effective_ttl is not None:
            return bool(self._driver.execute_command("PEXPIRE", dkey, _keys._resolve_px_ms(effective_ttl)))
        if not self._driver.execute_command("EXISTS", dkey):
            return False
        self._driver.execute_command("PERSIST", dkey)
        return True

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Atomically increment ``key`` by ``delta`` on the RESP server."""
        dkey = self._driver_key(key)
        if self._default_ttl is not None and self._default_ttl > 0:
            created = self._driver.execute_command(
                "SET", dkey, str(delta).encode("utf-8"), "PX", _keys._resolve_px_ms(self._default_ttl), "NX"
            )
            if created is not None and created is not False:
                return delta, self._default_ttl
        elif self._default_ttl is not None and self._default_ttl <= 0:
            existing = self._driver.get(dkey)
            if existing is None:
                return delta, self._default_ttl
            _keys._parse_int_bytes(existing, key)
        try:
            return int(self._driver.execute_command("INCRBY", dkey, delta)), self._default_ttl
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Fetch all unique ``keys`` in one pipelined round trip."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        replies = self._driver.execute_pipeline([("GET", self._driver_key(key)) for key in unique_keys])
        return self._decode_pipeline_gets(unique_keys, replies)

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Unlink all deduplicated ``unique_keys`` in one command."""
        dkeys = [self._driver_key(key) for key in unique_keys]
        return int(self._driver.unlink(*dkeys))

    def delete_prefix(self, prefix: str) -> int:
        """Scan and unlink all keys matching ``key_prefix + prefix``."""
        full_prefix, match = self._scan_pattern(prefix)
        cursor = 0
        removed = 0
        while True:
            cursor, batch = self._driver.scan(cursor, match=match, count=500)
            matched = [item for item in batch if item.startswith(full_prefix)]
            if matched:
                removed += int(self._driver.unlink(*matched))
            if cursor == 0:
                break
        return removed

    def clear(self) -> None:
        """Delete all keys within this store's ``key_prefix`` namespace."""
        self.delete_prefix("")

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded log at ``key`` via a single Lua script call."""
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        script_keys, script_args = self._append_capped_spec(
            key, value, maxlen=maxlen, effective_ttl=effective_ttl, channel=channel
        )
        return int(self._driver.eval_script(_keys._APPEND_CAPPED_SCRIPT, script_keys, script_args))

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Read the bounded log sequence and entries at ``key`` via a single Lua script call."""
        reply = self._driver.eval_script(_keys._READ_CAPPED_SCRIPT, self._capped_keys(key), ())
        return _keys._decode_capped_reply(reply)

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded log and sequence keys at ``key``."""
        log_key, seq_key = self._capped_keys(key)
        return bool(self._driver.execute_command("DEL", log_key, seq_key))

    def close(self) -> None:
        """Close the underlying synchronous RESP driver."""
        self._driver.close()


class _AsyncRespBackend(_BaseRespBackend):
    """Asynchronous Redis/Valkey cache backend holding a non-optional RESP driver."""

    __slots__ = ("_driver", "_is_valkey")

    def __init__(
        self,
        driver: "AsyncValkeyDriver | AsyncRedisDriver",
        *,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
        is_valkey: bool,
    ) -> None:
        super().__init__(key_prefix=key_prefix, default_ttl=default_ttl, capacity=capacity)
        self._driver = driver
        self._is_valkey = is_valkey

    @property
    def driver(self) -> "AsyncValkeyDriver | AsyncRedisDriver":
        """Return the underlying asynchronous Redis or Valkey driver."""
        return self._driver

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds when available."""
        pttl = getattr(self._driver, "pttl", None)
        if pttl is None:
            return None
        remaining = await pttl(self._driver_key(key))
        return None if remaining < 0 else float(remaining) / 1000

    async def get(self, key: str) -> bytes | None:
        """Fetch ``key`` from the RESP server and update hit/miss counters."""
        return self._record_get(await self._driver.get(self._driver_key(key)))

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Fetch ``key`` and its remaining TTL from the RESP server."""
        dkey = self._driver_key(key)
        raw = self._record_get(await self._driver.get(dkey))
        if raw is None:
            return None
        pttl = getattr(self._driver, "pttl", None)
        if pttl is None:
            return raw, None
        remaining = await pttl(dkey)
        if remaining == -2:
            return None
        return raw, None if remaining < 0 else remaining / 1000

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` with optional millisecond ``PX`` expiry."""
        dkey = self._driver_key(key)
        if effective_ttl is not None:
            await self._driver.set(dkey, value, px=_keys._resolve_px_ms(effective_ttl))
        else:
            await self._driver.set(dkey, value)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` using ``SET ... NX`` when ``key`` is absent."""
        dkey = self._driver_key(key)
        execute = getattr(self._driver, "execute_command", None)
        if effective_ttl is not None and effective_ttl <= 0:
            return not await self.has(key)
        px = _keys._resolve_px_ms(effective_ttl) if effective_ttl is not None else None
        if execute is None:
            set_value: Any = self._driver.set
            res = await set_value(dkey, value, px=px, nx=True)
        elif px is None:
            res = await execute("SET", dkey, value, "NX")
        else:
            res = await execute("SET", dkey, value, "PX", px, "NX")
        return res is not None and res is not False

    async def delete(self, key: str) -> bool:
        """Delete ``key`` from the RESP server."""
        return bool(await self._driver.delete(self._driver_key(key)))

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists on the RESP server."""
        return bool(await self._driver.execute_command("EXISTS", self._driver_key(key)))

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update or persist the TTL for ``key`` on the RESP server."""
        dkey = self._driver_key(key)
        if effective_ttl is not None and effective_ttl <= 0:
            return bool(await self._driver.delete(dkey))
        if effective_ttl is not None:
            return bool(await self._driver.execute_command("PEXPIRE", dkey, _keys._resolve_px_ms(effective_ttl)))
        if not await self._driver.execute_command("EXISTS", dkey):
            return False
        await self._driver.execute_command("PERSIST", dkey)
        return True

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Atomically increment ``key`` by ``delta`` on the RESP server."""
        dkey = self._driver_key(key)
        if self._default_ttl is not None and self._default_ttl > 0:
            created = await self._driver.execute_command(
                "SET", dkey, str(delta).encode("utf-8"), "PX", _keys._resolve_px_ms(self._default_ttl), "NX"
            )
            if created is not None and created is not False:
                return delta, self._default_ttl
        elif self._default_ttl is not None and self._default_ttl <= 0:
            existing = await self._driver.get(dkey)
            if existing is None:
                return delta, self._default_ttl
            _keys._parse_int_bytes(existing, key)
        try:
            return int(await self._driver.execute_command("INCRBY", dkey, delta)), self._default_ttl
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` from the RESP server."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = await self.get(key)
            if val is not None:
                result[key] = val
        return result

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Unlink all deduplicated ``unique_keys`` in one command."""
        dkeys = [self._driver_key(key) for key in unique_keys]
        return int(await self._driver.unlink(*dkeys))

    async def delete_prefix(self, prefix: str) -> int:
        """Scan and unlink all keys matching ``key_prefix + prefix``."""
        full_prefix, match = self._scan_pattern(prefix)
        cursor = 0
        removed = 0
        while True:
            cursor, batch = await self._driver.scan(cursor, match=match, count=500)
            matched = [item for item in batch if item.startswith(full_prefix)]
            if matched:
                removed += int(await self._driver.unlink(*matched))
            if cursor == 0:
                break
        return removed

    async def clear(self) -> None:
        """Delete all keys within this store's ``key_prefix`` namespace."""
        await self.delete_prefix("")

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded log at ``key`` via a single Lua script call."""
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        script_keys, script_args = self._append_capped_spec(
            key, value, maxlen=maxlen, effective_ttl=effective_ttl, channel=channel
        )
        return int(await self._driver.eval_script(_keys._APPEND_CAPPED_SCRIPT, script_keys, script_args))

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Read the bounded log sequence and entries at ``key`` via a single Lua script call."""
        reply = await self._driver.eval_script(_keys._READ_CAPPED_SCRIPT, self._capped_keys(key), ())
        return _keys._decode_capped_reply(reply)

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded log and sequence keys at ``key``."""
        log_key, seq_key = self._capped_keys(key)
        return bool(await self._driver.execute_command("DEL", log_key, seq_key))

    async def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Yield ``(channel, payload)`` for every message on channels matching ``pattern``."""
        if self._is_valkey:
            notify = ensure_module(
                "vertebra.db.adapters.valkey.notify", package="vertebra-core[valkey]", extra="valkey"
            )
            source: Any = notify.AsyncValkeyNotificationSource(
                driver=self._driver, config=notify.ValkeyNotifyConfig(patterns=(pattern,))
            )
        else:
            notify = ensure_module("vertebra.db.adapters.redis.notify", package="vertebra-core[redis]", extra="redis")
            source = notify.AsyncRedisNotificationSource(
                driver=self._driver, config=notify.RedisNotifyConfig(patterns=(pattern,))
            )
        try:
            async for event in source.listen():
                yield event.channel, event.payload
        finally:
            await source.aclose()

    async def aclose(self) -> None:
        """Asynchronously close the underlying RESP driver."""
        await self._driver.close()


class _BaseObjectBackend:
    """Shared key encoding, envelope framing, expiry math, and metrics for object-storage backends."""

    __slots__ = ("_capacity", "_clock", "_default_ttl", "_expirations", "_hits", "_misses", "_ns_dir")

    def __init__(
        self,
        *,
        ns_dir: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
    ) -> None:
        self._ns_dir = ns_dir
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._clock = clock
        self._hits = 0
        self._misses = 0
        self._expirations = 0

    def stats(self) -> CacheStats:
        """Return a snapshot of object-storage cache metrics."""
        return CacheStats(
            hits=self._hits,
            misses=self._misses,
            evictions=0,
            expirations=self._expirations,
            size=0,
            capacity=self._capacity,
        )

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        self._hits += 1

    def _object_key(self, key: str) -> str:
        return _keys._object_store_key(self._ns_dir, key)

    def _list_prefix(self) -> str:
        return f"{self._ns_dir}/"

    def _deadline_for_ttl(self, effective_ttl: float | None) -> float | None:
        return (self._clock() + effective_ttl) if effective_ttl is not None else None

    def _remaining_ttl(self, deadline: float | None) -> float | None:
        return max(0.0, deadline - self._clock()) if deadline is not None else None

    def _check_live(self, found: tuple[float | None, bytes] | None) -> tuple[float | None, bytes] | None:
        if found is None:
            return None
        deadline, payload = found
        if deadline is not None and self._clock() >= deadline:
            self._expirations += 1
            return None
        return deadline, payload

    def _record_get_live(self, found: tuple[float | None, bytes] | None) -> bytes | None:
        if found is None:
            self._misses += 1
            return None
        self._hits += 1
        return found[1]

    def _record_get_with_ttl(self, found: tuple[float | None, bytes] | None) -> tuple[bytes, float | None] | None:
        if found is None:
            self._misses += 1
            return None
        self._hits += 1
        deadline, payload = found
        return payload, self._remaining_ttl(deadline)

    def _can_reclaim_expired(self, etag: str | None, raw: bytes) -> bool:
        deadline, _ = _keys._decode_envelope(raw)
        return etag is not None and deadline is not None and self._clock() >= deadline

    def _matching_prefix_paths(self, items: "Sequence[Any]", prefix_hex: str) -> list[str]:
        paths: list[str] = []
        for item in items:
            item_hex = _keys._object_store_item_hex(self._ns_dir, item.path)
            if item_hex is not None and item_hex.startswith(prefix_hex):
                paths.append(item.path)
        return paths

    def _decode_capped_head_entry(self, found: tuple[float | None, bytes] | None) -> tuple[int, int] | None:
        return None if found is None else _keys._decode_capped_head(found[1])


class _SyncObjectBackend(_BaseObjectBackend):
    """Synchronous object-storage cache backend holding a non-optional ``SyncObjectStore``."""

    __slots__ = ("_store",)

    def __init__(
        self,
        store: "SyncObjectStore",
        *,
        ns_dir: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
    ) -> None:
        super().__init__(ns_dir=ns_dir, default_ttl=default_ttl, capacity=capacity, clock=clock)
        self._store = store

    @property
    def store(self) -> "SyncObjectStore":
        """Return the underlying synchronous object store handle."""
        return self._store

    def replace_store(self, store: "SyncObjectStore") -> None:
        """Replace the underlying object store handle in place."""
        self._store = store

    def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from object storage."""
        return self._record_get_live(self._get_live(key))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(payload, remaining_ttl)`` for ``key`` from object storage."""
        return self._record_get_with_ttl(self._get_live(key))

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Write an enveloped object for ``key`` with optional TTL."""
        self._put(key, value, effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Conditionally create an enveloped object for ``key`` when absent or expired."""
        if effective_ttl is not None and effective_ttl <= 0:
            return self._get_live(key) is None
        return self._create(key, _keys._encode_envelope(value, self._deadline_for_ttl(effective_ttl)))

    def delete(self, key: str) -> bool:
        """Delete ``key`` from object storage, returning whether a live object existed."""
        existed = self._get_live(key) is not None
        if existed:
            self._store.delete(self._object_key(key))
        return existed

    def has(self, key: str) -> bool:
        """Return True if a live object exists for ``key``."""
        return self._get_live(key) is not None

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or remove an existing live object for ``key``."""
        found = self._get_live(key)
        if found is None:
            return False
        _, payload = found
        if effective_ttl is not None and effective_ttl <= 0:
            self._store.delete(self._object_key(key))
            return True
        self._put(key, payload, effective_ttl)
        return True

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes stored at ``key`` in object storage."""
        found = self._get_live(key)
        if found is None:
            if self._default_ttl is not None and self._default_ttl <= 0:
                return delta, None
            self._put(key, str(delta).encode("utf-8"), self._default_ttl)
            return delta, self._default_ttl
        deadline, payload = found
        new_val = _keys._parse_int_bytes(payload, key) + delta
        self._put_deadline(key, str(new_val).encode("utf-8"), deadline)
        return new_val, self._remaining_ttl(deadline)

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = self.get(key)
            if val is not None:
                result[key] = val
        return result

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` from object storage."""
        removed = 0
        for key in unique_keys:
            if self.delete(key):
                removed += 1
        return removed

    def delete_prefix(self, prefix: str) -> int:
        """Delete all objects in the namespace whose logical keys start with ``prefix``."""
        prefix_hex = prefix.encode("utf-8").hex()
        cursor: str | None = None
        removed = 0
        while True:
            items, cursor = self._store.list_page(self._list_prefix(), cursor=cursor, limit=1000)
            for path in self._matching_prefix_paths(items, prefix_hex):
                self._store.delete(path)
                removed += 1
            if cursor is None:
                break
        return removed

    def clear(self) -> None:
        """Delete all objects within this namespace."""
        self.delete_prefix("")

    def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded object-storage log at ``key`` using conditional creates."""
        del channel
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        deadline = self._deadline_for_ttl(effective_ttl)
        head = self._capped_head(key)
        seq = head[0] + 1 if head is not None else 1
        envelope = _keys._encode_envelope(value, deadline)
        for _ in range(_keys._CAPPED_PROBES):
            if self._create(_keys._capped_slot_key(key, seq), envelope):
                break
            seq += 1
        else:
            raise RuntimeError(f"capped log {key!r} found no free slot after {_keys._CAPPED_PROBES} probes")
        self._put_deadline(_keys._capped_head_key(key), f"{seq}:{maxlen}".encode("ascii"), deadline)
        if seq > maxlen:
            self._delete_raw(_keys._capped_slot_key(key, seq - maxlen))
        return seq

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded object-storage log at ``key``."""
        head = self._capped_head(key)
        if head is None:
            return 0, []
        last = self._capped_top(key, head[0])
        entries: list[bytes] = []
        for seq in range(last, max(0, last - head[1]), -1):
            found = self._get_any(_keys._capped_slot_key(key, seq))
            if found is None:
                break
            entries.append(found[1])
        entries.reverse()
        return last, entries

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded object-storage log and head metadata for ``key``."""
        head = self._capped_head(key)
        if head is None:
            return False
        last = self._capped_top(key, head[0])
        for seq in range(max(1, last - head[1] + 1), last + 1):
            self._delete_raw(_keys._capped_slot_key(key, seq))
        self._delete_raw(_keys._capped_head_key(key))
        return True

    def close(self) -> None:
        """Close the underlying synchronous object store handle."""
        self._store.close()

    def _get_live(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for a live object, treating an expired one as missing."""
        return self._check_live(self._get_any(key))

    def _get_any(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for ``key`` whether or not its deadline has passed."""
        try:
            raw = self._store.get(self._object_key(key))
        except FileNotFoundError:
            return None
        return _keys._decode_envelope(raw)

    def _put(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        self._put_deadline(key, value, self._deadline_for_ttl(effective_ttl))

    def _put_deadline(self, key: str, value: bytes, deadline: float | None) -> None:
        self._store.put(self._object_key(key), _keys._encode_envelope(value, deadline))

    def _create(self, key: str, envelope: bytes) -> bool:
        """Create ``key`` only when absent or expired, returning whether this call created it."""
        store_key = self._object_key(key)
        for _ in range(2):
            try:
                self._store.put(store_key, envelope, if_not_exists=True)
            except FileExistsError:
                pass
            else:
                return True
            try:
                etag = self._store.head(store_key).etag
                raw = self._store.get(store_key)
            except FileNotFoundError:
                continue
            if not self._can_reclaim_expired(etag, raw):
                return False
            try:
                self._store.put(store_key, envelope, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError):
                return False
            return True
        return False

    def _capped_head(self, key: str) -> tuple[int, int] | None:
        return self._decode_capped_head_entry(self._get_live(_keys._capped_head_key(key)))

    def _capped_top(self, key: str, head_seq: int) -> int:
        top = head_seq
        for _ in range(_keys._CAPPED_PROBES):
            if self._get_live(_keys._capped_slot_key(key, top + 1)) is None:
                break
            top += 1
        return top

    def _delete_raw(self, key: str) -> None:
        """Delete the object behind ``key`` regardless of its deadline."""
        self._store.delete(self._object_key(key))


class _AsyncObjectBackend(_BaseObjectBackend):
    """Asynchronous object-storage cache backend holding a non-optional ``AsyncObjectStore``."""

    __slots__ = ("_store",)

    def __init__(
        self,
        store: "AsyncObjectStore",
        *,
        ns_dir: str,
        default_ttl: float | None,
        capacity: int,
        clock: "Callable[[], float]",
    ) -> None:
        super().__init__(ns_dir=ns_dir, default_ttl=default_ttl, capacity=capacity, clock=clock)
        self._store = store

    @property
    def store(self) -> "AsyncObjectStore":
        """Return the underlying asynchronous object store handle."""
        return self._store

    def replace_store(self, store: "AsyncObjectStore") -> None:
        """Replace the underlying object store handle in place."""
        self._store = store

    async def remaining_ttl(self, key: str) -> float | None:
        """Return the remaining lifetime in seconds when available."""
        return None

    async def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from object storage."""
        return self._record_get_live(await self._get_live(key))

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(payload, remaining_ttl)`` for ``key`` from object storage."""
        return self._record_get_with_ttl(await self._get_live(key))

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Write an enveloped object for ``key`` with optional TTL."""
        await self._put(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Conditionally create an enveloped object for ``key`` when absent or expired."""
        if effective_ttl is not None and effective_ttl <= 0:
            return await self._get_live(key) is None
        return await self._create(key, _keys._encode_envelope(value, self._deadline_for_ttl(effective_ttl)))

    async def delete(self, key: str) -> bool:
        """Delete ``key`` from object storage, returning whether a live object existed."""
        existed = await self._get_live(key) is not None
        if existed:
            await self._store.delete(self._object_key(key))
        return existed

    async def has(self, key: str) -> bool:
        """Return True if a live object exists for ``key``."""
        return await self._get_live(key) is not None

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or remove an existing live object for ``key``."""
        found = await self._get_live(key)
        if found is None:
            return False
        _, payload = found
        if effective_ttl is not None and effective_ttl <= 0:
            await self._store.delete(self._object_key(key))
            return True
        await self._put(key, payload, effective_ttl)
        return True

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes stored at ``key`` in object storage."""
        found = await self._get_live(key)
        if found is None:
            if self._default_ttl is not None and self._default_ttl <= 0:
                return delta, None
            await self._put(key, str(delta).encode("utf-8"), self._default_ttl)
            return delta, self._default_ttl
        deadline, payload = found
        new_val = _keys._parse_int_bytes(payload, key) + delta
        await self._put_deadline(key, str(new_val).encode("utf-8"), deadline)
        return new_val, self._remaining_ttl(deadline)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = await self.get(key)
            if val is not None:
                result[key] = val
        return result

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        """Delete all deduplicated ``unique_keys`` from object storage."""
        removed = 0
        for key in unique_keys:
            if await self.delete(key):
                removed += 1
        return removed

    async def delete_prefix(self, prefix: str) -> int:
        """Delete all objects in the namespace whose logical keys start with ``prefix``."""
        prefix_hex = prefix.encode("utf-8").hex()
        cursor: str | None = None
        removed = 0
        while True:
            items, cursor = await self._store.list_page(self._list_prefix(), cursor=cursor, limit=1000)
            for path in self._matching_prefix_paths(items, prefix_hex):
                await self._store.delete(path)
                removed += 1
            if cursor is None:
                break
        return removed

    async def clear(self) -> None:
        """Delete all objects within this namespace."""
        await self.delete_prefix("")

    async def append_capped(
        self,
        key: str,
        value: bytes,
        *,
        maxlen: int,
        effective_ttl: float | None,
        channel: str | None = None,
    ) -> int:
        """Append ``value`` to the bounded object-storage log at ``key`` using conditional creates."""
        del channel
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        deadline = self._deadline_for_ttl(effective_ttl)
        head = await self._capped_head(key)
        seq = head[0] + 1 if head is not None else 1
        envelope = _keys._encode_envelope(value, deadline)
        for _ in range(_keys._CAPPED_PROBES):
            if await self._create(_keys._capped_slot_key(key, seq), envelope):
                break
            seq += 1
        else:
            raise RuntimeError(f"capped log {key!r} found no free slot after {_keys._CAPPED_PROBES} probes")
        await self._put_deadline(_keys._capped_head_key(key), f"{seq}:{maxlen}".encode("ascii"), deadline)
        if seq > maxlen:
            await self._delete_raw(_keys._capped_slot_key(key, seq - maxlen))
        return seq

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded object-storage log at ``key``."""
        head = await self._capped_head(key)
        if head is None:
            return 0, []
        last = await self._capped_top(key, head[0])
        entries: list[bytes] = []
        for seq in range(last, max(0, last - head[1]), -1):
            found = await self._get_any(_keys._capped_slot_key(key, seq))
            if found is None:
                break
            entries.append(found[1])
        entries.reverse()
        return last, entries

    async def delete_capped(self, key: str) -> bool:
        """Delete the bounded object-storage log and head metadata for ``key``."""
        head = await self._capped_head(key)
        if head is None:
            return False
        last = await self._capped_top(key, head[0])
        for seq in range(max(1, last - head[1] + 1), last + 1):
            await self._delete_raw(_keys._capped_slot_key(key, seq))
        await self._delete_raw(_keys._capped_head_key(key))
        return True

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Reject relay subscriptions on object-storage stores."""
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        """Close the underlying asynchronous object store handle."""
        self._store.close()

    async def _get_live(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for a live object, treating an expired one as missing."""
        return self._check_live(await self._get_any(key))

    async def _get_any(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for ``key`` whether or not its deadline has passed."""
        try:
            raw = await self._store.get(self._object_key(key))
        except FileNotFoundError:
            return None
        return _keys._decode_envelope(raw)

    async def _put(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        await self._put_deadline(key, value, self._deadline_for_ttl(effective_ttl))

    async def _put_deadline(self, key: str, value: bytes, deadline: float | None) -> None:
        await self._store.put(self._object_key(key), _keys._encode_envelope(value, deadline))

    async def _create(self, key: str, envelope: bytes) -> bool:
        """Create ``key`` only when absent or expired, returning whether this call created it."""
        store_key = self._object_key(key)
        for _ in range(2):
            try:
                await self._store.put(store_key, envelope, if_not_exists=True)
            except FileExistsError:
                pass
            else:
                return True
            try:
                etag = (await self._store.head(store_key)).etag
                raw = await self._store.get(store_key)
            except FileNotFoundError:
                continue
            if not self._can_reclaim_expired(etag, raw):
                return False
            try:
                await self._store.put(store_key, envelope, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError):
                return False
            return True
        return False

    async def _capped_head(self, key: str) -> tuple[int, int] | None:
        return self._decode_capped_head_entry(await self._get_live(_keys._capped_head_key(key)))

    async def _capped_top(self, key: str, head_seq: int) -> int:
        top = head_seq
        for _ in range(_keys._CAPPED_PROBES):
            if await self._get_live(_keys._capped_slot_key(key, top + 1)) is None:
                break
            top += 1
        return top

    async def _delete_raw(self, key: str) -> None:
        """Delete the object behind ``key`` regardless of its deadline."""
        await self._store.delete(self._object_key(key))


def _incr_shm_handle(
    shm: "SharedCache",
    key_prefix: str,
    default_ttl: float | None,
    key: str,
    delta: int,
) -> int:
    """Atomically increment an integer entry in a POSIX shared-memory cache handle."""
    dkey = _keys._encode_shm_key(key_prefix, key)
    while True:
        existing = shm.get(dkey)
        if existing is not None:
            _keys._parse_int_bytes(existing, key)
            return int(shm.incr(dkey, delta))
        if default_ttl is not None and default_ttl <= 0:
            return delta
        if default_ttl is None:
            return int(shm.incr(dkey, delta))
        encoded = str(delta).encode("utf-8")
        if shm.add(dkey, encoded, ttl=default_ttl):
            return delta
