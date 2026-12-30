"""Synchronous and asynchronous cache storage backends for ``SyncCacheStore`` and ``AsyncCacheStore``."""

import hashlib
import struct
import threading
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

_ENVELOPE_HEADER_BYTES = 24
_OBJECT_INCR_MAX_RETRIES = 16
_INCR_WITH_TTL_SCRIPT = (
    "local existed = redis.call('EXISTS', KEYS[1]); "
    "local v = redis.call('INCRBY', KEYS[1], ARGV[1]); "
    "if existed == 0 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end; "
    "return v"
)
_MSGPACK_DEADLINE_FORMATS: dict[int, tuple[str, int]] = {
    0xCA: (">f", 4),
    0xCB: (">d", 8),
    0xCC: (">B", 1),
    0xCD: (">H", 2),
    0xCE: (">I", 4),
    0xCF: (">Q", 8),
    0xD0: (">b", 1),
    0xD1: (">h", 2),
    0xD2: (">i", 4),
    0xD3: (">q", 8),
}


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


def _decode_envelope_deadline(raw: bytes | bytearray | memoryview) -> tuple[bool, float | None]:
    """Decode the deadline from a 24-byte envelope prefix, returning ``(False, None)`` when a full read is needed."""
    magic_len = len(_keys._ENVELOPE_MAGIC)
    if len(raw) < magic_len or bytes(raw[:magic_len]) != _keys._ENVELOPE_MAGIC:
        raise ValueError("Invalid cache object envelope magic or version")
    if len(raw) < magic_len + 2 or raw[magic_len] != 0x92:
        return False, None
    tag = raw[magic_len + 1]
    if tag == 0xC0:
        return True, None
    if tag <= 0x7F:
        return True, float(tag)
    if tag >= 0xE0:
        return True, float(tag - 256)
    spec = _MSGPACK_DEADLINE_FORMATS.get(tag)
    if spec is not None:
        fmt, width = spec
        if len(raw) >= magic_len + 2 + width:
            return True, float(struct.unpack_from(fmt, raw, magic_len + 2)[0])
    return False, None


class _SyncCacheBackend(Protocol):
    """Internal synchronous backend protocol delegated to by ``SyncCacheStore``."""

    def get(self, key: str) -> bytes | None: ...
    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None: ...
    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None: ...
    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool: ...
    def delete(self, key: str) -> bool: ...
    def has(self, key: str) -> bool: ...
    def touch(self, key: str, effective_ttl: float | None) -> bool: ...
    def incr(self, key: str, delta: int) -> tuple[int, float | None]: ...
    def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None: ...
    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]: ...
    def delete_many(self, unique_keys: "Sequence[str]") -> int: ...
    def delete_prefix(self, prefix: str) -> int: ...
    def clear(self) -> None: ...
    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int: ...
    def read_capped(self, key: str) -> tuple[int, list[bytes]]: ...
    def delete_capped(self, key: str) -> bool: ...
    def stats(self) -> CacheStats: ...
    def record_hit(self) -> None: ...
    def close(self) -> None: ...


class _AsyncCacheBackend(Protocol):
    """Internal asynchronous backend protocol delegated to by ``AsyncCacheStore``."""

    async def remaining_ttl(self, key: str) -> float | None: ...
    async def get(self, key: str) -> bytes | None: ...
    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None: ...
    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None: ...
    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool: ...
    async def delete(self, key: str) -> bool: ...
    async def has(self, key: str) -> bool: ...
    async def touch(self, key: str, effective_ttl: float | None) -> bool: ...
    async def incr(self, key: str, delta: int) -> tuple[int, float | None]: ...
    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None: ...
    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]: ...
    async def delete_many(self, unique_keys: "Sequence[str]") -> int: ...
    async def delete_prefix(self, prefix: str) -> int: ...
    async def clear(self) -> None: ...
    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int: ...
    async def read_capped(self, key: str) -> tuple[int, list[bytes]]: ...
    async def delete_capped(self, key: str) -> bool: ...
    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]": ...
    def stats(self) -> CacheStats: ...
    def record_hit(self) -> None: ...
    async def aclose(self) -> None: ...


class _BaseMemoryBackend:
    """Shared in-memory LRU state, TTL math, and metrics helpers for sync and async backends."""

    __slots__ = ("_clock", "_default_ttl", "_state")

    def __init__(self, state: "_MemoryState", *, default_ttl: float | None, clock: "Callable[[], float]") -> None:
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


class _SyncMemoryBackend(_BaseMemoryBackend):
    """Synchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ()

    get = _BaseMemoryBackend._get_sync
    get_with_ttl = _BaseMemoryBackend._get_with_ttl_sync
    incr = _BaseMemoryBackend._incr_sync
    incr_existing = _BaseMemoryBackend._incr_existing_sync
    get_many = _BaseMemoryBackend._get_many_sync
    delete_many = _BaseMemoryBackend._delete_many_sync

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


class _AsyncMemoryBackend(_BaseMemoryBackend):
    """Asynchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ()

    async def remaining_ttl(self, key: str) -> float | None:
        hit = self._state.get_with_expiry(key, record_stats=False)
        return None if hit is None else self._remaining_ttl(hit[1])

    async def get(self, key: str) -> bytes | None:
        return self._get_sync(key)

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        return self._get_with_ttl_sync(key)

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        self._state.set(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        return self._state.add(key, value, effective_ttl)

    async def delete(self, key: str) -> bool:
        return self._state.delete(key)

    async def has(self, key: str) -> bool:
        return self._state.has(key)

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        return self._state.touch(key, effective_ttl)

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        return self._incr_sync(key, delta)

    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        return self._incr_existing_sync(key, delta)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        return self._get_many_sync(keys)

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        return self._delete_many_sync(unique_keys)

    async def delete_prefix(self, prefix: str) -> int:
        return self._state.delete_prefix(prefix)

    async def clear(self) -> None:
        self._state.clear()

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        del channel
        return self._append_capped_sync(key, value, maxlen=maxlen, effective_ttl=effective_ttl)

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        return self._state.read_capped(key)

    async def delete_capped(self, key: str) -> bool:
        return self._state.delete_capped(key)

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        return None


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

    def _incr_existing_sync(self, key: str, delta: int) -> tuple[int, float | None] | None:
        new_val = self._shm.incr_existing(_keys._encode_shm_key(self._key_prefix, key), delta)
        return None if new_val is None else (new_val, None)

    def _get_many_sync(self, keys: "Sequence[str]") -> dict[str, bytes]:
        return {key: val for key in keys if (val := self._get_sync(key)) is not None}

    def _delete_many_sync(self, unique_keys: "Sequence[str]") -> int:
        return sum(1 for key in unique_keys if self._delete_sync(key))

    def _delete_prefix_sync(self, prefix: str) -> int:
        pattern = self._ns_prefix + prefix.encode("utf-8")
        return 0 if len(pattern) > _keys._SHM_MAX_KEY_BYTES else int(self._shm.invalidate_prefix(pattern))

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
    incr_existing = _BaseSharedBackend._incr_existing_sync
    get_many = _BaseSharedBackend._get_many_sync
    delete_many = _BaseSharedBackend._delete_many_sync
    delete_prefix = _BaseSharedBackend._delete_prefix_sync
    clear = _BaseSharedBackend._clear_sync

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        del key, value, maxlen, effective_ttl, channel
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def delete_capped(self, key: str) -> bool:
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def close(self) -> None:
        self._shm.close()


class _AsyncSharedBackend(_BaseSharedBackend):
    """Asynchronous POSIX shared-memory cache backend holding a non-optional ``SharedCache``."""

    __slots__ = ()

    async def remaining_ttl(self, key: str) -> float | None:
        del key
        return None

    async def get(self, key: str) -> bytes | None:
        return self._get_sync(key)

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        return self._get_with_ttl_sync(key)

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        self._set_sync(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        return self._add_sync(key, value, effective_ttl)

    async def delete(self, key: str) -> bool:
        return self._delete_sync(key)

    async def has(self, key: str) -> bool:
        return self._has_sync(key)

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        return self._touch_sync(key, effective_ttl)

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        return self._incr_sync(key, delta)

    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        return self._incr_existing_sync(key, delta)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        return self._get_many_sync(keys)

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        return self._delete_many_sync(unique_keys)

    async def delete_prefix(self, prefix: str) -> int:
        return self._delete_prefix_sync(prefix)

    async def clear(self) -> None:
        self._clear_sync()

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        del key, value, maxlen, effective_ttl, channel
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    async def delete_capped(self, key: str) -> bool:
        del key
        raise ValueError(_keys._CAPPED_SCHEME_ERROR)

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        self._shm.close()


class _BaseRespBackend:
    """Shared key building, TTL conversion, reply decoding, and stats helpers for RESP backends."""

    __slots__ = ("_capacity", "_default_ttl", "_driver", "_hits", "_key_prefix", "_misses", "_stats_lock")

    def __init__(self, driver: Any, *, key_prefix: str, default_ttl: float | None, capacity: int) -> None:
        self._driver = driver
        self._key_prefix = key_prefix
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._hits = 0
        self._misses = 0
        self._stats_lock = threading.Lock()

    @property
    def driver(self) -> Any:
        """Return the underlying synchronous or asynchronous Redis/Valkey driver."""
        return self._driver

    def stats(self) -> CacheStats:
        """Return a snapshot of RESP backend counters."""
        with self._stats_lock:
            hits = self._hits
            misses = self._misses
        return CacheStats(hits=hits, misses=misses, evictions=0, expirations=0, size=0, capacity=self._capacity)

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        with self._stats_lock:
            self._hits += 1

    def _driver_key(self, key: str) -> str:
        return f"{self._key_prefix}{key}"

    def _record_get(self, raw: bytes | None) -> bytes | None:
        if raw is None:
            with self._stats_lock:
                self._misses += 1
            return None
        with self._stats_lock:
            self._hits += 1
        return raw

    def _remaining_pttl(self, pttl_ms: int) -> float | None:
        return None if pttl_ms < 0 else pttl_ms / 1000.0

    def _decode_pipeline_get_with_ttl(self, replies: "Sequence[Any]") -> tuple[bytes, float | None] | None:
        raw_reply, pttl_reply = replies[0], replies[1]
        if isinstance(raw_reply, Exception):
            raise raw_reply
        if isinstance(pttl_reply, Exception):
            raise pttl_reply
        if raw_reply is None:
            with self._stats_lock:
                self._misses += 1
            return None
        pttl_ms = int(pttl_reply)
        if pttl_ms == -2:
            with self._stats_lock:
                self._misses += 1
            return None
        with self._stats_lock:
            self._hits += 1
        return bytes(raw_reply), self._remaining_pttl(pttl_ms)

    def _decode_incr_existing_reply(self, reply: Any) -> tuple[int, float | None] | None:
        if reply is None or reply is False:
            return None
        new_val = int(reply[0])
        pttl_ms = int(reply[1])
        if pttl_ms == -2:
            return new_val, 0.0
        return new_val, self._remaining_pttl(pttl_ms)

    def _decode_pipeline_gets(self, unique_keys: "Sequence[str]", replies: "Sequence[Any]") -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        hit_inc = 0
        miss_inc = 0
        for key, reply in zip(unique_keys, replies, strict=True):
            if isinstance(reply, Exception):
                raise reply
            if reply is None:
                miss_inc += 1
            else:
                hit_inc += 1
                result[key] = bytes(reply)
        if hit_inc or miss_inc:
            with self._stats_lock:
                self._hits += hit_inc
                self._misses += miss_inc
        return result

    def _scan_pattern(self, prefix: str) -> tuple[str, str]:
        full_prefix = f"{self._key_prefix}{prefix}"
        return full_prefix, f"{_keys._escape_redis_glob(full_prefix)}*"

    def _append_capped_spec(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None
    ) -> tuple[tuple[str, str], tuple[bytes, int, int, str]]:
        px = _keys._resolve_px_ms(effective_ttl) if effective_ttl is not None else 0
        return _keys._capped_driver_keys(f"{self._key_prefix}{key}"), (value, maxlen, px, channel or "")

    def _capped_keys(self, key: str) -> tuple[str, str]:
        return _keys._capped_driver_keys(f"{self._key_prefix}{key}")

    def _raise_if_int_error(self, key: str, exc: Exception) -> None:
        if _keys._is_redis_int_error(exc):
            raise ValueError(f"Cache value for key {key!r} is not a valid integer") from exc


class _SyncRespBackend(_BaseRespBackend):
    """Synchronous Redis/Valkey cache backend holding a non-optional RESP driver."""

    __slots__ = ()
    _driver: "SyncValkeyDriver | SyncRedisDriver"

    @property
    def driver(self) -> "SyncValkeyDriver | SyncRedisDriver":
        return self._driver

    def get(self, key: str) -> bytes | None:
        return self._record_get(self._driver.get(self._driver_key(key)))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        dkey = self._driver_key(key)
        return self._decode_pipeline_get_with_ttl(self._driver.execute_pipeline([("GET", dkey), ("PTTL", dkey)]))

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        dkey = self._driver_key(key)
        if effective_ttl is not None:
            self._driver.set(dkey, value, px=_keys._resolve_px_ms(effective_ttl))
        else:
            self._driver.set(dkey, value)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        dkey = self._driver_key(key)
        if effective_ttl is not None and effective_ttl <= 0:
            return not bool(self._driver.execute_command("EXISTS", dkey))
        if effective_ttl is not None:
            res = self._driver.execute_command("SET", dkey, value, "PX", _keys._resolve_px_ms(effective_ttl), "NX")
        else:
            res = self._driver.execute_command("SET", dkey, value, "NX")
        return res is not None and res is not False

    def delete(self, key: str) -> bool:
        return bool(self._driver.delete(self._driver_key(key)))

    def has(self, key: str) -> bool:
        return bool(self._driver.execute_command("EXISTS", self._driver_key(key)))

    def touch(self, key: str, effective_ttl: float | None) -> bool:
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
        dkey = self._driver_key(key)
        if self._default_ttl is not None and self._default_ttl > 0:
            px_ms = _keys._resolve_px_ms(self._default_ttl)
            try:
                return (
                    int(self._driver.eval_script(_INCR_WITH_TTL_SCRIPT, (dkey,), (str(delta), str(px_ms)))),
                    self._default_ttl,
                )
            except Exception as exc:
                self._raise_if_int_error(key, exc)
                raise
        if self._default_ttl is not None and self._default_ttl <= 0:
            existing = self._driver.get(dkey)
            if existing is None:
                return delta, self._default_ttl
            _keys._parse_int_bytes(existing, key)
        try:
            return int(self._driver.execute_command("INCRBY", dkey, delta)), self._default_ttl
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise

    def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        dkey = self._driver_key(key)
        try:
            reply = self._driver.eval_script(_keys._INCR_EXISTING_SCRIPT, (dkey,), (str(delta),))
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise
        return self._decode_incr_existing_reply(reply)

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        replies = self._driver.execute_pipeline([("GET", self._driver_key(key)) for key in unique_keys])
        return self._decode_pipeline_gets(unique_keys, replies)

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        return int(self._driver.unlink(*(self._driver_key(key) for key in unique_keys)))

    def delete_prefix(self, prefix: str) -> int:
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
        self.delete_prefix("")

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        script_keys, script_args = self._append_capped_spec(
            key, value, maxlen=maxlen, effective_ttl=effective_ttl, channel=channel
        )
        return int(self._driver.eval_script(_keys._APPEND_CAPPED_SCRIPT, script_keys, script_args))

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        return _keys._decode_capped_reply(
            self._driver.eval_script(_keys._READ_CAPPED_SCRIPT, self._capped_keys(key), ())
        )

    def delete_capped(self, key: str) -> bool:
        log_key, seq_key = self._capped_keys(key)
        return bool(self._driver.execute_command("DEL", log_key, seq_key))

    def close(self) -> None:
        self._driver.close()


class _AsyncRespBackend(_BaseRespBackend):
    """Asynchronous Redis/Valkey cache backend holding a non-optional RESP driver."""

    __slots__ = ("_is_valkey",)
    _driver: "AsyncValkeyDriver | AsyncRedisDriver"

    def __init__(
        self,
        driver: "AsyncValkeyDriver | AsyncRedisDriver",
        *,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
        is_valkey: bool,
    ) -> None:
        super().__init__(driver, key_prefix=key_prefix, default_ttl=default_ttl, capacity=capacity)
        self._is_valkey = is_valkey

    @property
    def driver(self) -> "AsyncValkeyDriver | AsyncRedisDriver":
        return self._driver

    async def remaining_ttl(self, key: str) -> float | None:
        pttl = getattr(self._driver, "pttl", None)
        if pttl is None:
            return None
        remaining = await pttl(self._driver_key(key))
        return None if remaining < 0 else float(remaining) / 1000

    async def get(self, key: str) -> bytes | None:
        return self._record_get(await self._driver.get(self._driver_key(key)))

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        dkey = self._driver_key(key)
        return self._decode_pipeline_get_with_ttl(await self._driver.execute_pipeline([("GET", dkey), ("PTTL", dkey)]))

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        dkey = self._driver_key(key)
        if effective_ttl is not None:
            await self._driver.set(dkey, value, px=_keys._resolve_px_ms(effective_ttl))
        else:
            await self._driver.set(dkey, value)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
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
        return bool(await self._driver.delete(self._driver_key(key)))

    async def has(self, key: str) -> bool:
        return bool(await self._driver.execute_command("EXISTS", self._driver_key(key)))

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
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
        dkey = self._driver_key(key)
        if self._default_ttl is not None and self._default_ttl > 0:
            px_ms = _keys._resolve_px_ms(self._default_ttl)
            try:
                return (
                    int(await self._driver.eval_script(_INCR_WITH_TTL_SCRIPT, (dkey,), (str(delta), str(px_ms)))),
                    self._default_ttl,
                )
            except Exception as exc:
                self._raise_if_int_error(key, exc)
                raise
        if self._default_ttl is not None and self._default_ttl <= 0:
            existing = await self._driver.get(dkey)
            if existing is None:
                return delta, self._default_ttl
            _keys._parse_int_bytes(existing, key)
        try:
            return int(await self._driver.execute_command("INCRBY", dkey, delta)), self._default_ttl
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise

    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        dkey = self._driver_key(key)
        try:
            reply = await self._driver.eval_script(_keys._INCR_EXISTING_SCRIPT, (dkey,), (str(delta),))
        except Exception as exc:
            self._raise_if_int_error(key, exc)
            raise
        return self._decode_incr_existing_reply(reply)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return {}
        replies = await self._driver.execute_pipeline([("GET", self._driver_key(key)) for key in unique_keys])
        return self._decode_pipeline_gets(unique_keys, replies)

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        return int(await self._driver.unlink(*(self._driver_key(key) for key in unique_keys)))

    async def delete_prefix(self, prefix: str) -> int:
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
        await self.delete_prefix("")

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        script_keys, script_args = self._append_capped_spec(
            key, value, maxlen=maxlen, effective_ttl=effective_ttl, channel=channel
        )
        return int(await self._driver.eval_script(_keys._APPEND_CAPPED_SCRIPT, script_keys, script_args))

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        reply = await self._driver.eval_script(_keys._READ_CAPPED_SCRIPT, self._capped_keys(key), ())
        return _keys._decode_capped_reply(reply)

    async def delete_capped(self, key: str) -> bool:
        log_key, seq_key = self._capped_keys(key)
        return bool(await self._driver.execute_command("DEL", log_key, seq_key))

    async def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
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
        await self._driver.close()


class _BaseObjectBackend:
    """Shared key encoding, envelope framing, expiry math, and metrics for object-storage backends."""

    __slots__ = (
        "_capacity",
        "_clock",
        "_default_ttl",
        "_expirations",
        "_hits",
        "_misses",
        "_ns_dir",
        "_stats_lock",
        "_store",
    )

    def __init__(
        self, store: Any, *, ns_dir: str, default_ttl: float | None, capacity: int, clock: "Callable[[], float]"
    ) -> None:
        self._store = store
        self._ns_dir = ns_dir
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._clock = clock
        self._hits = 0
        self._misses = 0
        self._expirations = 0
        self._stats_lock = threading.Lock()

    def replace_store(self, store: Any) -> None:
        self._store = store

    def stats(self) -> CacheStats:
        """Return a snapshot of object-storage cache metrics."""
        with self._stats_lock:
            hits = self._hits
            misses = self._misses
            expirations = self._expirations
        return CacheStats(
            hits=hits,
            misses=misses,
            evictions=0,
            expirations=expirations,
            size=0,
            capacity=self._capacity,
        )

    def record_hit(self) -> None:
        """Record an L1 hit against this backend's hit counter."""
        with self._stats_lock:
            self._hits += 1

    def _object_key(self, key: str) -> str:
        return _keys._object_store_key(self._ns_dir, key)

    def _list_prefix(self) -> str:
        return f"{self._ns_dir}/"

    def _deadline_for_ttl(self, effective_ttl: float | None) -> float | None:
        return (self._clock() + effective_ttl) if effective_ttl is not None else None

    def _remaining_ttl(self, deadline: float | None) -> float | None:
        return max(0.0, deadline - self._clock()) if deadline is not None else None

    def _check_deadline_live(self, deadline: float | None) -> bool:
        if deadline is not None and self._clock() >= deadline:
            with self._stats_lock:
                self._expirations += 1
            return False
        return True

    def _check_live(self, found: tuple[float | None, bytes] | None) -> tuple[float | None, bytes] | None:
        if found is None or not self._check_deadline_live(found[0]):
            return None
        return found

    def _record_get_live(self, found: tuple[float | None, bytes] | None) -> bytes | None:
        if found is None:
            with self._stats_lock:
                self._misses += 1
            return None
        with self._stats_lock:
            self._hits += 1
        return found[1]

    def _record_get_with_ttl(self, found: tuple[float | None, bytes] | None) -> tuple[bytes, float | None] | None:
        if found is None:
            with self._stats_lock:
                self._misses += 1
            return None
        with self._stats_lock:
            self._hits += 1
        return found[1], self._remaining_ttl(found[0])

    def _can_reclaim_expired(self, etag: str | None, raw: bytes) -> bool:
        deadline, _ = _keys._decode_envelope(raw)
        return etag is not None and deadline is not None and self._clock() >= deadline

    def _matching_prefix_paths(self, items: "Sequence[Any]", prefix_hex: str) -> list[str]:
        return [
            item.path
            for item in items
            if (item_hex := _keys._object_store_item_hex(self._ns_dir, item.path)) is not None
            and item_hex.startswith(prefix_hex)
        ]

    def _decode_capped_head_entry(self, found: tuple[float | None, bytes] | None) -> tuple[int, int] | None:
        return None if found is None else _keys._decode_capped_head(found[1])

    def _prepare_incr_update(
        self, key: str, delta: int, raw: bytes, *, create: bool
    ) -> tuple[bytes | None, int, float | None] | None:
        deadline, payload = _keys._decode_envelope(raw)
        if not self._check_deadline_live(deadline):
            if not create:
                return None
            if self._default_ttl is not None and self._default_ttl <= 0:
                return None, delta, None
            new_deadline = self._deadline_for_ttl(self._default_ttl)
            return _keys._encode_envelope(str(delta).encode("utf-8"), new_deadline), delta, self._default_ttl
        new_val = _keys._parse_int_bytes(payload, key) + delta
        remaining = self._remaining_ttl(deadline)
        if not create and delta == 0:
            return None, new_val, remaining
        return _keys._encode_envelope(str(new_val).encode("utf-8"), deadline), new_val, remaining

    @staticmethod
    def _meta_snapshot(meta: Any) -> tuple[Any, ...]:
        return (meta.etag, meta.version, meta.last_modified, meta.size, meta.sha256, meta.md5)

    @staticmethod
    def _meta_matches_payload(meta: Any, raw: bytes) -> bool:
        if meta.size != len(raw):
            return False
        if meta.sha256 is not None and hashlib.sha256(raw).hexdigest() != meta.sha256:
            return False
        return meta.md5 is None or hashlib.md5(raw, usedforsecurity=False).hexdigest() == meta.md5


class _SyncObjectBackend(_BaseObjectBackend):
    """Synchronous object-storage cache backend holding a non-optional ``SyncObjectStore``."""

    __slots__ = ()
    _store: "SyncObjectStore"

    @property
    def store(self) -> "SyncObjectStore":
        return self._store

    def get(self, key: str) -> bytes | None:
        return self._record_get_live(self._get_live(key))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        return self._record_get_with_ttl(self._get_live(key))

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        self._put(key, value, effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        if effective_ttl is not None and effective_ttl <= 0:
            return not self._is_live_header(key)
        return self._create(key, _keys._encode_envelope(value, self._deadline_for_ttl(effective_ttl)))

    def delete(self, key: str) -> bool:
        exists, is_live = self._header_state(key)
        if exists:
            self._store.delete(self._object_key(key))
        return is_live

    def has(self, key: str) -> bool:
        return self._is_live_header(key)

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        found = self._get_live(key)
        if found is None:
            return False
        if effective_ttl is not None and effective_ttl <= 0:
            self._store.delete(self._object_key(key))
            return True
        self._put(key, found[1], effective_ttl)
        return True

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        result = self._incr_impl(key, delta, create=True)
        if result is None:
            msg = f"Failed to initialize cache key {key!r}"
            raise RuntimeError(msg)
        return result

    def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        return self._incr_impl(key, delta, create=False)

    def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        return {key: val for key in keys if (val := self.get(key)) is not None}

    def delete_many(self, unique_keys: "Sequence[str]") -> int:
        return sum(1 for key in unique_keys if self.delete(key))

    def delete_prefix(self, prefix: str) -> int:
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
        self.delete_prefix("")

    def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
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
        head = self._capped_head(key)
        if head is None:
            return False
        last = self._capped_top(key, head[0])
        for seq in range(max(1, last - head[1] + 1), last + 1):
            self._delete_raw(_keys._capped_slot_key(key, seq))
        self._delete_raw(_keys._capped_head_key(key))
        return True

    def close(self) -> None:
        self._store.close()

    def _incr_impl(self, key: str, delta: int, *, create: bool) -> tuple[int, float | None] | None:
        store_key = self._object_key(key)
        last_exc: Exception | None = None
        for _ in range(_OBJECT_INCR_MAX_RETRIES):
            try:
                meta = self._store.head(store_key)
                raw = self._store.get(store_key)
                after = self._store.head(store_key)
            except FileNotFoundError:
                if not create:
                    return None
                if self._default_ttl is not None and self._default_ttl <= 0:
                    return delta, None
                envelope = _keys._encode_envelope(str(delta).encode("utf-8"), self._deadline_for_ttl(self._default_ttl))
                try:
                    self._store.put(store_key, envelope, if_not_exists=True)
                except (FileExistsError, PreconditionError) as exc:
                    last_exc = exc
                    continue
                return delta, self._default_ttl
            if not self._meta_matches_payload(meta, raw) or self._meta_snapshot(after) != self._meta_snapshot(meta):
                continue
            prepared = self._prepare_incr_update(key, delta, raw, create=create)
            if prepared is None:
                return None
            envelope_opt, new_val, remaining_ttl = prepared
            if envelope_opt is None:
                return new_val, remaining_ttl
            if meta.etag is None:
                raise PreconditionError(f"Object store did not return an ETag for cache key {key!r}")
            try:
                self._store.put(store_key, envelope_opt, if_match=meta.etag)
            except FileNotFoundError as exc:
                if not create:
                    return None
                last_exc = exc
                continue
            except (PreconditionError, FileExistsError) as exc:
                last_exc = exc
                continue
            return new_val, remaining_ttl
        if last_exc is not None:
            raise last_exc
        raise PreconditionError(
            f"Failed to increment object cache key {key!r} after {_OBJECT_INCR_MAX_RETRIES} retries"
        )

    def _header_state(self, key: str) -> tuple[bool, bool]:
        store_key = self._object_key(key)
        try:
            decoded, deadline = _decode_envelope_deadline(self._store.get_range(store_key, 0, _ENVELOPE_HEADER_BYTES))
            if not decoded:
                deadline, _ = _keys._decode_envelope(self._store.get(store_key))
        except FileNotFoundError:
            return False, False
        return True, self._check_deadline_live(deadline)

    def _is_live_header(self, key: str) -> bool:
        return self._header_state(key)[1]

    def _get_live(self, key: str) -> tuple[float | None, bytes] | None:
        return self._check_live(self._get_any(key))

    def _get_any(self, key: str) -> tuple[float | None, bytes] | None:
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
            if not self._is_live_header(_keys._capped_slot_key(key, top + 1)):
                break
            top += 1
        return top

    def _delete_raw(self, key: str) -> None:
        self._store.delete(self._object_key(key))


class _AsyncObjectBackend(_BaseObjectBackend):
    """Asynchronous object-storage cache backend holding a non-optional ``AsyncObjectStore``."""

    __slots__ = ()
    _store: "AsyncObjectStore"

    @property
    def store(self) -> "AsyncObjectStore":
        return self._store

    async def remaining_ttl(self, key: str) -> float | None:
        del key
        return None

    async def get(self, key: str) -> bytes | None:
        return self._record_get_live(await self._get_live(key))

    async def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        return self._record_get_with_ttl(await self._get_live(key))

    async def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        await self._put(key, value, effective_ttl)

    async def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        if effective_ttl is not None and effective_ttl <= 0:
            return not await self._is_live_header(key)
        return await self._create(key, _keys._encode_envelope(value, self._deadline_for_ttl(effective_ttl)))

    async def delete(self, key: str) -> bool:
        exists, is_live = await self._header_state(key)
        if exists:
            await self._store.delete(self._object_key(key))
        return is_live

    async def has(self, key: str) -> bool:
        return await self._is_live_header(key)

    async def touch(self, key: str, effective_ttl: float | None) -> bool:
        found = await self._get_live(key)
        if found is None:
            return False
        if effective_ttl is not None and effective_ttl <= 0:
            await self._store.delete(self._object_key(key))
            return True
        await self._put(key, found[1], effective_ttl)
        return True

    async def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        result = await self._incr_impl(key, delta, create=True)
        if result is None:
            msg = f"Failed to initialize cache key {key!r}"
            raise RuntimeError(msg)
        return result

    async def incr_existing(self, key: str, delta: int) -> tuple[int, float | None] | None:
        return await self._incr_impl(key, delta, create=False)

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        result: dict[str, bytes] = {}
        for key in keys:
            val = await self.get(key)
            if val is not None:
                result[key] = val
        return result

    async def delete_many(self, unique_keys: "Sequence[str]") -> int:
        removed = 0
        for key in unique_keys:
            if await self.delete(key):
                removed += 1
        return removed

    async def delete_prefix(self, prefix: str) -> int:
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
        await self.delete_prefix("")

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, effective_ttl: float | None, channel: str | None = None
    ) -> int:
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
        head = await self._capped_head(key)
        if head is None:
            return False
        last = await self._capped_top(key, head[0])
        for seq in range(max(1, last - head[1] + 1), last + 1):
            await self._delete_raw(_keys._capped_slot_key(key, seq))
        await self._delete_raw(_keys._capped_head_key(key))
        return True

    def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        del pattern
        raise ValueError("relay_listener requires a redis or valkey cache URL")

    async def aclose(self) -> None:
        self._store.close()

    async def _incr_impl(self, key: str, delta: int, *, create: bool) -> tuple[int, float | None] | None:
        store_key = self._object_key(key)
        last_exc: Exception | None = None
        for _ in range(_OBJECT_INCR_MAX_RETRIES):
            try:
                meta = await self._store.head(store_key)
                raw = await self._store.get(store_key)
                after = await self._store.head(store_key)
            except FileNotFoundError:
                if not create:
                    return None
                if self._default_ttl is not None and self._default_ttl <= 0:
                    return delta, None
                envelope = _keys._encode_envelope(str(delta).encode("utf-8"), self._deadline_for_ttl(self._default_ttl))
                try:
                    await self._store.put(store_key, envelope, if_not_exists=True)
                except (FileExistsError, PreconditionError) as exc:
                    last_exc = exc
                    continue
                return delta, self._default_ttl
            if not self._meta_matches_payload(meta, raw) or self._meta_snapshot(after) != self._meta_snapshot(meta):
                continue
            prepared = self._prepare_incr_update(key, delta, raw, create=create)
            if prepared is None:
                return None
            envelope_opt, new_val, remaining_ttl = prepared
            if envelope_opt is None:
                return new_val, remaining_ttl
            if meta.etag is None:
                raise PreconditionError(f"Object store did not return an ETag for cache key {key!r}")
            try:
                await self._store.put(store_key, envelope_opt, if_match=meta.etag)
            except FileNotFoundError as exc:
                if not create:
                    return None
                last_exc = exc
                continue
            except (PreconditionError, FileExistsError) as exc:
                last_exc = exc
                continue
            return new_val, remaining_ttl
        if last_exc is not None:
            raise last_exc
        raise PreconditionError(
            f"Failed to increment object cache key {key!r} after {_OBJECT_INCR_MAX_RETRIES} retries"
        )

    async def _header_state(self, key: str) -> tuple[bool, bool]:
        store_key = self._object_key(key)
        try:
            decoded, deadline = _decode_envelope_deadline(
                await self._store.get_range(store_key, 0, _ENVELOPE_HEADER_BYTES)
            )
            if not decoded:
                deadline, _ = _keys._decode_envelope(await self._store.get(store_key))
        except FileNotFoundError:
            return False, False
        return True, self._check_deadline_live(deadline)

    async def _is_live_header(self, key: str) -> bool:
        return (await self._header_state(key))[1]

    async def _get_live(self, key: str) -> tuple[float | None, bytes] | None:
        return self._check_live(await self._get_any(key))

    async def _get_any(self, key: str) -> tuple[float | None, bytes] | None:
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
            if not await self._is_live_header(_keys._capped_slot_key(key, top + 1)):
                break
            top += 1
        return top

    async def _delete_raw(self, key: str) -> None:
        await self._store.delete(self._object_key(key))


def _incr_shm_handle(shm: "SharedCache", key_prefix: str, default_ttl: float | None, key: str, delta: int) -> int:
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
        if shm.add(dkey, str(delta).encode("utf-8"), ttl=default_ttl):
            return delta
