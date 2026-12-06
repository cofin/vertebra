"""Synchronous cache storage backends for ``SyncCacheStore``."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from vertebra.cache import _keys
from vertebra.cache._types import CacheStats
from vertebra.typing import PreconditionError

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from vertebra._vertebra import ShmCache
    from vertebra.cache._memory import _MemoryState
    from vertebra.db.adapters.redis._sync import SyncRedisDriver
    from vertebra.db.adapters.valkey._sync import SyncValkeyDriver
    from vertebra.storage._store import SyncObjectStore

__all__ = ()


def _incr_shm_handle(
    shm: ShmCache,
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

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        ...

    def delete_many(self, unique_keys: Sequence[str]) -> int:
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


class _SyncMemoryBackend:
    """Synchronous in-memory LRU cache backend backed by a non-optional ``_MemoryState``."""

    __slots__ = ("_clock", "_default_ttl", "_state")

    def __init__(
        self,
        state: _MemoryState,
        *,
        default_ttl: float | None,
        clock: Callable[[], float],
    ) -> None:
        self._state = state
        self._default_ttl = default_ttl
        self._clock = clock

    def get(self, key: str) -> bytes | None:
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

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Return ``(value, remaining_ttl)`` for ``key`` or ``None``."""
        hit = self._state.get_with_expiry(key, record_stats=True)
        if hit is None:
            return None
        value, expires_at = hit
        remaining = max(0.0, expires_at - self._clock()) if expires_at is not None else None
        return value, remaining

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

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment integer bytes at ``key`` and return ``(new_value, remaining_ttl)``."""
        new_val, expires_at = self._state.incr(key, delta, self._default_ttl)
        remaining = max(0.0, expires_at - self._clock()) if expires_at is not None else None
        return new_val, remaining

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = self.get(key)
            if val is not None:
                result[key] = val
        return result

    def delete_many(self, unique_keys: Sequence[str]) -> int:
        """Delete all deduplicated ``unique_keys`` and return the count removed."""
        removed = 0
        for key in unique_keys:
            if self._state.delete(key):
                removed += 1
        return removed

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
        if effective_ttl is not None and effective_ttl <= 0:
            return 0
        return self._state.append_capped(key, value, maxlen, effective_ttl)

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return ``(last_seq, entries)`` for the bounded in-memory log at ``key``."""
        return self._state.read_capped(key)

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded in-memory log at ``key``."""
        return self._state.delete_capped(key)

    def stats(self) -> CacheStats:
        """Return a snapshot of in-memory cache metrics."""
        return self._state.stats()

    def record_hit(self) -> None:
        """Record an L1 hit against the shared memory state."""
        self._state.record_hit()

    def close(self) -> None:
        """No-op close for in-memory cache backend."""


class _SyncShmBackend:
    """Synchronous POSIX shared-memory cache backend holding a non-optional ``ShmCache``."""

    __slots__ = ("_capacity", "_default_ttl", "_key_prefix", "_max_value_bytes", "_ns_prefix", "_shm")

    def __init__(
        self,
        shm: ShmCache,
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

    def get(self, key: str) -> bytes | None:
        """Retrieve cached bytes for ``key`` from shared memory."""
        return self._shm.get(_keys._encode_shm_key(self._key_prefix, key))

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve cached bytes for ``key`` from shared memory without remaining TTL."""
        raw = self._shm.get(_keys._encode_shm_key(self._key_prefix, key))
        return (raw, None) if raw is not None else None

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` in shared memory or evict ``key`` when ``value`` exceeds the SHM limit."""
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if len(value) > self._max_value_bytes:
            self._shm.delete(shm_key)
        else:
            self._shm.set(shm_key, value, ttl=effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` into shared memory only when ``key`` is absent or expired."""
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if effective_ttl is not None and effective_ttl <= 0:
            return not self._shm.has_key(shm_key)
        if len(value) > self._max_value_bytes:
            return False
        return bool(self._shm.add(shm_key, value, ttl=effective_ttl))

    def delete(self, key: str) -> bool:
        """Delete ``key`` from shared memory."""
        return bool(self._shm.delete(_keys._encode_shm_key(self._key_prefix, key)))

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists in shared memory and has not expired."""
        return bool(self._shm.has_key(_keys._encode_shm_key(self._key_prefix, key)))

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Refresh or remove the shared-memory entry for ``key``."""
        shm_key = _keys._encode_shm_key(self._key_prefix, key)
        if effective_ttl is not None and effective_ttl <= 0:
            return bool(self._shm.delete(shm_key))
        return bool(self._shm.touch(shm_key, ttl=effective_ttl))

    def incr(self, key: str, delta: int) -> tuple[int, float | None]:
        """Increment an integer entry in shared memory."""
        return _incr_shm_handle(self._shm, self._key_prefix, self._default_ttl, key, delta), self._default_ttl

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Retrieve all live shared-memory entries among ``keys``."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = self.get(key)
            if val is not None:
                result[key] = val
        return result

    def delete_many(self, unique_keys: Sequence[str]) -> int:
        """Delete all deduplicated ``unique_keys`` from shared memory."""
        removed = 0
        for key in unique_keys:
            if self.delete(key):
                removed += 1
        return removed

    def delete_prefix(self, prefix: str) -> int:
        """Invalidate all shared-memory entries matching ``prefix`` within the namespace."""
        pattern = self._ns_prefix + prefix.encode("utf-8")
        if len(pattern) > _keys._SHM_MAX_KEY_BYTES:
            return 0
        return int(self._shm.invalidate_prefix(pattern))

    def clear(self) -> None:
        """Invalidate all shared-memory entries within this namespace."""
        self._shm.invalidate_prefix(self._ns_prefix)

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

    def close(self) -> None:
        """Release the POSIX shared-memory handle."""
        self._shm.close()


class _SyncRespBackend:
    """Synchronous Redis/Valkey cache backend holding a non-optional RESP driver."""

    __slots__ = ("_capacity", "_default_ttl", "_driver", "_hits", "_key_prefix", "_misses")

    def __init__(
        self,
        driver: SyncValkeyDriver | SyncRedisDriver,
        *,
        key_prefix: str,
        default_ttl: float | None,
        capacity: int,
    ) -> None:
        self._driver = driver
        self._key_prefix = key_prefix
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._hits = 0
        self._misses = 0

    @property
    def driver(self) -> SyncValkeyDriver | SyncRedisDriver:
        """Return the underlying synchronous Redis or Valkey driver."""
        return self._driver

    def get(self, key: str) -> bytes | None:
        """Fetch ``key`` from the RESP server and update hit/miss counters."""
        raw = self._driver.get(f"{self._key_prefix}{key}")
        if raw is None:
            self._misses += 1
            return None
        self._hits += 1
        return raw

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Fetch ``key`` and its remaining TTL from the RESP server."""
        dkey = f"{self._key_prefix}{key}"
        raw = self._driver.get(dkey)
        if raw is None:
            self._misses += 1
            return None
        self._hits += 1
        pttl_ms = self._driver.pttl(dkey)
        remaining = pttl_ms / 1000.0 if pttl_ms > 0 else None
        return raw, remaining

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Store ``value`` under ``key`` with optional millisecond ``PX`` expiry."""
        dkey = f"{self._key_prefix}{key}"
        if effective_ttl is not None:
            self._driver.set(dkey, value, px=_keys._resolve_px_ms(effective_ttl))
        else:
            self._driver.set(dkey, value)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Insert ``value`` using ``SET ... NX`` when ``key`` is absent."""
        dkey = f"{self._key_prefix}{key}"
        if effective_ttl is not None and effective_ttl <= 0:
            return not bool(self._driver.execute_command("EXISTS", dkey))
        if effective_ttl is not None:
            res = self._driver.execute_command("SET", dkey, value, "PX", _keys._resolve_px_ms(effective_ttl), "NX")
        else:
            res = self._driver.execute_command("SET", dkey, value, "NX")
        return res is not None and res is not False

    def delete(self, key: str) -> bool:
        """Delete ``key`` from the RESP server."""
        return bool(self._driver.delete(f"{self._key_prefix}{key}"))

    def has(self, key: str) -> bool:
        """Return True if ``key`` exists on the RESP server."""
        return bool(self._driver.execute_command("EXISTS", f"{self._key_prefix}{key}"))

    def touch(self, key: str, effective_ttl: float | None) -> bool:
        """Update or persist the TTL for ``key`` on the RESP server."""
        dkey = f"{self._key_prefix}{key}"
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
        dkey = f"{self._key_prefix}{key}"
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
            if _keys._is_redis_int_error(exc):
                msg = f"Cache value for key {key!r} is not a valid integer"
                raise ValueError(msg) from exc
            raise

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Fetch all unique ``keys`` in one pipelined round trip."""
        result: dict[str, bytes] = {}
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return result
        replies = self._driver.execute_pipeline([("GET", f"{self._key_prefix}{key}") for key in unique_keys])
        for key, reply in zip(unique_keys, replies, strict=True):
            if isinstance(reply, Exception):
                raise reply
            if reply is None:
                self._misses += 1
            else:
                self._hits += 1
                result[key] = bytes(reply)
        return result

    def delete_many(self, unique_keys: Sequence[str]) -> int:
        """Unlink all deduplicated ``unique_keys`` in one command."""
        dkeys = [f"{self._key_prefix}{key}" for key in unique_keys]
        return int(self._driver.unlink(*dkeys))

    def delete_prefix(self, prefix: str) -> int:
        """Scan and unlink all keys matching ``key_prefix + prefix``."""
        full_prefix = f"{self._key_prefix}{prefix}"
        match = f"{_keys._escape_redis_glob(full_prefix)}*"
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
        px = _keys._resolve_px_ms(effective_ttl) if effective_ttl is not None else 0
        return int(
            self._driver.eval_script(
                _keys._APPEND_CAPPED_SCRIPT,
                _keys._capped_driver_keys(f"{self._key_prefix}{key}"),
                (value, maxlen, px, channel or ""),
            )
        )

    def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Read the bounded log sequence and entries at ``key`` via a single Lua script call."""
        reply = self._driver.eval_script(
            _keys._READ_CAPPED_SCRIPT,
            _keys._capped_driver_keys(f"{self._key_prefix}{key}"),
            (),
        )
        return _keys._decode_capped_reply(reply)

    def delete_capped(self, key: str) -> bool:
        """Delete the bounded log and sequence keys at ``key``."""
        log_key, seq_key = _keys._capped_driver_keys(f"{self._key_prefix}{key}")
        return bool(self._driver.execute_command("DEL", log_key, seq_key))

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

    def close(self) -> None:
        """Close the underlying synchronous RESP driver."""
        self._driver.close()


class _SyncObjectBackend:
    """Synchronous object-storage cache backend holding a non-optional ``SyncObjectStore``."""

    __slots__ = ("_capacity", "_clock", "_default_ttl", "_expirations", "_hits", "_misses", "_ns_dir", "_store")

    def __init__(
        self,
        store: SyncObjectStore,
        *,
        ns_dir: str,
        default_ttl: float | None,
        capacity: int,
        clock: Callable[[], float],
    ) -> None:
        self._store = store
        self._ns_dir = ns_dir
        self._default_ttl = default_ttl
        self._capacity = capacity
        self._clock = clock
        self._hits = 0
        self._misses = 0
        self._expirations = 0

    @property
    def store(self) -> SyncObjectStore:
        """Return the underlying synchronous object store handle."""
        return self._store

    def replace_store(self, store: SyncObjectStore) -> None:
        """Replace the underlying object store handle in place."""
        self._store = store

    def get(self, key: str) -> bytes | None:
        """Retrieve live cached bytes for ``key`` from object storage."""
        found = self._get_live(key)
        if found is None:
            self._misses += 1
            return None
        self._hits += 1
        return found[1]

    def get_with_ttl(self, key: str) -> tuple[bytes, float | None] | None:
        """Retrieve ``(payload, remaining_ttl)`` for ``key`` from object storage."""
        found = self._get_live(key)
        if found is None:
            self._misses += 1
            return None
        self._hits += 1
        deadline, payload = found
        remaining = max(0.0, deadline - self._clock()) if deadline is not None else None
        return payload, remaining

    def set(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        """Write an enveloped object for ``key`` with optional TTL."""
        self._put(key, value, effective_ttl)

    def add(self, key: str, value: bytes, effective_ttl: float | None) -> bool:
        """Conditionally create an enveloped object for ``key`` when absent or expired."""
        if effective_ttl is not None and effective_ttl <= 0:
            return self._get_live(key) is None
        deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
        return self._create(key, _keys._encode_envelope(value, deadline))

    def delete(self, key: str) -> bool:
        """Delete ``key`` from object storage, returning whether a live object existed."""
        existed = self._get_live(key) is not None
        if existed:
            self._store.delete(_keys._object_store_key(self._ns_dir, key))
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
            self._store.delete(_keys._object_store_key(self._ns_dir, key))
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
        cur = _keys._parse_int_bytes(payload, key)
        new_val = cur + delta
        self._put_deadline(key, str(new_val).encode("utf-8"), deadline)
        remaining = max(0.0, deadline - self._clock()) if deadline is not None else None
        return new_val, remaining

    def get_many(self, keys: Sequence[str]) -> dict[str, bytes]:
        """Retrieve all live entries among ``keys``."""
        result: dict[str, bytes] = {}
        for key in keys:
            val = self.get(key)
            if val is not None:
                result[key] = val
        return result

    def delete_many(self, unique_keys: Sequence[str]) -> int:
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
            items, cursor = self._store.list_page(f"{self._ns_dir}/", cursor=cursor, limit=1000)
            for item in items:
                item_hex = _keys._object_store_item_hex(self._ns_dir, item.path)
                if item_hex is not None and item_hex.startswith(prefix_hex):
                    self._store.delete(item.path)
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
        deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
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

    def close(self) -> None:
        """Close the underlying synchronous object store handle."""
        self._store.close()

    def _get_live(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for a live object, treating an expired one as missing.

        The read path never deletes: an expired object stays until a conditional create
        reclaims it, so a concurrent writer's fresh object is never removed.
        """
        found = self._get_any(key)
        if found is None:
            return None
        deadline, payload = found
        if deadline is not None and self._clock() >= deadline:
            self._expirations += 1
            return None
        return deadline, payload

    def _get_any(self, key: str) -> tuple[float | None, bytes] | None:
        """Return ``(deadline, payload)`` for ``key`` whether or not its deadline has passed."""
        try:
            raw = self._store.get(_keys._object_store_key(self._ns_dir, key))
        except FileNotFoundError:
            return None
        return _keys._decode_envelope(raw)

    def _put(self, key: str, value: bytes, effective_ttl: float | None) -> None:
        deadline = (self._clock() + effective_ttl) if effective_ttl is not None else None
        self._put_deadline(key, value, deadline)

    def _put_deadline(self, key: str, value: bytes, deadline: float | None) -> None:
        store_key = _keys._object_store_key(self._ns_dir, key)
        self._store.put(store_key, _keys._encode_envelope(value, deadline))

    def _create(self, key: str, envelope: bytes) -> bool:
        """Create ``key`` only when absent or expired, returning whether this call created it.

        An existing object is replaced only through an ``if_match`` put against the ETag of
        the expired version that was read, so of two writers reclaiming one expired object
        exactly one succeeds and the other's fresh object is never overwritten or deleted.
        """
        store_key = _keys._object_store_key(self._ns_dir, key)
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
            deadline, _ = _keys._decode_envelope(raw)
            if etag is None or deadline is None or self._clock() < deadline:
                return False
            try:
                self._store.put(store_key, envelope, if_match=etag)
            except (PreconditionError, FileNotFoundError, FileExistsError):
                return False
            return True
        return False

    def _capped_head(self, key: str) -> tuple[int, int] | None:
        found = self._get_live(_keys._capped_head_key(key))
        return None if found is None else _keys._decode_capped_head(found[1])

    def _capped_top(self, key: str, head_seq: int) -> int:
        top = head_seq
        for _ in range(_keys._CAPPED_PROBES):
            if self._get_live(_keys._capped_slot_key(key, top + 1)) is None:
                break
            top += 1
        return top

    def _delete_raw(self, key: str) -> None:
        """Delete the object behind ``key`` regardless of its deadline."""
        self._store.delete(_keys._object_store_key(self._ns_dir, key))
