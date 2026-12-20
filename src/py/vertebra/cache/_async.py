"""Asynchronous framework-neutral cache store across memory, SHM, Valkey, Redis, object storage, and SQL."""

from typing import TYPE_CHECKING, Any, Self, cast

from vertebra.cache import keys as _keys
from vertebra.cache._sql import _AsyncSqlBackend, _build_async_sql_from_sync, _SyncSqlBackend
from vertebra.cache._sync import SyncCacheStore, _BaseCacheStore
from vertebra.cache.backends import (
    _AsyncCacheBackend,
    _AsyncMemoryBackend,
    _AsyncObjectBackend,
    _AsyncRespBackend,
    _AsyncSharedBackend,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence

    from vertebra._vertebra import LeaseBroker
    from vertebra.cache._types import CacheStats
    from vertebra.db.adapters.redis import AsyncRedisDriver
    from vertebra.db.adapters.valkey import AsyncValkeyDriver
    from vertebra.storage import AsyncObjectStore

__all__ = ("AsyncCacheStore",)


class AsyncCacheStore(_BaseCacheStore):
    """Framework-neutral asynchronous cache store supporting memory, SHM, Valkey, Redis, object storage, and SQL."""

    __slots__ = ("_backend", "_get", "_set")

    _backend: _AsyncCacheBackend
    _get: "Callable[[str], Awaitable[bytes | None]]"
    _set: "Callable[[str, bytes, float | None], Awaitable[None]]"
    _l1: "AsyncCacheStore | None"

    def __init__(
        self,
        url: str = "memory://",
        *,
        l1_url: str | None = None,
        capacity: int = 2048,
        default_ttl: float | None = None,
        key_prefix: str = "vtb:cache:",
        max_value_bytes: int | None = None,
        arena_bytes: int | None = None,
        broker: "LeaseBroker | None" = None,
        _clock: "Callable[[], float] | None" = None,
    ) -> None:
        """Initialize an asynchronous cache store for the configured backend URL and optional L1 tier.

        Args:
            url: Backend URL (``memory://``, ``shm://``, ``valkey(s)://``, ``redis(s)://``,
                ``s3://``, ``gs://``, ``az://``, ``r2://``, ``oci://``, ``file://``,
                ``sqlite(3)://``, ``postgres(ql)://``, ``mysql://``, ``mariadb://``, ``mssql://``,
                ``oracle://``, or ``duckdb://``). A ``shm://`` URL accepts ``capacity``,
                ``max_value_bytes``, and ``arena_bytes`` query values; a ``capacity`` query value
                replaces the ``capacity`` argument. A SQL URL accepts a ``table`` query parameter.
            l1_url: Optional L1 cache URL paired with an L2 backend (including ``memory://``).
            capacity: Maximum entry capacity (at least 1, at most 1,048,576 for ``shm://``).
            default_ttl: Default TTL in seconds applied when per-call ``ttl`` is omitted.
            key_prefix: Non-empty namespace prefix without glob wildcards.
            max_value_bytes: Largest value a ``shm://`` store accepts, in bytes (default 65,536, at
                most 4 MiB). Larger values are not stored. Replaces a ``max_value_bytes`` query
                value. When the segment already exists its creator's limit applies, and a warning
                is logged if that limit is smaller than the one requested here.
            arena_bytes: Size of the ``shm://`` overflow ring that holds values over 856 bytes
                (default 4 MiB when ``max_value_bytes > 856``). Replaces an ``arena_bytes`` query
                value. The ring keeps the most recent large values: once it wraps, the oldest are
                dropped whatever their TTL, so it holds about ``arena_bytes / value size`` large
                values regardless of ``capacity``. The segment occupies about
                ``capacity * 1 KiB + arena_bytes`` of shared memory from creation.
            broker: Optional ``LeaseBroker`` used for cross-handle ``shm://`` invalidation
                channels (defaults to ``DatabaseRegistry.default_broker()`` for ``shm://``).
            _clock: Optional injectable clock callable returning seconds as ``float``.

        Raises:
            ValueError: When ``url``, ``l1_url``, ``capacity``, ``key_prefix``, or SHM size bounds are invalid.
            MissingDependencyError: When required optional native modules are unavailable.
        """
        self._init_store(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
            broker=broker,
            clock=_clock,
        )

    @classmethod
    def from_driver(
        cls,
        driver: "AsyncValkeyDriver | AsyncRedisDriver | None" = None,
        *,
        key_prefix: str = "vertebra:",
        capacity: int = 2048,
        client_tracking: bool = True,
        is_valkey: bool = False,
        default_ttl: float | None = None,
        _clock: "Callable[[], float] | None" = None,
    ) -> Self:
        """Use an existing driver with a local LRU, or only the LRU when omitted.

        Set capacity to zero to disable local retention. Closing the store also closes its driver.
        """
        instance = cls.__new__(cls)
        url = "memory://" if driver is None else "valkey://" if is_valkey else "redis://"
        scheme, prefix = instance._init_common(
            url=url,
            l1_url=None,
            capacity=capacity,
            min_capacity=0,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
        )
        if driver is None:
            instance._bind_backend(instance._build_backend(scheme=scheme, url=url))
        else:
            instance._bind_backend(
                _AsyncRespBackend(
                    driver, key_prefix=prefix, default_ttl=default_ttl, capacity=capacity, is_valkey=is_valkey
                )
            )
            if capacity:
                instance._l1 = cls(capacity=capacity, key_prefix=prefix, default_ttl=default_ttl, _clock=_clock)
                if client_tracking and hasattr(driver, "add_invalidation_listener"):
                    driver.add_invalidation_listener(instance.invalidate_l1)
        return instance

    @classmethod
    def from_sql_driver(
        cls,
        driver: Any,
        *,
        l1_url: str | None = None,
        table: str = _keys._DEFAULT_SQL_TABLE,
        capacity: int = 2048,
        default_ttl: float | None = None,
        key_prefix: str = "vtb:cache:",
        _clock: "Callable[[], float] | None" = None,
    ) -> Self:
        """Create an ``AsyncCacheStore`` backed by an existing asynchronous ``vertebra.db`` SQL driver."""
        return cls._from_sql_driver_common(
            driver,
            l1_url=l1_url,
            table=table,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
            backend_cls=_AsyncSqlBackend,
        )

    def l1_snapshot(self) -> dict[str, tuple[bytes, float | None]]:
        """Return live prefixed keys and their local values and deadlines in LRU order."""
        self._sync_shm_invalidations()
        state = self._l1._state if self._l1 is not None else self._state
        return state.snapshot_entries(key_prefix=self._key_prefix) if state is not None else {}

    async def remaining_ttl(self, key: str) -> float | None:
        """Inspect the lifetime in seconds without changing recency or hit counters."""
        if self._l1 is not None and self._l1._state is not None:
            self._sync_shm_invalidations()
            hit = self._l1._state.get_with_expiry(key, record_stats=False)
            if hit is not None:
                return None if hit[1] is None else max(0.0, hit[1] - self._l1._clock())
        return await self._backend.remaining_ttl(key)

    async def get_and_renew(
        self, key: str, *, renew_for: float | None = None, renew_only_expiring: bool = False
    ) -> bytes | None:
        """Fetch a value and optionally extend its lifetime, preserving permanent keys on request."""
        if renew_for is None:
            return await self.get(key)
        if renew_only_expiring:
            value = await self.get(key)
            if value is not None and await self.remaining_ttl(key) is not None:
                await self.touch(key, ttl=renew_for)
            return value
        if self._l1 is not None:
            self._sync_shm_invalidations()
            value = await self._l1.get(key)
        else:
            value = None
        if value is None:
            value = await self._get(key)
        else:
            self._backend.record_hit()
        if value is not None:
            await self.set(key, value, ttl=renew_for)
        return value

    async def set_if_absent(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Insert only if the key has no live value."""
        return await self.add(key, value, ttl=ttl)

    @classmethod
    def from_sync(cls, sync_store: SyncCacheStore) -> Self:
        """Create an ``AsyncCacheStore`` sharing in-process or SHM state with ``sync_store``.

        Memory stores share the underlying locked ``OrderedDict`` and counters directly.
        SHM stores attach a new handle to the same POSIX shared-memory segment.
        In-memory SQLite and DuckDB stores share the underlying engine connection pool;
        file-backed SQL, remote SQL, RESP, and object-storage backends construct independent
        async drivers/stores.
        """
        instance = cls.__new__(cls)
        l1_store = cls.from_sync(sync_store._l1) if sync_store._l1 is not None else None
        if isinstance(sync_store._backend, _SyncSqlBackend):
            instance._init_sql_from_sync(sync_store, sync_store._backend, l1_store=l1_store)
            return instance
        instance._init_store(
            url=sync_store._url,
            l1_url=sync_store._l1_url,
            capacity=sync_store._capacity,
            default_ttl=sync_store._default_ttl,
            key_prefix=sync_store._key_prefix,
            max_value_bytes=sync_store._max_value_bytes,
            arena_bytes=sync_store._arena_bytes,
            broker=sync_store._broker,
            clock=sync_store._raw_clock,
            shared_state=sync_store._state,
            l1_store=l1_store,
        )
        return instance

    async def get(self, key: str) -> bytes | None:
        """Retrieve cached bytes for ``key`` or return ``None`` on miss or expiration."""
        if self._l1 is None:
            return await self._get(key)
        self._sync_shm_invalidations()
        l1_val = await self._l1.get(key)
        if l1_val is not None:
            self._backend.record_hit()
            return l1_val
        hit = await self._backend.get_with_ttl(key)
        if hit is None:
            return None
        value, remaining_ttl = hit
        if not self._should_evict_l1(value, remaining_ttl):
            await self._l1.set(key, value, ttl=remaining_ttl)
        return value

    async def set(self, key: str, value: bytes, *, ttl: float | None = None) -> None:
        """Store ``value`` under ``key`` with an optional TTL in seconds."""
        effective_ttl = self._default_ttl if ttl is None else ttl
        if effective_ttl is not None and effective_ttl <= 0:
            await self.delete(key)
            return
        await self._set(key, value, effective_ttl)
        if self._l1 is not None:
            if self._should_evict_l1(value):
                await self._l1.delete(key)
            else:
                await self._l1.set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Store ``value`` only if ``key`` is absent or expired, returning True when inserted."""
        effective_ttl = self._effective_ttl(ttl)
        added = await self._backend.add(key, value, effective_ttl)
        if added and self._l1 is not None:
            if self._should_evict_l1(value, effective_ttl):
                await self._l1.delete(key)
            else:
                await self._l1.set(key, value, ttl=ttl)
        return added

    async def delete(self, key: str) -> bool:
        """Delete ``key`` from L2 and L1, returning True if a live entry was removed."""
        removed_l2 = await self._backend.delete(key)
        removed_l1 = await self._l1.delete(key) if self._l1 is not None else False
        return removed_l2 or removed_l1

    async def has(self, key: str) -> bool:
        """Return True if ``key`` exists and has not expired."""
        if self._l1 is not None:
            self._sync_shm_invalidations()
            if await self._l1.has(key):
                return True
        return await self._backend.has(key)

    async def touch(self, key: str, *, ttl: float | None = None) -> bool:
        """Refresh the expiration timestamp for ``key``, returning True if a live key existed."""
        effective_ttl = self._effective_ttl(ttl)
        touched = await self._backend.touch(key, effective_ttl)
        if self._l1 is not None:
            if touched:
                await self._l1.touch(key, ttl=ttl)
            else:
                await self._l1.delete(key)
        return touched

    async def incr(self, key: str, delta: int = 1) -> int:
        """Increment an integer value stored at ``key`` or initialize missing keys to ``delta``."""
        new_val, remaining_ttl = await self._backend.incr(key, delta)
        if self._l1 is not None:
            encoded = str(new_val).encode("utf-8")
            if self._should_evict_l1(encoded, remaining_ttl):
                await self._l1.delete(key)
            else:
                await self._l1.set(key, encoded, ttl=remaining_ttl)
        return new_val

    async def incr_existing(self, key: str, delta: int = 1) -> int | None:
        """Atomically increment an existing live integer value at ``key``, returning ``None`` when absent.

        Preserves the entry's existing TTL and never creates missing or expired keys.
        When ``delta`` is ``0``, checks existence, expiry, and integer validity and returns
        the current value or ``None``.

        Raises:
            ValueError: When the stored value is not a valid ASCII integer.
        """
        if self._l1 is None:
            hit = await self._backend.incr_existing(key, delta)
            return None if hit is None else hit[0]
        backend = self._backend
        if type(backend) is _AsyncMemoryBackend:
            handled, value = self._incr_existing_memory_with_local_l1(backend._state, key, delta)
            if handled:
                return value
        hit = await backend.incr_existing(key, delta)
        if hit is None:
            await self._l1.delete(key)
            return None
        new_val, remaining_ttl = hit
        encoded = str(new_val).encode("utf-8")
        if self._should_evict_l1(encoded, remaining_ttl):
            await self._l1.delete(key)
        else:
            await self._l1.set(key, encoded, ttl=remaining_ttl)
        return new_val

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes]:
        """Retrieve all live entries among ``keys`` as a key-to-bytes dictionary."""
        if self._l1 is None:
            return await self._backend.get_many(keys)
        self._sync_shm_invalidations()
        result: dict[str, bytes] = {}
        for key in keys:
            val = await self.get(key)
            if val is not None:
                result[key] = val
        return result

    async def set_many(self, entries: "Mapping[str, bytes]", *, ttl: float | None = None) -> None:
        """Store multiple ``key -> value`` pairs with an optional shared TTL."""
        for key, value in entries.items():
            await self.set(key, value, ttl=ttl)

    async def delete_many(self, keys: "Sequence[str]") -> int:
        """Delete all ``keys`` from the cache and return the count of live keys removed."""
        unique_keys = list(dict.fromkeys(keys))
        if not unique_keys:
            return 0
        if self._l1 is None:
            return await self._backend.delete_many(unique_keys)
        removed = 0
        for key in unique_keys:
            if await self.delete(key):
                removed += 1
        return removed

    async def delete_prefix(self, prefix: str) -> int:
        """Delete all keys matching ``key_prefix + prefix`` and return the count removed."""
        removed = await self._backend.delete_prefix(prefix)
        if self._l1 is not None:
            await self._l1.delete_prefix(prefix)
        return removed

    async def clear(self) -> None:
        """Clear all keys within this store's ``key_prefix`` namespace."""
        await self._backend.clear()
        if self._l1 is not None:
            await self._l1.clear()

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int:
        """Append ``value`` to the bounded log at ``key``; see ``SyncCacheStore.append_capped``.

        Raises:
            ValueError: If ``maxlen`` is less than ``1`` or the store is ``shm://``.
        """
        if maxlen < 1:
            raise ValueError("maxlen must be at least 1")
        return await self._backend.append_capped(
            key, value, maxlen=maxlen, effective_ttl=self._effective_ttl(ttl), channel=channel
        )

    async def read_capped(self, key: str) -> tuple[int, list[bytes]]:
        """Return the last sequence and retained entries of the log at ``key``, oldest first.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        return await self._backend.read_capped(key)

    async def delete_capped(self, key: str) -> bool:
        """Delete the log at ``key`` and its sequence, returning whether the log existed.

        Raises:
            ValueError: If the store is ``shm://``.
        """
        return await self._backend.delete_capped(key)

    async def relay_listener(self, pattern: str) -> "AsyncGenerator[tuple[str, bytes]]":
        """Yield ``(channel, payload)`` for every message on channels matching ``pattern``.

        One pattern subscription runs on the store's Redis or Valkey connection and
        awaits through the driver's notifier, without polling. ``pattern`` is used
        verbatim; the caller applies its own prefix.

        Raises:
            ValueError: If the store is not Redis or Valkey.
        """
        async for item in self._backend.relay_listener(pattern):
            yield item

    async def stats(self) -> "CacheStats":
        """Return a snapshot of hit, miss, eviction, expiration, size, and capacity metrics."""
        if isinstance(self._backend, _AsyncSqlBackend):
            return await self._backend.astats()
        return self._backend.stats()

    async def aclose(self) -> None:
        """Asynchronously release underlying backend connections or shared-memory handles."""
        self._unregister_shm_invalidation_listener()
        if self._l1 is not None:
            await self._l1.aclose()
        await self._backend.aclose()

    @property
    def driver(self) -> "AsyncValkeyDriver | AsyncRedisDriver | None":
        """Return the configured Redis or Valkey driver, if any."""
        return self._backend.driver if isinstance(self._backend, _AsyncRespBackend) else None

    @property
    def sql_driver(self) -> Any:
        """Return the configured asynchronous SQL database driver, if any."""
        return self._backend.driver if isinstance(self._backend, _AsyncSqlBackend) else None

    @property
    def _store(self) -> "AsyncObjectStore | None":
        return self._backend.store if isinstance(self._backend, _AsyncObjectBackend) else None

    @_store.setter
    def _store(self, value: "AsyncObjectStore | None") -> None:
        if value is None:
            return
        if isinstance(self._backend, _AsyncObjectBackend):
            self._backend.replace_store(value)
            return
        self._bind_backend(
            _AsyncObjectBackend(
                value, ns_dir=self._ns_dir, default_ttl=self._default_ttl, capacity=self._capacity, clock=self._clock
            )
        )

    def _init_sql_from_sync(
        self, sync_store: SyncCacheStore, sync_backend: _SyncSqlBackend, *, l1_store: "AsyncCacheStore | None"
    ) -> None:
        _, validated_prefix = self._init_common(
            url=sync_store._url,
            l1_url=sync_store._l1_url,
            capacity=sync_store._capacity,
            default_ttl=sync_store._default_ttl,
            key_prefix=sync_store._key_prefix,
            clock=sync_store._raw_clock,
            max_value_bytes=sync_store._max_value_bytes,
            arena_bytes=sync_store._arena_bytes,
            l1_store=l1_store,
        )
        self._bind_backend(
            _build_async_sql_from_sync(
                sync_backend,
                key_prefix=validated_prefix,
                default_ttl=sync_store._default_ttl,
                capacity=sync_store._capacity,
                clock=self._clock,
            )
        )

    def _build_backend(self, *, scheme: str, url: str) -> _AsyncCacheBackend:
        return cast(
            "_AsyncCacheBackend",
            self._build_backend_for(
                scheme=scheme,
                url=url,
                memory_cls=_AsyncMemoryBackend,
                shared_cls=_AsyncSharedBackend,
                resp_cls=_AsyncRespBackend,
                object_cls=_AsyncObjectBackend,
                sql_cls=_AsyncSqlBackend,
                is_async=True,
            ),
        )

    def _bind_backend(self, backend: _AsyncCacheBackend) -> None:
        self._backend = backend
        self._get = backend.get
        self._set = backend.set
