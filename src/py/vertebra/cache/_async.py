"""Asynchronous framework-neutral cache store across memory, SHM, Valkey, Redis, object storage, and SQL."""

from typing import TYPE_CHECKING, Any, Self

from vertebra.cache import keys as _keys
from vertebra.cache._sql import (
    _AsyncSqlBackend,
    _build_async_sql_from_sync,
    _open_async_sql_driver,
    _SyncSqlBackend,
    get_sql_dialect,
)
from vertebra.cache._sync import SyncCacheStore, _BaseCacheStore
from vertebra.cache.backends import (
    _AsyncCacheBackend,
    _AsyncMemoryBackend,
    _AsyncObjectBackend,
    _AsyncRespBackend,
    _AsyncSharedBackend,
    _BaseSharedBackend,
)
from vertebra.utils.module_loader import ensure_module, import_optional

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence

    from vertebra._vertebra import LeaseBroker
    from vertebra.cache._memory import _MemoryState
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
        self._initialize(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
            broker=broker,
            _clock=_clock,
            shared_state=None,
            l1_store=None,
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
        raw_dialect = getattr(driver, "dialect", None)
        if not isinstance(raw_dialect, str):
            msg = "SQL driver must expose a string 'dialect' attribute"
            raise ValueError(msg)
        dialect = get_sql_dialect(raw_dialect)
        validated_table = _keys._validate_sql_table(table)
        url = f"{dialect.name}://from-driver?table={validated_table}"
        instance = cls.__new__(cls)
        _, validated_prefix = instance._init_common(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
        )
        instance._bind_backend(
            _AsyncSqlBackend(
                driver,
                dialect=dialect,
                table=validated_table,
                key_prefix=validated_prefix,
                default_ttl=default_ttl,
                capacity=capacity,
                clock=instance._clock,
            )
        )
        if l1_url is not None:
            instance._l1 = cls(
                l1_url,
                capacity=capacity,
                default_ttl=default_ttl,
                key_prefix=validated_prefix,
                _clock=_clock,
            )
        return instance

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
        instance._initialize(
            url=sync_store._url,
            l1_url=sync_store._l1_url,
            capacity=sync_store._capacity,
            default_ttl=sync_store._default_ttl,
            key_prefix=sync_store._key_prefix,
            max_value_bytes=sync_store._max_value_bytes,
            arena_bytes=sync_store._arena_bytes,
            broker=sync_store._broker,
            _clock=sync_store._raw_clock,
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
        if self._l1._scheme != "shm" or len(value) <= self._l1._shm_max_value_bytes:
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
            if self._l1._scheme == "shm" and len(value) > self._l1._shm_max_value_bytes:
                await self._l1.delete(key)
            else:
                await self._l1.set(key, value, ttl=ttl)

    async def add(self, key: str, value: bytes, *, ttl: float | None = None) -> bool:
        """Store ``value`` only if ``key`` is absent or expired, returning True when inserted."""
        effective_ttl = self._effective_ttl(ttl)
        added = await self._backend.add(key, value, effective_ttl)
        if added and self._l1 is not None:
            if (
                effective_ttl is not None
                and effective_ttl <= 0
                or self._l1._scheme == "shm"
                and len(value) > self._l1._shm_max_value_bytes
            ):
                await self._l1.delete(key)
            else:
                await self._l1.set(key, value, ttl=ttl)
        return added

    async def delete(self, key: str) -> bool:
        """Delete ``key`` from L1 and L2, returning True if a live entry was removed."""
        removed_l1 = await self._l1.delete(key) if self._l1 is not None else False
        removed_l2 = await self._backend.delete(key)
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
            if (
                remaining_ttl is not None
                and remaining_ttl <= 0
                or self._l1._scheme == "shm"
                and len(encoded) > self._l1._shm_max_value_bytes
            ):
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
        if self._l1 is not None:
            await self._l1.delete_prefix(prefix)
        return await self._backend.delete_prefix(prefix)

    async def clear(self) -> None:
        """Clear all keys within this store's ``key_prefix`` namespace."""
        if self._l1 is not None:
            await self._l1.clear()
        await self._backend.clear()

    async def append_capped(
        self, key: str, value: bytes, *, maxlen: int, ttl: float | None = None, channel: str | None = None
    ) -> int:
        """Append ``value`` to the bounded log at ``key``; see ``SyncCacheStore.append_capped``.

        Raises:
            ValueError: If ``maxlen`` is less than ``1`` or the store is ``shm://``.
        """
        if maxlen < 1:
            raise ValueError("maxlen must be at least 1")
        effective_ttl = self._effective_ttl(ttl)
        return await self._backend.append_capped(
            key, value, maxlen=maxlen, effective_ttl=effective_ttl, channel=channel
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
                value,
                ns_dir=self._ns_dir,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                clock=self._clock,
            )
        )

    def _initialize(
        self,
        *,
        url: str,
        l1_url: str | None,
        capacity: int,
        default_ttl: float | None,
        key_prefix: str,
        max_value_bytes: int | None,
        arena_bytes: int | None,
        broker: "LeaseBroker | None" = None,
        _clock: "Callable[[], float] | None",
        shared_state: "_MemoryState | None",
        l1_store: "AsyncCacheStore | None",
    ) -> None:
        scheme, validated_prefix = self._init_common(
            url=url,
            l1_url=l1_url,
            capacity=capacity,
            default_ttl=default_ttl,
            key_prefix=key_prefix,
            clock=_clock,
            max_value_bytes=max_value_bytes,
            arena_bytes=arena_bytes,
            broker=broker,
            shared_state=shared_state,
            l1_store=l1_store,
        )
        backend = self._build_backend(scheme=scheme, url=url)
        if isinstance(backend, _BaseSharedBackend) and self._broker is not None:
            backend.attach_lease_table(self._broker)
        self._bind_backend(backend)

        if l1_url is not None and self._l1 is None:
            self._l1 = AsyncCacheStore(
                l1_url,
                capacity=capacity,
                default_ttl=default_ttl,
                key_prefix=validated_prefix,
                max_value_bytes=max_value_bytes,
                arena_bytes=arena_bytes,
                broker=broker,
                _clock=_clock,
            )
        self._register_shm_invalidation_listener()

    def _init_sql_from_sync(
        self,
        sync_store: SyncCacheStore,
        sync_backend: _SyncSqlBackend,
        *,
        l1_store: "AsyncCacheStore | None",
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
        if scheme == "memory":
            state = self._state
            if state is None:
                msg = "Memory cache state is not initialized"
                raise RuntimeError(msg)
            return _AsyncMemoryBackend(state, default_ttl=self._default_ttl, clock=self._clock)
        if scheme == "shm":
            shm = self._shm
            if shm is None:
                msg = "SHM cache handle is not initialized"
                raise RuntimeError(msg)
            return _AsyncSharedBackend(
                shm,
                key_prefix=self._key_prefix,
                ns_prefix=self._shm_ns_prefix,
                max_value_bytes=self._shm_max_value_bytes,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
            )
        if scheme in _keys._VALKEY_SCHEMES:
            ensure_module("vertebra._valkey", package="vertebra-core[valkey]", extra="valkey")
            valkey_mod = import_optional("vertebra.db.adapters.valkey")
            if valkey_mod is None:
                msg = "Failed to import vertebra.db.adapters.valkey"
                raise ImportError(msg)

            return _AsyncRespBackend(
                valkey_mod.AsyncValkeyDriver(valkey_mod.ValkeyConfig(url=url)),
                key_prefix=self._key_prefix,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                is_valkey=True,
            )
        if scheme in _keys._REDIS_SCHEMES:
            ensure_module("vertebra._redis", package="vertebra-core[redis]", extra="redis")
            redis_mod = import_optional("vertebra.db.adapters.redis")
            if redis_mod is None:
                msg = "Failed to import vertebra.db.adapters.redis"
                raise ImportError(msg)

            return _AsyncRespBackend(
                redis_mod.AsyncRedisDriver(redis_mod.RedisConfig(url=url)),
                key_prefix=self._key_prefix,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                is_valkey=False,
            )
        if scheme in _keys._OBJECT_SCHEMES:
            ensure_module("vertebra._storage", package="vertebra-core[storage]", extra="storage")
            storage_mod = import_optional("vertebra.storage")
            if storage_mod is None:
                msg = "Failed to import vertebra.storage"
                raise ImportError(msg)

            return _AsyncObjectBackend(
                storage_mod.AsyncObjectStore(url),
                ns_dir=self._ns_dir,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                clock=self._clock,
            )
        if scheme in _keys._SQL_SCHEMES:
            driver, dialect, table = _open_async_sql_driver(scheme, url)
            return _AsyncSqlBackend(
                driver,
                dialect=dialect,
                table=table,
                key_prefix=self._key_prefix,
                default_ttl=self._default_ttl,
                capacity=self._capacity,
                clock=self._clock,
            )
        msg = f"Unsupported cache URL scheme: {scheme!r}"
        raise ValueError(msg)

    def _bind_backend(self, backend: _AsyncCacheBackend) -> None:
        self._backend = backend
        self._get = backend.get
        self._set = backend.set
