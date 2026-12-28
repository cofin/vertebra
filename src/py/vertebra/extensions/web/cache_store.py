"""Thread-safe cache store adapter with locked bounded L1 LRU cache and unified TTL helpers."""

import math
import threading
import time
from collections import OrderedDict
from datetime import timedelta
from typing import TYPE_CHECKING, Any, ClassVar, Self, cast, overload

from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
from vertebra.extensions.web.state import set_state_item
from vertebra.utils.module_loader import ensure_module
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig, SyncRedisDriver
    from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver, ValkeyConfig

__all__ = (
    "AsyncCacheStore",
    "CacheStats",
    "CacheStore",
    "FastAPICacheStore",
    "LockedCacheStoreAdapter",
    "SyncCacheStore",
    "attach_cache_store",
    "resolve_cache_ttl",
    "ttl_to_milliseconds",
)


def ttl_to_milliseconds(expires_in: int | float | timedelta | None) -> int | None:
    """Convert a positive duration to whole milliseconds, rounding up."""
    if expires_in is None:
        return None
    if isinstance(expires_in, bool):
        msg = "expires_in must be a positive duration, not bool"
        raise TypeError(msg)
    seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
    if math.isnan(seconds) or math.isinf(seconds) or seconds <= 0:
        msg = "expires_in must be a positive duration"
        raise ValueError(msg)
    return math.ceil(seconds * 1000)


def resolve_cache_ttl(
    timeout: int | float | timedelta | None,
    *,
    default_timeout: int | float | timedelta | None = None,
    zero_means_forever: bool = True,
) -> tuple[bool, float | None]:
    """Resolve a framework timeout argument into ``(should_store, ttl_seconds)``."""
    effective = default_timeout if timeout is None else timeout
    if effective is None:
        return True, None
    if isinstance(effective, bool):
        msg = "timeout value must be a number, timedelta, or None, not bool."
        raise TypeError(msg)
    seconds = float(effective.total_seconds()) if isinstance(effective, timedelta) else float(effective)
    if math.isnan(seconds) or math.isinf(seconds):
        msg = "timeout value must be a finite number."
        raise ValueError(msg)
    if seconds == 0.0:
        return (True, None) if zero_means_forever else (False, 0.0)
    if seconds < 0.0:
        return (False, None) if zero_means_forever else (False, 0.0)
    return True, seconds


class LockedCacheStoreAdapter:
    """TTL cache store delegating driverless entries to ``vertebra.cache`` with locked L1 LRU for remote drivers."""

    __slots__ = (
        "_async_cache",
        "_async_driver",
        "_entries",
        "_key_prefix",
        "_lock",
        "_max_entries",
        "_neutral_mode",
        "_sync_cache",
        "_sync_driver",
    )

    def __init__(
        self,
        *,
        async_driver: Any = None,
        sync_driver: Any = None,
        key_prefix: str = "vertebra",
        url: str | None = None,
        max_entries: int = 4096,
        include_sync: bool = True,
        async_store: AsyncCacheStore | None = None,
        sync_store: SyncCacheStore | None = None,
    ) -> None:
        """Initialize store with optional remote drivers or neutral cache URL."""
        if max_entries < 1:
            msg = "max_entries must be at least 1"
            raise ValueError(msg)
        self._key_prefix = validate_identifier(key_prefix, "key_prefix", allow_hyphens=True)
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, tuple[bytes, float | None]] = OrderedDict()
        self._async_driver = async_driver
        self._sync_driver = sync_driver
        self._neutral_mode = async_driver is None and sync_driver is None
        if self._neutral_mode:
            resolved_url = url or "memory://"
            prefixed = f"{self._key_prefix}:"
            if resolved_url == "memory://" and sync_store is None and async_store is None:
                mem_sync = SyncCacheStore("memory://", capacity=max_entries, key_prefix=prefixed)
                self._sync_cache: SyncCacheStore | None = mem_sync
                self._async_cache: AsyncCacheStore | None = AsyncCacheStore.from_sync(mem_sync)
            else:
                self._sync_cache = (
                    sync_store
                    if sync_store is not None
                    else (
                        SyncCacheStore(resolved_url, capacity=max_entries, key_prefix=prefixed)
                        if include_sync
                        else None
                    )
                )
                self._async_cache = (
                    async_store
                    if async_store is not None
                    else AsyncCacheStore(resolved_url, capacity=max_entries, key_prefix=prefixed)
                )
        else:
            self._sync_cache = None
            self._async_cache = None
        add_listener = getattr(async_driver, "add_invalidation_listener", None)
        if callable(add_listener):
            add_listener(self._on_driver_invalidate)

    @property
    def key_prefix(self) -> str:
        """Namespace prepended to every stored key."""
        return self._key_prefix

    @property
    def max_entries(self) -> int:
        """Maximum number of local L1 cache entries retained before LRU eviction."""
        return self._max_entries

    def get_sync(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Synchronously retrieve bytes for ``key`` if present and unexpired."""
        if self._neutral_mode:
            if self._sync_cache is None:
                return None
            if renew_for is None:
                return self._sync_cache.get(key)
            return self._get_and_renew_sync_cache(key, renew_for)
        full_key = self._make_key(key)
        found, value = self._get_local(full_key)
        if not found:
            if self._sync_driver is None:
                return None
            remote = self._sync_driver.get(full_key)
            if remote is not None and renew_for is not None:
                self._renew_sync(full_key, remote, renew_for)
            return cast("bytes | None", remote)
        if value is not None and renew_for is not None:
            self._renew_sync(full_key, value, renew_for)
        return value

    def set_sync(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Synchronously store ``value`` under ``key`` with an optional expiration duration."""
        if self._neutral_mode:
            if self._sync_cache is None:
                return
            raw = value.encode("utf-8") if isinstance(value, str) else (value if type(value) is bytes else bytes(value))
            ttl_ms = ttl_to_milliseconds(expires_in)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            self._sync_cache.set(key, raw, ttl=ttl_s)
            return
        raw = value.encode("utf-8") if isinstance(value, str) else (value if type(value) is bytes else bytes(value))
        full_key = self._make_key(key)
        ttl_ms = ttl_to_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        self._store_local(key, full_key, raw, ttl_s)
        if self._sync_driver is not None:
            self._sync_driver.set(full_key, raw, px=ttl_ms)

    def delete_sync(self, key: str) -> None:
        """Synchronously delete ``key`` from the store."""
        if self._neutral_mode:
            if self._sync_cache is not None:
                self._sync_cache.delete(key)
            return
        full_key = self._make_key(key)
        self._remove_local(key, full_key)
        if self._sync_driver is not None:
            self._sync_driver.delete(full_key)

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Asynchronously retrieve bytes for ``key`` if present and unexpired."""
        if self._async_cache is not None:
            value = await self._async_cache.get(key)
            if value is not None and renew_for is not None:
                ttl_ms = ttl_to_milliseconds(renew_for)
                ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
                if not await self._async_cache.touch(key, ttl=ttl_s):
                    return None
            return value
        full_key = self._make_key(key)
        found, value = self._get_local(full_key)
        if not found:
            if self._async_driver is None:
                return None
            remote = await self._async_driver.get(full_key)
            if remote is not None and renew_for is not None:
                await self._renew_async(full_key, remote, renew_for)
            return cast("bytes | None", remote)
        if value is not None and renew_for is not None:
            await self._renew_async(full_key, value, renew_for)
        return value

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Asynchronously store ``value`` under ``key`` with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else (value if type(value) is bytes else bytes(value))
        ttl_ms = ttl_to_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        if self._async_cache is not None:
            await self._async_cache.set(key, raw, ttl=ttl_s)
            return
        full_key = self._make_key(key)
        self._store_local(key, full_key, raw, ttl_s)
        if self._async_driver is not None:
            await self._async_driver.set(full_key, raw, px=ttl_ms)

    async def delete(self, key: str) -> None:
        """Asynchronously delete ``key`` from the store."""
        if self._async_cache is not None:
            await self._async_cache.delete(key)
            return
        full_key = self._make_key(key)
        self._remove_local(key, full_key)
        if self._async_driver is not None:
            await self._async_driver.delete(full_key)

    async def delete_all(self) -> None:
        """Delete every key under this store's ``key_prefix`` with ``SCAN`` + ``UNLINK``."""
        if self._async_cache is not None:
            await self._async_cache.clear()
            return
        with self._lock:
            self._entries.clear()
        if self._async_driver is None:
            return
        pattern = f"{self._key_prefix}:*"
        cursor = 0
        while True:
            cursor, keys = await self._async_driver.scan(cursor, match=pattern, count=500)
            if keys:
                await self._async_driver.unlink(*keys)
            if cursor == 0:
                break

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes | None]:
        """Retrieve multiple keys in a single batch dictionary."""
        if self._async_cache is not None:
            found = await self._async_cache.get_many(keys)
            return {k: found.get(k) for k in keys}
        return {k: await self.get(k) for k in keys}

    async def set_many(
        self,
        mapping: "Mapping[str, str | bytes]",
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration."""
        if self._async_cache is not None:
            ttl_ms = ttl_to_milliseconds(expires_in)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            encoded = {
                k: v.encode("utf-8") if isinstance(v, str) else (v if type(v) is bytes else bytes(v))
                for k, v in mapping.items()
            }
            await self._async_cache.set_many(encoded, ttl=ttl_s)
            return
        for k, v in mapping.items():
            await self.set(k, v, expires_in=expires_in)

    async def close(self) -> None:
        """Close any underlying remote drivers or neutral cache stores."""
        if self._async_cache is not None:
            await self._async_cache.aclose()
        if self._sync_cache is not None:
            self._sync_cache.close()
        if self._async_driver is not None:
            await self._async_driver.close()
        if self._sync_driver is not None:
            self._sync_driver.close()

    def _get_and_renew_sync_cache(self, key: str, renew_for: int | timedelta) -> bytes | None:
        """Read and renew ``key`` directly from ``self._sync_cache`` without holding ``self._lock``."""
        sync_cache = self._sync_cache
        if sync_cache is None:
            return None
        value = sync_cache.get(key)
        if value is None:
            return None
        ttl_ms = ttl_to_milliseconds(renew_for)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        if not sync_cache.touch(key, ttl=ttl_s):
            return None
        return value

    def _renew_sync(self, full_key: str, value: bytes, renew_for: int | timedelta) -> None:
        """Refresh ``full_key`` in the local L1 cache and synchronous remote driver."""
        ttl_ms = ttl_to_milliseconds(renew_for)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        with self._lock:
            self._put_local_locked(full_key, value, None if ttl_s is None else time.monotonic() + ttl_s)
        if self._sync_driver is not None and ttl_ms is not None:
            pexpire = getattr(self._sync_driver, "pexpire", None)
            if callable(pexpire):
                pexpire(full_key, ttl_ms)
            else:
                self._sync_driver.set(full_key, value, px=ttl_ms)

    async def _renew_async(self, full_key: str, value: bytes, renew_for: int | timedelta) -> None:
        """Refresh ``full_key`` in the local L1 cache and asynchronous remote driver."""
        ttl_ms = ttl_to_milliseconds(renew_for)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        with self._lock:
            self._put_local_locked(full_key, value, None if ttl_s is None else time.monotonic() + ttl_s)
        if self._async_driver is not None and ttl_ms is not None:
            pexpire: Any = getattr(self._async_driver, "pexpire", None)
            if callable(pexpire):
                pexpire_res: Any = pexpire(full_key, ttl_ms)
                await pexpire_res
            else:
                await self._async_driver.set(full_key, value, px=ttl_ms)

    def _get_local(self, full_key: str) -> tuple[bool, bytes | None]:
        """Look up ``full_key`` under lock, evicting expired entries and returning ``(found, value)``."""
        with self._lock:
            entry = self._entries.get(full_key)
            if entry is None:
                return False, None
            value, expires_at = entry
            if expires_at is not None and time.monotonic() >= expires_at:
                self._entries.pop(full_key, None)
                return False, None
            self._entries.move_to_end(full_key)
            return True, value

    def _store_local(self, key: str, full_key: str, value: bytes, ttl_s: float | None) -> None:
        """Insert or update ``key`` in ``self._sync_cache`` or the locked local L1 cache."""
        if self._sync_cache is not None:
            self._sync_cache.set(key, value, ttl=ttl_s)
            return
        with self._lock:
            expires_at = None if ttl_s is None else time.monotonic() + ttl_s
            self._put_local_locked(full_key, value, expires_at)

    def _put_local_locked(self, full_key: str, value: bytes, expires_at: float | None) -> None:
        """Insert or update ``full_key`` in the bounded LRU local cache while holding ``self._lock``."""
        self._entries[full_key] = (value, expires_at)
        self._entries.move_to_end(full_key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def _remove_local(self, key: str, full_key: str) -> None:
        """Delete ``key`` from ``self._sync_cache`` or the locked local L1 cache."""
        if self._sync_cache is not None:
            self._sync_cache.delete(key)
            return
        with self._lock:
            self._entries.pop(full_key, None)

    def _make_key(self, key: str) -> str:
        """Return the driver key ``<key_prefix>:<key>``."""
        return f"{self._key_prefix}:{key}"

    def _on_driver_invalidate(self, keys: Any) -> None:
        """Evict local cache entries matching invalidated keys under lock."""
        with self._lock:
            for key in keys:
                str_key = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                self._entries.pop(str_key, None)


class CacheStore(LockedCacheStoreAdapter):
    """TTL cache store delegating local entries to ``vertebra.cache`` with optional Valkey/Redis drivers."""

    __slots__ = ()
    _DEFAULT_INCLUDE_SYNC: ClassVar[bool] = False

    def __init__(
        self,
        url: str | None = None,
        *,
        include_sync: bool = True,
        async_driver: "AsyncValkeyDriver | AsyncRedisDriver | None" = None,
        sync_driver: "SyncValkeyDriver | SyncRedisDriver | None" = None,
        async_store: AsyncCacheStore | None = None,
        sync_store: SyncCacheStore | None = None,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> None:
        """Initialize store with optional Valkey/Redis backing drivers or neutral cache URL."""
        super().__init__(
            async_driver=async_driver,
            sync_driver=sync_driver,
            key_prefix=key_prefix,
            url=url,
            max_entries=max_entries,
            include_sync=include_sync,
            async_store=async_store,
            sync_store=sync_store,
        )

    @classmethod
    def from_valkey(
        cls,
        config_or_url: "ValkeyConfig | str",
        *,
        include_sync: bool | None = None,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> Self:
        """Create a ``CacheStore`` backed by Valkey with RESP3 client-side invalidation tracking."""
        use_sync = cls._DEFAULT_INCLUDE_SYNC if include_sync is None else include_sync
        valkey_mod = ensure_module("vertebra.db.adapters.valkey")
        cfg = valkey_mod.ValkeyConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            async_driver=valkey_mod.AsyncValkeyDriver(cfg),
            sync_driver=valkey_mod.SyncValkeyDriver(cfg) if use_sync else None,
            key_prefix=key_prefix,
            max_entries=max_entries,
        )

    @classmethod
    def from_redis(
        cls,
        config_or_url: "RedisConfig | str",
        *,
        include_sync: bool | None = None,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> Self:
        """Create a ``CacheStore`` backed by Redis."""
        use_sync = cls._DEFAULT_INCLUDE_SYNC if include_sync is None else include_sync
        redis_mod = ensure_module("vertebra.db.adapters.redis")
        cfg = redis_mod.RedisConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            async_driver=redis_mod.AsyncRedisDriver(cfg),
            sync_driver=redis_mod.SyncRedisDriver(cfg) if use_sync else None,
            key_prefix=key_prefix,
            max_entries=max_entries,
        )


class FastAPICacheStore(CacheStore):
    """FastAPI ``CacheStore`` defaulting ``from_valkey`` and ``from_redis`` to include a sync driver."""

    __slots__ = ()
    _DEFAULT_INCLUDE_SYNC: ClassVar[bool] = True


@overload
def attach_cache_store(app: Any, store: None = None) -> CacheStore: ...


@overload
def attach_cache_store[StoreT: CacheStore | SyncCacheStore | AsyncCacheStore](app: Any, store: StoreT) -> StoreT: ...


def attach_cache_store(
    app: Any,
    store: CacheStore | SyncCacheStore | AsyncCacheStore | None = None,
) -> CacheStore | SyncCacheStore | AsyncCacheStore:
    """Attach a ``CacheStore`` or neutral cache store instance to ``app.state.cache``."""
    resolved = store if store is not None else CacheStore()
    state = getattr(app, "state", None)
    if state is not None:
        set_state_item(state, "cache", resolved)
    return resolved
