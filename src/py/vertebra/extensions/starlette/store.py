"""Sync and async cache store integration for Starlette and FastAPI applications."""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Self

from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig, SyncRedisDriver
from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver, ValkeyConfig
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = (
    "AsyncCacheStore",
    "CacheStats",
    "CacheStore",
    "SyncCacheStore",
    "attach_cache_store",
)


class CacheStore:
    """TTL cache store delegating local entries to neutral vertebra.cache with optional Valkey/Redis drivers."""

    __slots__ = ("_async_driver", "_entries", "_key_prefix", "_max_entries", "_sync_cache", "_sync_driver")

    def __init__(
        self,
        *,
        async_driver: AsyncValkeyDriver | AsyncRedisDriver | None = None,
        sync_driver: SyncValkeyDriver | SyncRedisDriver | None = None,
        key_prefix: str = "vertebra",
        url: str | None = None,
        max_entries: int = 4096,
    ) -> None:
        """Initialize store with optional Valkey/Redis backing drivers or neutral cache URL."""
        if max_entries < 1:
            msg = "max_entries must be at least 1"
            raise ValueError(msg)
        self._key_prefix = validate_identifier(key_prefix, "key_prefix", allow_hyphens=True)
        self._max_entries = max_entries
        self._entries: OrderedDict[str, tuple[bytes, float | None]] = OrderedDict()
        self._async_driver = async_driver
        self._sync_driver = sync_driver
        self._sync_cache: SyncCacheStore | None = (
            SyncCacheStore(url or "memory://", capacity=max_entries, key_prefix=f"{self._key_prefix}:")
            if async_driver is None and sync_driver is None
            else None
        )
        if isinstance(async_driver, (AsyncValkeyDriver, AsyncRedisDriver)):
            async_driver.add_invalidation_listener(self._on_driver_invalidate)

    @classmethod
    def from_valkey(
        cls,
        config_or_url: ValkeyConfig | str,
        *,
        include_sync: bool = False,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> Self:
        """Create a CacheStore backed by Valkey with RESP3 client-side invalidation tracking."""
        cfg = ValkeyConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            async_driver=AsyncValkeyDriver(cfg),
            sync_driver=SyncValkeyDriver(cfg) if include_sync else None,
            key_prefix=key_prefix,
            max_entries=max_entries,
        )

    @classmethod
    def from_redis(
        cls,
        config_or_url: RedisConfig | str,
        *,
        include_sync: bool = False,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> Self:
        """Create a CacheStore backed by Redis."""
        cfg = RedisConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            async_driver=AsyncRedisDriver(cfg),
            sync_driver=SyncRedisDriver(cfg) if include_sync else None,
            key_prefix=key_prefix,
            max_entries=max_entries,
        )

    @property
    def key_prefix(self) -> str:
        """Return the namespace prepended to every stored key."""
        return self._key_prefix

    def get_sync(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Synchronously retrieve bytes for key if present and unexpired."""
        if self._sync_cache is not None and renew_for is None:
            return self._sync_cache.get(key)
        full_key = self._make_key(key)
        entry = self._entries.get(full_key)
        if entry is None:
            if self._sync_driver is not None:
                remote = self._sync_driver.get(full_key)
                if remote is not None and renew_for is not None:
                    ttl_ms = self._ttl_milliseconds(renew_for)
                    ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
                    self._put_local(full_key, remote, None if ttl_s is None else time.monotonic() + ttl_s)
                    if ttl_ms is not None:
                        pexpire = getattr(self._sync_driver, "pexpire", None)
                        if callable(pexpire):
                            pexpire(full_key, ttl_ms)
                        else:
                            self._sync_driver.set(full_key, remote, px=ttl_ms)
                return remote
            return None
        value, expires_at = entry
        now = time.monotonic()
        if expires_at is not None and now >= expires_at:
            self._entries.pop(full_key, None)
            if self._sync_cache is not None:
                self._sync_cache.delete(key)
            return None
        self._entries.move_to_end(full_key)
        if renew_for is not None:
            ttl_ms = self._ttl_milliseconds(renew_for)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            self._put_local(full_key, value, None if ttl_s is None else now + ttl_s)
            if self._sync_cache is not None:
                self._sync_cache.set(key, value, ttl=ttl_s)
            if self._sync_driver is not None and ttl_ms is not None:
                pexpire = getattr(self._sync_driver, "pexpire", None)
                if callable(pexpire):
                    pexpire(full_key, ttl_ms)
                else:
                    self._sync_driver.set(full_key, value, px=ttl_ms)
        return value

    def set_sync(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Synchronously store value under key with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        full_key = self._make_key(key)
        ttl_ms = self._ttl_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        expires_at = None if ttl_s is None else time.monotonic() + ttl_s
        self._put_local(full_key, raw, expires_at)
        if self._sync_cache is not None:
            self._sync_cache.set(key, raw, ttl=ttl_s)
        if self._sync_driver is not None:
            self._sync_driver.set(full_key, raw, px=ttl_ms)

    def delete_sync(self, key: str) -> None:
        """Synchronously delete key from the store."""
        full_key = self._make_key(key)
        self._entries.pop(full_key, None)
        if self._sync_cache is not None:
            self._sync_cache.delete(key)
        if self._sync_driver is not None:
            self._sync_driver.delete(full_key)

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Asynchronously retrieve bytes for key if present and unexpired."""
        if self._sync_cache is not None and renew_for is None:
            return self._sync_cache.get(key)
        full_key = self._make_key(key)
        entry = self._entries.get(full_key)
        if entry is None:
            if self._async_driver is not None:
                remote = await self._async_driver.get(full_key)
                if remote is not None and renew_for is not None:
                    ttl_ms = self._ttl_milliseconds(renew_for)
                    ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
                    self._put_local(full_key, remote, None if ttl_s is None else time.monotonic() + ttl_s)
                    if ttl_ms is not None:
                        pexpire: Any = getattr(self._async_driver, "pexpire", None)
                        if callable(pexpire):
                            pexpire_res: Any = pexpire(full_key, ttl_ms)
                            await pexpire_res
                        else:
                            await self._async_driver.set(full_key, remote, px=ttl_ms)
                return remote
            return None
        value, expires_at = entry
        now = time.monotonic()
        if expires_at is not None and now >= expires_at:
            self._entries.pop(full_key, None)
            if self._sync_cache is not None:
                self._sync_cache.delete(key)
            return None
        self._entries.move_to_end(full_key)
        if renew_for is not None:
            ttl_ms = self._ttl_milliseconds(renew_for)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            self._put_local(full_key, value, None if ttl_s is None else now + ttl_s)
            if self._sync_cache is not None:
                self._sync_cache.set(key, value, ttl=ttl_s)
            if self._async_driver is not None and ttl_ms is not None:
                pexpire_local: Any = getattr(self._async_driver, "pexpire", None)
                if callable(pexpire_local):
                    pexpire_local_res: Any = pexpire_local(full_key, ttl_ms)
                    await pexpire_local_res
                else:
                    await self._async_driver.set(full_key, value, px=ttl_ms)
        return value

    async def set(
        self,
        key: str,
        value: str | bytes,
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Asynchronously store value under key with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        full_key = self._make_key(key)
        ttl_ms = self._ttl_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        expires_at = None if ttl_s is None else time.monotonic() + ttl_s
        self._put_local(full_key, raw, expires_at)
        if self._sync_cache is not None:
            self._sync_cache.set(key, raw, ttl=ttl_s)
        if self._async_driver is not None:
            await self._async_driver.set(full_key, raw, px=ttl_ms)

    async def delete(self, key: str) -> None:
        """Asynchronously delete key from the store."""
        full_key = self._make_key(key)
        self._entries.pop(full_key, None)
        if self._sync_cache is not None:
            self._sync_cache.delete(key)
        if self._async_driver is not None:
            await self._async_driver.delete(full_key)

    async def delete_all(self) -> None:
        """Delete every key under this store's ``key_prefix`` with ``SCAN`` + ``UNLINK``."""
        self._entries.clear()
        if self._sync_cache is not None:
            self._sync_cache.clear()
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

    async def get_many(self, keys: Sequence[str]) -> dict[str, bytes | None]:
        """Retrieve multiple keys in a single batch dictionary."""
        return {k: await self.get(k) for k in keys}

    async def set_many(
        self,
        mapping: Mapping[str, str | bytes],
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration."""
        for k, v in mapping.items():
            await self.set(k, v, expires_in=expires_in)

    async def close(self) -> None:
        """Close any underlying Valkey, Redis, or neutral cache stores."""
        if self._sync_cache is not None:
            self._sync_cache.close()
        if self._async_driver is not None:
            await self._async_driver.close()
        if self._sync_driver is not None:
            self._sync_driver.close()

    def _put_local(self, full_key: str, value: bytes, expires_at: float | None) -> None:
        """Insert or update ``full_key`` in the bounded LRU local cache."""
        self._entries[full_key] = (value, expires_at)
        self._entries.move_to_end(full_key)
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def _make_key(self, key: str) -> str:
        """Return the driver key ``<key_prefix>:<key>``."""
        return f"{self._key_prefix}:{key}"

    @staticmethod
    def _ttl_milliseconds(expires_in: int | timedelta | None) -> int | None:
        """Convert ``expires_in`` to whole milliseconds, rounding up."""
        if expires_in is None:
            return None
        seconds = expires_in.total_seconds() if isinstance(expires_in, timedelta) else float(expires_in)
        if seconds <= 0:
            raise ValueError("expires_in must be a positive duration")
        return math.ceil(seconds * 1000)

    def _on_driver_invalidate(self, keys: Any) -> None:
        """Evict local cache entries matching invalidated keys."""
        for key in keys:
            str_key = key.decode("utf-8") if isinstance(key, bytes) else str(key)
            self._entries.pop(str_key, None)


def attach_cache_store(
    app: Any,
    store: CacheStore | SyncCacheStore | AsyncCacheStore | None = None,
) -> CacheStore | SyncCacheStore | AsyncCacheStore:
    """Attach a CacheStore or neutral cache store instance to ``app.state.cache``."""
    resolved = store if store is not None else CacheStore()
    state = getattr(app, "state", None)
    if state is not None:
        if isinstance(state, dict):
            state["cache"] = resolved
        else:
            state.cache = resolved
    return resolved
