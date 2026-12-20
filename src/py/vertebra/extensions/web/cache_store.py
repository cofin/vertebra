"""Thread-safe cache store adapter with locked bounded L1 LRU cache and unified TTL helpers."""

import math
import threading
import time
from collections import OrderedDict
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
from vertebra.utils.text import validate_identifier

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = (
    "AsyncCacheStore",
    "CacheStats",
    "LockedCacheStoreAdapter",
    "SyncCacheStore",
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
    """TTL cache store delegating local entries to neutral ``vertebra.cache`` with locked L1 LRU."""

    __slots__ = (
        "_async_driver",
        "_entries",
        "_key_prefix",
        "_lock",
        "_max_entries",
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
        self._sync_cache: SyncCacheStore | None = (
            SyncCacheStore(url or "memory://", capacity=max_entries, key_prefix=f"{self._key_prefix}:")
            if async_driver is None and sync_driver is None
            else None
        )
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
        if self._sync_cache is not None and renew_for is None:
            return self._sync_cache.get(key)
        full_key = self._make_key(key)
        found, expired, value = self._get_local(full_key)
        if expired:
            if self._sync_cache is not None:
                self._sync_cache.delete(key)
            return None
        if not found:
            if self._sync_driver is not None:
                remote = self._sync_driver.get(full_key)
                if remote is not None and renew_for is not None:
                    ttl_ms = ttl_to_milliseconds(renew_for)
                    ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
                    self._put_local(full_key, remote, None if ttl_s is None else time.monotonic() + ttl_s)
                    if ttl_ms is not None:
                        pexpire = getattr(self._sync_driver, "pexpire", None)
                        if callable(pexpire):
                            pexpire(full_key, ttl_ms)
                        else:
                            self._sync_driver.set(full_key, remote, px=ttl_ms)
                return cast("bytes | None", remote)
            return None
        if value is not None and renew_for is not None:
            ttl_ms = ttl_to_milliseconds(renew_for)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            self._put_local(full_key, value, None if ttl_s is None else time.monotonic() + ttl_s)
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
        """Synchronously store ``value`` under ``key`` with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else (value if type(value) is bytes else bytes(value))
        full_key = self._make_key(key)
        ttl_ms = ttl_to_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        expires_at = None if ttl_s is None else time.monotonic() + ttl_s
        self._put_local(full_key, raw, expires_at)
        if self._sync_cache is not None:
            self._sync_cache.set(key, raw, ttl=ttl_s)
        if self._sync_driver is not None:
            self._sync_driver.set(full_key, raw, px=ttl_ms)

    def delete_sync(self, key: str) -> None:
        """Synchronously delete ``key`` from the store."""
        full_key = self._make_key(key)
        self._delete_local(full_key)
        if self._sync_cache is not None:
            self._sync_cache.delete(key)
        if self._sync_driver is not None:
            self._sync_driver.delete(full_key)

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        """Asynchronously retrieve bytes for ``key`` if present and unexpired."""
        if self._sync_cache is not None and renew_for is None:
            return self._sync_cache.get(key)
        full_key = self._make_key(key)
        found, expired, value = self._get_local(full_key)
        if expired:
            if self._sync_cache is not None:
                self._sync_cache.delete(key)
            return None
        if not found:
            if self._async_driver is not None:
                remote = await self._async_driver.get(full_key)
                if remote is not None and renew_for is not None:
                    ttl_ms = ttl_to_milliseconds(renew_for)
                    ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
                    self._put_local(full_key, remote, None if ttl_s is None else time.monotonic() + ttl_s)
                    if ttl_ms is not None:
                        pexpire: Any = getattr(self._async_driver, "pexpire", None)
                        if callable(pexpire):
                            pexpire_res: Any = pexpire(full_key, ttl_ms)
                            await pexpire_res
                        else:
                            await self._async_driver.set(full_key, remote, px=ttl_ms)
                return cast("bytes | None", remote)
            return None
        if value is not None and renew_for is not None:
            ttl_ms = ttl_to_milliseconds(renew_for)
            ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
            self._put_local(full_key, value, None if ttl_s is None else time.monotonic() + ttl_s)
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
        """Asynchronously store ``value`` under ``key`` with an optional expiration duration."""
        raw = value.encode("utf-8") if isinstance(value, str) else (value if type(value) is bytes else bytes(value))
        full_key = self._make_key(key)
        ttl_ms = ttl_to_milliseconds(expires_in)
        ttl_s = None if ttl_ms is None else ttl_ms / 1000.0
        expires_at = None if ttl_s is None else time.monotonic() + ttl_s
        self._put_local(full_key, raw, expires_at)
        if self._sync_cache is not None:
            self._sync_cache.set(key, raw, ttl=ttl_s)
        if self._async_driver is not None:
            await self._async_driver.set(full_key, raw, px=ttl_ms)

    async def delete(self, key: str) -> None:
        """Asynchronously delete ``key`` from the store."""
        full_key = self._make_key(key)
        self._delete_local(full_key)
        if self._sync_cache is not None:
            self._sync_cache.delete(key)
        if self._async_driver is not None:
            await self._async_driver.delete(full_key)

    async def delete_all(self) -> None:
        """Delete every key under this store's ``key_prefix`` with ``SCAN`` + ``UNLINK``."""
        with self._lock:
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

    async def get_many(self, keys: "Sequence[str]") -> dict[str, bytes | None]:
        """Retrieve multiple keys in a single batch dictionary."""
        return {k: await self.get(k) for k in keys}

    async def set_many(
        self,
        mapping: "Mapping[str, str | bytes]",
        expires_in: int | timedelta | None = None,
    ) -> None:
        """Store multiple key-value pairs with an optional shared expiration."""
        for k, v in mapping.items():
            await self.set(k, v, expires_in=expires_in)

    async def close(self) -> None:
        """Close any underlying remote drivers or neutral cache stores."""
        if self._sync_cache is not None:
            self._sync_cache.close()
        if self._async_driver is not None:
            await self._async_driver.close()
        if self._sync_driver is not None:
            self._sync_driver.close()

    def _get_local(self, full_key: str) -> tuple[bool, bool, bytes | None]:
        """Look up ``full_key`` under lock, returning ``(found, expired, value)``."""
        with self._lock:
            entry = self._entries.get(full_key)
            if entry is None:
                return False, False, None
            value, expires_at = entry
            if expires_at is not None and time.monotonic() >= expires_at:
                self._entries.pop(full_key, None)
                return False, True, None
            self._entries.move_to_end(full_key)
            return True, False, value

    def _put_local(self, full_key: str, value: bytes, expires_at: float | None) -> None:
        """Insert or update ``full_key`` in the lock-guarded bounded LRU local cache."""
        with self._lock:
            self._entries[full_key] = (value, expires_at)
            self._entries.move_to_end(full_key)
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)

    def _delete_local(self, full_key: str) -> bool:
        """Delete ``full_key`` from the local L1 cache under lock."""
        with self._lock:
            return self._entries.pop(full_key, None) is not None

    def _make_key(self, key: str) -> str:
        """Return the driver key ``<key_prefix>:<key>``."""
        return f"{self._key_prefix}:{key}"

    @staticmethod
    def _ttl_milliseconds(expires_in: int | timedelta | None) -> int | None:
        """Convert ``expires_in`` to whole milliseconds, rounding up."""
        return ttl_to_milliseconds(expires_in)

    def _on_driver_invalidate(self, keys: Any) -> None:
        """Evict local cache entries matching invalidated keys under lock."""
        with self._lock:
            for key in keys:
                str_key = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                self._entries.pop(str_key, None)
