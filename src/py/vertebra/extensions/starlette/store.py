"""Sync and async cache store integration for Starlette and FastAPI applications."""

from typing import Any, Self

from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
from vertebra.db.adapters.redis import AsyncRedisDriver, RedisConfig, SyncRedisDriver
from vertebra.db.adapters.valkey import AsyncValkeyDriver, SyncValkeyDriver, ValkeyConfig
from vertebra.extensions.web.cache_store import LockedCacheStoreAdapter
from vertebra.extensions.web.state import set_state_item

__all__ = (
    "AsyncCacheStore",
    "CacheStats",
    "CacheStore",
    "SyncCacheStore",
    "attach_cache_store",
)


class CacheStore(LockedCacheStoreAdapter):
    """TTL cache store delegating local entries to neutral ``vertebra.cache`` with optional Valkey/Redis drivers."""

    __slots__ = ()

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
        super().__init__(
            async_driver=async_driver,
            sync_driver=sync_driver,
            key_prefix=key_prefix,
            url=url,
            max_entries=max_entries,
        )

    @classmethod
    def from_valkey(
        cls,
        config_or_url: ValkeyConfig | str,
        *,
        include_sync: bool = False,
        key_prefix: str = "vertebra",
        max_entries: int = 4096,
    ) -> Self:
        """Create a ``CacheStore`` backed by Valkey with RESP3 client-side invalidation tracking."""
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
        """Create a ``CacheStore`` backed by Redis."""
        cfg = RedisConfig(url=config_or_url) if isinstance(config_or_url, str) else config_or_url
        return cls(
            async_driver=AsyncRedisDriver(cfg),
            sync_driver=SyncRedisDriver(cfg) if include_sync else None,
            key_prefix=key_prefix,
            max_entries=max_entries,
        )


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
