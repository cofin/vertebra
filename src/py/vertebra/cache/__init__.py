"""Framework-neutral synchronous and asynchronous cache stores for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.cache._async import AsyncCacheStore
    from vertebra.cache._memory import CacheStats
    from vertebra.cache._sync import SyncCacheStore

__all__ = (
    "AsyncCacheStore",
    "CacheStats",
    "SyncCacheStore",
)

__lazy_modules__ = [
    "vertebra.cache._async",
    "vertebra.cache._memory",
    "vertebra.cache._sync",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AsyncCacheStore": ("vertebra.cache._async", "AsyncCacheStore"),
    "CacheStats": ("vertebra.cache._memory", "CacheStats"),
    "SyncCacheStore": ("vertebra.cache._sync", "SyncCacheStore"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
