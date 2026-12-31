"""Framework-neutral synchronous and asynchronous cache stores for Vertebra."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.cache._async import AsyncCacheStore
    from vertebra.cache._memory import CacheStats
    from vertebra.cache._sync import SyncCacheStore
    from vertebra.cache.lease import CLAIM_LEASE_S, CLAIM_WRITE_WINDOW_S, AsyncLeaseStore, claim_revision

__all__ = (
    "CLAIM_LEASE_S",
    "CLAIM_WRITE_WINDOW_S",
    "AsyncCacheStore",
    "AsyncLeaseStore",
    "CacheStats",
    "SyncCacheStore",
    "claim_revision",
)

__lazy_modules__ = [
    "vertebra.cache._async",
    "vertebra.cache._memory",
    "vertebra.cache._sync",
    "vertebra.cache.lease",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AsyncCacheStore": ("vertebra.cache._async", "AsyncCacheStore"),
    "AsyncLeaseStore": ("vertebra.cache.lease", "AsyncLeaseStore"),
    "CLAIM_LEASE_S": ("vertebra.cache.lease", "CLAIM_LEASE_S"),
    "CLAIM_WRITE_WINDOW_S": ("vertebra.cache.lease", "CLAIM_WRITE_WINDOW_S"),
    "CacheStats": ("vertebra.cache._memory", "CacheStats"),
    "SyncCacheStore": ("vertebra.cache._sync", "SyncCacheStore"),
    "claim_revision": ("vertebra.cache.lease", "claim_revision"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
