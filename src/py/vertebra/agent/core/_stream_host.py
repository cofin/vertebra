"""Shared stream-host mount flags and owned sync-cache lifecycle mixin."""

from __future__ import annotations

from typing import ClassVar

from vertebra.cache import SyncCacheStore

__all__ = ("StreamHostMixin",)


class StreamHostMixin:
    """Share native-mount flags, Python-stream pinning, and owned sync-cache lifecycle across stream hosts."""

    _native_mount: bool
    _python_streams: bool
    _owned_sync_cache: SyncCacheStore | None
    _sync_cache_key_prefix: ClassVar[str] = ""

    def mark_native_mount(self) -> None:
        """Record that a native Vertebra route serves this host, so its streams may use the ingress hub."""
        self._native_mount = True

    def require_python_streams(self) -> None:
        """Record that a Python host also serves this instance; its streams stay in Python."""
        self._python_streams = True

    def _ensure_owned_sync_cache(self, cache_url: str) -> SyncCacheStore:
        """Lazily construct and return the owned ``SyncCacheStore`` for ``cache_url``."""
        if self._owned_sync_cache is None:
            self._owned_sync_cache = SyncCacheStore(cache_url, key_prefix=self._sync_cache_key_prefix)
        return self._owned_sync_cache

    def _close_owned_sync_cache(self) -> None:
        """Close and clear the owned ``SyncCacheStore`` when present."""
        if self._owned_sync_cache is not None:
            self._owned_sync_cache.close()
            self._owned_sync_cache = None
