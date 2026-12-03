"""Relative key-prefix resolution for wrappers backed by ``SyncCacheStore`` or ``AsyncCacheStore``."""

from __future__ import annotations

from typing import Any

__all__ = ("resolve_relative_key_prefix",)


def resolve_relative_key_prefix(store: Any, key_prefix: str, *, owns_store: bool) -> str:
    """Return the relative key prefix a cache wrapper should prepend before calling ``store``.

    Args:
        store: Backing ``SyncCacheStore``, ``AsyncCacheStore``, or compatible cache object.
        key_prefix: Logical key prefix requested by the wrapper.
        owns_store: Whether the wrapper constructed ``store`` itself with ``key_prefix``.

    Returns:
        Relative prefix string that avoids duplicating the store's own namespace prefix while
        preserving key isolation when sharing a store configured with an unrelated prefix.
    """
    if owns_store:
        return ""
    raw_store_prefix = getattr(store, "key_prefix", None)
    if not isinstance(raw_store_prefix, str):
        raw_store_prefix = getattr(store, "_key_prefix", "")
    store_prefix = raw_store_prefix if isinstance(raw_store_prefix, str) else ""
    if store_prefix == key_prefix:
        return ""
    if store_prefix and key_prefix.startswith(store_prefix):
        return key_prefix.removeprefix(store_prefix)
    return key_prefix
