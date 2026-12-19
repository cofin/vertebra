"""Cycle-free, re-entrancy-safe weakref caches for callable metadata."""

import threading
import types
import weakref
from collections.abc import Callable
from typing import Any

__all__ = (
    "WeakIdentityCache",
    "callable_cache_target",
)


def callable_cache_target(fn: Callable[..., Any]) -> tuple[Any, str]:
    """Return a weakref-friendly cache target and binding tag for a callable.

    Args:
        fn: Callable whose signature or calling convention is being cached.

    Returns:
        A ``(target, tag)`` pair suitable as a key component in :class:`WeakIdentityCache`.
    """
    if isinstance(fn, types.MethodType):
        return fn.__func__, "bound"
    if isinstance(fn, types.BuiltinMethodType):
        owner = fn.__self__
        if owner is not None and not isinstance(owner, types.ModuleType):
            target = owner if isinstance(owner, type) else type(owner)
            kind = "builtin_cls" if isinstance(owner, type) else "builtin"
            return target, f"{kind}:{fn.__name__}"
    return fn, "direct"


class WeakIdentityCache[TagT, ValueT]:
    """Thread-safe, cycle-free weakref cache keyed by ``(id(target), tag)``.

    Uses ``threading.RLock`` so re-entrant garbage-collection finalizers, trace hooks, or
    signal handlers running on the same thread never deadlock, and identifies entries in
    the eviction callback via the ``dead_ref`` parameter without capturing a mutable box.
    """

    __slots__ = ("_entries", "_lock")

    def __init__(self) -> None:
        self._lock: threading.RLock = threading.RLock()
        self._entries: dict[tuple[int, TagT], tuple[weakref.ref[Any], ValueT]] = {}

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def __contains__(self, key: object) -> bool:
        with self._lock:
            return key in self._entries

    def get(self, target: Any, tag: TagT) -> ValueT | None:
        """Return the cached value for ``(target, tag)`` when still live, or ``None``."""
        key = (id(target), tag)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and entry[0]() is target:
                return entry[1]
        return None

    def set(self, target: Any, tag: TagT, value: ValueT) -> bool:
        """Store ``value`` weakly keyed by ``(target, tag)``, returning ``False`` if unweakrefable."""
        key = (id(target), tag)
        entries = self._entries
        lock = self._lock

        def _evict(dead_ref: weakref.ref[Any]) -> None:
            with lock:
                current = entries.get(key)
                if current is not None and current[0] is dead_ref:
                    del entries[key]

        try:
            ref = weakref.ref(target, _evict)
        except TypeError:
            return False
        with lock:
            entries[key] = (ref, value)
        return True

    def get_or_compute(
        self,
        target: Any,
        tag: TagT,
        compute: Callable[[], ValueT],
    ) -> ValueT:
        """Return the cached value for ``(target, tag)`` or compute, weakly store, and return it."""
        key = (id(target), tag)
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None and entry[0]() is target:
                return entry[1]
        value = compute()
        self.set(target, tag, value)
        return value
