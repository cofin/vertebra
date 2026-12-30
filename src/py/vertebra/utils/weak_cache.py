"""Cycle-free, re-entrancy-safe weakref caches for callable metadata."""

import threading
import types
import weakref
from collections.abc import Callable
from typing import Any, Final, cast

__all__ = (
    "CopyOnWriteBoundedCache",
    "WeakIdentityCache",
    "callable_cache_target",
)

_MISSING: Final[object] = object()


class CopyOnWriteBoundedCache[KeyT, ValueT]:
    """Lock-free-read, copy-on-write bounded FIFO cache for immutable or thread-safe values.

    Reads inspect the current ``_entries`` dictionary reference without acquiring ``_lock``.
    Mutations acquire ``_lock``, copy ``_entries``, evict the oldest key when at ``maxsize``,
    insert the new entry, and atomically swap the dictionary reference. Unhashable keys
    bypass the cache cleanly without raising ``TypeError``.
    """

    __slots__ = ("_entries", "_lock", "_maxsize")

    def __init__(self, maxsize: int = 1024) -> None:
        self._maxsize: Final[int] = maxsize
        self._lock: Final[threading.Lock] = threading.Lock()
        self._entries: dict[KeyT, ValueT] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, key: object) -> bool:
        try:
            return key in self._entries
        except TypeError:
            return False

    def __getitem__(self, key: KeyT) -> ValueT:
        return self._entries[key]

    def get(self, key: KeyT) -> ValueT | None:
        """Return the cached value for ``key``, or ``None`` if absent or unhashable."""
        try:
            return self._entries.get(key)
        except TypeError:
            return None

    def set(self, key: KeyT, value: ValueT) -> ValueT:
        """Store ``value`` under ``key`` with FIFO eviction at ``maxsize``, returning ``value``."""
        if self._maxsize <= 0:
            return value
        try:
            hash(key)
        except TypeError:
            return value
        with self._lock:
            updated = dict(self._entries)
            if key not in updated:
                while len(updated) >= self._maxsize:
                    del updated[next(iter(updated))]
            updated[key] = value
            self._entries = updated
        return value

    def get_or_compute(self, key: KeyT, factory: Callable[[], ValueT]) -> ValueT:
        """Return the cached value for ``key`` or compute it outside the lock and store it."""
        try:
            cached = self._entries.get(key, _MISSING)
        except TypeError:
            return factory()
        if cached is not _MISSING:
            return cast("ValueT", cached)
        value = factory()
        if self._maxsize <= 0:
            return value
        with self._lock:
            current = self._entries
            existing = current.get(key, _MISSING)
            if existing is not _MISSING:
                return cast("ValueT", existing)
            updated = dict(current)
            while len(updated) >= self._maxsize:
                del updated[next(iter(updated))]
            updated[key] = value
            self._entries = updated
        return value

    def clear(self) -> None:
        """Remove all cached entries."""
        with self._lock:
            self._entries = {}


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
