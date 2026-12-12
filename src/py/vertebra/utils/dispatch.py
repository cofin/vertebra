"""O(1) MRO-cached type dispatch dictionary for serializers, parameter binders, and type converters."""

from __future__ import annotations

import threading
from collections.abc import Iterable
from typing import Any, Final, cast, final

__all__ = ("TypeDispatcher",)

_MISS: Final[object] = object()


@final
class TypeDispatcher[T]:
    """Dictionary-like type-to-value dispatcher with O(1) cached MRO fallback lookup."""

    __slots__ = ("_cache", "_exact_map", "_lock")

    def __init__(self) -> None:
        self._exact_map: dict[type[Any], T] = {}
        self._cache: dict[type[Any], T | object] = {}
        self._lock: threading.Lock = threading.Lock()

    def register(self, target_type: type[Any], handler: T) -> None:
        """Register ``handler`` for ``target_type`` and invalidate cached MRO lookups."""
        with self._lock:
            updated_exact = dict(self._exact_map)
            updated_exact[target_type] = handler
            self._exact_map = updated_exact
            self._cache = {}

    def register_all(self, mappings: Iterable[tuple[type[Any], T]]) -> None:
        """Register multiple ``(target_type, handler)`` pairs and invalidate cached MRO lookups."""
        pairs = list(mappings)
        with self._lock:
            updated_exact = dict(self._exact_map)
            for target_type, handler in pairs:
                updated_exact[target_type] = handler
            self._exact_map = updated_exact
            self._cache = {}

    def get(self, obj_or_type: Any) -> T | None:
        """Resolve the handler for a type or instance using exact match followed by cached MRO lookup."""
        target_type: type[Any] = obj_or_type if isinstance(obj_or_type, type) else type(obj_or_type)
        exact_map = self._exact_map
        exact = exact_map.get(target_type)
        if exact is not None:
            return exact

        cached = self._cache.get(target_type, _MISS)
        if cached is not _MISS:
            return None if cached is None else cast("T", cached)

        resolved: T | None = None
        for base in target_type.__mro__[1:]:
            candidate = exact_map.get(base)
            if candidate is not None:
                resolved = candidate
                break

        with self._lock:
            if self._exact_map is exact_map:
                updated_cache = dict(self._cache)
                updated_cache[target_type] = resolved
                self._cache = updated_cache
        return resolved

    def clear_cache(self) -> None:
        """Clear the internal MRO resolution cache while retaining registered types."""
        with self._lock:
            self._cache = {}

    def __getitem__(self, obj_or_type: Any) -> T:
        """Return the handler for ``obj_or_type`` or raise ``KeyError``."""
        resolved = self.get(obj_or_type)
        if resolved is None:
            raise KeyError(obj_or_type)
        return resolved

    def __contains__(self, obj_or_type: object) -> bool:
        """Return True if ``obj_or_type`` matches a registered type directly or via MRO."""
        return self.get(obj_or_type) is not None
