"""NumPy serialization helpers for ``vertebra.utils.serializers``.

Aligned with vtb.
"""

import sys
import threading
from typing import Any, ClassVar, Final, cast

from vertebra.typing import NUMPY_INSTALLED
from vertebra.utils.module_loader import import_optional

__all__ = ("numpy_array_enc_hook", "reset_numpy_type_cache")

_UNLOADED_NUMPY_TYPES: Final[object] = object()
_NUMPY_CACHE_LOCK: Final[threading.Lock] = threading.Lock()


class _NumpyTypeCache:
    """Module-scoped cache for optional NumPy array and scalar base classes."""

    types: ClassVar[tuple[type[Any], type[Any]] | object | None] = _UNLOADED_NUMPY_TYPES


def reset_numpy_type_cache() -> None:
    """Reset the cached NumPy class handles."""
    with _NUMPY_CACHE_LOCK:
        _NumpyTypeCache.types = _UNLOADED_NUMPY_TYPES


def _resolve_numpy_types() -> tuple[type[Any], type[Any]] | None:
    """Lazy-resolve and cache ``(numpy.ndarray, numpy.generic)`` under a lock."""
    cached = _NumpyTypeCache.types
    if cached is not _UNLOADED_NUMPY_TYPES:
        return cast("tuple[type[Any], type[Any]] | None", cached)
    with _NUMPY_CACHE_LOCK:
        cached = _NumpyTypeCache.types
        if cached is not _UNLOADED_NUMPY_TYPES:
            return cast("tuple[type[Any], type[Any]] | None", cached)
        np = import_optional("numpy")
        resolved: tuple[type[Any], type[Any]] | None = None if np is None else (np.ndarray, np.generic)
        _NumpyTypeCache.types = resolved
        return resolved


def numpy_array_enc_hook(value: Any) -> Any:
    """Encode NumPy arrays and scalars to JSON-compatible values."""
    if sys.modules.get("numpy") is None or not NUMPY_INSTALLED:
        return value
    numpy_types = _resolve_numpy_types()
    if numpy_types is None:
        return value
    ndarray_cls, generic_cls = numpy_types
    if isinstance(value, ndarray_cls):
        return value.tolist()
    if isinstance(value, generic_cls):
        return value.item()
    return value
