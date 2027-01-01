"""Unified Pydantic v2 runtime inspection and bounded TypeAdapter cache."""

import threading
from types import GenericAlias
from typing import Annotated, Any, ClassVar, Final, NewType, TypeAliasType, get_args, get_origin

from vertebra.typing import PYDANTIC_INSTALLED, MissingDependencyError
from vertebra.utils.module_loader import import_optional_attr
from vertebra.utils.type_guards import unwrap_type_alias
from vertebra.utils.weak_cache import CopyOnWriteBoundedCache

__all__ = (
    "get_pydantic_list_adapter",
    "get_pydantic_serializer",
    "get_pydantic_type_adapter",
    "get_pydantic_validator",
    "has_pydantic_core_schema",
    "is_pydantic_schema_type",
)

_PYDANTIC_CLASS_ATTRS: Final[tuple[str, ...]] = (
    "__pydantic_core_schema__",
    "__pydantic_validator__",
    "__pydantic_serializer__",
    "__get_pydantic_core_schema__",
    "__pydantic_complete__",
)

NON_PYDANTIC_FAST_TYPES: Final[frozenset[type[Any]]] = frozenset(
    (dict, list, str, int, float, bool, bytes, tuple, type(None)),
)

_TYPE_ADAPTER_CACHE_MAX_SIZE: Final[int] = 1024
_TYPE_ADAPTER_LOCK: Final[threading.Lock] = threading.Lock()
_TYPE_ADAPTER_CACHE: Final[CopyOnWriteBoundedCache[Any, Any]] = CopyOnWriteBoundedCache(
    _TYPE_ADAPTER_CACHE_MAX_SIZE,
)
_UNLOADED_TYPE_ADAPTER: Final[object] = object()


class _PydanticTypeAdapterState:
    """Module-scoped cache for the lazy-resolved ``pydantic.TypeAdapter`` class."""

    type_adapter_cls: ClassVar[Any] = _UNLOADED_TYPE_ADAPTER


def _resolve_type_adapter_cls() -> Any:
    """Lazy-resolve and cache ``pydantic.TypeAdapter`` or raise ``MissingDependencyError``."""
    if not PYDANTIC_INSTALLED:
        raise MissingDependencyError("pydantic")
    cached = _PydanticTypeAdapterState.type_adapter_cls
    if cached is not _UNLOADED_TYPE_ADAPTER:
        if cached is None:
            raise MissingDependencyError("pydantic")
        return cached
    with _TYPE_ADAPTER_LOCK:
        cached = _PydanticTypeAdapterState.type_adapter_cls
        if cached is not _UNLOADED_TYPE_ADAPTER:
            if cached is None:
                raise MissingDependencyError("pydantic")
            return cached
        resolved = import_optional_attr("pydantic", "TypeAdapter")
        _PydanticTypeAdapterState.type_adapter_cls = resolved
        if resolved is None:
            raise MissingDependencyError("pydantic")
        return resolved


def get_pydantic_type_adapter(target_type: Any) -> Any:
    """Return a cached ``pydantic.TypeAdapter`` for ``target_type``, bypassing cache when unhashable.

    Constructs ``TypeAdapter(target_type)`` outside the cache lock so re-entrant
    Pydantic schema builds cannot deadlock, and applies bounded FIFO copy-on-write eviction.
    """
    adapter_cls = _resolve_type_adapter_cls()
    cached = _TYPE_ADAPTER_CACHE.get(target_type)
    if cached is not None:
        return cached
    return _TYPE_ADAPTER_CACHE.get_or_compute(target_type, lambda: adapter_cls(target_type))


def get_pydantic_list_adapter(item_type: Any) -> Any:
    """Return the shared cached ``TypeAdapter(list[item_type])`` for batch validation."""
    return get_pydantic_type_adapter(GenericAlias(list, (item_type,)))


def get_pydantic_validator(target_type: Any) -> Any | None:
    """Return ``__pydantic_validator__`` when ``target_type`` is a class exposing one."""
    if not isinstance(target_type, type):
        return None
    return getattr(target_type, "__pydantic_validator__", None)


def get_pydantic_serializer(obj_or_type: Any) -> Any | None:
    """Return ``__pydantic_serializer__`` for a Pydantic class or instance when present."""
    target = obj_or_type if isinstance(obj_or_type, type) else type(obj_or_type)
    return getattr(target, "__pydantic_serializer__", None)


def has_pydantic_core_schema(target_type: Any) -> bool:
    """Return True when ``target_type`` is a class exposing Pydantic v2 core-schema attributes."""
    return isinstance(target_type, type) and (
        hasattr(target_type, "__pydantic_core_schema__") or hasattr(target_type, "__get_pydantic_core_schema__")
    )


def is_pydantic_schema_type(target_type: Any) -> bool:
    """Return True when ``target_type`` is a Pydantic schema class, compound annotation, or custom core-schema type."""
    if isinstance(target_type, type):
        if target_type in NON_PYDANTIC_FAST_TYPES:
            return False
        return any(hasattr(target_type, attr) for attr in _PYDANTIC_CLASS_ATTRS) and bool(PYDANTIC_INSTALLED)
    return _is_pydantic_schema_type_inner(target_type, set()) and bool(PYDANTIC_INSTALLED)


def _is_pydantic_schema_type_inner(target_type: Any, seen: set[int]) -> bool:
    """Recursively inspect unwrapped annotations for Pydantic v2 schema markers with cycle detection."""
    raw_id = id(target_type)
    if raw_id in seen:
        return False
    seen.add(raw_id)

    current = target_type
    while True:
        if isinstance(current, TypeAliasType):
            unwrapped = unwrap_type_alias(current)
            if unwrapped is current or isinstance(unwrapped, TypeAliasType):
                return False
            current = unwrapped
            continue
        if isinstance(current, NewType):
            current = current.__supertype__
            continue
        if get_origin(current) is Annotated:
            annotated_args = get_args(current)
            if not annotated_args:
                return False
            current = annotated_args[0]
            continue
        break

    current_id = id(current)
    if current_id != raw_id:
        if current_id in seen:
            return False
        seen.add(current_id)

    if isinstance(current, type):
        return any(hasattr(current, attr) for attr in _PYDANTIC_CLASS_ATTRS)

    origin = get_origin(current)
    if origin is None:
        return False
    if isinstance(origin, TypeAliasType):
        unwrapped_origin = unwrap_type_alias(origin)
        if unwrapped_origin is not origin and _is_pydantic_schema_type_inner(unwrapped_origin, seen):
            return True
    elif isinstance(origin, type) and any(hasattr(origin, attr) for attr in _PYDANTIC_CLASS_ATTRS):
        return True
    return any(
        _is_pydantic_schema_type_inner(arg, seen)
        for arg in get_args(current)
        if arg is not type(None) and arg is not Ellipsis
    )
