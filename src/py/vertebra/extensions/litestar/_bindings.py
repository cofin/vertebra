"""Shared lazy host-binder and dynamic subclass caching helpers for Litestar extensions."""

import threading
from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast

from vertebra.utils.module_loader import ensure_module

__all__ = (
    "LazyHostBinder",
    "resolve_dynamic_subclass",
)


class LazyHostBinder:
    """Thread-safe lazy loader deferring ``host_bind.make_host_binder`` until first attribute access."""

    __slots__ = ("_binder", "_bindings_factory", "_exports", "_lock", "_module_name")

    def __init__(
        self,
        module_name: str,
        bindings_factory: Callable[[Any], Mapping[str, Any]],
        *,
        exports: Iterable[str] = (),
    ) -> None:
        self._module_name = module_name
        self._bindings_factory = bindings_factory
        self._exports = tuple(exports)
        self._lock = threading.Lock()
        self._binder: tuple[Callable[[str], Any], Callable[[], list[str]]] | None = None

    def get(self) -> tuple[Callable[[str], Any], Callable[[], list[str]]]:
        """Return the cached ``(__getattr__, __dir__)`` pair, creating it once under lock."""
        binder = self._binder
        if binder is not None:
            return binder
        with self._lock:
            binder = self._binder
            if binder is None:
                host_bind = ensure_module("vertebra.extensions.web.host_bind")
                binder = host_bind.make_host_binder(
                    self._module_name,
                    self._bindings_factory(host_bind),
                    exports=self._exports,
                )
                self._binder = binder
            return binder

    def getattr(self, name: str) -> Any:
        """Resolve a host-bound export attribute by name."""
        binder_getattr, _ = self.get()
        return binder_getattr(name)


def resolve_dynamic_subclass[T](
    cls: type[T],
    bases: tuple[type[Any], ...],
    *,
    cache: dict[tuple[type[Any], tuple[type[Any], ...]], type[Any]],
    lock: threading.Lock,
    slots_only_if_bases_slotted: bool = False,
    extra_namespace: Mapping[str, Any] | None = None,
) -> type[T]:
    """Return a cached subclass combining ``cls`` with ``bases`` when any base is missing from MRO."""
    missing_bases = tuple(
        base
        for base in bases
        if base not in cls.__mro__ and not any(other is not base and base in other.__mro__ for other in bases)
    )
    if not missing_bases:
        return cls
    key = (cls, missing_bases)
    cached = cache.get(key)
    if cached is not None:
        return cast("type[T]", cached)
    with lock:
        cached = cache.get(key)
        if cached is not None:
            return cast("type[T]", cached)
        namespace: dict[str, Any] = {
            "__module__": cls.__module__,
            "__qualname__": cls.__qualname__,
        }
        if extra_namespace:
            namespace.update(extra_namespace)
        if not slots_only_if_bases_slotted or all("__slots__" in base.__dict__ for base in missing_bases):
            namespace["__slots__"] = ()
        subcls = type(cls.__name__, (cls, *missing_bases), namespace)
        cache[key] = subcls
        return cast("type[T]", subcls)
