"""Shared lazy host-base class binder for optional web-framework extensions."""

from __future__ import annotations

import sys
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

__all__ = (
    "HostBindingSpec",
    "make_host_binder",
)


@dataclass(frozen=True, slots=True)
class HostBindingSpec:
    """Declarative specification for lazily binding a Vertebra mixin to a host base class.

    Args:
        impl_cls: Vertebra implementation mixin placed first in the bound class MRO.
        host_module: Dotted import path of the host module owning ``host_attr``.
        host_attr: Attribute name of the host base class inside ``host_module``.
        package: Optional distribution name forwarded to ``ensure_module`` for error messages.
        base_name: Name of another bound class in the same module to use as the base class.
        base_resolver: Optional zero-argument callable returning the host base class.
        slots: Optional ``__slots__`` tuple written into the generated class namespace.
        doc: Optional docstring override; defaults to ``impl_cls.__doc__``.
        post_bind: Optional callback invoked with the created class under the binder lock before caching.
    """

    impl_cls: type[Any]
    host_module: str | None = None
    host_attr: str | None = None
    package: str | None = None
    base_name: str | None = None
    base_resolver: Callable[[], type[Any]] | None = None
    slots: tuple[str, ...] | None = None
    doc: str | None = None
    post_bind: Callable[[type[Any]], None] | None = None

    def __post_init__(self) -> None:
        """Validate that exactly one base-class resolution source is configured."""
        has_host_module = self.host_module is not None
        has_host_attr = self.host_attr is not None
        if has_host_module != has_host_attr:
            msg = "host_module and host_attr must either both be set or both be None"
            raise ValueError(msg)
        source_count = int(has_host_module) + int(self.base_name is not None) + int(self.base_resolver is not None)
        if source_count != 1:
            msg = "Specify exactly one of (host_module, host_attr), base_name, or base_resolver"
            raise ValueError(msg)


def make_host_binder(
    module_name: str,
    bindings: Mapping[str, HostBindingSpec],
    *,
    exports: Iterable[str] = (),
) -> tuple[Callable[[str], Any], Callable[[], list[str]]]:
    """Create cached, thread-safe ``__getattr__`` and ``__dir__`` hooks for host-bound classes.

    Args:
        module_name: Owning module ``__name__`` assigned to each built class's ``__module__``.
        bindings: Mapping of public class name to its ``HostBindingSpec``.
        exports: Public export names (typically ``__all__``) included in ``__dir__``.

    Returns:
        A ``(__getattr__, __dir__)`` tuple ready for assignment at module scope.
    """
    spec_map = dict(bindings)
    export_names = frozenset(exports)
    for name, spec in spec_map.items():
        if spec.base_name is not None:
            if spec.base_name == name:
                msg = f"Host binding {name!r} cannot reference itself as base_name"
                raise ValueError(msg)
            if spec.base_name not in spec_map:
                msg = f"Host binding {name!r} references unknown base_name {spec.base_name!r}"
                raise ValueError(msg)

    lock = threading.RLock()
    cache: dict[str, type[Any]] = {}
    resolving: set[str] = set()

    def _resolve(name: str) -> type[Any]:
        cached = cache.get(name)
        if cached is not None:
            return cached
        with lock:
            cached = cache.get(name)
            if cached is not None:
                return cached
            if name in resolving:
                msg = f"Cyclic host binding detected while resolving {module_name}.{name}"
                raise RuntimeError(msg)
            resolving.add(name)
            try:
                spec = spec_map[name]
                if spec.base_name is not None:
                    base_cls = _resolve(spec.base_name)
                elif spec.base_resolver is not None:
                    base_cls = spec.base_resolver()
                else:
                    if spec.host_module is None or spec.host_attr is None:
                        msg = f"Host binding {name!r} is missing host_module or host_attr"
                        raise RuntimeError(msg)
                    host_mod = ensure_module(spec.host_module, package=spec.package)
                    base_cls = getattr(host_mod, spec.host_attr)

                namespace: dict[str, Any] = {
                    "__module__": module_name,
                    "__doc__": spec.impl_cls.__doc__ if spec.doc is None else spec.doc,
                }
                if spec.slots is not None:
                    namespace["__slots__"] = spec.slots

                created = type(name, (spec.impl_cls, base_cls), namespace)
                if spec.post_bind is not None:
                    spec.post_bind(created)
                cache[name] = created
                target_module = sys.modules.get(module_name)
                if target_module is not None:
                    target_module.__dict__[name] = created
                return created
            finally:
                resolving.discard(name)

    def _getattr(name: str) -> Any:
        if name in spec_map:
            return _resolve(name)
        msg = f"module {module_name!r} has no attribute {name!r}"
        raise AttributeError(msg)

    def _dir() -> list[str]:
        target_module = sys.modules.get(module_name)
        mod_keys = set(target_module.__dict__.keys()) if target_module is not None else set()
        return sorted(mod_keys | export_names | spec_map.keys())

    return _getattr, _dir
