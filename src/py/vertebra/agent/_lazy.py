"""Lazy export helper for agent packages with MissingDependencyError mapping."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from vertebra._typing import MissingDependencyError
from vertebra.utils.module_loader import lazy_exports

__all__ = ("agent_lazy_exports",)


def agent_lazy_exports(
    module_name: str,
    exports: Sequence[str],
    mapping: Mapping[str, tuple[str, str]],
) -> tuple[Callable[[str], Any], Callable[[], list[str]]]:
    """Create PEP 562 ``__getattr__`` and ``__dir__`` hooks for agent packages.

    Wraps :func:`vertebra.utils.module_loader.lazy_exports` so failed submodule
    imports raise :class:`~vertebra._typing.MissingDependencyError` naming the
    target module instead of a bare ``ImportError``. Existing
    ``MissingDependencyError`` instances and ``AttributeError`` lookups for
    unknown names propagate unchanged.

    Args:
        module_name: Fully-qualified module name (typically ``__name__``).
        exports: Public symbol names listed in ``__all__``.
        mapping: Map from exported attribute name to ``(submodule_path, attr_name)``.
            An empty ``attr_name`` resolves to the submodule itself.

    Returns:
        A ``(__getattr__, __dir__)`` function pair.
    """
    export_map = dict(mapping)
    inner_getattr, inner_dir = lazy_exports(module_name, tuple(exports), export_map)
    dir_fn: Callable[[], list[str]] = inner_dir

    def getattr_fn(name: str) -> Any:
        try:
            return inner_getattr(name)
        except MissingDependencyError:
            raise
        except ImportError as exc:
            target = export_map.get(name)
            missing_module = target[0] if target is not None else name
            raise MissingDependencyError(missing_module) from exc

    return getattr_fn, dir_fn
