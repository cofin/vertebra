"""Module loading, optional attribute resolution, and lazy export utilities for Vertebra."""

import functools
import importlib
import importlib.util
import sys
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from pathlib import Path

from vertebra.typing import (
    MissingDependencyError,
    dependency_flag,
    module_available,
    reset_dependency_cache,
)

__all__ = (
    "MissingDependencyError",
    "dependency_flag",
    "ensure_module",
    "ensure_numpy",
    "ensure_pandas",
    "ensure_pyarrow",
    "import_app",
    "import_module",
    "import_optional",
    "import_optional_attr",
    "import_string",
    "is_app_factory",
    "lazy_exports",
    "module_available",
    "module_to_os_path",
    "parse_factory_expression",
    "reset_dependency_cache",
    "resolve_app",
)

_NON_FACTORY_ATTRS: tuple[str, ...] = ("handler_index", "__rsgi__", "__asgi__", "asgi_app", "wsgi_app")


def is_app_factory(target: Any) -> bool:
    """Return True when ``target`` is a safe zero-parameter synchronous application factory.

    Rejects application instances (including ``Vertebra`` and protocol callables exposing
    ``handler_index``, ``__rsgi__``, ``__asgi__``, ``asgi_app``, or ``wsgi_app``), classes,
    callable object instances, coroutine functions, generator or async-generator functions,
    and any callable that declares parameters (including defaulted parameters, ``*args``, or
    ``**kwargs``). Callables with optional parameters must be invoked explicitly using
    ``module:factory()`` syntax. Accepts synchronous zero-parameter functions, bound methods,
    and ``functools.partial`` wrappers with zero remaining unbound parameters.
    """
    if target is None or isinstance(target, type):
        return False
    if any(hasattr(target, attr) for attr in _NON_FACTORY_ATTRS):
        return False

    base: Any = target
    while isinstance(base, functools.partial):
        base = base.func
    if base is None or isinstance(base, type):
        return False
    if any(hasattr(base, attr) for attr in _NON_FACTORY_ATTRS):
        return False
    inspect_mod = import_module("inspect")
    if not (inspect_mod.isfunction(base) or inspect_mod.ismethod(base)):
        return False

    unwrapped = inspect_mod.unwrap(base)
    if (
        inspect_mod.iscoroutinefunction(target)
        or inspect_mod.iscoroutinefunction(base)
        or inspect_mod.iscoroutinefunction(unwrapped)
        or inspect_mod.isgeneratorfunction(base)
        or inspect_mod.isgeneratorfunction(unwrapped)
        or inspect_mod.isasyncgenfunction(base)
        or inspect_mod.isasyncgenfunction(unwrapped)
    ):
        return False

    try:
        sig = inspect_mod.signature(target)
    except (TypeError, ValueError):
        return False

    return len(sig.parameters) == 0


def parse_factory_expression(attr_expr: str) -> tuple[str, bool, tuple[Any, ...], dict[str, Any]]:
    """Parse ``attr``, ``factory()``, or ``factory(literal_args, key=literal)`` into name, call flag, args, and kwargs."""
    cleaned = attr_expr.strip()
    if not cleaned:
        msg = "Application attribute expression must not be empty"
        raise ValueError(msg)
    ast_mod = import_module("ast")
    try:
        expr = ast_mod.parse(cleaned, mode="eval").body
    except SyntaxError as exc:
        msg = f"Invalid application attribute expression: {cleaned!r}"
        raise ValueError(msg) from exc
    if isinstance(expr, ast_mod.Name):
        return expr.id, False, (), {}
    if isinstance(expr, ast_mod.Call) and isinstance(expr.func, ast_mod.Name):
        call_args = tuple(ast_mod.literal_eval(arg) for arg in expr.args)
        call_kwargs: dict[str, Any] = {}
        for kw in expr.keywords:
            if kw.arg is None:
                msg = f"Unsupported '**kwargs' unpacking in factory expression: {cleaned!r}"
                raise ValueError(msg)
            call_kwargs[kw.arg] = ast_mod.literal_eval(kw.value)
        return expr.func.id, True, call_args, call_kwargs
    msg = f"Unsupported application reference: {cleaned!r}"
    raise ValueError(msg)


def resolve_app(app_path: str) -> tuple[Any, bool]:
    """Import an application target and invoke it when it is an explicit or safe zero-argument factory.

    Supports ``module:attr``, ``module:factory()``, and ``module:factory(literal, ...)`` forms.

    Returns:
        A ``(app, is_factory)`` tuple where ``is_factory`` is ``True`` when the resolved attribute
        was invoked as a factory.
    """
    module_path, attr_name, explicit_call, call_args, call_kwargs = _split_app_path(app_path)
    module = importlib.import_module(module_path)
    target = getattr(module, attr_name)
    if explicit_call:
        if not callable(target):
            msg = f"Application factory target is not callable: {app_path!r}"
            raise ValueError(msg)
        return target(*call_args, **call_kwargs), True
    if is_app_factory(target):
        return target(), True
    return target, False


def import_app(app_path: str, *, call_factory: bool = True) -> Any:
    """Import an application object from a ``module:attr`` or ``module:factory()`` target string."""
    if call_factory:
        app, _is_factory = resolve_app(app_path)
        return app
    module_path, attr_name, _explicit_call, _args, _kwargs = _split_app_path(app_path)
    module = importlib.import_module(module_path)
    return getattr(module, attr_name)


def import_module(module_name: str) -> Any:
    """Import and return a required module, propagating ImportError directly without masking."""
    cached = sys.modules.get(module_name)
    if cached is not None and not getattr(getattr(cached, "__spec__", None), "_initializing", False):
        return cached
    return importlib.import_module(module_name)


def import_optional(module_name: str) -> Any | None:
    """Import and return a cached module when available, or None if not installed."""
    cached = sys.modules.get(module_name)
    if cached is not None and not getattr(getattr(cached, "__spec__", None), "_initializing", False):
        return cached
    if not module_available(module_name):
        return None
    try:
        return importlib.import_module(module_name)
    except ImportError:
        return None


_default_import_optional = import_optional


def import_optional_attr(module_name: str, attr_name: str, default: Any = None) -> Any:
    """Import ``module_name`` when available and return ``getattr(mod, attr_name, default)``."""
    mod = import_optional(module_name)
    if mod is None:
        return default
    return getattr(mod, attr_name, default)


def module_to_os_path(dotted_path: str = "vertebra") -> "Path":
    """Resolve the filesystem directory or file path for an importable module path."""
    spec = importlib.util.find_spec(dotted_path)
    if spec is None:
        msg = f"Cannot locate module specification for {dotted_path!r}"
        raise ModuleNotFoundError(msg)
    path_cls = cast("type[Path]", import_module("pathlib").Path)
    if spec.submodule_search_locations:
        return path_cls(next(iter(spec.submodule_search_locations))).resolve()
    if spec.origin and spec.origin not in {"built-in", "frozen"}:
        return path_cls(spec.origin).resolve().parent
    msg = f"Module {dotted_path!r} does not have a filesystem path"
    raise TypeError(msg)


def ensure_module(
    module_name: str,
    *,
    package: str | None = None,
    extra: str | None = None,
    install_package: str | None = None,
) -> Any:
    """Import and return a cached module, or raise MissingDependencyError if unavailable.

    First-party ``vertebra.*`` modules whose specification exists propagate real ``ImportError``
    failures (such as broken native builds or internal import defects) directly instead of
    masking them as missing optional dependencies. Missing third-party dependencies imported by
    an optional ``vertebra.*`` integration wrapper raise ``MissingDependencyError`` with the
    original ``ModuleNotFoundError`` chained as cause.
    """
    if import_optional is _default_import_optional and module_name.startswith("vertebra."):
        cached = sys.modules.get(module_name)
        if cached is not None and not getattr(getattr(cached, "__spec__", None), "_initializing", False):
            return cached
        if not module_available(module_name):
            raise MissingDependencyError(
                package or module_name,
                install_package=install_package,
                extra=extra,
            )
        try:
            return importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            missing_name = exc.name or ""
            is_optional_wrapper = package is not None or extra is not None or install_package is not None
            is_missing_third_party = bool(missing_name) and not missing_name.startswith("vertebra.")
            if missing_name == module_name or (is_optional_wrapper and is_missing_third_party):
                raise MissingDependencyError(
                    package or module_name,
                    install_package=install_package,
                    extra=extra,
                ) from exc
            raise
    mod = import_optional(module_name)
    if mod is None:
        raise MissingDependencyError(
            package or module_name,
            install_package=install_package,
            extra=extra,
        )
    return mod


def ensure_pyarrow() -> Any:
    """Ensure ``pyarrow`` is installed and return the imported module."""
    return ensure_module("pyarrow", package="pyarrow", install_package="pyarrow")


def ensure_numpy() -> Any:
    """Ensure ``numpy`` is installed and return the imported module."""
    return ensure_module("numpy", package="numpy")


def ensure_pandas() -> Any:
    """Ensure ``pandas`` is installed and return the imported module."""
    return ensure_module("pandas", package="pandas")


def import_string(dotted_path: str) -> Any:
    """Import a module or attribute from a dotted path string."""
    obj: Any = None
    try:
        parts = dotted_path.split(".")
        module = None
        i = len(parts)

        for i in range(len(parts), 0, -1):
            module_path = ".".join(parts[:i])
            try:
                module = importlib.import_module(module_path)
                break
            except ModuleNotFoundError:
                continue
        else:
            _raise_import_error(f"{dotted_path} doesn't look like a module path")

        if module is None:
            _raise_import_error(f"Failed to import any module from {dotted_path}")

        obj = module
        attrs = parts[i:]
        if not attrs and i == len(parts) and len(parts) > 1:
            parent_module_path = ".".join(parts[:-1])
            attr = parts[-1]
            try:
                parent_module = importlib.import_module(parent_module_path)
            except ImportError:
                return obj
            if attr not in parent_module.__dict__:
                _raise_import_error(f"Module '{parent_module_path}' has no attribute '{attr}' in '{dotted_path}'")

        for attr in attrs:
            obj = _resolve_import_attr(obj, attr, module, dotted_path)
    except (ImportError, AttributeError) as e:
        _raise_import_error(f"Could not import '{dotted_path}': {e}", e)
    return obj


def lazy_exports(
    module_name: str,
    exports_or_map: tuple[str, ...] | dict[str, Any],
    mapping: dict[str, tuple[str, str]] | None = None,
) -> tuple[Any, Any]:
    """Create ``__getattr__`` and ``__dir__`` hooks for lazy module attribute exports.

    Args:
        module_name: Fully-qualified name of the module (e.g. ``__name__``).
        exports_or_map: Either a tuple/list of public export names, or a dict
            mapping attribute names to their module paths or ``(module, attr)`` tuples.
        mapping: Optional dictionary mapping attribute names to ``(submodule_path, attr_name)``
            tuples, used when ``exports_or_map`` is a tuple of names.

    Returns:
        A tuple of ``(getattr_fn, dir_fn)`` suitable for assigning to ``__getattr__`` and ``__dir__``.
    """
    if mapping is not None:
        exports = tuple(exports_or_map)
        export_map: dict[str, Any] = mapping
    elif isinstance(exports_or_map, dict):
        export_map = exports_or_map
        exports = tuple(export_map.keys())
    else:
        exports = tuple(exports_or_map)
        export_map = {}

    def getattr_fn(name: str) -> Any:
        if name in export_map:
            target = export_map[name]
            if isinstance(target, tuple):
                submodule_path, attr_name = target
                module = importlib.import_module(submodule_path)
                val = getattr(module, attr_name) if attr_name else module
            elif isinstance(target, str):
                module = importlib.import_module(target)
                val = getattr(module, name) if hasattr(module, name) else module
            else:
                val = target

            target_module = sys.modules.get(module_name)
            if target_module is not None:
                target_module.__dict__[name] = val
            return val

        msg = f"module {module_name!r} has no attribute {name!r}"
        raise AttributeError(msg)

    def dir_fn() -> list[str]:
        target_module = sys.modules.get(module_name)
        mod_keys = set(target_module.__dict__.keys()) if target_module is not None else set()
        return sorted(set(exports) | set(export_map.keys()) | mod_keys)

    return getattr_fn, dir_fn


def _split_app_path(app_path: str) -> tuple[str, str, bool, tuple[Any, ...], dict[str, Any]]:
    """Split ``module:attr`` or ``module:factory(...)`` into module path, attribute name, call flag, and literal args."""
    cleaned = app_path.strip()
    if ":" not in cleaned:
        msg = f"VERTEBRA_APP must be in 'module:attr' format, got: {app_path!r}"
        raise ValueError(msg)
    module_path, raw_attr = cleaned.rsplit(":", 1)
    if not module_path.strip() or not raw_attr.strip():
        msg = f"VERTEBRA_APP must be in 'module:attr' format, got: {app_path!r}"
        raise ValueError(msg)
    attr_name, explicit_call, call_args, call_kwargs = parse_factory_expression(raw_attr)
    return module_path.strip(), attr_name, explicit_call, call_args, call_kwargs


def _raise_import_error(msg: str, exc: Exception | None = None) -> None:
    """Raise an ImportError with optional exception chaining."""
    if exc is not None:
        raise ImportError(msg) from exc
    raise ImportError(msg)


def _resolve_import_attr(obj: Any, attr: str, module: Any | None, dotted_path: str) -> Any:
    """Resolve a dotted attribute path segment on a module or object."""
    try:
        return obj.__getattribute__(attr)
    except AttributeError as exc:
        module_name = module.__name__ if module is not None else "unknown"
        _raise_import_error(f"Module '{module_name}' has no attribute '{attr}' in '{dotted_path}'", exc)
        raise
