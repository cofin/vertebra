"""Litestar v2 and v3 route extraction and typed path parameter conversion for Rust matchit 0.9."""

import contextlib
import functools
import inspect
import operator
import types
import weakref
from typing import TYPE_CHECKING, Annotated, Any, Generic, TypeAliasType, TypeVar, Union, cast, get_args, get_origin

from vertebra.server.routing.paths import (
    BaseRouteCompiler,
    RouterTable,
    compile_match_regex,
    convert_path_params,
    extract_param_types_from_path,
    make_handler_id,
    normalize_path_for_matchit,
)
from vertebra.server.routing.paths import ExtractedRoute as BaseExtractedRoute
from vertebra.utils.type_guards import unwrap_type_alias

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping

__all__ = (
    "BaseRouteCompiler",
    "ExtractedRoute",
    "RouteCompiler",
    "RouterTable",
    "contains_unresolved_typevar",
    "convert_path_params",
    "extract_route_entries",
    "extract_routes",
    "normalize_path_for_matchit",
    "resolve_controller_typevar_map",
    "resolve_handler_callable_and_controller",
    "substitute_controller_type_params",
)

_EXECUTED_AUTOWIRE_PLUGINS: weakref.WeakSet[Any] = weakref.WeakSet()


class ExtractedRoute(BaseExtractedRoute, frozen=True, kw_only=True):
    """Pre-compiled Litestar route entry indexed by stable uint64 handler_id."""

    route: Any = None
    route_handler: Any = None
    kwargs_model: Any = None
    injection_setup: Any = None


class RouteCompiler(BaseRouteCompiler):
    """Compiler extracting Litestar v2 and v3 route handlers into a RouterTable."""

    __slots__ = ()

    def compile(self, app: Any) -> RouterTable:
        """Compile all HTTP routes on the given Litestar application into a RouterTable."""
        if hasattr(app, "route_handlers"):
            for _plugin, on_init in claim_autowire_plugins(app):
                on_init(app)
        return extract_routes(app)

    def extract_entries(self, app: Any) -> list[ExtractedRoute]:
        """Return all extracted route descriptors as a list."""
        return extract_route_entries(app)


def extract_routes(app: Any) -> RouterTable:
    """Extract all HTTP routes from a Litestar v2 or v3 app by inspecting app.routes."""
    extracted: dict[int, ExtractedRoute] = {}
    for route in getattr(app, "routes", ()):
        path_template = getattr(route, "path", None)
        handler_map = getattr(route, "route_handler_map", None)
        if not isinstance(path_template, str) or not isinstance(handler_map, dict):
            continue
        matchit_path = normalize_path_for_matchit(path_template)
        param_types = extract_param_types_from_path(path_template)
        regex_pattern = compile_match_regex(path_template)

        for method, raw_entry in handler_map.items():
            method_upper = str(method).upper()
            route_handler, kwargs_model = unpack_route_handler_map_entry(raw_entry)
            injection_setup = getattr(route_handler, "_injection_setup", None)
            if kwargs_model is None and hasattr(route_handler, "_get_kwargs_model_for_route"):
                path_parameters = getattr(route, "path_parameters", ())
                kwargs_model = route_handler._get_kwargs_model_for_route(path_parameters)
            handler_id = make_handler_id(method_upper, matchit_path)
            extracted[handler_id] = ExtractedRoute(
                handler_id=handler_id,
                method=method_upper,
                path_template=path_template,
                matchit_path=matchit_path,
                route=route,
                route_handler=route_handler,
                kwargs_model=kwargs_model,
                injection_setup=injection_setup,
                param_types=param_types,
                regex_pattern=regex_pattern,
            )
    return RouterTable(extracted)


def extract_route_entries(app: Any) -> list[ExtractedRoute]:
    """Return a flat list of ExtractedRoute descriptors from a Litestar v2 or v3 app."""
    return list(extract_routes(app).routes.values())


def resolve_controller_typevar_map(
    owner_or_cls: Any,
    *,
    method: "Callable[..., Any] | None" = None,
) -> dict[TypeVar, Any]:
    """Resolve ``__orig_bases__`` ``TypeVar`` bindings recursively across generic ``Controller`` bases."""
    if owner_or_cls is None:
        return {}
    cls = owner_or_cls if isinstance(owner_or_cls, type) else type(owner_or_cls)
    resolved: dict[TypeVar, Any] = {}
    per_class: dict[type[Any], dict[TypeVar, Any]] = {}

    def _walk(current: type[Any], current_map: "Mapping[Any, Any]") -> None:
        if current is object:
            return
        if current.__name__ == "Controller" and not current.__dict__.get("__orig_bases__"):
            return
        if current_map:
            class_entry = per_class.setdefault(current, {})
            for key, val in current_map.items():
                if isinstance(key, TypeVar) and val is not key:
                    class_entry.setdefault(key, val)
        own_orig_bases: tuple[Any, ...] = current.__dict__.get("__orig_bases__", ())
        if not own_orig_bases:
            for base in current.__bases__:
                _walk(base, {})
            return
        for orig_base in own_orig_bases:
            origin = get_origin(orig_base)
            if origin is Generic:
                continue
            if origin is None:
                if isinstance(orig_base, type):
                    _walk(orig_base, {})
                continue
            type_params: tuple[Any, ...] = getattr(origin, "__parameters__", ())
            type_args = get_args(orig_base)
            child_map: dict[Any, Any] = {}
            for param, arg in zip(type_params, type_args, strict=False):
                resolved_arg = substitute_controller_type_params(arg, current_map)
                child_map[param] = resolved_arg
                if resolved_arg is not param and isinstance(param, TypeVar):
                    resolved.setdefault(param, resolved_arg)
            _walk(origin, child_map)

    _walk(cls, {})
    if method is not None:
        decl_cls = _find_method_defining_class(cls, method)
        if decl_cls is not None and decl_cls in per_class:
            return {**resolved, **per_class[decl_cls]}
    return resolved


def substitute_controller_type_params(annotation: Any, mapping: "Mapping[Any, Any]") -> Any:
    """Substitute bound ``TypeVar`` instances inside ``annotation`` while preserving wrappers and metadata."""
    if not mapping:
        return annotation
    if isinstance(annotation, TypeVar) and annotation in mapping:
        return mapping[annotation]

    origin = get_origin(annotation)
    if origin is None:
        return annotation

    args = get_args(annotation)
    if not args:
        return annotation

    if origin is Annotated:
        inner = args[0]
        new_inner = substitute_controller_type_params(inner, mapping)
        if new_inner is inner:
            return annotation
        return cast("Any", Annotated)[(new_inner, *args[1:])]

    if origin is Union or origin is types.UnionType:
        new_args = tuple(substitute_controller_type_params(arg, mapping) for arg in args)
        if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
            return annotation
        try:
            return functools.reduce(operator.or_, new_args)
        except TypeError:
            return cast("Any", Union)[new_args]

    if len(args) == 2 and isinstance(args[0], list):
        new_param_types = [substitute_controller_type_params(arg, mapping) for arg in args[0]]
        new_return = substitute_controller_type_params(args[1], mapping)
        if new_return is args[1] and all(new_p is old_p for new_p, old_p in zip(new_param_types, args[0], strict=True)):
            return annotation
        return origin[new_param_types, new_return]

    new_args = tuple(substitute_controller_type_params(arg, mapping) for arg in args)
    if all(new_arg is old_arg for new_arg, old_arg in zip(new_args, args, strict=True)):
        return annotation
    if len(new_args) == 1:
        return origin[new_args[0]]
    return origin[new_args]


def contains_unresolved_typevar(annotation: Any, _seen: set[int] | None = None) -> bool:
    """Return True when ``annotation`` contains an unbound ``TypeVar`` anywhere in its type tree."""
    if isinstance(annotation, TypeVar):
        return True
    if annotation is None or annotation is inspect.Parameter.empty or annotation is inspect.Signature.empty:
        return False
    seen = _seen if _seen is not None else set()
    obj_id = id(annotation)
    if obj_id in seen:
        return False
    seen.add(obj_id)
    if isinstance(annotation, TypeAliasType):
        unwrapped = unwrap_type_alias(annotation)
        if unwrapped is not annotation:
            return contains_unresolved_typevar(unwrapped, seen)
        return False
    args = get_args(annotation)
    if not args:
        return False
    for arg in args:
        if isinstance(arg, list):
            if any(contains_unresolved_typevar(item, seen) for item in arg):
                return True
        elif contains_unresolved_typevar(arg, seen):
            return True
    return False


def resolve_handler_callable_and_controller(
    handler: Any,
) -> tuple["Callable[..., Any] | None", "Callable[..., Any] | None", type[Any] | None]:
    """Resolve the bound execution callable, signature inspection callable, and Controller class for ``handler``."""
    raw_fn = getattr(handler, "fn", None)
    fn = _unwrap_litestar_async_callable(getattr(raw_fn, "value", raw_fn))
    raw_bound_fn = getattr(handler, "bound_fn", None)
    bound_fn = _unwrap_litestar_async_callable(getattr(raw_bound_fn, "value", raw_bound_fn))
    owner = getattr(handler, "owner", None)

    bound_self = getattr(bound_fn, "__self__", None) if callable(bound_fn) else None
    fn_self = getattr(fn, "__self__", None) if callable(fn) else None

    controller_instance: Any = None
    controller_cls: type[Any] | None = None

    if _is_controller_target(owner):
        if isinstance(owner, type):
            controller_cls = owner
            if bound_self is not None and isinstance(bound_self, owner):
                controller_instance = bound_self
            elif fn_self is not None and isinstance(fn_self, owner):
                controller_instance = fn_self
        else:
            controller_instance = owner
            controller_cls = type(owner)
    elif _is_controller_target(bound_self):
        controller_instance = bound_self
        controller_cls = type(bound_self)
    elif _is_controller_target(fn_self):
        controller_instance = fn_self
        controller_cls = type(fn_self)

    if callable(bound_fn):
        hint_source = fn if callable(fn) else bound_fn
        hint_fn = getattr(hint_source, "__func__", hint_source)
        return bound_fn, hint_fn, controller_cls

    if not callable(fn):
        return None, None, controller_cls

    hint_fn = getattr(fn, "__func__", fn)
    if fn_self is None and controller_cls is not None and inspect.isfunction(fn) and _has_leading_self_parameter(fn):
        if controller_instance is None:
            return None, None, controller_cls
        return types.MethodType(fn, controller_instance), hint_fn, controller_cls

    return fn, hint_fn, controller_cls


def _is_controller_target(target: Any) -> bool:
    if target is None:
        return False
    cls = target if isinstance(target, type) else type(target)
    return any(base.__name__ == "Controller" for base in cls.__mro__)


def _find_method_defining_class(cls: type[Any], method: "Callable[..., Any]") -> type[Any] | None:
    target = getattr(method, "__func__", method)
    method_name = getattr(target, "__name__", None)
    if isinstance(method_name, str):
        for base in cls.__mro__:
            raw_attr = base.__dict__.get(method_name)
            if raw_attr is None:
                continue
            attr_fn = getattr(raw_attr, "fn", raw_attr)
            attr_fn = getattr(attr_fn, "value", attr_fn)
            if attr_fn is target:
                return base
    qualname = getattr(target, "__qualname__", "")
    qual_owner = qualname.rsplit(".", 2)[-2] if "." in qualname else None
    if qual_owner is not None:
        for base in cls.__mro__:
            if base.__name__ == qual_owner:
                return base
    return None


def _has_leading_self_parameter(fn: "Callable[..., Any]") -> bool:
    try:
        params = list(inspect.signature(fn).parameters.values())
    except (TypeError, ValueError):
        return False
    return bool(
        params
        and params[0].name == "self"
        and params[0].kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    )


def claim_autowire_plugins(target: Any) -> "Iterator[tuple[Any, Callable[[Any], Any]]]":
    """Yield each unexecuted AutowirePlugin and its on_app_init hook after marking it executed."""
    raw_plugins = getattr(target, "plugins", None)
    plugins = getattr(raw_plugins, "plugins", raw_plugins) or ()
    for plugin in plugins:
        if type(plugin).__name__ != "AutowirePlugin" or getattr(plugin, "_autowire_executed", False):
            continue
        try:
            already_ran = plugin in _EXECUTED_AUTOWIRE_PLUGINS
        except TypeError:
            already_ran = False
        if already_ran:
            continue
        on_init = getattr(plugin, "on_app_init", None)
        if not callable(on_init):
            continue
        with contextlib.suppress(TypeError):
            _EXECUTED_AUTOWIRE_PLUGINS.add(plugin)
        with contextlib.suppress(AttributeError, TypeError):
            plugin._autowire_executed = True
        yield plugin, on_init


def unpack_route_handler_map_entry(entry: Any) -> tuple[Any, Any]:
    return entry if isinstance(entry, tuple) else (entry, None)


def _unwrap_litestar_async_callable(fn: Any) -> Any:
    if fn is None:
        return None
    fn_type = type(fn)
    if fn_type.__name__ == "AsyncCallable" and fn_type.__module__.startswith("litestar."):
        inner = getattr(fn, "func", None)
        if callable(inner):
            return inner
    return fn
