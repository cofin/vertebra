"""FastAPI APIRoute extraction and typed path parameter conversion for Rust matchit 0.9."""

import re
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

import msgspec

from vertebra.extensions.web.offload import mount_has_wrapped_middleware, target_has_isolated_middleware
from vertebra.extensions.web.state import join_mount_path
from vertebra.server.routing.compiled import has_custom_exception_handlers
from vertebra.server.routing.paths import (
    RouterTable as CoreRouterTable,
)
from vertebra.server.routing.paths import (
    _compile_match_regex,
    convert_path_params,
    make_handler_id,
    normalize_path_for_matchit,
)
from vertebra.server.routing.paths import (
    _extract_param_types_from_path as _extract_core_param_types,
)

__all__ = (
    "ExtractedRoute",
    "RouteCompiler",
    "RouterTable",
    "convert_path_params",
    "extract_route_entries",
    "extract_routes",
    "normalize_path_for_matchit",
)

_ANNOTATION_TYPE_NAMES: dict[Any, str] = {
    int: "int",
    float: "float",
    UUID: "uuid",
    Decimal: "decimal",
    date: "date",
    datetime: "datetime",
    time: "time",
    timedelta: "timedelta",
}


class ExtractedRoute(msgspec.Struct, frozen=True, kw_only=True):
    """Pre-compiled FastAPI APIRoute descriptor indexed by stable uint64 handler_id."""

    handler_id: int
    """Stable uint64 handler identifier."""

    method: str
    """Uppercase HTTP method string."""

    path_template: str
    """Full route path template including any flattened mount prefix."""

    matchit_path: str
    """Normalized matchit 0.9 route pattern."""

    route: Any
    """Underlying FastAPI or Starlette route object."""

    endpoint: Any
    """Route endpoint callable."""

    dependant: Any
    """FastAPI ``Dependant`` tree or ``None``."""

    body_field: Any
    """Primary FastAPI body field descriptor or ``None``."""

    response_field: Any
    """FastAPI response model field descriptor or ``None``."""

    status_code: int
    """Default HTTP response status code."""

    name: str | None
    """Optional route name."""

    param_types: dict[str, str]
    """Mapping of path parameter names to normalized converter names."""

    regex_pattern: re.Pattern[str]
    """Fallback compiled regular expression for non-trie patterns."""

    has_custom_handler: bool = False
    """Whether the underlying ``APIRoute`` subclass overrides ``get_route_handler``."""


class RouterTable:
    """Lookup table mapping Rust handler_id and (method, path) to FastAPI ExtractedRoute via segment trie."""

    __slots__ = ("_core", "routes")

    def __init__(self, routes: dict[int, ExtractedRoute]) -> None:
        self.routes = dict(routes)
        self._core = CoreRouterTable(self.routes)

    def get_by_handler_id(self, handler_id: int) -> ExtractedRoute | None:
        """Look up an extracted route by its stable uint64 handler_id."""
        return self.routes.get(handler_id)

    def match(self, method: str, path: str) -> ExtractedRoute | None:
        """Match a request method and path to an ExtractedRoute."""
        matched = self.match_with_params(method, path)
        return None if matched is None else matched[0]

    def match_with_params(self, method: str, path: str) -> tuple[ExtractedRoute, dict[str, Any]] | None:
        """Match a request method and path, backtracking across typed parameter candidates."""
        try:
            matched = self._core.match_with_params(method, path)
        except (ValueError, TypeError):
            matched = None
        if matched is not None:
            return matched[0], matched[1]
        for entry in self._core._fallback_routes.get(method.upper(), ()):
            regex_match = entry.regex_pattern.match(path)
            if regex_match is None:
                continue
            raw_groups = regex_match.groupdict()
            try:
                params = convert_path_params(raw_groups, entry.param_types) if raw_groups else {}
            except (ValueError, TypeError):
                continue
            return entry, params
        return None

    def allowed_methods(self, path: str) -> list[str]:
        """Return a sorted list of HTTP methods matching path for 405 Allow generation."""
        allowed: set[str] = set()
        for method in self._core._by_method:
            if self.match(method, path) is not None:
                allowed.add(method)
        return sorted(allowed)

    def convert_params(
        self,
        route_entry: ExtractedRoute,
        raw_params: dict[str, str],
    ) -> dict[str, Any]:
        """Convert raw string path parameters using the route's pre-compiled converters."""
        return convert_path_params(raw_params, route_entry.param_types)


class RouteCompiler:
    """Compiler extracting FastAPI APIRoute and Mount trees into a RouterTable."""

    __slots__ = ()

    def compile(self, app: Any) -> RouterTable:
        """Compile all HTTP routes on the given FastAPI application into a RouterTable."""
        return extract_routes(app)

    def extract_entries(self, app: Any) -> list[ExtractedRoute]:
        """Return all extracted route descriptors as a list."""
        return extract_route_entries(app)


def extract_routes(app: Any) -> RouterTable:
    """Recursively extract all HTTP routes from a FastAPI application or APIRouter."""
    extracted: dict[int, ExtractedRoute] = {}
    raw_routes = getattr(app, "routes", None)
    if raw_routes is None and hasattr(app, "router"):
        raw_routes = getattr(app.router, "routes", ())
    _walk_fastapi_routes(raw_routes or (), prefix="", out=extracted)
    return RouterTable(extracted)


def extract_route_entries(app: Any) -> list[ExtractedRoute]:
    """Return a flat list of ExtractedRoute descriptors from a FastAPI app."""
    return list(extract_routes(app).routes.values())


def _mount_has_isolated_stack(route: Any) -> bool:
    """Return True when a ``Mount`` sub-app defines middleware, body limits, exception handlers, or overrides."""
    if mount_has_wrapped_middleware(route):
        return True
    mounted_app = getattr(route, "_base_app", getattr(route, "app", None))
    if mounted_app is None:
        return False
    if target_has_isolated_middleware(mounted_app):
        return True
    if getattr(mounted_app, "user_middleware", None):
        return True
    if getattr(mounted_app, "dependency_overrides", None):
        return True
    return has_custom_exception_handlers(
        getattr(mounted_app, "exception_handlers", None),
        ("starlette.", "fastapi."),
    )


def _route_has_middleware(route: Any, endpoint: Any) -> bool:
    """Return True when a non-mount route attaches middleware or wraps ``route.app``."""
    if getattr(route, "middleware", None):
        return True
    route_app = getattr(route, "app", None)
    if route_app is None or route_app is endpoint:
        return False
    return not (
        getattr(route_app, "__module__", "") in {"starlette.routing", "fastapi.routing"}
        and getattr(route_app, "__qualname__", "") == "request_response.<locals>.app"
    )


def _extract_param_types_from_path(path: str, dependant: Any = None) -> dict[str, str]:
    param_types = _extract_core_param_types(path)
    for field in getattr(dependant, "path_params", None) or ():
        name = getattr(field, "name", None)
        if not isinstance(name, str):
            continue
        if param_types.get(name, "str") != "str":
            continue
        ann = getattr(field, "type_", None) or getattr(getattr(field, "field_info", None), "annotation", None)
        type_name = _ANNOTATION_TYPE_NAMES.get(ann)
        if type_name is not None:
            param_types[name] = type_name
    return param_types


def _allocate_handler_id(
    out: dict[int, ExtractedRoute],
    method_upper: str,
    matchit_path: str,
    full_path: str,
    route_name: str | None,
) -> int:
    handler_id = make_handler_id(method_upper, matchit_path)
    if handler_id not in out:
        return handler_id
    typed_id = make_handler_id(method_upper, full_path)
    if typed_id not in out:
        return typed_id
    seq = 1
    while True:
        candidate = make_handler_id(method_upper, full_path, name=f"{route_name or 'route'}:{seq}")
        if candidate not in out:
            return candidate
        seq += 1


def _has_custom_route_handler(route: Any) -> bool:
    cls = type(route)
    get_handler = getattr(cls, "get_route_handler", None)
    if get_handler is None:
        return False
    for base in cls.__mro__:
        if base.__name__ == "APIRoute":
            base_get_handler = getattr(base, "get_route_handler", None)
            return base_get_handler is not None and get_handler is not base_get_handler
    return False


def _walk_fastapi_routes(routes: Any, *, prefix: str, out: dict[int, ExtractedRoute]) -> None:
    for route in routes:
        cls_name = type(route).__name__
        route_path = getattr(route, "path", None)
        sub_routes = getattr(route, "routes", None)
        if sub_routes is not None and isinstance(route_path, str):
            if _mount_has_isolated_stack(route):
                continue
            mounted_prefix = join_mount_path(prefix, route_path)
            _walk_fastapi_routes(sub_routes, prefix=mounted_prefix, out=out)
            continue

        if cls_name in {"WebSocketRoute", "APIWebSocketRoute"}:
            continue

        endpoint = getattr(route, "endpoint", None)
        methods = getattr(route, "methods", None)
        if not isinstance(route_path, str) or endpoint is None:
            continue
        if _route_has_middleware(route, endpoint):
            continue

        full_path = join_mount_path(prefix, route_path)
        matchit_path = normalize_path_for_matchit(full_path)
        dependant = getattr(route, "dependant", None)
        param_types = _extract_param_types_from_path(full_path, dependant=dependant)
        regex_pattern = _compile_match_regex(full_path)
        route_name = getattr(route, "name", None)
        body_field = getattr(route, "body_field", None)
        response_field = getattr(route, "secure_cloned_response_field", None) or getattr(route, "response_field", None)
        raw_status = getattr(route, "status_code", None)
        status_code = int(raw_status) if isinstance(raw_status, int) else 200
        has_custom_handler = _has_custom_route_handler(route)

        resolved_methods = tuple(str(m).upper() for m in methods) if methods else ("GET", "HEAD")
        for method_upper in resolved_methods:
            resolved_name = route_name if isinstance(route_name, str) else None
            handler_id = _allocate_handler_id(out, method_upper, matchit_path, full_path, resolved_name)
            out[handler_id] = ExtractedRoute(
                handler_id=handler_id,
                method=method_upper,
                path_template=full_path,
                matchit_path=matchit_path,
                route=route,
                endpoint=endpoint,
                dependant=dependant,
                body_field=body_field,
                response_field=response_field,
                status_code=status_code,
                name=resolved_name,
                param_types=param_types,
                regex_pattern=regex_pattern,
                has_custom_handler=has_custom_handler,
            )
