"""Route metadata collection for frontend codegen across HTTP and WebSocket routes."""

import fnmatch
import inspect
import re
import types
import typing
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

import msgspec

from vertebra._vertebra import Request
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import TypeNode, UnknownType
from vertebra.framework.app import State, Vertebra
from vertebra.framework.di import DIRegistry, inspect_callable_bindings
from vertebra.framework.exceptions import RouteNameCollisionError
from vertebra.framework.routing.router import Route, WebSocketRouteOptions, is_servable_websocket_handler
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.utils.text import slugify

__all__ = (
    "ChannelKeyAllocator",
    "RouteCollector",
    "RouteMetadata",
)

_FRAMEWORK_SEED_TYPES: tuple[type[Any], ...] = (
    Request,
    State,
    Vertebra,
    SecurityContext,
    Principal,
)

_INTERNAL_WS_HANDLER_NAMES: frozenset[str] = frozenset(
    {
        "_vite_hmr_ws",
        "_vite_ssr_ws",
        "_channels_ws_handler",
        "vite_hmr",
        "channels_ws",
    }
)


class ChannelKeyAllocator:
    """Allocate deterministic, collision-free AsyncAPI/WebSocket channel keys."""

    __slots__ = ("_used",)

    def __init__(self) -> None:
        self._used: set[str] = set()

    def allocate(self, path: str, preferred_name: str | None = None) -> str:
        """Allocate a unique channel key from a preferred name or route path."""
        base = preferred_name or self._slug_from_path(path)
        candidate = base
        suffix = 2
        while candidate in self._used:
            candidate = f"{base}_{suffix}"
            suffix += 1
        self._used.add(candidate)
        return candidate

    @staticmethod
    def _slug_from_path(path: str) -> str:
        segments: list[str] = []
        for raw in path.strip("/").split("/"):
            if not raw:
                continue
            if raw.startswith("{") and raw.endswith("}"):
                param_name = raw[1:-1].split(":", 1)[0].strip()
                segments.append(f"by_{param_name}")
            elif raw.startswith("<") and raw.endswith(">"):
                inner = raw[1:-1]
                param_name = inner.split(":", 1)[-1].strip()
                segments.append(f"by_{param_name}")
            else:
                slug_part = slugify(raw, separator="_")
                if slug_part:
                    segments.append(slug_part)
        return "_".join(segments) if segments else "root"


class RouteMetadata(msgspec.Struct, frozen=True):
    """Codegen metadata derived from a registered HTTP or WebSocket route."""

    operation_id: str
    """Unique operation identifier or explicit route name used in generated clients."""
    handler_fn: Any
    """Underlying Python callable handling the route."""
    source_file: Path
    """Filesystem path of the Python source file defining ``handler_fn``."""
    params: dict[str, TypeNode]
    """Extracted parameter IR types keyed by Python parameter name."""
    return_type: TypeNode
    """Extracted return value IR type."""
    path: str
    """URL path template registered for the route."""
    method: str
    """HTTP method or ``WEBSOCKET``."""
    handler_name: str
    """Function or method name of ``handler_fn``."""
    protocol: Literal["http", "websocket"] = "http"
    """Transport protocol associated with the route."""
    channel_key: str | None = None
    """Collision-free AsyncAPI or WebSocket channel key when ``protocol == 'websocket'``."""
    receive_schema: TypeNode | None = None
    """Optional inbound message IR type for WebSocket handlers."""
    send_schema: TypeNode | None = None
    """Optional outbound message IR type for WebSocket handlers."""
    include_in_schema: bool = True
    """Whether the route should be included in OpenAPI and AsyncAPI schema output."""
    explicit_name: bool = False
    """Whether ``operation_id`` came from an explicit route name or ``opt['vertebra_route']``."""
    component: str | None = None
    """Optional Inertia page component name declared via ``opt['component']`` or ``opt['page']``."""


class RouteCollector:
    """Collect HTTP and WebSocket route metadata across supported framework applications."""

    def __init__(self, extractor: TypeExtractor | None = None) -> None:
        self._extractor = extractor or TypeExtractor()

    def collect(
        self,
        app: Any,
        *,
        only_routes: Sequence[str] = (),
        exclude_routes: Sequence[str] = (),
    ) -> list[RouteMetadata]:
        """Discover all HTTP and WebSocket routes in the given application object."""
        allocator = ChannelKeyAllocator()
        if isinstance(app, Vertebra):
            collected = self._collect_vertebra(app, allocator)
        else:
            cls_name = type(app).__name__
            mod_name = type(app).__module__
            if cls_name == "Litestar" or mod_name.startswith("litestar"):
                collected = self._collect_litestar(app, allocator)
            elif cls_name in ("FastAPI", "Starlette") or mod_name.startswith(("fastapi", "starlette")):
                collected = self._collect_asgi_routes(app, allocator)
            elif cls_name == "Flask" or mod_name.startswith("flask"):
                collected = self._collect_flask(app, allocator)
            else:
                collected = []
        deduped = self._deduplicate_collected(collected)
        return _filter_routes(deduped, only_routes=only_routes, exclude_routes=exclude_routes)

    @staticmethod
    def _deduplicate_collected(routes: list[RouteMetadata]) -> list[RouteMetadata]:
        """Collapse trailing-slash duplicates, reject explicit name collisions, and ensure unique operation IDs."""
        deduped: list[RouteMetadata] = []
        index_by_route: dict[tuple[str, str, str], int] = {}
        for route in routes:
            key = (route.protocol, route.method.upper(), _normalize_route_path(route.path))
            existing_idx = index_by_route.get(key)
            if existing_idx is None:
                index_by_route[key] = len(deduped)
                deduped.append(route)
            elif _is_trailing_slash_path(deduped[existing_idx].path) and not _is_trailing_slash_path(route.path):
                deduped[existing_idx] = route

        explicit_routes: dict[str, RouteMetadata] = {}
        for route in deduped:
            if route.explicit_name:
                existing = explicit_routes.get(route.operation_id)
                if existing is not None:
                    msg = (
                        f"Duplicate explicit route name {route.operation_id!r} "
                        f"between {existing.method} {existing.path!r} and {route.method} {route.path!r}"
                    )
                    raise RouteNameCollisionError(msg)
                explicit_routes[route.operation_id] = route

        result: list[RouteMetadata] = []
        used_ids: set[str] = set(explicit_routes)
        for route in deduped:
            if route.explicit_name:
                result.append(route)
                continue
            candidate = route.operation_id
            resolved_route = route
            if candidate in used_ids:
                suffix = 2
                while f"{route.operation_id}_{suffix}" in used_ids:
                    suffix += 1
                candidate = f"{route.operation_id}_{suffix}"
                resolved_route = msgspec.structs.replace(route, operation_id=candidate)
            used_ids.add(candidate)
            result.append(resolved_route)
        return result

    def _collect_vertebra(self, app: Vertebra, allocator: ChannelKeyAllocator) -> list[RouteMetadata]:
        selected_routes: list[tuple[Route, bool, str | None]] = []
        seen_paths: dict[tuple[str, str], int] = {}
        for route in (*app.routes, *app.websocket_routes):
            if _is_type_gen_disabled(route.opt):
                continue
            is_schema_hidden = (not route.include_in_schema) or bool(route.opt.get("exclude_from_schema"))
            opt_name = _extract_opt_route_name(route.opt)
            if is_schema_hidden and not opt_name:
                continue
            key = (route.method.upper(), _normalize_route_path(route.path))
            existing_idx = seen_paths.get(key)
            if existing_idx is None:
                seen_paths[key] = len(selected_routes)
                selected_routes.append((route, not is_schema_hidden, opt_name))
            elif _is_trailing_slash_path(selected_routes[existing_idx][0].path) and not _is_trailing_slash_path(
                route.path
            ):
                selected_routes[existing_idx] = (route, not is_schema_hidden, opt_name)
        collected: list[RouteMetadata] = [
            self._from_route(
                route,
                di_registry=app.dependency_registry,
                di_plugins=app.plugins.di,
                allocator=allocator,
                include_in_schema=include_in_schema,
                opt_name=opt_name,
            )
            for route, include_in_schema, opt_name in selected_routes
        ]
        ws_routes = getattr(app, "ws_routes", None) or getattr(app, "_ws_routes", None) or ()
        for ws_route in ws_routes:
            opt = getattr(ws_route, "opt", None)
            if _is_type_gen_disabled(opt):
                continue
            ws_include = getattr(ws_route, "include_in_schema", True)
            is_schema_hidden = (not ws_include) or (isinstance(opt, dict) and bool(opt.get("exclude_from_schema")))
            opt_name = _extract_opt_route_name(opt)
            if is_schema_hidden and not opt_name:
                continue
            handler = getattr(ws_route, "handler", ws_route)
            handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "ws_handler"))
            if handler_name in _INTERNAL_WS_HANDLER_NAMES:
                continue
            path = getattr(ws_route, "path", "/ws")
            ws_name = getattr(ws_route, "name", None)
            preferred_name = opt_name if is_schema_hidden else (opt_name or ws_name)
            collected.append(
                self._from_websocket_handler(
                    path,
                    handler,
                    allocator=allocator,
                    preferred_name=preferred_name,
                    include_in_schema=not is_schema_hidden,
                    explicit_name=bool(preferred_name),
                )
            )
        return collected

    def _collect_litestar(self, app: Any, allocator: ChannelKeyAllocator) -> list[RouteMetadata]:
        collected: list[RouteMetadata] = []
        routes = getattr(app, "routes", ()) or ()
        for route in routes:
            route_path = getattr(route, "path", "/")
            r_cls_name = type(route).__name__
            if r_cls_name == "WebSocketRoute":
                handler_obj = getattr(route, "route_handler", None)
                fn = getattr(handler_obj, "fn", handler_obj)
                fn_name = getattr(fn, "__name__", getattr(handler_obj, "name", "ws_handler"))
                opt = getattr(handler_obj, "opt", {}) or {}
                if (
                    fn_name in _INTERNAL_WS_HANDLER_NAMES
                    or _is_type_gen_disabled(opt)
                    or opt.get("exclude_from_schema")
                    or opt.get("_internal_ws")
                ):
                    continue
                collected.append(
                    self._from_websocket_handler(
                        route_path,
                        fn,
                        allocator=allocator,
                        preferred_name=getattr(handler_obj, "name", None),
                    )
                )
                continue

            handler_map = getattr(route, "route_handler_map", None)
            if isinstance(handler_map, dict):
                for method_key, handler_obj in handler_map.items():
                    method_str = str(getattr(method_key, "value", method_key)).upper()
                    if method_str == "HEAD":
                        continue
                    handler_opt = getattr(handler_obj, "opt", None)
                    if _is_type_gen_disabled(handler_opt):
                        continue
                    fn = getattr(handler_obj, "fn", handler_obj)
                    if method_str == "WEBSOCKET":
                        fn_name = getattr(fn, "__name__", "ws_handler")
                        if fn_name in _INTERNAL_WS_HANDLER_NAMES:
                            continue
                        collected.append(self._from_websocket_handler(route_path, fn, allocator=allocator))
                    else:
                        collected.append(
                            self._from_generic_http_handler(
                                method_str,
                                route_path,
                                fn,
                                component=_extract_opt_component(handler_opt),
                            )
                        )
        return collected

    def _collect_asgi_routes(self, app: Any, allocator: ChannelKeyAllocator) -> list[RouteMetadata]:
        collected: list[RouteMetadata] = []
        routes = getattr(app, "routes", ()) or ()
        for route in routes:
            r_cls = type(route).__name__
            path = getattr(route, "path", "/")
            endpoint = getattr(route, "endpoint", None)
            if endpoint is None:
                continue
            fn_name = getattr(endpoint, "__name__", "")
            if r_cls in ("WebSocketRoute", "APIWebSocketRoute"):
                if fn_name in _INTERNAL_WS_HANDLER_NAMES:
                    continue
                collected.append(
                    self._from_websocket_handler(
                        path,
                        endpoint,
                        allocator=allocator,
                        preferred_name=getattr(route, "name", None),
                    )
                )
            elif r_cls in ("Route", "APIRoute"):
                methods = getattr(route, "methods", None) or ("GET",)
                for m in sorted(methods):
                    m_up = str(m).upper()
                    if m_up in ("HEAD", "OPTIONS"):
                        continue
                    collected.append(self._from_generic_http_handler(m_up, path, endpoint))
        return collected

    def _collect_flask(self, app: Any, allocator: ChannelKeyAllocator) -> list[RouteMetadata]:
        _ = allocator
        collected: list[RouteMetadata] = []
        url_map = getattr(app, "url_map", None)
        view_functions = getattr(app, "view_functions", {}) or {}
        if url_map is None:
            return collected
        for rule in url_map.iter_rules():
            if rule.endpoint == "static":
                continue
            view_fn = view_functions.get(rule.endpoint)
            if view_fn is None:
                continue
            methods = sorted(m for m in (rule.methods or ()) if m not in ("HEAD", "OPTIONS"))
            collected.extend(self._from_generic_http_handler(m, str(rule.rule), view_fn) for m in methods)
        return collected

    def _from_route(
        self,
        route: Route,
        *,
        di_registry: DIRegistry | None = None,
        di_plugins: Sequence[Any] = (),
        allocator: ChannelKeyAllocator | None = None,
        include_in_schema: bool | None = None,
        opt_name: str | None = None,
    ) -> RouteMetadata:
        resolved_opt_name = opt_name if opt_name is not None else _extract_opt_route_name(route.opt)
        is_schema_hidden = (
            (not route.include_in_schema) or bool(route.opt.get("exclude_from_schema"))
            if include_in_schema is None
            else not include_in_schema
        )
        if route.method.upper() in ("WS", "WEBSOCKET"):
            preferred_name = resolved_opt_name if is_schema_hidden else (resolved_opt_name or route.name)
            return self._from_websocket_handler(
                route.path,
                route.handler,
                allocator=allocator or ChannelKeyAllocator(),
                preferred_name=preferred_name,
                include_in_schema=not is_schema_hidden,
                explicit_name=bool(preferred_name),
                options=route.websocket,
                injected_names=self._injected_parameter_names(
                    route.handler,
                    di_registry=di_registry,
                    di_plugins=di_plugins,
                    extra_seed_types=(WebSocket, WebSocketConnectAuthorization),
                ),
            )
        handler = route.handler
        params, return_type = self._extractor.extract(handler)
        excluded_names: set[str] = {"request", "req", "_controller_self", "socket", "ws", "websocket"}
        excluded_names.update(self._injected_parameter_names(handler, di_registry=di_registry, di_plugins=di_plugins))

        filtered_params = {k: v for k, v in params.items() if k not in excluded_names}
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "handler"))
        source_file = self._safe_source_file(handler)

        explicit_id = resolved_opt_name if is_schema_hidden else (resolved_opt_name or route.name)
        operation_id = explicit_id or self._operation_id(route.method, route.path)

        return RouteMetadata(
            operation_id=operation_id,
            handler_fn=handler,
            source_file=source_file,
            params=filtered_params,
            return_type=return_type if not isinstance(return_type, UnknownType) else UnknownType(),
            path=route.path,
            method=route.method,
            handler_name=handler_name,
            protocol="http",
            include_in_schema=not is_schema_hidden,
            explicit_name=bool(explicit_id),
            component=_extract_opt_component(route.opt),
        )

    def _from_generic_http_handler(
        self,
        method: str,
        path: str,
        handler: Any,
        *,
        component: str | None = None,
    ) -> RouteMetadata:
        params, return_type = self._extractor.extract(handler)
        excluded_names = {"request", "req", "self", "cls", "_controller_self", "socket", "ws", "websocket"}
        filtered_params = {k: v for k, v in params.items() if k not in excluded_names}
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "handler"))
        return RouteMetadata(
            operation_id=self._operation_id(method, path),
            handler_fn=handler,
            source_file=self._safe_source_file(handler),
            params=filtered_params,
            return_type=return_type if not isinstance(return_type, UnknownType) else UnknownType(),
            path=path,
            method=method.upper(),
            handler_name=handler_name,
            protocol="http",
            component=component,
        )

    def _from_websocket_handler(
        self,
        path: str,
        handler: Any,
        *,
        allocator: ChannelKeyAllocator,
        preferred_name: str | None = None,
        include_in_schema: bool = True,
        explicit_name: bool = False,
        options: WebSocketRouteOptions | None = None,
        injected_names: frozenset[str] = frozenset(),
    ) -> RouteMetadata:
        params, return_type = self._extractor.extract(handler)
        excluded_names = {"request", "req", "self", "cls", "_controller_self", "socket", "ws", "websocket"}
        excluded_names.update(injected_names)
        receives = options.receives if options is not None else None
        sends = options.sends if options is not None else None
        receive_schema: TypeNode | None = None
        if receives is not None:
            receive_schema = self._extractor.from_hint(receives)
        else:
            for key in ("data", "payload", "message"):
                if key in params and key not in excluded_names and not isinstance(params[key], UnknownType):
                    receive_schema = params[key]
                    excluded_names.add(key)
                    break
        filtered_params = {k: v for k, v in params.items() if k not in excluded_names}
        send_schema: TypeNode | None
        if sends is not None:
            send_schema = self._extractor.from_hint(sends)
        elif isinstance(return_type, UnknownType) or is_servable_websocket_handler(handler):
            send_schema = None
        else:
            send_schema = return_type
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "ws_handler"))
        channel_key = allocator.allocate(path, preferred_name=preferred_name)
        operation_id = preferred_name if (explicit_name and preferred_name) else self._operation_id("ws", path)
        return RouteMetadata(
            operation_id=operation_id,
            handler_fn=handler,
            source_file=self._safe_source_file(handler),
            params=filtered_params,
            return_type=return_type,
            path=path,
            method="WEBSOCKET",
            handler_name=handler_name,
            protocol="websocket",
            channel_key=channel_key,
            receive_schema=receive_schema,
            send_schema=send_schema,
            include_in_schema=include_in_schema,
            explicit_name=explicit_name,
        )

    @staticmethod
    def _injected_parameter_names(
        handler: Any,
        *,
        di_registry: DIRegistry | None,
        di_plugins: Sequence[Any],
        extra_seed_types: tuple[type[Any], ...] = (),
    ) -> frozenset[str]:
        """Return names of handler parameters filled by seeds or dependency markers rather than the client."""
        seed_types: set[type[Any]] = {*_FRAMEWORK_SEED_TYPES, *extra_seed_types}
        if di_registry is not None:
            for key, provider in di_registry.providers.items():
                if provider.is_seed and isinstance(key, type):
                    seed_types.add(key)
        seed_type_tuple = tuple(seed_types)
        return frozenset(
            binding.name
            for binding in inspect_callable_bindings(handler, di_plugins=di_plugins)
            if binding.marker is not None or _is_seed_type(binding.annotation, seed_type_tuple)
        )

    @staticmethod
    def _safe_source_file(handler: Any) -> Path:
        try:
            src = inspect.getsourcefile(handler)
            return Path(src) if src else Path("<unknown>")
        except TypeError:
            return Path("<unknown>")

    @staticmethod
    def _operation_id(method: str, path: str) -> str:
        parts = [method.lower()]
        for segment in path.strip("/").split("/"):
            if not segment:
                continue
            if segment.startswith("{") and segment.endswith("}"):
                raw_name = segment[1:-1].split(":", 1)[0].strip()
                cleaned = _sanitize_param_name(raw_name)
                if cleaned:
                    parts.append(f"by_{cleaned}")
                continue
            if segment.startswith("<") and segment.endswith(">"):
                raw_name = segment[1:-1].split(":", 1)[-1].strip()
                cleaned = _sanitize_param_name(raw_name)
                if cleaned:
                    parts.append(f"by_{cleaned}")
                continue
            cleaned = _sanitize_identifier_segment(segment)
            if cleaned:
                parts.append(cleaned)
        if len(parts) == 1:
            parts.append("root")
        return ".".join(parts)


_NON_IDENT_RE = re.compile(r"[^A-Za-z0-9_]+")


def _extract_opt_route_name(opt: Any) -> str | None:
    """Return a non-blank explicit route name from ``opt['vertebra_route']``, or None."""
    if not isinstance(opt, dict):
        return None
    raw = opt.get("vertebra_route")
    if isinstance(raw, str) and raw.strip():
        return raw
    return None


def _extract_opt_component(opt: Any) -> str | None:
    """Return a non-blank Inertia component name from ``opt['component']`` or ``opt['page']``."""
    if not isinstance(opt, dict):
        return None
    raw = opt.get("component") or opt.get("page")
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _is_type_gen_disabled(opt: Any) -> bool:
    """Return True when route options explicitly set ``opt['type_gen'] = False``."""
    return isinstance(opt, dict) and opt.get("type_gen") is False


def _matches_pattern(candidate: str, pattern: str) -> bool:
    """Match ``candidate`` against ``pattern`` using globbing when wildcards exist, else substring matching."""
    if not pattern:
        return False
    if any(ch in pattern for ch in "*?["):
        return fnmatch.fnmatchcase(candidate, pattern)
    return pattern in candidate


def _matches_route_patterns(candidates: Sequence[str], patterns: Sequence[str]) -> bool:
    """Return True when any candidate string matches any pattern in ``patterns``."""
    return any(_matches_pattern(candidate, pattern) for pattern in patterns for candidate in candidates)


def _filter_routes(
    routes: Sequence[RouteMetadata],
    *,
    only_routes: Sequence[str] = (),
    exclude_routes: Sequence[str] = (),
) -> list[RouteMetadata]:
    """Filter collected routes by ``only_routes`` and ``exclude_routes`` against operation ID and path."""
    result = list(routes)
    if only_routes:
        result = [r for r in result if _matches_route_patterns((r.operation_id, r.path), only_routes)]
    if exclude_routes:
        result = [r for r in result if not _matches_route_patterns((r.operation_id, r.path), exclude_routes)]
    return result


def _normalize_route_path(path: str) -> str:
    """Strip trailing slashes from non-root route paths."""
    return path.rstrip("/") or "/"


def _is_trailing_slash_path(path: str) -> bool:
    """Return True when ``path`` is a non-root path ending with ``/``."""
    return len(path) > 1 and path.endswith("/")


def _sanitize_param_name(name: str) -> str:
    """Normalize a path parameter name into a dot-free identifier suffix."""
    stripped = name.strip(".")
    if not stripped:
        return ""
    cleaned = _NON_IDENT_RE.sub("_", stripped)
    return "" if cleaned.strip("_") == "" else cleaned


def _sanitize_identifier_segment(segment: str) -> str:
    """Normalize a URL path segment into a valid dot-free identifier part."""
    stripped = segment.strip(".")
    if not stripped:
        return ""
    cleaned = _NON_IDENT_RE.sub("_", stripped)
    if not cleaned or cleaned.strip("_") == "":
        return ""
    if cleaned[0].isdigit():
        return f"_{cleaned}"
    return cleaned


def _is_seed_type(annotation: Any, seed_types: tuple[type[Any], ...]) -> bool:
    """Return True when ``annotation`` matches one of ``seed_types`` or its Optional union."""
    candidate = annotation
    origin = typing.get_origin(candidate)
    if origin is typing.Union or origin is types.UnionType:
        non_none = [arg for arg in typing.get_args(candidate) if arg is not type(None)]
        if len(non_none) == 1:
            candidate = non_none[0]
    return inspect.isclass(candidate) and issubclass(candidate, seed_types)
