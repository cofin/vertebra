"""Route metadata collection for frontend codegen across HTTP and WebSocket routes."""

import fnmatch
import hashlib
import inspect
import re
import types
import typing
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

import msgspec

from vertebra._vertebra import Request
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen._json_schema import ParameterResolution, resolve_parameter_node
from vertebra.di import DIRegistry
from vertebra.di.core import inspect_callable_bindings
from vertebra.framework.app import State, Vertebra
from vertebra.framework.exceptions import RouteNameCollisionError
from vertebra.framework.routing.router import Route, WebSocketRouteOptions, is_servable_websocket_handler
from vertebra.framework.routing.websocket import WebSocket
from vertebra.framework.security import Principal, SecurityContext
from vertebra.framework.security.websocket import WebSocketConnectAuthorization
from vertebra.utils.module_loader import import_optional
from vertebra.utils.text import slugify

__all__ = (
    "ANGLE_PARAM_RE",
    "BRACE_PARAM_RE",
    "COLON_PARAM_RE",
    "ChannelKeyAllocator",
    "RouteCollector",
    "RouteMetadata",
    "normalize_components",
    "visible_parameters",
)


class RouteConflictError(RouteNameCollisionError, ValueError):
    """Route name or path conflict error compatible with both RouteNameCollisionError and ValueError."""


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
    codegen_opt_in: bool = False
    """Whether route options explicitly opted into codegen via ``vertebra_route`` or ``type_gen=True``."""
    media_type: str | None = None
    """Optional response media type declared by the route or handler."""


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
            elif _is_django_url_source(app):
                collected = self._collect_django(app, allocator)
            else:
                collected = []
        deduped = self._deduplicate_collected(collected)
        filtered = filter_routes(deduped, only_routes=only_routes, exclude_routes=exclude_routes)
        return normalize_components(filtered)

    @staticmethod
    def _deduplicate_collected(routes: list[RouteMetadata]) -> list[RouteMetadata]:
        """Collapse identical trailing-slash duplicates, reject conflicting handlers or explicit names, and assign unique IDs."""
        deduped: list[RouteMetadata] = []
        index_by_route: dict[tuple[str, str, str], int] = {}
        for route in routes:
            key = (route.protocol, route.method.upper(), normalize_route_path(route.path))
            existing_idx = index_by_route.get(key)
            if existing_idx is None:
                index_by_route[key] = len(deduped)
                deduped.append(route)
            else:
                existing = deduped[existing_idx]
                if not same_handler(existing.handler_fn, route.handler_fn):
                    msg = (
                        f"Conflicting routes for {route.method.upper()} {key[2]!r} "
                        f"between handlers {existing.handler_name!r} ({existing.path!r}) "
                        f"and {route.handler_name!r} ({route.path!r})"
                    )
                    raise RouteConflictError(msg)
                if is_trailing_slash_path(existing.path) and not is_trailing_slash_path(route.path):
                    deduped[existing_idx] = route

        explicit_routes: dict[str, RouteMetadata] = {}
        for route in deduped:
            if route.explicit_name:
                existing_explicit = explicit_routes.get(route.operation_id)
                if existing_explicit is not None:
                    msg = (
                        f"Duplicate explicit route name {route.operation_id!r} "
                        f"between {existing_explicit.handler_name!r} ({existing_explicit.method} {existing_explicit.path!r}) "
                        f"and {route.handler_name!r} ({route.method} {route.path!r})"
                    )
                    raise RouteConflictError(msg)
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
        selected_routes: list[tuple[Route, bool, str | None, bool]] = []
        for route in (*app.routes, *app.websocket_routes):
            if is_type_gen_disabled(route.opt):
                continue
            is_schema_hidden = (not route.include_in_schema) or bool(route.opt.get("exclude_from_schema"))
            opt_name = extract_opt_route_name(route.opt)
            opted_in = is_type_gen_opted_in(route.opt)
            if is_schema_hidden and not opted_in:
                continue
            selected_routes.append((route, not is_schema_hidden, opt_name, opted_in))
        collected: list[RouteMetadata] = [
            self._from_route(
                route,
                di_registry=app.dependency_registry,
                di_plugins=app.plugins.di,
                allocator=allocator,
                include_in_schema=include_in_schema,
                opt_name=opt_name,
                codegen_opt_in=opted_in,
            )
            for route, include_in_schema, opt_name, opted_in in selected_routes
        ]
        ws_routes = getattr(app, "ws_routes", None) or getattr(app, "_ws_routes", None) or ()
        for ws_route in ws_routes:
            opt = getattr(ws_route, "opt", None)
            if is_type_gen_disabled(opt):
                continue
            ws_include = getattr(ws_route, "include_in_schema", True)
            is_schema_hidden = (not ws_include) or (isinstance(opt, Mapping) and bool(opt.get("exclude_from_schema")))
            opt_name = extract_opt_route_name(opt)
            opted_in = is_type_gen_opted_in(opt)
            if is_schema_hidden and not opted_in:
                continue
            handler = getattr(ws_route, "handler", ws_route)
            handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "ws_handler"))
            if handler_name in _INTERNAL_WS_HANDLER_NAMES:
                continue
            path = getattr(ws_route, "path", "/ws")
            ws_name = getattr(ws_route, "name", None)
            preferred_name = opt_name or ws_name
            collected.append(
                self._from_websocket_handler(
                    path,
                    handler,
                    allocator=allocator,
                    preferred_name=preferred_name,
                    include_in_schema=not is_schema_hidden,
                    explicit_name=bool(preferred_name),
                    codegen_opt_in=opted_in,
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
                opt = getattr(handler_obj, "opt", None)
                opt_map: Mapping[str, Any] = opt if isinstance(opt, Mapping) else {}
                include_in_schema = bool(getattr(handler_obj, "include_in_schema", True))
                is_schema_hidden = (not include_in_schema) or bool(opt_map.get("exclude_from_schema"))
                opted_in = is_type_gen_opted_in(opt_map)
                if (
                    fn_name in _INTERNAL_WS_HANDLER_NAMES
                    or is_type_gen_disabled(opt_map)
                    or opt_map.get("_internal_ws")
                    or (is_schema_hidden and not opted_in)
                ):
                    continue
                raw_name = getattr(handler_obj, "name", None)
                explicit_handler_name = raw_name if isinstance(raw_name, str) and raw_name.strip() else None
                opt_name = extract_opt_route_name(opt_map)
                preferred_name = opt_name or explicit_handler_name
                collected.append(
                    self._from_websocket_handler(
                        route_path,
                        fn,
                        allocator=allocator,
                        preferred_name=preferred_name,
                        include_in_schema=not is_schema_hidden,
                        explicit_name=bool(preferred_name),
                        codegen_opt_in=opted_in,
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
                    opt_map = handler_opt if isinstance(handler_opt, Mapping) else {}
                    include_in_schema = bool(getattr(handler_obj, "include_in_schema", True))
                    is_schema_hidden = (not include_in_schema) or bool(opt_map.get("exclude_from_schema"))
                    opted_in = is_type_gen_opted_in(opt_map)
                    if is_type_gen_disabled(opt_map) or (is_schema_hidden and not opted_in):
                        continue
                    raw_name = getattr(handler_obj, "name", None)
                    explicit_handler_name = raw_name if isinstance(raw_name, str) and raw_name.strip() else None
                    opt_name = extract_opt_route_name(opt_map)
                    explicit_id = opt_name or explicit_handler_name
                    fn = getattr(handler_obj, "fn", handler_obj)
                    if method_str == "WEBSOCKET":
                        fn_name = getattr(fn, "__name__", "ws_handler")
                        if fn_name in _INTERNAL_WS_HANDLER_NAMES or opt_map.get("_internal_ws"):
                            continue
                        collected.append(
                            self._from_websocket_handler(
                                route_path,
                                fn,
                                allocator=allocator,
                                preferred_name=explicit_id,
                                include_in_schema=not is_schema_hidden,
                                explicit_name=bool(explicit_id),
                                codegen_opt_in=opted_in,
                            )
                        )
                    else:
                        raw_media = getattr(handler_obj, "media_type", None)
                        media_val = getattr(raw_media, "value", raw_media) if raw_media is not None else None
                        media_type = str(media_val) if media_val is not None else None
                        collected.append(
                            self._from_generic_http_handler(
                                method_str,
                                route_path,
                                fn,
                                component=extract_opt_component(opt_map),
                                explicit_id=explicit_id,
                                include_in_schema=not is_schema_hidden,
                                codegen_opt_in=opted_in,
                                media_type=media_type,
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

    def _collect_django(self, app: Any, allocator: ChannelKeyAllocator) -> list[RouteMetadata]:
        _ = allocator
        collected: list[RouteMetadata] = []
        patterns = _resolve_django_patterns(app)

        def walk(items: Sequence[Any], prefix: str) -> None:
            for item in items:
                nested = getattr(item, "url_patterns", None)
                pattern_obj = getattr(item, "pattern", None)
                segment = _django_pattern_to_path_segment(pattern_obj)
                combined = _join_django_path(prefix, segment)
                if nested is not None:
                    walk(nested, combined)
                    continue
                callback = getattr(item, "callback", None)
                if callback is None:
                    continue
                methods = _django_callback_methods(callback)
                raw_name = getattr(item, "name", None)
                explicit_name = raw_name if isinstance(raw_name, str) and raw_name.strip() else None
                for method in methods:
                    route_name = explicit_name if (explicit_name and len(methods) == 1) else None
                    collected.append(
                        self._from_generic_http_handler(
                            method,
                            combined,
                            callback,
                            explicit_id=route_name,
                        )
                    )

        walk(patterns, "")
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
        codegen_opt_in: bool | None = None,
    ) -> RouteMetadata:
        resolved_opt_name = opt_name if opt_name is not None else extract_opt_route_name(route.opt)
        resolved_opt_in = is_type_gen_opted_in(route.opt) if codegen_opt_in is None else codegen_opt_in
        is_schema_hidden = (
            (not route.include_in_schema) or bool(route.opt.get("exclude_from_schema"))
            if include_in_schema is None
            else not include_in_schema
        )
        if route.method.upper() in ("WS", "WEBSOCKET"):
            preferred_name = (
                resolved_opt_name if (is_schema_hidden and not resolved_opt_in) else (resolved_opt_name or route.name)
            )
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
                codegen_opt_in=resolved_opt_in,
            )
        handler = route.handler
        params, return_type = self._extractor.extract(handler)
        excluded_names: set[str] = {"request", "req", "_controller_self", "socket", "ws", "websocket"}
        excluded_names.update(self._injected_parameter_names(handler, di_registry=di_registry, di_plugins=di_plugins))

        filtered_params = {k: v for k, v in params.items() if k not in excluded_names}
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "handler"))
        source_file = self._safe_source_file(handler)

        explicit_id = (
            resolved_opt_name if (is_schema_hidden and not resolved_opt_in) else (resolved_opt_name or route.name)
        )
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
            component=extract_opt_component(route.opt),
            codegen_opt_in=resolved_opt_in,
            media_type=route.media_type,
        )

    def _from_generic_http_handler(
        self,
        method: str,
        path: str,
        handler: Any,
        *,
        component: str | None = None,
        explicit_id: str | None = None,
        include_in_schema: bool = True,
        codegen_opt_in: bool = False,
        media_type: str | None = None,
    ) -> RouteMetadata:
        params, return_type = self._extractor.extract(handler)
        excluded_names: set[str] = {"request", "req", "self", "cls", "_controller_self", "socket", "ws", "websocket"}
        excluded_names.update(self._injected_parameter_names(handler, di_registry=None, di_plugins=()))
        filtered_params = {k: v for k, v in params.items() if k not in excluded_names}
        handler_name = getattr(handler, "__name__", getattr(handler, "__qualname__", "handler"))
        return RouteMetadata(
            operation_id=explicit_id or self._operation_id(method, path),
            handler_fn=handler,
            source_file=self._safe_source_file(handler),
            params=filtered_params,
            return_type=return_type if not isinstance(return_type, UnknownType) else UnknownType(),
            path=path,
            method=method.upper(),
            handler_name=handler_name,
            protocol="http",
            include_in_schema=include_in_schema,
            explicit_name=bool(explicit_id),
            component=component,
            codegen_opt_in=codegen_opt_in,
            media_type=media_type,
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
        codegen_opt_in: bool = False,
    ) -> RouteMetadata:
        params, return_type = self._extractor.extract(handler)
        excluded_names = {"request", "req", "self", "cls", "_controller_self", "socket", "ws", "websocket"}
        excluded_names.update(injected_names)
        excluded_names.update(
            self._injected_parameter_names(
                handler,
                di_registry=None,
                di_plugins=(),
                extra_seed_types=(WebSocket, WebSocketConnectAuthorization),
            )
        )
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
        elif (
            isinstance(return_type, UnknownType)
            or (isinstance(return_type, PrimitiveType) and return_type.kind == "null")
            or is_servable_websocket_handler(handler)
        ):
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
            codegen_opt_in=codegen_opt_in,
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
        injected: set[str] = set()
        for binding in inspect_callable_bindings(handler, di_plugins=di_plugins):
            if (
                binding.marker is not None
                or _is_seed_type(binding.annotation, seed_type_tuple)
                or _is_external_framework_seed(binding.annotation)
            ):
                injected.add(binding.name)
        try:
            signature = inspect.signature(handler)
        except (TypeError, ValueError):
            return frozenset(injected)
        for param_name, param in signature.parameters.items():
            if type(param.default).__name__ in {"Depends", "Dependency", "DependencyKwarg"}:
                injected.add(param_name)
        return frozenset(injected)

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
                raw_name = segment[1:-1].split(":", 1)[0].strip().lstrip("*")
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
BRACE_PARAM_RE = re.compile(r"\{(?:\*)?([^}:/]+)(?::[^}]+)?\}")
ANGLE_PARAM_RE = re.compile(r"<(?:[^:<>]+:)?([^<>]+)>")
COLON_PARAM_RE = re.compile(r"(^|/)(:)([A-Za-z_][A-Za-z0-9_]*)")
_DJANGO_REGEX_GROUP_RE = re.compile(r"\(\?P<([^>]+)>[^)]+\)")
_EXTERNAL_SEED_TYPE_NAMES: frozenset[str] = frozenset(
    {
        "Request",
        "WebSocket",
        "State",
        "Scope",
        "HttpRequest",
        "ASGIRequest",
        "WSGIRequest",
        "BackgroundTasks",
        "Response",
    }
)


def extract_path_param_names(path: str) -> set[str]:
    """Return path parameter names across brace, typed, star, angle, and colon syntaxes."""
    names: set[str] = set()
    for match in BRACE_PARAM_RE.finditer(path):
        name = match.group(1).strip()
        if name:
            names.add(name)
    for match in ANGLE_PARAM_RE.finditer(path):
        name = match.group(1).strip()
        if name:
            names.add(name)
    for match in COLON_PARAM_RE.finditer(path):
        name = match.group(3).strip()
        if name:
            names.add(name)
    return names


def visible_parameters(route: RouteMetadata) -> tuple[ParameterResolution, ...]:
    """Resolve visible public parameters for *route*, rejecting duplicate aliases per location."""
    path_param_names = extract_path_param_names(route.path)
    resolved: list[ParameterResolution] = []
    seen_aliases: dict[tuple[str, str], str] = {}
    for param_name, param_node in route.params.items():
        res = resolve_parameter_node(param_name, param_node, path_param_names=path_param_names)
        if not res.include_in_schema:
            continue
        alias_key = (res.location, res.external_name)
        existing_param = seen_aliases.get(alias_key)
        if existing_param is not None:
            msg = (
                f"Duplicate {res.location} parameter alias {res.external_name!r} "
                f"on route {route.operation_id!r} ({existing_param!r} and {param_name!r})"
            )
            raise ValueError(msg)
        seen_aliases[alias_key] = param_name
        resolved.append(res)
    return tuple(resolved)


def _collect_objects_by_name(route_list: Sequence[RouteMetadata]) -> dict[str, list[ObjectType]]:
    objects_by_name: dict[str, list[ObjectType]] = {}

    def collect(node: TypeNode) -> None:
        if isinstance(node, ObjectType) and node.name:
            objects_by_name.setdefault(node.name, []).append(node)
        for child in node.iter_children():
            collect(child)

    for route in route_list:
        for res in visible_parameters(route):
            collect(res.base_type)
        collect(route.return_type)
        if route.receive_schema is not None:
            collect(route.receive_schema)
        if route.send_schema is not None:
            collect(route.send_schema)
    return objects_by_name


def _build_component_rename_map(
    objects_by_name: Mapping[str, list[ObjectType]],
) -> tuple[dict[tuple[str, str], str], set[str]]:
    rename_map: dict[tuple[str, str], str] = {}
    ambiguous_names: set[str] = set()
    used_names: set[str] = set()

    for name in sorted(objects_by_name):
        by_origin: dict[str | None, list[ObjectType]] = {}
        for obj in objects_by_name[name]:
            by_origin.setdefault(obj.origin, []).append(obj)

        for origin, objs in by_origin.items():
            first = objs[0]
            for other in objs[1:]:
                if other != first:
                    msg = f"Conflicting definitions for component {name!r} without distinct origins (origin={origin!r})"
                    raise ValueError(msg)

        distinct_defs: list[tuple[str | None, ObjectType]] = [(origin, objs[0]) for origin, objs in by_origin.items()]
        if len(distinct_defs) == 1 or all(obj == distinct_defs[0][1] for _, obj in distinct_defs[1:]):
            used_names.add(name)
            continue

        if any(origin is None for origin, _ in distinct_defs):
            msg = f"Ambiguous component {name!r} has conflicting definitions without distinct origins"
            raise ValueError(msg)

        ambiguous_names.add(name)
        for origin, _ in distinct_defs:
            if origin is None:
                msg = f"Ambiguous component {name!r} is missing an origin"
                raise ValueError(msg)
            digest = hashlib.sha256(origin.encode("utf-8")).hexdigest()[:8]
            disambiguated = f"{name}_{digest}"
            if disambiguated in used_names or disambiguated in rename_map.values():
                msg = f"Disambiguated component name collision for {disambiguated!r} (origin={origin!r})"
                raise ValueError(msg)
            rename_map[(name, origin)] = disambiguated

    for disambiguated in rename_map.values():
        if disambiguated in objects_by_name and disambiguated not in ambiguous_names:
            msg = f"Disambiguated component name {disambiguated!r} collides with an existing component"
            raise ValueError(msg)
    return rename_map, ambiguous_names


def _rewrite_component_node(
    node: TypeNode,
    enclosing_origins: dict[str, str],
    rename_map: Mapping[tuple[str, str], str],
    ambiguous_names: set[str],
) -> TypeNode:
    if isinstance(node, ObjectType):
        next_enclosing = dict(enclosing_origins)
        new_name = node.name
        if node.name and node.origin is not None:
            next_enclosing[node.name] = node.origin
            if (node.name, node.origin) in rename_map:
                new_name = rename_map[(node.name, node.origin)]
        new_fields = {
            k: _rewrite_component_node(v, next_enclosing, rename_map, ambiguous_names) for k, v in node.fields.items()
        }
        return ObjectType(
            fields=new_fields,
            name=new_name,
            optional_fields=set(node.optional_fields),
            origin=node.origin,
            defaults=dict(node.defaults),
            closed=node.closed,
        )
    if isinstance(node, NamedTypeRef):
        if node.name in ambiguous_names:
            ref_origin = node.origin or enclosing_origins.get(node.name)
            if ref_origin is None or (node.name, ref_origin) not in rename_map:
                msg = f"Ambiguous NamedTypeRef {node.name!r} cannot be disambiguated without an origin"
                raise ValueError(msg)
            return NamedTypeRef(rename_map[(node.name, ref_origin)], origin=ref_origin)
        return node
    if isinstance(node, ArrayType):
        return ArrayType(_rewrite_component_node(node.item, enclosing_origins, rename_map, ambiguous_names))
    if isinstance(node, UnionType):
        return UnionType(
            tuple(_rewrite_component_node(v, enclosing_origins, rename_map, ambiguous_names) for v in node.variants)
        )
    if isinstance(node, GenericType):
        return GenericType(
            node.name,
            tuple(_rewrite_component_node(p, enclosing_origins, rename_map, ambiguous_names) for p in node.params),
        )
    if isinstance(node, TupleType):
        return TupleType(
            tuple(_rewrite_component_node(i, enclosing_origins, rename_map, ambiguous_names) for i in node.items)
        )
    if isinstance(node, AnnotatedType):
        return AnnotatedType(
            base=_rewrite_component_node(node.base, enclosing_origins, rename_map, ambiguous_names),
            metadata=node.metadata,
        )
    if isinstance(node, StreamType):
        return StreamType(_rewrite_component_node(node.item, enclosing_origins, rename_map, ambiguous_names))
    return node


def normalize_components(routes: Iterable[RouteMetadata]) -> list[RouteMetadata]:
    """Disambiguate conflicting named ObjectType origins on copied routes and nodes."""
    route_list = list(routes)
    objects_by_name = _collect_objects_by_name(route_list)
    rename_map, ambiguous_names = _build_component_rename_map(objects_by_name)
    if not rename_map:
        return route_list

    normalized: list[RouteMetadata] = []
    for route in route_list:
        new_params = {k: _rewrite_component_node(v, {}, rename_map, ambiguous_names) for k, v in route.params.items()}
        new_return = _rewrite_component_node(route.return_type, {}, rename_map, ambiguous_names)
        new_receive = (
            _rewrite_component_node(route.receive_schema, {}, rename_map, ambiguous_names)
            if route.receive_schema is not None
            else None
        )
        new_send = (
            _rewrite_component_node(route.send_schema, {}, rename_map, ambiguous_names)
            if route.send_schema is not None
            else None
        )
        normalized.append(
            msgspec.structs.replace(
                route,
                params=new_params,
                return_type=new_return,
                receive_schema=new_receive,
                send_schema=new_send,
            )
        )
    return normalized


def same_handler(first: Any, second: Any) -> bool:
    """Return True when two route handler callables refer to the same underlying function."""
    if first is second:
        return True
    first_unwrapped = inspect.unwrap(first) if callable(first) else first
    second_unwrapped = inspect.unwrap(second) if callable(second) else second
    return first_unwrapped is second_unwrapped or first_unwrapped == second_unwrapped


def _is_django_url_source(app: Any) -> bool:
    """Return True when *app* is a Django URLResolver, urlconf module, or Django ASGI/WSGI handler."""
    cls_name = type(app).__name__
    mod_name = type(app).__module__
    if cls_name == "URLResolver" or mod_name.startswith("django"):
        return True
    return hasattr(app, "url_patterns") or hasattr(app, "urlpatterns")


def _resolve_django_patterns(app: Any) -> Sequence[Any]:
    """Extract the top-level pattern sequence from a Django URLResolver, urlconf, or handler."""
    if hasattr(app, "url_patterns"):
        return tuple(app.url_patterns)
    if hasattr(app, "urlpatterns"):
        return tuple(app.urlpatterns)
    django_urls = import_optional("django.urls")
    if django_urls is None:
        return ()
    try:
        resolver = django_urls.get_resolver()
        return tuple(getattr(resolver, "url_patterns", ()))
    except (ImportError, AttributeError, RuntimeError):
        return ()


def _django_pattern_to_path_segment(pattern: Any) -> str:
    """Convert a Django RoutePattern or RegexPattern into a normalized path segment."""
    if pattern is None:
        return ""
    raw = getattr(pattern, "_route", None)
    if isinstance(raw, str):
        return raw
    regex = getattr(pattern, "regex", None)
    regex_str = getattr(regex, "pattern", None)
    if isinstance(regex_str, str):
        cleaned = regex_str.lstrip("^").rstrip("$")
        return _DJANGO_REGEX_GROUP_RE.sub(r"{\1}", cleaned)
    return str(pattern)


def _join_django_path(prefix: str, segment: str) -> str:
    """Join Django URL prefix and pattern segment into a leading-slash path."""
    parts = [p for p in (prefix.strip("/"), segment.strip("/")) if p]
    if not parts:
        return "/"
    trailing = "/" if segment.endswith("/") else ""
    return "/" + "/".join(parts) + trailing


def _django_callback_methods(callback: Any) -> list[str]:
    """Infer supported HTTP methods for a Django function-based or class-based view."""
    view_cls = getattr(callback, "view_class", None)
    if view_cls is not None:
        candidates = getattr(view_cls, "http_method_names", ("get", "post", "put", "patch", "delete"))
        methods = [
            str(name).upper()
            for name in candidates
            if str(name).lower() not in {"head", "options", "trace"} and hasattr(view_cls, str(name).lower())
        ]
        if methods:
            return sorted(methods)
    allowed = getattr(callback, "allowed_methods", None) or getattr(callback, "http_method_names", None)
    if isinstance(allowed, (list, tuple, set, frozenset)):
        methods = [str(m).upper() for m in allowed if str(m).upper() not in {"HEAD", "OPTIONS", "TRACE"}]
        if methods:
            return sorted(methods)
    return ["GET"]


def _is_external_framework_seed(annotation: Any) -> bool:
    """Return True when *annotation* names a framework-injected request/socket/task seed type."""
    candidate = annotation
    origin = typing.get_origin(candidate)
    if origin is typing.Union or origin is types.UnionType:
        non_none = [arg for arg in typing.get_args(candidate) if arg is not type(None)]
        if len(non_none) == 1:
            candidate = non_none[0]
    if inspect.isclass(candidate) and candidate.__name__ in _EXTERNAL_SEED_TYPE_NAMES:
        mod = candidate.__module__
        if mod.startswith(("starlette", "fastapi", "litestar", "django", "flask", "vertebra")):
            return True
    return False


def extract_opt_route_name(opt: Any) -> str | None:
    """Return a non-blank explicit route name from ``opt['vertebra_route']``, or None."""
    if not isinstance(opt, Mapping):
        return None
    raw = opt.get("vertebra_route")
    if isinstance(raw, str) and raw.strip():
        return raw
    return None


def extract_opt_component(opt: Any) -> str | None:
    """Return a non-blank Inertia component name from ``opt['component']`` or ``opt['page']``."""
    if not isinstance(opt, Mapping):
        return None
    raw = opt.get("component") or opt.get("page")
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def is_type_gen_disabled(opt: Any) -> bool:
    """Return True when route options explicitly set ``opt['type_gen'] = False``."""
    return isinstance(opt, Mapping) and opt.get("type_gen") is False


def is_type_gen_opted_in(opt: Any) -> bool:
    """Return True when route options explicitly opt into codegen via ``vertebra_route`` or ``type_gen=True``."""
    if not isinstance(opt, Mapping):
        return False
    return bool(extract_opt_route_name(opt)) or opt.get("type_gen") is True


def _matches_pattern(candidate: str, pattern: str) -> bool:
    """Match ``candidate`` against ``pattern`` using globbing when wildcards exist, else substring matching."""
    if not pattern:
        return False
    if any(ch in pattern for ch in "*?["):
        return fnmatch.fnmatchcase(candidate, pattern)
    return pattern in candidate


def matches_route_patterns(candidates: Sequence[str], patterns: Sequence[str]) -> bool:
    """Return True when any candidate string matches any pattern in ``patterns``."""
    return any(_matches_pattern(candidate, pattern) for pattern in patterns for candidate in candidates)


def filter_routes(
    routes: Sequence[RouteMetadata],
    *,
    only_routes: Sequence[str] = (),
    exclude_routes: Sequence[str] = (),
) -> list[RouteMetadata]:
    """Filter collected routes by ``only_routes`` and ``exclude_routes`` against operation ID and path."""
    result = list(routes)
    if only_routes:
        result = [r for r in result if matches_route_patterns((r.operation_id, r.path), only_routes)]
    if exclude_routes:
        result = [r for r in result if not matches_route_patterns((r.operation_id, r.path), exclude_routes)]
    return result


def normalize_route_path(path: str) -> str:
    """Strip trailing slashes from non-root route paths."""
    return path.rstrip("/") or "/"


def is_trailing_slash_path(path: str) -> bool:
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
