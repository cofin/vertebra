"""Litestar v2 and v3 startup introspection for Rust middleware and asset offloading."""

import hashlib
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from vertebra.extensions.litestar.router import _unpack_route_handler_map_entry
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
    is_rust_offload_active,
)
from vertebra.server.offload import (
    evaluate_cors_preflight as _server_evaluate_cors_preflight,
)
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import encode_json_bytes

if TYPE_CHECKING:
    from collections.abc import Iterable

    from vertebra.extensions.litestar.config import VertebraConfig

__all__ = (
    "CompressionOffloadSpec",
    "CorsOffloadSpec",
    "OffloadPlan",
    "OpenApiOffloadSpec",
    "StaticMountOffloadSpec",
    "evaluate_cors_preflight",
    "evaluate_cors_response_headers",
    "evaluate_openapi_cache_request",
    "is_rust_offload_active",
    "offload_middlewares",
)


def offload_middlewares(
    app: Any,
    *,
    config: "VertebraConfig | None" = None,
    strip_python_middleware: bool = True,
) -> OffloadPlan:
    """Extract CompressionConfig, CORSConfig, StaticFiles, and OpenAPI from a Litestar v2 or v3 app."""
    cfg = config
    if cfg is None:
        state = getattr(app, "state", None)
        if state is not None and hasattr(state, "get"):
            cfg = cast("VertebraConfig | None", state.get("vertebra_config", None))

    enable_compression = True if cfg is None else cfg.offload_compression
    enable_cors = True if cfg is None else cfg.offload_cors
    enable_static = True if cfg is None else cfg.offload_static_files
    enable_openapi = True if cfg is None else cfg.offload_openapi

    blocked_by_middleware = _has_app_blocking_middleware(app)
    compression_spec = _extract_compression_config(app) if enable_compression and not blocked_by_middleware else None
    should_rebuild = False
    if (
        strip_python_middleware
        and enable_compression
        and compression_spec is not None
        and not blocked_by_middleware
        and not getattr(app, "before_send", None)
        and getattr(app, "compression_config", None) is not None
    ):
        app.compression_config = None
        should_rebuild = True

    cors_spec = _extract_cors_config(app) if enable_cors and not blocked_by_middleware else None
    if (
        strip_python_middleware
        and enable_cors
        and cors_spec is not None
        and is_rust_offload_active()
        and not blocked_by_middleware
        and not getattr(app, "before_send", None)
        and getattr(app, "cors_config", None) is not None
    ):
        app.cors_config = None
        should_rebuild = True
    if should_rebuild:
        _rebuild_litestar_routing_trie(app)
    static_mounts = _extract_static_mounts(app) if enable_static and not blocked_by_middleware else ()
    openapi_spec = _extract_openapi_schema_payload(app) if enable_openapi else None
    return OffloadPlan(
        compression=compression_spec,
        cors=cors_spec,
        static_mounts=static_mounts,
        openapi=openapi_spec,
    )


def evaluate_cors_preflight(
    spec: CorsOffloadSpec,
    headers: Any = None,
    *,
    method: str = "OPTIONS",
    origin: str | None = None,
    access_control_request_method: str | None = None,
    access_control_request_headers: str | None = None,
) -> tuple[int, list[tuple[str, str]]]:
    """Evaluate an OPTIONS CORS preflight request against CorsOffloadSpec."""
    result = _server_evaluate_cors_preflight(
        spec,
        headers,
        method=method,
        origin=origin,
        access_control_request_method=access_control_request_method,
        access_control_request_headers=access_control_request_headers,
    )
    return (400, []) if result is None else result


def _supports_v2_layer_resolution(handler: Any) -> bool:
    return hasattr(handler, "ownership_layers")


def _is_empty_sentinel(value: Any) -> bool:
    if value is None:
        return True
    type_name = getattr(type(value), "__name__", "")
    val_name = getattr(value, "name", "")
    return type_name in ("EmptyType", "_EmptyEnum") or val_name == "EMPTY" or value.__class__.__name__ == "Empty"


def _resolve_handler_layer_seq(handler: Any, attr: str, resolve_attr: str) -> tuple[Any, ...]:
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, resolve_attr, None)
        if callable(resolve_fn):
            return tuple(cast("Iterable[Any]", resolve_fn()))
    raw = getattr(handler, attr, None)
    return () if raw is None or _is_empty_sentinel(raw) else tuple(raw)


def _get_handler_guards(handler: Any) -> tuple[Any, ...]:
    return _resolve_handler_layer_seq(handler, "guards", "resolve_guards")


def _get_handler_middleware(handler: Any) -> tuple[Any, ...]:
    return _resolve_handler_layer_seq(handler, "middleware", "resolve_middleware")


def _get_handler_opt(handler: Any) -> dict[str, Any]:
    if _supports_v2_layer_resolution(handler):
        resolve_fn = getattr(handler, "resolve_opts", None)
        if callable(resolve_fn):
            resolved = resolve_fn()
            if isinstance(resolved, dict):
                return dict(resolved)
    raw = getattr(handler, "opt", None)
    return {} if _is_empty_sentinel(raw) or not isinstance(raw, dict) else dict(raw)


def _get_app_or_state_config(app: Any, attr: str, state_key: str) -> Any:
    cfg = getattr(app, attr, None)
    if cfg is not None:
        return cfg
    state = getattr(app, "state", None)
    return state.get(state_key) if state is not None and hasattr(state, "get") else None


def _rebuild_litestar_routing_trie(app: Any) -> None:
    asgi_router = getattr(app, "asgi_router", None)
    if asgi_router is None:
        return
    for attr in ("_registered_routes", "_plain_routes", "_mount_routes"):
        collection = getattr(asgi_router, attr, None)
        if isinstance(collection, set | dict):
            collection.clear()
    trie_types = import_optional("litestar._asgi.routing_trie.types")
    if trie_types is not None and hasattr(trie_types, "create_node"):
        asgi_router.root_route_map_node = trie_types.create_node()
    if hasattr(asgi_router, "_trie_initialized"):
        asgi_router._trie_initialized = True
    construct_fn = getattr(asgi_router, "construct_routing_trie", None)
    if callable(construct_fn):
        construct_fn()
    create_handler = getattr(app, "_create_asgi_handler", None)
    if callable(create_handler):
        app.asgi_handler = create_handler()


def _extract_compression_config(app: Any) -> CompressionOffloadSpec | None:
    cfg = _get_app_or_state_config(app, "compression_config", "_vertebra_offloaded_compression_config")
    if cfg is None:
        return None

    backend = str(getattr(cfg, "backend", "gzip") or "gzip").strip().lower()
    if backend == "br":
        backend = "brotli"
    if backend not in {"gzip", "brotli", "zstd"}:
        return None
    minimum_size = int(getattr(cfg, "minimum_size", 500))
    gzip_level = int(getattr(cfg, "gzip_compress_level", 6))
    brotli_quality = int(getattr(cfg, "brotli_quality", 4))
    raw_zstd = getattr(cfg, "zstd_compress_level", None)
    zstd_level = int(getattr(cfg, "zstd_level", 3) if raw_zstd is None else raw_zstd)
    raw_exclude = getattr(cfg, "exclude", None)
    exclude_patterns: tuple[str, ...]
    if isinstance(raw_exclude, str):
        exclude_patterns = (raw_exclude,)
    elif isinstance(raw_exclude, list | tuple | set):
        exclude_patterns = tuple(str(x) for x in raw_exclude)
    else:
        exclude_patterns = ()
    exclude_opt_key = getattr(cfg, "exclude_opt_key", None)

    excluded_paths: list[str] = []
    if exclude_opt_key:
        for route in getattr(app, "routes", ()):
            route_path = getattr(route, "path", None)
            handler_map = getattr(route, "route_handler_map", None)
            if not isinstance(route_path, str) or not isinstance(handler_map, dict):
                continue
            for raw_entry in handler_map.values():
                handler, _ = _unpack_route_handler_map_entry(raw_entry)
                if _get_handler_opt(handler).get(exclude_opt_key):
                    excluded_paths.append(route_path)
                    break

    return CompressionOffloadSpec(
        backend=backend,
        minimum_size=minimum_size,
        gzip_compress_level=gzip_level,
        brotli_quality=brotli_quality,
        zstd_level=zstd_level,
        exclude_patterns=exclude_patterns,
        exclude_opt_key=exclude_opt_key,
        excluded_paths=tuple(sorted(set(excluded_paths))),
    )


def _extract_cors_config(app: Any) -> CorsOffloadSpec | None:
    cfg = _get_app_or_state_config(app, "cors_config", "_vertebra_offloaded_cors_config")
    if cfg is None:
        return None

    allow_origins = tuple(str(x) for x in getattr(cfg, "allow_origins", ()))
    allow_credentials = bool(getattr(cfg, "allow_credentials", False))
    if allow_credentials and "*" in allow_origins:
        return None

    return CorsOffloadSpec(
        allow_origins=allow_origins,
        allow_methods=tuple(str(x).upper() for x in getattr(cfg, "allow_methods", ())),
        allow_headers=tuple(str(x) for x in getattr(cfg, "allow_headers", ())),
        allow_credentials=allow_credentials,
        expose_headers=tuple(str(x) for x in getattr(cfg, "expose_headers", ())),
        max_age=int(getattr(cfg, "max_age", 600)),
        allow_origin_regex=getattr(cfg, "allow_origin_regex", None),
    )


def _is_default_local_filesystem(fs: Any) -> bool:
    """Return True only for Litestar's default local OS filesystem or an adapter wrapping one."""
    if fs is None:
        return True
    if isinstance(fs, str):
        return False
    seen: set[int] = set()
    current = fs
    while current is not None:
        if isinstance(current, str):
            return False
        obj_id = id(current)
        if obj_id in seen:
            return False
        seen.add(obj_id)
        cls = type(current)
        cls_name = cls.__name__
        cls_module = getattr(cls, "__module__", "") or ""
        if cls_name == "FileSystemAdapter" and cls_module.startswith("litestar."):
            inner = getattr(current, "file_system", None)
            if inner is None:
                return False
            current = inner
            continue
        if cls_name in {"FsspecAsyncWrapper", "FsspecSyncWrapper"} and cls_module.startswith("litestar."):
            inner = getattr(current, "wrapped_fs", None)
            if inner is None:
                return False
            current = inner
            continue
        if cls_name == "BaseLocalFileSystem" and cls_module.startswith("litestar."):
            return True
        return cls_name == "LocalFileSystem" and (
            cls_module == "litestar.file_system"
            or cls_module.startswith("litestar.file_system.")
            or cls_module == "fsspec.implementations.local"
        )
    return False


def _extract_closure_dict(fn: Any) -> dict[str, Any]:
    code = getattr(fn, "__code__", None)
    closure = getattr(fn, "__closure__", None)
    if code is None or closure is None:
        return {}
    freevars = getattr(code, "co_freevars", ())
    result: dict[str, Any] = {}
    for name, cell in zip(freevars, closure, strict=False):
        try:
            result[name] = cell.cell_contents
        except ValueError:
            continue
    return result


def _middleware_targets_http(middleware: Any) -> bool:
    """Return True unless a middleware explicitly restricts ``scopes`` to non-HTTP traffic."""
    target = getattr(middleware, "middleware", middleware)
    scopes = getattr(target, "scopes", None)
    if scopes is None:
        return True
    try:
        scope_items = tuple(scopes)
    except TypeError:
        return True
    if not scope_items:
        return False
    return any(str(getattr(scope, "value", scope)).strip().lower() == "http" for scope in scope_items)


def _has_app_blocking_middleware(app: Any) -> bool:
    """Return True when app-level HTTP middleware (including ``ASGIMiddleware``) could be bypassed by offload."""
    raw_middleware = getattr(app, "middleware", None)
    if _is_empty_sentinel(raw_middleware) or not raw_middleware:
        return False
    try:
        items = tuple(raw_middleware)
    except TypeError:
        return True
    return any(_middleware_targets_http(item) for item in items)


def _has_app_static_blocking_hooks(app: Any) -> bool:
    """Return True when app-level request, send hooks, or HTTP middleware must execute for static file requests."""
    if _has_app_blocking_middleware(app):
        return True
    for attr in ("before_request", "after_request", "before_send"):
        val = getattr(app, attr, None)
        if not _is_empty_sentinel(val) and bool(val):
            return True
    return False


def _extract_static_mounts(app: Any) -> tuple[StaticMountOffloadSpec, ...]:
    if _has_app_static_blocking_hooks(app):
        return ()

    mounts: list[StaticMountOffloadSpec] = []
    seen_prefixes: set[str] = set()

    static_cfg_attr = "_static_files_config" if hasattr(app, "_static_files_config") else "static_files_config"
    v2_configs = getattr(app, static_cfg_attr, None) or ()
    if not isinstance(v2_configs, list | tuple):
        v2_configs = (v2_configs,)
    for cfg in v2_configs:
        path_prefix = getattr(cfg, "path", None)
        directories = getattr(cfg, "directories", None)
        fs = getattr(cfg, "file_system", None)
        if not path_prefix or not directories or not _is_default_local_filesystem(fs):
            continue
        if (
            getattr(cfg, "guards", None)
            or any(_middleware_targets_http(mw) for mw in (getattr(cfg, "middleware", None) or ()))
            or getattr(cfg, "before_request", None)
            or getattr(cfg, "after_request", None)
        ):
            continue
        norm_prefix = "/" + str(path_prefix).strip("/")
        seen_prefixes.add(norm_prefix)
        mounts.append(
            StaticMountOffloadSpec(
                path_prefix=norm_prefix,
                directories=tuple(str(Path(d).resolve()) for d in directories),
                html_mode=bool(getattr(cfg, "html_mode", False)),
                send_as_attachment=bool(getattr(cfg, "send_as_attachment", False)),
                headers=dict(getattr(cfg, "headers", None) or {}),
                follow_symlinks=bool(getattr(cfg, "allow_symlinks_outside_directory", False)),
            )
        )

    for route in getattr(app, "routes", ()):
        handler_map = getattr(route, "route_handler_map", None)
        if not isinstance(handler_map, dict):
            continue
        for raw_entry in handler_map.values():
            handler, _ = _unpack_route_handler_map_entry(raw_entry)
            if (
                _get_handler_guards(handler)
                or any(_middleware_targets_http(mw) for mw in _get_handler_middleware(handler))
                or (not _is_empty_sentinel(getattr(handler, "before_request", None)) and bool(handler.before_request))
                or (not _is_empty_sentinel(getattr(handler, "after_request", None)) and bool(handler.after_request))
            ):
                continue
            raw_fn = getattr(handler, "fn", None)
            fn = getattr(raw_fn, "value", raw_fn)
            qualname = getattr(fn, "__qualname__", "")
            if "create_static_files_router" not in qualname and "_handle" not in qualname:
                continue
            freevars = _extract_closure_dict(fn)
            sf = freevars.get("static_files")
            if sf is not None:
                resolved_dirs = getattr(sf, "directories", None)
                html_mode = bool(getattr(sf, "is_html_mode", getattr(sf, "html_mode", False)))
                send_as_attachment = bool(getattr(sf, "send_as_attachment", False))
                headers = dict(getattr(sf, "headers", None) or {})
                fs = getattr(sf, "adapter", getattr(sf, "file_system", None))
                follow_symlinks = bool(getattr(sf, "allow_symlinks_outside_directory", False))
            else:
                resolved_dirs = freevars.get("resolved_directories") or freevars.get("directories")
                html_mode = bool(freevars.get("html_mode", False))
                send_as_attachment = bool(freevars.get("send_as_attachment", False))
                headers = dict(freevars.get("headers") or {})
                fs = freevars.get("file_system")
                follow_symlinks = bool(freevars.get("allow_symlinks_outside_directory", False))
            if not resolved_dirs or not _is_default_local_filesystem(fs):
                continue
            route_path = str(getattr(route, "path", ""))
            prefix = route_path.split("{", 1)[0].rstrip("/") or "/"
            if prefix in seen_prefixes:
                continue
            seen_prefixes.add(prefix)
            mounts.append(
                StaticMountOffloadSpec(
                    path_prefix=prefix,
                    directories=tuple(str(Path(d).resolve()) for d in resolved_dirs),
                    html_mode=html_mode,
                    send_as_attachment=send_as_attachment,
                    headers=headers,
                    follow_symlinks=follow_symlinks,
                )
            )

    return tuple(mounts)


def _extract_openapi_schema_payload(app: Any) -> OpenApiOffloadSpec | None:
    openapi_cfg = getattr(app, "openapi_config", None)
    if openapi_cfg is None:
        return None
    enabled_endpoints = getattr(openapi_cfg, "enabled_endpoints", None)
    if enabled_endpoints is not None and "openapi.json" not in enabled_endpoints:
        return None
    openapi_router = getattr(openapi_cfg, "openapi_router", None)
    if openapi_router is not None and (
        getattr(openapi_router, "guards", None) or getattr(openapi_router, "middleware", None)
    ):
        return None
    base_path = str(getattr(openapi_cfg, "path", None) or "/schema").rstrip("/")
    schema_path = f"{base_path}/openapi.json"
    for route in getattr(app, "routes", ()):
        if getattr(route, "path", None) != schema_path:
            continue
        handler_map = getattr(route, "route_handler_map", None)
        if isinstance(handler_map, dict):
            for raw_entry in handler_map.values():
                handler, _ = _unpack_route_handler_map_entry(raw_entry)
                if _get_handler_guards(handler) or _get_handler_middleware(handler):
                    return None
    try:
        schema_obj = getattr(app, "openapi_schema", None)
        if schema_obj is None:
            return None
        to_schema = getattr(schema_obj, "to_schema", None)
        raw_dict = to_schema() if callable(to_schema) else schema_obj
        body = encode_json_bytes(raw_dict)
    except (AttributeError, TypeError, ValueError):
        return None

    digest = hashlib.sha256(body).hexdigest()[:32]
    return OpenApiOffloadSpec(
        schema_path=schema_path,
        body=body,
        etag=f'"{digest}"',
    )
