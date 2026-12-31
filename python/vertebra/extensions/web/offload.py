"""Shared ASGI middleware, static mount, and OpenAPI offload extraction helpers."""

import hashlib
import logging
from pathlib import Path
from typing import Any, Protocol

from vertebra.extensions.web.state import join_mount_path
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
    is_rust_offload_active,
)
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "FASTAPI_INTERNAL_MIDDLEWARE_NAMES",
    "STARLETTE_INTERNAL_MIDDLEWARE_NAMES",
    "OffloadToggles",
    "build_openapi_offload_spec",
    "extract_asgi_openapi_spec",
    "extract_asgi_static_mounts",
    "has_non_offloadable_asgi_middleware",
    "has_non_offloadable_fastapi_middleware",
    "has_non_offloadable_starlette_middleware",
    "mount_has_wrapped_middleware",
    "offload_asgi_middlewares",
    "offload_fastapi_middlewares",
    "offload_starlette_middlewares",
    "target_has_isolated_middleware",
)

_logger = logging.getLogger(__name__)
_GZIP_MIDDLEWARE_QUALNAMES: frozenset[str] = frozenset({"starlette.middleware.gzip.GZipMiddleware"})
_CORS_MIDDLEWARE_QUALNAMES: frozenset[str] = frozenset({"starlette.middleware.cors.CORSMiddleware"})
_STATIC_BLOCKING_MIDDLEWARE_QUALNAMES: frozenset[str] = frozenset(
    {
        "starlette.middleware.sessions.SessionMiddleware",
        "starlette.middleware.authentication.AuthenticationMiddleware",
        "starlette.middleware.trustedhost.TrustedHostMiddleware",
    }
)
_STARLETTE_MOUNT_QUALNAMES: frozenset[str] = frozenset({"starlette.routing.Mount"})
_STARLETTE_STATIC_FILES_QUALNAMES: frozenset[str] = frozenset({"starlette.staticfiles.StaticFiles"})
_INTERNAL_QUALNAME_MAP: dict[str, str] = {
    "StarletteOffloadMiddleware": "vertebra.extensions.web.asgi_plugin.StarletteOffloadMiddleware",
    "FastAPIOffloadMiddleware": "vertebra.extensions.fastapi.plugin.FastAPIOffloadMiddleware",
}
STARLETTE_INTERNAL_MIDDLEWARE_NAMES: frozenset[str] = frozenset({"StarletteOffloadMiddleware"})
FASTAPI_INTERNAL_MIDDLEWARE_NAMES: frozenset[str] = frozenset({"FastAPIOffloadMiddleware"})


def _class_qualname(cls: Any) -> str:
    if cls is None:
        return ""
    module = getattr(cls, "__module__", "") or ""
    qualname = getattr(cls, "__qualname__", getattr(cls, "__name__", "")) or ""
    return f"{module}.{qualname}" if module and qualname else qualname


def _resolve_internal_qualnames(internal_middleware_names: frozenset[str]) -> frozenset[str]:
    resolved: set[str] = set()
    for name in internal_middleware_names:
        resolved.add(_INTERNAL_QUALNAME_MAP.get(name, name))
    return frozenset(resolved)


class OffloadToggles(Protocol):
    """Structural config contract for ASGI middleware and route offload toggles."""

    @property
    def offload_compression(self) -> bool: ...

    @property
    def offload_cors(self) -> bool: ...

    @property
    def offload_static_files(self) -> bool: ...

    @property
    def offload_openapi(self) -> bool: ...


def mount_has_wrapped_middleware(route: Any) -> bool:
    """Return True when a Starlette or FastAPI ``Mount`` applies middleware around its sub-app."""
    if getattr(route, "middleware", None):
        return True
    if hasattr(route, "_base_app"):
        return getattr(route, "app", None) is not getattr(route, "_base_app", None)
    return False


def target_has_isolated_middleware(target: Any) -> bool:
    """Return True when an ASGI app or router sets ``max_body_size`` or wraps its router stack."""
    if target is None:
        return False
    if getattr(target, "max_body_size", None) is not None:
        return True
    stack = getattr(target, "middleware_stack", None)
    base_app = getattr(target, "app", None)
    if stack is not None and base_app is not None and stack != base_app:
        return True
    router = getattr(target, "router", None)
    if router is not None and router is not target:
        if getattr(router, "max_body_size", None) is not None:
            return True
        router_stack = getattr(router, "middleware_stack", None)
        router_app = getattr(router, "app", None)
        if router_stack is not None and router_app is not None and router_stack != router_app:
            return True
    return False


def build_openapi_offload_spec(schema_path: str, schema_dict: dict[str, Any]) -> OpenApiOffloadSpec:
    """Serialize an OpenAPI schema mapping into a hashed ``OpenApiOffloadSpec``."""
    body_bytes = bytes(encode_json_bytes(schema_dict))
    digest = hashlib.sha256(body_bytes).hexdigest()[:16]
    return OpenApiOffloadSpec(
        schema_path=schema_path,
        body=body_bytes,
        etag=f'"{digest}"',
        content_type="application/json",
    )


def extract_asgi_static_mounts(app: Any) -> tuple[StaticMountOffloadSpec, ...]:
    """Extract mounted ``StaticFiles`` apps from a Starlette/FastAPI route list."""
    if _has_static_blocking_middleware(getattr(app, "user_middleware", None)):
        return ()
    mounts: list[StaticMountOffloadSpec] = []
    _walk_asgi_static_mounts(getattr(app, "routes", None) or (), prefix="", out=mounts)
    return tuple(mounts)


def extract_asgi_openapi_spec(
    app: Any,
    *,
    config: Any = None,
    check_state: bool = True,
) -> OpenApiOffloadSpec | None:
    """Build an ``OpenApiOffloadSpec`` from app state or ``app.openapi()``."""
    if check_state:
        state = getattr(app, "state", None)
        if state is not None:
            direct_spec = getattr(state, "vertebra_openapi_spec", None)
            if isinstance(direct_spec, OpenApiOffloadSpec):
                return direct_spec
            raw_schema = getattr(state, "openapi_schema", None)
            if isinstance(raw_schema, dict):
                openapi_cfg = getattr(config, "openapi_config", None) if config is not None else None
                schema_path = str(getattr(openapi_cfg, "schema_path", "/openapi.json") or "/openapi.json")
                return build_openapi_offload_spec(schema_path, raw_schema)

    openapi_url = getattr(app, "openapi_url", None)
    openapi_fn = getattr(app, "openapi", None)
    if isinstance(openapi_url, str) and openapi_url and callable(openapi_fn):
        try:
            schema_dict = openapi_fn()
        except Exception:
            _logger.debug("ASGI app openapi() extraction failed; skipping OpenAPI offload", exc_info=True)
            return None
        if isinstance(schema_dict, dict):
            return build_openapi_offload_spec(openapi_url, schema_dict)
    return None


def offload_asgi_middlewares(
    app: Any,
    *,
    config: OffloadToggles | None = None,
    strip_python_middleware: bool = False,
    internal_middleware_names: frozenset[str] = frozenset(),
    check_state_openapi: bool = True,
) -> OffloadPlan:
    """Extract GZip, CORS, StaticFiles mounts, and OpenAPI schema from a Starlette/FastAPI app."""
    enable_compression = True if config is None else bool(config.offload_compression)
    enable_cors = True if config is None else bool(config.offload_cors)
    enable_static = True if config is None else bool(config.offload_static_files)
    enable_openapi = True if config is None else bool(config.offload_openapi)

    compression_spec: CompressionOffloadSpec | None = None
    cors_spec: CorsOffloadSpec | None = None
    retained_middleware: list[Any] = []
    removed_any = False
    rust_active = is_rust_offload_active()
    internal_qualnames = _resolve_internal_qualnames(internal_middleware_names)

    for mw in list(getattr(app, "user_middleware", None) or ()):
        cls_qualname = _class_qualname(getattr(mw, "cls", None))
        if cls_qualname in internal_qualnames:
            retained_middleware.append(mw)
            continue
        kwargs = dict(getattr(mw, "kwargs", None) or {})
        args = tuple(getattr(mw, "args", None) or ())

        if cls_qualname in _GZIP_MIDDLEWARE_QUALNAMES and enable_compression and compression_spec is None:
            min_size = int(kwargs.get("minimum_size", args[0] if args else 500))
            compresslevel = int(kwargs.get("compresslevel", args[1] if len(args) > 1 else 9))
            compression_spec = CompressionOffloadSpec(
                backend="gzip",
                minimum_size=min_size,
                gzip_compress_level=compresslevel,
                brotli_quality=4,
                zstd_level=3,
                exclude_patterns=(),
                exclude_opt_key=None,
                excluded_paths=(),
            )
            if strip_python_middleware and rust_active:
                removed_any = True
                continue
        elif cls_qualname in _CORS_MIDDLEWARE_QUALNAMES and enable_cors and cors_spec is None:
            allow_origins = tuple(str(o) for o in kwargs.get("allow_origins", ()))
            allow_credentials = bool(kwargs.get("allow_credentials", False))
            if not (allow_credentials and "*" in allow_origins):
                allow_origin_regex = kwargs.get("allow_origin_regex")
                cors_spec = CorsOffloadSpec(
                    allow_origins=allow_origins,
                    allow_methods=tuple(str(m).upper() for m in kwargs.get("allow_methods", ("GET",))),
                    allow_headers=tuple(str(h) for h in kwargs.get("allow_headers", ())),
                    allow_credentials=allow_credentials,
                    expose_headers=tuple(str(h) for h in kwargs.get("expose_headers", ())),
                    max_age=int(kwargs.get("max_age", 600)),
                    allow_origin_regex=str(allow_origin_regex) if allow_origin_regex is not None else None,
                )
                if strip_python_middleware and rust_active:
                    removed_any = True
                    continue

        retained_middleware.append(mw)

    if removed_any and hasattr(app, "user_middleware"):
        app.user_middleware = retained_middleware
        build_stack = getattr(app, "build_middleware_stack", None)
        if callable(build_stack):
            app.middleware_stack = build_stack()

    return OffloadPlan(
        compression=compression_spec,
        cors=cors_spec,
        static_mounts=extract_asgi_static_mounts(app) if enable_static else (),
        openapi=extract_asgi_openapi_spec(app, config=config, check_state=check_state_openapi)
        if enable_openapi
        else None,
    )


def has_non_offloadable_asgi_middleware(
    app: Any,
    *,
    internal_middleware_names: frozenset[str] = frozenset(),
    config: OffloadToggles | None = None,
    offload_compression: bool | None = None,
    offload_cors: bool | None = None,
) -> bool:
    """Return True if the app registers custom Python middleware beyond enabled offloaded GZip/CORS."""
    if target_has_isolated_middleware(app):
        return True
    rust_active = is_rust_offload_active()
    resolved_cfg: OffloadToggles | None = config
    if resolved_cfg is None:
        state = getattr(app, "state", None)
        if state is not None:
            resolved_cfg = (
                state.get("vertebra_config") if hasattr(state, "get") else getattr(state, "vertebra_config", None)
            )
    allow_gzip = (
        offload_compression
        if offload_compression is not None
        else (True if resolved_cfg is None else bool(resolved_cfg.offload_compression))
    )
    allow_cors = (
        offload_cors
        if offload_cors is not None
        else (True if resolved_cfg is None else bool(resolved_cfg.offload_cors))
    )
    offloadable: set[str] = set()
    if allow_gzip:
        offloadable.update(_GZIP_MIDDLEWARE_QUALNAMES)
    if allow_cors:
        offloadable.update(_CORS_MIDDLEWARE_QUALNAMES)
    internal_qualnames = _resolve_internal_qualnames(internal_middleware_names)

    for mw in getattr(app, "user_middleware", None) or ():
        cls_qualname = _class_qualname(getattr(mw, "cls", None))
        if cls_qualname in internal_qualnames:
            continue
        if not (rust_active and cls_qualname in offloadable):
            return True
    return False


def offload_starlette_middlewares(
    app: Any,
    *,
    config: OffloadToggles | None = None,
    strip_python_middleware: bool = False,
) -> OffloadPlan:
    """Extract GZip, CORS, StaticFiles mounts, and OpenAPI schema from a Starlette app."""
    return offload_asgi_middlewares(
        app,
        config=config,
        strip_python_middleware=strip_python_middleware,
        internal_middleware_names=STARLETTE_INTERNAL_MIDDLEWARE_NAMES,
        check_state_openapi=True,
    )


def has_non_offloadable_starlette_middleware(app: Any, *, config: OffloadToggles | None = None) -> bool:
    """Return True if a Starlette app registers custom Python middleware beyond offloaded GZip/CORS."""
    return has_non_offloadable_asgi_middleware(
        app,
        internal_middleware_names=STARLETTE_INTERNAL_MIDDLEWARE_NAMES,
        config=config,
    )


def offload_fastapi_middlewares(
    app: Any,
    *,
    config: OffloadToggles | None = None,
    strip_python_middleware: bool = False,
) -> OffloadPlan:
    """Extract GZip, CORS, StaticFiles mounts, and OpenAPI schema from a FastAPI app."""
    return offload_asgi_middlewares(
        app,
        config=config,
        strip_python_middleware=strip_python_middleware,
        internal_middleware_names=FASTAPI_INTERNAL_MIDDLEWARE_NAMES,
        check_state_openapi=False,
    )


def has_non_offloadable_fastapi_middleware(app: Any, *, config: OffloadToggles | None = None) -> bool:
    """Return True if a FastAPI app registers custom Python middleware beyond offloaded GZip/CORS."""
    return has_non_offloadable_asgi_middleware(
        app,
        internal_middleware_names=FASTAPI_INTERNAL_MIDDLEWARE_NAMES,
        config=config,
    )


def _has_static_blocking_middleware(middlewares: Any) -> bool:
    for mw in middlewares or ():
        if _class_qualname(getattr(mw, "cls", None)) in _STATIC_BLOCKING_MIDDLEWARE_QUALNAMES:
            return True
    return False


def _walk_asgi_static_mounts(routes: Any, *, prefix: str, out: list[StaticMountOffloadSpec]) -> None:
    for route in routes or ():
        if _class_qualname(type(route)) not in _STARLETTE_MOUNT_QUALNAMES:
            continue
        if mount_has_wrapped_middleware(route):
            continue
        route_path = str(getattr(route, "path", "") or "/")
        full_prefix = join_mount_path(prefix, route_path)
        mounted_app = getattr(route, "app", None)
        if mounted_app is not None and _class_qualname(type(mounted_app)) in _STARLETTE_STATIC_FILES_QUALNAMES:
            directories: list[str] = []
            raw_dir = getattr(mounted_app, "directory", None)
            if raw_dir is not None:
                directories.append(str(Path(raw_dir).resolve()))
            for extra_dir in getattr(mounted_app, "all_directories", ()) or ():
                dir_str = str(Path(extra_dir).resolve())
                if dir_str not in directories:
                    directories.append(dir_str)
            if directories:
                follow_symlinks = bool(
                    getattr(mounted_app, "follow_symlink", getattr(mounted_app, "follow_symlinks", False))
                )
                out.append(
                    StaticMountOffloadSpec(
                        path_prefix=full_prefix,
                        directories=tuple(directories),
                        html_mode=bool(getattr(mounted_app, "html", False)),
                        send_as_attachment=False,
                        headers={},
                        follow_symlinks=follow_symlinks,
                    )
                )
            continue
        if mounted_app is not None and (
            target_has_isolated_middleware(mounted_app)
            or _has_static_blocking_middleware(getattr(mounted_app, "user_middleware", None))
        ):
            continue
        child_routes = getattr(route, "routes", None)
        if child_routes is None and mounted_app is not None:
            child_routes = getattr(mounted_app, "routes", None)
        if child_routes:
            _walk_asgi_static_mounts(child_routes, prefix=full_prefix, out=out)
