"""Middleware and static-route extraction from Flask applications into Rust specs."""

from datetime import timedelta
from pathlib import Path
from typing import Any

from vertebra.extensions.web.wsgi_offload import (
    DEFAULT_CORS_METHODS,
    build_cors_offload_spec,
    build_static_mount_spec,
    build_wsgi_offload_plan,
    normalize_static_prefix,
)
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
    is_rust_offload_active,
)

__all__ = (
    "CompressionOffloadSpec",
    "CorsOffloadSpec",
    "OffloadPlan",
    "OpenApiOffloadSpec",
    "StaticMountOffloadSpec",
    "is_rust_offload_active",
    "offload_middlewares",
)

_ALGORITHM_MAP: dict[str, str] = {
    "zstd": "zstd",
    "br": "brotli",
    "brotli": "brotli",
    "gzip": "gzip",
}


def offload_middlewares(
    app: Any,
    *,
    openapi_schema: dict[str, Any] | None = None,
    openapi_path: str = "/openapi.json",
    static_folder: str | None = None,
    static_url_path: str | None = None,
    strip_python_middleware: bool = True,
) -> OffloadPlan:
    """Extract Flask static folders, Blueprint static mounts, compression, CORS, and OpenAPI specs.

    Python ``Flask-Compress`` and ``Flask-CORS`` ``after_request`` hooks are disabled only when
    ``strip_python_middleware`` is True and ``is_rust_offload_active()`` is True so non-Rust
    executions preserve normal response headers and compression.
    """
    cors_spec: CorsOffloadSpec | None = None
    compression_spec: CompressionOffloadSpec | None = None
    static_mounts: list[StaticMountOffloadSpec] = []
    seen_mounts: set[tuple[str, tuple[str, ...]]] = set()

    resolved_folder = static_folder if static_folder is not None else getattr(app, "static_folder", None)
    raw_url_path = static_url_path if static_url_path is not None else getattr(app, "static_url_path", None)
    effective_url_path = "/static" if raw_url_path is None else str(raw_url_path)
    if resolved_folder:
        spec = build_static_mount_spec(effective_url_path, (resolved_folder,))
        seen_mounts.add((spec.path_prefix, spec.directories))
        static_mounts.append(spec)

    for bp_prefix, bp_dir in _extract_blueprint_static_mounts(app):
        spec = build_static_mount_spec(bp_prefix, (bp_dir,))
        mount_key = (spec.path_prefix, spec.directories)
        if mount_key not in seen_mounts:
            seen_mounts.add(mount_key)
            static_mounts.append(spec)

    config = getattr(app, "config", {}) or {}
    extensions = getattr(app, "extensions", {}) or {}
    if config.get("COMPRESS_REGISTER") or "compress" in extensions:
        compression_spec = CompressionOffloadSpec(
            backend=_resolve_compression_backend(config.get("COMPRESS_ALGORITHM")),
            minimum_size=int(config.get("COMPRESS_MIN_SIZE", 500)),
            gzip_compress_level=int(config.get("COMPRESS_LEVEL", 6)),
            brotli_quality=int(config.get("COMPRESS_BR_LEVEL", 4)),
            zstd_level=int(config.get("COMPRESS_ZSTD_LEVEL", 3)),
            exclude_patterns=(),
            exclude_opt_key=None,
            excluded_paths=(),
        )

    if "cors" in extensions or config.get("CORS_ORIGINS"):
        origins = _normalize_str_tuple(config.get("CORS_ORIGINS"), default=("*",))
        methods = tuple(
            m.upper() for m in _normalize_str_tuple(config.get("CORS_METHODS"), default=DEFAULT_CORS_METHODS)
        )
        cors_spec = build_cors_offload_spec(
            allow_origins=origins,
            allow_methods=methods,
            allow_headers=_normalize_str_tuple(config.get("CORS_ALLOW_HEADERS"), default=("*",)),
            allow_credentials=bool(config.get("CORS_SUPPORTS_CREDENTIALS", False)),
            expose_headers=_normalize_str_tuple(config.get("CORS_EXPOSE_HEADERS"), default=()),
            max_age=_resolve_max_age(config.get("CORS_MAX_AGE")),
        )

    if strip_python_middleware and is_rust_offload_active():
        _disable_python_extension_hooks(
            app,
            disable_compress=compression_spec is not None,
            disable_cors=cors_spec is not None,
        )

    return build_wsgi_offload_plan(
        cors=cors_spec,
        compression=compression_spec,
        static_mounts=static_mounts,
        openapi_schema=openapi_schema,
        openapi_path=openapi_path,
    )


def _resolve_compression_backend(raw_algorithm: Any) -> str:
    """Resolve a compression algorithm string or sequence to a canonical backend name."""
    if isinstance(raw_algorithm, str):
        candidates = [part.strip().lower() for part in raw_algorithm.split(",") if part.strip()]
    elif isinstance(raw_algorithm, (list, tuple, set)):
        candidates = [str(part).strip().lower() for part in raw_algorithm if str(part).strip()]
    else:
        return "gzip"
    for candidate in candidates:
        mapped = _ALGORITHM_MAP.get(candidate)
        if mapped is not None:
            return mapped
    return "gzip"


def _normalize_str_tuple(raw: Any, *, default: tuple[str, ...]) -> tuple[str, ...]:
    """Normalize a string, iterable, or ``None`` into a ``tuple[str, ...]``."""
    if raw is None:
        return default
    if isinstance(raw, str):
        return (raw,)
    return tuple(str(item) for item in raw)


def _resolve_max_age(raw: Any, *, default: int = 600) -> int:
    """Convert an integer, ``timedelta``, or ``None`` CORS max-age setting to whole seconds."""
    if raw is None:
        return default
    if isinstance(raw, timedelta):
        return int(raw.total_seconds())
    return int(raw)


def _extract_blueprint_static_mounts(app: Any) -> list[tuple[str, str]]:
    blueprints = getattr(app, "blueprints", None)
    if not isinstance(blueprints, dict) or not blueprints:
        return []
    rule_prefixes: dict[str, str] = {}
    url_map = getattr(app, "url_map", None)
    if url_map is not None and hasattr(url_map, "iter_rules"):
        for rule_obj in url_map.iter_rules():
            endpoint = str(getattr(rule_obj, "endpoint", ""))
            if not endpoint.endswith(".static"):
                continue
            rule_str = str(getattr(rule_obj, "rule", ""))
            rule_prefixes[endpoint] = normalize_static_prefix(rule_str.split("<", 1)[0])

    mounts: list[tuple[str, str]] = []
    for bp_name, bp in blueprints.items():
        bp_folder = getattr(bp, "static_folder", None)
        if not bp_folder:
            continue
        endpoint_key = f"{bp_name}.static"
        if endpoint_key in rule_prefixes:
            prefix = rule_prefixes[endpoint_key]
        else:
            bp_url_prefix = str(getattr(bp, "url_prefix", None) or "").rstrip("/")
            bp_static_url = getattr(bp, "static_url_path", None)
            if bp_static_url is None:
                bp_static_url = f"/{Path(bp_folder).name}"
            bp_static_str = str(bp_static_url)
            if bp_static_str and not bp_static_str.startswith("/"):
                bp_static_str = f"/{bp_static_str}"
            prefix = normalize_static_prefix(f"{bp_url_prefix}{bp_static_str}")
        mounts.append((prefix, str(Path(bp_folder).resolve())))
    return mounts


def _disable_python_extension_hooks(
    app: Any,
    *,
    disable_compress: bool,
    disable_cors: bool,
) -> None:
    after_request_funcs = getattr(app, "after_request_funcs", None)
    if not isinstance(after_request_funcs, dict):
        return
    extensions = getattr(app, "extensions", {}) or {}
    compress_ext = extensions.get("compress")
    cors_ext = extensions.get("cors")

    for scope_key, hooks in list(after_request_funcs.items()):
        if not isinstance(hooks, list):
            continue
        retained: list[Any] = []
        for fn in hooks:
            mod_name = str(getattr(fn, "__module__", "") or "")
            owner = getattr(fn, "__self__", None)
            if disable_compress and (
                mod_name.startswith("flask_compress") or (compress_ext is not None and owner is compress_ext)
            ):
                continue
            if disable_cors and (mod_name.startswith("flask_cors") or (cors_ext is not None and owner is cors_ext)):
                continue
            retained.append(fn)
        after_request_funcs[scope_key] = retained
