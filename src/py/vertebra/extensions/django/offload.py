"""Middleware and static-files extraction from Django settings into Rust OffloadPlan."""

from __future__ import annotations

import contextlib
import logging
import os
import re
from pathlib import Path
from typing import Any

from vertebra.extensions._web.asgi_starlette import build_openapi_offload_spec
from vertebra.server._offload import (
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
    "offload_middlewares",
)

logger = logging.getLogger(__name__)

_DEFAULT_CORS_METHODS: tuple[str, ...] = ("DELETE", "GET", "OPTIONS", "PATCH", "POST", "PUT")
_VALID_COMPRESSION_BACKENDS: dict[str, str] = {
    "zstd": "zstd",
    "br": "brotli",
    "brotli": "brotli",
    "gzip": "gzip",
}
_COMPRESSION_MIDDLEWARE_TAGS: tuple[str, ...] = (
    "GZipMiddleware",
    "BrotliMiddleware",
    "ZstdMiddleware",
    "CompressionMiddleware",
)


def _resolve_compression_backend(settings: Any, middlewares: tuple[str, ...]) -> str | None:
    """Resolve the Rust compression codec from explicit settings or installed Django middlewares."""
    explicit = getattr(settings, "VERTEBRA_COMPRESSION_BACKEND", None) or getattr(settings, "COMPRESSION_BACKEND", None)
    if explicit is not None:
        normalized = _VALID_COMPRESSION_BACKENDS.get(str(explicit).strip().lower())
        if normalized is not None:
            return normalized
    if any("ZstdMiddleware" in m or "CompressionMiddleware" in m for m in middlewares):
        return "zstd"
    if any("BrotliMiddleware" in m for m in middlewares):
        return "brotli"
    has_gzip = any("GZipMiddleware" in m for m in middlewares)
    has_whitenoise = any("WhiteNoiseMiddleware" in m for m in middlewares)
    if has_whitenoise and not has_gzip:
        return "brotli"
    if has_gzip:
        return "gzip"
    return None


def _combine_origin_regexes(raw_regexes: Any) -> str | None:
    """Combine Django ``CORS_ALLOWED_ORIGIN_REGEXES`` entries into one anchored regex string."""
    if not raw_regexes:
        return None
    patterns: list[str] = []
    for item in raw_regexes:
        pat = item.pattern if isinstance(item, re.Pattern) else str(item)
        if pat:
            patterns.append(pat)
    if not patterns:
        return None
    if len(patterns) == 1:
        return patterns[0]
    return "|".join(f"(?:{pat})" for pat in patterns)


def _is_external_url(url: str) -> bool:
    """Return True when ``url`` targets a full remote or protocol-relative CDN host."""
    lower = url.strip().lower()
    return lower.startswith(("http://", "https://", "//"))


def _build_static_mounts(settings: Any) -> list[StaticMountOffloadSpec]:
    """Extract local static file mounts from ``STATIC_ROOT``, ``STATICFILES_DIRS``, and WhiteNoise settings."""
    static_mounts: list[StaticMountOffloadSpec] = []
    headers: dict[str, str] = {}
    whitenoise_max_age = getattr(settings, "WHITENOISE_MAX_AGE", None)
    if whitenoise_max_age is not None:
        with contextlib.suppress(TypeError, ValueError):
            headers["cache-control"] = f"public, max-age={max(0, int(whitenoise_max_age))}"

    raw_static_url = str(getattr(settings, "STATIC_URL", "/static/") or "/static/").strip()
    if not _is_external_url(raw_static_url):
        static_url = raw_static_url.rstrip("/") or "/static"
        if not static_url.startswith("/"):
            static_url = "/" + static_url
        directories: list[str] = []
        prefixed_dirs: dict[str, list[str]] = {}
        static_root = getattr(settings, "STATIC_ROOT", None)
        if static_root:
            directories.append(str(Path(static_root).resolve()))
        for extra_dir in getattr(settings, "STATICFILES_DIRS", ()) or ():
            if isinstance(extra_dir, (tuple, list)) and len(extra_dir) == 2:
                prefix_raw, path_raw = extra_dir
                if not path_raw:
                    continue
                resolved = str(Path(path_raw).resolve())
                clean_prefix = str(prefix_raw).strip("/")
                if clean_prefix:
                    mount_prefix = f"{static_url}/{clean_prefix}"
                    bucket = prefixed_dirs.setdefault(mount_prefix, [])
                    if resolved not in bucket:
                        bucket.append(resolved)
                elif resolved not in directories:
                    directories.append(resolved)
            elif isinstance(extra_dir, (str, os.PathLike)):
                resolved = str(Path(extra_dir).resolve())
                if resolved not in directories:
                    directories.append(resolved)
        if directories:
            static_mounts.append(
                StaticMountOffloadSpec(
                    path_prefix=static_url,
                    directories=tuple(directories),
                    html_mode=False,
                    send_as_attachment=False,
                    headers=dict(headers),
                )
            )
        for mount_prefix, dirs in prefixed_dirs.items():
            static_mounts.append(
                StaticMountOffloadSpec(
                    path_prefix=mount_prefix,
                    directories=tuple(dirs),
                    html_mode=False,
                    send_as_attachment=False,
                    headers=dict(headers),
                )
            )

    whitenoise_root = getattr(settings, "WHITENOISE_ROOT", None)
    if whitenoise_root:
        index_file = getattr(settings, "WHITENOISE_INDEX_FILE", False)
        static_mounts.append(
            StaticMountOffloadSpec(
                path_prefix="/",
                directories=(str(Path(whitenoise_root).resolve()),),
                html_mode=bool(index_file),
                send_as_attachment=False,
                headers=dict(headers),
            )
        )
    return static_mounts


def offload_middlewares(
    settings: Any,
    *,
    openapi_schema: dict[str, Any] | None = None,
    openapi_path: str = "/openapi.json",
    rust_offload_active: bool | None = None,
) -> OffloadPlan:
    """Extract Django middlewares (compression, CORS, WhiteNoise) and static mounts into an ``OffloadPlan``.

    Existing entries in ``settings.MIDDLEWARE`` are removed only when Rust ingress offloading
    is active and the corresponding offload specification was actually exported.
    """
    middlewares = tuple(str(m) for m in (getattr(settings, "MIDDLEWARE", None) or ()))
    compression_spec: CompressionOffloadSpec | None = None
    cors_spec: CorsOffloadSpec | None = None
    openapi_spec: OpenApiOffloadSpec | None = None

    compression_backend = _resolve_compression_backend(settings, middlewares)
    if compression_backend is not None:
        raw_min_size = getattr(
            settings,
            "COMPRESSION_MINIMUM_SIZE",
            getattr(settings, "GZIP_MINIMUM_SIZE", 200),
        )
        compression_spec = CompressionOffloadSpec(
            backend=compression_backend,
            minimum_size=int(raw_min_size),
            gzip_compress_level=int(getattr(settings, "GZIP_COMPRESS_LEVEL", 6)),
            brotli_quality=int(getattr(settings, "BROTLI_QUALITY", 4)),
            zstd_level=int(getattr(settings, "ZSTD_LEVEL", 3)),
            exclude_patterns=(),
            exclude_opt_key=None,
            excluded_paths=(),
        )

    raw_origins = getattr(settings, "CORS_ALLOWED_ORIGINS", ()) or ()
    raw_regexes = getattr(settings, "CORS_ALLOWED_ORIGIN_REGEXES", ()) or ()
    allow_all = bool(
        getattr(settings, "CORS_ALLOW_ALL_ORIGINS", False) or getattr(settings, "CORS_ORIGIN_ALLOW_ALL", False)
    )
    has_cors_middleware = any("CorsMiddleware" in m for m in middlewares)
    if has_cors_middleware or raw_origins or raw_regexes or allow_all:
        allow_credentials = bool(getattr(settings, "CORS_ALLOW_CREDENTIALS", False))
        if allow_all and allow_credentials:
            logger.warning(
                "Skipping CORS ingress offload because CORS_ALLOW_ALL_ORIGINS and "
                "CORS_ALLOW_CREDENTIALS cannot both be enabled safely."
            )
        else:
            origins = ("*",) if allow_all else tuple(str(o) for o in raw_origins)
            raw_methods = getattr(settings, "CORS_ALLOW_METHODS", None)
            allow_methods = tuple(str(m).upper() for m in raw_methods) if raw_methods else _DEFAULT_CORS_METHODS
            raw_headers = getattr(settings, "CORS_ALLOW_HEADERS", None)
            allow_headers = tuple(str(h) for h in raw_headers) if raw_headers else ("*",)
            raw_expose = getattr(settings, "CORS_EXPOSE_HEADERS", None)
            expose_headers = tuple(str(h) for h in raw_expose) if raw_expose else ()
            cors_spec = CorsOffloadSpec(
                allow_origins=origins,
                allow_methods=allow_methods,
                allow_headers=allow_headers,
                allow_credentials=allow_credentials,
                expose_headers=expose_headers,
                max_age=int(getattr(settings, "CORS_PREFLIGHT_MAX_AGE", 86400)),
                allow_origin_regex=_combine_origin_regexes(raw_regexes),
            )

    static_mounts = _build_static_mounts(settings)

    if openapi_schema is not None:
        openapi_spec = build_openapi_offload_spec(openapi_path, openapi_schema)

    plan = OffloadPlan(
        compression=compression_spec,
        cors=cors_spec,
        static_mounts=tuple(static_mounts),
        openapi=openapi_spec,
    )

    if settings is not None and not isinstance(settings, dict):
        has_any_spec = any(
            (
                plan.compression is not None,
                plan.cors is not None,
                bool(plan.static_mounts),
                plan.openapi is not None,
            )
        )
        if has_any_spec:
            with contextlib.suppress(AttributeError, TypeError):
                settings._vertebra_offload_config_json = plan.to_server_config_json()

    offload_enabled = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    if offload_enabled and settings is not None and hasattr(settings, "MIDDLEWARE"):
        strip_tags: list[str] = []
        if compression_spec is not None:
            strip_tags.extend(_COMPRESSION_MIDDLEWARE_TAGS)
        if cors_spec is not None:
            strip_tags.append("CorsMiddleware")
        if static_mounts:
            strip_tags.append("WhiteNoiseMiddleware")
        if strip_tags:
            target: Any = settings
            target.MIDDLEWARE = [m for m in middlewares if not any(tag in m for tag in strip_tags)]

    return plan
