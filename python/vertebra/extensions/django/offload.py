"""Middleware and static-files extraction from Django settings into Rust OffloadPlan."""

import contextlib
import logging
import os
import re
from pathlib import Path
from typing import Any

from vertebra.extensions.web.wsgi_offload import (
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
    "offload_middlewares",
)

logger = logging.getLogger(__name__)

_DEFAULT_CORS_METHODS: tuple[str, ...] = ("DELETE", "GET", "OPTIONS", "PATCH", "POST", "PUT")
_VALID_COMPRESSION_BACKENDS: dict[str, str] = {"zstd": "zstd", "br": "brotli", "brotli": "brotli", "gzip": "gzip"}
_GZIP_MIDDLEWARES: frozenset[str] = frozenset({"django.middleware.gzip.GZipMiddleware"})
_BROTLI_MIDDLEWARES: frozenset[str] = frozenset({"django_brotli.middleware.BrotliMiddleware"})
_ZSTD_MIDDLEWARES: frozenset[str] = frozenset(
    {
        "compression_middleware.middleware.CompressionMiddleware",
        "django_compression_middleware.middleware.CompressionMiddleware",
        "django_zstd.middleware.ZstdMiddleware",
    }
)
_COMPRESSION_MIDDLEWARE_QUALNAMES: frozenset[str] = _GZIP_MIDDLEWARES | _BROTLI_MIDDLEWARES | _ZSTD_MIDDLEWARES
_CORS_MIDDLEWARES: frozenset[str] = frozenset({"corsheaders.middleware.CorsMiddleware"})
_WHITENOISE_MIDDLEWARES: frozenset[str] = frozenset({"whitenoise.middleware.WhiteNoiseMiddleware"})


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

    compression_backend = _resolve_compression_backend(settings, middlewares)
    if compression_backend is not None:
        raw_min_size = getattr(settings, "COMPRESSION_MINIMUM_SIZE", getattr(settings, "GZIP_MINIMUM_SIZE", 200))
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
    if any(m in _CORS_MIDDLEWARES for m in middlewares) or raw_origins or raw_regexes or allow_all:
        allow_credentials = bool(getattr(settings, "CORS_ALLOW_CREDENTIALS", False))
        origins = ("*",) if allow_all else tuple(str(o) for o in raw_origins)
        raw_methods = getattr(settings, "CORS_ALLOW_METHODS", None)
        raw_headers = getattr(settings, "CORS_ALLOW_HEADERS", None)
        raw_expose = getattr(settings, "CORS_EXPOSE_HEADERS", None)
        cors_spec = build_cors_offload_spec(
            allow_origins=origins,
            allow_methods=tuple(str(m).upper() for m in raw_methods) if raw_methods else _DEFAULT_CORS_METHODS,
            allow_headers=tuple(str(h) for h in raw_headers) if raw_headers else ("*",),
            allow_credentials=allow_credentials,
            expose_headers=tuple(str(h) for h in raw_expose) if raw_expose else (),
            max_age=int(getattr(settings, "CORS_PREFLIGHT_MAX_AGE", 86400)),
            allow_origin_regex=_combine_origin_regexes(raw_regexes),
        )
        if cors_spec is None:
            logger.warning(
                "Skipping CORS ingress offload because CORS_ALLOW_ALL_ORIGINS and "
                "CORS_ALLOW_CREDENTIALS cannot both be enabled safely."
            )

    static_mounts = _build_static_mounts(settings)
    plan = build_wsgi_offload_plan(
        compression=compression_spec,
        cors=cors_spec,
        static_mounts=static_mounts,
        openapi_schema=openapi_schema,
        openapi_path=openapi_path,
    )

    if (
        settings is not None
        and not isinstance(settings, dict)
        and any(
            (plan.compression is not None, plan.cors is not None, bool(plan.static_mounts), plan.openapi is not None)
        )
    ):
        with contextlib.suppress(AttributeError, TypeError):
            settings._vertebra_offload_config_json = plan.to_server_config_json()

    offload_enabled = is_rust_offload_active() if rust_offload_active is None else rust_offload_active
    if offload_enabled and settings is not None and hasattr(settings, "MIDDLEWARE"):
        strip_names: set[str] = set()
        if compression_spec is not None:
            strip_names.update(_COMPRESSION_MIDDLEWARE_QUALNAMES)
        if cors_spec is not None:
            strip_names.update(_CORS_MIDDLEWARES)
        if static_mounts:
            strip_names.update(_WHITENOISE_MIDDLEWARES)
        if strip_names:
            target: Any = settings
            target.MIDDLEWARE = [m for m in middlewares if m not in strip_names]

    return plan


def _resolve_compression_backend(settings: Any, middlewares: tuple[str, ...]) -> str | None:
    """Resolve the Rust compression codec from explicit settings or installed Django middlewares."""
    explicit = getattr(settings, "VERTEBRA_COMPRESSION_BACKEND", None) or getattr(settings, "COMPRESSION_BACKEND", None)
    if explicit is not None:
        normalized = _VALID_COMPRESSION_BACKENDS.get(str(explicit).strip().lower())
        if normalized is not None:
            return normalized
    if any(m in _ZSTD_MIDDLEWARES for m in middlewares):
        return "zstd"
    if any(m in _BROTLI_MIDDLEWARES for m in middlewares):
        return "brotli"
    has_gzip = any(m in _GZIP_MIDDLEWARES for m in middlewares)
    if any(m in _WHITENOISE_MIDDLEWARES for m in middlewares) and not has_gzip:
        return "brotli"
    return "gzip" if has_gzip else None


def _combine_origin_regexes(raw_regexes: Any) -> str | None:
    """Combine Django ``CORS_ALLOWED_ORIGIN_REGEXES`` entries into one anchored regex string."""
    patterns = [
        pat for item in (raw_regexes or ()) if (pat := (item.pattern if isinstance(item, re.Pattern) else str(item)))
    ]
    if not patterns:
        return None
    return patterns[0] if len(patterns) == 1 else "|".join(f"(?:{pat})" for pat in patterns)


def _build_static_mounts(settings: Any) -> list[StaticMountOffloadSpec]:
    """Extract local static file mounts from ``STATIC_ROOT``, ``STATICFILES_DIRS``, and WhiteNoise settings."""
    static_mounts: list[StaticMountOffloadSpec] = []
    headers: dict[str, str] = {}
    whitenoise_max_age = getattr(settings, "WHITENOISE_MAX_AGE", None)
    if whitenoise_max_age is not None:
        with contextlib.suppress(TypeError, ValueError):
            headers["cache-control"] = f"public, max-age={max(0, int(whitenoise_max_age))}"

    raw_static_url = str(getattr(settings, "STATIC_URL", "/static/") or "/static/").strip()
    if not raw_static_url.lower().startswith(("http://", "https://", "//")):
        static_url = normalize_static_prefix(raw_static_url)
        if static_url == "/":
            static_url = "/static"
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
                bucket = prefixed_dirs.setdefault(f"{static_url}/{clean_prefix}", []) if clean_prefix else directories
                if resolved not in bucket:
                    bucket.append(resolved)
            elif isinstance(extra_dir, (str, os.PathLike)):
                resolved = str(Path(extra_dir).resolve())
                if resolved not in directories:
                    directories.append(resolved)
        if directories:
            static_mounts.append(build_static_mount_spec(static_url, directories, headers=dict(headers)))
        for mount_prefix, dirs in prefixed_dirs.items():
            static_mounts.append(build_static_mount_spec(mount_prefix, dirs, headers=dict(headers)))

    whitenoise_root = getattr(settings, "WHITENOISE_ROOT", None)
    if whitenoise_root:
        static_mounts.append(
            build_static_mount_spec(
                "/",
                (whitenoise_root,),
                html_mode=bool(getattr(settings, "WHITENOISE_INDEX_FILE", False)),
                headers=dict(headers),
            )
        )
    return static_mounts
