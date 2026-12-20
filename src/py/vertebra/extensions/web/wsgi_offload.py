"""Shared WSGI CORS, OpenAPI, compression, and static-mount offload helpers for Flask and Django."""

from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from vertebra.extensions.web.asgi_headers import append_missing_str_headers
from vertebra.extensions.web.offload import build_openapi_offload_spec
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
    evaluate_cors_preflight,
    evaluate_cors_response_headers,
    evaluate_openapi_cache_request,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = (
    "DEFAULT_CORS_METHODS",
    "build_compression_offload_spec",
    "build_cors_offload_spec",
    "build_static_mount_spec",
    "build_wsgi_offload_plan",
    "evaluate_wsgi_offload",
    "extract_wsgi_request_headers",
    "normalize_static_prefix",
    "normalize_str_tuple",
    "resolve_compression_backend",
    "resolve_max_age",
)

DEFAULT_CORS_METHODS: tuple[str, ...] = ("GET", "HEAD", "POST", "OPTIONS", "PUT", "PATCH", "DELETE")
_ALGORITHM_MAP: dict[str, str] = {
    "zstd": "zstd",
    "br": "brotli",
    "brotli": "brotli",
    "gzip": "gzip",
}


def normalize_static_prefix(url_path: str) -> str:
    """Normalize a static mount URL path to start with ``/`` and omit trailing slashes."""
    stripped = url_path.rstrip("/")
    if not stripped:
        return "/"
    return stripped if stripped.startswith("/") else f"/{stripped}"


def resolve_compression_backend(raw_algorithm: Any) -> str:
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


def normalize_str_tuple(raw: Any, *, default: tuple[str, ...]) -> tuple[str, ...]:
    """Normalize a string, iterable, or ``None`` into a ``tuple[str, ...]``."""
    if raw is None:
        return default
    if isinstance(raw, str):
        return (raw,)
    return tuple(str(item) for item in raw)


def resolve_max_age(raw: Any, *, default: int = 600) -> int:
    """Convert an integer, ``timedelta``, or ``None`` CORS max-age setting to whole seconds."""
    if raw is None:
        return default
    if isinstance(raw, timedelta):
        return int(raw.total_seconds())
    return int(raw)


def build_compression_offload_spec(
    *,
    backend: str = "gzip",
    minimum_size: int = 500,
    gzip_compress_level: int = 6,
    brotli_quality: int = 4,
    zstd_level: int = 3,
    exclude_patterns: tuple[str, ...] = (),
    exclude_opt_key: str | None = None,
    excluded_paths: tuple[str, ...] = (),
) -> CompressionOffloadSpec:
    """Construct a normalized ``CompressionOffloadSpec`` for WSGI extensions."""
    return CompressionOffloadSpec(
        backend=backend,
        minimum_size=minimum_size,
        gzip_compress_level=gzip_compress_level,
        brotli_quality=brotli_quality,
        zstd_level=zstd_level,
        exclude_patterns=exclude_patterns,
        exclude_opt_key=exclude_opt_key,
        excluded_paths=excluded_paths,
    )


def build_cors_offload_spec(
    *,
    allow_origins: tuple[str, ...],
    allow_methods: tuple[str, ...] = DEFAULT_CORS_METHODS,
    allow_headers: tuple[str, ...] = ("*",),
    allow_credentials: bool = False,
    expose_headers: tuple[str, ...] = (),
    max_age: int = 600,
    allow_origin_regex: str | None = None,
) -> CorsOffloadSpec | None:
    """Construct a ``CorsOffloadSpec``, returning ``None`` when wildcard origins combine with credentials."""
    if allow_credentials and "*" in allow_origins:
        return None
    return CorsOffloadSpec(
        allow_origins=allow_origins,
        allow_methods=allow_methods,
        allow_headers=allow_headers,
        allow_credentials=allow_credentials,
        expose_headers=expose_headers,
        max_age=max_age,
        allow_origin_regex=allow_origin_regex,
    )


def build_static_mount_spec(
    path_prefix: str,
    directories: "Sequence[str | Path]",
    *,
    html_mode: bool = False,
    send_as_attachment: bool = False,
    headers: dict[str, str] | None = None,
    follow_symlinks: bool = False,
) -> StaticMountOffloadSpec:
    """Construct a ``StaticMountOffloadSpec`` with normalized URL prefix and resolved paths."""
    resolved_dirs = tuple(str(Path(directory).resolve()) for directory in directories)
    return StaticMountOffloadSpec(
        path_prefix=normalize_static_prefix(path_prefix),
        directories=resolved_dirs,
        html_mode=html_mode,
        send_as_attachment=send_as_attachment,
        headers=headers if headers is not None else {},
        follow_symlinks=follow_symlinks,
    )


def build_wsgi_offload_plan(
    *,
    compression: CompressionOffloadSpec | None = None,
    cors: CorsOffloadSpec | None = None,
    static_mounts: "Sequence[StaticMountOffloadSpec]" = (),
    openapi_schema: dict[str, Any] | None = None,
    openapi_path: str = "/openapi.json",
    openapi: OpenApiOffloadSpec | None = None,
) -> OffloadPlan:
    """Assemble an ``OffloadPlan`` for a WSGI extension, serializing ``openapi_schema`` if supplied."""
    resolved_openapi = (
        openapi
        if openapi is not None
        else (build_openapi_offload_spec(openapi_path, openapi_schema) if openapi_schema is not None else None)
    )
    return OffloadPlan(
        cors=cors,
        compression=compression,
        static_mounts=tuple(static_mounts),
        openapi=resolved_openapi,
    )


def extract_wsgi_request_headers(environ: "Mapping[str, Any]") -> list[tuple[bytes, bytes]]:
    """Extract PEP 3333 WSGI request headers into lowercase latin-1 byte pairs."""
    headers: list[tuple[bytes, bytes]] = []
    for key, value in environ.items():
        if value is None:
            continue
        if key.startswith("HTTP_"):
            header_name = key[5:].replace("_", "-").lower().encode("latin-1")
            headers.append((header_name, str(value).encode("latin-1")))
        elif key == "CONTENT_TYPE" and value:
            headers.append((b"content-type", str(value).encode("latin-1")))
        elif key == "CONTENT_LENGTH" and value:
            headers.append((b"content-length", str(value).encode("latin-1")))
    return headers


def evaluate_wsgi_offload(
    plan: OffloadPlan,
    environ: "Mapping[str, Any]",
) -> tuple[int, list[tuple[str, str]], bytes] | None:
    """Evaluate CORS preflight and OpenAPI cache offload against a WSGI ``environ``."""
    method = str(environ.get("REQUEST_METHOD", "GET")).upper()
    raw_path = environ.get("PATH_INFO")
    path = str(raw_path) if raw_path else "/"
    raw_headers = extract_wsgi_request_headers(environ)

    if plan.cors is not None and method == "OPTIONS":
        preflight = evaluate_cors_preflight(plan.cors, raw_headers, method=method)
        if preflight is not None:
            status_code, str_headers = preflight
            out_headers = list(str_headers)
            out_headers.append(("Content-Length", "0"))
            return status_code, out_headers, b""

    if plan.openapi is not None and method in ("GET", "HEAD") and path == plan.openapi.schema_path:
        status_code, str_headers, body = evaluate_openapi_cache_request(plan.openapi, raw_headers)
        out_headers = list(str_headers)
        if plan.cors is not None:
            cors_headers = evaluate_cors_response_headers(plan.cors, raw_headers)
            if cors_headers:
                out_headers = append_missing_str_headers(out_headers, cors_headers)
        payload = b"" if method == "HEAD" or status_code == 304 else body
        if status_code != 304 and not any(k.lower() == "content-length" for k, _ in out_headers):
            out_headers.append(("Content-Length", str(len(plan.openapi.body))))
        return status_code, out_headers, payload

    return None
