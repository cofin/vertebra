"""Shared WSGI CORS, OpenAPI, and static-mount offload helpers for Flask and Django."""

from pathlib import Path
from typing import TYPE_CHECKING, Any

from vertebra.extensions.web.offload import build_openapi_offload_spec
from vertebra.server.offload import (
    CompressionOffloadSpec,
    CorsOffloadSpec,
    OffloadPlan,
    OpenApiOffloadSpec,
    StaticMountOffloadSpec,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = (
    "DEFAULT_CORS_METHODS",
    "build_cors_offload_spec",
    "build_static_mount_spec",
    "build_wsgi_offload_plan",
    "normalize_static_prefix",
)

DEFAULT_CORS_METHODS: tuple[str, ...] = ("GET", "HEAD", "POST", "OPTIONS", "PUT", "PATCH", "DELETE")


def normalize_static_prefix(url_path: str) -> str:
    """Normalize a static mount URL path to start with ``/`` and omit trailing slashes."""
    stripped = url_path.rstrip("/")
    if not stripped:
        return "/"
    return stripped if stripped.startswith("/") else f"/{stripped}"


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
