"""Configuration for VertebraPlugin integration in Starlette."""

from __future__ import annotations

from typing import Any

import msgspec

__all__ = ("VertebraConfig",)


class VertebraConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration controlling Starlette Rust accelerations, fastpath dispatch, and ecosystem bridges."""

    offload_compression: bool = True
    """Whether to extract ``GZipMiddleware`` for Rust compression offloading."""

    offload_cors: bool = True
    """Whether to extract ``CORSMiddleware`` for Rust CORS offloading."""

    offload_static_files: bool = True
    """Whether to extract mounted ``StaticFiles`` apps for Rust asset serving."""

    offload_openapi: bool = True
    """Whether to cache and serve the OpenAPI schema with ETag validation."""

    enable_fastpath_bypass: bool = True
    """Whether to attach the direct ASGI ``DirectRouteDispatcher``."""

    enable_direct_endpoint_fastpath: bool = True
    """Whether to pre-compile eligible routes for direct endpoint dispatch."""

    sync_to_thread: bool = False
    """Whether synchronous Starlette endpoints execute in an AnyIO worker thread on the fastpath."""

    enable_health_endpoint: bool = False
    """Whether to mount the built-in health probe route."""

    health_path: str = "/healthz"
    """URL path used when ``enable_health_endpoint`` is enabled."""

    openapi_config: Any | None = None
    """Optional ``OpenAPIConfig`` mounting interactive documentation routes."""

    vite_config: Any | None = None
    """Optional ``ViteConfig`` for frontend asset and HMR integration."""

    webmcp_config: Any | None = None
    """Optional ``WebMCPConfig`` mounting Model Context Protocol routes."""
