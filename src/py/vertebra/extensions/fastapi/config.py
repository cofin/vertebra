"""Configuration for VertebraPlugin integration in FastAPI."""

from __future__ import annotations

from typing import Any

import msgspec

__all__ = ("VertebraConfig",)


class VertebraConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration controlling FastAPI Rust accelerations, dependency compilation, and docs portal."""

    offload_compression: bool = True
    """Whether to extract GZip compression middleware settings for Rust offload."""

    offload_cors: bool = True
    """Whether to extract CORS middleware settings for Rust or outer-middleware offload."""

    offload_static_files: bool = True
    """Whether to extract mounted ``StaticFiles`` directories for Rust offload."""

    offload_openapi: bool = True
    """Whether to cache and serve the OpenAPI schema with ETag support."""

    enable_fastpath_bypass: bool = True
    """Whether eligible routes execute through the compiled FastAPI fastpath."""

    enable_compiled_dependencies: bool = True
    """Whether to compile ``Depends()`` DAGs into flat topological plans."""

    sync_to_thread: bool = True
    """Whether synchronous ``def`` endpoints and dependencies run in a worker thread by default."""

    use_msgspec_json_response: bool = True
    """Whether to set ``app.router.default_response_class`` to ``MsgspecJSONResponse``."""

    enable_health_endpoint: bool = False
    """Whether to mount a built-in JSON health check endpoint."""

    health_path: str = "/healthz"
    """URL path used when ``enable_health_endpoint`` is enabled."""

    openapi_config: Any | None = None
    """Optional docs portal configuration passed to ``mount_docs_routes``."""

    vite_config: Any | None = None
    """Optional Vite configuration passed to ``ViteExtension``."""

    webmcp_config: Any | None = None
    """Optional browser WebMCP configuration passed to ``mount_mcp_routes``."""
