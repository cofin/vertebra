"""Configuration models for the Flask Vertebra extension."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import msgspec

if TYPE_CHECKING:
    from vertebra.extensions.flask.mcp import MCPConfig
    from vertebra.extensions.flask.openapi import OpenAPIConfig
    from vertebra.extensions.flask.vite import ViteConfig

__all__ = ("VertebraConfig",)


class VertebraConfig(msgspec.Struct, frozen=True, gc=False):
    """Configuration for the Vertebra Flask extension."""

    compile_routes: bool = True
    """Whether to compile ``app.url_map`` entries into a ``RouteCompiler``."""

    enable_fastpath: bool = True
    """Whether opt-in ``@vertebra_route`` views dispatch through ``DirectRouteDispatcher``."""

    offload_middlewares: bool = True
    """Whether to extract static mounts, compression, CORS, and OpenAPI offload specs."""

    use_msgspec_json: bool = True
    """Whether to install ``JSONProvider`` on Flask applications exposing ``app.json``."""

    session_store: Any | None = None
    """Optional ``SyncCacheStore`` or ``CacheBackend`` used to install ``CacheSessionInterface``."""

    static_url_path: str | None = None
    """Optional static URL prefix override passed to ``offload_middlewares``."""

    static_folder: str | None = None
    """Optional static directory override passed to ``offload_middlewares``."""

    openapi: OpenAPIConfig | None = None
    """Optional OpenAPI documentation portal configuration."""

    mcp: MCPConfig | None = None
    """Optional MCP server route configuration."""

    vite: ViteConfig | None = None
    """Optional Vite asset bridge configuration."""

    app_attribute: str = "vertebra"
    """Attribute name bound on the Flask app instance pointing to ``VertebraPlugin``."""
