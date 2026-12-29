"""Vertebra Starlette extension package."""

from typing import TYPE_CHECKING, Any

from vertebra.utils.module_loader import ensure_module, lazy_exports

if TYPE_CHECKING:
    from starlette.authentication import AuthenticationBackend as _AuthenticationBackend

    from vertebra.agent.mcp.controllers import (
        PromptController,
        SkillController,
        mcp_prompt,
        mcp_resource,
        mcp_tool,
    )
    from vertebra.agent.mcp.registry import ToolRegistry
    from vertebra.agent.mcp.webmcp import (
        WebMCPConfig,
        WebMCPManifest,
        WebMCPToolDescriptor,
        build_webmcp_manifest,
        render_webmcp_manifest_json,
    )
    from vertebra.cache import AsyncCacheStore, CacheStats, SyncCacheStore
    from vertebra.db.registry import provide_driver
    from vertebra.extensions.starlette.fastpath import (
        CompiledRoute,
        DirectRouteDispatcher,
        compile_fastpath_routes,
        dispatch_handler_direct,
        preseed_request_body,
    )
    from vertebra.extensions.starlette.responses import JSONResponse
    from vertebra.extensions.web.asgi_mcp import mount_asgi_mcp_routes as mount_mcp_routes
    from vertebra.extensions.web.asgi_plugin import (
        AsgiExtractedRoute as ExtractedRoute,
    )
    from vertebra.extensions.web.asgi_plugin import (
        AsgiRouteCompiler as RouteCompiler,
    )
    from vertebra.extensions.web.asgi_plugin import (
        AsgiRouterTable as RouterTable,
    )
    from vertebra.extensions.web.asgi_plugin import (
        StarletteOffloadMiddleware,
        VertebraPlugin,
        enter_starlette_server_lifespan,
        extract_route_entries,
    )
    from vertebra.extensions.web.asgi_plugin import (
        StarletteVertebraConfig as VertebraConfig,
    )
    from vertebra.extensions.web.asgi_plugin import (
        extract_starlette_routes as extract_routes,
    )
    from vertebra.extensions.web.cache_store import CacheStore, attach_cache_store
    from vertebra.extensions.web.docs import mount_starlette_docs_routes as mount_docs_routes
    from vertebra.extensions.web.offload import offload_starlette_middlewares as offload_middlewares
    from vertebra.extensions.web.state import attach_channels
    from vertebra.extensions.web.state import attach_state_storage as attach_storage
    from vertebra.extensions.web.vite import ViteExtension
    from vertebra.framework.frontend.inertia import InertiaConfig, InertiaHttpResponse
    from vertebra.framework.frontend.ssr import render_page_shell
    from vertebra.framework.frontend.vite import (
        AssetManifest,
        EarlyHintsSpec,
        ViteBridge,
        ViteConfig,
        get_vertebra_client_path,
        get_vertebra_client_vite_aliases,
        vite_asset,
        vite_hmr_client,
    )
    from vertebra.framework.openapi import (
        AsyncAPIDocsConfig,
        DocsBackendType,
        ElementsDocsConfig,
        OpenAPIConfig,
        RapiDocDocsConfig,
        RedocDocsConfig,
        ScalarDocsConfig,
        ScalarSpecSource,
        SwaggerDocsConfig,
    )
    from vertebra.framework.queues import (
        QueueBackendSettings,
        QueueConfig,
        QueueService,
        TaskDef,
        TaskEnvelope,
        attach_queue_service,
        get_queue_service,
        queue_lifespan,
        task,
    )
    from vertebra.framework.queues.backends.core import SharedQueueBackend
    from vertebra.framework.realtime.channels import ChannelsBackend
    from vertebra.framework.security import (
        AuthenticatedPrincipal,
        CsrfConfig,
        CsrfMiddleware,
        Guard,
        JWKSConfig,
        JWKSVerifier,
        JWTAuthGuard,
        PermissionDeniedError,
        Principal,
        RateLimitConfig,
        RateLimitGuard,
        SecurityConfig,
        SecurityContext,
        requires_capability,
        requires_role,
        requires_scope,
        requires_tenant,
    )
    from vertebra.framework.storage import (
        AsyncObjectStore,
        AsyncStorageRegistry,
        GCSConfig,
        LocalConfig,
        MemoryConfig,
        S3Config,
        SyncObjectStore,
        SyncStorageRegistry,
    )
    from vertebra.server.offload import (
        CompressionOffloadSpec,
        CorsOffloadSpec,
        OffloadPlan,
        OpenApiOffloadSpec,
        StaticMountOffloadSpec,
        evaluate_cors_preflight,
        evaluate_cors_response_headers,
        evaluate_openapi_cache_request,
        is_rust_offload_active,
    )
    from vertebra.server.routing.paths import convert_path_params, normalize_path_for_matchit

    class JWTAuthBackend(_AuthenticationBackend):
        """Starlette authentication backend delegating to neutral JWTAuthGuard or JWKSVerifier."""

        def __init__(
            self,
            secret: str | bytes = b"",
            *,
            header_name: str = "authorization",
            scheme: str = "Bearer",
            leeway_secs: int = 60,
            jwks_verifier: JWKSVerifier | None = None,
            issuer: str | None = None,
            audience: str | tuple[str, ...] | None = None,
        ) -> None: ...

        async def authenticate(self, conn: Any) -> tuple[Any, Any] | None: ...


__all__ = (
    "AssetManifest",
    "AsyncAPIDocsConfig",
    "AsyncCacheStore",
    "AsyncObjectStore",
    "AsyncStorageRegistry",
    "AuthenticatedPrincipal",
    "CacheStats",
    "CacheStore",
    "ChannelsBackend",
    "CompiledRoute",
    "CompressionOffloadSpec",
    "CorsOffloadSpec",
    "CsrfConfig",
    "CsrfMiddleware",
    "DirectRouteDispatcher",
    "DocsBackendType",
    "EarlyHintsSpec",
    "ElementsDocsConfig",
    "ExtractedRoute",
    "GCSConfig",
    "Guard",
    "InertiaConfig",
    "InertiaHttpResponse",
    "JSONResponse",
    "JWKSConfig",
    "JWKSVerifier",
    "JWTAuthBackend",
    "JWTAuthGuard",
    "LocalConfig",
    "MemoryConfig",
    "OffloadPlan",
    "OpenAPIConfig",
    "OpenApiOffloadSpec",
    "PermissionDeniedError",
    "Principal",
    "PromptController",
    "QueueBackendSettings",
    "QueueConfig",
    "QueueService",
    "RapiDocDocsConfig",
    "RateLimitConfig",
    "RateLimitGuard",
    "RedocDocsConfig",
    "RouteCompiler",
    "RouterTable",
    "S3Config",
    "ScalarDocsConfig",
    "ScalarSpecSource",
    "SecurityConfig",
    "SecurityContext",
    "SharedQueueBackend",
    "SkillController",
    "StarletteOffloadMiddleware",
    "StaticMountOffloadSpec",
    "SwaggerDocsConfig",
    "SyncCacheStore",
    "SyncObjectStore",
    "SyncStorageRegistry",
    "TaskDef",
    "TaskEnvelope",
    "ToolRegistry",
    "VertebraConfig",
    "VertebraPlugin",
    "ViteBridge",
    "ViteConfig",
    "ViteExtension",
    "WebMCPConfig",
    "WebMCPManifest",
    "WebMCPToolDescriptor",
    "attach_cache_store",
    "attach_channels",
    "attach_queue_service",
    "attach_storage",
    "build_webmcp_manifest",
    "compile_fastpath_routes",
    "convert_path_params",
    "dispatch_handler_direct",
    "enter_starlette_server_lifespan",
    "evaluate_cors_preflight",
    "evaluate_cors_response_headers",
    "evaluate_openapi_cache_request",
    "extract_route_entries",
    "extract_routes",
    "get_queue_service",
    "get_vertebra_client_path",
    "get_vertebra_client_vite_aliases",
    "is_rust_offload_active",
    "mcp_prompt",
    "mcp_resource",
    "mcp_tool",
    "mount_docs_routes",
    "mount_mcp_routes",
    "normalize_path_for_matchit",
    "offload_middlewares",
    "preseed_request_body",
    "provide_driver",
    "queue_lifespan",
    "render_page_shell",
    "render_webmcp_manifest_json",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
    "task",
    "vite_asset",
    "vite_hmr_client",
)

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AssetManifest": ("vertebra.framework.frontend.vite", "AssetManifest"),
    "AsyncAPIDocsConfig": ("vertebra.framework.openapi", "AsyncAPIDocsConfig"),
    "AsyncCacheStore": ("vertebra.cache", "AsyncCacheStore"),
    "AsyncObjectStore": ("vertebra.framework.storage", "AsyncObjectStore"),
    "AsyncStorageRegistry": ("vertebra.framework.storage", "AsyncStorageRegistry"),
    "AuthenticatedPrincipal": ("vertebra.framework.security", "AuthenticatedPrincipal"),
    "CacheStats": ("vertebra.cache", "CacheStats"),
    "CacheStore": ("vertebra.extensions.web.cache_store", "CacheStore"),
    "ChannelsBackend": ("vertebra.framework.realtime.channels", "ChannelsBackend"),
    "CompiledRoute": ("vertebra.extensions.starlette.fastpath", "CompiledRoute"),
    "CompressionOffloadSpec": ("vertebra.server.offload", "CompressionOffloadSpec"),
    "CorsOffloadSpec": ("vertebra.server.offload", "CorsOffloadSpec"),
    "CsrfConfig": ("vertebra.framework.security", "CsrfConfig"),
    "CsrfMiddleware": ("vertebra.framework.security", "CsrfMiddleware"),
    "DirectRouteDispatcher": ("vertebra.extensions.starlette.fastpath", "DirectRouteDispatcher"),
    "DocsBackendType": ("vertebra.framework.openapi", "DocsBackendType"),
    "EarlyHintsSpec": ("vertebra.framework.frontend.vite", "EarlyHintsSpec"),
    "ElementsDocsConfig": ("vertebra.framework.openapi", "ElementsDocsConfig"),
    "ExtractedRoute": ("vertebra.extensions.web.asgi_plugin", "AsgiExtractedRoute"),
    "GCSConfig": ("vertebra.framework.storage", "GCSConfig"),
    "Guard": ("vertebra.framework.security", "Guard"),
    "InertiaConfig": ("vertebra.framework.frontend.inertia", "InertiaConfig"),
    "InertiaHttpResponse": ("vertebra.framework.frontend.inertia", "InertiaHttpResponse"),
    "JSONResponse": ("vertebra.extensions.starlette.responses", "JSONResponse"),
    "JWTAuthGuard": ("vertebra.framework.security", "JWTAuthGuard"),
    "JWKSConfig": ("vertebra.framework.security", "JWKSConfig"),
    "JWKSVerifier": ("vertebra.framework.security", "JWKSVerifier"),
    "LocalConfig": ("vertebra.framework.storage", "LocalConfig"),
    "ToolRegistry": ("vertebra.agent.mcp.registry", "ToolRegistry"),
    "MemoryConfig": ("vertebra.framework.storage", "MemoryConfig"),
    "OffloadPlan": ("vertebra.server.offload", "OffloadPlan"),
    "OpenAPIConfig": ("vertebra.framework.openapi", "OpenAPIConfig"),
    "OpenApiOffloadSpec": ("vertebra.server.offload", "OpenApiOffloadSpec"),
    "PermissionDeniedError": ("vertebra.framework.security", "PermissionDeniedError"),
    "Principal": ("vertebra.framework.security", "Principal"),
    "PromptController": ("vertebra.agent.mcp.controllers", "PromptController"),
    "QueueBackendSettings": ("vertebra.framework.queues", "QueueBackendSettings"),
    "QueueConfig": ("vertebra.framework.queues", "QueueConfig"),
    "QueueService": ("vertebra.framework.queues", "QueueService"),
    "RapiDocDocsConfig": ("vertebra.framework.openapi", "RapiDocDocsConfig"),
    "RateLimitConfig": ("vertebra.framework.security", "RateLimitConfig"),
    "RateLimitGuard": ("vertebra.framework.security", "RateLimitGuard"),
    "RedocDocsConfig": ("vertebra.framework.openapi", "RedocDocsConfig"),
    "RouteCompiler": ("vertebra.extensions.web.asgi_plugin", "AsgiRouteCompiler"),
    "RouterTable": ("vertebra.extensions.web.asgi_plugin", "AsgiRouterTable"),
    "S3Config": ("vertebra.framework.storage", "S3Config"),
    "ScalarDocsConfig": ("vertebra.framework.openapi", "ScalarDocsConfig"),
    "ScalarSpecSource": ("vertebra.framework.openapi", "ScalarSpecSource"),
    "SecurityConfig": ("vertebra.framework.security", "SecurityConfig"),
    "SecurityContext": ("vertebra.framework.security", "SecurityContext"),
    "SharedQueueBackend": ("vertebra.framework.queues.backends.core", "SharedQueueBackend"),
    "SkillController": ("vertebra.agent.mcp.controllers", "SkillController"),
    "StaticMountOffloadSpec": ("vertebra.server.offload", "StaticMountOffloadSpec"),
    "SwaggerDocsConfig": ("vertebra.framework.openapi", "SwaggerDocsConfig"),
    "SyncCacheStore": ("vertebra.cache", "SyncCacheStore"),
    "SyncObjectStore": ("vertebra.framework.storage", "SyncObjectStore"),
    "SyncStorageRegistry": ("vertebra.framework.storage", "SyncStorageRegistry"),
    "TaskDef": ("vertebra.framework.queues", "TaskDef"),
    "TaskEnvelope": ("vertebra.framework.queues", "TaskEnvelope"),
    "VertebraConfig": ("vertebra.extensions.web.asgi_plugin", "StarletteVertebraConfig"),
    "StarletteOffloadMiddleware": ("vertebra.extensions.web.asgi_plugin", "StarletteOffloadMiddleware"),
    "VertebraPlugin": ("vertebra.extensions.web.asgi_plugin", "VertebraPlugin"),
    "ViteBridge": ("vertebra.framework.frontend.vite", "ViteBridge"),
    "ViteConfig": ("vertebra.framework.frontend.vite", "ViteConfig"),
    "ViteExtension": ("vertebra.extensions.web.vite", "ViteExtension"),
    "WebMCPConfig": ("vertebra.agent.mcp.webmcp", "WebMCPConfig"),
    "WebMCPManifest": ("vertebra.agent.mcp.webmcp", "WebMCPManifest"),
    "WebMCPToolDescriptor": ("vertebra.agent.mcp.webmcp", "WebMCPToolDescriptor"),
    "attach_cache_store": ("vertebra.extensions.web.cache_store", "attach_cache_store"),
    "attach_channels": ("vertebra.extensions.web.state", "attach_channels"),
    "attach_queue_service": ("vertebra.framework.queues", "attach_queue_service"),
    "attach_storage": ("vertebra.extensions.web.state", "attach_state_storage"),
    "build_webmcp_manifest": ("vertebra.agent.mcp.webmcp", "build_webmcp_manifest"),
    "compile_fastpath_routes": ("vertebra.extensions.starlette.fastpath", "compile_fastpath_routes"),
    "convert_path_params": ("vertebra.server.routing.paths", "convert_path_params"),
    "dispatch_handler_direct": ("vertebra.extensions.starlette.fastpath", "dispatch_handler_direct"),
    "enter_starlette_server_lifespan": ("vertebra.extensions.web.asgi_plugin", "enter_starlette_server_lifespan"),
    "evaluate_cors_preflight": ("vertebra.server.offload", "evaluate_cors_preflight"),
    "evaluate_cors_response_headers": ("vertebra.server.offload", "evaluate_cors_response_headers"),
    "evaluate_openapi_cache_request": ("vertebra.server.offload", "evaluate_openapi_cache_request"),
    "extract_route_entries": ("vertebra.extensions.web.asgi_plugin", "extract_route_entries"),
    "extract_routes": ("vertebra.extensions.web.asgi_plugin", "extract_starlette_routes"),
    "get_queue_service": ("vertebra.framework.queues", "get_queue_service"),
    "get_vertebra_client_path": ("vertebra.framework.frontend.vite", "get_vertebra_client_path"),
    "get_vertebra_client_vite_aliases": ("vertebra.framework.frontend.vite", "get_vertebra_client_vite_aliases"),
    "is_rust_offload_active": ("vertebra.server.offload", "is_rust_offload_active"),
    "mcp_prompt": ("vertebra.agent.mcp.controllers", "mcp_prompt"),
    "mcp_resource": ("vertebra.agent.mcp.controllers", "mcp_resource"),
    "mcp_tool": ("vertebra.agent.mcp.controllers", "mcp_tool"),
    "mount_docs_routes": ("vertebra.extensions.web.docs", "mount_starlette_docs_routes"),
    "mount_mcp_routes": ("vertebra.extensions.web.asgi_mcp", "mount_asgi_mcp_routes"),
    "normalize_path_for_matchit": ("vertebra.server.routing.paths", "normalize_path_for_matchit"),
    "offload_middlewares": ("vertebra.extensions.web.offload", "offload_starlette_middlewares"),
    "preseed_request_body": ("vertebra.extensions.starlette.fastpath", "preseed_request_body"),
    "provide_driver": ("vertebra.db.registry", "provide_driver"),
    "queue_lifespan": ("vertebra.framework.queues", "queue_lifespan"),
    "render_page_shell": ("vertebra.framework.frontend.ssr", "render_page_shell"),
    "render_webmcp_manifest_json": ("vertebra.agent.mcp.webmcp", "render_webmcp_manifest_json"),
    "requires_capability": ("vertebra.framework.security", "requires_capability"),
    "requires_role": ("vertebra.framework.security", "requires_role"),
    "requires_scope": ("vertebra.framework.security", "requires_scope"),
    "requires_tenant": ("vertebra.framework.security", "requires_tenant"),
    "task": ("vertebra.framework.queues", "task"),
    "vite_asset": ("vertebra.framework.frontend.vite", "vite_asset"),
    "vite_hmr_client": ("vertebra.framework.frontend.vite", "vite_hmr_client"),
}

_lazy_getattr, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)


def __getattr__(name: str) -> Any:
    """Resolve lazy exports and host-bound ``JWTAuthBackend`` on first attribute access."""
    if name == "JWTAuthBackend":
        resolved = ensure_module("vertebra.extensions.web.host_bind").get_starlette_jwt_auth_backend()
        globals()[name] = resolved
        return resolved
    return _lazy_getattr(name)
