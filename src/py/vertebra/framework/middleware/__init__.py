"""Native Vertebra HTTP middleware protocol, configuration objects, compiler, and Python fallbacks."""

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.middleware.builtin import (
        AllowedHostsMiddleware,
        CompressionMiddleware,
        CORSMiddleware,
        ProxyHeadersMiddleware,
        RequestLoggingMiddleware,
        build_builtin_middlewares,
    )
    from vertebra.framework.middleware.config import (
        AllowedHostsConfig,
        CompressionBackend,
        CompressionConfig,
        CORSConfig,
        ProxyHeadersConfig,
    )
    from vertebra.framework.middleware.pipeline import (
        MiddlewareCallable,
        MiddlewareInput,
        MiddlewareProtocol,
        NextHandler,
        compile_middleware_chain,
    )

__all__ = (
    "AllowedHostsConfig",
    "AllowedHostsMiddleware",
    "CORSConfig",
    "CORSMiddleware",
    "CompressionBackend",
    "CompressionConfig",
    "CompressionMiddleware",
    "MiddlewareCallable",
    "MiddlewareInput",
    "MiddlewareProtocol",
    "NextHandler",
    "ProxyHeadersConfig",
    "ProxyHeadersMiddleware",
    "RequestLoggingMiddleware",
    "build_builtin_middlewares",
    "compile_middleware_chain",
)

__lazy_modules__ = [
    "vertebra.framework.middleware.builtin",
    "vertebra.framework.middleware.config",
    "vertebra.framework.middleware.pipeline",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AllowedHostsConfig": ("vertebra.framework.middleware.config", "AllowedHostsConfig"),
    "AllowedHostsMiddleware": ("vertebra.framework.middleware.builtin", "AllowedHostsMiddleware"),
    "CORSConfig": ("vertebra.framework.middleware.config", "CORSConfig"),
    "CORSMiddleware": ("vertebra.framework.middleware.builtin", "CORSMiddleware"),
    "CompressionBackend": ("vertebra.framework.middleware.config", "CompressionBackend"),
    "CompressionConfig": ("vertebra.framework.middleware.config", "CompressionConfig"),
    "CompressionMiddleware": ("vertebra.framework.middleware.builtin", "CompressionMiddleware"),
    "MiddlewareCallable": ("vertebra.framework.middleware.pipeline", "MiddlewareCallable"),
    "MiddlewareInput": ("vertebra.framework.middleware.pipeline", "MiddlewareInput"),
    "MiddlewareProtocol": ("vertebra.framework.middleware.pipeline", "MiddlewareProtocol"),
    "NextHandler": ("vertebra.framework.middleware.pipeline", "NextHandler"),
    "ProxyHeadersConfig": ("vertebra.framework.middleware.config", "ProxyHeadersConfig"),
    "ProxyHeadersMiddleware": ("vertebra.framework.middleware.builtin", "ProxyHeadersMiddleware"),
    "RequestLoggingMiddleware": ("vertebra.framework.middleware.builtin", "RequestLoggingMiddleware"),
    "build_builtin_middlewares": ("vertebra.framework.middleware.builtin", "build_builtin_middlewares"),
    "compile_middleware_chain": ("vertebra.framework.middleware.pipeline", "compile_middleware_chain"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
