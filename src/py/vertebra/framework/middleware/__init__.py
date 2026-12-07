"""Native Vertebra HTTP middleware protocol, configuration objects, compiler, and Python fallbacks."""

from __future__ import annotations

from typing import TYPE_CHECKING

from vertebra.utils.module_loader import lazy_exports

if TYPE_CHECKING:
    from vertebra.framework.middleware._builtin import (
        AllowedHostsMiddleware,
        CompressionMiddleware,
        CORSMiddleware,
        ProxyHeadersMiddleware,
        RequestLoggingMiddleware,
        build_builtin_middlewares,
    )
    from vertebra.framework.middleware._config import (
        AllowedHostsConfig,
        CompressionBackend,
        CompressionConfig,
        CORSConfig,
        ProxyHeadersConfig,
    )
    from vertebra.framework.middleware._pipeline import compile_middleware_chain
    from vertebra.framework.middleware._types import (
        MiddlewareCallable,
        MiddlewareInput,
        MiddlewareProtocol,
        NextHandler,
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
    "vertebra.framework.middleware._builtin",
    "vertebra.framework.middleware._config",
    "vertebra.framework.middleware._pipeline",
    "vertebra.framework.middleware._types",
]

_EXPORT_MAP: dict[str, tuple[str, str]] = {
    "AllowedHostsConfig": ("vertebra.framework.middleware._config", "AllowedHostsConfig"),
    "AllowedHostsMiddleware": ("vertebra.framework.middleware._builtin", "AllowedHostsMiddleware"),
    "CORSConfig": ("vertebra.framework.middleware._config", "CORSConfig"),
    "CORSMiddleware": ("vertebra.framework.middleware._builtin", "CORSMiddleware"),
    "CompressionBackend": ("vertebra.framework.middleware._config", "CompressionBackend"),
    "CompressionConfig": ("vertebra.framework.middleware._config", "CompressionConfig"),
    "CompressionMiddleware": ("vertebra.framework.middleware._builtin", "CompressionMiddleware"),
    "MiddlewareCallable": ("vertebra.framework.middleware._types", "MiddlewareCallable"),
    "MiddlewareInput": ("vertebra.framework.middleware._types", "MiddlewareInput"),
    "MiddlewareProtocol": ("vertebra.framework.middleware._types", "MiddlewareProtocol"),
    "NextHandler": ("vertebra.framework.middleware._types", "NextHandler"),
    "ProxyHeadersConfig": ("vertebra.framework.middleware._config", "ProxyHeadersConfig"),
    "ProxyHeadersMiddleware": ("vertebra.framework.middleware._builtin", "ProxyHeadersMiddleware"),
    "RequestLoggingMiddleware": ("vertebra.framework.middleware._builtin", "RequestLoggingMiddleware"),
    "build_builtin_middlewares": ("vertebra.framework.middleware._builtin", "build_builtin_middlewares"),
    "compile_middleware_chain": ("vertebra.framework.middleware._pipeline", "compile_middleware_chain"),
}

__getattr__, __dir__ = lazy_exports(__name__, __all__, _EXPORT_MAP)
