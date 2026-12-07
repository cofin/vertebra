"""Native Vertebra HTTP middleware protocol, configuration objects, compiler, and Python fallbacks."""

from __future__ import annotations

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
