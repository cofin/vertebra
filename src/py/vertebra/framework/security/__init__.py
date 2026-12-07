"""Authentication, RBAC/ABAC guards, CSRF, rate-limiting, and JWKS verification primitives."""

from __future__ import annotations

from vertebra.framework.security._config import (
    CsrfConfig,
    IapConfig,
    JWKSConfig,
    RateLimitConfig,
    RequestPathAudience,
    SecurityConfig,
)
from vertebra.framework.security._principal import (
    AuthenticatedPrincipal,
    Guard,
    JWKSUnavailableError,
    NoCredentials,
    PermissionDeniedError,
    Principal,
    SecurityContext,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)
from vertebra.framework.security._surface import MCPSurfaceMiddleware
from vertebra.framework.security.csrf import CsrfMiddleware
from vertebra.framework.security.jwt import JWKSVerifier, JWTAuthGuard
from vertebra.framework.security.oidc import OidcInvokerGuard
from vertebra.framework.security.plugin import SecurityPlugin, collect_guard_security_keys
from vertebra.framework.security.rate_limit import RateLimitGuard

__all__ = (
    "AuthenticatedPrincipal",
    "CsrfConfig",
    "CsrfMiddleware",
    "Guard",
    "IapConfig",
    "JWKSConfig",
    "JWKSUnavailableError",
    "JWKSVerifier",
    "JWTAuthGuard",
    "MCPSurfaceMiddleware",
    "NoCredentials",
    "OidcInvokerGuard",
    "PermissionDeniedError",
    "Principal",
    "RateLimitConfig",
    "RateLimitGuard",
    "RequestPathAudience",
    "SecurityConfig",
    "SecurityContext",
    "SecurityPlugin",
    "collect_guard_security_keys",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)
