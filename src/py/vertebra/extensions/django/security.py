"""Rust-backed RateLimitGuard, JWTAuthGuard, JWKSVerifier, and SecurityBridge for Django."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING, Any

from vertebra.framework.security import (
    AuthenticatedPrincipal,
    JWKSConfig,
    JWKSUnavailableError,
    JWKSVerifier,
    JWTAuthGuard,
    RateLimitGuard,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "AuthenticatedPrincipal",
    "JWKSConfig",
    "JWKSVerifier",
    "JWTAuthGuard",
    "RateLimitGuard",
    "SecurityBridge",
)


def _extract_bearer_token(auth_header: Any) -> str | None:
    """Extract a Bearer token from an Authorization header, raising ``ValueError`` if empty."""
    if not auth_header or not isinstance(auth_header, str):
        return None
    parts = auth_header.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    if not token:
        msg = "Empty Bearer token in Authorization header"
        raise ValueError(msg)
    return token


class SecurityBridge:
    """Combines Rust JWT/JWKS verification and token-bucket rate limiting for Django views."""

    __slots__ = ("_jwks", "_jwt", "_limiter")

    def __init__(
        self,
        *,
        jwt_secret: str | bytes | None = None,
        jwks_verifier: JWKSVerifier | None = None,
        rate_limit_capacity: int = 100,
        rate_limit_refill: float = 10.0,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        """Initialize the bridge with rate limits and optional JWT or JWKS verification.

        ``issuer`` and ``audience`` are the values ``jwt_secret``-verified
        tokens must carry, so passing them without ``jwt_secret`` is rejected.
        """
        if jwt_secret is None and (issuer is not None or audience is not None):
            msg = "issuer and audience require jwt_secret"
            raise ValueError(msg)
        self._limiter = RateLimitGuard(capacity=rate_limit_capacity, refill_rate=rate_limit_refill)
        self._jwt = JWTAuthGuard(jwt_secret, issuer=issuer, audience=audience) if jwt_secret is not None else None
        self._jwks = jwks_verifier

    @property
    def rate_limiter(self) -> RateLimitGuard:
        """Return the ``RateLimitGuard``."""
        return self._limiter

    @property
    def jwt_guard(self) -> JWTAuthGuard | None:
        """Return the ``JWTAuthGuard`` if configured."""
        return self._jwt

    @property
    def jwks_verifier(self) -> JWKSVerifier | None:
        """Return the ``JWKSVerifier`` if configured."""
        return self._jwks

    def _authenticate_sync(self, auth_header: Any, django_http: Any) -> tuple[AuthenticatedPrincipal | None, Any]:
        """Verify an Authorization header synchronously against configured JWT and JWKS verifiers."""
        if self._jwt is None and self._jwks is None:
            return None, None
        jwt_invalid = False
        if self._jwt is not None:
            try:
                principal = self._jwt.verify_header(auth_header)
            except ValueError:
                if self._jwks is None:
                    return None, django_http.JsonResponse({"detail": "Invalid token"}, status=401)
                jwt_invalid = True
            else:
                if principal is not None:
                    return principal, None
        if self._jwks is not None:
            try:
                token = _extract_bearer_token(auth_header)
                if token is None:
                    return None, django_http.JsonResponse({"detail": "Authentication required"}, status=401)
                principal = self._jwks.verify_token_sync(token)
                return principal, None
            except JWKSUnavailableError:
                return None, django_http.JsonResponse({"detail": "Authentication service unavailable"}, status=503)
            except ValueError:
                return None, django_http.JsonResponse({"detail": "Invalid token"}, status=401)
        detail = "Invalid token" if jwt_invalid else "Authentication required"
        return None, django_http.JsonResponse({"detail": detail}, status=401)

    async def _authenticate_async(
        self, auth_header: Any, django_http: Any
    ) -> tuple[AuthenticatedPrincipal | None, Any]:
        """Verify an Authorization header asynchronously against configured JWT and JWKS verifiers."""
        if self._jwt is None and self._jwks is None:
            return None, None
        jwt_invalid = False
        if self._jwt is not None:
            try:
                principal = self._jwt.verify_header(auth_header)
            except ValueError:
                if self._jwks is None:
                    return None, django_http.JsonResponse({"detail": "Invalid token"}, status=401)
                jwt_invalid = True
            else:
                if principal is not None:
                    return principal, None
        if self._jwks is not None:
            try:
                principal = await self._jwks.verify_header(auth_header)
            except JWKSUnavailableError:
                return None, django_http.JsonResponse({"detail": "Authentication service unavailable"}, status=503)
            except ValueError:
                return None, django_http.JsonResponse({"detail": "Invalid token"}, status=401)
            if principal is None:
                return None, django_http.JsonResponse({"detail": "Authentication required"}, status=401)
            return principal, None
        detail = "Invalid token" if jwt_invalid else "Authentication required"
        return None, django_http.JsonResponse({"detail": detail}, status=401)

    def create_middleware(self, get_response: Callable[[Any], Any]) -> Callable[[Any], Any]:
        """Build a Django sync or async middleware enforcing rate limits and Bearer JWT/JWKS verification."""
        django_http = ensure_module("django.http", package="django")

        if inspect.iscoroutinefunction(get_response):

            async def _async_middleware(request: Any) -> Any:
                meta = getattr(request, "META", {}) or {}
                client_key = str(meta.get("REMOTE_ADDR") or "default")
                if not self._limiter.allow(client_key):
                    return django_http.JsonResponse({"detail": "Rate limit exceeded"}, status=429)
                principal, error_response = await self._authenticate_async(meta.get("HTTP_AUTHORIZATION"), django_http)
                if error_response is not None:
                    return error_response
                if principal is not None:
                    request.vertebra_principal = principal
                return await get_response(request)

            return _async_middleware

        def _middleware(request: Any) -> Any:
            meta = getattr(request, "META", {}) or {}
            client_key = str(meta.get("REMOTE_ADDR") or "default")
            if not self._limiter.allow(client_key):
                return django_http.JsonResponse({"detail": "Rate limit exceeded"}, status=429)
            principal, error_response = self._authenticate_sync(meta.get("HTTP_AUTHORIZATION"), django_http)
            if error_response is not None:
                return error_response
            if principal is not None:
                request.vertebra_principal = principal
            return get_response(request)

        return _middleware
