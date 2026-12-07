"""Rust JWTGuard, JWKS verifier, and RateLimitGuard security integration for FastAPI applications."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.framework.security import (
    AuthenticatedPrincipal,
    JWKSConfig,
    JWKSVerifier,
    JWTAuthGuard,
    RateLimitGuard,
)
from vertebra.utils.module_loader import import_optional

if TYPE_CHECKING:
    from starlette.authentication import AuthCredentials as _StarletteAuthCredentials
    from starlette.authentication import AuthenticationBackend as _AuthenticationBackend

    _AuthCredentials: type[_StarletteAuthCredentials] | None
else:
    _starlette_auth = import_optional("starlette.authentication")
    _AuthenticationBackend = (
        getattr(_starlette_auth, "AuthenticationBackend", object) if _starlette_auth is not None else object
    )
    _AuthCredentials = getattr(_starlette_auth, "AuthCredentials", None) if _starlette_auth is not None else None

__all__ = (
    "AuthenticatedPrincipal",
    "JWKSConfig",
    "JWKSVerifier",
    "JWTAuthBackend",
    "JWTAuthGuard",
    "RateLimitGuard",
)


class _JWTAuthBackendBase:
    """Shared implementation backing ``JWTAuthBackend`` with or without Starlette installed."""

    __slots__ = ("_guard", "_header_name")

    def __init__(
        self,
        secret: str | bytes,
        *,
        header_name: str = "authorization",
        scheme: str = "Bearer",
        leeway_secs: int = 60,
        issuer: str | None = None,
        audience: str | tuple[str, ...] | None = None,
    ) -> None:
        """Initialize the backend with an HMAC secret and the issuer and audience tokens must carry."""
        self._guard = JWTAuthGuard(secret, leeway_secs=leeway_secs, issuer=issuer, audience=audience, scheme=scheme)
        self._header_name = header_name.lower()

    async def authenticate(self, conn: Any) -> tuple[Any, AuthenticatedPrincipal] | None:
        """Validate Bearer JWT token on ``conn`` using ``JWTAuthGuard``.

        Returns ``(AuthCredentials(scopes), principal)`` when ``starlette.authentication``
        is available so the backend works directly with ``AuthenticationMiddleware`` and
        ``@requires``, or ``(principal.scopes, principal)`` when Starlette is absent.
        """
        headers = getattr(conn, "headers", None) or {}
        auth_val = headers.get(self._header_name)
        if not auth_val or not isinstance(auth_val, str):
            return None
        try:
            principal = self._guard.verify_header(auth_val)
        except ValueError:
            return None
        if principal is None:
            return None
        if _AuthCredentials is not None:
            return _AuthCredentials(list(principal.scopes)), principal
        return principal.scopes, principal


if TYPE_CHECKING:

    class JWTAuthBackend(_JWTAuthBackendBase, _AuthenticationBackend):
        """FastAPI authentication backend backed by framework ``JWTAuthGuard``."""

        async def authenticate(self, conn: Any) -> tuple[_StarletteAuthCredentials, Any] | None:
            """Validate Bearer JWT token on ``conn`` using ``JWTAuthGuard``."""
            ...

else:
    _AuthBases: tuple[type[Any], ...] = (
        (_JWTAuthBackendBase,) if _AuthenticationBackend is object else (_JWTAuthBackendBase, _AuthenticationBackend)
    )

    class JWTAuthBackend(*_AuthBases):
        """FastAPI authentication backend backed by framework ``JWTAuthGuard``."""

        __slots__ = ()
