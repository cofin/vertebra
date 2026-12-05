"""Security guards, JWT/JWKS authentication, CSRF, and rate limiting for Starlette and FastAPI apps."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any, cast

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
    RateLimiter,
    RateLimitGuard,
    SecurityConfig,
    SecurityContext,
    requires_capability,
    requires_role,
    requires_scope,
    requires_tenant,
)
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from starlette.authentication import AuthCredentials
    from starlette.authentication import AuthenticationBackend as _StarletteAuthenticationBackend

__all__ = (
    "AuthenticatedPrincipal",
    "CsrfConfig",
    "CsrfMiddleware",
    "Guard",
    "JWTAuthBackend",
    "JWTAuthGuard",
    "JWKSConfig",
    "JWKSVerifier",
    "PermissionDeniedError",
    "Principal",
    "RateLimitConfig",
    "RateLimitGuard",
    "RateLimiter",
    "SecurityConfig",
    "SecurityContext",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)


_CACHED_BACKEND_LOCK = threading.Lock()
_CACHED_BACKEND_CLS: type[Any] | None = None


class _JWTAuthBackendImpl:
    """Starlette authentication backend delegating to neutral JWTAuthGuard or JWKSVerifier."""

    __slots__ = ("_auth_credentials_cls", "_auth_error_cls", "_guard", "_header_name", "_jwks_verifier")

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
    ) -> None:
        """Initialize the backend with an HMAC secret or a JWKS verifier.

        ``issuer`` and ``audience`` are the values secret-verified tokens must
        carry. A JWKS verifier checks the ones in its own ``JWKSConfig``, so
        combining them with ``jwks_verifier`` is rejected.
        """
        if jwks_verifier is not None and (issuer is not None or audience is not None):
            msg = "issuer and audience apply to secret verification; set them on JWKSConfig for jwks_verifier"
            raise ValueError(msg)
        auth_mod = ensure_module("starlette.authentication", package="starlette")
        self._auth_credentials_cls = auth_mod.AuthCredentials
        self._auth_error_cls = auth_mod.AuthenticationError
        self._jwks_verifier = jwks_verifier
        self._guard = (
            JWTAuthGuard(secret, leeway_secs=leeway_secs, issuer=issuer, audience=audience, scheme=scheme)
            if jwks_verifier is None
            else None
        )
        self._header_name = header_name.lower()

    async def authenticate(self, conn: Any) -> tuple[AuthCredentials, Any] | None:
        """Validate Bearer JWT token on ``conn``, raising ``AuthenticationError`` on invalid credentials."""
        headers = getattr(conn, "headers", None) or {}
        auth_val = headers.get(self._header_name)
        if not auth_val or not isinstance(auth_val, str):
            return None
        try:
            if self._jwks_verifier is not None:
                principal = await self._jwks_verifier.verify_header(auth_val)
            else:
                assert self._guard is not None
                principal = self._guard.verify_header(auth_val)
        except ValueError as exc:
            raise self._auth_error_cls("Invalid or expired credentials") from exc
        if principal is None:
            raise self._auth_error_cls("Invalid or expired credentials")
        return self._auth_credentials_cls(list(principal.scopes)), principal


if TYPE_CHECKING:

    class JWTAuthBackend(_JWTAuthBackendImpl, _StarletteAuthenticationBackend):
        """Starlette authentication backend delegating to neutral JWTAuthGuard or JWKSVerifier."""


def _get_jwt_auth_backend_cls() -> type[JWTAuthBackend]:
    global _CACHED_BACKEND_CLS
    cached = _CACHED_BACKEND_CLS
    if cached is not None:
        return cast("type[JWTAuthBackend]", cached)
    with _CACHED_BACKEND_LOCK:
        if _CACHED_BACKEND_CLS is None:
            auth_mod = ensure_module("starlette.authentication", package="starlette")
            base_cls = auth_mod.AuthenticationBackend
            _CACHED_BACKEND_CLS = type(
                "JWTAuthBackend",
                (_JWTAuthBackendImpl, base_cls),
                {
                    "__module__": __name__,
                    "__doc__": _JWTAuthBackendImpl.__doc__,
                    "__slots__": (),
                },
            )
        return cast("type[JWTAuthBackend]", _CACHED_BACKEND_CLS)


def __getattr__(name: str) -> Any:
    """Lazily bind ``JWTAuthBackend`` to ``starlette.authentication.AuthenticationBackend``."""
    if name == "JWTAuthBackend":
        return _get_jwt_auth_backend_cls()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    """Return module attributes including lazily bound ``JWTAuthBackend``."""
    return sorted(set(globals()) | set(__all__))
