"""Security guards, JWT/JWKS authentication, CSRF, and rate limiting for Starlette and FastAPI apps."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from vertebra.extensions._web.host_bind import HostBindingSpec, make_host_binder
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
from vertebra.utils.module_loader import ensure_module

if TYPE_CHECKING:
    from starlette.authentication import AuthCredentials
    from starlette.authentication import AuthenticationBackend as _StarletteAuthenticationBackend

__all__ = (
    "AuthenticatedPrincipal",
    "CsrfConfig",
    "CsrfMiddleware",
    "Guard",
    "JWKSConfig",
    "JWKSVerifier",
    "JWTAuthBackend",
    "JWTAuthGuard",
    "PermissionDeniedError",
    "Principal",
    "RateLimitConfig",
    "RateLimitGuard",
    "SecurityConfig",
    "SecurityContext",
    "requires_capability",
    "requires_role",
    "requires_scope",
    "requires_tenant",
)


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


__getattr__, __dir__ = make_host_binder(
    __name__,
    {
        "JWTAuthBackend": HostBindingSpec(
            impl_cls=_JWTAuthBackendImpl,
            host_module="starlette.authentication",
            host_attr="AuthenticationBackend",
            package="starlette",
            slots=(),
        ),
    },
    exports=__all__,
)
