"""OIDC push-delivery route guard backed by JWKSVerifier."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING

from vertebra._vertebra import Request
from vertebra.framework._exceptions import NotAuthorizedException
from vertebra.framework.security._config import JWKSConfig
from vertebra.framework.security._principal import JWKSUnavailableError, PermissionDeniedError, Principal
from vertebra.framework.security.jwt import JWKSVerifier
from vertebra.utils.validation import contains_control_or_whitespace, validate_strict_audiences

if TYPE_CHECKING:
    from vertebra.utils.http_client import AsyncHttpRequester

__all__ = ("OidcInvokerGuard",)

_DEFAULT_GOOGLE_OIDC_ISSUERS: tuple[str, ...] = ("https://accounts.google.com", "accounts.google.com")
_DEFAULT_GOOGLE_OIDC_JWKS_URL: str = "https://www.googleapis.com/oauth2/v3/certs"


class OidcInvokerGuard:
    """OIDC push-delivery route guard built on ``JWKSVerifier``.

    Verifies ``Authorization: Bearer`` tokens against configured audience(s), issuer(s),
    an exact non-empty set of allowed email addresses, and ``email_verified is True``.
    Raises HTTP 401 for missing or invalid tokens, HTTP 403 for unverified or disallowed
    emails, and HTTP 503 when JWKS retrieval fails.
    """

    __slots__ = ("__name__", "_audiences", "_emails", "_issuers", "_owns_verifier", "_verifier")

    def __init__(
        self,
        *,
        audience: str | Sequence[str],
        emails: Iterable[str],
        issuers: Sequence[str] = _DEFAULT_GOOGLE_OIDC_ISSUERS,
        jwks_url: str = _DEFAULT_GOOGLE_OIDC_JWKS_URL,
        verifier: JWKSVerifier | None = None,
        async_client: AsyncHttpRequester | None = None,
        allow_loopback_http: bool = False,
        leeway_seconds: float = 0.0,
        cache_ttl_seconds: float = 300.0,
        request_timeout_seconds: float = 5.0,
        max_lifetime_seconds: int | None = None,
        name: str | None = None,
    ) -> None:
        """Initialize the OIDC invoker guard with validated audiences, allowed emails, and issuers."""
        self._audiences = validate_strict_audiences(audience, label="OidcInvokerGuard.audience")
        normalized_emails = frozenset(emails)
        raw_emails: frozenset[object] = normalized_emails
        if not raw_emails or any(
            not isinstance(item, str) or not item or contains_control_or_whitespace(item) for item in raw_emails
        ):
            msg = "OidcInvokerGuard.emails must be a non-empty set of valid email strings"
            raise ValueError(msg)
        normalized_issuers = tuple(dict.fromkeys(issuers))
        raw_issuers: tuple[object, ...] = normalized_issuers
        if not raw_issuers or any(
            not isinstance(item, str) or not item or contains_control_or_whitespace(item) for item in raw_issuers
        ):
            msg = "OidcInvokerGuard.issuers must contain at least one non-empty issuer string"
            raise ValueError(msg)
        self._emails = normalized_emails
        self._issuers = frozenset(normalized_issuers)
        if verifier is not None:
            self._verifier = verifier
            self._owns_verifier = False
        else:
            self._verifier = JWKSVerifier(
                JWKSConfig(
                    jwks_url=jwks_url,
                    audience=self._audiences,
                    cache_ttl_seconds=cache_ttl_seconds,
                    request_timeout_seconds=request_timeout_seconds,
                    leeway_seconds=leeway_seconds,
                    allow_loopback_http=allow_loopback_http,
                    max_lifetime_seconds=max_lifetime_seconds,
                ),
                async_client=async_client,
            )
            self._owns_verifier = True
        self.__name__ = name or "OidcInvokerGuard"

    @property
    def audiences(self) -> tuple[str, ...]:
        """Accepted strict HTTPS JWT audience values."""
        return self._audiences

    @property
    def emails(self) -> frozenset[str]:
        """Exact set of allowed verified invoker email addresses."""
        return self._emails

    @property
    def issuers(self) -> frozenset[str]:
        """Accepted OIDC ``iss`` claim strings."""
        return self._issuers

    async def verify_header(self, header_value: str | None) -> Principal:
        """Verify an ``Authorization: Bearer`` header value and return the caller Principal."""
        try:
            authenticated = await self._verifier.verify_header(header_value, audience=self._audiences)
        except JWKSUnavailableError:
            raise
        except ValueError as exc:
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        if authenticated is None:
            raise NotAuthorizedException(
                "Missing authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )
        claims = authenticated.claims
        issuer = claims.get("iss")
        if not isinstance(issuer, str) or issuer not in self._issuers:
            raise NotAuthorizedException(
                "Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )
        email = claims.get("email")
        if claims.get("email_verified") is not True or not isinstance(email, str) or email not in self._emails:
            raise PermissionDeniedError("Caller email is not permitted")
        return Principal.from_jwt(authenticated)

    async def verify_request(self, request: Request | Mapping[str, str]) -> Principal:
        """Verify the inbound request or header mapping and return the caller Principal."""
        if isinstance(request, Mapping):
            auth_header: str | None = None
            for key, value in request.items():
                if key.lower() == "authorization":
                    auth_header = value
                    break
        else:
            auth_values = request.headers.get_all("authorization")
            if len(auth_values) > 1:
                raise NotAuthorizedException(
                    "Invalid authentication credentials",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            auth_header = auth_values[0] if auth_values else None
        return await self.verify_header(auth_header)

    async def __call__(self, request: Request) -> bool:
        """Enforce OIDC invoker authentication as a Vertebra route guard."""
        await self.verify_request(request)
        return True

    async def aclose(self) -> None:
        """Close the internally managed ``JWKSVerifier`` HTTP client if owned."""
        if self._owns_verifier:
            await self._verifier.aclose()
