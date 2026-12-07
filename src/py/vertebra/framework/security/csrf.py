"""Signed double-submit CSRF token issuance and verification middleware."""

from __future__ import annotations

import hmac
import secrets
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Mapping

    from vertebra.framework.security._config import CsrfConfig

__all__ = ("CsrfMiddleware",)


class CsrfMiddleware:
    """Issues and validates signed double-submit CSRF tokens on unsafe HTTP methods.

    A token is ``<nonce>.<signature>``, where the signature is the hex
    HMAC-SHA256 of the nonce under ``CsrfConfig.secret``. A request passes when
    its header and cookie carry the same token and that token's signature is
    valid, so a matching pair that this middleware did not issue is refused.
    """

    __slots__ = ("_config", "_key")

    def __init__(self, config: CsrfConfig) -> None:
        """Initialize middleware with CSRF configuration, rejecting an empty signing secret."""
        if not config.secret:
            msg = "CsrfConfig.secret must be a non-empty string"
            raise ValueError(msg)
        self._config = config
        self._key = config.secret.encode("utf-8")

    @property
    def config(self) -> CsrfConfig:
        """Immutable CSRF protection configuration."""
        return self._config

    def generate_token(self, *, binding: str | None = None) -> str:
        """Generate a signed URL-safe CSRF token of the form ``<nonce>.<signature>``."""
        nonce = secrets.token_urlsafe(32)
        return f"{nonce}.{self._sign(nonce, binding=binding)}"

    def build_cookie_header(self, token: str) -> str:
        """Format the ``Set-Cookie`` header value carrying ``token`` according to ``CsrfConfig``."""
        cfg = self._config
        parts: list[str] = [f"{cfg.cookie_name}={token}", f"Path={cfg.path}"]
        if cfg.domain is not None:
            parts.append(f"Domain={cfg.domain}")
        if cfg.secure:
            parts.append("Secure")
        if cfg.httponly:
            parts.append("HttpOnly")
        parts.append(f"SameSite={_SAMESITE_WIRE[cfg.samesite]}")
        return "; ".join(parts)

    def verify_tokens(
        self,
        header_token: str | None,
        cookie_token: str | None,
        *,
        binding: str | None = None,
    ) -> bool:
        """Return True when both tokens are present, equal, and carry a valid signature.

        Values are compared as bytes in constant time, so tokens holding
        characters outside ASCII are refused instead of raising.
        """
        if not header_token or not cookie_token:
            return False
        header_bytes = header_token.encode("utf-8", "surrogatepass")
        if not hmac.compare_digest(header_bytes, cookie_token.encode("utf-8", "surrogatepass")):
            return False
        nonce, separator, signature = header_token.rpartition(".")
        if not separator or not nonce:
            return False
        expected = self._sign(nonce, binding=binding).encode("ascii")
        return hmac.compare_digest(signature.encode("utf-8", "surrogatepass"), expected)

    def verify_request(
        self,
        method: str,
        headers: Mapping[str, str],
        cookies: Mapping[str, str],
        *,
        binding: str | None = None,
    ) -> bool:
        """Verify request CSRF tokens, allowing safe methods and requiring a signed header/cookie pair otherwise."""
        if method.upper() in self._config.safe_methods:
            return True
        header_name = self._config.header_name
        header_lower = header_name.lower()
        header_token = headers.get(header_name)
        if header_token is None:
            header_token = headers.get(header_lower)
        if header_token is None:
            for key, value in headers.items():
                if key.lower() == header_lower:
                    header_token = value
                    break
        return self.verify_tokens(header_token, cookies.get(self._config.cookie_name), binding=binding)

    def _sign(self, nonce: str, *, binding: str | None = None) -> str:
        message = nonce if binding is None else f"{nonce}\x00{binding}"
        return hmac.digest(self._key, message.encode("utf-8", "surrogatepass"), "sha256").hex()


_SAMESITE_WIRE: Final[dict[str, str]] = {
    "lax": "Lax",
    "strict": "Strict",
    "none": "None",
}
