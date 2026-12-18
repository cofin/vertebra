"""Signed double-submit CSRF token issuance and verification middleware."""

import hmac
import math
import secrets
import time
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from vertebra.framework.security.config import CsrfConfig

__all__ = ("CsrfMiddleware",)


class CsrfMiddleware:
    """Issues and validates signed double-submit CSRF tokens on unsafe HTTP methods.

    A token is ``<nonce>.<issued_at_ms>.<signature>``, where ``issued_at_ms`` is the
    epoch-millisecond timestamp and the signature is the hex HMAC-SHA256 of
    ``<nonce>.<issued_at_ms>`` (plus optional session binding) under
    ``CsrfConfig.secret``. Legacy ``<nonce>.<signature>`` tokens remain accepted
    when ``CsrfConfig.ttl_seconds`` is ``None``.
    """

    __slots__ = ("_clock", "_clock_skew_seconds", "_config", "_key")

    def __init__(
        self,
        config: "CsrfConfig",
        clock: "Callable[[], float] | None" = None,
        *,
        clock_skew_seconds: float = 5.0,
    ) -> None:
        """Initialize middleware with CSRF configuration, optional clock, and forward clock-skew tolerance."""
        if not config.secret:
            msg = "CsrfConfig.secret must be a non-empty string"
            raise ValueError(msg)
        self._config = config
        self._key = config.secret.encode("utf-8")
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._clock_skew_seconds = float(clock_skew_seconds)

    @property
    def config(self) -> "CsrfConfig":
        """Immutable CSRF protection configuration."""
        return self._config

    def generate_token(self, *, binding: str | None = None) -> str:
        """Generate a signed URL-safe CSRF token embedding the current epoch-millisecond timestamp."""
        nonce = secrets.token_urlsafe(32)
        issued_at_ms = int(self._clock() * 1000)
        payload = f"{nonce}.{issued_at_ms}"
        return f"{payload}.{self._sign(payload, binding=binding)}"

    def build_cookie_header(self, token: str) -> str:
        """Format the ``Set-Cookie`` header value carrying ``token`` according to ``CsrfConfig``."""
        cfg = self._config
        parts: list[str] = [f"{cfg.cookie_name}={token}", f"Path={cfg.path}"]
        if cfg.ttl_seconds is not None:
            parts.append(f"Max-Age={max(1, math.ceil(cfg.ttl_seconds))}")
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
        """Return True when both tokens are present, equal, carry a valid signature, and satisfy TTL and binding rules.

        Values are compared as bytes in constant time, so tokens holding
        characters outside ASCII are refused instead of raising.
        """
        if not header_token or not cookie_token:
            return False
        if self._config.bind_session and not binding:
            return False
        header_bytes = header_token.encode("utf-8", "surrogatepass")
        if not hmac.compare_digest(header_bytes, cookie_token.encode("utf-8", "surrogatepass")):
            return False
        body, separator, signature = header_token.rpartition(".")
        if not separator or not body:
            return False
        expected = self._sign(body, binding=binding).encode("ascii")
        if not hmac.compare_digest(signature.encode("utf-8", "surrogatepass"), expected):
            return False
        if "." not in body:
            return self._config.ttl_seconds is None
        nonce, _, ts_str = body.partition(".")
        if not nonce or not ts_str or "." in ts_str:
            return False
        if self._config.ttl_seconds is None:
            return True
        if not (ts_str.isascii() and ts_str.isdigit()):
            return False
        issued_at_ms = int(ts_str)
        age = (self._clock() * 1000 - issued_at_ms) / 1000.0
        return -self._clock_skew_seconds <= age <= self._config.ttl_seconds

    def verify_request(
        self,
        method: str,
        headers: "Mapping[str, str]",
        cookies: "Mapping[str, str]",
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
