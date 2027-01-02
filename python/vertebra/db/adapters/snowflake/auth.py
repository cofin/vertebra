"""Bearer token, PAT, OAuth2 client-credentials, and federated workload-identity provider for Snowflake."""

import base64
import inspect
import math
import os
import ssl
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, Final, Literal
from urllib.parse import urlencode, urlsplit

import msgspec

from vertebra._vertebra import OperationalError
from vertebra.db.cloud._common import is_loopback_host
from vertebra.typing import ImproperConfigurationError
from vertebra.utils.serializers import decode_json

if TYPE_CHECKING:
    from http.client import HTTPMessage
    from typing import IO

__all__ = (
    "DEFAULT_EXPIRY_MARGIN_SECONDS",
    "DEFAULT_FALLBACK_TTL_SECONDS",
    "DEFAULT_OAUTH_TIMEOUT_SECONDS",
    "SnowflakeAuthMode",
    "SnowflakeTokenProvider",
    "validate_bearer_token",
)

DEFAULT_OAUTH_TIMEOUT_SECONDS: Final[float] = 10.0
DEFAULT_EXPIRY_MARGIN_SECONDS: Final[float] = 60.0
DEFAULT_FALLBACK_TTL_SECONDS: Final[float] = 300.0

type SnowflakeAuthMode = Literal["auto", "pat", "oauth", "callback", "env"]


class SnowflakeTokenProvider:
    """Thread-safe Snowflake token provider with single-flight TTL caching and redirect refusal.

    Supports static programmatic access tokens (PATs) or bearer tokens, OAuth 2.0 client
    credentials against an explicit token URL, external/workload-identity callbacks (such as
    AWS, GCP, or Azure federated token fetchers), and environment variables. Never executes
    ambient CLI binaries.
    """

    __slots__ = (
        "_auth_mode",
        "_ca_pem",
        "_cached_expires_at",
        "_cached_token",
        "_callback",
        "_callback_mode",
        "_callback_ttl_s",
        "_client_id",
        "_client_secret",
        "_expiry_margin_s",
        "_lock",
        "_oauth_scope",
        "_oauth_timeout_s",
        "_oauth_token_url",
        "_static_token",
    )

    def __init__(
        self,
        *,
        auth_mode: SnowflakeAuthMode = "auto",
        token: str | None = None,
        oauth_token_url: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        oauth_scope: str | None = None,
        oauth_timeout_s: float = DEFAULT_OAUTH_TIMEOUT_SECONDS,
        expiry_margin_s: float = DEFAULT_EXPIRY_MARGIN_SECONDS,
        callback_ttl_s: float | None = None,
        token_callback: Callable[..., str] | None = None,
        ca_pem: bytes | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        """Initialize and resolve the Snowflake bearer token authentication strategy.

        Args:
            auth_mode: Explicit authentication source or ``"auto"`` precedence chain.
            token: Optional explicit Snowflake PAT or OAuth bearer token.
            oauth_token_url: Optional OAuth 2.0 token endpoint URL for client-credentials exchange.
            client_id: Optional OAuth 2.0 client identifier.
            client_secret: Optional OAuth 2.0 client secret.
            oauth_scope: Optional OAuth 2.0 scope requested from ``oauth_token_url``.
            oauth_timeout_s: Positive HTTP timeout in seconds for OAuth token exchange.
            expiry_margin_s: Non-negative pre-expiry refresh window in seconds.
            callback_ttl_s: Optional positive cache TTL in seconds for ``token_callback`` results.
            token_callback: Optional 0-arg or 1-arg (``force_refresh``) external/federated token callback.
            ca_pem: Optional PEM root CA bytes for OAuth HTTPS verification.
            environ: Optional environment mapping overriding ``os.environ``.

        Raises:
            ImproperConfigurationError: If parameters are invalid or no credentials resolve.
        """
        self._oauth_timeout_s: float = _validate_positive_number(oauth_timeout_s, field_name="oauth_timeout_s")
        self._expiry_margin_s: float = _validate_non_negative_number(expiry_margin_s, field_name="expiry_margin_s")
        self._callback_ttl_s: float | None = (
            _validate_positive_number(callback_ttl_s, field_name="callback_ttl_s")
            if callback_ttl_s is not None
            else None
        )
        self._oauth_scope: str | None = (
            _validate_non_empty_field(oauth_scope, field_name="oauth_scope") if oauth_scope is not None else None
        )
        self._ca_pem: bytes | None = ca_pem
        self._lock: threading.Lock = threading.Lock()
        self._cached_token: str | None = None
        self._cached_expires_at: float = 0.0
        self._auth_mode: Literal["pat", "oauth", "callback"] = "pat"
        self._static_token: str | None = None
        self._oauth_token_url: str | None = None
        self._client_id: str | None = None
        self._client_secret: str | None = None
        self._callback: Callable[..., str] | None = None
        self._callback_mode: Literal["zero", "pos", "kw"] = "zero"

        validated_token = validate_bearer_token(token, label="Snowflake token") if token is not None else None
        validated_url = _normalize_oauth_token_url(oauth_token_url) if oauth_token_url is not None else None
        validated_client_id = (
            _validate_non_empty_field(client_id, field_name="client_id") if client_id is not None else None
        )
        validated_client_secret = (
            _validate_non_empty_field(client_secret, field_name="client_secret") if client_secret is not None else None
        )
        if (validated_client_id is None) != (validated_client_secret is None):
            msg = "Snowflake OAuth client authentication requires both client_id and client_secret"
            raise ImproperConfigurationError(msg)

        env = environ if environ is not None else os.environ
        self._resolve_strategy(
            auth_mode=auth_mode,
            token=validated_token,
            oauth_token_url=validated_url,
            client_id=validated_client_id,
            client_secret=validated_client_secret,
            token_callback=token_callback,
            env=env,
        )

    def __repr__(self) -> str:
        """Return a redacted representation omitting raw tokens and OAuth client secrets."""
        return (
            f"SnowflakeTokenProvider(mode={self._auth_mode!r}, "
            f"oauth_token_url={self._oauth_token_url!r}, is_static={self.is_static()!r})"
        )

    def is_static(self) -> bool:
        """Return ``True`` only when credentials resolved to a static PAT or bearer token."""
        return self._auth_mode == "pat"

    def clear_cache(self) -> None:
        """Discard any cached OAuth or callback token snapshot."""
        with self._lock:
            self._cached_token = None
            self._cached_expires_at = 0.0

    def get_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid Snowflake bearer token, refreshing when expired or forced.

        Args:
            force_refresh: When ``True``, bypass any cached token and obtain a fresh token.

        Returns:
            Validated bearer token string.
        """
        if self._auth_mode == "pat":
            if self._static_token is None:
                msg = "Snowflake static token is not configured"
                raise ImproperConfigurationError(msg)
            return self._static_token

        if self._auth_mode == "callback":
            if self._callback_ttl_s is None:
                return self._invoke_callback(force_refresh)
            with self._lock:
                now = time.time()
                if (
                    not force_refresh
                    and self._cached_token is not None
                    and now + self._expiry_margin_s < self._cached_expires_at
                ):
                    return self._cached_token
                fresh = self._invoke_callback(force_refresh)
                self._cached_token = fresh
                self._cached_expires_at = now + self._callback_ttl_s
                return fresh

        with self._lock:
            now = time.time()
            if (
                not force_refresh
                and self._cached_token is not None
                and now + self._expiry_margin_s < self._cached_expires_at
            ):
                return self._cached_token
            token, expires_at = self._fetch_oauth_token(now)
            self._cached_token = token
            self._cached_expires_at = expires_at
            return token

    def make_callback(self) -> Callable[[bool], str]:
        """Return a ``(force_refresh: bool) -> str`` callback for the native Rust client."""

        def _refresh_callback(force_refresh: bool = False) -> str:
            return self.get_token(force_refresh=force_refresh)

        return _refresh_callback

    def _resolve_strategy(
        self,
        *,
        auth_mode: SnowflakeAuthMode,
        token: str | None,
        oauth_token_url: str | None,
        client_id: str | None,
        client_secret: str | None,
        token_callback: Callable[..., str] | None,
        env: Mapping[str, str],
    ) -> None:
        """Select and bind the active credential source according to ``auth_mode``."""
        if auth_mode == "callback":
            self._bind_callback(token_callback)
            return
        if auth_mode == "pat":
            if token is None:
                msg = "auth_mode='pat' requires a non-empty token"
                raise ImproperConfigurationError(msg)
            self._bind_pat(token)
            return
        if auth_mode == "oauth":
            if oauth_token_url is not None and client_id is not None and client_secret is not None:
                self._bind_oauth(oauth_token_url, client_id, client_secret)
                return
            env_oauth = _extract_env_oauth_credentials(env)
            if env_oauth is not None:
                self._bind_oauth(*env_oauth)
                return
            msg = "auth_mode='oauth' requires oauth_token_url, client_id, and client_secret"
            raise ImproperConfigurationError(msg)
        if auth_mode == "env":
            if not self._try_bind_env(env):
                msg = (
                    "auth_mode='env' requires SNOWFLAKE_TOKEN, SNOWFLAKE_PAT, SNOWFLAKE_OAUTH_TOKEN, "
                    "or SNOWFLAKE_OAUTH_TOKEN_URL with SNOWFLAKE_OAUTH_CLIENT_ID and SNOWFLAKE_OAUTH_CLIENT_SECRET"
                )
                raise ImproperConfigurationError(msg)
            return
        if token_callback is not None:
            self._bind_callback(token_callback)
            return
        if token is not None:
            self._bind_pat(token)
            return
        if oauth_token_url is not None and client_id is not None and client_secret is not None:
            self._bind_oauth(oauth_token_url, client_id, client_secret)
            return
        if self._try_bind_env(env):
            return
        msg = (
            "No Snowflake token credentials found; provide token_callback, token, "
            "OAuth client credentials, or SNOWFLAKE_TOKEN/SNOWFLAKE_PAT"
        )
        raise ImproperConfigurationError(msg)

    def _bind_callback(self, token_callback: Callable[..., str] | None) -> None:
        """Validate and bind a 0-arg or 1-arg external or workload-identity token callback."""
        if token_callback is None or not callable(token_callback):
            msg = "Snowflake callback auth requires a callable token_callback"
            raise ImproperConfigurationError(msg)
        self._callback = token_callback
        self._callback_mode = _detect_callback_mode(token_callback)
        self._auth_mode = "callback"

    def _bind_pat(self, token: str) -> None:
        """Bind a validated static PAT or bearer token."""
        self._static_token = token
        self._auth_mode = "pat"

    def _bind_oauth(self, token_url: str, client_id: str, client_secret: str) -> None:
        """Bind OAuth 2.0 client credentials and verify endpoint transport constraints."""
        parsed = urlsplit(token_url)
        if parsed.scheme.lower() == "http" and not is_loopback_host(parsed.hostname or ""):
            msg = "Snowflake OAuth token exchange requires HTTPS unless targeting a local loopback host"
            raise ImproperConfigurationError(msg)
        self._oauth_token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._auth_mode = "oauth"

    def _try_bind_env(self, env: Mapping[str, str]) -> bool:
        """Attempt to bind a bearer token or OAuth client credentials from ``env``."""
        for env_key in ("SNOWFLAKE_TOKEN", "SNOWFLAKE_PAT", "SNOWFLAKE_OAUTH_TOKEN"):
            if env_key in env:
                env_token = validate_bearer_token(env[env_key], label=env_key)
                self._bind_pat(env_token)
                return True
        env_oauth = _extract_env_oauth_credentials(env)
        if env_oauth is not None:
            self._bind_oauth(*env_oauth)
            return True
        return False

    def _invoke_callback(self, force_refresh: bool) -> str:
        """Invoke the configured user callback and validate the returned bearer token."""
        callback = self._callback
        if callback is None:
            msg = "Snowflake token callback is not configured"
            raise ImproperConfigurationError(msg)
        if self._callback_mode == "zero":
            raw = callback()
        elif self._callback_mode == "kw":
            raw = callback(force_refresh=force_refresh)
        else:
            raw = callback(force_refresh)
        return validate_bearer_token(raw, label="Snowflake token_callback result")

    def _fetch_oauth_token(self, now: float) -> tuple[str, float]:
        """Exchange OAuth client credentials at ``oauth_token_url`` for a bearer token."""
        if self._oauth_token_url is None or self._client_id is None or self._client_secret is None:
            msg = "Snowflake OAuth client credentials are not configured"
            raise ImproperConfigurationError(msg)
        basic_raw = f"{self._client_id}:{self._client_secret}".encode()
        basic_header = f"Basic {base64.b64encode(basic_raw).decode('ascii')}"
        form_fields: dict[str, str] = {"grant_type": "client_credentials"}
        if self._oauth_scope is not None:
            form_fields["scope"] = self._oauth_scope
        body = urlencode(form_fields).encode("utf-8")
        req = urllib.request.Request(
            self._oauth_token_url,
            data=body,
            headers={
                "Authorization": basic_header,
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            method="POST",
        )
        raw_bytes = _send_oauth_request(
            req,
            timeout_s=self._oauth_timeout_s,
            ca_pem=self._ca_pem,
            bypass_proxy=is_loopback_host(urlsplit(self._oauth_token_url).hostname or ""),
        )
        return _parse_oauth_response(raw_bytes, now=now)


def validate_bearer_token(raw: Any, *, label: str = "Snowflake token") -> str:
    """Validate that ``raw`` is a non-empty bearer token free of CR, LF, and NUL characters."""
    if not isinstance(raw, str):
        msg = f"{label} must be a string, got {type(raw).__name__}"
        raise ImproperConfigurationError(msg)
    if "\r" in raw or "\n" in raw or "\x00" in raw:
        msg = f"{label} must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{label} must not be empty or whitespace-only"
        raise ImproperConfigurationError(msg)
    return cleaned


_MAX_OAUTH_RESPONSE_BYTES: Final[int] = 1024 * 1024


class _RefuseOAuthRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Redirect handler that refuses HTTP redirects on OAuth token requests."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: "IO[bytes]",
        code: int,
        msg: str,
        headers: "HTTPMessage",
        newurl: str,
    ) -> urllib.request.Request | None:
        """Reject any redirect so HTTP Basic credentials never reach a second host."""
        fp.close()
        err = f"Snowflake OAuth token endpoint answered with HTTP {code} redirect; redirects are not permitted"
        raise OperationalError(err)


def _normalize_oauth_token_url(raw_url: str) -> str:
    """Validate and normalize an OAuth 2.0 token endpoint URL."""
    if "\r" in raw_url or "\n" in raw_url or "\x00" in raw_url:
        msg = "Snowflake oauth_token_url must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw_url.strip()
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        msg = f"Invalid Snowflake oauth_token_url {raw_url!r}: expected an http(s) URL"
        raise ImproperConfigurationError(msg)
    return cleaned


def _validate_positive_number(value: float, *, field_name: str) -> float:
    """Validate that a numeric timeout or TTL setting is finite and strictly positive."""
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        msg = f"{field_name} must be a finite positive number, got {value!r}"
        raise ImproperConfigurationError(msg)
    return float(value)


def _validate_non_negative_number(value: float, *, field_name: str) -> float:
    """Validate that a numeric margin setting is finite and non-negative."""
    if isinstance(value, bool) or not math.isfinite(value) or value < 0:
        msg = f"{field_name} must be a finite non-negative number, got {value!r}"
        raise ImproperConfigurationError(msg)
    return float(value)


def _validate_non_empty_field(raw: str, *, field_name: str) -> str:
    """Validate that a string setting is non-empty and free of CR, LF, and NUL characters."""
    if "\r" in raw or "\n" in raw or "\x00" in raw:
        msg = f"{field_name} must not contain CR, LF, or NUL characters"
        raise ImproperConfigurationError(msg)
    cleaned = raw.strip()
    if not cleaned:
        msg = f"{field_name} must not be empty or whitespace-only"
        raise ImproperConfigurationError(msg)
    return cleaned


def _detect_callback_mode(callback: Callable[..., str]) -> Literal["zero", "pos", "kw"]:
    """Inspect ``callback`` signature once to determine 0-arg vs 1-arg ``force_refresh`` dispatch."""
    sig = inspect.signature(callback)
    params = list(sig.parameters.values())
    if not params:
        return "zero"
    for param in params:
        if param.kind in {
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.VAR_POSITIONAL,
        }:
            return "pos"
    force_param = sig.parameters.get("force_refresh")
    if force_param is not None and force_param.kind == inspect.Parameter.KEYWORD_ONLY:
        return "kw"
    msg = "Snowflake token_callback must accept either 0 arguments or 1 force_refresh argument"
    raise ImproperConfigurationError(msg)


def _extract_env_oauth_credentials(env: Mapping[str, str]) -> tuple[str, str, str] | None:
    """Extract and validate Snowflake OAuth client-credentials environment variables."""
    has_url = "SNOWFLAKE_OAUTH_TOKEN_URL" in env
    has_id = "SNOWFLAKE_OAUTH_CLIENT_ID" in env
    has_secret = "SNOWFLAKE_OAUTH_CLIENT_SECRET" in env
    if not (has_url or has_id or has_secret):
        return None
    if not (has_url and has_id and has_secret):
        msg = (
            "SNOWFLAKE_OAUTH_TOKEN_URL, SNOWFLAKE_OAUTH_CLIENT_ID, and "
            "SNOWFLAKE_OAUTH_CLIENT_SECRET must all be set together for OAuth"
        )
        raise ImproperConfigurationError(msg)
    token_url = _normalize_oauth_token_url(env["SNOWFLAKE_OAUTH_TOKEN_URL"])
    client_id = _validate_non_empty_field(env["SNOWFLAKE_OAUTH_CLIENT_ID"], field_name="SNOWFLAKE_OAUTH_CLIENT_ID")
    client_secret = _validate_non_empty_field(
        env["SNOWFLAKE_OAUTH_CLIENT_SECRET"],
        field_name="SNOWFLAKE_OAUTH_CLIENT_SECRET",
    )
    return token_url, client_id, client_secret


def _build_ssl_context(ca_pem: bytes) -> ssl.SSLContext:
    """Create a default TLS context trusting ``ca_pem`` root certificates."""
    try:
        pem_text = ca_pem.decode("utf-8")
        return ssl.create_default_context(cadata=pem_text)
    except (UnicodeDecodeError, ssl.SSLError, ValueError) as exc:
        msg = "Invalid Snowflake ca_pem certificate bundle"
        raise ImproperConfigurationError(msg) from exc


def _send_oauth_request(
    req: urllib.request.Request,
    *,
    timeout_s: float,
    ca_pem: bytes | None,
    bypass_proxy: bool,
) -> bytes:
    """Send the OAuth token POST request with redirect refusal, optional custom CA, and a 1 MiB cap."""
    handlers: list[urllib.request.BaseHandler] = [_RefuseOAuthRedirectHandler()]
    if bypass_proxy:
        handlers.append(urllib.request.ProxyHandler({}))
    if ca_pem is not None:
        handlers.append(urllib.request.HTTPSHandler(context=_build_ssl_context(ca_pem)))
    opener = urllib.request.build_opener(*handlers)
    try:
        with opener.open(req, timeout=timeout_s) as resp:
            raw_bytes = bytes(resp.read(_MAX_OAUTH_RESPONSE_BYTES + 1))
    except urllib.error.HTTPError as exc:
        msg = f"Snowflake OAuth token endpoint returned HTTP {exc.code}"
        raise OperationalError(msg) from exc
    except (urllib.error.URLError, OSError) as exc:
        msg = f"Snowflake OAuth token request failed: {type(exc).__name__}"
        raise OperationalError(msg) from exc
    if len(raw_bytes) > _MAX_OAUTH_RESPONSE_BYTES:
        msg = f"Snowflake OAuth token response exceeded {_MAX_OAUTH_RESPONSE_BYTES} bytes"
        raise OperationalError(msg)
    return raw_bytes


def _parse_oauth_response(raw_bytes: bytes, *, now: float) -> tuple[str, float]:
    """Parse ``access_token`` and ``expires_in`` from a Snowflake OAuth token JSON response."""
    try:
        decoded = decode_json(raw_bytes)
    except (msgspec.DecodeError, ValueError, TypeError) as exc:
        msg = "Malformed JSON from Snowflake OAuth token endpoint"
        raise OperationalError(msg) from exc
    if not isinstance(decoded, Mapping):
        msg = "Snowflake OAuth token response must be a JSON object"
        raise OperationalError(msg)
    token = validate_bearer_token(decoded.get("access_token"), label="Snowflake OAuth access_token")
    raw_expires_in = decoded.get("expires_in")
    ttl = DEFAULT_FALLBACK_TTL_SECONDS if raw_expires_in is None else _parse_expires_in(raw_expires_in)
    return token, now + ttl


def _parse_expires_in(raw: Any) -> float:
    """Parse a positive finite ``expires_in`` TTL in seconds."""
    if isinstance(raw, bool):
        msg = "Snowflake OAuth response field 'expires_in' must be numeric"
        raise OperationalError(msg)
    if isinstance(raw, int | float):
        ttl = float(raw)
    elif isinstance(raw, str):
        try:
            ttl = float(raw.strip())
        except ValueError as exc:
            msg = "Snowflake OAuth response field 'expires_in' must be numeric"
            raise OperationalError(msg) from exc
    else:
        msg = "Snowflake OAuth response field 'expires_in' must be numeric"
        raise OperationalError(msg)
    if not math.isfinite(ttl) or ttl <= 0:
        msg = "Snowflake OAuth response field 'expires_in' must be finite and positive"
        raise OperationalError(msg)
    return ttl
