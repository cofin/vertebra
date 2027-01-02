"""Internal ORDS HTTP transport, auth providers, error formatting, and path encoding helpers."""

import asyncio
import base64
import math
import re
import threading
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping
from inspect import isawaitable
from typing import Any, Protocol

import msgspec

from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json, encode_json

__all__ = (
    "DefaultAsyncHttpORDSTransport",
    "ORDSAuthProvider",
    "ORDSBearerAuth",
    "ORDSCustomHeaderAuth",
    "ORDSError",
    "ORDSOAuth2ClientCredentialsAuth",
    "ORDSTransportProtocol",
    "build_ords_error",
    "decode_error_or_json_payload",
    "encode_path_segment",
    "encode_qbe_param",
    "get_auth_headers_and_gen",
    "merge_headers_ci",
    "notify_unauthorized",
    "resolve_transport",
    "send_with_auth_retry",
    "validate_header_name",
    "validate_header_value",
    "validate_headers_mapping",
)

_HEADER_NAME_RE = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")


class ORDSError(Exception):
    """Structured error raised when an Oracle ORDS HTTP request returns a non-2xx status."""

    def __init__(
        self,
        *,
        status_code: int,
        method: str,
        url: str,
        payload: dict[str, Any] | list[Any] | str | None = None,
        headers: Mapping[str, str] | None = None,
        error_code: str | None = None,
    ) -> None:
        """Initialize an ``ORDSError`` with sanitized message and full structured HTTP context."""
        resolved_code = error_code if error_code is not None else _extract_ords_error_code(payload)
        suffix = f" ({resolved_code})" if resolved_code else ""
        super().__init__(f"ORDS {method.upper()} returned HTTP {status_code}{suffix}")
        self.status_code = int(status_code)
        self.method = method.upper()
        self.url = url
        self.payload = payload
        self.headers = dict(headers) if headers is not None else {}
        self.error_code = resolved_code


class ORDSAuthProvider(Protocol):
    """Pluggable outbound authentication provider for Oracle ORDS HTTP requests."""

    async def get_headers(self) -> dict[str, str]:
        """Return HTTP headers authenticating an outbound ORDS request."""
        ...

    async def on_unauthorized(self) -> bool:
        """Handle an HTTP 401 response and return ``True`` if a refreshed credential warrants one retry."""
        ...


class ORDSBearerAuth:
    """Static or dynamic ``Authorization: Bearer <token>`` provider for ORDS clients."""

    __slots__ = ("_token",)

    def __init__(self, token: str | Callable[[], str | Awaitable[str]]) -> None:
        """Initialize Bearer auth with a non-blank token string or sync/async token provider."""
        if isinstance(token, str):
            validate_header_value(token, "Bearer token")
            self._token: str | Callable[[], str | Awaitable[str]] = token.strip()
        elif callable(token):
            self._token = token
        else:
            raise TypeError("token must be a non-blank string or callable")

    async def get_headers(self) -> dict[str, str]:
        """Return the validated ``Authorization: Bearer ...`` header."""
        if isinstance(self._token, str):
            resolved = self._token
        else:
            raw = self._token()
            resolved = await raw if isawaitable(raw) else raw
            validate_header_value(resolved, "Bearer token")
            resolved = resolved.strip()
        return {"Authorization": f"Bearer {resolved}"}

    async def on_unauthorized(self) -> bool:
        """Static Bearer tokens cannot be refreshed automatically."""
        return False


class ORDSCustomHeaderAuth:
    """Injects validated static custom headers (such as API keys or proxy identity headers) into ORDS calls."""

    __slots__ = ("_headers",)

    def __init__(self, headers: Mapping[str, str]) -> None:
        """Initialize custom header auth after rejecting empty or CR/LF-containing names or values."""
        if not headers:
            raise ValueError("ORDSCustomHeaderAuth requires at least one header")
        validated: dict[str, str] = {}
        for name, value in headers.items():
            validate_header_name(name)
            validate_header_value(value, f"header {name!r}")
            validated[name.strip()] = value.strip()
        self._headers = validated

    async def get_headers(self) -> dict[str, str]:
        """Return a copy of the configured custom authentication headers."""
        return dict(self._headers)

    async def on_unauthorized(self) -> bool:
        """Static custom headers do not auto-refresh on 401."""
        return False


class ORDSOAuth2ClientCredentialsAuth:
    """RFC 6749 OAuth2 client-credentials auth provider with single-flight caching and 401 retry."""

    __slots__ = (
        "_access_token",
        "_client_lock",
        "_client_secret",
        "_clock",
        "_closed",
        "_expires_at",
        "_expiry_leeway_seconds",
        "_http_client",
        "_lock",
        "_owned_http_client",
        "_scope",
        "_token_generation",
        "_token_url",
        "client_id",
    )

    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        *,
        scope: str | None = None,
        http_client: AsyncHttpRequester | None = None,
        expiry_leeway_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Initialize OAuth2 client-credentials token exchange for Oracle ORDS."""
        if not token_url or not token_url.strip():
            raise ValueError("token_url must not be blank")
        if not client_id or not client_id.strip():
            raise ValueError("client_id must not be blank")
        if not client_secret or not client_secret.strip():
            raise ValueError("client_secret must not be blank")
        raw_leeway: Any = expiry_leeway_seconds
        if (
            isinstance(raw_leeway, bool)
            or not isinstance(raw_leeway, (int, float))
            or not math.isfinite(raw_leeway)
            or raw_leeway < 0.0
        ):
            raise ValueError("expiry_leeway_seconds must be a finite non-negative number")
        self._token_url = token_url.strip()
        self.client_id = client_id.strip()
        self._client_secret = client_secret
        self._scope = scope.strip() if scope and scope.strip() else None
        self._http_client: AsyncHttpRequester | None = http_client
        self._owned_http_client: AsyncHttpClient | None = None
        self._client_lock = threading.Lock()
        self._closed = False
        self._expiry_leeway_seconds = float(expiry_leeway_seconds)
        self._clock = clock
        self._lock = asyncio.Lock()
        self._access_token: str | None = None
        self._expires_at: float = 0.0
        self._token_generation: int = 0

    async def get_headers(self) -> dict[str, str]:
        """Return ``Authorization: Bearer <access_token>``, fetching or refreshing under one lock as needed."""
        headers, _ = await self._get_headers_with_generation()
        return headers

    async def on_unauthorized(self, *, failed_generation: int | None = None) -> bool:
        """Invalidate the cached OAuth2 token once per generation, fetch a fresh token, and signal one retry."""
        if self._closed:
            raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
        async with self._lock:
            if self._closed:
                raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
            if (
                failed_generation is not None
                and self._token_generation != failed_generation
                and self._access_token is not None
                and self._clock() < (self._expires_at - self._expiry_leeway_seconds)
            ):
                return True
            self._access_token = None
            self._expires_at = 0.0
            await self._fetch_token_locked()
            return self._access_token is not None

    async def aclose(self) -> None:
        """Close any internally created ``AsyncHttpClient`` and prevent further requests."""
        with self._client_lock:
            if self._closed:
                return
            self._closed = True
            owned = self._owned_http_client
        if owned is not None and not owned.closed:
            owned.close()

    async def _get_headers_with_generation(self) -> tuple[dict[str, str], int]:
        if self._closed:
            raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
        now = self._clock()
        token = self._access_token
        gen = self._token_generation
        if token is not None and now < (self._expires_at - self._expiry_leeway_seconds):
            return {"Authorization": f"Bearer {token}"}, gen
        async with self._lock:
            if self._closed:
                raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
            now = self._clock()
            if self._access_token is None or now >= (self._expires_at - self._expiry_leeway_seconds):
                await self._fetch_token_locked()
            token = self._access_token
            if token is None:
                raise ORDSError(status_code=401, method="POST", url=self._token_url)
            return {"Authorization": f"Bearer {token}"}, self._token_generation

    async def _fetch_token_locked(self) -> None:
        client = self._get_http_client()
        encoded_id = urllib.parse.quote(self.client_id, safe="")
        encoded_secret = urllib.parse.quote(self._client_secret, safe="")
        raw_creds = f"{encoded_id}:{encoded_secret}".encode("ascii")
        basic = base64.b64encode(raw_creds).decode("ascii")
        form_fields: dict[str, str] = {"grant_type": "client_credentials"}
        if self._scope is not None:
            form_fields["scope"] = self._scope
        body = urllib.parse.urlencode(form_fields).encode("ascii")
        resp = await client.request(
            "POST",
            self._token_url,
            headers={
                "Authorization": f"Basic {basic}",
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            body=body,
        )
        status = int(resp.status)
        resp_headers = dict(resp.headers)
        raw_content = bytes(resp.content)
        if not 200 <= status < 300:
            raise build_ords_error("POST", self._token_url, status, resp_headers, raw_content)
        decoded = decode_error_or_json_payload(raw_content)
        if not isinstance(decoded, dict):
            raise ORDSError(
                status_code=status,
                method="POST",
                url=self._token_url,
                payload=decoded,
                headers=resp_headers,
            )
        raw_token = decoded.get("access_token")
        if not isinstance(raw_token, str) or not raw_token.strip():
            raise ORDSError(
                status_code=status,
                method="POST",
                url=self._token_url,
                payload=decoded,
                headers=resp_headers,
            )
        validate_header_value(raw_token, "OAuth2 access_token")
        raw_expires = decoded.get("expires_in", 3600)
        expires_in = (
            float(raw_expires)
            if isinstance(raw_expires, (int, float))
            and not isinstance(raw_expires, bool)
            and math.isfinite(raw_expires)
            and raw_expires > 0
            else 3600.0
        )
        self._access_token = raw_token.strip()
        self._expires_at = self._clock() + expires_in
        self._token_generation += 1

    def _get_http_client(self) -> AsyncHttpRequester:
        if self._closed:
            raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
        client = self._http_client
        if client is None:
            with self._client_lock:
                if self._closed:
                    raise RuntimeError("ORDSOAuth2ClientCredentialsAuth is closed")
                client = self._http_client
                if client is None:
                    owned = AsyncHttpClient(follow_redirects=False)
                    self._http_client = owned
                    self._owned_http_client = owned
                    client = owned
        return client


class ORDSTransportProtocol(Protocol):
    """Protocol for sending HTTP requests to an Oracle REST Data Services (ORDS) endpoint."""

    async def send_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch HTTP request and return ``(status_code, headers, body_bytes)``."""
        ...


class DefaultAsyncHttpORDSTransport:
    """Default ORDS HTTP transport backed by ``AsyncHttpRequester``."""

    __slots__ = ("_client", "_client_lock", "_closed", "_owns_client", "_timeout_s")

    def __init__(self, client: AsyncHttpRequester | None = None, *, timeout_s: float = 30.0) -> None:
        self._client: AsyncHttpRequester | None = client
        self._client_lock = threading.Lock()
        self._owns_client = client is None
        self._closed = False
        self._timeout_s = timeout_s

    async def send_request(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None = None
    ) -> tuple[int, dict[str, str], bytes]:
        """Dispatch an ORDS HTTP request via ``AsyncHttpRequester``."""
        if self._closed:
            raise RuntimeError("ORDS HTTP transport is closed")
        client = self._client
        if client is None:
            with self._client_lock:
                if self._closed:
                    raise RuntimeError("ORDS HTTP transport is closed")
                client = self._client
                if client is None:
                    client = AsyncHttpClient(follow_redirects=False)
                    self._client = client
        resp = await client.request(method, url, headers=headers, body=body, timeout_s=self._timeout_s)
        return (int(resp.status), dict(resp.headers), bytes(resp.content))

    def close(self) -> None:
        """Close the internally created ``AsyncHttpClient`` if owned."""
        with self._client_lock:
            if not self._owns_client or self._closed:
                return
            self._closed = True
            client = self._client
        if client is not None:
            close_fn = getattr(client, "close", None)
            if callable(close_fn) and not getattr(client, "closed", False):
                close_fn()


def resolve_transport(
    transport: ORDSTransportProtocol | None,
    http_client: AsyncHttpRequester | None,
) -> tuple[ORDSTransportProtocol, DefaultAsyncHttpORDSTransport | None]:
    if transport is not None:
        return transport, None
    created = DefaultAsyncHttpORDSTransport(client=http_client)
    return created, created


def validate_header_name(name: str) -> None:
    raw: Any = name
    if not isinstance(raw, str) or not _HEADER_NAME_RE.match(raw):
        raise ValueError(f"Invalid HTTP header name: {name!r}")


def validate_header_value(value: str, label: str) -> None:
    raw: Any = value
    if not isinstance(raw, str) or not raw.strip() or "\r" in raw or "\n" in raw or "\x00" in raw:
        raise ValueError(f"Invalid {label}: must be non-blank and free of CR/LF/NUL")


def validate_headers_mapping(headers: Mapping[str, str] | None) -> dict[str, str]:
    if not headers:
        return {}
    validated: dict[str, str] = {}
    for name, value in headers.items():
        validate_header_name(name)
        validate_header_value(value, f"header {name!r}")
        validated[name] = value.strip()
    return validated


def merge_headers_ci(*layers: Mapping[str, str]) -> dict[str, str]:
    canonical: dict[str, tuple[str, str]] = {}
    for layer in layers:
        for key, value in layer.items():
            canonical[key.lower()] = (key, value)
    return dict(canonical.values())


async def get_auth_headers_and_gen(auth_provider: ORDSAuthProvider) -> tuple[dict[str, str], int | None]:
    if isinstance(auth_provider, ORDSOAuth2ClientCredentialsAuth):
        headers, gen = await auth_provider._get_headers_with_generation()
        return headers, gen
    return await auth_provider.get_headers(), None


async def notify_unauthorized(auth_provider: ORDSAuthProvider, failed_generation: int | None) -> bool:
    if isinstance(auth_provider, ORDSOAuth2ClientCredentialsAuth):
        return await auth_provider.on_unauthorized(failed_generation=failed_generation)
    return await auth_provider.on_unauthorized()


def _extract_ords_error_code(payload: Any) -> str | None:
    if not isinstance(payload, Mapping):
        return None
    for key in ("code", "o:errorCode"):
        raw = payload.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def decode_error_or_json_payload(raw_bytes: bytes) -> dict[str, Any] | list[Any] | str | None:
    if not raw_bytes:
        return None
    try:
        decoded = decode_json(raw_bytes)
    except (msgspec.DecodeError, ValueError):
        return raw_bytes.decode("utf-8", errors="replace")
    if isinstance(decoded, (dict, list)):
        return decoded
    return str(decoded)


def build_ords_error(
    method: str,
    url: str,
    status: int,
    headers: Mapping[str, str],
    raw_body: bytes,
) -> ORDSError:
    payload = decode_error_or_json_payload(raw_body)
    return ORDSError(
        status_code=status,
        method=method,
        url=url,
        payload=payload,
        headers=headers,
    )


async def send_with_auth_retry(
    transport: ORDSTransportProtocol,
    method: str,
    url: str,
    base_headers: Mapping[str, str],
    *,
    body: bytes | None = None,
    auth_provider: ORDSAuthProvider | None = None,
) -> tuple[dict[str, str], bytes]:
    for attempt in range(2):
        failed_gen: int | None = None
        if auth_provider is not None:
            auth_headers, failed_gen = await get_auth_headers_and_gen(auth_provider)
            headers = merge_headers_ci(base_headers, auth_headers)
        else:
            headers = merge_headers_ci(base_headers)
        status, resp_headers, resp_body = await transport.send_request(method, url, headers, body=body)
        if (
            status == 401
            and attempt == 0
            and auth_provider is not None
            and await notify_unauthorized(auth_provider, failed_gen)
        ):
            continue
        if not 200 <= status < 300:
            raise build_ords_error(method, url, status, resp_headers, resp_body)
        return resp_headers, resp_body
    raise ORDSError(status_code=401, method=method, url=url)


def encode_path_segment(value: Any, *, name: str) -> str:
    if value is None or isinstance(value, bool):
        raise ValueError(f"ORDS path parameter {name!r} must be a non-empty value")
    raw = str(value)
    if not raw or raw in (".", ".."):
        raise ValueError(f"Invalid ORDS path segment for {name!r}")
    return urllib.parse.quote(raw, safe="", encoding="utf-8")


def encode_qbe_param(q: Mapping[str, Any] | str) -> str:
    return q if isinstance(q, str) else encode_json(dict(q))
