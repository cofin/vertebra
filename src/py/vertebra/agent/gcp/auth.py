"""Google Cloud identity auth provider and shared no-redirect JSON HTTP transport."""

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any
from urllib.parse import urlsplit

import msgspec

from vertebra._vertebra import (
    AsyncGcpIdTokenCache,
    AsyncGcpTokenCache,
    SyncGcpIdTokenCache,
    SyncGcpTokenCache,
)
from vertebra.agent.core.validation import is_googleapis_https_url, require_positive_finite
from vertebra.typing import VertebraError
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes
from vertebra.utils.validation import contains_control_or_whitespace

__all__ = (
    "GcpAgentIdentityAuthProvider",
    "GcpHookError",
    "_GcpJsonTransport",
    "_validate_resource_segment",
)

_LOGGER = logging.getLogger(__name__)
_DEFAULT_SCOPE = "https://www.googleapis.com/auth/cloud-platform"


class GcpHookError(VertebraError):
    """Error raised when a Google Cloud enterprise hook request or auth check fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        service: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code: int | None = status_code
        self.service: str | None = service


def _validate_resource_segment(value: str, name: str) -> str:
    """Validate a single non-empty GCP resource path segment without traversal characters."""
    cleaned = value.strip()
    if (
        not cleaned
        or cleaned == "."
        or contains_control_or_whitespace(cleaned)
        or "/" in cleaned
        or "\\" in cleaned
        or ".." in cleaned
        or "?" in cleaned
        or "#" in cleaned
    ):
        msg = f"{name} must be a non-empty resource segment without '/', '..', or whitespace"
        raise ValueError(msg)
    return cleaned


def _validate_id_token_destination(audience: str, target_url: str) -> None:
    """Ensure ``target_url`` is a valid destination matching URL-shaped OIDC ``audience``."""
    if not target_url or contains_control_or_whitespace(target_url):
        msg = "target_url must be a valid URL without control characters or whitespace"
        raise ValueError(msg)
    try:
        target_parsed = urlsplit(target_url)
        aud_parsed = urlsplit(audience)
    except ValueError as exc:
        msg = "Invalid target_url or audience URL"
        raise ValueError(msg) from exc
    if not target_parsed.scheme or not target_parsed.netloc:
        msg = "target_url must include scheme and host"
        raise ValueError(msg)
    if aud_parsed.scheme and aud_parsed.netloc:
        target_scheme = target_parsed.scheme.lower()
        aud_scheme = aud_parsed.scheme.lower()
        target_host = (target_parsed.hostname or "").lower()
        aud_host = (aud_parsed.hostname or "").lower()
        target_port = target_parsed.port
        if target_port is None:
            target_port = 443 if target_scheme == "https" else 80 if target_scheme == "http" else None
        aud_port = aud_parsed.port
        if aud_port is None:
            aud_port = 443 if aud_scheme == "https" else 80 if aud_scheme == "http" else None
        if target_scheme != aud_scheme or target_host != aud_host or target_port != aud_port:
            msg = "target_url destination does not match ID token audience"
            raise ValueError(msg)
        if aud_parsed.path and aud_parsed.path != "/":
            aud_prefix = aud_parsed.path.rstrip("/")
            target_path = target_parsed.path or "/"
            if target_path != aud_prefix and not target_path.startswith(f"{aud_prefix}/"):
                msg = "target_url path does not match ID token audience"
                raise ValueError(msg)


class GcpAgentIdentityAuthProvider:
    """OAuth2 bearer and OIDC ID token header provider backed by native GCP token caches."""

    def __init__(
        self,
        *,
        token_cache: Any = None,
        id_token_cache: Any = None,
        scopes: Sequence[str] = (_DEFAULT_SCOPE,),
        quota_project_id: str | None = None,
        allow_ambient_adc: bool = True,
        options: Mapping[str, str] | None = None,
    ) -> None:
        normalized_token_cache: Any = (
            token_cache.to_async() if isinstance(token_cache, SyncGcpTokenCache) else token_cache
        )
        normalized_id_cache: Any = (
            id_token_cache.to_async() if isinstance(id_token_cache, SyncGcpIdTokenCache) else id_token_cache
        )
        cleaned_quota = quota_project_id.strip() if quota_project_id is not None else None
        self.scopes: tuple[str, ...] = tuple(scopes)
        self.quota_project_id: str | None = cleaned_quota or None
        self.allow_ambient_adc: bool = allow_ambient_adc
        self._options: dict[str, str] | None = dict(options) if options is not None else None
        self._token_cache: Any = normalized_token_cache
        self._id_token_cache: Any = normalized_id_cache
        self._injected_token_cache: bool = normalized_token_cache is not None
        self._uses_ambient_adc: bool = (not self._injected_token_cache) and bool(allow_ambient_adc)

    @property
    def uses_ambient_adc(self) -> bool:
        """Return True when ambient Google Cloud ADC credentials may be used."""
        return self._uses_ambient_adc

    def _ensure_token_cache(self) -> Any:
        if self._token_cache is None:
            self._token_cache = AsyncGcpTokenCache(
                self._options,
                list(self.scopes),
                allow_ambient_adc=self.allow_ambient_adc,
            )
        return self._token_cache

    def _ensure_id_token_cache(self) -> Any:
        if self._id_token_cache is None:
            self._id_token_cache = AsyncGcpIdTokenCache(
                self._options,
                allow_ambient_adc=self.allow_ambient_adc,
            )
        return self._id_token_cache

    async def get_headers(
        self,
        *,
        audience: str | None = None,
        target_url: str | None = None,
        force_refresh: bool = False,
    ) -> dict[str, str]:
        """Resolve Authorization and optional ``x-goog-user-project`` headers."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience or contains_control_or_whitespace(cleaned_audience):
                msg = "ID token audience must be a non-empty string without whitespace"
                raise ValueError(msg)
            if target_url is not None:
                _validate_id_token_destination(cleaned_audience, target_url)
            id_cache = self._ensure_id_token_cache()
            id_snap = await id_cache.get_token(cleaned_audience, force_refresh=force_refresh)
            headers: dict[str, str] = {"Authorization": f"Bearer {id_snap.id_token}"}
            if self.quota_project_id:
                headers["x-goog-user-project"] = self.quota_project_id
            return headers

        if self._uses_ambient_adc and (not target_url or not is_googleapis_https_url(target_url)):
            msg = "Ambient Google Cloud ADC credentials require an https://*.googleapis.com target_url"
            raise ValueError(msg)

        cache = self._ensure_token_cache()
        snap = await cache.get_token(force_refresh=force_refresh)
        headers = {"Authorization": f"Bearer {snap.access_token}"}
        quota_project = self.quota_project_id or getattr(snap, "quota_project_id", None)
        if isinstance(quota_project, str) and quota_project.strip():
            headers["x-goog-user-project"] = quota_project.strip()
        return headers

    def invalidate(self, generation: int, *, audience: str | None = None) -> None:
        """Invalidate a cached OAuth or OIDC token generation."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience:
                msg = "audience must not be empty"
                raise ValueError(msg)
            if self._id_token_cache is not None:
                self._id_token_cache.invalidate(cleaned_audience, generation)
            return
        if self._token_cache is not None:
            self._token_cache.invalidate(generation)

    def auth_header_provider(
        self,
        *,
        audience: str | None = None,
        target_url: str | None = None,
    ) -> Callable[[], Awaitable[dict[str, str]]]:
        """Return a zero-argument async header factory for outbound A2A, MCP, or tool calls."""
        if audience is not None:
            cleaned_audience = audience.strip()
            if not cleaned_audience or contains_control_or_whitespace(cleaned_audience):
                msg = "ID token audience must be a non-empty string without whitespace"
                raise ValueError(msg)
            if target_url is not None:
                _validate_id_token_destination(cleaned_audience, target_url)

        async def _provide() -> dict[str, str]:
            return await self.get_headers(audience=audience, target_url=target_url)

        return _provide


def _extract_safe_error_detail(content: bytes) -> str:
    """Extract a concise API error message without echoing request credentials."""
    if not content:
        return ""
    try:
        decoded = decode_json(content)
    except (msgspec.DecodeError, ValueError, TypeError):
        return ""
    if isinstance(decoded, Mapping):
        err = decoded.get("error")
        if isinstance(err, Mapping):
            detail = err.get("message")
            if isinstance(detail, str) and detail.strip():
                return detail.strip()[:240]
        detail = decoded.get("message")
        if isinstance(detail, str) and detail.strip():
            return detail.strip()[:240]
    return ""


class _GcpJsonTransport:
    """Shared pooled JSON HTTP transport enforcing no redirects, host guards, and 401 refresh."""

    __slots__ = ("_auth_provider", "_client", "_owns_client", "_timeout_s", "_uses_ambient_adc")

    def __init__(
        self,
        *,
        auth_provider: GcpAgentIdentityAuthProvider | None = None,
        http_client: AsyncHttpClient | AsyncHttpRequester | None = None,
        timeout_s: float = 30.0,
    ) -> None:
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        if http_client is not None and (
            (isinstance(http_client, AsyncHttpClient) and http_client.follow_redirects)
            or getattr(http_client, "follow_redirects", False)
        ):
            msg = "Google Cloud hooks require an HTTP client with follow_redirects=False"
            raise ValueError(msg)
        resolved_auth = auth_provider if auth_provider is not None else GcpAgentIdentityAuthProvider()
        self._auth_provider: GcpAgentIdentityAuthProvider = resolved_auth
        self._uses_ambient_adc: bool = resolved_auth.uses_ambient_adc
        self._client: AsyncHttpClient | AsyncHttpRequester | None = http_client
        self._owns_client: bool = http_client is None
        self._timeout_s: float = validated_timeout

    def _ensure_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        if self._client is None:
            self._client = AsyncHttpClient(follow_redirects=False, timeout_s=self._timeout_s)
        return self._client

    async def post_json(
        self,
        url: str,
        payload: Mapping[str, Any],
        *,
        service: str,
    ) -> dict[str, Any]:
        """POST JSON to ``url`` with ambient host checks, one 401 refresh retry, and JSON validation."""
        if self._uses_ambient_adc and not is_googleapis_https_url(url):
            msg = f"Ambient Google Cloud ADC credentials cannot be sent outside https://*.googleapis.com ({service})"
            raise GcpHookError(msg, service=service)

        body = encode_json_bytes(payload)
        client = self._ensure_client()
        refreshed = False

        while True:
            try:
                auth_headers = await self._auth_provider.get_headers(target_url=url, force_refresh=refreshed)
            except ValueError as exc:
                raise GcpHookError(str(exc), service=service) from exc
            request_headers = {"Content-Type": "application/json", **auth_headers}
            try:
                response = await client.request(
                    "POST",
                    url,
                    headers=request_headers,
                    body=body,
                    timeout_s=self._timeout_s,
                )
            except HttpClientError as exc:
                msg = f"{service} request failed: {exc}"
                raise GcpHookError(msg, service=service) from exc

            if response.status == 401 and not refreshed:
                refreshed = True
                continue

            if response.status < 200 or response.status >= 300:
                detail = _extract_safe_error_detail(response.content)
                suffix = f": {detail}" if detail else ""
                msg = f"{service} request failed with HTTP {response.status}{suffix}"
                raise GcpHookError(msg, status_code=response.status, service=service)

            try:
                decoded = decode_json(response.content)
            except (msgspec.DecodeError, ValueError, TypeError) as exc:
                msg = f"{service} returned invalid JSON response"
                raise GcpHookError(msg, status_code=response.status, service=service) from exc

            if not isinstance(decoded, dict):
                msg = f"{service} response must be a JSON object"
                raise GcpHookError(msg, status_code=response.status, service=service)
            return decoded

    async def aclose(self) -> None:
        """Close an internally owned ``AsyncHttpClient`` while leaving injected clients open."""
        if self._client is not None and self._owns_client:
            client, self._client = self._client, None
            if isinstance(client, AsyncHttpClient):
                client.close()
