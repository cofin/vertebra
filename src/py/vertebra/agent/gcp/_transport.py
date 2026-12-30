"""Internal pooled JSON transport and resource segment validation for Google Cloud adapters."""

from collections.abc import Mapping
from threading import Lock
from typing import Any

import msgspec

from vertebra.agent.core.validation import is_googleapis_https_url, require_positive_finite
from vertebra.agent.gcp.auth import GCPAgentIdentityAuthProvider, GCPHookError
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes

__all__ = ("GcpJsonTransport",)


class GcpJsonTransport:
    """Shared pooled JSON HTTP transport enforcing no redirects, host guards, and 401 refresh."""

    __slots__ = ("_auth_provider", "_client", "_lock", "_owns_client", "_timeout_s", "_uses_ambient_adc")

    def __init__(
        self,
        *,
        auth_provider: GCPAgentIdentityAuthProvider | None = None,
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
        resolved_auth = auth_provider if auth_provider is not None else GCPAgentIdentityAuthProvider()
        self._auth_provider: GCPAgentIdentityAuthProvider = resolved_auth
        self._uses_ambient_adc: bool = resolved_auth.uses_ambient_adc
        self._client: AsyncHttpClient | AsyncHttpRequester | None = http_client
        self._lock = Lock()
        self._owns_client: bool = http_client is None
        self._timeout_s: float = validated_timeout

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
            raise GCPHookError(msg, service=service)

        body = encode_json_bytes(payload)
        client = self._ensure_client()
        refreshed = False

        while True:
            try:
                auth_headers = await self._auth_provider.get_headers(target_url=url, force_refresh=refreshed)
            except ValueError as exc:
                raise GCPHookError(str(exc), service=service) from exc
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
                raise GCPHookError(msg, service=service) from exc

            if response.status == 401 and not refreshed:
                refreshed = True
                continue

            if response.status < 200 or response.status >= 300:
                detail = _extract_safe_error_detail(response.content)
                suffix = f": {detail}" if detail else ""
                msg = f"{service} request failed with HTTP {response.status}{suffix}"
                raise GCPHookError(msg, status_code=response.status, service=service)

            try:
                decoded = decode_json(response.content)
            except (msgspec.DecodeError, ValueError, TypeError) as exc:
                msg = f"{service} returned invalid JSON response"
                raise GCPHookError(msg, status_code=response.status, service=service) from exc

            if not isinstance(decoded, dict):
                msg = f"{service} response must be a JSON object"
                raise GCPHookError(msg, status_code=response.status, service=service)
            return decoded

    async def aclose(self) -> None:
        """Close an internally owned ``AsyncHttpClient`` while leaving injected clients open."""
        with self._lock:
            if self._client is None or not self._owns_client:
                return
            client, self._client = self._client, None
        if isinstance(client, AsyncHttpClient):
            client.close()

    def _ensure_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        with self._lock:
            if self._client is None:
                self._client = AsyncHttpClient(follow_redirects=False, timeout_s=self._timeout_s)
            return self._client


def _extract_safe_error_detail(content: bytes) -> str:
    if not content:
        return ""
    try:
        decoded = decode_json(content)
    except (msgspec.DecodeError, ValueError, TypeError):
        return ""
    if isinstance(decoded, Mapping):
        err = decoded.get("error")
        if isinstance(err, Mapping):
            message = err.get("message")
            if isinstance(message, str) and message.strip():
                return message.strip()[:256]
        elif isinstance(err, str) and err.strip():
            return err.strip()[:256]
        message = decoded.get("message")
        if isinstance(message, str) and message.strip():
            return message.strip()[:256]
    return ""
