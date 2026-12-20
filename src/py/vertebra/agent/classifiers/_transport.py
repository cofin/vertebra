"""Shared no-redirect HTTP retry transport for Decisions API classifiers."""

import asyncio
import math
import threading
from collections.abc import Awaitable, Callable, Collection, Mapping
from typing import Any

from vertebra.agent.classifiers.types import ClassifierError
from vertebra.agent.core.validation import is_googleapis_https_url, require_positive_finite
from vertebra.agent.runtime import RetryPolicy
from vertebra.utils.http_client import (
    AsyncHttpClient,
    AsyncHttpRequester,
    HttpAddressDeniedError,
    HttpClientError,
    HttpConnectError,
    HttpPoolTimeoutError,
    HttpResponse,
    HttpTimeoutError,
)
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "RETRYABLE_STATUS_CODES",
    "ClassifierHttpTransport",
    "is_googleapis_https_url",
)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504, 529})


class ClassifierHttpTransport:
    """Pooled HTTP JSON transport enforcing no redirects, retries, and single-shot 401 refresh."""

    __slots__ = ("_client", "_client_lock", "_owns_client", "_retry_policy", "_sleep", "_timeout_s")

    def __init__(
        self,
        client: AsyncHttpClient | AsyncHttpRequester | None = None,
        *,
        retry_policy: RetryPolicy | None = None,
        timeout_s: float = 30.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        validated_timeout = require_positive_finite(timeout_s, "timeout_s")
        if client is not None and (
            (isinstance(client, AsyncHttpClient) and client.follow_redirects)
            or getattr(client, "follow_redirects", False)
        ):
            msg = "ClassifierHttpTransport requires an HTTP client with follow_redirects=False"
            raise ValueError(msg)
        self._client: AsyncHttpClient | AsyncHttpRequester | None = client
        self._owns_client: bool = client is None
        self._client_lock = threading.Lock()
        self._retry_policy: RetryPolicy = retry_policy if retry_policy is not None else RetryPolicy()
        self._timeout_s: float = validated_timeout
        self._sleep: Callable[[float], Awaitable[None]] = sleep

    async def post_json(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        provider: str,
        retry_statuses: Collection[int] = RETRYABLE_STATUS_CODES,
        on_unauthorized: Callable[[], Awaitable[Mapping[str, str] | None]] | None = None,
    ) -> HttpResponse:
        """POST a JSON payload with transient retry handling and single HTTP 401 header refresh."""
        body = encode_json_bytes(payload)
        request_headers: dict[str, str] = {"Content-Type": "application/json", **headers}
        client = self._ensure_client()
        retry_set = retry_statuses if isinstance(retry_statuses, (set, frozenset)) else frozenset(retry_statuses)
        attempt = 0
        refreshed_auth = False
        while True:
            try:
                response = await client.request(
                    "POST",
                    url,
                    headers=request_headers,
                    body=body,
                    timeout_s=self._timeout_s,
                )
            except (HttpPoolTimeoutError, HttpAddressDeniedError) as exc:
                msg = f"{provider} classifier request blocked: {exc}"
                raise ClassifierError(msg, provider=provider) from exc
            except (HttpConnectError, HttpTimeoutError) as exc:
                if attempt + 1 >= self._retry_policy.max_attempts:
                    msg = f"{provider} classifier request failed after {attempt + 1} attempt(s): {exc}"
                    raise ClassifierError(msg, provider=provider) from exc
                delay = self._retry_policy.compute_delay(attempt)
                attempt += 1
                await self._sleep(delay)
                continue
            except HttpClientError as exc:
                msg = f"{provider} classifier HTTP client error: {exc}"
                raise ClassifierError(msg, provider=provider) from exc

            if response.status == 401 and on_unauthorized is not None and not refreshed_auth:
                refreshed_auth = True
                new_headers = await on_unauthorized()
                if new_headers is not None:
                    request_headers = {"Content-Type": "application/json", **new_headers}
                    continue
                return response

            if response.status in retry_set and attempt + 1 < self._retry_policy.max_attempts:
                delay = self._retry_delay(response, attempt)
                attempt += 1
                await self._sleep(delay)
                continue

            return response

    async def aclose(self) -> None:
        """Close an internally created ``AsyncHttpClient`` while leaving caller-owned clients open."""
        with self._client_lock:
            client = self._client if self._owns_client else None
            if client is not None:
                self._client = None
        if isinstance(client, AsyncHttpClient):
            client.close()

    def _ensure_client(self) -> AsyncHttpClient | AsyncHttpRequester:
        client = self._client
        if client is not None:
            return client
        with self._client_lock:
            if self._client is None:
                self._client = AsyncHttpClient(follow_redirects=False, timeout_s=self._timeout_s)
                self._owns_client = True
            return self._client

    def _retry_delay(self, response: HttpResponse, attempt: int) -> float:
        retry_after = response.header("retry-after")
        if retry_after is not None:
            stripped = retry_after.strip()
            if stripped:
                try:
                    parsed = float(stripped)
                except ValueError:
                    parsed = -1.0
                if math.isfinite(parsed) and parsed >= 0.0:
                    return min(self._retry_policy.max_delay_seconds, parsed)
        return self._retry_policy.compute_delay(attempt)
