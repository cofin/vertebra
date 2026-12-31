"""Native pooled HTTP client, provider streams, and requester protocols.

`AsyncHttpClient` and `SyncHttpClient` run on the shared Rust runtime with HTTP/2, rustls,
keep-alive pooling, in-flight permits, and an optional public-address policy. One client serves
any number of event loops and threads. Parameters that only send plain requests accept the
`AsyncHttpRequester` or `SyncHttpRequester` protocols; parameters that open streams take
`AsyncHttpClient`.
"""

from collections.abc import Awaitable, Buffer, Mapping, Sequence
from typing import Protocol, runtime_checkable

from vertebra._vertebra import (
    AsyncHttpClient,
    AWSSigV4,
    HttpAddressDeniedError,
    HttpClientError,
    HttpConnectError,
    HttpPoolTimeoutError,
    HttpResponse,
    HttpResponseStream,
    HttpResponseTooLargeError,
    HttpStatusError,
    HttpTimeoutError,
    ProviderDeltaBatch,
    ProviderHttpError,
    ProviderStream,
    ProviderStreamError,
    ProviderStreamSummary,
    ProviderToolCall,
    SyncHttpClient,
)

__all__ = (
    "AWSSigV4",
    "AsyncHttpClient",
    "AsyncHttpRequester",
    "HttpAddressDeniedError",
    "HttpClientError",
    "HttpConnectError",
    "HttpPoolTimeoutError",
    "HttpResponse",
    "HttpResponseStream",
    "HttpResponseTooLargeError",
    "HttpStatusError",
    "HttpTimeoutError",
    "ProviderDeltaBatch",
    "ProviderHttpError",
    "ProviderStream",
    "ProviderStreamError",
    "ProviderStreamSummary",
    "ProviderToolCall",
    "SyncHttpClient",
    "SyncHttpRequester",
)

type Headers = Mapping[str, str] | Sequence[tuple[str, str]]


@runtime_checkable
class AsyncHttpRequester(Protocol):
    """Object that sends one HTTP request and awaits a buffered response."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> Awaitable[HttpResponse]:
        """Send one request and return an awaitable buffered response."""
        ...


@runtime_checkable
class SyncHttpRequester(Protocol):
    """Object that sends one HTTP request and blocks for a buffered response."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Headers | None = None,
        body: Buffer | None = None,
        timeout_s: float | None = None,
    ) -> HttpResponse:
        """Send one request and return the buffered response."""
        ...
