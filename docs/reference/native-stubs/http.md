# Outbound HTTP & Provider Streams

`AsyncHttpClient` and `SyncHttpClient` share one pooled Rust client with HTTP/2, rustls, in-flight permits, and an
optional public-address policy. `AsyncHttpClient.provider_stream` opens a model provider stream whose framing and
typed extraction run in Rust. Import these names from `vertebra.utils.http_client`.

## HTTP Clients

::: vertebra._vertebra.AsyncHttpClient
    options:
      heading_level: 3

::: vertebra._vertebra.SyncHttpClient
    options:
      heading_level: 3

::: vertebra._vertebra.HttpResponse
    options:
      heading_level: 3

::: vertebra._vertebra.HttpResponseStream
    options:
      heading_level: 3

::: vertebra._vertebra.AWSSigV4
    options:
      heading_level: 3

## Provider Streams

::: vertebra._vertebra.ProviderStream
    options:
      heading_level: 3

::: vertebra._vertebra.ProviderDeltaBatch
    options:
      heading_level: 3

::: vertebra._vertebra.ProviderStreamSummary
    options:
      heading_level: 3

::: vertebra._vertebra.ProviderToolCall
    options:
      heading_level: 3

## Exceptions

| Exception | Bases | Raised when |
| --- | --- | --- |
| `HttpClientError` | `VertebraError` | Base class; also a closed client or stream |
| `HttpConnectError` | `HttpClientError`, `ConnectionError` | DNS, TCP, TLS, or reset failure |
| `HttpTimeoutError` | `HttpClientError`, `TimeoutError` | Connect, read, or whole-request deadline |
| `HttpPoolTimeoutError` | `HttpClientError` | No permit within `pool_timeout_s`; not retried by `AgentRuntime` |
| `HttpAddressDeniedError` | `HttpClientError`, `ValueError` | The address policy rejects every resolved address |
| `HttpResponseTooLargeError` | `HttpClientError`, `ValueError` | A buffered body exceeds `max_response_bytes` |
| `HttpStatusError` | `HttpClientError` | `raise_for_status` on a 4xx or 5xx response |
| `ProviderHttpError` | `HttpClientError` | A provider stream returns a non-2xx status or a mapped error event |
| `ProviderStreamError` | `HttpClientError`, `ValueError` | A provider stream violates its protocol or a frame bound |
