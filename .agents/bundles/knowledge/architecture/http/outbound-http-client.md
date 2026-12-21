---
type: Architecture
title: "Native Outbound HTTP Client and Provider Streams"
description: "Layers, delivery, bounds, dialects, and error mapping for the pooled Rust HTTP client and model provider streams in vertebra._vertebra."
status: stable
tags:
  - architecture
  - http
  - providers
  - rust
generated:
  by: flow/0.39.0
  at: "2026-12-11T18:54:05Z"
verified:
  - by: agent:flow-executor
    at: "2026-12-13T16:48:28Z"
    commit: d64def3b
  - by: agent:flow-learn
    at: "2026-12-11T18:54:05Z"
sources:
  - id: replay-growth
    resource: repo:src/rs/vertebra-core/src/outbound/provider/anthropic.rs::long_stream_appends_text_without_rebuilding_each_prefix
    title: Linear growth bound for streamed text
  - id: core-client
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs::OutboundClient
    title: "Pooled reqwest client, permits, timeouts, and address policy"
  - id: core-lines
    resource: repo:src/rs/vertebra-core/src/outbound/lines.rs
    title: "SIMD memchr2 incremental WHATWG line and SSE scanner"
  - id: core-provider
    resource: repo:src/rs/vertebra-core/src/outbound/provider/stream.rs::ProviderStreamHandle
    title: "Provider stream reader task and bounded delta queue"
  - id: py-http
    resource: repo:src/rs/vertebra-py/src/http_client.rs::PyAsyncHttpClient
    title: "AsyncHttpClient, SyncHttpClient, HttpResponse, HttpResponseStream bindings"
  - id: py-provider
    resource: repo:src/rs/vertebra-py/src/provider_stream.rs::PyProviderStream
    title: "ProviderStream and batch bindings"
  - id: py-transport
    resource: repo:src/py/vertebra/agent/providers/_http.py::stream_batches
    title: "Adapter batch loop over the native stream"
---
# Native Outbound HTTP Client and Provider Streams

<!-- truth: start -->
- `vertebra._vertebra` exposes `AsyncHttpClient`, `SyncHttpClient`, `HttpResponse`, `HttpResponseStream`, `AWSSigV4`, `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, and `ProviderToolCall`; `vertebra.utils.http_client` re-exports them with the HTTP exception types and the `AsyncHttpRequester` and `SyncHttpRequester` protocols.
- GIL-free code lives in `vertebra_core::outbound` behind the `outbound-http` feature; PyO3 classes live in `vertebra-py`.
- Every model adapter in `vertebra.agent.providers` runs on one provider stream per request and implements `BatchedModelProvider.stream_chat_batches`.
- Pool exhaustion raises `HttpPoolTimeoutError`, which is neither `TimeoutError` nor `ConnectionError`, so `AgentRuntime` does not retry it.
<!-- truth: end -->

## Layers

| Layer | Path | Holds |
| --- | --- | --- |
| Client | `vertebra-core/src/outbound/client.rs`, `outbound/resolve.rs` | One `reqwest::Client` (HTTP/2, rustls, keep-alive), a `Semaphore` of in-flight permits, timeouts, redirect policy, address policy and its DNS resolver, `BodyChunks` prefetch reader [^core-client] |
| Framing | `outbound/lines.rs`, `outbound/eventstream.rs` | Incremental WHATWG line splitter using `memchr::memchr2` for `\n`/`\r` scanning, SSE decoder, AWS event-stream decoder with CRC checks [^core-lines] |
| Signing | `sigv4.rs`, `util.rs`, `outbound/sigv4.rs` | Shared ungated SigV4 primitives (`sigv4.rs`), HMAC/SHA-256/clock helpers (`util.rs`), and the `outbound-http` SigV4 header signer (`outbound/sigv4.rs`); `vertebra-storage` delegates to them |
| Provider streams | `outbound/provider/` | Driver, queue, and seven dialect state machines [^core-provider] |
| Bindings | `vertebra-py/src/http_client.rs`, `provider_stream.rs` | Python classes and exception mapping [^py-http] [^py-provider] |
| Adapters | `src/py/vertebra/agent/providers/` (including `google.py::GoogleGenAIProvider`) | Request building, history, replay keys, auth headers [^py-transport] |

Both Rust layers ship in the `vertebra-core` wheel, which already links `reqwest`.

## Delivery

- `request` and `stream` spawn one Tokio task through `async_bridge::spawn_rust_db_task` and drive `BodyChunks` directly without unconditional `tokio::task::yield_now()` hops; the result resolves on the caller's loop. Clients hold only `Arc<OutboundClient>`, so one client serves any number of loops and free-threaded threads.
- `ProviderStream.next_batch`, `HttpResponseStream.next_chunk`, and `next_events` return a ready awaitable when data is queued and spawn one waiter otherwise. A second concurrent await raises `RuntimeError`.
- The provider reader publishes decoded deltas to the queue once per network chunk. Python receives every delta queued since the last wake as one `ProviderDeltaBatch`; the final batch carries the `ProviderStreamSummary` in `summary`.
- `SyncHttpClient.request` blocks on the shared runtime with the GIL released.

## Bounds

The Anthropic replay test tracks the length of the accumulated text whenever the allocation moves. The sum must stay within twice the final byte count. Assert the replayed text and event boundaries too. This catches repeated prefix copies without a machine-dependent timeout [^replay-growth].

| Setting | Default |
| --- | --- |
| `max_connections` (permits) | 256 |
| `pool_timeout_s` | 10 |
| `connect_timeout_s` | 10 |
| `read_timeout_s` | 120 |
| `max_response_bytes` | 64 MiB |
| `max_frame_bytes` | 16 MiB per line, SSE event, or event-stream message |
| `max_buffered_bytes` | 1 MiB of undrained delta text before the reader pauses |

`address_policy` checks literal-IP request and redirect hosts before each send and every address the DNS resolver returns: `"any"` (default) allows every address, `"public"` allows only globally routable ones, and `"private"` also allows private, loopback, and unique-local addresses but refuses link-local (such as `169.254.169.254` and `fe80::/10`), multicast, unspecified, and broadcast. Under `"public"` and `"private"` the client ignores `HTTP_PROXY`, `HTTPS_PROXY`, and `ALL_PROXY` even with `trust_env`, because a proxy would resolve the target outside the policy. `close()` on a stream aborts the reader, drops the response, and releases its permit; dropping the object does the same.

## Dialects

| Dialect | Framing | Terminal |
| --- | --- | --- |
| `openai_chat` | SSE | `[DONE]` after a finish reason; `variant` selects the profile |
| `responses` | SSE | `response.completed`, `failed`, or `incomplete` |
| `anthropic` | SSE | `message_stop` |
| `ollama_ndjson` | NDJSON | `done: true` |
| `bedrock_eventstream` | AWS event stream | `metadata`, or end of body after `messageStop` |
| `gemini_generate_content` | SSE | End of body; `continuation_token` on a `CONTINUATION` finish |
| `gemini_interactions` | SSE | End of body after `interaction.completed` |

Text deltas keep upstream fragment boundaries. Tool-call arguments are joined in Rust and appear only in the summary. `replay` is the JSON object each adapter stores as `provider_metadata`. `stream_batches` follows a summary's `continuation_token` through the adapter's next-hop callback and sums usage across hops.

## Error mapping

| Condition | Python exception |
| --- | --- |
| Non-2xx provider status, or a mapped provider error event | `ProviderHttpError(status)` |
| Provider protocol violation or frame bound exceeded | `ProviderStreamError` |
| DNS, connect, TLS, reset, refused redirect, or body decode failure | `HttpConnectError` (`ConnectionError`) |
| Connect, read, or total timeout | `HttpTimeoutError` (`TimeoutError`) |
| No permit within `pool_timeout_s` | `HttpPoolTimeoutError` |
| Address rejected by policy | `HttpAddressDeniedError` (`ValueError`) |
| Buffered body over the limit | `HttpResponseTooLargeError` (`ValueError`) |
| Closed client or stream | `HttpClientError` |

[^core-client]: [`client.rs`](../../../../../src/rs/vertebra-core/src/outbound/client.rs)
[^core-lines]: [`lines.rs`](../../../../../src/rs/vertebra-core/src/outbound/lines.rs) — SIMD `memchr2` incremental WHATWG line and SSE scanner.
[^core-provider]: [`stream.rs`](../../../../../src/rs/vertebra-core/src/outbound/provider/stream.rs)
[^py-http]: [`http_client.rs`](../../../../../src/rs/vertebra-py/src/http_client.rs)
[^py-provider]: [`provider_stream.rs`](../../../../../src/rs/vertebra-py/src/provider_stream.rs)
[^py-transport]: [`_http.py`](../../../../../src/py/vertebra/agent/providers/_http.py)
[^replay-growth]: `src/rs/vertebra-core/src/outbound/provider/anthropic.rs::long_stream_appends_text_without_rebuilding_each_prefix` — Linear growth bound for streamed text.
