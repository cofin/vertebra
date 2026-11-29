---
type: Spec
flow_id: native-hot-paths
title: Native outbound HTTP and provider streams
description: Add a pooled Rust HTTP client and a typed provider stream to _vertebra, move every model adapter and plain outbound request onto them, and remove httpx.
status: draft
state: completed
planning_quality: standard
planning_degraded_reason: null
has_chapters: false
parent_flow: native-hot-paths
chapter_id: ch07-native-outbound-http
planning_status: complete
depends_on_chapters: [ch03-mcp-request-path, ch04-a2a-request-path, ch05-agent-turn-streaming]
replan_trigger: null
plan_revision: 1
plan_commit: null
current_task: null
last_verified_checkpoint: 862808b7
last_reviewed_commit: "b4dcd32a2e2f7a6b17bbd5ea86e0c2239840c450"
generated: {by: flow/0.35.0, at: "2026-11-29T04:10:00Z"}
verified: []
sources:
  - id: research
    resource: .agents/bundles/research/native-hot-paths_20261128.md
    title: Branch hot-path and naming review, section 8
  - id: root-spec
    resource: .agents/bundles/specs/native-hot-paths/spec.md
    title: Root spec, requirement R7 and shared contracts
  - id: guidelines
    resource: .agents/bundles/product/product-guidelines.md
    title: Naming, Sync/Async split, and hot-path rules
  - id: py-async
    resource: src/rs/vertebra-core/src/py_async.rs
    title: Tokio-to-asyncio completion bridge
  - id: gcp-auth-binding
    resource: src/rs/vertebra-py/src/gcp_auth.rs
    title: Existing awaitable HTTP binding in _vertebra
  - id: provider-http
    resource: src/py/vertebra/agent/providers/_http.py
    title: Python provider transport and SSE framing
  - id: sigv4
    resource: src/rs/vertebra-storage/src/signing.rs
    title: SigV4 header signer in the storage crate
  - id: ffi-pattern
    resource: .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
    title: PyO3 FFI and GIL discipline
tags: [rust-boundary, http-client, providers, streaming, performance]
---
# Native outbound HTTP and provider streams

<!-- truth: start -->
- `vertebra._vertebra` exposes `SyncHttpClient`, `AsyncHttpClient`, `HttpResponse`, `HttpResponseStream`, `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, `ProviderToolCall`, and `AwsSigV4`.
- GIL-free logic lives in `vertebra_core::outbound` behind the `outbound-http` feature; PyO3 classes live in `vertebra-py`. Both ship in the `vertebra-core` wheel, which already links `reqwest`.
- One provider stream owns the connection, framing, and typed extraction in Rust. Python awaits one `ProviderDeltaBatch` per wake and reads one `ProviderStreamSummary` at the end.
- Every adapter implements ch05's `BatchedModelProvider.stream_chat_batches` on that stream.
- Seven dialects exist: `openai_chat`, `responses`, `anthropic`, `ollama_ndjson`, `bedrock_eventstream`, `gemini_generate_content`, `gemini_interactions`.
- Bedrock and Gemini stream over REST from Rust. The `bedrock` and `google-genai` extras and their SDK-client injection are removed.
- No Vertebra runtime module imports `httpx` or `httpx2`. The `httpx` extra is removed. The `httpx2` extra that ch03 adds is removed too. `httpx2` is a dev-group dependency used only for in-process ASGI test transports.
- Pool exhaustion raises `HttpPoolTimeoutError`, which is neither a `TimeoutError` nor a `ConnectionError`, so the turn retry policy does not retry it.
- Clients hold no event-loop state and are safe to share across loops and free-threaded threads. A `ProviderStream` has one consumer.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem and objective

Every model token crosses `httpx`, a regex line splitter, three buffer copies, and a generic dict decode in Python. [^provider-http] Bedrock hops a thread per event and Gemini validates each chunk in its SDK. [^research] Six other modules build `httpx` clients for plain requests. This chapter moves all of it onto one Rust client. [^root-spec]

### 1.2 Baseline

Work starts after ch03, ch04, and ch05 are complete. Their chapter specs fix three swap points for this chapter.

| From | Swap point | This chapter |
| --- | --- | --- |
| ch03 section 2.10 | `MCPStreamableHttpClient._http_client()` and `MCPToolBridge._http_client()` return a pooled `httpx2.AsyncClient` per event loop; an `httpx2` extra exists | Returns one `AsyncHttpClient` for all loops; the extra is removed |
| ch04 section 2.9 | `PushNotificationDispatcher._client(scheme, host, port)` returns one of up to 64 per-host `httpx2` clients | Returns one `AsyncHttpClient`; per-host clients are not needed because the URL keeps its hostname |
| ch05 section 2.2 | `BatchedModelProvider.stream_chat_batches` and its seven rules | Every adapter implements it on the native provider stream |

### 1.3 Verified findings

| Brief item | Verified in code | Tasks |
| --- | --- | --- |
| 8.1 Python transport and framing per token | `providers/_http.py`: `HttpProviderTransport.post`, `iter_provider_lines`, `iter_sse`; no HTTP/2; `httpx.TimeoutException` covers `PoolTimeout` and maps to `TimeoutError` | t01, t02, t05–t09, t16 |
| 8.2 Bedrock thread hop per event | `providers/bedrock.py`: `anyio.to_thread.run_sync(_next_event, ...)` per event and a threaded `stream.close` | t03, t10 |
| 8.3 Gemini SDK validation per chunk | `agent/runtime.py::GoogleGenAIProvider` iterates SDK models and calls `model_dump` per part | t11 |
| 8.4 Rust building blocks | `reqwest` workspace dependency, `vertebra_core::py_async`, `sse.rs::split_whatwg_lines`, `signing.rs::sign_aws_sigv4_headers` | t01–t04 |
| Boundary: remaining Python HTTP users | `framework/security.py`, `framework/auth/oauth.py`, `agent/a2a/service.py`, `agent/mcp/client.py`, `agent/bridges/mcp.py`, `extensions/litestar/email/backend.py`, plus `agent/mcp/bridge.py` (imports `iter_provider_lines`) | t12–t15 |
| Boundary: extras | `pyproject.toml` `httpx` extra; `boto3` and `google.genai` are imported only by the two adapters | t16 |

### 1.4 Crate and wheel placement

`vertebra-py` builds `_vertebra` for the `vertebra-core` wheel and is linked statically into `vertebra-server`. [^ffi-pattern] It already links `reqwest` through `vertebra-core`'s default `gcp-auth` feature and already exposes awaitable HTTP calls. [^gcp-auth-binding] The new code adds no heavy dependency to any wheel.

| Layer | Path | Why there |
| --- | --- | --- |
| Client, framing, dialects, SigV4 | `src/rs/vertebra-core/src/outbound/` (feature `outbound-http`) | No Python types; testable and benchable without an interpreter |
| PyO3 classes and exceptions | `src/rs/vertebra-py/src/http_client.rs`, `src/rs/vertebra-py/src/provider_stream.rs` | `_vertebra` owns canonical classes; uses `async_bridge::spawn_rust_db_task` |
| Stub | `src/py/vertebra/_vertebra.pyi` | Root spec section 2.2 |
| Python facade | `src/py/vertebra/utils/http_client.py` | Public import path and requester protocols |

`vertebra-storage` keeps its `_storage.py_sign_aws_sigv4_headers` function and calls the signer that moves to `vertebra_core::outbound::sigv4`. [^sigv4] `_vertebra` cannot depend on `vertebra-storage`, which carries `object_store`. `vertebra-http/src/sse.rs` is not edited here; `outbound::lines` ports its line grammar as an incremental byte splitter.

### 1.5 Knowledge and skills

Read `knowledge/patterns/rust/ffi-and-gil-discipline.md`, `knowledge/decisions/adr-003-*.md`, `knowledge/decisions/adr-004-*.md`, `knowledge/patterns/python/hot-path-and-async-dispatch.md`, and `knowledge/patterns/python/serialization-and-utils.md`. Use the `pyo3-bridge` and `python-framework` skills under `.agents/skills/`. [^guidelines]

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Requirements

- **R7.1** A pooled native client with HTTP/2, rustls, keep-alive, limits, and timeouts, in sync and async forms.
- **R7.2** A buffered response and a streamed-body form with native SSE framing.
- **R7.3** A provider stream with seven dialects, typed deltas, one terminal summary, bounded frames, and cancellation.
- **R7.4** Every provider adapter runs on the provider stream with its public class kept.
- **R7.5** Bedrock signs with SigV4 in Rust and uses no `boto3`.
- **R7.6** Gemini streams over REST in both API modes and keeps thought-signature replay.
- **R7.7** Every Python `httpx` user moves to the native client.
- **R7.8** The `httpx`, `httpx2`, `bedrock`, and `google-genai` extras are removed; lock, extras check, and docs match.
- **R7.9** Rust tests run against a local server; Python tests run at public seams; stubs pass `stubtest`; a per-token measurement is recorded.

### 2.2 Rust core contract

Module `vertebra_core::outbound`, compiled with feature `outbound-http = ["dep:reqwest", "dep:url", "dep:chrono", "dep:base64", "dep:crc32fast", "tokio/time", "tokio/net", "tokio/rt"]`.

```rust
pub struct OutboundClientConfig {
    pub http2: bool,                       // false selects http1_only
    pub http2_prior_knowledge: bool,       // cleartext h2
    pub max_connections: usize,            // in-flight request permits
    pub pool_max_idle_per_host: usize,
    pub pool_idle_timeout: Duration,
    pub pool_timeout: Duration,            // wait for a permit
    pub connect_timeout: Duration,
    pub read_timeout: Duration,            // idle gap between body chunks
    pub timeout: Option<Duration>,         // whole request, per-call override
    pub http2_keep_alive_interval: Option<Duration>,
    pub follow_redirects: bool,
    pub max_redirects: usize,
    pub max_response_bytes: usize,
    pub default_headers: Vec<(String, String)>,
    pub trust_env: bool,                   // false disables environment proxies
    pub ca_certificates: Option<Vec<u8>>,  // extra PEM roots
    pub address_policy: AddressPolicy,     // Any | Public
    pub user_agent: Option<String>,
}
pub struct OutboundRequest { pub method: http::Method, pub url: String, pub headers: Vec<(String, String)>, pub body: Option<Bytes>, pub timeout: Option<Duration>, pub sigv4: Option<SigV4Credentials> }
pub struct BufferedResponse { pub status: u16, pub http_version: &'static str, pub headers: Vec<(String, String)>, pub body: Bytes }
pub struct OutboundClient { /* reqwest::Client, Arc<Semaphore>, config, AtomicBool closed */ }
impl OutboundClient {
    pub fn new(config: OutboundClientConfig) -> Result<Arc<Self>, OutboundError>;
    pub async fn request(&self, request: OutboundRequest) -> Result<BufferedResponse, OutboundError>;
    pub async fn open(&self, request: OutboundRequest) -> Result<StreamingResponse, OutboundError>;
    pub fn close(&self);
}
impl StreamingResponse { pub async fn chunk(&mut self) -> Result<Option<Bytes>, OutboundError>; }
pub enum OutboundError { InvalidRequest(String), Closed, PoolTimeout, Connect(String), Timeout(TimeoutPhase), AddressDenied(String), TooLarge { limit: usize }, Protocol(String) }
```

Defaults are listed once in section 2.4. Header names in responses are lowercase. A permit is held until the response body is fully read or the response is dropped. `AddressPolicy::Public` filters resolved addresses and literal-IP hosts to globally routable addresses and fails with `AddressDenied` when none remain.

Framing in `outbound::lines` and `outbound::eventstream`:

```rust
pub struct LineSplitter { /* pending: Vec<u8>, saw_cr: bool, first: bool, max_frame_bytes: usize */ }
impl LineSplitter { pub fn feed<'a>(&'a mut self, chunk: &'a [u8], sink: &mut impl FnMut(&[u8]) -> Result<(), FrameError>) -> Result<(), FrameError>; pub fn finish(&mut self, sink: ...) -> Result<(), FrameError>; }
pub struct SseDecoder { /* LineSplitter, event: Option<String>, data: Vec<u8> */ }
impl SseDecoder { pub fn feed(&mut self, chunk: &[u8], sink: &mut impl FnMut(Option<&str>, &[u8]) -> Result<(), FrameError>) -> Result<(), FrameError>; }
pub struct EventStreamDecoder { /* buffer, max_frame_bytes */ }
impl EventStreamDecoder { pub fn feed(&mut self, chunk: &[u8], sink: &mut impl FnMut(EventStreamMessage<'_>) -> Result<(), FrameError>) -> Result<(), FrameError>; }
pub struct EventStreamMessage<'a> { pub message_type: &'a str, pub event_type: &'a str, pub exception_type: &'a str, pub payload: &'a [u8] }
pub enum FrameError { LineTooLarge, EventTooLarge, InvalidPrelude, ChecksumMismatch, Truncated }
```

Provider stream in `outbound::provider`:

```rust
pub enum Dialect { OpenAiChat, Responses, Anthropic, OllamaNdjson, BedrockEventStream, GeminiGenerateContent, GeminiInteractions }
impl Dialect { pub fn parse(name: &str) -> Option<Self>; pub fn framing(self) -> Framing /* Sse | Ndjson | EventStream */; }
pub enum DeltaKind { Text, Thought }
pub struct Delta { pub kind: DeltaKind, pub text: String }
pub struct ToolCall { pub call_id: String, pub name: String, pub arguments: Vec<u8> /* JSON object bytes */ }
pub struct Usage { pub input_tokens: u64, pub output_tokens: u64, pub thought_tokens: u64, pub cached_input_tokens: u64, pub cache_write_input_tokens: Option<u64> }
pub struct Summary { pub finish_reason: Option<String>, pub response_model: Option<String>, pub usage: Option<Usage>, pub cost_usd: Option<f64>, pub complete: bool, pub tool_calls: Vec<ToolCall>, pub replay: Option<Vec<u8>> /* JSON object bytes */ }
pub trait DialectState: Send { fn on_event(&mut self, event: Option<&str>, data: &[u8], out: &mut Vec<Delta>) -> Result<Flow, ProviderError>; fn finish(self: Box<Self>) -> Result<Summary, ProviderError>; }
pub enum Flow { Continue, Terminal }
pub enum ProviderError { Status(u16), Stream(&'static str), Frame(FrameError), Transport(OutboundError) }
pub struct ProviderStreamOptions { pub dialect: Dialect, pub variant: Option<String>, pub max_frame_bytes: usize, pub max_buffered_bytes: usize }
pub struct ProviderStreamHandle { /* Arc<Shared>, AbortHandle */ }
impl ProviderStreamHandle {
    pub fn start(client: Arc<OutboundClient>, request: OutboundRequest, options: ProviderStreamOptions, runtime: &Handle) -> Self;
    pub fn try_take(&self) -> Option<Batch>;
    pub async fn wait(&self) -> Batch;
    pub fn close(&self);
}
pub struct Batch { pub deltas: Vec<Delta>, pub first: bool, pub outcome: Option<Result<Summary, ProviderError>> }
```

Typed extraction uses `serde` structs with borrowed `Cow<str>` fields for text and `&serde_json::value::RawValue` for opaque replay objects. The workspace `serde_json` gains the `raw_value` feature.

SigV4 in `outbound::sigv4`:

```rust
pub struct SigV4Credentials { pub service: String, pub region: String, pub access_key_id: String, pub secret_access_key: String, pub session_token: Option<String> }
pub fn sign_headers(credentials: &SigV4Credentials, method: &str, url: &str, payload: &[u8], content_type: &str, now_unix: i64) -> Result<Vec<(String, String)>, String>;
```

The canonical URI percent-encodes each path segment a second time for every service except `s3`. The canonical query is sorted.

### 2.3 Python FFI contract

Stub additions to `src/py/vertebra/_vertebra.pyi`. Every class is `frozen` and `immutable_type`. `HttpResponseStream`, `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, and `ProviderToolCall` have no `__new__`.

```python
type _Headers = Mapping[str, str] | Sequence[tuple[str, str]]

@final
class HttpResponse:
    def __new__(cls, status: int, headers: Sequence[tuple[str, str]] = (), content: bytes = b"", *, http_version: str = "HTTP/1.1") -> Self: ...
    @property
    def status(self) -> int: ...
    @property
    def http_version(self) -> str: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    @property
    def content(self) -> bytes: ...
    def header(self, name: str, default: str | None = None) -> str | None: ...
    def raise_for_status(self) -> None: ...

@final
class HttpResponseStream:
    @property
    def status(self) -> int: ...
    @property
    def headers(self) -> list[tuple[str, str]]: ...
    def header(self, name: str, default: str | None = None) -> str | None: ...
    def next_chunk(self) -> Awaitable[bytes | None]: ...
    def next_events(self) -> Awaitable[list[tuple[str | None, str]] | None]: ...
    def read(self) -> Awaitable[bytes]: ...
    def close(self) -> None: ...
    def __aenter__(self) -> Awaitable[Self]: ...
    def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: object) -> Awaitable[None]: ...

@final
class AwsSigV4:
    def __new__(cls, service: str, region: str, access_key_id: str, secret_access_key: str, session_token: str | None = None) -> Self: ...

@final
class AsyncHttpClient:
    def __new__(
        cls, *, http2: bool = True, http2_prior_knowledge: bool = False, max_connections: int = 256,
        pool_max_idle_per_host: int = 32, pool_idle_timeout_s: float = 90.0, pool_timeout_s: float = 10.0,
        connect_timeout_s: float = 10.0, read_timeout_s: float = 120.0, timeout_s: float | None = None,
        http2_keep_alive_interval_s: float | None = 30.0, follow_redirects: bool = False, max_redirects: int = 5,
        max_response_bytes: int = 67108864, default_headers: _Headers | None = None, trust_env: bool = True,
        ca_certificates: bytes | None = None, address_policy: Literal["any", "public"] = "any",
        user_agent: str | None = None,
    ) -> Self: ...
    @property
    def closed(self) -> bool: ...
    @property
    def address_policy(self) -> Literal["any", "public"]: ...
    def request(self, method: str, url: str, *, headers: _Headers | None = None, body: Buffer | None = None, timeout_s: float | None = None) -> TaskAwaitable[HttpResponse]: ...
    def stream(self, method: str, url: str, *, headers: _Headers | None = None, body: Buffer | None = None, timeout_s: float | None = None) -> TaskAwaitable[HttpResponseStream]: ...
    def provider_stream(
        self, url: str, *, headers: _Headers, body: Buffer,
        dialect: Literal["openai_chat", "responses", "anthropic", "ollama_ndjson", "bedrock_eventstream", "gemini_generate_content", "gemini_interactions"],
        variant: str | None = None, aws_sigv4: AwsSigV4 | None = None, max_frame_bytes: int = 16777216,
        max_buffered_bytes: int = 1048576, timeout_s: float | None = None,
    ) -> ProviderStream: ...
    def to_sync(self) -> SyncHttpClient: ...
    def close(self) -> None: ...

@final
class SyncHttpClient:
    def __new__(cls, *, ...same keywords as AsyncHttpClient...) -> Self: ...
    @property
    def closed(self) -> bool: ...
    @property
    def address_policy(self) -> Literal["any", "public"]: ...
    def request(self, method: str, url: str, *, headers: _Headers | None = None, body: Buffer | None = None, timeout_s: float | None = None) -> HttpResponse: ...
    def to_async(self) -> AsyncHttpClient: ...
    def close(self) -> None: ...

@final
class ProviderToolCall:
    @property
    def call_id(self) -> str: ...
    @property
    def name(self) -> str: ...
    @property
    def arguments(self) -> bytes: ...

@final
class ProviderStreamSummary:
    @property
    def finish_reason(self) -> str | None: ...
    @property
    def response_model(self) -> str | None: ...
    @property
    def usage(self) -> tuple[int, int, int, int, int | None] | None: ...
    @property
    def cost_usd(self) -> float | None: ...
    @property
    def complete(self) -> bool: ...
    @property
    def tool_calls(self) -> list[ProviderToolCall]: ...
    @property
    def replay(self) -> bytes | None: ...

@final
class ProviderDeltaBatch:
    @property
    def deltas(self) -> list[tuple[Literal["delta", "thought"], str]]: ...
    @property
    def first(self) -> bool: ...
    @property
    def summary(self) -> ProviderStreamSummary | None: ...
    def __len__(self) -> int: ...

@final
class ProviderStream:
    def next_batch(self) -> Awaitable[ProviderDeltaBatch]: ...
    def close(self) -> None: ...
    @property
    def closed(self) -> bool: ...

class HttpClientError(VertebraError): ...
class HttpConnectError(HttpClientError, ConnectionError): ...
class HttpTimeoutError(HttpClientError, TimeoutError): ...
class HttpPoolTimeoutError(HttpClientError): ...
class HttpAddressDeniedError(HttpClientError, ValueError): ...
class HttpResponseTooLargeError(HttpClientError, ValueError): ...
class HttpStatusError(HttpClientError):
    status_code: int
class ProviderHTTPError(HttpClientError):
    status_code: int
    def __init__(self, status_code: int) -> None: ...
class ProviderStreamError(HttpClientError, ValueError): ...
```

`usage` is `(input_tokens, output_tokens, thought_tokens, cached_input_tokens, cache_write_input_tokens)`, already normalized per dialect the way each adapter's `_usage` does today. `replay` is the JSON object each adapter stores as `provider_metadata`. `SyncHttpClient` has no stream form because its only caller fetches a JWKS document.

Python facade `src/py/vertebra/utils/http_client.py` re-exports the classes and exceptions under the same names and defines two protocols for injected clients:

```python
class AsyncHttpRequester(Protocol):
    def request(self, method: str, url: str, *, headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None, body: Buffer | None = None, timeout_s: float | None = None) -> Awaitable[HttpResponse]: ...

class SyncHttpRequester(Protocol):
    def request(self, method: str, url: str, *, headers: Mapping[str, str] | Sequence[tuple[str, str]] | None = None, body: Buffer | None = None, timeout_s: float | None = None) -> HttpResponse: ...
```

Parameters that only send plain requests take a requester protocol. Parameters that open streams take `AsyncHttpClient`.

### 2.4 Defaults and limits

| Setting | Default | Applies to |
| --- | --- | --- |
| `max_connections` | 256 | In-flight requests per client |
| `pool_timeout_s` | 10 | Wait for a permit |
| `connect_timeout_s` | 10 | TCP and TLS setup |
| `read_timeout_s` | 120 | Gap between body chunks |
| `pool_idle_timeout_s` | 90 | Idle keep-alive connection |
| `http2_keep_alive_interval_s` | 30 | HTTP/2 PING |
| `max_response_bytes` | 64 MiB | Buffered `request` and `read` |
| `max_frame_bytes` | 16 MiB | One line, one SSE event, one event-stream message |
| `max_buffered_bytes` | 1 MiB | Undrained delta text before the reader pauses |

### 2.5 Async delivery, GIL, and sharing

- `request` and `stream` call `async_bridge::spawn_rust_db_task`. [^py-async] The future resolves on the caller's running loop through that loop's `_vertebra_core_completion_drainer`.
- `next_batch`, `next_chunk`, and `next_events` first check the shared queue under a `std::sync::Mutex`. When data is ready they return `ready_ok` and no loop iteration happens. Otherwise they spawn one waiter task.
- Tokio threads never attach to Python. Batches, tuples, and strings are built in `map_ok` on the loop thread.
- `SyncHttpClient.request` runs `block_on_db` inside `py.detach`. Request bodies are copied before detaching per the writable-buffer rule. [^ffi-pattern]
- Clients store `Arc<OutboundClient>` only. They keep no loop, future, or lock, so one client serves any number of loops and free-threaded threads.
- A second concurrent `next_batch` on one stream raises `RuntimeError`.

### 2.6 Dialect behavior

Each dialect ports the named Python logic exactly. The existing adapter tests are the oracle.

| Dialect | Framing | Port of | Terminal | `replay` object |
| --- | --- | --- | --- | --- |
| `openai_chat` | SSE | `chat.py`: `_ChatStream.consume`, `_Call`, `_usage`, `_cost`; `variant` is the profile name | `[DONE]` after a `finish_reason` | `tool_calls`, `reasoning_details` or the reasoning field, `routed_provider`, `content` |
| `responses` | SSE | `responses.py::OpenAIProvider.stream_chat`, `_restore_reasoning`, `_output_text`, `_usage` | `response.completed`, `response.failed`, `response.incomplete` | `output` |
| `anthropic` | SSE | `anthropic.py::AnthropicProvider.stream_chat`, `_usage` | `message_stop` | `content` |
| `ollama_ndjson` | NDJSON | `ollama.py::OllamaProvider.stream_chat` | `done: true` | `thinking`, `tool_calls` |
| `bedrock_eventstream` | AWS event stream | `bedrock.py`: `_Block`, `stream_chat`, `_usage`, `_EVENT_ERROR_CODES` | `messageStop` then `metadata` or end of body | `content` |
| `gemini_generate_content` | SSE | `runtime.py::GoogleGenAIProvider._stream_generate_content` | End of body with `finishReason` | `parts`, `call_ids` |
| `gemini_interactions` | SSE | `runtime.py::GoogleGenAIProvider._stream_interactions` | End of body after `interaction.completed` | `steps` |

Text deltas appear in arrival order, one per upstream text fragment. Tool-call argument fragments are joined in Rust and surface only in the summary. `complete` is each adapter's success predicate. A provider error event that maps to a status raises `ProviderHTTPError`.

### 2.7 Error mapping

| Condition | Python exception | Retried by `AgentRuntime._is_retryable` |
| --- | --- | --- |
| Non-2xx status on a provider stream | `ProviderHTTPError(status)`, message `Model provider returned HTTP <status>`, no URL or body | 408, 429, 5xx only |
| Provider error event with a mapped status | `ProviderHTTPError(status)` | Same |
| Protocol violation or unmapped error event | `ProviderStreamError` with the adapter's current message | No |
| Frame bound exceeded | `ProviderStreamError("Model provider stream line exceeds the size limit")` or `("Model provider SSE event exceeds the size limit")` | No |
| DNS, connect, TLS, reset | `HttpConnectError` | Yes |
| Connect, read, or total timeout | `HttpTimeoutError` | Yes |
| No permit within `pool_timeout_s` | `HttpPoolTimeoutError` | No |
| Address rejected by policy | `HttpAddressDeniedError` | No |
| Buffered body over the limit | `HttpResponseTooLargeError` | No |
| Client closed | `HttpClientError("HTTP client is closed")` | No |

No exception carries an integer `code` attribute.

### 2.8 Cancellation and bounds

- Cancelling the task that awaits `next_batch` aborts only the waiter. The adapter's `finally` calls `ProviderStream.close()`.
- `close()` is synchronous, idempotent, and non-blocking. It aborts the reader task, which drops the response and releases the permit. Dropping the stream object does the same.
- The reader pauses when undrained delta text reaches `max_buffered_bytes` and resumes after a drain.
- The event-stream decoder rejects a prelude whose total length exceeds `max_frame_bytes` before allocating.

### 2.9 Adapter contract

`providers/_http.py` keeps `ProviderHTTPError` (imported from `_vertebra`) and gains `ProviderTransport`:

```python
class ProviderTransport:
    def __init__(self, client: AsyncHttpClient | None = None) -> None: ...
    def open(self, url: str, *, headers: Mapping[str, str], payload: Mapping[str, Any], dialect: str, variant: str | None = None, aws_sigv4: AwsSigV4 | None = None) -> ProviderStream: ...
    async def aclose(self) -> None: ...
```

It creates one `AsyncHttpClient` on first use, sends `Content-Type: application/json`, encodes the payload with `encode_json_bytes`, and closes only a client it created.

Each adapter implements ch05's `BatchedModelProvider.stream_chat_batches(messages, tools, system_instruction, *, context) -> AsyncIterator[Sequence[ModelDelta]]`. It yields one non-empty list per `ProviderDeltaBatch`. The first list starts with `ModelDelta(event_type="usage", raw_started=True)`. The last list holds the usage delta and then the tool calls. `stream_chat` flattens `stream_chat_batches`. The generator closes the native stream in `finally`, so cancellation at `__anext__` aborts the upstream request.

Every adapter's `client` parameter is typed `AsyncHttpClient | None`. `BedrockProvider` gains `access_key_id`, `secret_access_key`, `session_token`, `api_key`, and `credentials_provider`. `GoogleGenAIProvider` gains `base_url` and `token_cache: AsyncGcpTokenCache | None`.

### 2.10 Bedrock credentials

| Source | How it reaches Rust |
| --- | --- |
| Constructor `access_key_id`, `secret_access_key`, `session_token` | `AwsSigV4("bedrock", region, ...)` per request |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`; region from `AWS_REGION` or `AWS_DEFAULT_REGION` | Read once per request in Python, passed as `AwsSigV4` |
| `credentials_provider: Callable[[], AwsCredentials | Awaitable[AwsCredentials]]` | Called per request; covers profiles, SSO, IRSA, and instance roles through caller code |
| `api_key` or `AWS_BEARER_TOKEN_BEDROCK` | `Authorization: Bearer` header, no signature |

`AwsCredentials` is a `msgspec.Struct(frozen=True, gc=False)` in `providers/bedrock.py`. Rust signs at send time, off the GIL. Shared config files, SSO, and metadata endpoints are not resolved natively.

### 2.11 Edge cases

| Case | Required behavior |
| --- | --- |
| CRLF split across chunks | One line break, not an empty event |
| UTF-8 BOM on the first line | Stripped |
| Multi-byte character split across chunks | Decoded once whole; invalid bytes become U+FFFD |
| Body ends without a terminal event | `ProviderStreamError` with the adapter's "ended without" message |
| Client shared by two loops | Both receive results on their own loop |
| `close()` during a pending `next_batch` | Pending await raises `HttpClientError("Provider stream is closed")` |
| Injected client | Never closed by the adapter |
| Model id with `:` or `/` in a Bedrock URL | One encoded path segment; signature matches the AWS reference vector |
| Replay state written by the SDK-based Gemini adapter | Ignored; the replay key carries a `rest` marker |

### 2.12 Performance targets

Measured with `tools/benchmarks/provider_stream.py` against a local chunked SSE server, loop-thread CPU per token.

| Seam | Before | Target | After (debug build, t17) |
| --- | --- | --- | --- |
| Provider adapter, tokens sent without pacing | 11.7 µs (transport 6.0, framing and decode 5.7) | ≤ 1.5 µs on a release build | 1.11 µs (`openai_chat`) |
| Provider adapter, one token per wake | 11.7 µs | ≤ 12 µs, no regression | 7.65 µs |
| `stream_turn` end to end, no pacing | 45 µs at `dd43135e` | ≤ 4 µs with ch05 landed | 1.72 µs |
| Bedrock event | 72 µs thread hop | ≤ 2 µs | 1.07 µs |
| Gemini chunk | 17 µs SDK validation | ≤ 2 µs | 1.03 µs |

### 2.13 Alternatives considered

- A separate `vertebra-http-client` wheel: rejected because `_vertebra` already links `reqwest` and providers are core features.
- Keeping `httpx2` for webhooks to pin the resolved IP: rejected because `address_policy="public"` enforces the same rule at connect time.
- Coalescing text deltas per wake: rejected because delta boundaries would depend on timing.

## 3. Documentation & OKF Knowledge Plan

[7/7 files documented]

- `docs/usage/a2a-and-workflows.md` — install lines, Bedrock credentials, Gemini without the SDK.
- `docs/usage/native-webview-identity.md` — install line without the `httpx` extra.
- `docs/reference/agent.md` — adapter `client` type and new parameters.
- `docs/reference/native-stubs.md` — the nine new classes.
- `knowledge/architecture/http/outbound-http-client.md` — new chapter: layers, delivery, bounds, error mapping.
- `knowledge/patterns/rust/ffi-and-gil-discipline.md` — ready-or-spawn awaitable pattern.
- `knowledge/domains/agent/mcp-and-a2a-protocol-harness.md` — outbound clients in MCP and A2A.

## 4. Requirement-to-Task Traceability Matrix

| Requirement | Tasks |
| --- | --- |
| R7.1 | t01, t04 |
| R7.2 | t02, t04 |
| R7.3 | t02, t05, t06, t07, t08, t09, t10, t11 |
| R7.4 | t06, t07, t08, t09, t10, t11 |
| R7.5 | t03, t10 |
| R7.6 | t11 |
| R7.7 | t12, t13, t14, t15 |
| R7.8 | t16 |
| R7.9 | every task; recorded in t17 |
| R13 | t06, t07, t10, t11, t17 |

## 5. Implementation Plan

- [x] [f77a6fe2] t01 — Outbound client core in `vertebra-core` (tasks/t01-outbound-client-core.md)
- [x] [26cd2ccd] t02 — Line, SSE, and event-stream framing (tasks/t02-stream-framing.md)
- [x] [f77a6fe2] t03 — SigV4 header signer in `vertebra-core` (tasks/t03-sigv4-core.md)
- [x] [f77a6fe2] t04 — `SyncHttpClient` and `AsyncHttpClient` bindings (tasks/t04-http-client-binding.md)
- [x] [f77a6fe2] t05 — Provider stream engine and `ollama_ndjson` (tasks/t05-provider-stream-engine.md)
- [x] [ff7215b3] t06 — `ProviderStream` binding and Ollama adapter (tasks/t06-provider-stream-binding.md)
- [x] [ff7215b3] t07 — `openai_chat` dialect and chat adapters (tasks/t07-openai-chat-dialect.md)
- [x] [ff7215b3] t08 — `responses` dialect and OpenAI adapters (tasks/t08-responses-dialect.md)
- [x] [ff7215b3] t09 — `anthropic` dialect and adapter (tasks/t09-anthropic-dialect.md)
- [x] [ff7215b3] t10 — `bedrock_eventstream` dialect and adapter (tasks/t10-bedrock-eventstream.md)
- [x] [ff7215b3] t11 — Gemini dialects and adapter (tasks/t11-gemini-dialects.md)
- [x] [ff7215b3] t12 — JWKS and OAuth clients (tasks/t12-framework-clients.md)
- [x] [862808b7] t13 — A2A webhook and bridge clients (tasks/t13-a2a-clients.md)
- [x] [1c45da59] t14 — MCP client and stdio bridge (tasks/t14-mcp-clients.md)
- [x] [ff7215b3] t15 — SES email transport (tasks/t15-email-transport.md)
- [x] [862808b7] t16 — Remove `httpx`, framing, and unused extras (tasks/t16-remove-httpx.md)
- [x] [ff7215b3] t17 — Measurement record and knowledge chapters (tasks/t17-evidence-and-knowledge.md)

t01, t02, and t03 run in order because they share `outbound/mod.rs` and `client.rs`. t04 and t05 both follow t03 and touch separate crates. t06 through t11 run in order because they share `outbound/provider/mod.rs`, `provider_stream.rs`, and test files. t12, t13, t14, and t15 depend only on t04 and touch separate files. t16 and t17 run last.

### Chapter Recovery Checkpoint

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http outbound::
make dev
uv run --no-sync ruff check src/py/vertebra/agent/providers src/py/vertebra/utils/http_client.py
uv run --no-sync pytest src/py/tests/unit/utils/test_http_client.py src/py/tests/unit/agent/test_provider_transport.py src/py/tests/unit/agent/test_provider_chat.py -q
```

## 6. Current State & Remaining Plan Snapshot

All seventeen tasks are completed, in `f77a6fe2` (Rust core and bindings), `ff7215b3` (providers and clients), `1c45da59` (MCP OAuth tokens), `862808b7` (A2A webhooks), and `26cd2ccd` (line splitter fix). No Python module imports `httpx` or `httpx2`; `httpx2` stays in the `test` dependency group. t13 and t14 record their 1,000-call webhook and `tools/call` measurements against `WireServer` on release builds.

[^research]: [Branch hot-path and naming review](../../../../research/native-hot-paths_20261128.md), section 8.
[^root-spec]: [Root spec](../../spec.md), requirement R7 and section 2.2.
[^guidelines]: [Product and engineering guidelines](../../../../product/product-guidelines.md).
[^py-async]: [`py_async.rs`](../../../../../../src/rs/vertebra-core/src/py_async.rs).
[^gcp-auth-binding]: [`gcp_auth.rs`](../../../../../../src/rs/vertebra-py/src/gcp_auth.rs).
[^provider-http]: [`_http.py`](../../../../../../src/py/vertebra/agent/providers/_http.py).
[^sigv4]: [`signing.rs`](../../../../../../src/rs/vertebra-storage/src/signing.rs).
[^ffi-pattern]: [PyO3 FFI and GIL discipline](../../../../knowledge/patterns/rust/ffi-and-gil-discipline.md).
