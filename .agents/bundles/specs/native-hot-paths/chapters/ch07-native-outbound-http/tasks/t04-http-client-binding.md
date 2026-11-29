---
type: Task
id: native-hot-paths:ch07:t04
chapter_id: ch07-native-outbound-http
title: SyncHttpClient and AsyncHttpClient bindings
description: Expose the outbound client to Python as SyncHttpClient and AsyncHttpClient with HttpResponse, HttpResponseStream, the exception hierarchy, stubs, a public facade with requester protocols, and loopback test helpers.
status: draft
state: completed
priority: high
verification_strategy: Python public-seam tests against a loopback server, stubtest, Rust unit tests
worksheet_format: full
depends_on: ["native-hot-paths:ch07:t03"]
read_set:
  - .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
  - .agents/bundles/knowledge/patterns/rust/ffi-and-gil-discipline.md
  - src/rs/vertebra-py/Cargo.toml
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/async_bridge.rs
  - src/rs/vertebra-py/src/gcp_auth.rs
  - src/rs/vertebra-py/src/errors.rs
  - src/rs/vertebra-py/src/webtransport.rs
  - src/rs/vertebra-core/src/py_async.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/tests/conftest.py
files:
  - src/rs/vertebra-py/Cargo.toml
  - src/rs/vertebra-py/src/lib.rs
  - src/rs/vertebra-py/src/http_client.rs
  - src/rs/vertebra-py/src/errors.rs
  - src/py/vertebra/_vertebra.pyi
  - src/py/vertebra/utils/http_client.py
tests:
  - src/py/tests/unit/utils/test_http_client.py
  - src/py/tests/unit/_wire.py
  - src/rs/vertebra-py/src/http_client.rs
estimated_loc: 620
plan_revision: 1
plan_commit: null
commit: f77a6fe2
sources:
  - id: chapter-spec
    resource: .agents/bundles/specs/native-hot-paths/chapters/ch07-native-outbound-http/spec.md
    title: Chapter spec sections 2.3, 2.5, 2.7
tags: [pyo3, ffi, http-client, stubs]
---
# t04 — SyncHttpClient and AsyncHttpClient bindings

## Objective & Scope Boundary

Bind `vertebra_core::outbound::OutboundClient` into `_vertebra` as the classes and exceptions in chapter spec section 2.3, except `provider_stream`, `AwsSigV4`, and the `Provider*` classes, which t06 and t10 add. [^chapter-spec] Add the Python facade and the test helpers every later task uses. No caller is migrated here.

## Bounded Read Manifest

- `gcp_auth.rs`: `gcp_http2_request_async` and `gcp_http2_request_sync` are the template for `spawn_rust_db_task`, `block_on_db`, and `py.detach`.
- `async_bridge.rs`: `spawn_rust_db_task`, `ready_ok`, `ready_err`, `TaskAwaitable`, `ReadyAwaitable`.
- `errors.rs`: `exception_types` and how classes with two bases are built from `VertebraError` and cached in `PyOnceLock`.
- `webtransport.rs`: `extract_buffer_bytes` for the writable-buffer copy rule.
- `_vertebra.pyi`: `__all__` ordering, `TaskAwaitable[T]`, `Buffer` typing.
- `lib.rs`: the `register` call list.

## Symbol & Signature Contracts

Rust, `src/rs/vertebra-py/src/http_client.rs`:

- `vertebra-py/Cargo.toml`: `vertebra-core = { path = "../vertebra-core", features = ["outbound-http"] }`; add `http = { workspace = true }`.
- `#[pyclass(name = "AsyncHttpClient", module = "vertebra._vertebra", frozen, immutable_type)] pub struct PyAsyncHttpClient { inner: Arc<OutboundClient> }` and `PySyncHttpClient` with the same field. `pub fn inner(&self) -> &Arc<OutboundClient>` on both.
- `#[new] #[pyo3(signature = (*, http2=true, http2_prior_knowledge=false, max_connections=256, pool_max_idle_per_host=32, pool_idle_timeout_s=90.0, pool_timeout_s=10.0, connect_timeout_s=10.0, read_timeout_s=120.0, timeout_s=None, http2_keep_alive_interval_s=Some(30.0), follow_redirects=false, max_redirects=5, max_response_bytes=67_108_864, default_headers=None, trust_env=true, ca_certificates=None, address_policy="any", user_agent=None))]`. Both constructors call one `fn build_config(...) -> PyResult<OutboundClientConfig>`. Client construction runs inside `py.detach`.
- `fn extract_headers(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, String)>>` accepts an exact `dict` first, then a mapping, then a sequence of pairs.
- `PyAsyncHttpClient::request(&self, py, method: &str, url: String, headers, body: Option<&Bound<PyAny>>, timeout_s: Option<f64>) -> PyResult<TaskAwaitable>` uses `spawn_rust_db_task(py, async move { client.request(req).await }, |py, resp| Py::new(py, PyHttpResponse::from(resp)), outbound_error_to_py)`.
- `PyAsyncHttpClient::stream(...) -> PyResult<TaskAwaitable>` resolves to `PyHttpResponseStream`.
- `PySyncHttpClient::request(...) -> PyResult<PyHttpResponse>` uses `py.detach(|| block_on_db(...))`.
- `to_sync`, `to_async`, `close`, getters `closed` and `address_policy`.
- `#[pyclass(name = "HttpResponse", frozen, immutable_type)] pub struct PyHttpResponse { status: u16, http_version: String, headers: Vec<(String, String)>, content: Py<PyBytes> }` with `#[new]`, getters, `header(name, default=None)` (ASCII case-insensitive, first match), and `raise_for_status()` raising `HttpStatusError` for status ≥ 400.
- `#[pyclass(name = "HttpResponseStream", frozen, immutable_type)] pub struct PyHttpResponseStream { status, headers, shared: Arc<StreamShared> }`. A reader task owns the `StreamingResponse` and pushes chunks into `StreamShared { state: Mutex<{ chunks: VecDeque<Bytes>, buffered: usize, sse: SseDecoder, done: Option<Result<(), OutboundError>> }>, ready: Notify, drained: Notify, abort: AbortHandle, waiting: AtomicBool }`. The reader pauses above 1 MiB buffered.
- `next_chunk`, `next_events`, and `read` follow the ready-or-spawn rule in spec section 2.5 and return `Py<PyAny>`. `next_events` feeds queued chunks through `SseDecoder` on the loop thread and returns `list[tuple[str | None, str]]` with data decoded as UTF-8 with replacement, or `None` at end of body. `read` joins the rest of the body up to `max_response_bytes`.
- `close`, `__aenter__` (returns `ready_ok(self)`), `__aexit__` (closes, returns `ready_ok(None)`), and `Drop` abort the reader.
- `pub fn outbound_error_to_py(py: Python<'_>, err: OutboundError) -> PyErr` per spec section 2.7.
- `pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()>`, called from `lib.rs` after `gcp_identity::register`.

`errors.rs`: add `HttpExceptionTypes` built once like `exception_types`, registering `HttpClientError`, `HttpConnectError`, `HttpTimeoutError`, `HttpPoolTimeoutError`, `HttpAddressDeniedError`, `HttpResponseTooLargeError`, `HttpStatusError`, `ProviderHTTPError`, and `ProviderStreamError` with the bases in spec section 2.3. `HttpStatusError` and `ProviderHTTPError` set `status_code`. `ProviderHTTPError.__init__(status_code)` formats `Model provider returned HTTP <status>`.

Python, `src/py/vertebra/utils/http_client.py`: module docstring, imports from `vertebra._vertebra`, `__all__` tuple listing the four classes, the nine exceptions, `AsyncHttpRequester`, and `SyncHttpRequester`, then the two protocols from spec section 2.3. No inline `#` comments; Google-style docstrings; PEP 604 unions.

Stub: add the classes, exceptions, and `_Headers` alias to `_vertebra.pyi` and `__all__` in sorted position.

Test helpers, `src/py/tests/unit/_wire.py`:

- `WireRequest(msgspec.Struct, frozen=True, gc=False)`: `method`, `target`, `headers: tuple[tuple[str, str], ...]`, `body: bytes`, with `header(name)`.
- `WireResponse(msgspec.Struct, frozen=True, gc=False)`: `status: int = 200`, `headers: tuple[tuple[str, str], ...] = ()`, `chunks: tuple[bytes, ...] = ()`, `delay_s: float = 0.0`, `hold_open: bool = False`.
- `WireServer`: async context manager over `asyncio.start_server` on `127.0.0.1:0`; `WireServer(handler)` where `handler(WireRequest) -> WireResponse | Awaitable[WireResponse]`; attributes `url`, `requests`, `connections`. It writes chunked transfer encoding, one chunk per item, flushing each.
- `StubRequester`: implements both requester protocols in process; `StubRequester(handler)` where `handler(method, url, headers, body) -> HttpResponse`; records `calls`.

## Edge Cases & Error Semantics

| Case | Behavior |
| --- | --- |
| `request` outside a running loop | `RuntimeError` from `get_running_loop` |
| Writable `bytearray` body | Copied before the task is spawned |
| `timeout_s <= 0` or non-finite | `ValueError` |
| `address_policy` not `any` or `public` | `ValueError` |
| Invalid PEM in `ca_certificates` | `ValueError` |
| Task awaiting `request` is cancelled | Tokio task aborted, permit released |
| Client used from two event loops in two threads | Each call resolves on its own loop |
| `next_chunk` awaited twice concurrently | Second call raises `RuntimeError` |
| `next_events` after `next_chunk` on one stream | `RuntimeError("stream already read as bytes")` |
| `HttpResponse(...)` built in Python | Usable by `StubRequester` |

## Public-Seam Test Blueprint

`src/py/tests/unit/utils/test_http_client.py`, `@pytest.mark.anyio`, using `WireServer`:

- `test_async_request_round_trip` — method, headers, body echoed; `response.header("content-type")`; lowercase names.
- `test_sync_request_round_trip_releases_gil` — a second thread makes progress during a delayed response.
- `test_keep_alive_reuses_connection` — `server.connections == 1` after three requests.
- `test_default_headers_and_per_request_override`.
- `test_stream_next_chunk_yields_in_order_then_none`.
- `test_stream_next_events_decodes_sse_across_chunk_splits` — the BOM and CRLF fixture from t02.
- `test_stream_close_stops_server_write` — server observes the disconnect.
- `test_pool_timeout_is_not_timeout_error` — `max_connections=1`; asserts `HttpPoolTimeoutError`, `not isinstance(err, TimeoutError)`, `not isinstance(err, ConnectionError)`.
- `test_read_timeout_is_timeout_error` and `test_connect_refused_is_connection_error`.
- `test_response_over_limit_raises`.
- `test_public_address_policy_rejects_loopback`.
- `test_cancelled_request_releases_permit`.
- `test_client_shared_across_two_event_loops` — two threads, each `asyncio.run`, one client.
- `test_raise_for_status_carries_status_code`.
- `test_stub_requester_satisfies_protocols`.

Rust `#[cfg(test)]` in `http_client.rs`: `outbound_error_mapping_table` asserts the Python type and bases for each `OutboundError` variant.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-py --all-targets -- -D warnings
make dev
uv run --no-sync python -m mypy.stubtest vertebra._vertebra
uv run --no-sync ruff check src/py/vertebra/utils/http_client.py src/py/tests/unit/_wire.py src/py/tests/unit/utils/test_http_client.py
uv run --no-sync mypy src/py/vertebra/utils/http_client.py
uv run --no-sync pytest src/py/tests/unit/utils/test_http_client.py -q
```

`make dev` rebuilds `_vertebra`; Python tests and `stubtest` need it after every Rust edit. The single-crate form is `uv run --no-sync maturin develop --uv -m src/rs/vertebra-py/Cargo.toml`.

## Acceptance Criteria

- All listed tests pass on CPython 3.12; `test_client_shared_across_two_event_loops` also passes under 3.14t when available.
- `stubtest` reports no error for `vertebra._vertebra`.
- No `Python::attach` call on a Tokio thread in `http_client.rs`.
- Measurement: `uv run --no-sync python -m timeit` over 2,000 sequential loopback GETs records microseconds per request for `AsyncHttpClient.request` and for the `httpx.AsyncClient` it replaces; both numbers go in Notes.

## Notes & Discoveries

- Classes, exceptions, stub, facade, `_wire.py` helpers, and 21 tests landed. The HTTP exception hierarchy is defined once from a small Python source executed with `__name__ = "vertebra._vertebra"` (`errors.rs::http_exception_types`), because `ProviderHTTPError.__init__(status_code)` needs a Python-level `__init__`. `HttpStatusError.__init__(message, status_code)` is declared in the stub.
- `StubRequester` is async only; `SyncStubRequester` covers `SyncHttpRequester`. `WireServer.handler` is a public attribute so tests can swap handlers without restarting.
- Added a `follow_redirects` getter on both clients (t14 needs it). The constructor carries an explicit `text_signature` because PyO3 renders `Some(30.0)` as `...`, which stubtest rejected.
- `vertebra-py` clippy with `-D warnings` fails only on a pre-existing `telemetry.rs:413` `chunks_exact` lint outside this chapter; `http_client.rs`, `provider_stream.rs`, and `errors.rs` produce no warnings. stubtest reports no errors for chapter symbols (remaining stubtest errors are other chapters' `SpanRing`, SSE hub, and `TopicSubscription` symbols).
- Measurement, 2,000 sequential loopback GETs, server on the same loop: `AsyncHttpClient` 230 µs/request, `httpx.AsyncClient` 531 µs, `httpx2.AsyncClient` 506 µs. Load average 5.0-14.2 during the session; measurements use the debug `_vertebra` build (`make dev-ext EXT=core`), CPython 3.12, macOS arm64.

[^chapter-spec]: [Chapter spec](../spec.md), sections 2.3, 2.5, and 2.7.
