---
type: Task
id: "ch05:t02"
chapter_id: ch05-http-lame-duck-h2-otlp
title: "Add boxed ResponseBody and streaming HTTP/2 request pass-through"
description: "Convert ResponseBody to a 3-variant enum with a boxed streaming variant, add OwnedAdmissionPermit, and add Rust-level streaming service mounts on ServerState bypassing collect_request_body for streaming gRPC and Arrow Flight routes."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: full
depends_on:
  - "ch05:t01"
read_set:
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-http/src/backpressure.rs
  - crates/vertebra-http/src/grpc.rs
  - crates/vertebra-http/src/server.rs
  - crates/vertebra-http/src/response/mod.rs
  - crates/vertebra-http/src/response/encode.rs
  - crates/vertebra-http/src/response/intercepts.rs
  - crates/vertebra-http/src/response/ws_upgrade.rs
  - crates/vertebra-http/src/response/zpages.rs
  - crates/vertebra-http/src/response/tests.rs
  - crates/vertebra-http/src/asgi_ws.rs
  - crates/vertebra-http/src/realtime.rs
  - crates/vertebra-http/src/http3.rs
  - crates/vertebra-http/tests/it/main.rs
  - crates/vertebra-http/tests/it/grpc_wire.rs
files:
  - crates/vertebra-http/src/body.rs
  - crates/vertebra-http/src/backpressure.rs
  - crates/vertebra-http/src/grpc.rs
  - crates/vertebra-http/src/server.rs
  - crates/vertebra-http/src/response/mod.rs
  - crates/vertebra-http/src/response/encode.rs
  - crates/vertebra-http/src/response/intercepts.rs
  - crates/vertebra-http/src/response/ws_upgrade.rs
  - crates/vertebra-http/src/response/zpages.rs
  - crates/vertebra-http/src/asgi_ws.rs
  - crates/vertebra-http/src/realtime.rs
  - crates/vertebra-http/src/http3.rs
  - crates/vertebra-http/src/lib.rs
tests:
  - crates/vertebra-http/src/response/tests.rs
  - crates/vertebra-http/tests/it/main.rs
  - crates/vertebra-http/tests/it/h2_streaming_passthrough.rs
estimated_loc: 480
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "3eb3cc803"
last_verified_commit: "3eb3cc803"
last_verified_at: "2027-01-02T02:56:00Z"
verification_evidence:
  - "cargo clippy -p vertebra-http --no-default-features --features tls --all-targets -- -D warnings (exit 0)"
  - "cargo check -p vertebra-http --features tls,http3,compression --all-targets (exit 0)"
  - "cargo test -p vertebra-http --no-default-features --features tls --lib response::tests --quiet (34 passed)"
  - "cargo test -p vertebra-http --no-default-features --features tls --test it -- h2_streaming grpc_wire streaming_body --quiet (36 passed)"
sources:
  - id: ch05-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md
    title: "Chapter 05 specification"
  - id: http-body
    resource: repo:crates/vertebra-http/src/body.rs::ResponseBody
    title: "Existing ResponseBody and FrameReceiver implementation"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::dispatch_request_inner
    title: "Ingress dispatch pipeline and collect_request_body seam"
  - id: http-server
    resource: repo:crates/vertebra-http/src/server.rs::ServerState
    title: "ServerState shared across request handlers"
  - id: http-backpressure
    resource: repo:crates/vertebra-http/src/backpressure.rs::AdmissionPermit
    title: "Backpressure admission permit lifecycle"
  - id: http-grpc
    resource: repo:crates/vertebra-http/src/grpc.rs::build_grpc_trailers
    title: "gRPC framing, content-type detection, and trailers"
  - id: http-h3
    resource: repo:crates/vertebra-http/src/http3.rs
    title: "HTTP/3 response body forwarding match arms"
tags:
  - http
  - http2
  - grpc
  - streaming
  - rust
---

# Add Boxed `ResponseBody` and Streaming HTTP/2 Request Pass-Through

## Objective & Scope Boundary

Add a zero-overhead boxed `ResponseBody` variant and a Rust-level streaming HTTP/2 request-body pass-through mount on `ServerState` per [`spec.md`](../spec.md) (`R07.3`) [^ch05-spec]. Registered streaming gRPC, `tonic`, and Arrow Flight mounts bypass `collect_request_body` while preserving `JwksVerifier`, `BackpressureController`, `validate_grpc_timeout`, `extract_trace_context`, and access logging. Do not add `opentelemetry-otlp` or touch `Cargo.toml` dependencies (`ch05:t03`).

## Bounded Read Manifest

- `crates/vertebra-http/src/body.rs` — `ResponseBody`, `FrameReceiver`, `full_body`, `stream_body` [^http-body].
- `crates/vertebra-http/src/backpressure.rs` — `BackpressureController` and `AdmissionPermit` [^http-backpressure].
- `crates/vertebra-http/src/grpc.rs` — gRPC framing, wire format, timeout parsing, and trailers [^http-grpc].
- `crates/vertebra-http/src/server.rs` — `ServerState` fields and builder methods [^http-server].
- `crates/vertebra-http/src/response/{mod.rs,encode.rs,intercepts.rs,ws_upgrade.rs,zpages.rs,tests.rs}` — `Either::Left`/`Either::Right` call sites and `dispatch_request_inner` [^http-response].
- `crates/vertebra-http/src/asgi_ws.rs`, `src/realtime.rs`, `src/http3.rs` — remaining `Either::Left`/`Either::Right` conversions [^http-h3].
- `crates/vertebra-http/tests/it/main.rs` and `tests/it/grpc_wire.rs` — integration test harness and gRPC test patterns.

## Symbol & Signature Contracts

Reference `spec.md` §2.2 for overall architecture [^ch05-spec]. Define the exact public surface below:

- **`crates/vertebra-http/src/body.rs`**:
  - `pub type BoxError = Box<dyn std::error::Error + Send + Sync>;`
  - `pub type BoxBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;`
  - `pub enum ResponseBody { Full(Full<Bytes>), Stream(FrameReceiver), Boxed(BoxBody) }`
  - `pub fn full_body(bytes: impl Into<Bytes>) -> ResponseBody`
  - `pub fn stream_body(rx: mpsc::Receiver<Result<Frame<Bytes>, Infallible>>) -> ResponseBody`
  - `pub fn boxed_body<B>(body: B) -> ResponseBody where B: Body<Data = Bytes> + Send + 'static, B::Error: Into<BoxError>`
  - `pub fn with_drop_guard(self, on_drop: impl FnOnce() + Send + 'static) -> ResponseBody` (wraps `ResponseBody` in a lightweight `Send + 'static` `Body` adapter; unary fast paths never invoke it).
  - `pub struct PermitGuardBody` (`Send + 'static`, wrapped into `ResponseBody::Boxed`) holding `inner: ResponseBody`, `permit: Option<OwnedAdmissionPermit>`, and error-tracking flags: inspects initial response status (`is_server_error()`), initial `grpc-status` header, trailing `Frame::trailers` `grpc-status` header (non-`"0"` marks failure), and stream frame `Err` results, consuming `permit.take()` at most once across EOF, error, or early `Drop` (`record_failure()` on any HTTP 5xx / non-zero `grpc-status` / frame error, `record_success()` on clean EOF, and safe single release on early drop).
  - `pub enum StreamingBody { Incoming(hyper::body::Incoming), Buffered(Full<Bytes>) }` implementing `hyper::body::Body<Data = Bytes, Error = BoxError>` (allows both live HTTP/1/HTTP/2 `Incoming` streams and pre-buffered HTTP/3/test bodies without intermediate buffering on HTTP/2).
- **`crates/vertebra-http/src/backpressure.rs`**:
  - `pub struct OwnedAdmissionPermit` (holds `Arc<BackpressureController>`, `is_priority`, `probe_deadline`, releases in `Drop`, exposes `record_success(self)` and `record_failure(self)`).
  - `BackpressureController::try_acquire_owned_for_path(self: &Arc<Self>, path: &str) -> Result<OwnedAdmissionPermit, RejectionReason>`.
- **`crates/vertebra-http/src/server.rs` & `crates/vertebra-http/src/grpc.rs`**:
  - `pub struct StreamingRequestContext { pub peer_addr: SocketAddr, pub secure: bool, pub peer_identity: Option<Arc<ClientIdentity>>, pub trace_context: Option<W3cTraceContext>, pub grpc_timeout: Option<Duration> }` (inserted into `req.extensions_mut()`, alongside `Arc<ClientIdentity>` when `peer_identity` is `Some`).
  - `pub trait StreamingService: Send + Sync { fn call(&self, req: Request<StreamingBody>) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>>; }`
  - `pub struct StreamingServiceMount { pub path_prefix: String, pub service: Arc<dyn StreamingService> }`
  - `ServerState::with_streaming_service(mut self, path_prefix: impl Into<String>, service: Arc<dyn StreamingService>) -> Self` (normalizes prefix via `collapse_repeated_slashes`, sorts mounts longest-prefix-first; segment-boundary match identical to `StaticAssetMount::match_relative_path`).
  - `ServerState::match_streaming_service(&self, req_path: &str) -> Option<Arc<dyn StreamingService>>`.
- **`crates/vertebra-http/src/response/mod.rs`**:
  - Thread `peer_identity: Option<Arc<ClientIdentity>>` from `dispatch_request` into `dispatch_request_inner`.
  - In `dispatch_request_inner`, check `if !state.streaming_services.is_empty()` and `state.match_streaming_service(req_path)` AFTER `validate_content_type_headers` and BEFORE `BackpressureController` admission (and BEFORE `Router::resolve_method`):
    - When a streaming mount matches, acquire `OwnedAdmissionPermit` ONCE via `controller.try_acquire_owned_for_path(req_path).await` (never calling borrowed `try_acquire_for_path` first, avoiding double-acquiring).
    - Run `validate_grpc_timeout(parts)` when `is_grpc_request(parts)` (returning trailers-only `grpc-status: 3` on malformed timeout before invoking the service).
    - Populate `StreamingRequestContext` (`peer_addr`, `secure`, `peer_identity`, `extract_trace_context(&parts.headers)`, parsed `grpc-timeout`) in `parts.extensions` (and insert `Arc<ClientIdentity>` when `Some`).
    - Convert `RequestBodySource::Incoming(inc)` directly into `StreamingBody::Incoming(inc)` (zero buffering) and call `service.call(Request::from_parts(parts, streaming_body)).await`.
    - When an `OwnedAdmissionPermit` was acquired, wrap the returned `ResponseBody` in `PermitGuardBody` so outcome is recorded at most once on EOF, trailing `grpc-status` error, stream error, or early drop.
    - When no streaming mount matches, continue through the existing borrowed `try_acquire_for_path` -> `validate_grpc_timeout` -> `Router::resolve_method` -> `dispatch_routed_request` path unchanged.

## Edge Cases & Error Semantics

| Edge Case | Expected Behavior |
| --- | --- |
| Streaming mount path `/arrow.flight.protocol.FlightService` vs `/arrow.flight.protocol.FlightServiceExtra/DoGet` | Segment-boundary matching ensures `/arrow.flight.protocol.FlightService/DoGet` matches while `/arrow.flight.protocol.FlightServiceExtra/DoGet` misses. |
| Unauthorized request to streaming mount when `JwksVerifier` is configured (`required = true`) | Rejected with `401 Unauthorized` BEFORE streaming service invocation; body is never read. |
| Overloaded `BackpressureController` on streaming mount | Rejected with `503`/`429` (`retry-after: 1`) BEFORE streaming service invocation. |
| Malformed `grpc-timeout` header on native gRPC streaming mount | Rejected by `validate_grpc_timeout` with trailers-only `grpc-status: 3` BEFORE streaming service invocation. |
| Client disconnects mid-bidi stream | `StreamingBody` yields error/EOF and dropping `PermitGuardBody` releases the `OwnedAdmissionPermit` at most once, decrementing in-flight count immediately with zero leak. |
| Streaming gRPC response returns HTTP `200` with trailing `grpc-status: 13` (`Internal`) or stream frame `Err` | `PermitGuardBody` detects non-zero trailing `grpc-status` or stream error and calls `record_failure()` once (not `record_success()` on subsequent EOF/drop). |
| `!Sync` response body (for example `mpsc::Receiver` / `tonic::body::Body`) passed to `boxed_body` | Compiles cleanly because `BoxBody` aliases `UnsyncBoxBody<Bytes, BoxError>` and `boxed_body` requires only `Send + 'static`. |
| Non-streaming unary routes when `streaming_services` is empty | Branch predicts false (`is_empty()` check only); `ResponseBody::Full` and `ResponseBody::Stream` execute without `Box` allocation. |
| HTTP/3 response body forwarding (`http3.rs`) | `ResponseBody::Boxed` forwards data frames and trailers cleanly over QUIC; body errors map to `Http3Error::H3`. |
| Streaming response error frame from `BoxBody` | Propagates cleanly as `BoxError` so Hyper resets the HTTP/2 stream (`RST_STREAM`) without crashing the connection task. |

## Public-Seam Test Blueprint

Add `crates/vertebra-http/tests/it/h2_streaming_passthrough.rs` (registered in `crates/vertebra-http/tests/it/main.rs`):

1. **Bidirectional HTTP/2 Echo Streaming (`h2c` prior knowledge)**: Mount a `StreamingService` at `/test.StreamService` that reads 5-byte LPM gRPC frames incrementally from `Request<StreamingBody>` and writes echoed frames back via `boxed_body` BEFORE the client closes the request stream; assert the client receives frame 1 before sending frame 2 (proving `collect_request_body` was bypassed) and observes trailing `grpc-status: 0`.
2. **Client-Streaming Over HTTP/2 TLS (`ALPN h2` + mTLS)**: Stream multiple chunks totaling more than `payload_limits.max_body_size` (for example 256 KiB with `max_body_size = 32 KiB`) over TLS/mTLS HTTP/2 and verify the streaming service consumes all chunks incrementally and returns the exact byte count and `StreamingRequestContext` (`secure == true`, `peer_identity` matching client cert CN/fingerprint, `trace_context` matching incoming `traceparent`, `grpc_timeout` matching `grpc-timeout: 5S`).
3. **Middleware Preservation & `PermitGuardBody` Accounting on Streaming Mount**: Verify missing/invalid Bearer JWT fails with `401`, invalid `grpc-timeout` fails with `grpc-status: 3`, `BackpressureController` `in_flight` increments by exactly `1` (proving no double acquisition) while a stream is open, returns to `0` on completion/early drop, and records circuit-breaker failure once when trailing `grpc-status` is non-zero or a response stream yields `Err`.
4. **Unary Fast-Path & `ResponseBody` Unit Tests**: Update `crates/vertebra-http/src/response/tests.rs` to assert `ResponseBody::Full`, `ResponseBody::Stream`, and `ResponseBody::Boxed` behavior and verify unary routes still collect bodies and enforce `413` limits unchanged.

## Verification

```bash
cargo test -p vertebra-http --no-default-features --features tls response::tests && cargo test -p vertebra-http --no-default-features --features tls --test it -- h2_streaming grpc_wire streaming_body
```

## Acceptance Criteria

- `ResponseBody` is a 3-variant enum (`Full`, `Stream`, `Boxed` backed by `UnsyncBoxBody<Bytes, BoxError>`) implementing `hyper::body::Body` with `Send + 'static` bounds on `boxed_body`/`with_drop_guard` and zero extra allocation on `Full` and `Stream`.
- `ServerState::with_streaming_service` mounts Rust streaming handlers matched before `BackpressureController` admission (acquiring `OwnedAdmissionPermit` once, wrapped in `PermitGuardBody`), bypassing `collect_request_body` on HTTP/2 while preserving `JwksVerifier`, `validate_grpc_timeout`, `extract_trace_context`, `peer_identity` in `StreamingRequestContext`, and access logging.
- Bidirectional HTTP/2 test proves server yields response frame 1 before client closes request stream, plus trailing `grpc-status` headers.
- `http3` feature (`--features http3`) and default features compile cleanly against the new `ResponseBody` enum.

## Notes & Discoveries

- `http3.rs` pattern-matches `ResponseBody` directly around `send_response`; verify `cargo check -p vertebra-http --no-default-features --features http3` when implementing so the QUIC feature stays green.

[^ch05-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md` — Chapter 05 specification.
[^http-body]: `crates/vertebra-http/src/body.rs::ResponseBody` — Existing `ResponseBody` and `FrameReceiver` implementation.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::dispatch_request_inner` — Ingress dispatch pipeline and `collect_request_body` seam.
[^http-server]: `crates/vertebra-http/src/server.rs::ServerState` — `ServerState` shared across request handlers.
[^http-backpressure]: `crates/vertebra-http/src/backpressure.rs::AdmissionPermit` — Backpressure admission permit lifecycle.
[^http-grpc]: `crates/vertebra-http/src/grpc.rs::build_grpc_trailers` — gRPC framing, content-type detection, and trailers.
[^http-h3]: `crates/vertebra-http/src/http3.rs` — HTTP/3 response body forwarding match arms.
