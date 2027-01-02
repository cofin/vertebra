---
type: Spec
flow_id: vdp-stacked-prs
parent_flow: vdp-stacked-prs
chapter_id: ch05-http-lame-duck-h2-otlp
title: "HTTP Lame-Duck Drain, Streaming HTTP/2 Pass-Through & Rust OTLP"
description: "Wire Kubernetes lame-duck readiness draining, configurable TlsAcceptor ALPN, Rust-level streaming HTTP/2 request/response pass-through, and feature-gated OTLP gRPC tracing into vertebra-http."
status: stable
state: completed
planning_quality: standard
planning_degraded_reason: null
planning_status: complete
depends_on_chapters:
  - ch01-optional-pyo3-and-upgrades
replan_trigger: null
plan_revision: 2
plan_commit: "9e85026a8"
current_task: null
last_verified_checkpoint: "f5b9ec4d9"
last_reviewed_commit: f5b9ec4d9
generated:
  by: "flow/0.30.1"
  at: "2027-01-01T22:30:00Z"
verified:
  - by: "agent:code-reviewer"
    at: "2027-01-02T03:20:00Z"
    commit: "f5b9ec4d9"
  - by: "agent:spec-reviewer"
    at: "2027-01-01T23:21:01Z"
    commit: "9e85026a8"
sources:
  - id: root-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/spec.md
    title: "Master stacked-PR roadmap specification for vdp-stacked-prs"
  - id: http-cargo
    resource: repo:crates/vertebra-http/Cargo.toml
    title: "vertebra-http manifest, features, and optional dependencies"
  - id: http-config
    resource: repo:crates/vertebra-http/src/config/mod.rs::ServerConfig
    title: "ServerConfig, TlsConfig, and VERTEBRA_* environment parsing"
  - id: http-health
    resource: repo:crates/vertebra-http/src/health.rs::HealthEndpoint
    title: "Lock-free atomic liveness and readiness probe handler"
  - id: http-server
    resource: repo:crates/vertebra-http/src/server.rs::run_with_listener_state
    title: "HTTP accept loop, ServerState, and graceful connection drain"
  - id: http-tls
    resource: repo:crates/vertebra-http/src/tls.rs::TlsAcceptor
    title: "Rustls TLS acceptor, mTLS verification, and ALPN configuration"
  - id: http-body
    resource: repo:crates/vertebra-http/src/body.rs::ResponseBody
    title: "HTTP response body representation and FrameReceiver streaming"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::dispatch_request_inner
    title: "Ingress dispatch pipeline, JWKS/backpressure hooks, and body collection"
  - id: http-grpc
    resource: repo:crates/vertebra-http/src/grpc.rs::is_grpc_request
    title: "Native Hyper gRPC framing, wire format, and trailer helpers"
  - id: http-backpressure
    resource: repo:crates/vertebra-http/src/backpressure.rs::AdmissionPermit
    title: "Backpressure admission control and in-flight permit tracking"
  - id: http-main
    resource: repo:crates/vertebra-http/src/main.rs::init_tracing
    title: "vertebra-server entrypoint, signal handling, and tracing initialization"
  - id: core-telemetry
    resource: repo:crates/vertebra-core/src/telemetry.rs::W3cTraceContext
    title: "Zero-overhead W3C traceparent parser and formatter"
  - id: okf-ingress
    resource: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
    title: "OKF HTTP ingress, request pipeline, and environment configuration chapter"
  - id: okf-telemetry
    resource: repo:.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
    title: "OKF logging, trace context, and telemetry chapter"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical Rust lint and test feature lists"
tags:
  - http
  - http2
  - grpc
  - tls
  - otlp
  - telemetry
  - rust
---

# HTTP Lame-Duck Drain, Streaming HTTP/2 Pass-Through & Rust OTLP

<!-- truth: start -->
- Resolves GitHub issue `#726` (`R07`) inside `crates/vertebra-http` after `ch01-optional-pyo3-and-upgrades`, unblocking `ch07` (`pgwire` TLS ALPN) and `ch08` (Arrow Flight streaming HTTP/2 + OTLP).
- `ServerConfig.lame_duck_duration` (`VERTEBRA_LAME_DUCK_DURATION_MS`, default `0`) drives a pre-drain window in `server::run_with_listener_state_and_abort`: `HealthEndpoint` switches to `HealthState::Draining` (`/readyz` `503`, `/healthz` `200`) while the listener keeps accepting probes and completing requests before entering graceful drain; `SIGINT` and worker crashes fast-abort lame-duck while repeated `SIGTERM` stays ignored per process-group safety (`main.rs:757`).
- `TlsConfig.alpn_protocols: Option<Vec<Vec<u8>>>`, `TlsAcceptor::from_config_with_alpn`, and `ServerState::with_tls_acceptor` preserve default HTTP ALPN (`h2`, `http/1.1`) while allowing empty, `h2`-only, or `postgresql` ALPN and pre-built acceptors.
- `ResponseBody` becomes a 3-variant enum (`Full`, `Stream`, `Boxed` backed by `UnsyncBoxBody<Bytes, BoxError>`) preserving zero-allocation unary/stream fast paths while accepting `!Sync` `Send + 'static` HTTP/2 response streams (`tonic::body::Body`).
- `ServerState::with_streaming_service` registers Rust-level streaming request/response mounts matched in `response::dispatch_request_inner` BEFORE `BackpressureController` admission (single `OwnedAdmissionPermit` acquisition wrapped in `PermitGuardBody`), bypassing `collect_request_body` while preserving `JwksVerifier`, `validate_grpc_timeout`, `extract_trace_context`, `peer_identity`, and access logging.
- Cargo feature `otel-otlp` adds `crates/vertebra-http/src/otlp.rs` using workspace-aligned `opentelemetry-otlp` (`grpc-tonic`, zero `openssl`), wired to `W3cTraceContext`, `main.rs::init_tracing`, and `Makefile` `lint-rs`/`rs-test` features, verified against a zero-new-dev-dep Hyper HTTP/2 mock collector under `--no-default-features --features tls,otel-otlp`.
<!-- truth: end -->

## 1. Specification, Context & Provenance

### 1.1 Problem Statement & Scope

Kubernetes rollouts, Arrow Flight SQL (`ch08`), and pure-Rust PostgreSQL TLS listeners (`ch07`) expose four gaps in `crates/vertebra-http` [^root-spec]:

1. `HealthEndpoint` defines `HealthState::Draining` (`/readyz` `503`, `/healthz` `200`), yet `server::run_with_listener_state` never calls `set_state` and drops the TCP listener immediately on shutdown [^http-health][^http-server].
2. `TlsAcceptor::from_config` hardcodes `alpn_protocols = vec![b"h2", b"http/1.1"]`, preventing `vertebra-wire` (`ch07`) from reusing `TlsAcceptor` with empty or `postgresql` ALPN [^http-tls].
3. `dispatch_routed_request` calls `collect_request_body` before dispatch and `ResponseBody` aliases `Either<Full<Bytes>, FrameReceiver>`, blocking full-duplex streaming gRPC, `tonic`, and Arrow Flight services [^http-body][^http-response][^http-grpc].
4. `vertebra-http` has no pure-Rust OpenTelemetry OTLP gRPC tracing exporter wired to `W3cTraceContext` [^http-cargo][^http-main][^core-telemetry].

This chapter closes all four gaps inside `crates/vertebra-http` while keeping default features, zero-allocation HTTP/1.1 fast paths, and pure-Rust `--no-default-features` compilation intact.

### 1.2 Upstream Dependencies & Downstream Consumers

- **Depends on**: `ch01-optional-pyo3-and-upgrades` (workspace dependency upgrade baseline for `opentelemetry`, `opentelemetry_sdk`, `tracing-opentelemetry`, and `tonic 0.14`).
- **Unblocks**: `ch07-wire-pgwire-and-delta-sharing` (reuses configurable ALPN on `TlsAcceptor`) and `ch08-wire-arrow-flight-sql` (mounts streaming Arrow Flight HTTP/2 services via `ServerState::with_streaming_service` and reuses `otlp.rs`).

## 2. Requirements, Concrete Contracts & Architecture

### 2.1 Lame-Duck Readiness Window & Configurable ALPN (`ch05:t01`)

- **`ServerConfig` (`crates/vertebra-http/src/config/mod.rs`)**:
  - Add `pub lame_duck_duration: Duration` defaulting to `Duration::ZERO` [^http-config].
  - Parse `VERTEBRA_LAME_DUCK_DURATION_MS` in `ServerConfig::apply_limits_env` alongside `VERTEBRA_DRAIN_TIMEOUT_MS` (millisecond `u64`; `0` disables lame-duck).
- **Accept-Loop Shutdown State Machine (`crates/vertebra-http/src/server.rs`, `src/main.rs`)**:
  - Keep existing `run_with_listener`, `run_with_collector_state`, and `run_with_listener_state` signatures backward-compatible (delegating with `std::future::pending::<()>()` as `fast_abort`).
  - Add `run_with_listener_state_and_abort` and `run_with_collector_state_and_abort` accepting `(graceful_shutdown, fast_abort)`.
  - When `graceful_shutdown` resolves:
    1. Set `state.health_endpoint.set_state(HealthState::Draining)` immediately.
    2. If `!config.lame_duck_duration.is_zero()`, continue accepting connections (so `/readyz` returns `503 {"status":"draining"}`, `/healthz` returns `200 {"status":"draining"}`, and in-flight/late requests complete) until `lame_duck_duration` elapses or `fast_abort` resolves.
    3. Transition to `state.health_endpoint.set_state(HealthState::ShuttingDown)`, drop `listener`, and execute the existing `drain_timeout` graceful drain.
  - In `main.rs`, reconcile `main.rs:757` by keeping repeated `SIGTERM` ignored per process-group safety (process managers signal the whole group and escalate with `SIGKILL`): first `SIGTERM` fires `graceful_shutdown`; `SIGINT` (whether first signal or received during a `SIGTERM`-initiated lame-duck) fires `graceful_shutdown` and `fast_abort` while a subsequent `SIGINT` retains immediate cleanup + exit `130`; worker crash (`server_shutdown_token.cancelled()`) fires both `graceful_shutdown` and `fast_abort` [^http-main].
  - Keep `main.rs:1470` (`EmbeddedSupervisor::run`) aligned in the shutdown-helper refactor so the multi-process embedded supervisor compiles cleanly and preserves graceful shutdown.
- **Configurable TLS ALPN & Acceptor Injection (`crates/vertebra-http/src/config/mod.rs`, `src/tls.rs`, `src/server.rs`)**:
  - Add `pub alpn_protocols: Option<Vec<Vec<u8>>>` (default `None`) to `TlsConfig`, plus helper `TlsConfig::with_alpn_protocols(self, protocols: Vec<Vec<u8>>) -> Self`. Update both non-default `TlsConfig` struct literals (`crates/vertebra-http/src/config/mod.rs:406` and `crates/vertebra-http/tests/it/tls.rs:289`) alongside `Default`.
  - Add `TlsAcceptor::from_config_with_alpn(cfg: &TlsConfig, alpn_protocols: Vec<Vec<u8>>) -> Result<Self, BoxError>`.
  - `TlsAcceptor::from_config(cfg)` uses `cfg.alpn_protocols.clone().unwrap_or_else(|| vec![b"h2".to_vec(), b"http/1.1".to_vec()])`, so `None` preserves HTTP ALPN, `Some(vec![])` advertises no ALPN, `Some(vec![b"h2".to_vec()])` negotiates HTTP/2-only TLS, and `Some(vec![b"postgresql".to_vec()])` negotiates PostgreSQL TLS [^http-tls].
  - Add `#[cfg(feature = "tls")] pub tls_acceptor: Option<TlsAcceptor>` and `#[cfg(feature = "tls")] pub fn with_tls_acceptor(mut self, acceptor: TlsAcceptor) -> Self` to `ServerState`; `run_with_listener_state_and_abort` uses `state.tls_acceptor` when pre-supplied and otherwise constructs `TlsAcceptor::from_config` from `ServerConfig.tls` (honoring `alpn_protocols`).

### 2.2 Streaming HTTP/2 Pass-Through & Boxed `ResponseBody` (`ch05:t02`)

- **Unified `ResponseBody` Enum (`crates/vertebra-http/src/body.rs`)**:
  - Define `pub type BoxError = Box<dyn std::error::Error + Send + Sync>;` and `pub type BoxBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;` so `!Sync` streaming bodies such as `tonic::body::Body` and Hyper `Incoming` wrap without requiring `Sync`.
  - Replace `pub type ResponseBody = Either<Full<Bytes>, FrameReceiver>;` with:
    ```rust
    pub enum ResponseBody {
        Full(Full<Bytes>),
        Stream(FrameReceiver),
        Boxed(BoxBody),
    }
    ```
  - Implement `hyper::body::Body` with `type Data = Bytes; type Error = BoxError;` using `#[inline]` dispatch for `Full` and `Stream` (zero heap allocation on existing unary/stream paths), plus `full_body`, `stream_body`, `boxed_body` (`B: Body<Data = Bytes> + Send + 'static`), `with_drop_guard` (`FnOnce() + Send + 'static`), and `From<Full<Bytes>>` / `From<FrameReceiver>`.
  - Update internal pattern matches across `http3.rs`, `asgi_ws.rs`, `realtime.rs`, and `response/{mod,encode,intercepts,ws_upgrade,zpages,tests}.rs` (`http3.rs` streams `ResponseBody::Boxed` frames and trailers identically to `Stream`).
- **Owned Backpressure Permit & `PermitGuardBody` (`crates/vertebra-http/src/backpressure.rs`, `src/body.rs`)**:
  - Add `OwnedAdmissionPermit` and `BackpressureController::try_acquire_owned_for_path(self: &Arc<Self>, path: &str) -> Result<OwnedAdmissionPermit, RejectionReason>` so long-lived streaming RPCs hold admission capacity until response body completion or drop [^http-backpressure].
  - Define `PermitGuardBody` (`Send + 'static`, boxed via `ResponseBody::Boxed`) wrapping a streaming mount's returned `ResponseBody` and `OwnedAdmissionPermit`: inspects initial HTTP status, initial/trailing `grpc-status` headers (non-`"0"` fails), and stream errors, recording `record_success()` or `record_failure()` at most once across EOF, error, or early drop.
- **Streaming Service Mount & Dispatch (`crates/vertebra-http/src/server.rs`, `src/response/mod.rs`, `src/grpc.rs`)**:
  - Define `pub enum StreamingBody { Incoming(hyper::body::Incoming), Buffered(Full<Bytes>) }` implementing `hyper::body::Body<Data = Bytes, Error = BoxError>` (zero intermediate buffering on HTTP/2 `Incoming`), `StreamingRequestContext { pub peer_addr: SocketAddr, pub secure: bool, pub peer_identity: Option<Arc<ClientIdentity>>, pub trace_context: Option<W3cTraceContext>, pub grpc_timeout: Option<Duration> }`, and `pub trait StreamingService: Send + Sync { fn call(&self, req: Request<StreamingBody>) -> Pin<Box<dyn Future<Output = HttpResponse> + Send>>; }`.
  - Add `ServerState::with_streaming_service(mut self, path_prefix: impl Into<String>, service: Arc<dyn StreamingService>) -> Self` storing segment-boundary prefix mounts sorted by longest prefix first (zero cost when empty: `if !state.streaming_services.is_empty()`).
  - Thread `peer_identity: Option<Arc<ClientIdentity>>` from `dispatch_request` into `dispatch_request_inner`.
  - In `dispatch_request_inner`, AFTER `allowed_hosts`, `JwksVerifier`, health/pprof/zpages/discovery/SSE/WS/CORS/OpenAPI/static intercepts, and `validate_content_type_headers`, match `state.match_streaming_service(req_path)` BEFORE `BackpressureController` admission so matched mounts acquire `try_acquire_owned_for_path` once (never double-acquiring with the unary borrowed `try_acquire_for_path`), run `validate_grpc_timeout` for native gRPC requests, bypass `Router::resolve_method` and `collect_request_body`, insert `StreamingRequestContext` (and `peer_identity` when `Some`) into `parts.extensions`, reconstruct `Request<StreamingBody>`, invoke `StreamingService::call`, and wrap the returned `ResponseBody` in `PermitGuardBody`.
  - Keep `Server` header injection, `Alt-Svc`, and `AccessLogger` emission identical through `dispatch_request`.

### 2.3 Feature-Gated Rust OTLP Tracing (`ch05:t03`)

- **Cargo Feature & CI Wiring (`crates/vertebra-http/Cargo.toml`, `Makefile`)**:
  - Add `otel-otlp = ["dep:opentelemetry", "dep:opentelemetry_sdk", "dep:opentelemetry-otlp", "dep:tracing-opentelemetry"]` using workspace-aligned `opentelemetry` / `opentelemetry_sdk` / `tracing-opentelemetry` / `tonic` versions (matching `Cargo.lock` after `ch01` upgrades) and `opentelemetry-otlp` with `default-features = false` and `features = ["grpc-tonic", "trace", "tls-webpki-roots"]` plus the post-`ch01` upgraded `opentelemetry-otlp` crate's `aws-lc` rustls TLS feature verified against `Cargo.lock` (never `openssl`, zero `pyo3`).
  - Add `vertebra-http/otel-otlp` to `Makefile` `lint-rs` (`_lint-fix` + `lint-rs`) and `rs-test` (`rust_test_run_nextest` + `rust_test_run_cargo`, plus `rs-coverage`) `--features` lists so CI continuously lints and tests `otel-otlp` [^makefile].
- **Reusable OTLP Module (`crates/vertebra-http/src/otlp.rs`)**:
  - `OtlpConfig { endpoint: String, service_name: String, headers: Vec<(String, String)>, export_timeout: Duration }` with `OtlpConfig::from_env() -> Option<Self>` reading `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME` (default `"vertebra-http"`), `OTEL_EXPORTER_OTLP_TRACES_HEADERS` / `OTEL_EXPORTER_OTLP_HEADERS`, and `OTEL_EXPORTER_OTLP_TIMEOUT` (ms, default `10_000`).
  - `OtlpGuard` owning `SdkTracerProvider` with `force_flush()` and idempotent `shutdown()` invoked on `Drop`.
  - `build_otlp_layer<S>(config: &OtlpConfig) -> Result<(OpenTelemetryLayer<S, SdkTracer>, OtlpGuard), OtlpError>` usable by both `main.rs` and downstream pure-Rust crates (`ch08` `vertebra-wire`).
  - `w3c_to_otel_context(ctx: &W3cTraceContext) -> opentelemetry::Context` and `attach_w3c_parent(span: &tracing::Span, ctx: Option<&W3cTraceContext>)` converting `vertebra_core::telemetry::W3cTraceContext` into remote `SpanContext` parent links.
- **Ingress, Binary & Mock Collector Wiring (`crates/vertebra-http/src/response/mod.rs`, `src/main.rs`, `tests/it/otlp_export.rs`)**:
  - Under `#[cfg(feature = "otel-otlp")]`, instrument `dispatch_request` with an `http.server.request` tracing span recording `http.request.method`, `url.path`, and `http.response.status_code`, attaching the parsed `W3cTraceContext` parent via `attach_w3c_parent`.
  - Update `main.rs::init_tracing` to compose `tracing_subscriber::registry()` with `EnvFilter`, compact or JSON `fmt` layer, and optional `otlp` layer when `OtlpConfig::from_env()` is `Some`, returning `Option<OtlpGuard>` and flushing before exit.
  - Serve the local mock `POST /opentelemetry.proto.collector.trace.v1.TraceService/Export` collector directly over Hyper HTTP/2 (`hyper::server::conn::http2::Builder`) using `vertebra_http::grpc::{decode_grpc_frames, build_grpc_response_with_trailers}` with zero new dev-dependencies.

### Non-Goals / Out-of-Scope

- Do not add `tonic` or `arrow-flight` service implementations to `vertebra-http` (`ch08` owns Flight services in `vertebra-wire`).
- Do not change default `ServerConfig.lame_duck_duration` away from `0` (existing tests and single-node deployments keep immediate drain).
- Do not enable `otel-otlp` in `default` features of `vertebra-http` (keeps default binary lean and zero-overhead).
- Do not alter Python telemetry packages (`python/vertebra/telemetry/`).

### Failure Modes & Invariants

- **Worker Crash During Lame-Duck**: If embedded or SHM workers crash, lame-duck must fast-abort immediately so load balancers do not route traffic to a dead worker pool for `lame_duck_duration`.
- **No Unbounded Buffering on Streaming Mounts**: Registered streaming services must never pass through `collect_request_body`; client chunks stream incrementally while the client holds the stream open.
- **Zero Regression on Unary Fast Path**: When `streaming_services` is empty and `otel-otlp` is disabled, HTTP/1.1 and unary HTTP/2 paths incur zero extra heap allocations, locks, or `Box` indirections.
- **Fail-Soft OTLP Startup / Shutdown**: Unset `OTEL_EXPORTER_OTLP_ENDPOINT` disables OTLP export cleanly; unreachable collectors log a warning and never panic or block `main.rs` shutdown past `export_timeout`.
- **ALPN Isolation**: Default `TlsConfig` (`alpn_protocols: None`) keeps `[b"h2", b"http/1.1"]` so HTTP/2 and HTTP/3 tests are unaffected; empty or custom ALPN only activates when explicitly configured.

## 3. Documentation & OKF Knowledge Plan

Status: `[3/3 files documented]`

| Target File | Kind | Task | Update Summary |
| --- | --- | --- | --- |
| `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` | OKF | `ch05:t03` | Document `lame_duck_duration` (`VERTEBRA_LAME_DUCK_DURATION_MS`), `TlsConfig.alpn_protocols`, streaming HTTP/2 service mounts, `ResponseBody::Boxed`, and `otel-otlp` [^okf-ingress]. |
| `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` | OKF | `ch05:t03` | Document `vertebra_http::otlp` (`OtlpConfig`, `build_otlp_layer`, `W3cTraceContext` parent bridge, `OTEL_EXPORTER_OTLP_*` env vars) [^okf-telemetry]. |
| `docs/usage/server-and-workers.md` | User Docs | `ch05:t03` | Document `VERTEBRA_LAME_DUCK_DURATION_MS` Kubernetes rollout recipe and `otel-otlp` Rust tracing setup. |

## 4. Requirement-to-Task Traceability Matrix

| Req ID | Capability | Task | Verification |
| --- | --- | --- | --- |
| `R07.1` | Lame-duck readiness window (`VERTEBRA_LAME_DUCK_DURATION_MS`, `/readyz` `503`, `/healthz` `200`, fast-abort) | `ch05:t01` | Integration test in `crates/vertebra-http/tests/it/server.rs` verifying `/readyz` `503`, `/healthz` `200`, in-flight completion, and fast-abort |
| `R07.2` | Configurable ALPN on `TlsConfig` / `TlsAcceptor` (`h2`/`http/1.1`, empty, `postgresql`) | `ch05:t01` | TLS handshake integration tests in `crates/vertebra-http/tests/it/tls.rs` asserting negotiated ALPN |
| `R07.3` | Boxed `ResponseBody` + Rust streaming HTTP/2 request pass-through preserving JWKS/backpressure/timeout/trace | `ch05:t02` | Full-duplex HTTP/2 client-streaming and bidi-streaming tests in `crates/vertebra-http/tests/it/h2_streaming_passthrough.rs` |
| `R07.4` | Feature-gated pure-Rust `otel-otlp` (`grpc-tonic`) wired to `W3cTraceContext` + OKF/docs sync | `ch05:t03` | Local mock OTLP collector test in `crates/vertebra-http/tests/it/otlp_export.rs` under `--no-default-features --features tls,otel-otlp` |

## 5. Implementation Plan

- [x] [ba1199d] `ch05:t01` — Add lame-duck shutdown drain state machine and configurable `TlsAcceptor` ALPN (`tasks/t01-lame-duck-and-alpn.md`)
- [x] [3eb3cc8] `ch05:t02` — Add boxed `ResponseBody` and Rust streaming HTTP/2 request/response pass-through (`tasks/t02-h2-streaming-passthrough.md`)
- [x] [6e515d6] `ch05:t03` — Add feature-gated pure-Rust `otel-otlp` tracing layer and sync OKF/user docs (`tasks/t03-rust-otlp-tracing-and-docs.md`)

### Fast Chapter Check (`< 60s`)

```bash
cargo fmt --all -- --check && cargo clippy -p vertebra-http --no-default-features --features tls,otel-otlp --all-targets -- -D warnings && cargo test -p vertebra-http --no-default-features --features tls,otel-otlp --test it -- lame_duck alpn h2_streaming otlp_export && make review-check
```

## 6. Current State & Remaining Plan Snapshot

- **State**: `completed` (`status: stable`, `plan_revision: 2`, `plan_commit: "9e85026a8"`, `last_verified_checkpoint: "f5b9ec4d9"`, `last_reviewed_commit: "f5b9ec4d9"`).
- **Progress**: `3/3` tasks completed, verified, and approved across independent conformance, quality, and HTTP ingress reviews (`ch05:t01`..`ch05:t03`).
- **Next Task**: None (chapter closed).

[^root-spec]: `.agents/bundles/specs/vdp-stacked-prs/spec.md` — Master stacked-PR roadmap specification for `vdp-stacked-prs`.
[^http-cargo]: `crates/vertebra-http/Cargo.toml` — `vertebra-http` manifest, features, and optional dependencies.
[^http-config]: `crates/vertebra-http/src/config/mod.rs::ServerConfig` — `ServerConfig`, `TlsConfig`, and `VERTEBRA_*` environment parsing.
[^http-health]: `crates/vertebra-http/src/health.rs::HealthEndpoint` — Lock-free atomic liveness and readiness probe handler.
[^http-server]: `crates/vertebra-http/src/server.rs::run_with_listener_state` — HTTP accept loop, `ServerState`, and graceful connection drain.
[^http-tls]: `crates/vertebra-http/src/tls.rs::TlsAcceptor` — Rustls TLS acceptor, mTLS verification, and ALPN configuration.
[^http-body]: `crates/vertebra-http/src/body.rs::ResponseBody` — HTTP response body representation and `FrameReceiver` streaming.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::dispatch_request_inner` — Ingress dispatch pipeline, JWKS/backpressure hooks, and body collection.
[^http-grpc]: `crates/vertebra-http/src/grpc.rs::is_grpc_request` — Native Hyper gRPC framing, wire format, and trailer helpers.
[^http-backpressure]: `crates/vertebra-http/src/backpressure.rs::AdmissionPermit` — Backpressure admission control and in-flight permit tracking.
[^http-main]: `crates/vertebra-http/src/main.rs::init_tracing` — `vertebra-server` entrypoint, signal handling, and tracing initialization.
[^core-telemetry]: `crates/vertebra-core/src/telemetry.rs::W3cTraceContext` — Zero-overhead W3C `traceparent` parser and formatter.
[^okf-ingress]: `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` — OKF HTTP ingress, request pipeline, and environment configuration chapter.
[^okf-telemetry]: `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` — OKF logging, trace context, and telemetry chapter.
[^makefile]: `Makefile` — Canonical Rust lint and test feature lists.
