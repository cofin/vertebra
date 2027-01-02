---
type: Task
id: "ch05:t03"
chapter_id: ch05-http-lame-duck-h2-otlp
title: "Add feature-gated Rust otel-otlp tracing layer and sync docs"
description: "Add Cargo feature otel-otlp with opentelemetry-otlp (grpc-tonic), expose a reusable pure-Rust OTLP layer wired to W3cTraceContext and main.rs, test against a local mock OTLP collector, and update OKF and usage docs."
status: stable
state: completed
priority: P1
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch05:t01"
  - "ch05:t02"
read_set:
  - Cargo.toml
  - Makefile
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/lib.rs
  - crates/vertebra-http/src/main.rs
  - crates/vertebra-http/src/response/mod.rs
  - crates/vertebra-http/src/access_log.rs
  - crates/vertebra-http/src/grpc.rs
  - crates/vertebra-core/src/telemetry.rs
  - crates/vertebra-http/tests/it/main.rs
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - docs/usage/server-and-workers.md
files:
  - Makefile
  - crates/vertebra-http/Cargo.toml
  - crates/vertebra-http/src/otlp.rs
  - crates/vertebra-http/src/lib.rs
  - crates/vertebra-http/src/main.rs
  - crates/vertebra-http/src/response/mod.rs
  - .agents/bundles/knowledge/architecture/http/ingress-and-routing.md
  - .agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
  - docs/usage/server-and-workers.md
tests:
  - crates/vertebra-http/tests/it/main.rs
  - crates/vertebra-http/tests/it/otlp_export.rs
estimated_loc: 340
plan_revision: 2
plan_commit: "9e85026a8"
claimed_by: null
claimed_at: null
commit: "6e515d6d8"
last_verified_commit: "6e515d6d8"
last_verified_at: "2027-01-02T02:56:00Z"
verification_evidence:
  - "cargo clippy --offline -p vertebra-http --no-default-features --features tls,otel-otlp --all-targets -- -D warnings (exit 0)"
  - "cargo check --offline -p vertebra-http --no-default-features (exit 0)"
  - "cargo check --offline -p vertebra-http --features tls,http3,compression,otel-otlp --all-targets (exit 0)"
  - "cargo test --offline -p vertebra-http --no-default-features --features tls,otel-otlp --lib otlp::tests --quiet (2 passed)"
  - "cargo test --offline -p vertebra-http --no-default-features --features tls,otel-otlp --test it -- lame_duck alpn h2_streaming grpc_wire streaming_body otlp_export --quiet (41 passed)"
  - "flow okf validate --strict --json (190 files, 0 errors, 0 warnings)"
  - "make review-check (exit 0)"
sources:
  - id: ch05-spec
    resource: repo:.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md
    title: "Chapter 05 specification"
  - id: http-cargo
    resource: repo:crates/vertebra-http/Cargo.toml
    title: "vertebra-http feature flags and optional dependencies"
  - id: http-main
    resource: repo:crates/vertebra-http/src/main.rs::init_tracing
    title: "Binary tracing subscriber initialization"
  - id: http-response
    resource: repo:crates/vertebra-http/src/response/mod.rs::dispatch_request
    title: "Top-level request dispatch entrypoint"
  - id: core-telemetry
    resource: repo:crates/vertebra-core/src/telemetry.rs::W3cTraceContext
    title: "W3C traceparent bytes and parser"
  - id: okf-ingress
    resource: repo:.agents/bundles/knowledge/architecture/http/ingress-and-routing.md
    title: "OKF HTTP ingress chapter"
  - id: okf-telemetry
    resource: repo:.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md
    title: "OKF telemetry chapter"
  - id: docs-server
    resource: repo:docs/usage/server-and-workers.md
    title: "User guide for vertebra-server configuration and rollout"
  - id: http-grpc
    resource: repo:crates/vertebra-http/src/grpc.rs::build_grpc_response_with_trailers
    title: "Native Hyper HTTP/2 gRPC frame decoder and trailer response builder"
  - id: makefile
    resource: repo:Makefile
    title: "Canonical Rust lint and test feature lists"
tags:
  - otlp
  - telemetry
  - tracing
  - http
  - docs
  - rust
---

# Add Feature-Gated Rust `otel-otlp` Tracing Layer and Sync Docs

## Objective & Scope Boundary

Add opt-in Cargo feature `otel-otlp` to `crates/vertebra-http` providing a reusable pure-Rust OTLP gRPC tracing layer wired to `W3cTraceContext` and `main.rs`, verify span export against a local mock OTLP collector without `python`, and synchronize OKF and user documentation for all of `ch05` (`R07.4`) [^ch05-spec].

## Bounded Read Manifest

- `Cargo.toml`, `Makefile`, and `crates/vertebra-http/Cargo.toml` — workspace `tonic` version, CI feature lists, and `vertebra-http` feature flags [^http-cargo][^makefile].
- `crates/vertebra-http/src/lib.rs`, `src/main.rs`, and `src/grpc.rs` — module exports, `init_tracing`, and `decode_grpc_frames` / `build_grpc_response_with_trailers` [^http-main][^http-grpc].
- `crates/vertebra-http/src/response/mod.rs` and `src/access_log.rs` — `dispatch_request` and `extract_trace_context` [^http-response].
- `crates/vertebra-core/src/telemetry.rs` — `W3cTraceContext` struct layout [^core-telemetry].
- `crates/vertebra-http/tests/it/main.rs` — integration test registration.
- `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md`, `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md`, and `docs/usage/server-and-workers.md` [^okf-ingress][^okf-telemetry][^docs-server].

## Contracts & Edge Cases

- **Cargo Dependencies & Makefile CI Features (`crates/vertebra-http/Cargo.toml`, `Makefile`)**:
  - Pin `opentelemetry`, `opentelemetry_sdk`, `opentelemetry-otlp`, and `tracing-opentelemetry` to the exact compatible versions resolved in `Cargo.lock` after `ch01` (aligned with workspace `tonic`).
  - Configure `opentelemetry-otlp` with `default-features = false` and `features = ["grpc-tonic", "trace", "tls-webpki-roots"]` plus the post-`ch01` upgraded `opentelemetry-otlp` crate's `aws-lc` rustls TLS feature verified against `Cargo.lock` (never `openssl`, zero `pyo3`), and `opentelemetry_sdk` with `features = ["rt-tokio", "trace"]`.
  - Feature gate: `otel-otlp = ["dep:opentelemetry", "dep:opentelemetry_sdk", "dep:opentelemetry-otlp", "dep:tracing-opentelemetry"]`; `tracing-subscriber` already includes `registry` via default features.
  - Add `vertebra-http/otel-otlp` to `Makefile` `lint-rs` (`_lint-fix` + `lint-rs`) and `rs-test` (`rust_test_run_nextest` + `rust_test_run_cargo`, plus `rs-coverage`) `--features` lists so `otel-otlp` is always checked by CI [^makefile].
- **Pure-Rust OTLP Helper (`crates/vertebra-http/src/otlp.rs`)**:
  - `pub struct OtlpConfig { pub endpoint: String, pub service_name: String, pub headers: Vec<(String, String)>, pub export_timeout: Duration }`.
  - `OtlpConfig::from_env() -> Option<Self>`: reads `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` falling back to `OTEL_EXPORTER_OTLP_ENDPOINT`; returns `None` when unset or blank; reads `OTEL_SERVICE_NAME` (default `"vertebra-http"`), parses comma-separated `k=v` pairs from `OTEL_EXPORTER_OTLP_TRACES_HEADERS` / `OTEL_EXPORTER_OTLP_HEADERS` (ignoring malformed entries), and `OTEL_EXPORTER_OTLP_TIMEOUT` in ms (default `10_000`).
  - `pub struct OtlpGuard`: holds `SdkTracerProvider`, exposes `force_flush(&self)` and `shutdown(&self)` (idempotent via `AtomicBool`), and invokes `shutdown()` on `Drop`.
  - `pub fn build_otlp_layer<S>(config: &OtlpConfig) -> Result<(OpenTelemetryLayer<S, SdkTracer>, OtlpGuard), OtlpError>` using `opentelemetry_otlp::SpanExporter::builder().with_tonic().with_endpoint(...)` and `SdkTracerProvider::builder().with_batch_exporter(...)`.
  - `pub fn w3c_to_otel_context(ctx: &W3cTraceContext) -> opentelemetry::Context` and `pub fn attach_w3c_parent(span: &tracing::Span, ctx: Option<&W3cTraceContext>)` setting `SpanContext::new(TraceId::from_bytes(ctx.trace_id), SpanId::from_bytes(ctx.span_id), TraceFlags::new(ctx.trace_flags), true, TraceState::default())` via `OpenTelemetrySpanExt::set_parent`.
- **Ingress & Binary Wiring (`response/mod.rs`, `main.rs`)**:
  - Under `#[cfg(feature = "otel-otlp")]`, `dispatch_request` creates an `info_span!("http.server.request", http.request.method = %parts.method, url.path = %parts.uri.path(), http.response.status_code = tracing::field::Empty)`, attaches `extract_trace_context(&parts.headers)` via `otlp::attach_w3c_parent`, instruments `dispatch_request_inner` via `.instrument(span)`, and records `http.response.status_code` on completion.
  - `main.rs::init_tracing() -> Option<OtlpGuard>` builds `tracing_subscriber::registry().with(filter).with(fmt_layer).with(otlp_layer).init()`; if `OtlpConfig::from_env()` is `Some` and initialization fails, logs a stderr warning and continues without OTLP; calls `guard.shutdown()` cleanly before returning from `main`.
- **Zero-New-Dev-Dep Mock OTLP Collector (`crates/vertebra-http/tests/it/otlp_export.rs`)**:
  - Serve `POST /opentelemetry.proto.collector.trace.v1.TraceService/Export` directly over Hyper HTTP/2 (`hyper::server::conn::http2::Builder` + `TokioIo`) using `vertebra_http::grpc::{decode_grpc_frames, build_grpc_response_with_trailers}` (returning an empty `ExportTraceServiceResponse` protobuf frame with `GrpcStatus::Ok` and `FLAG_TRAILERS`), requiring zero new dev-dependencies [^http-grpc].
- **Documentation Sync**:
  - Update `ingress-and-routing.md` (`VERTEBRA_LAME_DUCK_DURATION_MS`, `TlsConfig.alpn_protocols`, `ServerState::with_streaming_service`, `ResponseBody::Boxed`, `otel-otlp`), `logging-tracing-and-genai.md` (`vertebra_http::otlp` section + truth block), and `docs/usage/server-and-workers.md` in present tense with zero standalone `---` body rules.

## Test Matrix

| Case | Location | Assertion |
| --- | --- | --- |
| `OtlpConfig::from_env` parsing (traces endpoint override, blank unset -> `None`, headers, timeout) | `crates/vertebra-http/src/otlp.rs` | Config fields match env values; unset endpoint yields `None` |
| `w3c_to_otel_context` conversion from `W3cTraceContext` | `crates/vertebra-http/src/otlp.rs` | `TraceId`, `SpanId`, `TraceFlags`, and `is_remote() == true` match input bytes |
| End-to-end OTLP gRPC export against local Hyper HTTP/2 mock collector (`POST /opentelemetry.proto.collector.trace.v1.TraceService/Export`) | `crates/vertebra-http/tests/it/otlp_export.rs` | Mock collector decodes incoming LPM frames via `decode_grpc_frames` and responds via `build_grpc_response_with_trailers`; HTTP request with `traceparent: 00-<trace>-<span_id>-01` exports a span whose protobuf bytes contain exact 16-byte `trace_id`, 8-byte `parent_span_id`, and `http.server.request` name after `OtlpGuard::force_flush()` |
| Pure-Rust compilation without `python` or `mimalloc` | CLI verification | `cargo check -p vertebra-http --no-default-features --features tls,otel-otlp` and `--no-default-features` both succeed |

## Verification

```bash
cargo test -p vertebra-http --no-default-features --features tls,otel-otlp otlp::tests && cargo test -p vertebra-http --no-default-features --features tls,otel-otlp --test it -- otlp_export && cargo check -p vertebra-http --no-default-features && make review-check
```

## Acceptance Criteria

- Cargo feature `otel-otlp` compiles cleanly under `--no-default-features --features tls,otel-otlp` with zero `libpython` or `openssl` dependencies, `Makefile` `lint-rs`/`rs-test` include `vertebra-http/otel-otlp`, and default builds without `otel-otlp` remain unchanged.
- `vertebra_http::otlp::build_otlp_layer` and `attach_w3c_parent` are public pure-Rust helpers reusable by `vertebra-wire` (`ch08`).
- Local Hyper HTTP/2 mock OTLP collector integration test (using `decode_grpc_frames` and `build_grpc_response_with_trailers` with zero new dev-deps) proves real gRPC span export with preserved W3C `trace_id` and `parent_span_id` and clean flush on shutdown.
- OKF chapters `ingress-and-routing.md` and `logging-tracing-and-genai.md` plus `docs/usage/server-and-workers.md` are updated in present tense and pass validation.

[^ch05-spec]: `.agents/bundles/specs/vdp-stacked-prs/chapters/ch05-http-lame-duck-h2-otlp/spec.md` — Chapter 05 specification.
[^http-cargo]: `crates/vertebra-http/Cargo.toml` — `vertebra-http` feature flags and optional dependencies.
[^http-main]: `crates/vertebra-http/src/main.rs::init_tracing` — Binary tracing subscriber initialization.
[^http-response]: `crates/vertebra-http/src/response/mod.rs::dispatch_request` — Top-level request dispatch entrypoint.
[^core-telemetry]: `crates/vertebra-core/src/telemetry.rs::W3cTraceContext` — W3C `traceparent` bytes and parser.
[^okf-ingress]: `.agents/bundles/knowledge/architecture/http/ingress-and-routing.md` — OKF HTTP ingress chapter.
[^okf-telemetry]: `.agents/bundles/knowledge/domains/telemetry/logging-tracing-and-genai.md` — OKF telemetry chapter.
[^docs-server]: `docs/usage/server-and-workers.md` — User guide for `vertebra-server` configuration and rollout.
[^http-grpc]: `crates/vertebra-http/src/grpc.rs::build_grpc_response_with_trailers` — Native Hyper HTTP/2 gRPC frame decoder and trailer response builder.
[^makefile]: `Makefile` — Canonical Rust lint and test feature lists.
