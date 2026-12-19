---
type: Task
id: "ch02:t05"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize vertebra-http ingress proxy headers, multipart, unary gRPC, JWKS, and SHM reader"
description: "Eliminate double proxy-header stripping, double multipart parse allocation, unary gRPC task+mpsc wrapper, and verified JWT payload decode+re-encode, and pool shm_reader Vec/Bytes allocations."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t01"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-http/src/response/mod.rs
  - src/rs/vertebra-http/src/response/encode.rs
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/src/body.rs
  - src/rs/vertebra-http/src/grpc.rs
  - src/rs/vertebra-http/src/multipart.rs
  - src/rs/vertebra-http/src/jwks.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
files:
  - src/rs/vertebra-http/src/response/mod.rs
  - src/rs/vertebra-http/src/response/encode.rs
  - src/rs/vertebra-http/src/tls.rs
  - src/rs/vertebra-http/src/body.rs
  - src/rs/vertebra-http/src/grpc.rs
  - src/rs/vertebra-http/src/multipart.rs
  - src/rs/vertebra-http/src/jwks.rs
  - src/rs/vertebra-http/src/dispatcher/shm_reader.rs
tests:
  - src/rs/vertebra-http/src/response/tests.rs
  - src/rs/vertebra-http/tests/jwks_ingress.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
estimated_loc: 420
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and HTTP ingress shared contracts"
  - id: rs-http-resp
    resource: repo:src/rs/vertebra-http/src/response/mod.rs
    title: "Ingress dispatch_request double proxy-header stripping and JWKS hook"
  - id: rs-http-encode
    resource: repo:src/rs/vertebra-http/src/response/encode.rs
    title: "validate_multipart_request and build_response_with_offloads"
  - id: rs-http-tls
    resource: repo:src/rs/vertebra-http/src/tls.rs
    title: "normalize_trusted_proxy_headers and strip_untrusted_proxy_headers"
  - id: rs-http-grpc
    resource: repo:src/rs/vertebra-http/src/grpc.rs
    title: "build_grpc_response_with_trailers tokio::spawn and mpsc channel"
  - id: rs-http-jwks
    resource: repo:src/rs/vertebra-http/src/jwks.rs
    title: "JwksVerifier::verify_token decode and base64 re-encode"
  - id: rs-http-shm-reader
    resource: repo:src/rs/vertebra-http/src/dispatcher/shm_reader.rs
    title: "drain_worker per-batch Vec and Bytes allocations"
tags:
  - performance
  - rust
  - http
  - jwks
  - grpc
  - shm
---

# Task ch02:t05 — Optimize vertebra-http ingress proxy headers, multipart, unary gRPC, JWKS, and SHM reader

## Objective & Scope Boundary

Eliminate five high-frequency HTTP ingress bottlenecks in `vertebra-http`: duplicate proxy-header stripping, discarding a full multipart parse, spawning a Tokio task + `mpsc` channel for unary gRPC responses, decoding and re-encoding verified JWT payloads, and allocating per-drain `Vec`s and dual `Bytes` copies in `shm_reader.rs`[^ch-spec].

Scope covers only the eight listed files and three test files. Compression, CORS, HTTP/3, PubSub, WebTransport, and crate-wide cleanup belong to `ch02:t06`.

## Bounded Read Manifest

- `../spec.md` — Shared contracts for `FrameReceiver::from_frames`, `verify_headers_for_ingress`, and `validate_multipart_body`[^ch-spec].
- `src/rs/vertebra-http/src/response/mod.rs` — Inspect `dispatch_request` proxy-header stripping and JWKS verification hooks[^rs-http-resp].
- `src/rs/vertebra-http/src/response/encode.rs` — Inspect `validate_multipart_request` and `build_response_with_offloads`[^rs-http-encode].
- `src/rs/vertebra-http/src/tls.rs` — Inspect `strip_untrusted_proxy_headers` and `normalize_trusted_proxy_headers`[^rs-http-tls].
- `src/rs/vertebra-http/src/body.rs` & `src/rs/vertebra-http/src/grpc.rs` — Inspect `FrameReceiver`, `FrameReceiver::into_inner`, and `build_grpc_response_with_trailers`[^rs-http-grpc].
- `src/rs/vertebra-http/src/jwks.rs` — Inspect `JwksVerifier`, `inject_identity_headers`, and `verify_token`[^rs-http-jwks].
- `src/rs/vertebra-http/src/dispatcher/shm_reader.rs` — Inspect `run_worker_reader_*` and `drain_worker`[^rs-http-shm-reader].

## Contracts & Edge Cases

- **Single-pass proxy-header stripping (`src/rs/vertebra-http/src/response/mod.rs::dispatch_request`, `src/rs/vertebra-http/src/tls.rs`)**: Add a combined helper in `tls.rs` (preserving existing public `normalize_trusted_proxy_headers` and `strip_untrusted_proxy_headers`) that inspects `raw_tcp_peer` once: when `state.proxy_headers` is `None`, strip identity headers (and forwarding headers if `trusted_cidrs` is non-empty) in one pass instead of calling `remove_proxy_headers` twice. When `state.proxy_headers` is `Some`, strip untrusted identity headers once before `proxy_headers.apply`[^rs-http-resp][^rs-http-tls].
- **Zero-copy multipart validation (`src/rs/vertebra-http/src/response/encode.rs::validate_multipart_request`, `src/rs/vertebra-http/src/multipart.rs`)**: Re-export `validate_multipart_body` in `vertebra-http/src/multipart.rs` and call it from `validate_multipart_request` instead of `parse_multipart_body`. Preserve exact `400 Bad Request` and `413 Payload Too Large` responses[^rs-http-encode].
- **Zero-task unary gRPC (`src/rs/vertebra-http/src/body.rs::FrameReceiver`, `src/rs/vertebra-http/src/grpc.rs::build_grpc_response_with_trailers`, `src/rs/vertebra-http/src/response/encode.rs::build_response_with_offloads`)**: Back `FrameReceiver` with `enum FrameSource { Channel(mpsc::Receiver<Result<Frame<Bytes>, Infallible>>), Inline(VecDeque<Frame<Bytes>>) }` and add `FrameReceiver::from_frames(frames: VecDeque<Frame<Bytes>>) -> Self`. Update `build_grpc_response_with_trailers` to encode all frames into one `BytesMut` per frame (or single combined buffer) plus optional trailers directly into `FrameReceiver::from_frames` with zero `tokio::spawn` and zero `mpsc::channel`. Define explicit `FrameReceiver::into_inner` semantics for `Inline` (drain inline frames into a bounded `mpsc::channel` sized to `frames.len().max(1)` so existing callers never panic on `Inline`, or expose `try_into_channel() -> Option<...>` alongside a safe channel bridge), and update `build_response_with_offloads` to pass `Either::Right(stream_rx)` directly without calling `into_inner()`[^ch-spec][^rs-http-grpc][^rs-http-encode].
- **Pooled SHM response reader (`src/rs/vertebra-http/src/dispatcher/shm_reader.rs::drain_worker`)**: Pass reusable scratch buffers (`struct DrainScratch { completions, stream_frames, messages, slab: BytesMut }`) from `run_worker_reader_*` into `drain_worker`. Inside `drain_frames_with`, return `Bytes::new()` for empty `headers_raw` or `body` without allocating; copy non-empty slices into `scratch.slab` and split frozen `Bytes` views so a batch shares one backing allocation[^rs-http-shm-reader].
- **Zero-re-encode JWKS ingress (`src/rs/vertebra-http/src/jwks.rs::JwksVerifier`, `src/rs/vertebra-http/src/response/mod.rs::dispatch_request`)**:
  - Precompute per-`Algorithm` `Validation` structs in `JwksVerifier::from_config` so verification allocates zero `HashSet`/`Vec` configs per request.
  - Extract the verified base64url payload segment (`token.split('.').nth(1)`) trimmed of trailing `=` directly for `claims_header_value` instead of calling `serde_json::to_vec` + `base64::encode`.
  - Add `VerifiedJwtIngress { pub subject: Option<String>, pub claims_header_value: String }`, `JwksVerifier::verify_headers_for_ingress`, and `JwksVerifier::inject_ingress_identity_headers(&self, headers: &mut HeaderMap, verified: &VerifiedJwtIngress)` using a minimal `serde::Deserialize` visitor that enforces a JSON object and extracts only `sub`, wired into `src/rs/vertebra-http/src/response/mod.rs::dispatch_request`. Keep `verify_token`, `inject_identity_headers`, and `VerifiedJwtClaims` intact (using the direct base64url payload slice for `claims_header_value`)[^ch-spec][^rs-http-jwks].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Trusted and untrusted proxy peers with/without `proxy_headers` | `response/tests.rs` | Spoofed identity/forwarding headers are stripped in one pass; trusted XFCC headers still inject |
| Multipart valid, oversized file, oversized total, bad boundary | `response/tests.rs` | `validate_multipart_request` returns identical `200`/`400`/`413` outcomes without buffering parts |
| Unary gRPC frames + `FLAG_TRAILERS` + empty trailers | `grpc.rs` & `response/tests.rs` | `FrameReceiver::from_frames` streams exact LPM bytes and HTTP/2 trailers without spawning a Tokio task |
| Valid, expired, wrong-aud, wrong-iss, non-object JSON, padded base64 JWTs | `tests/jwks_ingress.rs` | `verify_headers_for_ingress` and `verify_token` enforce identical validation and emit identical unpadded base64url claims + `sub` headers |
| Pooled `shm_reader` unary bursts, empty bodies, streaming & pubsub | `dispatcher/tests.rs` | Reused scratch `Vec`s and `BytesMut` slabs produce bit-identical headers and bodies across sequential drains |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib -- response::tests grpc::tests jwks::tests dispatcher::tests tls::tests --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test jwks_ingress -- --quiet
```

## Acceptance Criteria

- [ ] `dispatch_request` performs proxy-header stripping at most once per request.
- [ ] `validate_multipart_request` validates uploads via `validate_multipart_body` with zero parsed-part allocation.
- [ ] `build_grpc_response_with_trailers` spawns zero Tokio tasks and creates zero `mpsc` channels while preserving its `Response<FrameReceiver>` signature.
- [ ] `verify_headers_for_ingress` skips `serde_json::Value` tree construction and base64 re-encoding, and `verify_token` passes all existing tests.
- [ ] `shm_reader` reuses persistent drain `Vec`s and pooled `BytesMut` slabs across batches.
- [ ] Scoped `cargo clippy` and `cargo test` exit 0.

[^ch-spec]: `../spec.md`
[^rs-http-resp]: `src/rs/vertebra-http/src/response/mod.rs`
[^rs-http-encode]: `src/rs/vertebra-http/src/response/encode.rs`
[^rs-http-tls]: `src/rs/vertebra-http/src/tls.rs`
[^rs-http-grpc]: `src/rs/vertebra-http/src/grpc.rs`
[^rs-http-jwks]: `src/rs/vertebra-http/src/jwks.rs`
[^rs-http-shm-reader]: `src/rs/vertebra-http/src/dispatcher/shm_reader.rs`
