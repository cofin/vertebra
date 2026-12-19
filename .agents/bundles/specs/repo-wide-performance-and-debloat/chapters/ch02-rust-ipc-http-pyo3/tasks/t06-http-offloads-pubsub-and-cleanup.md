---
type: Task
id: "ch02:t06"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Fix PubSub torn read, optimize HTTP offloads, and execute vertebra-http cleanup"
description: "Fix ShmBroadcastRing::read_since torn read, eliminate per-request allocations in compression/CORS/HTTP3/WebTransport, and deduplicate vertebra-http internals for -1,200 to -1,650 cumulative prod LOC."
status: stable
state: pending
priority: P1
verification_strategy: regression_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/src/cors.rs
  - src/rs/vertebra-http/src/http3.rs
  - src/rs/vertebra-http/src/webtransport.rs
  - src/rs/vertebra-http/src/wt_shm.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/access_log.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/response/intercepts.rs
files:
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/src/cors.rs
  - src/rs/vertebra-http/src/http3.rs
  - src/rs/vertebra-http/src/webtransport.rs
  - src/rs/vertebra-http/src/wt_shm.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/realtime.rs
  - src/rs/vertebra-http/src/access_log.rs
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/bridge.rs
  - src/rs/vertebra-http/src/response/intercepts.rs
tests:
  - src/rs/vertebra-http/src/pubsub.rs
  - src/rs/vertebra-http/src/cors.rs
  - src/rs/vertebra-http/src/compression.rs
  - src/rs/vertebra-http/src/webtransport.rs
estimated_loc: 700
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
    title: "Chapter 02 specification and vertebra-http offload/debloat requirements"
  - id: rs-http-pubsub
    resource: repo:src/rs/vertebra-http/src/pubsub.rs
    title: "ShmBroadcastRing::read_since torn read and IdempotencyWindow clones"
  - id: rs-http-comp
    resource: repo:src/rs/vertebra-http/src/compression.rs
    title: "CompressionOffloadConfig content-type lowercase allocation"
  - id: rs-http-cors
    resource: repo:src/rs/vertebra-http/src/cors.rs
    title: "CompiledCorsOffload per-request Vary and HeaderValue allocations"
  - id: rs-http-h3
    resource: repo:src/rs/vertebra-http/src/http3.rs
    title: "inject_alt_svc_header per-response String formatting"
  - id: rs-http-wt
    resource: repo:src/rs/vertebra-http/src/webtransport.rs
    title: "WebTransportStream::recv zero-initialized Vec allocation"
tags:
  - performance
  - debloat
  - rust
  - http
  - pubsub
  - http3
---

# Task ch02:t06 — Fix PubSub torn read, optimize HTTP offloads, and execute vertebra-http cleanup

## Objective & Scope Boundary

Fix the concurrent torn-read bug in `ShmBroadcastRing::read_since`, remove per-request heap allocations across `compression.rs`, `cors.rs`, `http3.rs`, and `webtransport.rs`, and consolidate duplicated internal helpers across `vertebra-http` to achieve `-1,200` to `-1,650` cumulative prod LOC reduction[^ch-spec].

Do not modify `response/{mod,encode}.rs`, `tls.rs`, `body.rs`, `grpc.rs`, `jwks.rs`, or `dispatcher/shm_reader.rs` (owned by `ch02:t05`). Preserve every public function signature in `http3.rs`, `cors.rs`, `compression.rs`, `pubsub.rs`, and `webtransport.rs`.

## Bounded Read Manifest

- `../spec.md` — R2.6 requirements and no-torn-read invariant[^ch-spec].
- `src/rs/vertebra-http/src/pubsub.rs` — Inspect `ShmBroadcastRing::{write_frame, read_since}` and `IdempotencyWindow`[^rs-http-pubsub].
- `src/rs/vertebra-http/src/compression.rs` — Inspect `is_compressible_content_type` and `CompressionOffloadConfig::encode`[^rs-http-comp].
- `src/rs/vertebra-http/src/cors.rs` — Inspect `append_vary_token` and `CompiledCorsOffload`[^rs-http-cors].
- `src/rs/vertebra-http/src/http3.rs` — Inspect `inject_alt_svc_header`[^rs-http-h3].
- `src/rs/vertebra-http/src/webtransport.rs` — Inspect `WebTransportStream::recv` and `WebTransportRecvStream::recv`[^rs-http-wt].
- `wt_shm.rs`, `sse.rs`, `realtime.rs`, `access_log.rs`, `dispatcher/{shm,bridge}.rs`, and `response/intercepts.rs` — Identify repeated error-response builders, header scanners, and channel-forwarding loops.

## Contracts & Edge Cases

- **Fix `ShmBroadcastRing::read_since` torn read (`pubsub.rs`)**: Store `(u64, Vec<u8>)` inside `ShmSlot::data: Mutex<(u64, Vec<u8>)>` (retaining an atomic `seq` fast-reject check outside the lock if desired). Update both the payload and `slot.seq` inside the slot lock in `write_frame`, and in `read_since` verify `guard.0 == seq` inside the lock before cloning `guard.1`. Replace double `String` clones in `IdempotencyWindow` with `Arc<str>`[^ch-spec][^rs-http-pubsub].
- **Zero-alloc content-type matching (`compression.rs`)**: Replace `to_ascii_lowercase()` in `is_compressible_content_type` with ASCII case-insensitive prefix/substring helpers (no `String` allocation) and pre-size gzip output buffers via `Vec::with_capacity` bounded by input length[^rs-http-comp].
- **Precompiled CORS headers (`cors.rs`)**: Precompute `has_wildcard_origin`, `is_wildcard_with_credentials`, `needs_vary_origin`, `allow_methods_header`, `allow_headers_header`, `expose_headers_header`, and `max_age_header` once in `CompiledCorsOffload::new`. Use `HeaderValue::from_static("Origin, Access-Control-Request-Method, Access-Control-Request-Headers")` in preflight responses instead of 3 `append_vary_token` calls. Return `Option<&str>` from `resolve_allow_origin_checked`, and rewrite `append_vary_token` to build the joined value in a single `String` without `Vec<String>`[^rs-http-cors].
- **Cached `Alt-Svc` header (`http3.rs`)**: Cache the last `(port, max_age, HeaderValue)` in a `thread_local!` inside `inject_alt_svc_header` so repeated calls on a worker thread clone a pre-validated `HeaderValue` without calling `format!`[^rs-http-h3].
- **Zero-init avoidance (`webtransport.rs`)**: Replace `vec![0u8; max_bytes]` in `WebTransportStream::recv` and `WebTransportRecvStream::recv` with `BytesMut::with_capacity(max_bytes.min(65_536))` (growing up to `max_bytes` if needed) + `AsyncReadExt::read_buf`[^rs-http-wt].
- **Non-breaking cleanup (`wt_shm.rs`, `sse.rs`, `realtime.rs`, `access_log.rs`, `dispatcher/{shm,bridge}.rs`, `response/intercepts.rs`)**: Extract shared frame-dispatch, header extraction, and JSON/plain intercept helpers without altering public types, metrics, or HTTP wire behavior.

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Concurrent multi-thread `write_frame` wraparound vs `read_since` | `pubsub.rs` | Every returned frame matches its exact sequence payload; zero torn or mismatched frames under 10k concurrent overwrites |
| Mixed-case compressible & non-compressible `Content-Type` | `compression.rs` | `TEXT/HTML; charset=utf-8`, `Application/JSON`, `text/event-stream`, and `image/png` match identically with zero lowercase alloc |
| Preflight, wildcard+credentials fail-closed, `Expose-Headers`, `Vary` merge | `cors.rs` | Exact status codes and headers including deduplicated `Vary` tokens |
| `inject_alt_svc_header` repeated port/max-age & changed values | `http3.rs` | Returns accurate `h3=":<port>"; ma=<max_age>` even when `(port, max_age)` changes across tests |
| `WebTransportStream::recv` & `WebTransportRecvStream::recv` short/EOF/large reads | `webtransport.rs` | Returns exact bytes read without trailing zeros and empty `Bytes` on EOF |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib -- pubsub cors compression http3 webtransport sse realtime access_log --quiet
```

## Acceptance Criteria

- [ ] `ShmBroadcastRing::read_since` validates `seq` under the slot lock and passes concurrent wraparound stress tests with zero torn reads.
- [ ] `compression.rs`, `cors.rs`, `http3.rs`, and `webtransport.rs` eliminate the targeted per-request allocations while keeping public signatures identical.
- [ ] Non-breaking deduplication achieves `-1,200` to `-1,650` cumulative prod LOC reduction across `ch02:t05`–`ch02:t06`.
- [ ] Scoped `cargo clippy` and `cargo test` exit 0.

[^ch-spec]: `../spec.md`
[^rs-http-pubsub]: `src/rs/vertebra-http/src/pubsub.rs`
[^rs-http-comp]: `src/rs/vertebra-http/src/compression.rs`
[^rs-http-cors]: `src/rs/vertebra-http/src/cors.rs`
[^rs-http-h3]: `src/rs/vertebra-http/src/http3.rs`
[^rs-http-wt]: `src/rs/vertebra-http/src/webtransport.rs`
