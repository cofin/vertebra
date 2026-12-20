---
type: Task
id: "ch02:t04"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize vertebra-core outbound client/lines and execute non-breaking crate cleanup"
description: "Remove unconditional yield_now() calls in outbound/client.rs, switch outbound/lines.rs to memchr2/memchr, and deduplicate outbound/provider, gcp_auth, and broker/lease internals for -1,800 to -2,600 cumulative vertebra-core prod LOC."
status: stable
state: completed
priority: P2
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch02:t03"
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/gcp_auth/source.rs
  - src/rs/vertebra-core/src/broker/lease/mod.rs
files:
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/outbound/client.rs
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/rs/vertebra-core/src/outbound/provider/mod.rs
  - src/rs/vertebra-core/src/outbound/provider/anthropic.rs
  - src/rs/vertebra-core/src/outbound/provider/bedrock.rs
  - src/rs/vertebra-core/src/outbound/provider/gemini.rs
  - src/rs/vertebra-core/src/outbound/provider/ollama.rs
  - src/rs/vertebra-core/src/outbound/provider/openai_chat.rs
  - src/rs/vertebra-core/src/outbound/provider/responses.rs
  - src/rs/vertebra-core/src/outbound/provider/stream.rs
  - src/rs/vertebra-core/src/gcp_auth/source.rs
  - src/rs/vertebra-core/src/gcp_auth/http.rs
  - src/rs/vertebra-core/src/gcp_auth/cache.rs
  - src/rs/vertebra-core/src/gcp_auth/capsule.rs
  - src/rs/vertebra-core/src/broker/lease/mod.rs
tests:
  - src/rs/vertebra-core/tests/outbound_policy.rs
  - src/rs/vertebra-core/src/outbound/lines.rs
  - src/rs/vertebra-core/src/broker/lease/tests.rs
estimated_loc: 900
plan_revision: 3
plan_commit: f9db7db3
commit: b32eecd0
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
    title: "Chapter 02 specification and vertebra-core cleanup targets"
  - id: rs-outbound-client
    resource: repo:src/rs/vertebra-core/src/outbound/client.rs
    title: "Outbound HTTP client unconditional yield_now sites"
  - id: rs-outbound-lines
    resource: repo:src/rs/vertebra-core/src/outbound/lines.rs
    title: "LineSplitter and SseDecoder scalar byte scans"
  - id: rs-gcp-auth
    resource: repo:src/rs/vertebra-core/src/gcp_auth/source.rs
    title: "GCP auth provider credential resolution helpers"
  - id: rs-lease
    resource: repo:src/rs/vertebra-core/src/broker/lease/mod.rs
    title: "ShmLeaseTable slot and channel management"
tags:
  - performance
  - debloat
  - rust
  - outbound
  - simd
---

# Task ch02:t04 — Optimize vertebra-core outbound client/lines and execute non-breaking crate cleanup

## Objective & Scope Boundary

Eliminate artificial Tokio scheduler stalls in `outbound/client.rs`, accelerate SSE/line framing in `outbound/lines.rs` with `memchr::memchr2`, and consolidate internal duplication across `outbound/provider/*`, `gcp_auth/*`, and `broker/lease/mod.rs` to achieve `-1,800` to `-2,600` cumulative prod LOC reduction in `vertebra-core`[^ch-spec].

Every public type, enum variant, error code, and feature gate (`outbound-http`, `gcp-auth`) remains strictly backward compatible. Do not touch `Cargo.lock` beyond resolving the already-locked `memchr` crate in `vertebra-core/Cargo.toml`.

## Bounded Read Manifest

- `../spec.md` — R2.4 targets and non-breaking invariants[^ch-spec].
- `src/rs/vertebra-core/Cargo.toml` — Add `memchr = { version = "2", optional = true }` wired into `outbound-http`.
- `src/rs/vertebra-core/src/outbound/client.rs` — Inspect `OutboundClient::request` and `BodyChunks::start`[^rs-outbound-client].
- `src/rs/vertebra-core/src/outbound/lines.rs` — Inspect `LineSplitter::feed` and `SseDecoder::feed`[^rs-outbound-lines].
- `src/rs/vertebra-core/src/outbound/provider/*.rs`, `gcp_auth/*.rs`, and `broker/lease/mod.rs` — Identify repeated JSON field extraction, SSE event dispatch, HTTP request construction, and backoff loops[^rs-gcp-auth][^rs-lease].

## Contracts & Edge Cases

- **Remove unconditional `yield_now()` (`src/rs/vertebra-core/src/outbound/client.rs::OutboundClient::request`, `BodyChunks::start`)**: Drop `tokio::task::yield_now().await` after `drop(response)` in both `OutboundClient::request` and `BodyChunks::start`. Dropping `StreamingResponse` already releases its hyper connection handle and `OwnedSemaphorePermit` synchronously; verify permit release and EOF ordering tests still pass without the extra executor round-trip[^rs-outbound-client].
- **SIMD line & SSE scanning (`outbound/lines.rs`)**: Replace `chunk[offset..].iter().position(|b| *b == b'\n' || *b == b'\r')` with `memchr::memchr2(b'\n', b'\r', &chunk[offset..])`, and replace `line.iter().position(|b| *b == b':')` with `memchr::memchr(b':', line)`. Preserve exact WHATWG `\r\n`, `\r`, `\n`, split-CRLF, UTF-8 BOM, and `max_frame_bytes` error behavior[^rs-outbound-lines].
- **Non-breaking cleanup (`outbound/provider/*`, `gcp_auth/*`, `broker/lease/mod.rs`)**:
  - Extract shared SSE JSON payload extraction, tool-call accumulation, and usage-token parsing helpers into `outbound/provider/mod.rs` / `stream.rs` across the 6 LLM provider parsers.
  - Consolidate repeated HTTP token exchange, JSON error parsing, and metadata request builders across `gcp_auth/{source,http,cache,capsule}.rs`[^rs-gcp-auth].
  - Factor duplicated spin-backoff and slot-state transitions in `broker/lease/mod.rs` without changing SHM ABI layout or `ShmLeaseTable` methods[^rs-lease].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Buffered & streaming outbound requests and pool permit reuse | `tests/outbound_policy.rs` | Removing `yield_now()` preserves permit release, redirect stripping, and body-size limits |
| `LineSplitter` & `SseDecoder` CRLF/CR/LF/BOM/limit proptests | `outbound/lines.rs` | `memchr2`/`memchr` matches byte-for-byte across arbitrary chunk splits |
| All 6 LLM provider stream decoders & GCP auth parsers | `vertebra-core` `--lib` tests | Provider stream events, usage accounting, and GCP token source tests pass unchanged |
| `ShmLeaseTable` acquire/release/reclaim/channel tests | `broker/lease/tests.rs` | All lease and channel unit tests pass with unchanged ABI assertions |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http,gcp-auth --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http,gcp-auth --lib -- outbound gcp_auth broker::lease --quiet && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --features outbound-http,gcp-auth --test outbound_policy -- --quiet
```

## Acceptance Criteria

- [ ] Zero unconditional `tokio::task::yield_now().await` calls remain in `outbound/client.rs`.
- [ ] `outbound/lines.rs` uses `memchr::memchr2` and `memchr::memchr` with all proptests green.
- [ ] Non-breaking deduplication across `vertebra-core` achieves `-1,800` to `-2,600` net prod LOC reduction across `ch02:t01`–`ch02:t04` with zero public API breakage.
- [ ] Scoped `cargo clippy` and `cargo test` exit 0.

[^ch-spec]: `../spec.md`
[^rs-outbound-client]: `src/rs/vertebra-core/src/outbound/client.rs`
[^rs-outbound-lines]: `src/rs/vertebra-core/src/outbound/lines.rs`
[^rs-gcp-auth]: `src/rs/vertebra-core/src/gcp_auth/source.rs`
[^rs-lease]: `src/rs/vertebra-core/src/broker/lease/mod.rs`
