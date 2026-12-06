---
type: Task
id: "ch08-rust-runtime:t05"
chapter_id: ch08-rust-runtime
title: "Collapse response, SSE, asset, and backpressure test-only API"
description: "Fold the handle and handle_buffered peer ladders in response.rs, and make SSE, asset, and backpressure methods reached only from tests private or delete them."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t04"
read_set:
  - "src/rs/vertebra-http/src/response.rs::handle"
  - "src/rs/vertebra-http/src/response.rs::handle_with_peer"
  - "src/rs/vertebra-http/src/response.rs::handle_buffered"
  - "src/rs/vertebra-http/src/response.rs::handle_buffered_with_peer"
  - "src/rs/vertebra-http/src/sse.rs::SseEvent::with_retry_ms"
  - "src/rs/vertebra-http/src/sse.rs::SseEvent::with_comment"
  - "src/rs/vertebra-http/src/sse.rs::SseHub::public_topic_count"
  - "src/rs/vertebra-http/src/assets.rs::AssetManager::is_dev_proxy"
  - "src/rs/vertebra-http/src/backpressure.rs::BackpressureController::on_stream_chunk_enqueued"
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/backpressure.rs
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/backpressure_streams.rs
tests:
  - src/rs/vertebra-http/tests/it/server.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/backpressure_streams.rs
estimated_loc: 300
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: cfbb776c
verification_evidence: "cargo clippy -D warnings pass, vertebra-http 60 IT + 63 lib passed, with_retry_ms/with_comment kept pub(crate)"
updated_at: "2026-12-06T09:25:00Z"
commit: cfbb776c
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 3, 4)"
tags:
  - rust
  - indirection
  - vertebra-http
---

# Collapse response, SSE, asset, and backpressure test-only API

## Objective & Scope Boundary

Remove the peer-address wrapper ladders in `response.rs` and narrow pub items that only tests reach in `sse.rs`, `assets.rs`, and `backpressure.rs` [^scout-rust-runtime]. Class: `equivalent` (tests need rework). `dispatch_request_inner` belongs to `t09`.

## Bounded Read Manifest

- `response.rs`: `handle` forwards to `handle_with_peer` with `0.0.0.0:0`; `handle_buffered` forwards to `handle_buffered_with_peer` the same way. Also `handle_with_peer_shard` and `handle_tls_with_peer_shard`.
- `sse.rs`: `with_retry_ms`, `with_comment`, `public_topic_count`.
- `assets.rs`: `is_dev_proxy` and its neighbors near the dev-proxy accessors; `serve_static` has production callers and stays.
- `backpressure.rs`: `on_stream_chunk_enqueued`, `on_stream_chunk_dequeued`, `wait_until_resumed`.

## Contracts & Edge Cases

- Delete `handle` and `handle_buffered` when their callers are tests; tests call the `_with_peer` form with an explicit unspecified address through one test helper in `tests/it/main.rs`.
- If a production caller uses the short form, rename nothing: delete the long form's duplicate path instead so one function remains.
- **Keep `SseEvent::with_retry_ms` and `SseEvent::with_comment`** (`vertebra-http/src/sse.rs:66,72`) narrowed to `pub(crate)`; do NOT delete them or their tests, which cover live `encode_into` branches.
- For each other test-only pub item, choose `pub(crate)` with an in-file test, or delete it with the test when the test only exercises the method itself.
- Keep `backpressure.rs` methods that a production path calls through a trait or closure; confirm with `git grep -n -w`.
- No change to request handling order, status codes, or headers.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Server integration | `cargo test -p vertebra-http --test it server` | Pass. |
| SSE hub | `cargo test -p vertebra-http --test it sse_hub` | Pass. |
| Assets and observability | `cargo test -p vertebra-http --test it assets_and_observability` | Pass. |
| Backpressure streams | `cargo test -p vertebra-http --test it backpressure_streams` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it --quiet -- server sse_hub
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it backpressure_streams --quiet
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --quiet
```

## Acceptance Criteria

- One handler entry point exists per request kind (incoming, buffered).
- `SseEvent::with_retry_ms` and `SseEvent::with_comment` stay intact as `pub(crate)` with their tests covering `encode_into`; each remaining test-only item is private or deleted with its test.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 3, 4).
