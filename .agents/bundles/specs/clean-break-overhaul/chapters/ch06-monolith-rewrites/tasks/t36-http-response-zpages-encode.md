---
type: Task
id: "ch06:t36"
chapter_id: ch06-monolith-rewrites
title: "Extract vertebra-http/src/response/{zpages,encode}.rs"
description: "Extract z-pages diagnostics handling into zpages.rs and body validation, access log capture, and response header encoding into encode.rs, leaving response/mod.rs focused on core dispatch."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t35"
read_set:
  - "src/rs/vertebra-http/src/response/mod.rs::build_response"
  - "src/rs/vertebra-http/src/response/mod.rs::CorrelationCancelGuard"
files:
  - src/rs/vertebra-http/src/response/mod.rs
  - src/rs/vertebra-http/src/response/zpages.rs
  - src/rs/vertebra-http/src/response/encode.rs
tests:
  - src/rs/vertebra-http/src/response/tests.rs
estimated_loc: 200
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::build_response"
    title: "HTTP response encoding, access logging, and z-pages handlers"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t36 — Extract vertebra-http/src/response/{zpages,encode}.rs

## Objective & Scope Boundary

Finish decomposing `src/rs/vertebra-http/src/response/` by moving z-pages handlers and cancellation guards into `zpages.rs` and body validation, access logging, and response/header encoding into `encode.rs`[^http-response].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/response/mod.rs::build_response` — body collection, multipart/non-multipart validation, access log capture/emit, `extract_body_headers`, `encode_header_map_compact`, `build_response`, `build_response_with_offloads`, `etag_matches_if_none_match`, `encode_response_headers`.
- `src/rs/vertebra-http/src/response/mod.rs::CorrelationCancelGuard` — `build_zpage_pending`, `CancelTarget`, `CorrelationCancelGuard`, `handle_zpages_request`, `handle_zpages_request_with_timeout`.

## Contracts & Edge Cases

- `src/rs/vertebra-http/src/response/zpages.rs`:
  - Own `CancelTarget`, `CorrelationCancelGuard`, `build_zpage_pending`, `handle_zpages_request`, and `handle_zpages_request_with_timeout`.
- `src/rs/vertebra-http/src/response/encode.rs`:
  - Own `CapturedRequestLog`, `collect_request_body`, `has_multipart_content_type`, `validate_multipart_request`, `validate_non_multipart_body`, `capture_request_log_state`, `emit_access_log`, `extract_body_headers`, `encode_header_map_compact`, `build_response`, `build_response_with_offloads`, `etag_matches_if_none_match`, `is_multipart_content_type`, and `encode_response_headers`.
- `src/rs/vertebra-http/src/response/mod.rs`:
  - Re-export `pub use encode::{build_response, encode_header_map_compact, encode_response_headers};` and `pub(crate) use zpages::{CancelTarget, CorrelationCancelGuard};` while owning core `handle_with_peer_shard`, `handle_tls_with_peer_shard`, `handle_buffered`, `handle_buffered_with_peer`, `dispatch_request`, `dispatch_routed_request`, and `dispatch_request_inner`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| Full `vertebra-http` response tests | Run `cargo test -p vertebra-http --features tls,http3,compression response::tests` | All tests pass |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/response/mod.rs src/rs/vertebra-http/src/response/zpages.rs src/rs/vertebra-http/src/response/encode.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression response::tests -q
```

## Acceptance Criteria

- `vertebra-http/src/response/` contains `mod.rs`, `intercepts.rs`, `ws_upgrade.rs`, `zpages.rs`, `encode.rs`, and `tests.rs`.
- Public exports `vertebra_http::response::*` stay identical and all checks pass.
