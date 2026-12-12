---
type: Task
id: "ch05:t04"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only HTTP twins in profile.rs, cors.rs, and access_log.rs"
description: "Delete ProfileEndpoint::try_handle, handle_cpu_profile_sync, uncompiled CorsOffloadConfig evaluation twins, and uncalled format_utc_clf_timestamp, migrating unit and integration tests to live production APIs."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t07"
read_set:
  - "src/rs/vertebra-http/src/profile.rs:85-195"
  - "src/rs/vertebra-http/src/profile.rs:265-320"
  - "src/rs/vertebra-http/src/cors.rs:45-275"
  - "src/rs/vertebra-http/src/cors.rs:275-350"
  - "src/rs/vertebra-http/src/access_log.rs:1155-1245"
  - "src/rs/vertebra-http/tests/it/ingress_fastpath.rs:375-425"
files:
  - src/rs/vertebra-http/src/profile.rs
  - src/rs/vertebra-http/src/cors.rs
  - src/rs/vertebra-http/src/access_log.rs
tests:
  - src/rs/vertebra-http/tests/it/ingress_fastpath.rs
estimated_loc: 140
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: http-profile
    resource: "repo:src/rs/vertebra-http/src/profile.rs::ProfileEndpoint"
    title: "Profiling endpoint sync test twin vs try_handle_async"
  - id: http-cors
    resource: "repo:src/rs/vertebra-http/src/cors.rs::CompiledCorsOffload"
    title: "Compiled CORS engine vs uncompiled CorsOffloadConfig test twins"
  - id: http-access-log
    resource: "repo:src/rs/vertebra-http/src/access_log.rs::format_utc_clf_timestamp"
    title: "Uncalled CLF timestamp helper"
tags:
  - rust-http
  - dead-code
  - tests
---

# ch05:t04 — Remove Test-Only HTTP Twins in `profile.rs`, `cors.rs`, and `access_log.rs`

## Objective & Scope Boundary

Delete test-only wrapper twins in `profile.rs`, `cors.rs`, and `access_log.rs`, moving all unit and integration tests onto the production functions actually executed by HTTP ingress (`ProfileEndpoint::try_handle_async` and `CompiledCorsOffload`)[^http-profile][^http-cors][^http-access-log].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/profile.rs:85-195` and `265-320` — `ProfileEndpoint::try_handle`, `handle_cpu_profile_sync`, `try_handle_async`, and unit tests.
- `src/rs/vertebra-http/src/cors.rs:45-350` — `CompiledCorsOffload` vs `CorsOffloadConfig` uncompiled evaluation methods and unit tests.
- `src/rs/vertebra-http/src/access_log.rs:1155-1245` — `format_utc_clf_timestamp` and its standalone unit test.
- `src/rs/vertebra-http/tests/it/ingress_fastpath.rs:375-425` — Test invoking `CorsOffloadConfig::apply_response_headers` instead of `CompiledCorsOffload`.

## Contracts & Edge Cases

- **`src/rs/vertebra-http/src/profile.rs`**:
  - Delete `ProfileEndpoint::try_handle` and `handle_cpu_profile_sync` (both `#[cfg(not(all(unix, feature = "profiling")))]` and `#[cfg(all(unix, feature = "profiling"))]`). Inline the disabled-feature 404 response directly inside `handle_cpu_profile_async`.
  - Convert the three sync unit tests (`disabled_and_unmatched_paths_return_none`, `auth_checked_before_heap_or_feature_gating`, and any remaining `.try_handle(...)` calls) to `#[tokio::test]` awaiting `try_handle_async(...)`.
- **`src/rs/vertebra-http/src/cors.rs`**:
  - Delete uncompiled `CorsOffloadConfig::{is_origin_allowed, resolve_allow_origin, evaluate_preflight, apply_response_headers}` (which recompiled `Regex::new` on every call and had zero production callers).
  - Keep `CorsOffloadConfig::compile(self) -> CompiledCorsOffload` and `CompiledCorsOffload::{new, is_origin_allowed, evaluate_preflight, apply_response_headers}`.
  - Update `cors.rs` unit tests and `src/rs/vertebra-http/tests/it/ingress_fastpath.rs:375-415` to call `cfg.compile()` before exercising `is_origin_allowed`, `evaluate_preflight`, and `apply_response_headers`.
- **`src/rs/vertebra-http/src/access_log.rs`**:
  - Delete uncalled `pub fn format_utc_clf_timestamp` and its standalone `utc_clf_timestamp_formatting` test while keeping `AccessLogger::format_entry` and all structured JSON/text log formatters intact.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Async profiling endpoint auth & routing | `src/rs/vertebra-http/src/profile.rs` | `try_handle_async` rejects missing/invalid bearer token with 401, returns `None` when disabled or unmatched, and returns 404 for `/debug/pprof/heap`. |
| Compiled CORS wildcard and Vary rules | `src/rs/vertebra-http/src/cors.rs`, `src/rs/vertebra-http/tests/it/ingress_fastpath.rs` | `CompiledCorsOffload` fails closed on wildcard + credentials and merges `Origin` + `Accept-Encoding` into `Vary`. |
| Access log formatting | `src/rs/vertebra-http/src/access_log.rs` | All existing `AccessLogger::format_entry` and structured formatter unit tests pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib profile::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib cors::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --lib access_log::tests --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --test it ingress_fastpath --locked -q
```

## Acceptance Criteria

- [ ] `ProfileEndpoint::try_handle` and `handle_cpu_profile_sync` are deleted; tests await `try_handle_async`.
- [ ] Uncompiled `CorsOffloadConfig` evaluation methods are deleted; tests compile via `CorsOffloadConfig::compile()`.
- [ ] `format_utc_clf_timestamp` is deleted from `access_log.rs`.
- [ ] All targeted `vertebra-http` unit and integration tests pass with zero warnings.
