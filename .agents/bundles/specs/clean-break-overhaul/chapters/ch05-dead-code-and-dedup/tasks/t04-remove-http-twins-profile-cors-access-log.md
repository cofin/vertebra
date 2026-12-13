---
type: Task
id: "ch05:t04"
chapter_id: ch05-dead-code-and-dedup
title: "Remove test-only HTTP twins in profile.rs, cors.rs, and access_log.rs"
description: "Delete ProfileEndpoint::try_handle, handle_cpu_profile_sync, the uncompiled CorsOffloadConfig evaluation methods, and uncalled format_utc_clf_timestamp, moving unit and integration tests onto the functions ingress calls."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch05:t07"
read_set:
  - "src/rs/vertebra-http/src/profile.rs:86-112"
  - "src/rs/vertebra-http/src/profile.rs:160-200"
  - "src/rs/vertebra-http/src/profile.rs:264-312"
  - "src/rs/vertebra-http/src/cors.rs:42-162"
  - "src/rs/vertebra-http/src/cors.rs:232-304"
  - "src/rs/vertebra-http/src/access_log.rs:1156-1184"
  - "src/rs/vertebra-http/src/access_log.rs:1232-1240"
  - "src/rs/vertebra-http/tests/it/ingress_fastpath.rs:377-412"
files:
  - src/rs/vertebra-http/src/profile.rs
  - src/rs/vertebra-http/src/cors.rs
  - src/rs/vertebra-http/src/access_log.rs
tests:
  - src/rs/vertebra-http/tests/it/ingress_fastpath.rs
estimated_loc: 120
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: b25f8745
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

Three `vertebra-http` modules expose functions that only tests call. Ingress calls `ProfileEndpoint::try_handle_async` and `CompiledCorsOffload`; nothing calls `format_utc_clf_timestamp` outside its own test[^http-profile][^http-cors][^http-access-log]. This task deletes the twins and points the tests at the production functions.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/profile.rs:86-112` — `try_handle` and `try_handle_async`.
- `src/rs/vertebra-http/src/profile.rs:160-200` — both `handle_cpu_profile_sync` variants and the feature-off `handle_cpu_profile_async`.
- `src/rs/vertebra-http/src/profile.rs:264-312` — the three unit tests that call `try_handle`.
- `src/rs/vertebra-http/src/cors.rs:42-162` — `CompiledCorsOffload` and the public `CorsOffloadConfig` twins.
- `src/rs/vertebra-http/src/cors.rs:232-304` — `apply_response_headers` twin and the unit test that calls the twins.
- `src/rs/vertebra-http/src/access_log.rs:1156-1184` and `1232-1240` — `format_utc_clf_timestamp` and `utc_clf_timestamp_formatting`.
- `src/rs/vertebra-http/tests/it/ingress_fastpath.rs:377-412` — `cors_and_compression_preserve_vary_skip_incompressible_types_and_align_version_tags`.

## Contracts & Edge Cases

**`src/rs/vertebra-http/src/profile.rs`**

- Delete `ProfileEndpoint::try_handle` and both `handle_cpu_profile_sync` functions.
- The `#[cfg(not(all(unix, feature = "profiling")))]` `handle_cpu_profile_async(_duration: Duration)` returns the 404 response itself: `json_error_response(StatusCode::NOT_FOUND, b"{\"error\":\"profiling feature disabled\"}", None)`.
- The `#[cfg(all(unix, feature = "profiling"))]` `handle_cpu_profile_async` stays unchanged.
- Tests:
  - `disabled_and_unmatched_paths_return_none` and `auth_checked_before_heap_or_feature_gating` become `#[tokio::test] async fn` and call `.try_handle_async(...).await` in place of `.try_handle(...)`.
  - `authorized_heap_always_returns_404` drops the `sync_resp` block and keeps the `try_handle_async` assertion.

**`src/rs/vertebra-http/src/cors.rs`**

- Delete the public `CorsOffloadConfig` methods `is_origin_allowed`, `resolve_allow_origin`, `evaluate_preflight`, and `apply_response_headers`. Each compiles the origin regex on every call and has no production caller.
- Keep `CorsOffloadConfig::compile`, the private helpers `has_wildcard_origin`, `is_wildcard_with_credentials`, `needs_vary_origin`, `resolve_allow_origin_checked`, `evaluate_preflight_with_check`, and `apply_response_headers_with_check`, and all of `CompiledCorsOffload`.
- Test `wildcard_with_credentials_fails_closed`: delete the two assertions that call `cfg.is_origin_allowed(...)` and `cfg.resolve_allow_origin(...)`. The `compiled` assertions below them cover the same rule.

**`src/rs/vertebra-http/tests/it/ingress_fastpath.rs`**

- In `cors_and_compression_preserve_vary_skip_incompressible_types_and_align_version_tags`, append `.compile()` to the `CorsOffloadConfig { ... }` literal bound to `cors`. Both `cors.apply_response_headers(...)` calls then resolve to `CompiledCorsOffload::apply_response_headers`.

**`src/rs/vertebra-http/src/access_log.rs`**

- Delete `pub fn format_utc_clf_timestamp` with its doc comment, and delete the `utc_clf_timestamp_formatting` test. Keep `AccessLogger::format_entry` and every structured formatter.

Edge cases:

- `tests/it/server.rs` and `src/response.rs` build `CorsOffloadConfig` literals without calling the deleted methods; they compile unchanged.
- Delete any `use` the compiler then reports as unused. Do not add `#[allow]` attributes.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Async profiling endpoint | `src/rs/vertebra-http/src/profile.rs` | `try_handle_async` returns `None` when disabled or unmatched, 401 without a valid bearer token, and 404 for `/debug/pprof/heap`. |
| Compiled CORS rules | `src/rs/vertebra-http/src/cors.rs`, `src/rs/vertebra-http/tests/it/ingress_fastpath.rs` | `CompiledCorsOffload` fails closed on wildcard plus credentials and merges `Origin` and `Accept-Encoding` into `Vary`. |
| Access log formatting | `src/rs/vertebra-http/src/access_log.rs` | Every remaining formatter test passes. |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib profile::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib cors::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --lib access_log::tests -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression --locked --test it ingress_fastpath -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression --locked -- -D warnings
```

## Acceptance Criteria

- [ ] `rg -n "fn try_handle\b|handle_cpu_profile_sync|format_utc_clf_timestamp|fn resolve_allow_origin\b" src/rs/vertebra-http` prints nothing.
- [ ] `impl CorsOffloadConfig` exposes `compile` as its only public method.
- [ ] The targeted unit and integration tests and Clippy pass with `--locked`.
