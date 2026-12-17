---
type: Task
id: "ch10:t12"
chapter_id: ch10-framework-server-security-storage
title: "Expose opt-in, auth-guarded /debug/pprof/heap in vertebra-http (#522)"
description: "Replace the 404 stub on /debug/pprof/heap in ProfileEndpoint and intercepts.rs with opt-in Bearer-guarded heap snapshot capture and zero runtime overhead when disabled."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/profile.rs:14-181"
  - "src/rs/vertebra-http/src/response/intercepts.rs:110-161"
  - "src/rs/vertebra-http/tests/it/assets_and_observability.rs:278-325"
  - "src/rs/vertebra-http/tests/it/server.rs:776-815"
files:
  - src/rs/vertebra-http/src/profile.rs
  - src/rs/vertebra-http/src/response/intercepts.rs
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/server.rs
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: ca739c62e
sources:
  - id: http-profile
    resource: "repo:src/rs/vertebra-http/src/profile.rs::ProfileEndpoint"
    title: "ProfileEndpoint preflight, Bearer auth, and /debug/pprof/* handlers"
  - id: http-intercepts
    resource: "repo:src/rs/vertebra-http/src/response/intercepts.rs::try_intercept_pprof"
    title: "HTTP request interception for /debug/pprof/*"
tags:
  - server
  - rust
  - profiling
  - diagnostics
  - issue-522
completed_at: 2026-12-17T00:58:49Z
blocked_reason: null
---

## Objective & Scope Boundary

Resolve the Rust HTTP server portion of GitHub issue `#522` by replacing the hardcoded `404` on `/debug/pprof/heap` in `ProfileEndpoint` and `try_intercept_pprof` with opt-in, Bearer-authorized heap profiling output while maintaining zero runtime overhead when `ProfileConfig.enabled` is false[^http-profile][^http-intercepts].

Scope boundaries:
- Do not modify Python `ZPagesRegistry` or `dispatch/batch.py` (owned by `ch10:t13`).
- Do not edit `server-runtime-limitations.md` (`ch12` owns shared knowledge chapters; record the update note for `ch12`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/profile.rs:14-181` — `ProfileConfig`, `ProfileEndpoint::preflight`, `try_handle_async`[^http-profile]
- `src/rs/vertebra-http/src/response/intercepts.rs:110-161` — `is_pprof_request`, `try_intercept_pprof`[^http-intercepts]
- `src/rs/vertebra-http/tests/it/assets_and_observability.rs:278-325` — `profile_endpoint_bearer_token_guard`
- `src/rs/vertebra-http/tests/it/server.rs:776-815` — live server `/debug/pprof/*` integration check

## Symbol & Signature Contracts

1. **`src/rs/vertebra-http/src/profile.rs`**:
   - Introduce `pub enum ProfileKind { Cpu(Duration), Heap }` returned by `preflight` (replacing raw `Result<Duration, ...>`).
   - Keep `is_authorized(headers)` enforced BEFORE servicing `/debug/pprof/heap`, returning `401 Unauthorized` with `WWW-Authenticate: Bearer realm="vertebra-pprof"` when missing/invalid and `None` (falling through to `404`) when `config.enabled == false`.
   - Implement `collect_heap_profile() -> serde_json::Value` (or `HeapProfileSnapshot` JSON with `content-type: application/json` and `cache-control: no-store`, or `pprof` protobuf) capturing process RSS/VmSize (`/proc/self/statm` on Linux, `mach_task_basic_info` on macOS) and allocator metadata when enabled, without global hooks when off.
2. **`src/rs/vertebra-http/src/response/intercepts.rs`**:
   - In `try_intercept_pprof`, when `/debug/pprof/heap` passes auth and a worker dispatcher (`Bridge` or `Shm`) is attached, forward an optional worker heap query (`ZPAGES_HANDLER_ID`, bounded by `ZPAGES_REQUEST_TIMEOUT`). Merge Python `tracemalloc` snapshot data into the heap JSON payload, falling back to Rust-only stats when no Python worker handles it.

## Edge Cases & Error Semantics

- **Disabled by default**: When `ProfileConfig { enabled: false, .. }` is set, `is_pprof_request` returns `false` on the hot path with zero allocations or `tracemalloc` overhead.
- **Auth precedence**: Missing or invalid `Authorization: Bearer ...` always returns `401` on `/debug/pprof/heap` regardless of worker availability.
- **Existing tests**: Update `profile::tests::authorized_heap_always_returns_404` (`src/rs/vertebra-http/src/profile.rs:276`), `src/rs/vertebra-http/tests/it/assets_and_observability.rs:302`, and `src/rs/vertebra-http/tests/it/server.rs:809` from `404` to assert `200 OK` and valid heap snapshot fields.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-http/src/profile.rs`** (`#[cfg(test)] mod tests`):
  - Test disabled -> `None`, unauthorized -> `401`, and authorized `/debug/pprof/heap` -> `200 OK` JSON containing `rss_bytes` / `heap` fields.
- **`src/rs/vertebra-http/tests/it/assets_and_observability.rs` & `tests/it/server.rs`**:
  - Verify end-to-end HTTP `GET /debug/pprof/heap` requires Bearer auth (`401` without, `200` with valid token) and returns valid heap profile output.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-http --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http`

## Acceptance Criteria

- `/debug/pprof/heap` is disabled by default (`None` / `404` outside endpoint), requires Bearer auth (`401`), and returns `200` with valid heap snapshot data when authorized.
- Zero runtime overhead when `ProfileConfig.enabled` is false.
- `cargo clippy` and `cargo test -p vertebra-http` pass.

## Notes & Discoveries

- Note for `ch12` (`#529`): Update `.agents/bundles/knowledge/domains/server/server-runtime-limitations.md` line 167 (`ProfileEndpoint (/debug/pprof/*) returns 404 Not Found for /debug/pprof/heap`) once `ch10:t12` and `ch10:t13` land.
- `#[cfg(target_os = "macos")]` `mach_task_basic_info` path was checked against `libc` `0.2.191` headers on disk, not compiled or run on a macOS host.
- Unfiltered `cargo test -p vertebra-http` ran into concurrent `router::test_invalid_mount_prefix_syntax_is_rejected` (`tests/it/router.rs:566`, affected by `ch10:t14` custom path param changes in `vertebra-core`); all `vertebra-http` `--lib`, `--bin vertebra-server`, and `--test it -- assets_and_observability server` suites pass.
- Global `make lint` was skipped to avoid touching concurrent `ch10` workers' in-flight Python/Rust edits; scoped `cargo fmt --all -- --check` and `cargo clippy -p vertebra-http --all-targets` passed cleanly.
