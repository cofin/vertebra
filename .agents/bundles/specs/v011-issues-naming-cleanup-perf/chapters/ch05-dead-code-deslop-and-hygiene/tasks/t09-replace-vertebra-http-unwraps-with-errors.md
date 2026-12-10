---
type: Task
id: "ch05-dead-code-deslop-and-hygiene:t09"
chapter_id: ch05-dead-code-deslop-and-hygiene
title: "Replace production expect and unwrap calls in vertebra-http main and hmr"
description: "Propagate typed errors instead of panicking in vertebra-http main.rs and construct HMR responses infallibly without unwrap in hmr.rs."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/main.rs:309-329"
  - "src/rs/vertebra-http/src/main.rs:528-596"
  - "src/rs/vertebra-http/src/main.rs:782-797"
  - "src/rs/vertebra-http/src/main.rs:885-999"
  - "src/rs/vertebra-http/src/hmr.rs:153-309"
  - "src/rs/vertebra-http/src/assets.rs:290-297"
files:
  - src/rs/vertebra-http/src/main.rs
  - src/rs/vertebra-http/src/hmr.rs
tests: []
estimated_loc: 90
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-http-main
    resource: src/rs/vertebra-http/src/main.rs
    title: "vertebra-server binary startup and supervision"
  - id: src-http-hmr
    resource: src/rs/vertebra-http/src/hmr.rs
    title: "HMR WebSocket upgrade and signal HTTP handlers"
  - id: src-http-assets
    resource: src/rs/vertebra-http/src/assets.rs
    title: "Infallible Response construction idiom"
tags:
  - deslop
  - rust
  - http
  - error-handling
completed_at: 2026-12-09T23:44:03Z
blocked_reason: null
---

# Task t09: Replace Production Expect and Unwrap Calls in vertebra-http

## Objective & Scope Boundary

Remove all production `.expect()` calls in `src/rs/vertebra-http/src/main.rs` [^src-http-main] and all seven `.unwrap()` calls in `src/rs/vertebra-http/src/hmr.rs` [^src-http-hmr] under `REQ-14`. Preserve test-only unwraps inside `#[cfg(test)]` modules.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/main.rs:309-329` — non-python `spawn_response_reader` `.expect()`.
- `src/rs/vertebra-http/src/main.rs:528-596` — `spawn_python_workers` thread spawn `.expect()`.
- `src/rs/vertebra-http/src/main.rs:782-797` — embedded `BatchBridge` init `.expect()`.
- `src/rs/vertebra-http/src/main.rs:885-999` — SHM `RingFactory`, `spawn_all`, non-unix, and non-python `BatchBridge` `.expect()` sites.
- `src/rs/vertebra-http/src/hmr.rs:153-309` — seven `Response` builder `.unwrap()` sites in HMR handlers and helpers.
- `src/rs/vertebra-http/src/assets.rs:290-297` — infallible `Response` construction pattern using `status_mut` and `headers_mut`.

## Contracts & Edge Cases

- In `src/rs/vertebra-http/src/main.rs`:
  - Replace line 313 (`BatchBridge` `.expect()`) in `spawn_response_reader` by returning early after logging `"batch bridge not initialized"` at `tracing` error level when `get()` returns `None`.
  - Replace line 588 (worker thread spawn `.expect()`) in `spawn_python_workers` by mapping the I/O error into a `PyRuntimeError` carrying the thread index and error text. On spawn failure after earlier threads started, set `stop_event` and join already-spawned handles before returning the error.
  - Replace lines 795, 894, 929, 953, and 993 inside `run_server` (which returns `Result<(), BoxError>`) using `.map_err(...)` and `?`, matching the error propagation style at line 922.
- In `src/rs/vertebra-http/src/hmr.rs`:
  - Add a private infallible helper `fn build_response(status: StatusCode, body: Bytes) -> HyperResponse` that initializes `Response` with a `Full` body and assigns `status_mut()` directly (matching `src/rs/vertebra-http/src/assets.rs:292-295` [^src-http-assets]).
  - Replace all seven `.unwrap()` calls (lines 181, 200, 213, 282, 294, 301, 308) by mutating `version_mut()` and `headers_mut().insert(...)` directly. Parse the `accept` header value with `HeaderValue` `from_str` on the `SWITCHING_PROTOCOLS` path (line 179), returning `bad_request("invalid websocket key")` on failure instead of panicking.
- Add unit tests in `hmr.rs` verifying `status_response`, `method_not_allowed`, `bad_request`, and `not_found` headers and status codes.

## Test Matrix

| Case | Target | Observable Assertion |
| :--- | :--- | :--- |
| Zero production panics in `main.rs` and `hmr.rs` | `rg` + `cargo clippy` | Zero `.unwrap()` or `.expect()` calls remain outside `#[cfg(test)]` blocks in both files. |
| HMR response helpers preserve status, headers, and bodies | `cargo test -p vertebra-http hmr` | Status codes (`200`, `204`, `400`, `404`, `405`, `413`, `101`), `Cache-Control`, `Allow`, and `Content-Type` match existing contracts. |
| Feature-gated builds compile without errors | `cargo check -p vertebra-http` | Both default (`python`) and `--no-default-features` targets compile with `-D warnings`. |

## Verification

Run targeted Rust tests and Clippy across feature configurations:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --no-default-features --all-targets -- -D warnings
```

## Acceptance Criteria

- [ ] All 7 `.expect()` calls in `main.rs` propagate typed errors or handle missing state without panicking.
- [ ] All 7 `.unwrap()` calls in `hmr.rs` are replaced with infallible `Response` construction and checked `HeaderValue` parsing.
- [ ] Targeted `cargo test` and both feature-matrix `cargo clippy -- -D warnings` checks pass.

[^src-http-main]: `src/rs/vertebra-http/src/main.rs` — vertebra-server binary startup and supervision.
[^src-http-hmr]: `src/rs/vertebra-http/src/hmr.rs` — HMR WebSocket upgrade and signal HTTP handlers.
[^src-http-assets]: `src/rs/vertebra-http/src/assets.rs` — Infallible Response construction idiom.
