---
type: Task
id: "ch06:t34"
chapter_id: ch06-monolith-rewrites
title: "Move vertebra-http/src/response.rs to response/mod.rs and extract response/tests.rs"
description: "Convert vertebra-http/src/response.rs into a module directory by moving production code into response/mod.rs and extracting the 1,740-line inline #[cfg(test)] suite into response/tests.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t53"
read_set:
  - "src/rs/vertebra-http/src/response.rs:1-85"
  - "src/rs/vertebra-http/src/response.rs:2045-2085"
files:
  - src/rs/vertebra-http/src/response.rs
  - src/rs/vertebra-http/src/response/mod.rs
  - src/rs/vertebra-http/src/response/tests.rs
tests:
  - src/rs/vertebra-http/src/response/tests.rs
estimated_loc: 90
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: http-response
    resource: "repo:src/rs/vertebra-http/src/response.rs::build_response"
    title: "HTTP request dispatch and response builder monolith"
tags:
  - refactoring
  - rust
  - http
  - modularity
---

# Task ch06:t34 — Move vertebra-http/src/response.rs to response/mod.rs and extract response/tests.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-http/src/response.rs` into `src/rs/vertebra-http/src/response/mod.rs` + `src/rs/vertebra-http/src/response/tests.rs` matching the workspace `dispatcher/mod.rs` + `dispatcher/tests.rs` convention[^http-response]. Preserve every upstream `ch01` (TLS identity, WS mount enforcement, `DISCOVERY_HANDLER_ID`) and `ch04` (ref-counted access log, exact-size header encoding) change.

## Bounded Read Manifest

- `src/rs/vertebra-http/src/response.rs:1-85` — module imports, constants, and public entry points.
- `src/rs/vertebra-http/src/response.rs:2045-2085` — boundary between production code and `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- Delete `src/rs/vertebra-http/src/response.rs` and place all production items into `src/rs/vertebra-http/src/response/mod.rs`.
- Extract the full `#[cfg(test)] mod tests` body into `src/rs/vertebra-http/src/response/tests.rs` starting with `use super::*;` and declare `#[cfg(test)] mod tests;` at the end of `response/mod.rs`.
- Keep all `pub` and `pub(crate)` item paths (`vertebra_http::response::*`) unchanged so `lib.rs`, `server.rs`, `http3.rs`, and `main.rs` require zero edits.
- Pass file-scoped `rustfmt --edition 2024 --check` and `cargo clippy --all-targets -- -D warnings` under `--features tls,http3,compression` (respecting `unsafe_op_in_unsafe_fn = "deny"` and `allow_attributes_without_reason = "warn"`).

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All extracted `response::tests` | Run `cargo test -p vertebra-http --features tls,http3,compression response::tests` | Every test compiles and passes identically |
| Clippy and formatting | Run `rustfmt --edition 2024 --check` on touched files and `cargo clippy -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-http/src/response/mod.rs src/rs/vertebra-http/src/response/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --features tls,http3,compression response::tests -q
```

## Acceptance Criteria

- `src/rs/vertebra-http/src/response.rs` is removed and replaced by `response/mod.rs` and `response/tests.rs`.
- Zero inline `#[cfg(test)] mod tests { ... }` blocks remain inside `response/mod.rs`.
- `rustfmt`, `cargo clippy`, and all `response::tests` pass.
