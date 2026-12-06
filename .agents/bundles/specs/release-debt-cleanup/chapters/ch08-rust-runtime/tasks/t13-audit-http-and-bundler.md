---
type: Task
id: "ch08-rust-runtime:t13"
chapter_id: ch08-rust-runtime
title: "Audit and cut http assets, SSE, config, and bundler"
description: "Audit vertebra-http assets.rs, sse.rs, config.rs, and the vertebra-bundler sources for dead items, wrappers, restating comments, and swallowed errors, and remove the crate-wide useless_conversion allow in the bundler."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t05"
read_set:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/ssr.rs
  - src/py/vertebra/_bundler.pyi
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/config.rs
  - src/rs/vertebra-bundler/src/css.rs
  - src/rs/vertebra-bundler/src/declarations.rs
  - src/rs/vertebra-bundler/src/errors.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/precompress.rs
  - src/rs/vertebra-bundler/src/ssr.rs
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 250
plan_revision: 1
plan_commit: 83450587
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (finding 11, not-audited list)"
tags:
  - rust
  - audit
  - vertebra-http
  - bundler
---

# Audit and cut http assets, SSE, config, and bundler

## Objective & Scope Boundary

The scout did not review `assets.rs` (2,422 lines), `sse.rs`, `config.rs`, most of vertebra-http beyond `response.rs` and the dispatcher, or the bundler (2,386 lines) [^scout-rust-runtime]. Audit these files and cut what has evidence. Remove `#![allow(clippy::useless_conversion)]` from `vertebra-bundler/src/lib.rs` and fix the sites Clippy then reports. Class: `equivalent` only.

## Bounded Read Manifest

- The listed http and bundler files in full.
- `_bundler.pyi` to confirm which bundler items reach Python.
- `tests/it/{assets_and_observability,sse_hub,hmr}.rs`.

## Contracts & Edge Cases

- Look for the same patterns as `t12`: zero-reference pub items, forwarding wrappers, restating comments, swallowed `Result`s on our own code, and duplicated helpers.
- `config.rs` validation of user-supplied server config is boundary validation and stays.
- Asset path confinement, symlink checks, and ETag handling are security checks and stay.
- `useless_conversion` fixes usually drop `.into()` on `PyResult` returns. Use a single-site `#[allow(clippy::useless_conversion, reason = "...")]` only where PyO3 macro expansion triggers the lint.
- `#[allow(dead_code)]` keep-alive field in `ssr.rs` stays.
- Bundler is a PyO3 crate: run `make dev-ext EXT=bundler` and the `_bundler` stubtest.
- Record each cut, or "no cut" with a reason, in the commit message.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Assets | `cargo test -p vertebra-http --test it assets_and_observability` | Pass. |
| SSE and HMR | `cargo test -p vertebra-http --test it -- sse_hub hmr` | Pass. |
| Bundler lint | `cargo clippy -p vertebra-bundler --all-targets -- -D warnings` | Pass with no crate-wide allow. |
| Bundler stub | `mypy.stubtest vertebra._bundler` | Pass. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it --quiet -- assets_and_observability sse_hub hmr
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-bundler --all-targets --quiet -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-bundler --lib --quiet
make dev-ext EXT=bundler && uv run --no-sync python -m mypy.stubtest vertebra._bundler
```

## Acceptance Criteria

- `vertebra-bundler/src/lib.rs` has no crate-wide `#![allow]`.
- Each audited file has a recorded cut list or a "no cut" reason.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 11, not-audited list).
