---
type: Task
id: "ch08-rust-runtime:t13"
chapter_id: ch08-rust-runtime
title: "Audit and cut http assets, SSE, config, and bundler"
description: "Cut dead SSE/asset helpers and per-request allocations in vertebra-http assets.rs, sse.rs, and config.rs, remove unused allows in vertebra-bundler, and share drain_hmr_events."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t05"
read_set:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/ssr.rs
  - src/py/vertebra/_bundler.pyi
files:
  - src/rs/vertebra-http/src/assets.rs
  - src/rs/vertebra-http/src/sse.rs
  - src/rs/vertebra-http/src/config.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-bundler/src/lib.rs
  - src/rs/vertebra-bundler/src/bundler.rs
  - src/rs/vertebra-bundler/src/hmr.rs
  - src/rs/vertebra-bundler/src/ssr.rs
tests:
  - src/rs/vertebra-http/tests/it/assets_and_observability.rs
  - src/rs/vertebra-http/tests/it/sse_hub.rs
  - src/rs/vertebra-http/tests/it/hmr.rs
estimated_loc: 220
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: ed78fc5c
verification_evidence: "cargo clippy -D warnings pass with zero bundler allows, 120 http/bundler tests + _bundler stubtest pass"
updated_at: "2026-12-06T09:25:00Z"
commit: ed78fc5c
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

Apply concrete `equivalent` cuts and allocation removals in `vertebra-http/src/{assets.rs,sse.rs,config.rs}` and `vertebra-bundler/src/{lib.rs,ssr.rs,bundler.rs,hmr.rs}` [^scout-rust-runtime].

## Bounded Read Manifest

- `src/rs/vertebra-http/src/sse.rs:66,72,105-109,129-176,377-382` and `tests/it/sse_hub.rs:16,31`
- `src/rs/vertebra-http/src/assets.rs:269,914-942,1524-1528,1580-1598`
- `src/rs/vertebra-http/src/config.rs:506-521,679-682`
- `src/rs/vertebra-bundler/src/{lib.rs:6,ssr.rs:122,bundler.rs:152-174,hmr.rs:199-227}` and `_bundler.pyi`

## Contracts & Edge Cases

- `vertebra-http/src/sse.rs:66,72,105-109,129-176,377-382`:
  - Delete dead `SseHub::publish_raw` and `encode_sse_event` wrapper (update the 2 test lines in `tests/it/sse_hub.rs:16,31`).
  - Keep `SseEvent::with_retry_ms` and `SseEvent::with_comment` (`:66,72`) narrowed to `pub(crate)`.
  - Use `itoa_buf(retry_ms)` instead of `.to_string()`.
  - Return `Cow<'_, str>` from `sanitize_header_field` to avoid allocating on clean inputs.
  - Replace `split_whatwg_lines`'s `Vec<&str>` allocation with zero-alloc `for_each_whatwg_line`.
- `vertebra-http/src/assets.rs:269,914-942,1524-1528,1580-1598`:
  - Replace `format!("/{p}")` (7 allocs/req) with `strip_suffix(*p).is_some_and(...)`.
  - Replace `split().collect::<Vec<_>>()` with a 1-element lookahead iterator.
  - Clean unused `dev_proxy_url` field and getters.
  - Keep asset path confinement, symlink checks, and ETag handling untouched.
- `vertebra-http/src/config.rs:506-521,679-682`: extract `env_flag(key: &str) -> bool`. Keep user-supplied server config validation untouched.
- `vertebra-bundler`:
  - Remove unused `#[allow(dead_code)]` at `ssr.rs:122` and crate-wide `#![allow(clippy::useless_conversion)]` at `lib.rs:6` (fix any sites Clippy reports; use single-site `#[allow(clippy::useless_conversion, reason = "...")]` only where PyO3 macro expansion requires it).
  - Extract `drain_hmr_events` shared by `bundler.rs:152-174` and `hmr.rs:199-227`.
- Bundler is a PyO3 crate: run `make dev-ext EXT=bundler` and the `_bundler` stubtest.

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

- `vertebra-bundler/src/lib.rs` has no crate-wide `#![allow]`, `ssr.rs:122` has no unused `#[allow(dead_code)]`, and `drain_hmr_events` is shared.
- `SseHub::publish_raw` and `encode_sse_event` are deleted, `with_retry_ms`/`with_comment` stay `pub(crate)`, and the zero-alloc SSE/asset cuts pass tests and Clippy.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (finding 11, not-audited list).
