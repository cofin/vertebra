---
type: Task
id: "ch08-rust-runtime:t01"
chapter_id: ch08-rust-runtime
title: "Delete dead vertebra-core pub items and the guards module"
description: "Remove vertebra-core pub items whose only repo-wide reference is their definition, and delete the bench-only guards module with its bench target."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/channel.rs::SpscRing::recv_with_flags"
  - "src/rs/vertebra-core/src/channel.rs::SpscRing::recv_timeout_with_flags"
  - "src/rs/vertebra-core/src/broker.rs::ShmLeaseTable::open_with_statements_matching"
  - "src/rs/vertebra-core/src/broker.rs::ShmLeaseTable::region_arc"
  - "src/rs/vertebra-core/src/broker.rs::ShmStatementCache::from_raw_ptrs"
  - "src/rs/vertebra-core/src/broker_attach.rs::encode_handshake_frame"
  - "src/rs/vertebra-core/src/vector.rs::VECTOR_CACHE_MAGIC"
  - src/rs/vertebra-core/src/guards.rs
  - src/rs/vertebra-core/benches/guards.rs
  - src/rs/vertebra-core/Cargo.toml
  - src/rs/vertebra-core/src/lib.rs
files:
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/broker.rs
  - src/rs/vertebra-core/src/broker_attach.rs
  - src/rs/vertebra-core/src/vector.rs
  - src/rs/vertebra-core/src/guards.rs
  - src/rs/vertebra-core/src/lib.rs
  - src/rs/vertebra-core/benches/guards.rs
  - src/rs/vertebra-core/Cargo.toml
tests:
  - src/rs/vertebra-core/tests/it/broker.rs
estimated_loc: 450
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: bc75c85e
verification_evidence: "cargo check all-targets exit 0, vertebra-core lib 253 passed + broker ITs 13 passed, VECTOR_FLAG_L2_NORMALIZED kept"
updated_at: "2026-12-06T09:25:00Z"
commit: bc75c85e
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 1 and 2)"
tags:
  - rust
  - dead-code
  - vertebra-core
---

# Delete dead vertebra-core pub items and the guards module

## Objective & Scope Boundary

Delete vertebra-core pub items that nothing calls, and the `guards` module that only a bench uses [^scout-rust-runtime]. Class: `equivalent`. Wrapper ladders in `broker.rs` belong to `t03`. Dead items named in `.agents/bundles/knowledge/**` (`recv_view`, `recv_view_timeout`, `recv_timeout_with`, `spawn_stdout`, `SpanRecord`) belong to PA-36 task `t23`.

## Bounded Read Manifest

- `channel.rs`: `recv_with_flags` and `recv_timeout_with_flags` on the SPSC ring.
- `broker.rs`: `ShmLeaseTable::open_with_statements_matching`, `region_arc`, `from_raw_ptrs`.
- `guards.rs` (`validate_jwt`, `RateLimiter`), `benches/guards.rs`, the `[[bench]] name = "guards"` entry in `Cargo.toml`, and `pub mod guards;` in `lib.rs`.
- `broker_attach.rs::encode_handshake_frame` and `vector.rs` constants (`VECTOR_CACHE_MAGIC`, `VECTOR_CACHE_VERSION`; keep `VECTOR_FLAG_L2_NORMALIZED` at `vector.rs:16`).

## Contracts & Edge Cases

- Delete exactly these items. Each had only its definition as a hit for `git grep -n -w -F <name> -- src tools docs .agents` at plan time, across every `pub` item in `channel.rs`, `broker.rs`, `guards.rs`, `broker_attach.rs`, `logger.rs`, `telemetry.rs`, and `vector.rs`:
  - `channel.rs`: `SpscRing::recv_with_flags`, `SpscRing::recv_timeout_with_flags`.
  - `broker.rs`: `ShmLeaseTable::open_with_statements_matching`, `ShmLeaseTable::region_arc`, `ShmStatementCache::from_raw_ptrs`.
  - `broker_attach.rs`: `encode_handshake_frame`.
  - `vector.rs`: `VECTOR_CACHE_MAGIC`, `VECTOR_CACHE_VERSION`. **Keep `VECTOR_FLAG_L2_NORMALIZED`** (`vertebra-core/src/vector.rs:16`) consistently with `FLAG_COMPRESSED`, `SSL_REQUEST_CODE`, and `CAP_*`.
  - The whole `guards` module (`validate_jwt`, `RateLimiter`) with its bench.
- Re-run the grep for each item at start. If an item gained a caller, keep it and record it in `verification_evidence`.
- Before deleting, confirm the item is not a `#[pyfunction]`, a `#[pymethods]` member, a trait impl, or a `pub use` re-export target in `lib.rs`.
- Delete nothing beyond this list. A further dead item found during execution goes to `/flow:revise`, not into this task or `t23`.
- `guards.rs` is unrelated to the shipped `RateLimiter` pyclass in `vertebra-py/src/telemetry.rs`; that one stays.
- `open_with_statements_internal` keeps serving `open_with_statements`; `t03` decides whether to fold it.
- Keep list: layout asserts and `SAFETY` comments stay byte-identical.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Crate builds without guards | `cargo check -p vertebra-core --all-targets` | Exits `0`; no `guards` bench target remains. |
| Broker behavior unchanged | `cargo test -p vertebra-core broker` | Existing lease and cache tests pass. |
| No dangling references | `git grep -n -w -e validate_jwt -e recv_with_flags -e recv_timeout_with_flags -e open_with_statements_matching -e region_arc -e from_raw_ptrs -e encode_handshake_frame -e VECTOR_CACHE_MAGIC -e VECTOR_CACHE_VERSION -- src` | No hits (`VECTOR_FLAG_L2_NORMALIZED` stays defined at `vector.rs:16`). |

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-storage --all-targets --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker --quiet
```

## Acceptance Criteria

- Every listed item is gone, and each had only its definition as a hit.
- `vertebra-core/src/guards.rs`, `benches/guards.rs`, and the bench entry are gone.
- No knowledge-named item is deleted here.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 1 and 2).
