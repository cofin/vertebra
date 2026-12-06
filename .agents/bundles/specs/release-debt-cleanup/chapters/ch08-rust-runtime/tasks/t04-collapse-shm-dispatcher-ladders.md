---
type: Task
id: "ch08-rust-runtime:t04"
chapter_id: ch08-rust-runtime
title: "Collapse SHM dispatcher wrapper ladders"
description: "Delete the dead dispatch_shm entry point and fold the dispatch_shm_vec and Dispatcher constructor ladders into single functions."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t02"
read_set:
  - "src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher::dispatch_shm"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher::dispatch_shm_vec"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher::dispatch_shm_vec_from_shard"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs::ShmDispatcher::new"
  - "src/rs/vertebra-http/src/dispatcher/mod.rs::Dispatcher::new"
  - "src/rs/vertebra-http/src/dispatcher/mod.rs::Dispatcher::new_shm"
  - "src/rs/vertebra-http/src/dispatcher/mod.rs::Dispatcher::dispatch_requests"
files:
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/dispatcher/mod.rs
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
  - src/rs/vertebra-http/tests/it/broker_shm.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/tests.rs
  - src/rs/vertebra-http/tests/it/dispatcher.rs
  - src/rs/vertebra-http/tests/it/broker_shm.rs
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: a7a55469
verification_evidence: "cargo clippy -D warnings pass, vertebra-http dispatcher/streaming/collector 92 passed"
updated_at: "2026-12-06T09:25:00Z"
commit: a7a55469
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (findings 1, 3, 4)"
tags:
  - rust
  - indirection
  - vertebra-http
  - hot-path
---

# Collapse SHM dispatcher wrapper ladders

## Objective & Scope Boundary

Delete the dead `ShmDispatcher::dispatch_shm` and fold the dispatcher wrapper ladders in `vertebra-http/src/dispatcher/` [^scout-rust-runtime]. Class: `equivalent`. The body of `dispatch_shm_vec_from_shard_with_scratch` stays untouched (keep list). Mutex-poison style changes belong to `t21` (PA-22).

## Bounded Read Manifest

- `shm.rs`: `dispatch_shm` (zero callers), `dispatch_shm_vec`, `dispatch_shm_vec_from_shard`, `dispatch_shm_vec_from_shard_with_scratch`, `new`, `new_with_queue_depth`.
- `mod.rs`: `Dispatcher::new`, `new_with_queue_depth`, `new_shm`, `new_shm_with_queue_depth`, `dispatch`, `dispatch_requests`.
- `dispatcher/tests.rs`, `tests/it/dispatcher.rs`, `tests/it/broker_shm.rs` for test-only callers.

## Contracts & Edge Cases

- Delete `dispatch_shm`.
- Each `x` / `x_with_queue_depth` pair becomes one function taking the queue depth; production callers pass the default constant explicitly.
- `dispatch_shm_vec` and `dispatch_shm_vec_from_shard` collapse into the `_with_scratch` form when every production caller can supply the shard and scratch buffer. If a caller cannot, keep exactly one thin entry point and document why in its doc comment.
- Do not add a call frame or allocation to the per-batch path. A wrapper removal that forces a new `Vec` per call is rejected.
- Pub items reached only from tests become `pub(crate)` or move under `#[cfg(test)]`.
- Keep list: SHM dispatch loop body, correlation shard locking, and ring orderings.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Dispatcher unit tests | `cargo test -p vertebra-http --lib dispatcher` | Pass. |
| Dispatcher integration | `cargo test -p vertebra-http --test it dispatcher` | Pass. |
| Broker SHM integration | `cargo test -p vertebra-http --test it broker_shm` | Pass. |
| Hot path | `make bench-micro` before and after | No regression beyond the `make bench-check` threshold. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http dispatcher --quiet
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http --test it broker_shm --quiet
```

Run `make bench-micro` before the first edit and after the last; record both numbers in the commit message.

## Acceptance Criteria

- `dispatch_shm` is gone, and no dispatcher function only forwards a default argument.
- The dispatch loop body is byte-identical.
- Bench numbers are recorded and within threshold.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (findings 1, 3, 4).
