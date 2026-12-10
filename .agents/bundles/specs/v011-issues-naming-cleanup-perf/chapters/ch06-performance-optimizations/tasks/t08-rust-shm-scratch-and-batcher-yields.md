---
type: Task
id: "ch06-performance-optimizations:t08"
chapter_id: ch06-performance-optimizations
title: "Preserve ShmDispatchScratch.components capacity and tune RequestBatcher yields"
description: "Keep ShmDispatchScratch.components heap capacity intact across SHM batches in recycle_slice_vec and yield in RequestBatcher.run only when the channel is non-empty."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:83-118"
  - "src/rs/vertebra-http/src/dispatcher/shm.rs:750-780"
  - "src/rs/vertebra-http/src/batcher.rs:14-43"
  - "src/rs/vertebra-http/src/batcher.rs:180-232"
files:
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/batcher.rs
tests:
  - src/rs/vertebra-http/src/dispatcher/shm.rs
  - src/rs/vertebra-http/src/batcher.rs
estimated_loc: 90
plan_revision: 1
plan_commit: 13bb251
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: src-http-shm
    resource: src/rs/vertebra-http/src/dispatcher/shm.rs
    title: "Rust shared-memory dispatcher scratch buffers"
  - id: src-http-batcher
    resource: src/rs/vertebra-http/src/batcher.rs
    title: "Rust HTTP request batcher loop"
tags:
  - performance
  - rust
  - shm
  - http
completed_at: 2026-12-10T00:46:51Z
blocked_reason: null
---

# Task t08: Preserve `ShmDispatchScratch.components` Capacity and Tune `RequestBatcher` Yields

## Objective & Scope Boundary

Fix the zero-capacity regression in `recycle_slice_vec` (`perf-01`, `REQ-18`) in `src/rs/vertebra-http/src/dispatcher/shm.rs` [^src-http-shm] and avoid unconditional Tokio task yields on idle queues in `RequestBatcher.run` (`perf-12` batcher part, `REQ-18`) in `src/rs/vertebra-http/src/batcher.rs` [^src-http-batcher]. Do not modify `assets.rs` or `sse.rs` (owned by `t09`).

## Bounded Read Manifest

- `src/rs/vertebra-http/src/dispatcher/shm.rs:83-118`: Inspect `ShmDispatchScratch`, `reclaim_writer`, and `recycle_slice_vec`.
- `src/rs/vertebra-http/src/dispatcher/shm.rs:750-780`: Inspect `recycle_slice_vec` call site during batch dispatch.
- `src/rs/vertebra-http/src/batcher.rs:14-43`: Inspect `BatchLimit` struct fields and constructors.
- `src/rs/vertebra-http/src/batcher.rs:180-232`: Inspect `RequestBatcher.run` drain and `tokio.task.yield_now` condition.

## Symbol & Signature Contracts

Update `src/rs/vertebra-http/src/dispatcher/shm.rs` [^src-http-shm]:

- Rewrite `fn recycle_slice_vec<'a, 'b>(mut v: Vec<&'a [u8]>) -> Vec<&'b [u8]>`:
  - Call `v.clear();` so length is `0`.
  - Wrap `v` in `ManuallyDrop` (`std.mem.ManuallyDrop.new(v)`).
  - Extract `ptr = v.as_mut_ptr().cast()` targeting `*mut &'b [u8]` and `cap = v.capacity()`.
  - Document a clear `// SAFETY:` comment noting that `len == 0` after `v.clear()`, `&'a [u8]` and `&'b [u8]` share identical size and alignment, `ManuallyDrop` transfers buffer ownership without double-free, and return `Vec.from_raw_parts(ptr, 0, cap)` inside an `unsafe` block.
  - Confirm `#[deny(unsafe_op_in_unsafe_fn)]` and Clippy pass with zero warnings.

Update `src/rs/vertebra-http/src/batcher.rs` [^src-http-batcher]:

- Keep `BatchLimit` and `RequestBatcher` public APIs unchanged (do NOT add speculative builder methods or unused delay fields).
- In `RequestBatcher.run` (line 198):
  - Tighten the yield condition from `pending.len() < max_size && (self.dispatcher.in_flight() > 0 || !self.rx.is_empty())` to `pending.len() < max_size && !self.rx.is_empty()`.
  - When `self.rx.is_empty()` is `true`, drain `pending` immediately without burning a `tokio.task.yield_now().await` scheduler turn even while `self.dispatcher.in_flight() > 0`.

## Edge Cases & Error Semantics

- **Zero-capacity input to `recycle_slice_vec`**: An empty vector (`Vec.new()`) has a dangling non-null aligned pointer and `cap == 0`; `Vec.from_raw_parts(ptr, 0, 0)` is documented sound in Rust `std` and preserves `cap == 0` without allocating.
- **High-capacity input to `recycle_slice_vec`**: A vector grown to capacity `>= 64` retains the exact pointer address and capacity across round-trip `'a -> 'static -> 'b` lifetime conversions.
- **Channel close during drain**: `RequestBatcher.run` still flushes any remaining `pending` requests when `self.rx.recv().await` returns `None`.
- **Non-empty queue coalescing**: When `pending.len() < max_size` and another producer enqueues right after the first `try_recv` loop exits (`self.rx.is_empty() == false`), yielding once still coalesces newly queued items up to `max_size`.

## Public-Seam Test Blueprint

Update inline `#[cfg(test)]` suites in `src/rs/vertebra-http/src/dispatcher/shm.rs` and `src/rs/vertebra-http/src/batcher.rs`:

- In `dispatcher/shm.rs`: push local byte references into `Vec<&[u8]>` with capacity `>= 64` and run `recycle_slice_vec` through `'static` and back to a shorter lifetime. Assert `len() == 0`, preserved `capacity() >= 64`, and identical `as_ptr()` address.
- In `batcher.rs`: add async unit tests verifying `RequestBatcher` drains immediately with zero extra yield on an empty channel even with `in_flight > 0`, and coalesces buffered requests up to `BatchLimit.max` when `!self.rx.is_empty()`.

## Verification

Run targeted `vertebra-http` unit tests, Clippy, and Criterion throughput check:

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http dispatcher::shm -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-http batcher -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression,gcp -- -D warnings
cargo bench --manifest-path src/rs/Cargo.toml -p vertebra-http --bench server_throughput -- --test
```

## Acceptance Criteria

- [x] `recycle_slice_vec` preserves the exact heap pointer and capacity across lifetime conversions with zero reallocation.
- [x] `RequestBatcher.run` yields only when `pending.len() < max_size && !self.rx.is_empty()`.
- [x] `BatchLimit` and `RequestBatcher` public APIs stay unchanged without speculative builders.
- [x] Targeted `cargo test -p vertebra-http`, `cargo clippy`, and `server_throughput --test` pass with zero warnings.

## Notes & Discoveries

- `v.clear(); v.into_iter().map(...).collect()` returned a zero-capacity `Vec` because `IntoIter` on an empty `Vec` short-circuits in `SpecFromIter`, discarding the heap buffer on every SHM batch.
- `vertebra-http` defines features `tls,http3,compression` (not `gcp`, which lives on `vertebra-py`/`vertebra-db`); `cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-http --all-targets --features tls,http3,compression -- -D warnings` passed with zero warnings.

[^src-http-shm]: `src/rs/vertebra-http/src/dispatcher/shm.rs` — Rust shared-memory dispatcher scratch buffers.
[^src-http-batcher]: `src/rs/vertebra-http/src/batcher.rs` — Rust HTTP request batcher loop.
