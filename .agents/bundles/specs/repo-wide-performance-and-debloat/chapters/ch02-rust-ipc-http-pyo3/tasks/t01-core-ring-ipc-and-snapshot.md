---
type: Task
id: "ch02:t01"
chapter_id: ch02-rust-ipc-http-pyo3
title: "Optimize vertebra-core SHM rings, futex gating, snapshot check, and multipart validation"
description: "Fix active_tier_mask fast path, waiter-gate SPSC/MPMC SeqCst counters, eliminate empty MpmcRing::try_recv_batch scratch buffer, add BatchSnapshot::has_reserved(), and add zero-allocation validate_multipart_body."
status: stable
state: completed
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: []
read_set:
  - .agents/bundles/specs/repo-wide-performance-and-debloat/chapters/ch02-rust-ipc-http-pyo3/spec.md
  - src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
  - src/rs/vertebra-core/src/channel/spsc.rs
  - src/rs/vertebra-core/src/channel/mpmc.rs
  - src/rs/vertebra-core/src/transport/snapshot.rs
  - src/rs/vertebra-core/src/router.rs
  - src/rs/vertebra-core/src/multipart.rs
files:
  - src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
  - src/rs/vertebra-core/src/channel/spsc.rs
  - src/rs/vertebra-core/src/channel/mpmc.rs
  - src/rs/vertebra-core/src/transport/snapshot.rs
  - src/rs/vertebra-core/src/router.rs
  - src/rs/vertebra-core/src/multipart.rs
tests:
  - src/rs/vertebra-core/src/transport/ring_pair/tests.rs
  - src/rs/vertebra-core/src/channel/tests.rs
  - src/rs/vertebra-core/src/transport/tests.rs
estimated_loc: 280
plan_revision: 3
plan_commit: f9db7db3
commit: 1fbbd34c
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: ch-spec
    resource: ../spec.md
    title: "Chapter 02 specification and shared contracts"
  - id: rs-tiered
    resource: repo:src/rs/vertebra-core/src/transport/ring_pair/tiered.rs
    title: "TieredRingSet active_tier_mask and drain fast paths"
  - id: rs-spsc
    resource: repo:src/rs/vertebra-core/src/channel/spsc.rs
    title: "SpscRing futex counters and Dekker should_notify_and_clear"
  - id: rs-mpmc
    resource: repo:src/rs/vertebra-core/src/channel/mpmc.rs
    title: "MpmcRing::try_recv_batch and should_notify_and_clear"
  - id: rs-snapshot
    resource: repo:src/rs/vertebra-core/src/transport/snapshot.rs
    title: "BatchSnapshot backing variants and node accessors"
  - id: rs-multipart
    resource: repo:src/rs/vertebra-core/src/multipart.rs
    title: "Streaming multipart parser and limit enforcement"
tags:
  - performance
  - rust
  - ipc
  - shm
  - rings
---

# Task ch02:t01 — Optimize vertebra-core SHM rings, futex gating, snapshot check, and multipart validation

## Objective & Scope Boundary

Eliminate wasted cross-core SHM reads, unconditional `SeqCst` atomic RMWs, and empty-poll heap allocations in `vertebra-core`'s ring transport while adding `BatchSnapshot::has_reserved()` and zero-allocation `validate_multipart_body` for downstream tasks[^ch-spec].

Changes stay strictly inside the six listed `vertebra-core` modules and their unit tests. Do not modify `control.rs`, `broker/`, `vector.rs`, `py_async.rs`, or `outbound/`.

## Bounded Read Manifest

- `../spec.md` — Shared contracts for `TieredRingSet`, `BatchSnapshot::has_reserved`, and `validate_multipart_body`[^ch-spec].
- `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs` — Inspect `mark_tier_active`, `clear_tier_if_empty`, `try_recv_view`, `drain_frames_with`, and `try_recv_response`[^rs-tiered].
- `src/rs/vertebra-core/src/channel/spsc.rs` — Inspect `SlotView::release`, `should_notify_and_clear`, `publish_write`, `publish_read`, `park_send`, and `park_recv`[^rs-spsc].
- `src/rs/vertebra-core/src/channel/mpmc.rs` — Inspect `should_notify_and_clear` and `try_recv_batch`[^rs-mpmc].
- `src/rs/vertebra-core/src/transport/snapshot.rs` & `src/rs/vertebra-core/src/router.rs` — Inspect `BatchSnapshot` variants and reserved `HandlerId` constants (`0xFFFE_0000_0000_0001..=5`)[^rs-snapshot].
- `src/rs/vertebra-core/src/multipart.rs` — Inspect `parse_multipart_body`[^rs-multipart].

## Contracts & Edge Cases

- **`TieredRingSet` active-tier mask (`src/rs/vertebra-core/src/transport/ring_pair/tiered.rs::TieredRingSet`)**: Move `mark_tier_active(bit)` calls to run AFTER `ring.try_send_with` / `ring.send_with` succeeds using `flags.fetch_or(bit, Ordering::SeqCst)`. In `clear_tier_if_empty`, insert `std::sync::atomic::fence(Ordering::SeqCst)` between `flags.fetch_and(!bit, Ordering::SeqCst)` and `ring.has_data_acquire()`. Remove `!self.has_non_small_data()` in `try_recv_view` and `try_recv_response` and `!ring.has_data_acquire()` in `try_recv_view`, `drain_frames_with`, and `try_recv_response` so `mask == 0` never reads medium/large/xlarge cache lines[^ch-spec][^rs-tiered].
- **Waiter-gated futex counters (`spsc.rs`, `mpmc.rs`)**: In `SlotView::release`, `publish_write`, and `publish_read`, execute `std::sync::atomic::fence(Ordering::SeqCst)` after storing `write_head`/`read_head` (`Release`), then load `recv_waiters`/`send_waiters` (`Relaxed`); only execute `wait_*_ptr().fetch_add(1, Ordering::SeqCst)` and `wake_*` when waiters > 0. Verify `park_send`/`park_recv` load `wait_word` BEFORE incrementing `send_waiters`/`recv_waiters` (`SeqCst`) and re-checking heads (`SeqCst`) so no wakeup is lost. In both `SpscRing::should_notify_and_clear` and `MpmcRing::should_notify_and_clear`, emit `fence(Ordering::SeqCst)`, check `consumer_sleeping().load(Ordering::Relaxed) != 0`, and call `swap(0, Ordering::SeqCst)` only when non-zero[^rs-spsc][^rs-mpmc].
- **Zero-empty-alloc `MpmcRing::try_recv_batch` (`mpmc.rs`)**: Return `Vec::new()` immediately when `max == 0 || !self.has_data()`. Read each claimed slot directly into a `Vec<u8>` sized to `header.len` (via an internal `try_recv_vec_with_flags` helper) instead of allocating `vec![0u8; self.payload_capacity()]`[^rs-mpmc].
- **`BatchSnapshot::has_reserved()` (`snapshot.rs`, `router.rs`)**: Add `pub const fn is_reserved_handler_id(id: HandlerId) -> bool` in `router.rs` matching the 5 reserved IDs. Expose `pub fn has_reserved(&self) -> bool` on `BatchSnapshot` scanning node `handler_id`s across `Slab`, `InProcess`, and `ShmSlot` backings without allocating[^ch-spec][^rs-snapshot].
- **Zero-allocation `validate_multipart_body` (`multipart.rs`)**: Add `pub async fn validate_multipart_body(body: Bytes, content_type_header: &str, limits: &MultipartLimits) -> Result<(), MultipartError>` enforcing total size, boundary syntax, `max_fields`, `max_file_size` per field, `max_total_size`, and stream well-formedness while discarding chunk bytes instead of copying into `BytesMut`/`String`/`Vec<MultipartPart>`[^ch-spec][^rs-multipart].

## Test Matrix

| Case | Verification Target | Assertion |
|---|---|---|
| Small-only burst with `mask == 0` | `ring_pair/tests.rs` | `try_recv_view`, `drain_frames_with`, and `try_recv_response` deliver all small frames without touching non-small tiers |
| Concurrent non-small send vs `clear_tier_if_empty` | `ring_pair/tests.rs` | Multi-thread stress loop over medium/large/xlarge never strands a frame with `active_tier_mask() == 0` |
| Blocking SPSC `send`/`recv` under full/empty ring | `channel/tests.rs` | Waiter-gated futex wakeups and `should_notify_and_clear` never stall across 10k ping-pong iterations |
| Empty and partial `MpmcRing::try_recv_batch` | `channel/tests.rs` | Empty ring returns empty `Vec` with `capacity() == 0`; non-empty returns exact payload lengths and flags |
| `BatchSnapshot::has_reserved` across all backings | `transport/tests.rs` | Returns `false` for user handler IDs and `true` for each of the 5 reserved handler IDs across `Slab`, `InProcess`, and `ShmSlot` |
| `validate_multipart_body` limits & malformed inputs | `multipart.rs` (`#[cfg(test)]`) | Matches `parse_multipart_body` error variants and status codes (`400`/`413`) on valid, oversized field, oversized total, too many fields, missing boundary, and truncated bodies |

## Verification

```bash
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --lib --tests -- -D warnings && \
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --lib -- transport::ring_pair channel::tests transport::tests multipart --quiet
```

## Acceptance Criteria

- [ ] `TieredRingSet` sets non-small `active_flags` after publishing writes and skips non-small ring loads when `(mask & bit) == 0`.
- [ ] `SpscRing` futex `wait_*` RMWs execute only when waiters > 0, and `should_notify_and_clear` avoids `swap` when `consumer_sleeping == 0`.
- [ ] `MpmcRing::try_recv_batch` performs zero heap allocations on an empty ring and zero `payload_capacity()` scratch allocations on hits.
- [ ] `BatchSnapshot::has_reserved()` and `validate_multipart_body` are exported with unit tests covering every edge case.
- [ ] Scoped `cargo clippy` and `cargo test` exit 0.

[^ch-spec]: `../spec.md`
[^rs-tiered]: `src/rs/vertebra-core/src/transport/ring_pair/tiered.rs`
[^rs-spsc]: `src/rs/vertebra-core/src/channel/spsc.rs`
[^rs-mpmc]: `src/rs/vertebra-core/src/channel/mpmc.rs`
[^rs-snapshot]: `src/rs/vertebra-core/src/transport/snapshot.rs`
[^rs-multipart]: `src/rs/vertebra-core/src/multipart.rs`
