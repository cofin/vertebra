---
type: Task
id: "ch08-rust-runtime:t12"
chapter_id: ch08-rust-runtime
title: "Audit and cut core channel, SHM, transport, and queue ring"
description: "Cut dead methods, duplicate read_slot/try_recv bodies, unused try_create_exclusive name param, transport/mod.rs wrappers, and queue_ring.rs duplication while preserving all SHM asserts, SAFETY comments, and atomic orderings."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on:
  - "ch08-rust-runtime:t01"
read_set:
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/shm.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-py/src/queue_ring.rs
  - .agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md
files:
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/shm.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-py/src/queue_ring.rs
tests:
  - src/rs/vertebra-core/tests/it/ring.rs
  - src/rs/vertebra-core/tests/it/mpmc.rs
  - src/rs/vertebra-core/tests/it/shm.rs
estimated_loc: 250
plan_revision: 2
plan_commit: a75234db
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
created_at: "2026-12-06T02:10:00Z"
last_verified_at: "2026-12-06T09:25:00Z"
last_verified_commit: 83edc67b
verification_evidence: "cargo clippy -D warnings pass, vertebra-core ring/mpmc/shm ITs pass, 0 Ordering:: diff"
updated_at: "2026-12-06T09:25:00Z"
commit: 83edc67b
sources:
  - id: scout-rust-runtime
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md
    title: "Scout audit: Rust Runtime Crates (not-audited list)"
  - id: lock-free-shm
    resource: .agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md
    title: "Lock-free shared memory rules"
tags:
  - rust
  - audit
  - shared-memory
  - vertebra-core
---

# Audit and cut core channel, SHM, transport, and queue ring

## Objective & Scope Boundary

Apply concrete `equivalent` cuts across `channel.rs`, `shm.rs`, `transport/mod.rs`, and `vertebra-py/src/queue_ring.rs` [^scout-rust-runtime]. Keep all SHM layout asserts, `SAFETY` comments, and atomic `Ordering::` arguments byte-identical. Knowledge-named dead items (`SpscRing::{recv_view,recv_view_timeout}`, `MpmcRing::recv_timeout_with`) stay for `t23` (PA-36, which depends on `t12`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/channel.rs:858-868,923-971,1254-1300,1817-1907,2008-2094,2116-2162`
- `src/rs/vertebra-core/src/shm.rs:403,455,479,541`
- `src/rs/vertebra-core/src/transport/mod.rs:210-278,290-303,604-608,688-692,1119-1160,1963-1996`
- `src/rs/vertebra-py/src/queue_ring.rs:489-490,550,648-685,705-746,935`
- [Lock-Free Shared Memory](../../../../../knowledge/patterns/rust/lock-free-shm-and-sharding.md)[^lock-free-shm] and `tests/it/{ring,mpmc,shm}.rs`

## Contracts & Edge Cases

- `channel.rs:858-868,923-971,2008-2094`: delete dead `MpmcRing::try_recv_with` (and confirm `SpscRing::{recv_with_flags,recv_timeout_with_flags}` are removed by `t01`). Keep `SpscRing::{recv_view,recv_view_timeout}` and `MpmcRing::recv_timeout_with` for `t23` (PA-36, ordered after `t12`) so there is zero overlap on `channel.rs`.
- `channel.rs:1254-1300,1817-1907,2116-2162`: delegate `SpscRing::read_slot`, `MpmcRing::try_recv`, and `MpmcRing::read_slot` to their `*_with_flags` implementations.
- `shm.rs:403,455,479,541`: remove the unused `name: &str` parameter from `try_create_exclusive` and update its call sites.
- `transport/mod.rs:210-278,290-303,604-608,688-692,1119-1160,1963-1996`: delete dead `Transport::send_response_bytes`; extract `map_ring_pair_error` and `write_overflow_envelope_with`; inline `snapshot_used`, `snapshot_len`, `new_pooled_with_flags`, and `from_inprocess_with_flags`.
- `queue_ring.rs:489-490,550,648-685,705-746,935`: delete dead `shm_path` field; extract `validate_record_key` and `MappedRing::write_record_slot`.
- Keep list applies in full: `SAFETY` comments, `Ordering::` arguments, `CacheLine` padding, `#[repr(C)]` layouts, length-checked `try_into().unwrap()`, cfg-gated allows in `shm.rs`, `mut_from_ref` in `queue_ring.rs`, keep-alive `#[allow(dead_code)]` fields in `channel.rs`, and `.ok()`/`let _ =` on shutdown wake/notify syscalls.
- `queue_ring.rs` edits need `make dev-ext EXT=core` and the `_vertebra` stubtest.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Rings | `cargo test -p vertebra-core --test it -- ring mpmc` | Pass. |
| SHM | `cargo test -p vertebra-core --test it shm` | Pass. |
| Orderings untouched | `git diff -U0 \| grep Ordering::` | No added or removed lines. |

## Verification

```bash
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it --quiet -- ring mpmc shm
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core -p vertebra-http -p vertebra-py --all-targets --quiet
```

## Acceptance Criteria

- All listed cuts in `channel.rs`, `shm.rs`, `transport/mod.rs`, and `queue_ring.rs` are applied and pass tests.
- Keep-list lines (SHM asserts, `SAFETY` comments, `Ordering::` arguments) are byte-identical.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (not-audited list).
[^lock-free-shm]: `.agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md` — Lock-free shared memory rules.
