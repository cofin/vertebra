---
type: Task
id: "ch08-rust-runtime:t12"
chapter_id: ch08-rust-runtime
title: "Audit and cut core channel, SHM, transport, and queue ring"
description: "Audit the files the scout did not reach in vertebra-core and vertebra-py for dead pub items, wrapper ladders, restating comments, and swallowed errors, and cut what the evidence supports."
worksheet_format: compact
status: stable
state: pending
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

The scout stopped before `channel.rs` (3,098 lines), `shm.rs` (2,020), `transport/mod.rs` (2,936), and vertebra-py `queue_ring.rs` [^scout-rust-runtime]. Audit them for R2, R3, R4, and R5 patterns and cut what has evidence. Class: `equivalent` only; any behavior change stops the task and goes to `Root Spec Issues` via the planner. A dead item named in `.agents/bundles/knowledge/**` stays and goes to `/flow:revise`; `t23` already lists every knowledge-named dead item found at plan time.

## Bounded Read Manifest

- The four files in full, read against the chapter keep list and [Lock-Free Shared Memory](../../../../../knowledge/patterns/rust/lock-free-shm-and-sharding.md)[^lock-free-shm].
- `tests/it/{ring,mpmc,shm}.rs` for test-only callers.

## Contracts & Edge Cases

- Look for: pub items with only a definition hit (`git grep -n -w -F`), wrappers that forward a default argument, `//` comments that restate the next line, `let _ = <fallible>` or `.ok()` on our own `Result` with no reason, and duplicated decode or bounds helpers.
- Keep list applies in full: `SAFETY` comments, `Ordering::` arguments, `CacheLine` padding, `#[repr(C)]` layouts, length-checked `try_into().unwrap()`, cfg-gated allows in `shm.rs`, `mut_from_ref` in `queue_ring.rs`, and keep-alive `#[allow(dead_code)]` fields in `channel.rs`.
- `.ok()` or `let _ =` on wake or notify syscalls during shutdown is cancellation-safe cleanup and stays.
- Write each cut into the commit message as `file::symbol — pattern — evidence`.
- If the audit finds nothing to cut in a file, record "no cut" with the reason in the commit message.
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

- Each file has a recorded cut list or a "no cut" reason.
- Keep-list lines are byte-identical.

[^scout-rust-runtime]: `.agents/bundles/specs/release-debt-cleanup/research/scout-rust-runtime.md` — Scout audit: Rust Runtime Crates (not-audited list).
[^lock-free-shm]: `.agents/bundles/knowledge/patterns/rust/lock-free-shm-and-sharding.md` — Lock-free shared memory rules.
