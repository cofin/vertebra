---
type: Task
id: "perf-headroom:ch09:t05"
chapter_id: ch09-rust-removals
title: Remove BufferPool, the pooled backing, and TransportArena
description: Delete BufferPool, BatchSnapshot::new_pooled, the pool field of the slab backing, the Drop impl that returned pooled buffers, TransportArena with its tests, and TransportError::ArenaFull.
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on: ["perf-headroom:ch09:t03"]
read_set:
  - src/rs/vertebra-core/src/transport/mod.rs
files:
  - src/rs/vertebra-core/src/transport/mod.rs
tests:
  - src/rs/vertebra-core/src/transport/mod.rs
estimated_loc: 245
plan_revision: 3
plan_commit: 4bec977f3
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-transport
    resource: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
    title: "Snapshot backings, buffer pool, and arena"
tags: [cleanup, ipc, transport]
---

# ch09:t05 — Remove BufferPool, the Pooled Backing, and TransportArena

## Objective & Scope Boundary

After ch09:t03, nothing takes from a `BufferPool`, builds a pooled snapshot, or pushes into a `TransportArena` (R9.1).[^core-transport] This task deletes them. `DataSlab` goes in ch09:t06.

The `SnapshotBacking::Slab` variant, `BatchSnapshot::new`, `new_with_flags`, `deserialize_from`, and every `#[cfg(feature = "compression")]` decode branch stay (R9.2).

## Bounded Read Manifest

- `transport/mod.rs`: `use` lines, `TransportError`, `TransportArena` with its `unsafe impl Send/Sync` and `impl`, `BufferPool` with its `impl` and `impl Debug`, `SnapshotBacking`, the `BatchSnapshot` doc, `impl Debug for BatchSnapshot`, `impl Drop for BatchSnapshot`, `new_with_flags`, `new_pooled`, and every other constructor that writes `pool: None`.
- `mod tests`: the `TransportArena tests` block.

## Contracts & Edge Cases

Remove:

| Symbol | Note |
| --- | --- |
| `BufferPool`, its `impl`, and `impl Debug for BufferPool` | Whole type. |
| `BatchSnapshot::new_pooled` | Last caller went in ch09:t03. |
| `SnapshotBacking::Slab::pool` field | Every constructor and pattern drops `pool`. |
| `impl Drop for BatchSnapshot` | It only returned pooled buffers. Shared-memory slots still release through the `Drop` impls of `MpmcSlotView` and `SlotView` inside `ShmSlotHolder`. |
| `.field("pooled", ...)` in `impl Debug for BatchSnapshot` | The `slab` arm keeps `kind`, `slab_len`, `nodes_len`, `flags`. |
| `TransportArena`, its `unsafe impl Send/Sync`, and its `impl` | Whole type, including the `SAFETY` comment that names `seal_batch()`. |
| Tests `arena_*` in the `TransportArena tests` block | They test the removed type only. |
| `TransportError::ArenaFull` | Only `TransportArena` built it. |
| `AtomicU32` and `PoisonError` imports | Remove each that has no other use. |

Rewrite the `BatchSnapshot` doc in present tense: drop the pool paragraph and keep the shared-memory slot release sentence. The `new` and `new_with_flags` docs drop "(no pool)".

Removal search, per the chapter spec pattern, for `BufferPool`, `new_pooled`, `TransportArena`, and `ArenaFull`. After the edit, hits outside `transport/mod.rs` may only be `knowledge/domains/ipc/transport-and-rings.md`, `knowledge/patterns/python/hot-path-and-async-dispatch.md`, and `product/product-guidelines.md`, all rewritten in ch09:t19. A hit in `src/` or `tools/` stops the task. `.agents/skills/review-core/references/checklist.md` RT-11 also names `BufferPool`; ch09:t19 rewrites it.

Edge cases:

- A compressed slab passed to `new_with_flags` still decompresses into `decompressed_slab`, and accessors read from it.
- `cargo check --no-default-features` still compiles the `#[cfg(not(feature = "compression"))]` branches.

## Test Matrix

| Test | Assertion |
| --- | --- |
| `transport::tests::compressed_slab_snapshot_reads_every_field` (ch09:t01) | Passes unchanged. |
| All other snapshot, overflow, corrupt-segment, and `DataSlab` tests | Pass unchanged. |
| `arena_*` tests | Deleted with the type. |

## Verification

```bash
source .tmp/bench-env.sh
(cd src/rs && cargo clippy -q -p vertebra-core --all-targets --features compression -- -D warnings \
  && cargo check -q -p vertebra-core --no-default-features \
  && cargo check -q -p vertebra-core --no-default-features --features compression \
  && cargo check -q -p vertebra-http --features compression \
  && cargo test -q -p vertebra-core --lib -- transport:: bridge:: \
  && cargo test -q -p vertebra-core --test it -- shm \
  && cargo bench -p vertebra-core --bench shm_transport -- --test)
```

`vertebra-core` tests and benches without the `pyo3` feature do not link Python. No artifact is rebuilt.

## Acceptance Criteria

- Every Verification command passes.
- The removal search finds no hit in `src/`, `tools/`, or `docs/` outside `docs/changelog/`.

[^core-transport]: repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot
