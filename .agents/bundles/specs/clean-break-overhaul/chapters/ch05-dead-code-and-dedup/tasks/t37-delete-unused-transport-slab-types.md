---
type: Task
id: "ch05:t37"
chapter_id: ch05-dead-code-and-dedup
title: "Delete unused DataSlab, TransportArena, and BufferPool from vertebra-core transport"
description: "Remove DataSlab, TransportArena, BufferPool, BatchSnapshot::new_pooled, Drop for BatchSnapshot, the pool field of SnapshotBacking::Slab, and TransportError::{ArenaFull, SlabFull} from vertebra-core transport once ch05:t01 leaves them without a caller."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t01"
read_set:
  - "src/rs/vertebra-core/src/transport/mod.rs::ArenaFull"
  - "src/rs/vertebra-core/src/transport/mod.rs::take_and_replace"
  - "src/rs/vertebra-core/src/transport/mod.rs::return_pair"
  - "src/rs/vertebra-core/src/transport/mod.rs::SnapshotBacking"
  - "src/rs/vertebra-core/src/transport/mod.rs::new_pooled"
  - "src/rs/vertebra-core/src/transport/mod.rs::slab_write_and_snapshot"
files:
  - src/rs/vertebra-core/src/transport/mod.rs
tests:
  - src/rs/vertebra-core/src/transport/mod.rs
estimated_loc: 60
plan_revision: 4
plan_commit: ea74084
state_revision: 1
claimed_by: null
claimed_at: null
commit: 512e6f1d
sources:
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BufferPool"
    title: "Unused DataSlab, TransportArena, and BufferPool types"
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "Only caller of the slab types before ch05:t01"
tags:
  - rust-core
  - dead-code
  - memory
---

# ch05:t37 — Delete Unused `DataSlab`, `TransportArena`, and `BufferPool`

## Objective & Scope Boundary

After `ch05:t01`, `DataSlab`, `TransportArena`, `BufferPool`, and `BatchSnapshot::new_pooled` in `src/rs/vertebra-core/src/transport/mod.rs` have no caller in the workspace[^core-transport][^core-bridge]. This task deletes them and the code that exists only to serve them. The task is almost entirely deletion (about 375 lines removed, about 60 lines edited).

Keep `SnapshotBacking::Slab` (without `pool`), `BatchSnapshot::new`, `BatchSnapshot::new_with_flags`, `BatchSnapshot::from_inprocess`, `BatchSnapshot::from_mpmc_slot`, `BatchSnapshot::from_spsc_slot`, `InProcessRequest`, and `ShmBatchWriter`. `ring_pair.rs`, `vertebra-http/src/dispatcher/shm.rs`, and `vertebra-py/src/request.rs` call them.

## Bounded Read Manifest

`ch04:t13` edits this file before this task runs, so every anchor is a symbol.

- `transport/mod.rs::ArenaFull` — `TransportError` variants.
- `transport/mod.rs::take_and_replace` — `DataSlab` and `TransportArena` bodies.
- `transport/mod.rs::return_pair` — `BufferPool` and its `Debug` impl.
- `transport/mod.rs::SnapshotBacking` — the enum, `impl Debug for BatchSnapshot`, and `impl Drop for BatchSnapshot`.
- `transport/mod.rs::new_pooled` — `BatchSnapshot::new`, `new_with_flags`, and `new_pooled`.
- `transport/mod.rs::slab_write_and_snapshot` — first of the `DataSlab` and `TransportArena` unit tests.

## Contracts & Edge Cases

Delete from `src/rs/vertebra-core/src/transport/mod.rs`:

- `pub struct DataSlab`, its `unsafe impl Send` and `unsafe impl Sync`, and `impl DataSlab`.
- `pub struct TransportArena`, its `unsafe impl Send` and `unsafe impl Sync`, and `impl TransportArena`.
- `pub struct BufferPool`, `impl BufferPool`, and `impl std::fmt::Debug for BufferPool`.
- `BatchSnapshot::new_pooled`.
- `impl Drop for BatchSnapshot`.
- `TransportError::ArenaFull(usize)` and `TransportError::SlabFull(usize)`.
- The unit tests under the `// --- DataSlab tests ---` and `// --- TransportArena tests ---` banners (`slab_write_and_snapshot` through the last `arena_*` test, ending before `// --- TransportNode tests ---`), including both banner comments.

Edit:

- `SnapshotBacking::Slab` loses `pool: Option<std::sync::Arc<BufferPool>>`. `new_with_flags` stops setting `pool: None`.
- `impl std::fmt::Debug for BatchSnapshot` drops the `pool` binding and the `.field("pooled", ...)` line for the `Slab` arm.
- Doc comments that name the removed types:
  - The first line of the file (`//! (arena+slab reset after snapshot)`) is removed.
  - The `TransportNode` doc says the variable-length data "lives in the batch payload buffer" instead of linking `[`DataSlab`]`.
  - The `InProcessRequest` doc says "without copying through a fixed payload buffer or acquiring a mutex".
  - The `BatchSnapshot` doc drops the "When pool-backed, ..." sentence.
- Remove every `use` the compiler then reports as unused (`std::cell::UnsafeCell`, and `AtomicU32`, `AtomicUsize`, `Ordering`, or `PoisonError` when nothing else in the file uses them). Do not add `#[allow]` attributes.

Edge cases:

- `BatchSnapshot::new_with_flags` with the `compression` feature still fills `decompressed_slab` through `try_decompress_slab_opt`.
- No crate matches on `TransportError::ArenaFull` or `TransportError::SlabFull` after `ch05:t01` (`rg -n "ArenaFull|SlabFull" src/rs --glob '*.rs'` lists only this file before the edit).
- `vertebra-http` and `vertebra-py` still fail to compile until `ch05:t02`, so this task verifies `vertebra-core` only.

## Test Matrix

| Case | Target | Assertion |
| --- | --- | --- |
| Slab-backed snapshot | existing `BatchSnapshot::new` and `new_with_flags` tests | Pass unchanged, including the `compression` feature round trips. |
| In-process and SHM snapshots | existing `InProcessRequest`, `ShmBatchWriter`, and ring tests | Pass unchanged. |
| Dead-type removal | `rg -n "DataSlab\|TransportArena\|BufferPool\|new_pooled\|ArenaFull\|SlabFull" src/rs --glob '*.rs'` | Prints nothing. |

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml -p vertebra-core -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --all-features --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --no-default-features --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets --all-features --locked -- -D warnings
```

## Acceptance Criteria

- [x] `DataSlab`, `TransportArena`, `BufferPool`, `BatchSnapshot::new_pooled`, `impl Drop for BatchSnapshot`, `TransportError::ArenaFull`, and `TransportError::SlabFull` are gone from `vertebra-core`.
- [x] `SnapshotBacking::Slab` holds `slab`, `nodes`, and the `compression`-only `decompressed_slab`.
- [x] `vertebra-core` tests and Clippy pass under `--all-features` and `--no-default-features`.
