---
type: Task
id: "ch05:t01"
chapter_id: ch05-dead-code-and-dedup
title: "Delete unused BatchWriter, BufferPool, TransportArena, and DataSlab in vertebra-core"
description: "Remove the unused slab-backed BatchWriter path, BufferPool, TransportArena, DataSlab, and WriteRequest from vertebra-core (~17 MiB startup RAM reduction) and simplify BatchBridge::init(max_workers)."
worksheet_format: full
status: stable
state: pending
priority: P0
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/bridge.rs:240-360"
  - "src/rs/vertebra-core/src/bridge.rs:665-785"
  - "src/rs/vertebra-core/src/bridge.rs:900-970"
  - "src/rs/vertebra-core/src/transport/mod.rs:350-375"
  - "src/rs/vertebra-core/src/transport/mod.rs:525-775"
  - "src/rs/vertebra-core/src/transport/mod.rs:975-1115"
  - "src/rs/vertebra-core/src/lib.rs:45-61"
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/transport/mod.rs
  - src/rs/vertebra-core/src/lib.rs
tests:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/transport/mod.rs
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process BatchBridge and unused slab BatchWriter"
  - id: core-transport
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BufferPool"
    title: "Unused DataSlab, TransportArena, and BufferPool types"
  - id: core-lib
    resource: "repo:src/rs/vertebra-core/src/lib.rs"
    title: "vertebra-core crate re-exports"
tags:
  - rust-core
  - dead-code
  - memory
---

# ch05:t01 — Delete Unused `BatchWriter`, `BufferPool`, `TransportArena`, and `DataSlab` in `vertebra-core`

## Objective & Scope Boundary

Remove the unused slab-backed `BatchWriter` request path from `vertebra-core` (`bridge.rs`, `transport/mod.rs`, `lib.rs`) to reclaim ~17 MiB of unused preallocated startup memory (`1 MiB` slab plus `17 * 1 MiB` `BufferPool` pairs) and simplify `BatchBridge::init(max_workers: usize)`[^core-bridge][^core-transport][^core-lib].

Preserve `SnapshotBacking::Slab` (without `pool`), `BatchSnapshot::new`, `BatchSnapshot::new_with_flags`, `InProcessRequest`, `ShmBatchWriter`, and `BatchBridge::submit_inprocess_batch`. Do not edit `vertebra-http` or `vertebra-py` in this task (owned by `ch05:t02`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/bridge.rs:240-360` — `WriteRequest`, `BatchBridge` fields, `BatchWriter`, `BatchBridge::init`, and `init_with_codec`.
- `src/rs/vertebra-core/src/bridge.rs:665-785` — `submit_inprocess_batch`, `batch_writer`, `push_request`, `push_request_locked`, `seal_batch`, `seal_batch_locked`, and `try_compress_slab`.
- `src/rs/vertebra-core/src/bridge.rs:900-970` — `impl BatchWriter`, test fixture `make_bridge`, and slab-only test helpers.
- `src/rs/vertebra-core/src/transport/mod.rs:350-375` — `TransportError::{ArenaFull, SlabFull}` variants.
- `src/rs/vertebra-core/src/transport/mod.rs:525-775` — `DataSlab`, `TransportArena`, and `BufferPool`.
- `src/rs/vertebra-core/src/transport/mod.rs:975-1115` — `SnapshotBacking::Slab`, `Drop for BatchSnapshot`, and `BatchSnapshot::new_pooled`.
- `src/rs/vertebra-core/src/lib.rs:45-61` — `WriteRequest` re-export.

## Symbol & Signature Contracts

- **`src/rs/vertebra-core/src/transport/mod.rs`**:
  - Delete `pub struct DataSlab`, `pub struct TransportArena`, `pub struct BufferPool`, `BatchSnapshot::new_pooled`, `impl Drop for BatchSnapshot`, `TransportError::ArenaFull(usize)`, and `TransportError::SlabFull(usize)`.
  - Remove `pool: Option<std::sync::Arc<BufferPool>>` from `SnapshotBacking::Slab` and remove the `pooled` field from `BatchSnapshot::fmt`.
  - Keep `SnapshotBacking::Slab { slab, nodes, #[cfg(feature = "compression")] decompressed_slab }`, `BatchSnapshot::new`, `BatchSnapshot::new_with_flags`, `BatchSnapshot::from_inprocess`, `BatchSnapshot::from_mpmc_slot`, `BatchSnapshot::from_spsc_slot`, and `ShmBatchWriter`.
  - Delete `DataSlab` and `TransportArena` inline unit tests (`lines 2101-2205`).
- **`src/rs/vertebra-core/src/bridge.rs`**:
  - Delete `pub struct WriteRequest<'a>`, `pub struct BatchWriter<'a>`, and unused imports (`CompressionCodec`, `BufferPool`, `DataSlab`, `TransportArena`). Keep `MutexGuard` imported because `fn lock_discovery(&self) -> MutexGuard<'_, DiscoveryState>` at line 591 still uses it.
  - Remove fields `arena`, `slab`, `write_lock`, `buffer_pool`, and `compression_codec` from `BatchBridge`.
  - Replace `BatchBridge::init(arena_capacity, slab_capacity, channel_depth, max_workers)` and `BatchBridge::init_with_codec(...)` with `pub fn init(max_workers: usize) -> Result<(), &'static str>`.
  - Delete `batch_writer`, `push_request`, `push_request_locked`, `seal_batch`, `seal_batch_locked`, and `try_compress_slab`.
  - Keep `submit_inprocess_batch`, `poll_batch`, `try_poll_batch`, response/stream/pubsub/discovery/realtime/webtransport sinks, and notifier helpers intact.
- **`src/rs/vertebra-core/src/lib.rs`**:
  - Remove `WriteRequest` from `pub use bridge::{...}`.

## Edge Cases & Error Semantics

- `BatchBridge::init(0)` clamps `consumer_count` to `max_workers.max(1)` (`1`) matching previous behavior.
- Calling `BatchBridge::init` twice still returns `Err("bridge already initialized")`.
- `BatchSnapshot::new_with_flags` with `#[cfg(feature = "compression")]` still decompresses compressed SHM/slab payloads cleanly because `protocol::codec` stays untouched.
- Concurrency, poison-recovery, and request-notification unit tests in `bridge.rs` that previously called `push_request`/`seal_batch` are migrated to `submit_inprocess_batch` rather than silently dropped.

## Public-Seam Test Blueprint

- Update `src/rs/vertebra-core/src/bridge.rs` unit tests:
  - Simplify `make_bridge()` to construct `BatchBridge` with zero slab/arena/pool allocations.
  - Migrate general bridge batch delivery, multi-thread submission, and consumer wakeup tests from `push_request`/`seal_batch` to `submit_inprocess_batch(vec![InProcessRequest::...])`.
  - Delete slab-only compression and `BatchWriter` auto-seal tests that exclusively exercised the removed slab path.
- Keep all `BatchSnapshot::new`, `BatchSnapshot::new_with_flags`, `InProcessRequest`, and `ShmBatchWriter` tests passing in `src/rs/vertebra-core/src/transport/mod.rs`.

## Verification

```bash
cargo fmt --manifest-path src/rs/Cargo.toml --all -- --check
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --all-features --locked -q
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --no-default-features --locked -q
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets --all-features -- -D warnings
```

## Acceptance Criteria

- [ ] `DataSlab`, `TransportArena`, `BufferPool`, `BatchWriter`, `WriteRequest`, `BatchSnapshot::new_pooled`, `Drop for BatchSnapshot`, and `BatchBridge::init_with_codec` are deleted from `vertebra-core`.
- [ ] `BatchBridge::init(max_workers: usize)` performs zero slab or buffer-pool preallocation.
- [ ] `SnapshotBacking::Slab`, `BatchSnapshot::{new, new_with_flags}`, `InProcessRequest`, and `ShmBatchWriter` remain intact and tested.
- [ ] `cargo test -p vertebra-core` and Clippy pass with zero warnings under both `--all-features` and `--no-default-features`.

## Notes & Discoveries

- `vertebra-http` and `vertebra-py` call `BatchBridge::init(...)` with 4 arguments and are updated immediately in `ch05:t02` (Step 2) before any `vertebra-http` or `vertebra-py` tests run.
