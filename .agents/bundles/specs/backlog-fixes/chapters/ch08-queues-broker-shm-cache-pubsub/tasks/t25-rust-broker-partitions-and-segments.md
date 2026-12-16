---
type: Task
id: "ch08:t25"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Make broker pool partitions and tracked SHM segments configurable in vertebra-core (#496)"
description: "Parameterize ShmLeaseTable partition directory capacity and runtime owned-segment tracking limits in vertebra-core with validated bounds."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/mod.rs:27-40"
  - "src/rs/vertebra-core/src/broker/mod.rs:285-337"
  - "src/rs/vertebra-core/src/broker/lease/mod.rs:58-200"
  - "src/rs/vertebra-core/src/broker/lease/mod.rs:517-660"
  - "src/rs/vertebra-core/src/broker/lease/reclaim.rs:105-125"
  - "src/rs/vertebra-core/src/broker/lease/reclaim.rs:235-360"
  - "src/rs/vertebra-core/src/cleanup.rs:6-140"
files:
  - src/rs/vertebra-core/src/broker/mod.rs
  - src/rs/vertebra-core/src/broker/lease/mod.rs
  - src/rs/vertebra-core/src/broker/lease/reclaim.rs
  - src/rs/vertebra-core/src/cleanup.rs
tests:
  - src/rs/vertebra-core/tests/it/broker.rs
estimated_loc: 235
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: rust-broker-mod
    resource: "repo:src/rs/vertebra-core/src/broker/mod.rs::ShmLeaseHeader"
    title: "SHM lease header and partition constants"
  - id: rust-broker-lease
    resource: "repo:src/rs/vertebra-core/src/broker/lease/mod.rs::ShmLeaseTable"
    title: "SHM lease table layout and partition registration"
  - id: rust-cleanup
    resource: "repo:src/rs/vertebra-core/src/cleanup.rs::register_owned"
    title: "Owned SHM segment tracking table"
tags:
  - broker
  - rust
  - shm
  - partitions
  - issue-496
completed_at: 2026-12-16T21:22:05Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement the Rust core portion of GitHub issue `#496`: make `ShmLeaseTable` partition capacity (`max_partitions`, defaulting to `MAX_POOL_PARTITIONS = 64`) configurable per broker region instead of fixed inside `ShmLeaseHeader`, and make tracked owned-segment capacity (`max_tracked_segments`, defaulting to `MAX_OWNED_SEGMENTS = 256`) configurable in `cleanup.rs`[^rust-broker-mod][^rust-broker-lease][^rust-cleanup].

Scope boundaries:
- PyO3 `LeaseBroker` and Python `BrokerConfig` wiring live in `ch08:t26` and `ch08:t27`.
- Bump `BROKER_ABI_VERSION` in `src/rs/vertebra-core/src/broker/mod.rs` (from `2` to `3`) if `ShmLeaseHeader` layout changes (per `RT-07`).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/mod.rs:27-40` — `BROKER_ABI_VERSION`, `MAX_BROKER_SLOTS`, `MAX_POOL_PARTITIONS`[^rust-broker-mod]
- `src/rs/vertebra-core/src/broker/mod.rs:285-337` — `ShmLeaseHeader` layout[^rust-broker-mod]
- `src/rs/vertebra-core/src/broker/lease/mod.rs:58-200` — `required_size_with_statements` and `init_region_slice_with_statements`[^rust-broker-lease]
- `src/rs/vertebra-core/src/broker/lease/mod.rs:517-660` — `register_partition`, `lookup_partition`, `partition_stats`[^rust-broker-lease]
- `src/rs/vertebra-core/src/broker/lease/reclaim.rs:105-125` — quarantine partition accounting (`hdr.partitions`)
- `src/rs/vertebra-core/src/broker/lease/reclaim.rs:235-360` — `reclaim_worker_leases` and `reclaim_worker` partition accounting (`hdr.partitions`)
- `src/rs/vertebra-core/src/cleanup.rs:6-140` — `MAX_OWNED_SEGMENTS`, `register_owned`, `unregister_owned`[^rust-cleanup]

## Symbol & Signature Contracts

1. **`src/rs/vertebra-core/src/broker/mod.rs`, `lease/mod.rs`, & `lease/reclaim.rs`**:
   - Define `DEFAULT_POOL_PARTITIONS: u32 = MAX_POOL_PARTITIONS as u32` (`64`) and an upper bound `MAX_CONFIGURABLE_PARTITIONS: u32 = 4096`.
   - Store `max_partitions: u32` and `partition_offset: u64` in `ShmLeaseHeader` (bumping `BROKER_ABI_VERSION` in `broker/mod.rs` if the header layout changes, with compile-time size/align assertions) and place the variable-length `[ShmPartitionEntry; max_partitions]` directory between `ShmLeaseHeader` and `LeaseSlot` (or after `LeaseSlot`, validated via `checked_aligned_section`), exposing `ShmLeaseTable::partitions_slice(&self) -> &[ShmPartitionEntry]`. Keep existing default methods (`required_size_with_statements`, `init_in_region_with_statements`, `create_with_statements`, `open_or_create_named`) delegating to `*_with_partitions(..., DEFAULT_POOL_PARTITIONS)` plus new `*_with_config(..., max_partitions)` constructors.
   - Update all four `hdr.partitions[part_id as usize]` / `part_id < MAX_POOL_PARTITIONS as u32` sites in `src/rs/vertebra-core/src/broker/lease/reclaim.rs` (lines `116-117`, `243-244`, `281-282`, and `351-352`) to read `self.partitions_slice()` and check `part_id < hdr.max_partitions` so partition accounting works for partition IDs `>= 64`.
   - Validate `max_partitions == 0 || max_partitions > MAX_CONFIGURABLE_PARTITIONS` -> `Err(BrokerError::InvalidCapacity)`.
2. **`src/rs/vertebra-core/src/cleanup.rs`**:
   - Keep the lock-free fixed `[OwnedSegmentSlot; MAX_OWNED_SEGMENTS]` fast path for async-signal-safe reaping (`cleanup_all`) AND add configurable `set_max_tracked_segments(limit: usize) -> Result<(), usize>` / `max_tracked_segments() -> usize` backed by a bounded `Mutex<Vec<String>>` overflow tracker (or dynamic limit `<= MAX_CONFIGURABLE_TRACKED_SEGMENTS` checked on registration; when `limit < MAX_OWNED_SEGMENTS`, enforce the configured cap, and when `limit > MAX_OWNED_SEGMENTS`, track overflow entries cleanly for normal exit cleanup while `cleanup_all` remains async-signal-safe).

## Edge Cases & Error Semantics

- **Existing default calls**: Every existing caller passing 3 capacity args (`pool_size`, `max_overflow`, `stmt_capacity`) continues to get `64` partitions and `256` tracked segments without API breakage.
- **Attaching to a segment with custom `max_partitions`**: `attach_region` reads `hdr.max_partitions` and `hdr.partition_offset` from the validated header and verifies `checked_aligned_section` fits inside `region.len()`.

## Public-Seam Test Blueprint

- **`src/rs/vertebra-core/tests/it/broker.rs`**:
  - Add integration tests creating `ShmLeaseTable` with `max_partitions = 4` (verifying 5th partition returns `BrokerError::PartitionsExhausted`), `max_partitions = 128` (registering > 64 partitions cleanly), and invalid `0` / oversized `max_partitions` returning `BrokerError::InvalidCapacity`.
  - Add unit test in `cleanup.rs` verifying `set_max_tracked_segments` validation and custom bounds (`< 256` and `> 256`).

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core`

## Acceptance Criteria

- `ShmLeaseTable` supports configurable `max_partitions` (`1..=4096`) and `cleanup.rs` supports configurable tracked segment bounds with validation.
- `cargo fmt`, `cargo clippy`, and `cargo test -p vertebra-core` pass.

## Notes & Discoveries

- Note for `ch12` `#529`: `.agents/bundles/knowledge/domains/data/shm-broker-limitations.md` documents the old fixed `64`/`256` bounds and will be refreshed in `ch12`.
