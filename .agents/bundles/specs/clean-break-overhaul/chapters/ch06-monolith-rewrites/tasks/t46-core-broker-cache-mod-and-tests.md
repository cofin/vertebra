---
type: Task
id: "ch06:t46"
chapter_id: ch06-monolith-rewrites
title: "Split vertebra-core/src/broker/cache.rs into broker/cache/{mod,layout,ops,tests}.rs"
description: "Convert vertebra-core/src/broker/cache.rs into broker/cache/mod.rs, extract SHM layout/locking helpers into layout.rs, public CRUD and invalidation into ops.rs, and the inline #[cfg(test)] suite into tests.rs in one cohesive job."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t45"
read_set:
  - "src/rs/vertebra-core/src/broker/cache.rs:1-110"
  - "src/rs/vertebra-core/src/broker/cache.rs:658-675"
  - "src/rs/vertebra-core/src/broker/cache.rs:1245-1262"
  - "src/rs/vertebra-core/src/broker/cache.rs:1865-1900"
files:
  - src/rs/vertebra-core/src/broker/cache.rs
  - src/rs/vertebra-core/src/broker/cache/mod.rs
  - src/rs/vertebra-core/src/broker/cache/layout.rs
  - src/rs/vertebra-core/src/broker/cache/ops.rs
  - src/rs/vertebra-core/src/broker/cache/tests.rs
tests:
  - src/rs/vertebra-core/src/broker/cache/tests.rs
estimated_loc: 280
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-broker-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache.rs::SharedCache"
    title: "Shared-memory broker cache monolith"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t46 — Split vertebra-core/src/broker/cache.rs into broker/cache/{mod,layout,ops,tests}.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-core/src/broker/cache.rs` into `src/rs/vertebra-core/src/broker/cache/{mod,layout,ops,tests}.rs` in a single pass (incorporating deferred `ch06:t47`)[^core-broker-cache]. Preserve all `#[repr(C)]` size/alignment compile-time assertions, `BUSY_BACKOFF_HOOK`, `set_slot_expiry_for_test`, and every `vertebra_core::broker::cache::*` export.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache.rs:1-110` — cache constants, `#[cfg(test)] BusyBackoffCallback`, `BUSY_BACKOFF_HOOK`, `ShmCacheSlot`, `ShmCacheHeader`, `SharedCacheStats`, and `SharedCache`.
- `src/rs/vertebra-core/src/broker/cache.rs:658-675` and `:1245-1262` — `#[cfg(test)] set_slot_expiry_for_test` and `backoff_busy_writer`.
- `src/rs/vertebra-core/src/broker/cache.rs:1865-1900` — boundary into `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-core/src/broker/cache/layout.rs`:
  - Own all `SHM_CACHE_*` constants, `ShmCacheSlot`, `ShmCacheHeader` (plus compile-time assertions `size_of::<ShmCacheSlot>() == 1024`, `size_of::<ShmCacheHeader>() == 128`), `SharedCacheStats`, `ArenaEntry`, `CacheSlotSnapshot`, hashing/validation/locking/eviction helpers (`compute_key_hash`, `normalize_value_and_arena`, `validate_header_layout`, `inspect_existing_region_size`, `unlock_slot`, `write_tombstone_locked`, `write_key_locked`, `write_entry_locked`, `write_arena_entry_locked`, `key_words_eq`, `select_clock_victim`, `backoff_busy_writer`), and `#[cfg(test)] pub(super)` `BusyBackoffCallback` + `BUSY_BACKOFF_HOOK` (imported in `mod.rs` so `tests.rs` sees them via `use super::*;`).
- `src/rs/vertebra-core/src/broker/cache/ops.rs`:
  - Provide an `impl SharedCache` block for public CRUD (`get`, `set`, `delete`, `add`, `has_key`, `touch`, `incr`, `decr`, `invalidate_prefix`, `clear`, `stats`, `attach_lease_table`, `publish_invalidation`, `drain_invalidations`).
- `src/rs/vertebra-core/src/broker/cache/tests.rs`:
  - Own the extracted 945-line `#[cfg(test)] mod tests` suite with `use super::*;`.
- `src/rs/vertebra-core/src/broker/cache/mod.rs`:
  - Retain `SharedCache` struct definition, `Send`/`Sync` impls, open/create/attach lifecycle, arena reservation/write, `read_slot_snapshot`, `unlink`, `#[cfg(test)] set_slot_expiry_for_test`, and `pub use layout::{SHM_CACHE_MAX_KEY_BYTES, SHM_CACHE_MAX_VALUE_BYTES, SharedCacheStats, ShmCacheHeader, ShmCacheSlot};`.
- Delete `src/rs/vertebra-core/src/broker/cache.rs` atomically.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `broker::cache::tests` | Run `cargo test -p vertebra-core broker::cache::tests` | All lifecycle, tombstone, arena, and backoff-hook tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/broker/cache/mod.rs src/rs/vertebra-core/src/broker/cache/layout.rs src/rs/vertebra-core/src/broker/cache/ops.rs src/rs/vertebra-core/src/broker/cache/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::cache::tests -q
```

## Acceptance Criteria

- `broker/cache.rs` is deleted and replaced by `broker/cache/{mod,layout,ops,tests}.rs`.
- Public exports and `#[cfg(test)]` hooks stay identical and `rustfmt`, `cargo clippy`, and `broker::cache::tests` pass.
