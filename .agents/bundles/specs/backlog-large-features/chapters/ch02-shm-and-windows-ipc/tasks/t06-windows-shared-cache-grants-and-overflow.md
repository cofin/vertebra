---
type: Task
id: "ch02:t06"
chapter_id: ch02-shm-and-windows-ipc
title: "Enable named SharedCache, SharedGrantTable, and SHM request overflow on Windows (#418)"
description: "Remove Unix-only guards on SharedCache::open_or_create_named/unlink, SharedGrantTable::create/open, and BatchSnapshot/ShmBatchWriter overflow regions so they operate on Windows."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch02:t01"
  - "ch02:t03"
read_set:
  - "src/rs/vertebra-core/src/broker/cache/mod.rs:166-265"
  - "src/rs/vertebra-core/src/broker/cache/mod.rs:523-532"
  - "src/rs/vertebra-core/src/realtime.rs:187-246"
  - "src/rs/vertebra-core/src/transport/snapshot.rs:8-33"
  - "src/rs/vertebra-core/src/transport/snapshot.rs:146-208"
  - "src/rs/vertebra-core/src/transport/snapshot.rs:1032-1065"
  - "src/rs/vertebra-core/tests/it/broker.rs:135-235"
files:
  - src/rs/vertebra-core/src/broker/cache/mod.rs
  - src/rs/vertebra-core/src/realtime.rs
  - src/rs/vertebra-core/src/transport/snapshot.rs
tests:
  - src/rs/vertebra-core/tests/it/broker.rs
estimated_loc: 90
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: cdb3f5bce
sources:
  - id: core-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache/mod.rs::SharedCache::open_or_create_named"
    title: "Named SharedCache creation and attachment"
  - id: core-realtime
    resource: "repo:src/rs/vertebra-core/src/realtime.rs::SharedGrantTable"
    title: "SharedGrantTable SHM grant registry"
  - id: core-snapshot
    resource: "repo:src/rs/vertebra-core/src/transport/snapshot.rs::BatchSnapshot"
    title: "Request batch snapshot and overflow envelope reader"
tags:
  - windows
  - shm
  - cache
  - realtime
  - issue-418
completed_at: 2026-12-17T16:02:37Z
blocked_reason: null
---

## Objective & Scope Boundary

Enable named `SharedCache`, `SharedGrantTable`, and `BatchSnapshot` / `ShmBatchWriter` overflow envelopes on Windows for GitHub issue `#418` by replacing `#[cfg(unix)]` with `#[cfg(any(unix, windows))]` after `ch02:t01` and `ch02:t03` [^core-cache] [^core-realtime] [^core-snapshot].

Scope boundaries:
- Builds after `ch02:t01` on `broker/cache/mod.rs`.
- `RingPair` handle inheritance and overflow response wiring live in `ch02:t07`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache/mod.rs:166-265` — `SharedCache::open_or_create_named` [^core-cache]
- `src/rs/vertebra-core/src/broker/cache/mod.rs:523-532` — `SharedCache::unlink` [^core-cache]
- `src/rs/vertebra-core/src/realtime.rs:187-246` — `SharedGrantTable::create` and `open` [^core-realtime]
- `src/rs/vertebra-core/src/transport/snapshot.rs:8-33` — `ShmSlotHolder::Overflow` [^core-snapshot]
- `src/rs/vertebra-core/src/transport/snapshot.rs:146-208` — `parse_overflow_header` and `open_overflow_region` [^core-snapshot]
- `src/rs/vertebra-core/src/transport/snapshot.rs:1032-1065` — `write_overflow_envelope` [^core-snapshot]
- `src/rs/vertebra-core/tests/it/broker.rs:135-235` — cross-process broker and statement cache integration tests

## Contracts & Edge Cases

1. **`src/rs/vertebra-core/src/broker/cache/mod.rs`**:
   - Change `#[cfg(unix)]` to `#[cfg(any(unix, windows))]` on `map_shm_error`, `NamedAttach`, `ShmError`, `open_or_create_named`, and `unlink` (returning `ShmError::InvalidSize` instead of `libc::ENOSPC` on Windows when `dev_shm_has_headroom` is checked); `SharedCache::inspect_existing_region_size` in `layout.rs` is already enabled for `#[cfg(any(unix, windows))]` by `ch02:t01`.
2. **`src/rs/vertebra-core/src/realtime.rs`**:
   - Change `#[cfg(unix)]` to `#[cfg(any(unix, windows))]` on `SharedGrantTable::create` and `SharedGrantTable::open` (and their `#[cfg(not(unix))]` stubs to `#[cfg(not(any(unix, windows)))]`).
3. **`src/rs/vertebra-core/src/transport/snapshot.rs`**:
   - Enable `ShmSlotHolder::Overflow`, `parse_overflow_header` (accepting Windows temp overflow paths from `create_overflow_region` alongside `/vtb-` and `/tmp/vtb-`), `open_overflow_region`, and `write_overflow_envelope` on `#[cfg(any(unix, windows))]`.
4. **`src/rs/vertebra-core/tests/it/broker.rs`**:
   - Enable `test_shm_lease_table_cross_process_named_shm`, `test_shm_statement_cache_create_and_attach_persistence`, and `test_shm_lease_table_colocated_statement_cache_and_channel_ring_across_named_shm` on `#[cfg(any(unix, windows))]`.

## Test Matrix

- `src/rs/vertebra-core/tests/it/broker.rs`: Cross-process named `ShmLeaseTable`, `ShmStatementCache`, and channel ring integration tests under `#[cfg(any(unix, windows))]`.

## Verification

- `(cd src/rs && cargo fmt --all -- --check && cargo clippy -p vertebra-core --all-targets -- -D warnings)`
- `cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --target x86_64-pc-windows-msvc --no-default-features`
- `cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core --test it broker`

## Acceptance Criteria

- Named `SharedCache`, `SharedGrantTable`, and request overflow envelopes compile cleanly for `x86_64-pc-windows-msvc`.
- `cargo fmt`, `cargo clippy`, and `vertebra-core` broker integration tests pass.
