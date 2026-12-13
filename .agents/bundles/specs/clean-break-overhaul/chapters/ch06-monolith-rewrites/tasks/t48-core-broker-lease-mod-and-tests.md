---
type: Task
id: "ch06:t48"
chapter_id: ch06-monolith-rewrites
title: "Split vertebra-core/src/broker/lease.rs into broker/lease/{mod,channels,reclaim,tests}.rs"
description: "Convert vertebra-core/src/broker/lease.rs into broker/lease/mod.rs, extract SHM broadcast channels into channels.rs, expiry/quarantine/reclamation into reclaim.rs, and the inline #[cfg(test)] suite into tests.rs in one cohesive job."
worksheet_format: compact
status: stable
state: in_progress
priority: medium
verification_strategy: characterization
depends_on:
  - "ch06:t46"
read_set:
  - "src/rs/vertebra-core/src/broker/lease.rs:1-45"
  - "src/rs/vertebra-core/src/broker/lease.rs:1205-1245"
  - "src/rs/vertebra-core/src/broker/lease.rs:1630-1670"
  - "src/rs/vertebra-core/src/broker/lease.rs:1990-2030"
files:
  - src/rs/vertebra-core/src/broker/lease.rs
  - src/rs/vertebra-core/src/broker/lease/mod.rs
  - src/rs/vertebra-core/src/broker/lease/channels.rs
  - src/rs/vertebra-core/src/broker/lease/reclaim.rs
  - src/rs/vertebra-core/src/broker/lease/tests.rs
tests:
  - src/rs/vertebra-core/src/broker/lease/tests.rs
estimated_loc: 255
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-broker-lease
    resource: "repo:src/rs/vertebra-core/src/broker/lease.rs::ShmLeaseTable"
    title: "Shared-memory broker lease table monolith"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t48 — Split vertebra-core/src/broker/lease.rs into broker/lease/{mod,channels,reclaim,tests}.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-core/src/broker/lease.rs` into `src/rs/vertebra-core/src/broker/lease/{mod,channels,reclaim,tests}.rs` in a single pass (incorporating deferred `ch06:t49`)[^core-broker-lease]. Preserve every atomic ordering (`SeqCst`, `AcqRel`, `Acquire`, `Release`), futex/ulock wake sequence, and `vertebra_core::broker::lease::*` export.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/lease.rs:1-45` — `ShmLeaseTable` struct and `Send`/`Sync` impls.
- `src/rs/vertebra-core/src/broker/lease.rs:1205-1245` — `reap_expired`, quarantine, worker crash reclamation, and stats.
- `src/rs/vertebra-core/src/broker/lease.rs:1630-1670` — `channel_header_and_slots`, `publish_channel`, `drain_channel`, and `drain_all_channels`.
- `src/rs/vertebra-core/src/broker/lease.rs:1990-2030` — boundary into `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-core/src/broker/lease/channels.rs`:
  - Provide `impl ShmLeaseTable` owning `channel_header_and_slots`, `publish_channel`, `drain_channel`, and `drain_all_channels`.
- `src/rs/vertebra-core/src/broker/lease/reclaim.rs`:
  - Provide `impl ShmLeaseTable` owning `reap_expired`, `quarantine`, `dispose_quarantined`, `quarantined_count`, `reclaim_worker_leases`, `reclaim_worker`, `active_leases_for_worker`, and `stats`.
- `src/rs/vertebra-core/src/broker/lease/tests.rs`:
  - Own the extracted 719-line `#[cfg(test)] mod tests` suite with `use super::*;`.
- `src/rs/vertebra-core/src/broker/lease/mod.rs`:
  - Declare `mod channels;`, `mod reclaim;`, and `#[cfg(test)] mod tests;`, keeping `ShmLeaseTable` definition, region initialization/attach/open, partition registration, and acquire/wait/heartbeat/release paths.
- Delete `src/rs/vertebra-core/src/broker/lease.rs` atomically.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `broker::lease::tests` | Run `cargo test -p vertebra-core broker::lease::tests` | All lease acquisition, quarantine, crash reclaim, and broadcast channel tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/broker/lease/mod.rs src/rs/vertebra-core/src/broker/lease/channels.rs src/rs/vertebra-core/src/broker/lease/reclaim.rs src/rs/vertebra-core/src/broker/lease/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core broker::lease::tests -q
```

## Acceptance Criteria

- `broker/lease.rs` is deleted and replaced by `broker/lease/{mod,channels,reclaim,tests}.rs`.
- Public exports stay identical and `rustfmt`, `cargo clippy`, and `broker::lease::tests` pass.
