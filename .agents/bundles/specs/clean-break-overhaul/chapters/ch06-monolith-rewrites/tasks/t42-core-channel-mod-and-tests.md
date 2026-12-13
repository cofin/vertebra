---
type: Task
id: "ch06:t42"
chapter_id: ch06-monolith-rewrites
title: "Split vertebra-core/src/channel.rs into channel/{mod,spsc,mpmc,tests}.rs"
description: "Convert vertebra-core/src/channel.rs into channel/mod.rs, split SpscRing/SlotView into channel/spsc.rs and MpmcRing/MpmcSlotView into channel/mpmc.rs, and extract the inline #[cfg(test)] suite into channel/tests.rs in one cohesive job."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/channel.rs:1-60"
  - "src/rs/vertebra-core/src/channel.rs:140-200"
  - "src/rs/vertebra-core/src/channel.rs:1325-1370"
  - "src/rs/vertebra-core/src/channel.rs:2030-2065"
files:
  - src/rs/vertebra-core/src/channel.rs
  - src/rs/vertebra-core/src/channel/mod.rs
  - src/rs/vertebra-core/src/channel/spsc.rs
  - src/rs/vertebra-core/src/channel/mpmc.rs
  - src/rs/vertebra-core/src/channel/tests.rs
tests:
  - src/rs/vertebra-core/src/channel/tests.rs
estimated_loc: 265
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-channel
    resource: "repo:src/rs/vertebra-core/src/channel.rs::SpscRing"
    title: "Lock-free SPSC and MPMC ring channel monolith"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t42 — Split vertebra-core/src/channel.rs into channel/{mod,spsc,mpmc,tests}.rs

## Objective & Scope Boundary

Convert `src/rs/vertebra-core/src/channel.rs` into `src/rs/vertebra-core/src/channel/{mod,spsc,mpmc,tests}.rs` in a single pass (incorporating deferred `ch06:t43`)[^core-channel]. Preserve every atomic memory ordering, futex/ulock wait path, and `unsafe` safety comment verbatim. Keep `fn validate_region_for_layout` private in `channel/mod.rs` (child modules `spsc.rs`, `mpmc.rs`, and `tests.rs` already access private items in their parent module via `super::` without exposing them to crate root).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/channel.rs:1-60` — `SLOT_FLAG_ABORTED`, `ChannelError`, and `SlotView`.
- `src/rs/vertebra-core/src/channel.rs:140-200` — `SpscRing` and `fn validate_region_for_layout`.
- `src/rs/vertebra-core/src/channel.rs:1325-1370` — `MpmcRing` and `MpmcSlotView`.
- `src/rs/vertebra-core/src/channel.rs:2030-2065` — boundary into `#[cfg(test)] mod tests`.

## Contracts & Edge Cases

- `src/rs/vertebra-core/src/channel/spsc.rs`:
  - Own `SlotView` and `SpscRing` plus their `Send`/`Sync`/`Debug`/`Drop`/`AsRef<[u8]>` impls.
- `src/rs/vertebra-core/src/channel/mpmc.rs`:
  - Own `MpmcSlotView` and `MpmcRing` plus their `Send`/`Sync`/`Debug`/`Drop`/`AsRef<[u8]>` impls.
- `src/rs/vertebra-core/src/channel/tests.rs`:
  - Own the extracted 880-line `#[cfg(test)] mod tests` suite with `use super::*;`.
- `src/rs/vertebra-core/src/channel/mod.rs`:
  - Keep `SLOT_FLAG_ABORTED`, `ChannelError`, `RingStats`, and private `fn validate_region_for_layout` (do NOT mark `validate_region_for_layout` as `pub(super)`).
  - Declare `mod mpmc;`, `mod spsc;`, and `#[cfg(test)] mod tests;`, re-exporting `pub use mpmc::{MpmcRing, MpmcSlotView};` and `pub use spsc::{SlotView, SpscRing};`.
- Delete `src/rs/vertebra-core/src/channel.rs` atomically.
- Do not unlink `/dev/shm/*` globally during tests; run targeted `cargo test -p vertebra-core channel::tests`.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `channel::tests` | Run `cargo test -p vertebra-core channel::tests` | All SPSC, MPMC, wraparound, and concurrency tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/channel/mod.rs src/rs/vertebra-core/src/channel/spsc.rs src/rs/vertebra-core/src/channel/mpmc.rs src/rs/vertebra-core/src/channel/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core channel::tests -q
```

## Acceptance Criteria

- `channel.rs` is deleted and replaced by `channel/{mod,spsc,mpmc,tests}.rs`.
- `fn validate_region_for_layout` remains private in `channel/mod.rs` and all `vertebra_core::channel::*` exports stay identical.
- `rustfmt`, `cargo clippy`, and all `channel::tests` pass.
