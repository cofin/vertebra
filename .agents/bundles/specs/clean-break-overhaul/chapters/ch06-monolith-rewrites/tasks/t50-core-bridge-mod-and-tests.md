---
type: Task
id: "ch06:t50"
chapter_id: ch06-monolith-rewrites
title: "Move vertebra-core/src/bridge.rs to bridge/mod.rs and extract bridge/tests.rs"
description: "Convert post-ch05 vertebra-core/src/bridge.rs into bridge/mod.rs and extract its inline #[cfg(test)] suite into bridge/tests.rs."
worksheet_format: compact
status: stable
state: in_progress
priority: high
verification_strategy: characterization
depends_on:
  - "ch06:t48"
read_set:
  - "src/rs/vertebra-core/src/bridge.rs:1-45"
  - "src/rs/vertebra-core/src/bridge.rs:915-945"
files:
  - src/rs/vertebra-core/src/bridge.rs
  - src/rs/vertebra-core/src/bridge/mod.rs
  - src/rs/vertebra-core/src/bridge/tests.rs
tests:
  - src/rs/vertebra-core/src/bridge/tests.rs
estimated_loc: 75
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch06
claimed_at: 2026-12-13T07:18:41Z
commit: null
sources:
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BatchBridge"
    title: "In-process batch bridge monolith"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t50 — Move vertebra-core/src/bridge.rs to bridge/mod.rs and extract bridge/tests.rs

## Objective & Scope Boundary

Convert post-`ch05` `src/rs/vertebra-core/src/bridge.rs` (after `ch01` discovery codec updates and `ch05` `BatchWriter` removal) into `src/rs/vertebra-core/src/bridge/mod.rs` and extract the 1,308-line inline `#[cfg(test)] mod tests` suite into `src/rs/vertebra-core/src/bridge/tests.rs`[^core-bridge]. After `ch05:t01` deletes ~220 LOC of slab/`BatchWriter` code and tests move to `tests.rs`, `bridge/mod.rs` stays ~700 LOC of cohesive runtime code without splitting out a separate `bridge/types.rs` re-export layer (`ch06:t51` is deferred).

## Bounded Read Manifest

- `src/rs/vertebra-core/src/bridge.rs:1-45` — sink type aliases and `ResponseStreamFrame`.
- `src/rs/vertebra-core/src/bridge.rs:915-945` — boundary into `#[cfg(test)] mod tests` (note line numbers shift slightly after `ch05` removes `BatchWriter`).

## Contracts & Edge Cases

- Delete `src/rs/vertebra-core/src/bridge.rs`, move runtime code into `bridge/mod.rs`, and move `#[cfg(test)] mod tests` into `bridge/tests.rs` with `use super::*;`.
- Preserve `ch01` `DiscoveryEvent` / SHM discovery frame codec and `ch05` removal of `BatchWriter`/`init_with_codec`/`push_request`/`seal_batch`.
- Keep all `vertebra_core::bridge::*` exports identical.

## Test Matrix

| Case | Setup | Expected Outcome |
| --- | --- | --- |
| All `bridge::tests` | Run `cargo test -p vertebra-core bridge::tests` | All sink, stream, pubsub, discovery, realtime grant, and notifier tests pass |
| Clippy and formatting | Run file-scoped `rustfmt --edition 2024 --check` and `cargo clippy -p vertebra-core --all-targets -- -D warnings` | Zero warnings |

## Verification

```bash
rustfmt --edition 2024 --check src/rs/vertebra-core/src/bridge/mod.rs src/rs/vertebra-core/src/bridge/tests.rs
cargo clippy --manifest-path src/rs/Cargo.toml -p vertebra-core --all-targets -- -D warnings
cargo test --manifest-path src/rs/Cargo.toml -p vertebra-core bridge::tests -q
```

## Acceptance Criteria

- `bridge.rs` is replaced by `bridge/mod.rs` and `bridge/tests.rs`.
- `rustfmt`, `cargo clippy`, and all `bridge::tests` pass.
