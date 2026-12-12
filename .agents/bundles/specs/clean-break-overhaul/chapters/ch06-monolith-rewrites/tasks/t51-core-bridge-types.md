---
type: Task
id: "ch06:t51"
chapter_id: ch06-monolith-rewrites
title: "Deferred: dropped unneeded bridge/types.rs split (bridge/ stays mod.rs + tests.rs)"
description: "Deferred after review because post-ch05:t01 bridge.rs has only ~700 LOC of runtime code once ch06:t50 extracts the 1,308-line inline test suite into bridge/tests.rs."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/bridge.rs:915-945"
files: []
tests: []
estimated_loc: 0
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: core-bridge
    resource: "repo:src/rs/vertebra-core/src/bridge.rs::BridgeResponse"
    title: "Bridge sink types, traits, and SHM discovery frame codecs"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t51 — Deferred: dropped unneeded bridge/types.rs split (bridge/ stays mod.rs + tests.rs)

## Objective & Scope Boundary

In `src/rs/vertebra-core/src/bridge.rs` (2,232 LOC total), `#[cfg(test)] mod tests` starts at line 926 (1,308 LOC of tests, 925 LOC of runtime code). After `ch05:t01` deletes ~220 LOC of `BatchWriter`/`WriteRequest`/slab code and `ch06:t50` extracts `bridge/tests.rs`, `bridge/mod.rs` holds ~700 LOC of cohesive runtime code[^core-bridge]. Splitting `bridge/types.rs` behind `pub use types::*;` adds indirection without reducing complexity, so `ch06:t51` remains `state: deferred` with empty `files:` and `tests:` and `bridge/` stays `mod.rs` + `tests.rs`.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/bridge.rs:915-945` — `#[cfg(test)] mod tests` boundary handled by `ch06:t50`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t51`; `ch06:t50` completes the `bridge/` module split.

## Test Matrix

- Covered directly in `ch06:t50` (`cargo test -p vertebra-core bridge::tests`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --tests
```

## Acceptance Criteria

- `ch06:t50` leaves `vertebra-core/src/bridge/` as `mod.rs` + `tests.rs` with zero extra indirection layer.
