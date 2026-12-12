---
type: Task
id: "ch06:t43"
chapter_id: ch06-monolith-rewrites
title: "Deferred: merged into ch06:t42 (vertebra-core/src/channel/{spsc,mpmc}.rs)"
description: "Merged into ch06:t42 (265 combined LOC) so vertebra-core/src/channel.rs splits into channel/{mod,spsc,mpmc,tests}.rs in a single worker job."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/channel.rs:140-200"
  - "src/rs/vertebra-core/src/channel.rs:1325-1370"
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
  - id: core-channel
    resource: "repo:src/rs/vertebra-core/src/channel.rs::MpmcRing"
    title: "SPSC and MPMC lock-free shared-memory rings"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t43 — Deferred: merged into ch06:t42 (vertebra-core/src/channel/{spsc,mpmc}.rs)

## Objective & Scope Boundary

Extracting `channel/spsc.rs` and `channel/mpmc.rs` from `src/rs/vertebra-core/src/channel.rs` has been merged into `ch06:t42` (`tasks/t42-core-channel-mod-and-tests.md`, 265 combined LOC)[^core-channel]. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/channel.rs:140-200` — owned by `ch06:t42`.
- `src/rs/vertebra-core/src/channel.rs:1325-1370` — owned by `ch06:t42`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t43`; execute `ch06:t42` instead.

## Test Matrix

- Covered directly in `ch06:t42` (`cargo test -p vertebra-core channel::tests`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --tests
```

## Acceptance Criteria

- `ch06:t42` delivers and verifies the complete `vertebra-core/src/channel/{mod,spsc,mpmc,tests}.rs` split.
