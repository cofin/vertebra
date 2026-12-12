---
type: Task
id: "ch06:t49"
chapter_id: ch06-monolith-rewrites
title: "Deferred: merged into ch06:t48 (vertebra-core/src/broker/lease/{channels,reclaim}.rs)"
description: "Merged into ch06:t48 (255 combined LOC) so vertebra-core/src/broker/lease.rs splits into broker/lease/{mod,channels,reclaim,tests}.rs in a single worker job."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/lease.rs:1205-1245"
  - "src/rs/vertebra-core/src/broker/lease.rs:1630-1670"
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
  - id: core-broker-lease
    resource: "repo:src/rs/vertebra-core/src/broker/lease.rs::ShmLeaseTable"
    title: "ShmLeaseTable broadcast channels and crash reclamation"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t49 — Deferred: merged into ch06:t48 (vertebra-core/src/broker/lease/{channels,reclaim}.rs)

## Objective & Scope Boundary

Extracting `broker/lease/channels.rs` and `broker/lease/reclaim.rs` from `src/rs/vertebra-core/src/broker/lease.rs` has been merged into `ch06:t48` (`tasks/t48-core-broker-lease-mod-and-tests.md`, 255 combined LOC)[^core-broker-lease]. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/lease.rs:1205-1245` — owned by `ch06:t48`.
- `src/rs/vertebra-core/src/broker/lease.rs:1630-1670` — owned by `ch06:t48`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t49`; execute `ch06:t48` instead.

## Test Matrix

- Covered directly in `ch06:t48` (`cargo test -p vertebra-core broker::lease::tests`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --tests
```

## Acceptance Criteria

- `ch06:t48` delivers and verifies the complete `vertebra-core/src/broker/lease/{mod,channels,reclaim,tests}.rs` split.
