---
type: Task
id: "ch06:t47"
chapter_id: ch06-monolith-rewrites
title: "Deferred: merged into ch06:t46 (vertebra-core/src/broker/cache/{layout,ops}.rs)"
description: "Merged into ch06:t46 (280 combined LOC) so vertebra-core/src/broker/cache.rs splits into broker/cache/{mod,layout,ops,tests}.rs in a single worker job."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/broker/cache.rs:1-110"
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
  - id: core-broker-cache
    resource: "repo:src/rs/vertebra-core/src/broker/cache.rs::ShmCacheHeader"
    title: "SharedCache SHM layout structs and CRUD operations"
tags:
  - refactoring
  - rust
  - ipc
  - modularity
---

# Task ch06:t47 — Deferred: merged into ch06:t46 (vertebra-core/src/broker/cache/{layout,ops}.rs)

## Objective & Scope Boundary

Extracting `broker/cache/layout.rs` and `broker/cache/ops.rs` from `src/rs/vertebra-core/src/broker/cache.rs` has been merged into `ch06:t46` (`tasks/t46-core-broker-cache-mod-and-tests.md`, 280 combined LOC)[^core-broker-cache]. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-core/src/broker/cache.rs:1-110` — owned by `ch06:t46`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t47`; execute `ch06:t46` instead.

## Test Matrix

- Covered directly in `ch06:t46` (`cargo test -p vertebra-core broker::cache::tests`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-core --tests
```

## Acceptance Criteria

- `ch06:t46` delivers and verifies the complete `vertebra-core/src/broker/cache/{mod,layout,ops,tests}.rs` split.
