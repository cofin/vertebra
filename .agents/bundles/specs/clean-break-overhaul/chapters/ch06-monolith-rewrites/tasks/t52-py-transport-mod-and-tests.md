---
type: Task
id: "ch06:t52"
chapter_id: ch06-monolith-rewrites
title: "Deferred: merged into ch06:t53 (vertebra-py/src/transport.rs -> transport/{mod,stream,submit,tests}.rs)"
description: "Merged into ch06:t53 (280 combined LOC) so vertebra-py/src/transport.rs splits in one job after all Python pytest tasks and ch06:t07 finish, avoiding any vertebra-py crate race."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/transport.rs:30-95"
  - "src/rs/vertebra-py/src/transport.rs:1485-1535"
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
  - id: py-transport
    resource: "repo:src/rs/vertebra-py/src/transport.rs::ResponseSubmitter"
    title: "PyO3 transport submission and streaming monolith"
tags:
  - refactoring
  - rust
  - pyo3
  - modularity
---

# Task ch06:t52 — Deferred: merged into ch06:t53 (vertebra-py/src/transport.rs -> transport/{mod,stream,submit,tests}.rs)

## Objective & Scope Boundary

Moving `src/rs/vertebra-py/src/transport.rs` to `transport/mod.rs` + `transport/tests.rs` has been merged into `ch06:t53` (`tasks/t53-py-transport-stream-submit.md`, 280 combined LOC)[^py-transport]. Consolidating into `ch06:t53` after all Python `pytest` tasks and `ch06:t07` complete eliminates any `vertebra-py` crate build conflict. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/transport.rs:30-95` — owned by `ch06:t53`.
- `src/rs/vertebra-py/src/transport.rs:1485-1535` — owned by `ch06:t53`.

## Contracts & Edge Cases

- No changes are performed under `ch06:t52`; execute `ch06:t53` instead.

## Test Matrix

- Covered directly in `ch06:t53` (`cargo test -p vertebra-py`, `make dev-ext EXT=core`, `mypy.stubtest vertebra._vertebra`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --tests
```

## Acceptance Criteria

- `ch06:t53` delivers and verifies the complete `vertebra-py/src/transport/{mod,stream,submit,tests}.rs` split and `_vertebra` rebuild.
