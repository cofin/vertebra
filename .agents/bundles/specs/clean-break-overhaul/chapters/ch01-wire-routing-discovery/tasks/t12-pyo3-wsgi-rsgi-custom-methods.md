---
type: Task
id: "ch01:t12"
chapter_id: ch01-wire-routing-discovery
title: "Deferred: merged into ch01:t08 (WSGI and RSGI BatchSnapshot::method migration)"
description: "Merged into ch01:t08 (180 combined LOC) so all vertebra-py Request, WSGI, and RSGI custom HTTP method updates run in a single worker job without an extra worker hop."
worksheet_format: compact
status: stable
state: deferred
deferred_by: user
deferred_reason: "Consolidated into sibling task during plan review"
priority: low
verification_strategy: static_validation
depends_on: []
read_set:
  - "src/rs/vertebra-py/src/wsgi/environ.rs:300-325"
  - "src/rs/vertebra-py/src/wsgi/runner.rs:968-1002"
  - "src/rs/vertebra-py/src/rsgi/scope.rs:275-346"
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
  - id: transport-node
    resource: "repo:src/rs/vertebra-core/src/transport/mod.rs::BatchSnapshot"
    title: "BatchSnapshot::method accessor"
tags:
  - pyo3
  - wsgi
  - rsgi
  - custom-methods
  - rust
---

# Task ch01:t12 — Deferred: merged into ch01:t08 (WSGI and RSGI BatchSnapshot::method migration)

## Objective & Scope Boundary

All WSGI (`src/rs/vertebra-py/src/wsgi/environ.rs:305,1001`, `src/rs/vertebra-py/src/wsgi/runner.rs:975,988`) and RSGI (`src/rs/vertebra-py/src/rsgi/scope.rs:281,342`, `src/rs/vertebra-py/src/rsgi/http.rs:287,1150,1196`) `BatchSnapshot::method()` migrations have been merged into `ch01:t08` (`tasks/t08-pyo3-request-custom-methods-and-path-norm.md`, 180 combined LOC)[^transport-node]. This worksheet remains `state: deferred` with empty `files:` and `tests:` so no separate worker job is scheduled.

## Bounded Read Manifest

- `src/rs/vertebra-py/src/wsgi/environ.rs:300-325` — owned by `ch01:t08`.
- `src/rs/vertebra-py/src/wsgi/runner.rs:968-1002` — owned by `ch01:t08`.
- `src/rs/vertebra-py/src/rsgi/scope.rs:275-346` — owned by `ch01:t08`.

## Contracts & Edge Cases

- No changes are performed under `ch01:t12`; execute `ch01:t08` instead.

## Test Matrix

- Covered directly in `ch01:t08` (`cargo check --tests`) and `ch01:t13` (`test_wsgi.py`, `test_rsgi_protocol.py`).

## Verification

```bash
cargo check --manifest-path src/rs/Cargo.toml -p vertebra-py --tests
```

## Acceptance Criteria

- `ch01:t08` implements and verifies all WSGI and RSGI `BatchSnapshot::method()` migrations.
