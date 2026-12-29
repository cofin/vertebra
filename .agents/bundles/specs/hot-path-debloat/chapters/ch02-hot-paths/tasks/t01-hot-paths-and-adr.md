---
type: Task
id: "hot-path-debloat:ch02:t01"
chapter_id: ch02-hot-paths
title: "Implement Future-free TaskAwaitable, blocking_lane, row/HTTP/worker optimizations, and ADR-012 update"
description: "Evolve TaskAwaitable to hold its own result and resume _RequestTask directly, add blocking_lane for SQLite/DuckDB/Oracle, remove row-decoding and HTTP allocations, freeze startup heap, update benchmark apps/docs, amend ADR-012, and close superseded specs."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/rs/vertebra-core/src/py_async.rs"
  - "src/rs/vertebra-postgres/src/cursor.rs:1495-1575"
  - "src/py/vertebra/server/worker/runner.py"
files:
  - src/rs/vertebra-core/src/py_async.rs
  - src/rs/vertebra-core/src/blocking_lane.rs
  - src/rs/vertebra-postgres/src/cursor.rs
  - src/py/vertebra/server/worker/runner.py
tests:
  - src/py/tests/unit/ffi/test_ffi.py
estimated_loc: 800
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 2
claimed_by: null
claimed_at: null
completed_at: "2026-12-28T20:58:00Z"
commit: "210343e74"
sources:
  - id: py-async
    resource: repo:src/rs/vertebra-core/src/py_async.rs::TaskAwaitable
    title: "Rust async completion bridge"
tags:
  - performance
---

# Implement Future-free TaskAwaitable, blocking_lane, row/HTTP/worker optimizations, and ADR-012 update

## Objective & Scope Boundary
Deliver Chapter 2 after `ch01-tasks-and-queues` merges.[^py-async]

## Bounded Read Manifest
- `src/rs/vertebra-core/src/py_async.rs`
- `src/rs/vertebra-postgres/src/cursor.rs:1495-1575`
- `src/py/vertebra/server/worker/runner.py`

## Contracts & Edge Cases
- SQLite and Redis routes gain >=30% and >=10% over `main`, total SQLite CPU stays at or below baseline, no regression on 3.14 or free-threaded.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Interleaved SQLite/Redis/PG benches | 3.12, 3.14, free-threaded | Targets met with zero regressions |

## Verification
- `make dev && make lint-all && make test && make rs-bench`

## Acceptance Criteria
- [x] All Chapter 2 optimizations, benchmarks, ADR-012 amendment, and spec closures pass.
