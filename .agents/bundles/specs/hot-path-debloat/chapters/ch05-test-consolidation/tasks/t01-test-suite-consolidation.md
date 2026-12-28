---
type: Task
id: "hot-path-debloat:ch05:t01"
chapter_id: ch05-test-consolidation
title: "Consolidate and speed up Python test suite"
description: "Merge ~82 overlapping test files into engine-table contract suites, eliminate meta-tests and slow local servers/sleeps, verify per-area coverage parity and injected fault detection, and reduce unit CPU below 500s."
status: stable
worksheet_format: compact
state: pending
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/tests/unit/db/driver/test_sql_queue_base.py"
files:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
estimated_loc: 900
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: null
sources:
  - id: sql-queue-tests
    resource: repo:src/py/tests/unit/db/driver/test_sql_queue_base.py
    title: "Parameterized SQL queue contract tests"
tags:
  - testing
---

# Consolidate and speed up Python test suite

## Objective & Scope Boundary
Execute Chapter 5 test consolidation after Chapters 3 and 4 merge.[^sql-queue-tests]

## Bounded Read Manifest
- `src/py/tests/unit/db/driver/test_sql_queue_base.py`

## Contracts & Edge Cases
- Per-area coverage must hold and an injected fault must fail each merged suite before deleting old files.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Coverage + timing | Full unit suite | >= 85% line, >= 71% branch, < 500s CPU |

## Verification
- `make coverage && make test`

## Acceptance Criteria
- [ ] All ~82 redundant test files consolidated with coverage parity and < 500s unit CPU.
