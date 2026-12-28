---
type: Task
id: "hot-path-debloat:ch03:t01"
chapter_id: ch03-python-modules
title: "Consolidate 125 Python modules and shared helpers"
description: "Remove 125 internal Python modules across extensions, SQLSpec, SQLAlchemy, drivers, utils, queues, security, server, agent, build, cli, and testing, lift shared logic, and update tests and knowledge files."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/extensions/sqlspec/driver/config.py"
files:
  - src/py/vertebra/extensions/sqlspec/driver/config.py
tests:
  - src/py/tests/unit/utils/test_init.py
estimated_loc: 900
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 8c6a52667
sources:
  - id: sqlspec-config
    resource: repo:src/py/vertebra/extensions/sqlspec/driver/config.py
    title: "SQLSpec adapter lifecycle mixin"
tags:
  - consolidation
completed_at: 2026-12-28T22:51:17Z
blocked_reason: null
---

# Consolidate 125 Python modules and shared helpers

## Objective & Scope Boundary
Execute Chapter 3 Python module consolidation after `ch01-tasks-and-queues` merges.[^sqlspec-config]

## Bounded Read Manifest
- `src/py/vertebra/extensions/sqlspec/driver/config.py`

## Contracts & Edge Cases
- Zero removals from the public API snapshot; all wheel isolation checks and warm import benchmarks stay green.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| Public API diff | Snapshot before vs after | Only approved additions |

## Verification
- `make lint-all && make py-test && make core-wheel-check && make server-wheel-check`

## Acceptance Criteria
- [ ] All 125 internal modules consolidated cleanly with zero public API removals.
