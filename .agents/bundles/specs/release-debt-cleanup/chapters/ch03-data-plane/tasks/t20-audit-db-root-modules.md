---
type: Task
id: "ch03-data-plane:t20"
chapter_id: ch03-data-plane
title: "Audit and cut db root modules"
description: "Audit db/{cdc,rls,_staging,__init__}.py for R1-R5 patterns, keeping the hasattr store probes in _staging.py."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/cdc.py"
  - "src/py/vertebra/db/rls.py"
  - "src/py/vertebra/db/_staging.py"
  - "src/py/vertebra/db/__init__.py"
files:
  - src/py/vertebra/db/cdc.py
  - src/py/vertebra/db/rls.py
  - src/py/vertebra/db/_staging.py
  - src/py/vertebra/db/__init__.py
tests:
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 100
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md
    title: "Scout audit: Broker, Drivers, Dialers, Cache, and Storage"
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements R1-R9 and Owner Approval Register"
  - id: staging
    resource: src/py/vertebra/db/_staging.py
    title: "Bulk staging helpers"
tags:
  - db
  - audit
---

# Audit and cut db root modules

## Objective & Scope Boundary

The scout did not audit `cdc.py`, `rls.py`, or `_staging.py` bodies[^scout]. Read them and cut what R1 to R5 cover.

## Bounded Read Manifest

- `db/cdc.py`, `db/rls.py`, `db/_staging.py`[^staging], `db/__init__.py`.

## Contracts & Edge Cases

Look for these patterns from root R1 to R5[^root-spec]:

- `isinstance`, `hasattr`, 3-argument `getattr`, `callable`, and `inspect.isawaitable` on values our code produces or our stubs declare.
- `except Exception` or `suppress(Exception)` around our own code that is not cleanup, a user-callback boundary, or a fail-closed auth path.
- Verbatim or near-verbatim copies, including sync and async twins with identical non-I/O bodies.
- Symbols with no production caller, proven with `git grep -n -F` plus `__all__`, docs, and dynamic-dispatch checks.
- `Any` or `cast()` on our own types.

The chapter keep list in `spec.md` section 2 limits every cut. Each cut is `equivalent` or `behavior_change`, internal. A public change found here stops the cut; report it as a new register row.

- Keep `hasattr(store, "write_*_sync")` in `_staging.py`; it probes the upstream SQLSpec `ObjectStoreBackend` protocol (keep list).
- `db/__init__.py` exports stay unchanged.

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| CDC and staging suites | Listed tests | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_postgres_change_stream.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- Every listed file is read and either changed or recorded as clean in the commit message.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^staging]: `src/py/vertebra/db/_staging.py` — Bulk staging helpers.
