---
type: Task
id: "ch03-data-plane:t20"
chapter_id: ch03-data-plane
title: "Type RLS tenant drivers and drop scheme probe in staging"
description: "Define _SyncTenantDriver/_AsyncTenantDriver protocols and drop isawaitable/getattr probes in db/rls.py, and read store.scheme directly in db/_staging.py."
worksheet_format: compact
status: stable
state: completed
priority: P3
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/rls.py"
  - "src/py/vertebra/db/_staging.py"
files:
  - src/py/vertebra/db/rls.py
  - src/py/vertebra/db/_staging.py
tests:
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 70
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T16:20:00Z"
last_verified_commit: df381edf
last_reviewed_commit: null
verification_evidence: "RLS tenant driver protocols + direct store.scheme read, 139 passed, ruff/mypy/pyright 0 errors"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T16:20:00Z"
commit: df381edf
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
  - typing
  - over-check
---

# Type RLS tenant drivers and drop scheme probe in staging

## Objective & Scope Boundary

Apply concrete R1 typing cuts to `db/rls.py` and `db/_staging.py`[^scout][^root-spec]. `db/cdc.py` and `db/__init__.py` are clean and out of scope. Class: `equivalent` or `behavior_change`, internal.

## Bounded Read Manifest

- `db/rls.py:6,72-161`: unused `inspect` import, four `isawaitable(...)` probes, and `getattr(..., "evict_connection" | "close")` probes.
- `db/_staging.py:223`: `getattr(store, "scheme", "") == "memory"` probe[^staging].

## Contracts & Edge Cases

- `db/rls.py:6,72-161`: define `_SyncTenantDriver(Protocol)` and `_AsyncTenantDriver(Protocol)`, remove all four `isawaitable(...)` checks, remove the unused `inspect` import, remove `getattr(..., "evict_connection" | "close")` probes, and call `evict_connection()` directly.
- Keep `suppress(Exception)` inside `except Exception as reset_exc:` in `db/rls.py` (cleanup on failed reset).
- `db/_staging.py:223`: replace `getattr(store, "scheme", "") == "memory"` with `store.scheme == "memory"`.
- Keep `hasattr(store, "write_*_sync")` in `db/_staging.py`; it probes the upstream SQLSpec `ObjectStoreBackend` protocol (keep list).

## Test Matrix

| Case | Input | Expected outcome |
| --- | --- | --- |
| RLS tenant reset failure | Sync and async tenant drivers | `evict_connection()` invoked directly; original exception preserved. |
| Staging memory store | Store with `scheme == "memory"` | Direct attribute check matches previous behavior. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_postgres_change_stream.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
make lint-py
```

## Acceptance Criteria

- `db/rls.py` defines `_SyncTenantDriver` and `_AsyncTenantDriver`, contains zero `isawaitable` calls, and calls `evict_connection()` directly.
- `db/_staging.py` reads `store.scheme == "memory"` directly and keeps the SQLSpec `write_*_sync` probes.

[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-data-plane.md` — Scout audit: Broker, Drivers, Dialers, Cache, and Storage.
[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements R1-R9 and Owner Approval Register.
[^staging]: `src/py/vertebra/db/_staging.py` — Bulk staging helpers.
