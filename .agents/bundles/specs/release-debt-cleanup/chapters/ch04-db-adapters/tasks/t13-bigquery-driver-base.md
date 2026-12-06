---
type: Task
id: "ch04-db-adapters:t13"
chapter_id: ch04-db-adapters
title: "BigQuery driver base for members with no I/O"
description: "Move identical no-I/O members of SyncBigQueryDriver and AsyncBigQueryDriver into _BigQueryDriverBase and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/bigquery/_sync.py::SyncBigQueryDriver"
  - "src/py/vertebra/db/adapters/bigquery/_async.py::AsyncBigQueryDriver"
files:
  - src/py/vertebra/db/adapters/bigquery/_base.py
  - src/py/vertebra/db/adapters/bigquery/_sync.py
  - src/py/vertebra/db/adapters/bigquery/_async.py
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 240
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 780a77cf
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 780a77cf
sources:
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - bigquery
  - twins
---

# BigQuery driver base for members with no I/O

## Objective & Scope Boundary

Create `_BigQueryDriverBase` for the BigQuery driver twins. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both BigQuery driver classes; the cursor and client `Protocol` classes stay in their modules.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _BigQueryDriverBase(CommonDriverMixin[BigQueryConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Planner methods named in the scout report, for example the query-config builders, move when identical.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Query job config | same options on both drivers | Same config |
| MRO | `SyncBigQueryDriver.__mro__` | Base precedes `SyncDatabaseDriver` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/bigquery/_base.py src/py/vertebra/db/adapters/bigquery/_sync.py src/py/vertebra/db/adapters/bigquery/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/bigquery/_base.py src/py/vertebra/db/adapters/bigquery/_sync.py src/py/vertebra/db/adapters/bigquery/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/bigquery/_base.py src/py/vertebra/db/adapters/bigquery/_sync.py src/py/vertebra/db/adapters/bigquery/_async.py
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
