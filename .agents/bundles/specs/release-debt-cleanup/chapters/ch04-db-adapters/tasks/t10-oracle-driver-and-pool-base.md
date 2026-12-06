---
type: Task
id: "ch04-db-adapters:t10"
chapter_id: ch04-db-adapters
title: "Oracle driver and pool base for members with no I/O"
description: "Share identical no-I/O members of SyncOracleDriver/AsyncOracleDriver and SyncOraclePool/AsyncOraclePool through oracle/_base.py and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/oracle/_sync.py::SyncOraclePool"
  - "src/py/vertebra/db/adapters/oracle/_sync.py::SyncOracleDriver"
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOraclePool"
  - "src/py/vertebra/db/adapters/oracle/_async.py::AsyncOracleDriver"
files:
  - src/py/vertebra/db/adapters/oracle/_base.py
  - src/py/vertebra/db/adapters/oracle/_sync.py
  - src/py/vertebra/db/adapters/oracle/_async.py
tests:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 300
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
  - id: scout-db-adapters
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md
    title: "Scout audit: Database Adapters"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md
    title: "Chapter contracts, keep list, and shared base rules"
tags:
  - adapters
  - oracle
  - twins
---

# Oracle driver and pool base

## Objective & Scope Boundary

Create `_OracleDriverBase` and `_OraclePoolBase` and move identical no-I/O members into them. Class `equivalent`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both pool classes and both driver classes in full.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _OracleDriverBase(CommonDriverMixin[OracleConfig])` with `__slots__ = ()`, listed first in both driver bases.
- `_OraclePoolBase` is a plain class with `__slots__` matching the pool fields that both pools set.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pool sizing | same config on both pools | Same limits |
| Driver repr and properties | both drivers | Same values |
| MRO | `AsyncOracleDriver.__mro__` | Base precedes `AsyncDatabaseDriver` |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/_base.py src/py/vertebra/db/adapters/oracle/_sync.py src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/oracle/_base.py src/py/vertebra/db/adapters/oracle/_sync.py src/py/vertebra/db/adapters/oracle/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/_base.py src/py/vertebra/db/adapters/oracle/_sync.py src/py/vertebra/db/adapters/oracle/_async.py
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files or both pool classes.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
