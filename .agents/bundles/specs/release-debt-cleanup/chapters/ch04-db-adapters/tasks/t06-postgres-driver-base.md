---
type: Task
id: "ch04-db-adapters:t06"
chapter_id: ch04-db-adapters
title: "Postgres driver base for members with no I/O"
description: "Move identical no-I/O members of SyncPostgreSQLDriver and AsyncPostgreSQLDriver into _PostgresDriverBase and delete _ = kwargs lines."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/_sync.py::SyncPostgreSQLDriver"
  - "src/py/vertebra/db/adapters/postgres/_async.py::AsyncPostgreSQLDriver"
  - "src/py/vertebra/db/driver/_common.py::CommonDriverMixin"
files:
  - src/py/vertebra/db/adapters/postgres/_base.py
  - src/py/vertebra/db/adapters/postgres/_sync.py
  - src/py/vertebra/db/adapters/postgres/_async.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
estimated_loc: 280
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
  - postgres
  - twins
  - hot-path
---

# Postgres driver base for members with no I/O

## Objective & Scope Boundary

Create `_PostgresDriverBase` for the Postgres driver twins. Class `equivalent`. The Postgres driver serves every query, so run `make bench-micro` before and after. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- Both Postgres driver classes, including their `__slots__` tuples.
- `_PooledSyncPipelineLease` and `_PooledAsyncPipelineLease` stay where they are.

## Contracts & Edge Cases

- Base shape follows chapter spec section 2.1: `class _PostgresDriverBase(CommonDriverMixin[PostgreSQLConfig])` with `__slots__ = ()`, listed first in both driver bases.
- Move a member only when its sync and async bodies match after stripping docstrings and contain no `await` and no client call. Members that differ only by `await` stay in both classes.
- Both drivers declare `__slots__`; move the shared slot names to the base and keep mode-specific slots on each driver.
- Keep `suppress(Exception)` inside `except BaseException:` cleanup blocks as they are.
- Delete every `_ = kwargs` line in the listed driver files; keep the `**kwargs` parameters, which the base driver interface declares.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Properties | `in_transaction`, `config` on both drivers | Same values |
| Slots | assign an undeclared attribute | `AttributeError` as before |
| Bench | `make bench-micro` before and after | No regression beyond `make bench-check` threshold |

## Verification

```bash
make bench-micro
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_db_unified_driver_contracts.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/_base.py src/py/vertebra/db/adapters/postgres/_sync.py src/py/vertebra/db/adapters/postgres/_async.py
make bench-micro
```

## Acceptance Criteria

- No identical no-I/O method remains in both driver files.
- Bench results recorded in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
