---
type: Task
id: "ch04-db-adapters:t29"
chapter_id: ch04-db-adapters
title: "Swallowed-error and re-validation audit for SQL engines"
description: "Apply R2 and internal ValueError/TypeError cuts across the postgres, mysql, mssql, and oracle adapter packages and the shared SQL modules."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch04-db-adapters:t01"
  - "ch04-db-adapters:t03"
  - "ch04-db-adapters:t04"
  - "ch04-db-adapters:t05"
  - "ch04-db-adapters:t07"
  - "ch04-db-adapters:t09"
  - "ch04-db-adapters:t11"
  - "ch04-db-adapters:t15"
  - "ch04-db-adapters:t24"
  - "ch04-db-adapters:t25"
  - "ch04-db-adapters:t26"
  - "ch04-db-adapters:t28"
read_set:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/mysql
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/_config.py
  - src/py/vertebra/db/adapters/_queue_rows.py
files:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/mysql
  - src/py/vertebra/db/adapters/mssql
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/_config.py
  - src/py/vertebra/db/adapters/_queue_rows.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 250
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
  - errors
  - over-check
---

# Swallowed-error and re-validation audit for SQL engines

## Objective & Scope Boundary

Finish R2 and R1 for the SQL engine packages after their logic tasks land. Class `equivalent` or internal `behavior_change`. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `git grep -nE 'except (Base)?Exception|suppress\(|raise (Value|Type)Error'` output for the listed packages, then each hit in context.

## Contracts & Edge Cases

- Visit every `except Exception`, `except BaseException`, `suppress(`, `raise ValueError`, and `raise TypeError` site in the listed packages.
- Delete a swallow when it wraps our own code and is not cancellation-safe cleanup, a user-callback boundary, or a fail-closed auth path.
- Delete a `raise ValueError`/`raise TypeError` that re-checks a value our code produced or a typed internal argument; keep checks on public arguments and wire data.
- A removal that lets a new error reach a public caller is not made here; list the site in `verification_evidence` for a new register row.
- Rewrite docstrings that restate the signature or use puffery into one plain sentence.
- Keep the `postgres/_sync.py` and `postgres/_async.py` `suppress(Exception)` blocks inside `except BaseException:` cleanup.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Cleanup on error | driver close during exception | Original error propagates |
| Public argument check | invalid config value | Same error as before |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/mysql src/py/vertebra/db/adapters/mssql src/py/vertebra/db/adapters/oracle
```

## Acceptance Criteria

- Every remaining swallow in the packages is a keep-list item.
- Sites needing a register row are listed in `verification_evidence`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
