---
type: Task
id: "ch04-db-adapters:t31"
chapter_id: ch04-db-adapters
title: "Layout pass for Postgres, Oracle, and shared SQL modules"
description: "Reorder classes and modules public-then-private and drop private mixed suffixes in postgres/, oracle/, _config.py, and _queue_rows.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-db-adapters:t29"
read_set:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/_config.py
  - src/py/vertebra/db/adapters/_queue_rows.py
files:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/adapters/_config.py
  - src/py/vertebra/db/adapters/_queue_rows.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 0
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
  - id: layout-pattern
    resource: .agents/bundles/knowledge/patterns/python/module-and-class-layout.md
    title: "Python module and class layout rules"
tags:
  - adapters
  - layout
  - readability
---

# Layout pass: Postgres, Oracle, shared SQL modules

## Objective & Scope Boundary

Apply the layout rules to every Postgres and Oracle module, including `oracle/_sync.py::SyncOracleDriver`, `postgres/queue.py`, and `oracle/queue.py`, which the scout flags. Class `equivalent`. [^scout-db-adapters] [^chapter-spec] [^layout-pattern]

## Bounded Read Manifest

- Each file in the listed packages, top to bottom.

## Contracts & Edge Cases

- Module order: docstring, imports, `TYPE_CHECKING` block, `__all__`, public definitions, private definitions.
- Class order: `__slots__`, class variables, `__init__`, properties, public methods, private methods.
- Module-level private helpers used by one class become private static methods of that class.
- Rename private `*_sync`/`*_async` methods inside `Sync*`/`Async*` classes to the unsuffixed name, for example `_ensure_token_sync` to `_ensure_token`.
- No body changes beyond the moves and private renames.
- Private renames here include `_close_events_sync`, `_publish_notification_sync`, and `_ensure_pool_async`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | listed tests | Pass unchanged |
| Lint | ruff and mypy on the packages | Clean |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/_config.py src/py/vertebra/db/adapters/_queue_rows.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/_config.py src/py/vertebra/db/adapters/_queue_rows.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/adapters/_config.py src/py/vertebra/db/adapters/_queue_rows.py
```

## Acceptance Criteria

- No public method follows a private method in any class in the listed files.
- No private method in a split class ends in `_sync` or `_async`.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
