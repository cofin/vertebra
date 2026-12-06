---
type: Task
id: "ch04-db-adapters:t25"
chapter_id: ch04-db-adapters
title: "Audit and cut Postgres pipeline, events, and notify"
description: "Audit postgres/pipeline.py, events.py, and notify.py for R1-R5 debt, including isinstance(sql, str) on a typed parameter in _default_prepare_query."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on: []
read_set:
  - "src/py/vertebra/db/adapters/postgres/pipeline.py::_default_prepare_query"
  - "src/py/vertebra/db/adapters/postgres/pipeline.py::SyncPostgresPipeline"
  - "src/py/vertebra/db/adapters/postgres/notify.py::AsyncPostgresNotificationSource"
  - "src/py/vertebra/db/adapters/postgres/events.py::EventSessionRegistry"
files:
  - src/py/vertebra/db/adapters/postgres/pipeline.py
  - src/py/vertebra/db/adapters/postgres/events.py
  - src/py/vertebra/db/adapters/postgres/notify.py
tests:
  - src/py/tests/unit/db/test_postgres_native_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
estimated_loc: 200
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
  - audit
  - over-check
---

# Audit and cut Postgres pipeline, events, and notify

## Objective & Scope Boundary

The scout did not audit these files. Read them and cut internal over-checking, swallowed errors, twin copies, and dead private code. Class `equivalent` or internal `behavior_change` only. [^scout-db-adapters] [^chapter-spec]

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/postgres/pipeline.py` in full.
- `src/py/vertebra/db/adapters/postgres/events.py` in full.
- `src/py/vertebra/db/adapters/postgres/notify.py` in full.

## Contracts & Edge Cases

- Apply R1-R5 from the root spec: `isinstance`/`hasattr`/`getattr`-with-default/`callable` on values our code produces; `except Exception` or `suppress(Exception)` around our own code; identical Sync/Async no-I/O members (move to a private base); dead private helpers proven by `git grep -n -F`; module-level helpers used by one class (move onto the class).
- The chapter keep list in spec section 2.2 limits every cut. A cut that changes a public name, argument, return value, error, or fallback is not made; record it under the task's `verification_evidence` for a new register row.
- Delete the `isinstance(sql, str)` check in `postgres/pipeline.py::_default_prepare_query`; `sql` is typed `str`.
- Share identical no-I/O members of `SyncPostgresPipeline`/`AsyncPostgresPipeline` and of `SyncPostgresNotificationSource`/`AsyncPostgresNotificationSource` through private bases in the same module.
- `_validate_channel` stays: channel names come from users.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Existing behavior | listed tests | Pass, with tests of deleted guards removed |
| Grep check | `git grep -nE 'except Exception|suppress\(Exception\)'` on the files | Only keep-list sites remain |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_pipeline.py src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py src/py/tests/unit/db/test_postgres_event_hooks.py src/py/tests/unit/db/test_postgres_notification_source.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/pipeline.py src/py/vertebra/db/adapters/postgres/events.py src/py/vertebra/db/adapters/postgres/notify.py
```

## Acceptance Criteria

- Every remaining guard in the files is on user input, wire data, FFI, optional imports, or a keep-list item.
- Tests that only exercised deleted guards are deleted in the same commit.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
