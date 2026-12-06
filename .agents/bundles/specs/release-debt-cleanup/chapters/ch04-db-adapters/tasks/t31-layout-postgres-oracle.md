---
type: Task
id: "ch04-db-adapters:t31"
chapter_id: ch04-db-adapters
title: "Layout pass for Postgres, Oracle, and shared SQL modules"
description: "Reorder classes and modules public-then-private and drop private mixed suffixes in postgres/, oracle/, _config.py, and _queue_rows.py."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: static_validation
depends_on:
  - "ch04-db-adapters:t29"
read_set:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_queue_rows.py
files:
  - src/py/vertebra/db/adapters/postgres
  - src/py/vertebra/db/adapters/oracle
  - src/py/vertebra/db/driver/_common.py
  - src/py/vertebra/db/driver/_queue_rows.py
tests:
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 180
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-06T19:40:00Z"
last_verified_commit: 04f54a41
last_reviewed_commit: 5f5ca22b
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T19:58:00Z"
commit: 04f54a41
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
- Apply the naming rule for private methods: on a sync-only or async-only class, drop the `_sync`/`_async` suffix to the regular name; on a mixed class that defines both sync and async variants of the same operation, suffix both `_sync` and `_async` and remove the unsuffixed name.
- Mixed-class rename (avoiding collision): rename `AsyncPostgreSQLDriver._ensure_pool` (`postgres/_async.py:771`) to `_ensure_pool_sync` and keep `_ensure_pool_async` (do NOT rename `_ensure_pool_async` to `_ensure_pool`).
- Mixed-class keep: leave `SyncPostgreSQLDriver._publish_notification_sync` and `_open_sync_notification_listener` untouched because `SyncPostgreSQLDriver` also implements `async def _publish_notification`.
- Sync-only/async-only suffix drops: rename `SyncPostgreSQLDriver._close_events_sync` to `_close_events` and `AsyncPostgreSQLDriver._open_direct_async_client` to `_open_direct_client`.
- No body changes beyond the moves and private renames.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Behavior | listed tests | Pass unchanged |
| Lint | ruff and mypy on the packages | Clean |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_driver.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_queue_rows.py && uv run --no-sync ruff format --check src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_queue_rows.py && uv run --no-sync mypy src/py/vertebra/db/adapters/postgres src/py/vertebra/db/adapters/oracle src/py/vertebra/db/driver/_common.py src/py/vertebra/db/driver/_queue_rows.py
```

## Acceptance Criteria

- No public method follows a private method in any class in the listed files.
- Pure sync-only/async-only private methods use unsuffixed names (`_close_events`, `_open_direct_client`); mixed-class siblings use explicit `_sync`/`_async` pairs (`_ensure_pool_sync`/`_ensure_pool_async`, `_publish_notification_sync`) with zero collisions.

[^scout-db-adapters]: `.agents/bundles/specs/release-debt-cleanup/research/scout-db-adapters.md` — Scout audit: Database Adapters.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch04-db-adapters/spec.md` — Chapter contracts, keep list, and shared base rules.
[^layout-pattern]: `.agents/bundles/knowledge/patterns/python/module-and-class-layout.md` — Python module and class layout rules.
