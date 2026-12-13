---
type: Task
id: "ch05:t10"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate db/adapters/postgres/queue.py onto db/driver/_sql_queue.py"
description: "Refactor SyncPostgresQueueStore and AsyncPostgresQueueStore onto BaseSyncSqlQueueStore and BaseAsyncSqlQueueStore from db/driver/_sql_queue.py, deleting ~880 LOC of duplicated CRUD boilerplate while preserving PostgreSQL SKIP LOCKED CTEs, RETURNING, ON CONFLICT, and notifications."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t09"
read_set:
  - "src/py/vertebra/db/driver/_sql_queue.py:1-120"
  - "src/py/vertebra/db/adapters/postgres/queue.py:35-315"
  - "src/py/vertebra/db/adapters/postgres/queue.py:316-594"
  - "src/py/vertebra/db/adapters/postgres/queue.py:885-1060"
  - "src/py/tests/unit/db/adapters/postgres/test_queue.py:1-120"
files:
  - src/py/vertebra/db/adapters/postgres/queue.py
tests:
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
estimated_loc: 220
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f05a5da2
sources:
  - id: postgres-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::SyncPostgresQueueStore"
    title: "PostgreSQL SQL queue store"
  - id: sql-queue-base
    resource: "repo:src/py/vertebra/db/driver/_queue_rows.py::parse_table_identifier"
    title: "Shared SQL queue dialect base"
tags:
  - sql-queues
  - postgres
  - deduplication
---

# ch05:t10 — Migrate `db/adapters/postgres/queue.py` onto `db/driver/_sql_queue.py`

## Objective & Scope Boundary

Refactor `src/py/vertebra/db/adapters/postgres/queue.py` (currently 1,244 LOC) to inherit `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` with `_sql_dialect = SqlQueueDialect(name="postgres", placeholder_style="dollar", list_predicate="any", supports_returning=True)`[^postgres-queue][^sql-queue-base]. Delete all duplicated sync/async CRUD methods and generic SQL builders while keeping PostgreSQL DDL, `SKIP LOCKED` CTE `claim`/`claim_job`, `RETURNING` `pop_dead_letter`, `ON CONFLICT` upserts (`reserve_identity`, `reserve_unique_key`, `acquire_lease`), and `notification_source.publish` wakeups intact.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sql_queue.py:1-120` — `SqlQueueDialect`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore`.
- `src/py/vertebra/db/adapters/postgres/queue.py:35-594` and `885-1060` — `_BasePostgresQueueStore`, `SyncPostgresQueueStore`, `AsyncPostgresQueueStore`, and PostgreSQL-specific DDL/enqueue helpers.
- `src/py/tests/unit/db/adapters/postgres/test_queue.py:1-120` — Canonical PostgreSQL queue store contract tests.

## Contracts & Edge Cases

- Preserve `__all__ = ("AsyncPostgresQueueStore", "SyncPostgresQueueStore")` and exact constructor signatures (`driver`, `*, notification_source=None`, `table_name="vertebra_queue_jobs"`, `lease_table_name=None`, `unique_keys_table_name=None`).
- Inherit `enqueue_many`, `ack`, `nack`, `release`, `heartbeat`, `reap_stale`, `promote_scheduled`, `cancel`, `get_entry`, `get_entry_status`, `list_entries`, `cleanup_terminal`, `get_entry_by_key`, `get_reservation`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`, and `close` from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
- Keep PostgreSQL-only overrides: `ensure_schema`, `enqueue` (with `notification_source.publish(f"vtb:queue:{entry.queue}", f"wakeup:{jid}")`), `claim` (CTE `FOR UPDATE OF q SKIP LOCKED ... RETURNING`), `claim_job` (`$5::INT IS NULL ... RETURNING`), `pop_dead_letter` (`DELETE ... RETURNING`), `reserve_identity` (`ON CONFLICT ... RETURNING`), `reserve_unique_key`, and `acquire_lease`.
- Preserve `::INT` / `ANY($1)` PostgreSQL casts so native Postgres wire typing matches existing tests.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Full PostgreSQL sync & async queue suite | `src/py/tests/unit/db/adapters/postgres/test_queue.py` | All DDL, enqueue/notify, SKIP LOCKED claim, fencing, DLQ pop, reservation, lease, and expiration tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/postgres/queue.py
uv run --no-sync mypy src/py/vertebra/db/adapters/postgres/queue.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [x] `SyncPostgresQueueStore` and `AsyncPostgresQueueStore` inherit from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
- [x] `src/py/vertebra/db/adapters/postgres/queue.py` shrinks substantially by removing duplicated CRUD methods while keeping zero inline `#` comments.
- [x] `ruff`, `mypy`, and `test_queue.py` pass cleanly.
