---
type: Task
id: "ch08:t07"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement request_cancel and renew_claims across Spanner queue stores (#489)"
description: "Add cancel_requested schema column and SyncQueueCancelRequestCapable / AsyncQueueCancelRequestCapable support to SyncSpannerQueueStore and AsyncSpannerQueueStore."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t04"
read_set:
  - "src/py/vertebra/db/adapters/spanner/_queue_schema.py:10-65"
  - "src/py/vertebra/db/adapters/spanner/_queue_sql.py:12-55"
  - "src/py/vertebra/db/adapters/spanner/queue.py:815-865"
  - "src/py/tests/unit/db/adapters/spanner/test_queue.py:1295-1330"
files:
  - src/py/vertebra/db/adapters/spanner/_queue_schema.py
  - src/py/vertebra/db/adapters/spanner/_queue_sql.py
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
estimated_loc: 155
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: spanner-queue
    resource: "repo:src/py/vertebra/db/adapters/spanner/queue.py::SyncSpannerQueueStore"
    title: "Spanner queue store implementation"
  - id: spanner-sql
    resource: "repo:src/py/vertebra/db/adapters/spanner/_queue_sql.py"
    title: "Spanner queue DML builders"
tags:
  - queues
  - spanner
  - cancel
  - issue-489
completed_at: 2026-12-16T21:30:43Z
blocked_reason: null
---

## Objective & Scope Boundary

Add cooperative cancellation (`request_cancel(job_id)` and `renew_claims(...) -> QueueHeartbeatResult`) to `SyncSpannerQueueStore` and `AsyncSpannerQueueStore` across GoogleSQL and Spangres for issue `#489`[^spanner-queue][^spanner-sql].

Scope boundaries:
- Keep `heartbeat(...) -> int` returning `int` for existing `SyncQueueStore`/`AsyncQueueStore` callers.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/spanner/_queue_schema.py:10-65` — DDL table definitions
- `src/py/vertebra/db/adapters/spanner/_queue_sql.py:12-55` — DML builder exports[^spanner-sql]
- `src/py/vertebra/db/adapters/spanner/queue.py:815-865` — heartbeat methods on Spanner stores[^spanner-queue]
- `src/py/tests/unit/db/adapters/spanner/test_queue.py:1295-1330` — existing Spanner heartbeat test

## Contracts & Edge Cases

1. **`_queue_schema.py`**: Add `cancel_requested BOOL NOT NULL DEFAULT (FALSE)` (GoogleSQL) / `cancel_requested BOOLEAN NOT NULL DEFAULT FALSE` (Spangres) to `vertebra_queue_jobs` and its covering index.
2. **`_queue_sql.py`**:
   - Add `_build_request_cancel_dml(shard_id, task_id, *, is_pg)` updating `cancel_requested = TRUE` where `shard_id`, `task_id`, and `status = 'running'`.
   - Add `_build_renew_claims_dml(task_ids, *, worker_id, locked_until, is_pg)` returning updated `(task_id, cancel_requested)` via `THEN RETURN` (GoogleSQL) or `RETURNING` (Spangres).
   - Reset `cancel_requested = FALSE` when claiming, acking, nacking, or releasing.
3. **`spanner/queue.py`**:
   - Implement `request_cancel(self, job_id: str) -> bool` and `renew_claims(self, job_ids, *, worker_id, lease_seconds) -> QueueHeartbeatResult` on both `SyncSpannerQueueStore` and `AsyncSpannerQueueStore`.

## Test Matrix

- `src/py/tests/unit/db/adapters/spanner/test_queue.py`: Add `@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])` tests for `SyncSpannerQueueStore` and `AsyncSpannerQueueStore` verifying `request_cancel` on running vs non-running jobs and `renew_claims` returning `QueueHeartbeatResult` with `cancel_requested_job_ids`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/vertebra/db/adapters/spanner/queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/vertebra/db/adapters/spanner/queue.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_queue.py -q --tb=short`

## Acceptance Criteria

- Both `SyncSpannerQueueStore` and `AsyncSpannerQueueStore` satisfy `SyncQueueCancelRequestCapable`/`AsyncQueueCancelRequestCapable` across GoogleSQL and Spangres.
- Ruff, Mypy, and `test_queue.py` pass.
