---
type: Task
id: "ch08:t06"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement request_cancel and renew_claims across sql_queue, PostgreSQL, and Oracle (#489)"
description: "Add default cancel_requested column and cooperative request_cancel/renew_claims support in BaseSyncSqlQueueStore, BaseAsyncSqlQueueStore, PostgreSQL, and Oracle queue stores."
worksheet_format: full
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t03"
  - "ch08:t04"
read_set:
  - "src/py/vertebra/db/driver/sql_queue.py:575-600"
  - "src/py/vertebra/db/driver/sql_queue.py:730-758"
  - "src/py/vertebra/db/adapters/postgres/queue.py:190-285"
  - "src/py/vertebra/db/adapters/oracle/queue.py:266-299"
  - "src/py/vertebra/db/adapters/oracle/queue.py:415-525"
  - "src/py/tests/unit/db/driver/test_sql_queue_base.py:108-155"
files:
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/adapters/postgres/queue.py
  - src/py/vertebra/db/adapters/oracle/queue.py
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
estimated_loc: 185
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: sql-queue
    resource: "repo:src/py/vertebra/db/driver/sql_queue.py::BaseSyncSqlQueueStore"
    title: "Shared SQL queue store heartbeat and cancel builders"
  - id: pg-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::SyncPostgresQueueStore"
    title: "PostgreSQL queue store"
  - id: oracle-queue
    resource: "repo:src/py/vertebra/db/adapters/oracle/queue.py::SyncOracleQueueStore"
    title: "Oracle queue store request_cancel and renew_claims"
tags:
  - queues
  - cancel
  - postgres
  - oracle
  - issue-489
completed_at: 2026-12-16T21:32:50Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement cooperative cancellation (`request_cancel(job_id)` and `renew_claims(...) -> QueueHeartbeatResult`) across `BaseSyncSqlQueueStore`, `BaseAsyncSqlQueueStore`, PostgreSQL (`SyncPostgresQueueStore`, `AsyncPostgresQueueStore`), and Oracle (`SyncOracleQueueStore`, `AsyncOracleQueueStore` with default `cancel_requested` column enabled out of the box) for issue `#489`[^sql-queue][^pg-queue][^oracle-queue].

Scope boundaries:
- Keep `store.heartbeat(...) -> int` returning `int` for `SyncQueueStore`/`AsyncQueueStore` protocol compatibility.
- Spanner, RESP, SQLite backend, and `WorkerRunner` updates live in `ch08:t07`–`ch08:t08`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/sql_queue.py:575-600` — `BaseSyncSqlQueueStore.heartbeat` and `cancel`[^sql-queue]
- `src/py/vertebra/db/driver/sql_queue.py:730-758` — `BaseAsyncSqlQueueStore.heartbeat` and `cancel`[^sql-queue]
- `src/py/vertebra/db/adapters/postgres/queue.py:190-285` — `SyncPostgresQueueStore` methods[^pg-queue]
- `src/py/vertebra/db/adapters/oracle/queue.py:266-299` — `_request_cancel_sql`, `_renew_claims_sql`, `_renewal_result`[^oracle-queue]
- `src/py/vertebra/db/adapters/oracle/queue.py:415-525` — `SyncOracleQueueStore.__init__` and `renew_claims`[^oracle-queue]
- `src/py/tests/unit/db/driver/test_sql_queue_base.py:108-155` — `_SCHEMA` fixture and `test_shared_queue_operations` (`supports_returning=False`)

## Symbol & Signature Contracts

1. **`sql_queue.py`**:
   - Add `_request_cancel_sql(self, job_id: str) -> SqlStatement` setting `cancel_requested = 1` (or dialect boolean/flag) `WHERE {id_column} = :job_id AND status = 'claimed'`.
   - Add `_renew_claims_sql` / default `request_cancel(self, job_id: str) -> bool` and `renew_claims(self, job_ids, *, worker_id, lease_seconds) -> QueueHeartbeatResult` on `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` (clearing `cancel_requested` on claim/nack/release/ack when dialect supports it). When `self._dialect.supports_returning` is `False`, execute the lease-renewal `UPDATE` followed by a `SELECT {id_column}, cancel_requested FROM ... WHERE ...` query so non-`RETURNING` dialects compute `touched_job_ids`, `missed_job_ids`, and `cancel_requested_job_ids` accurately.
2. **`postgres/queue.py`**:
   - Add `cancel_requested BOOLEAN NOT NULL DEFAULT FALSE` to `_build_schema_ddl` (`CREATE TABLE` + `ALTER TABLE ... ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE`).
   - Clear `cancel_requested = FALSE` on `_claim_sql` / `_claim_job_sql` / `nack` / `release` / `ack`.
   - Implement `request_cancel(job_id)` and `renew_claims(job_ids, *, worker_id, lease_seconds) -> QueueHeartbeatResult` using `UPDATE ... WHERE ... RETURNING job_id, cancel_requested` on `SyncPostgresQueueStore` and `AsyncPostgresQueueStore` so `SyncQueueCancelRequestCapable`/`AsyncQueueCancelRequestCapable` are satisfied.
3. **`oracle/queue.py`**:
   - Default `cancel_request_column: str | None = "cancel_requested"` on `SyncOracleQueueStore` and `AsyncOracleQueueStore` (still allowing explicit column names and ensuring `cancel_requested NUMBER(1) DEFAULT 0 NOT NULL` in schema DDL and `0` reset on claim/nack/release/ack).

## Edge Cases & Error Semantics

- **Empty `job_ids`**: `renew_claims([], worker_id=..., lease_seconds=...)` returns `QueueHeartbeatResult()` without issuing SQL.
- **Unclaimed / terminal job**: `request_cancel(job_id)` returns `False` when `status != 'claimed'`.
- **Existing Oracle explicit `cancel_request_column=None`**: If a caller explicitly passes `cancel_request_column=None`, keep existing `NotSupportedError` behavior for `request_cancel` while default construction enables `"cancel_requested"`.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/driver/test_sql_queue_base.py`**: Update `_SCHEMA` to add `cancel_requested INT DEFAULT 0` on `jobs`; verify `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` satisfy `SyncQueueCancelRequestCapable`/`AsyncQueueCancelRequestCapable`, flag claimed rows via `request_cancel`, and return `cancel_requested_job_ids` + `missed_job_ids` from `renew_claims` on both `supports_returning=True` and `supports_returning=False` dialects.
- **`src/py/tests/unit/db/adapters/postgres/test_queue.py`**: Add `@pytest.mark.parametrize("mode", ["sync", "async"])` test verifying `request_cancel` SQL and `renew_claims` returning `QueueHeartbeatResult(touched_job_ids=..., missed_job_ids=..., cancel_requested_job_ids=...)`.
- **`src/py/tests/unit/db/adapters/oracle/test_queue.py`**: Verify default `SyncOracleQueueStore`/`AsyncOracleQueueStore` enable `cancel_requested` without extra kwargs while preserving explicit custom column names.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/adapters/postgres/queue.py src/py/vertebra/db/adapters/oracle/queue.py src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/driver/sql_queue.py src/py/vertebra/db/adapters/postgres/queue.py src/py/vertebra/db/adapters/oracle/queue.py`
- `uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py -q --tb=short`

## Acceptance Criteria

- `BaseSyncSqlQueueStore`, `BaseAsyncSqlQueueStore`, PostgreSQL, and Oracle queue stores implement `request_cancel` and `renew_claims -> QueueHeartbeatResult`.
- Existing `store.heartbeat() -> int` tests pass unchanged alongside new cancel-request tests.

## Notes & Discoveries

- `oracle/queue.py` previously required opting into `cancel_request_column="cancel_requested"`, causing default Oracle stores to omit cooperative cancellation.
- Updated `BaseSyncSqlQueueStore`, `BaseAsyncSqlQueueStore`, PostgreSQL, and Oracle queue stores to implement `request_cancel` and `renew_claims -> QueueHeartbeatResult` and clear `cancel_requested` on claim/nack/release/ack/reap_stale.
- Caveat: PostgreSQL and Oracle queue unit suites exercise SQL generation and row decoding against fake drivers; live PostgreSQL/Oracle container integration tests were not executed in this task (reserved for end-of-chapter/conformance verification), and shared `.agents/bundles/knowledge/**` limitation updates are deferred to `ch12` per chapter `Non-Goals`.
