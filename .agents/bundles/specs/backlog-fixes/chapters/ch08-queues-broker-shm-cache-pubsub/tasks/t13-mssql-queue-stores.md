---
type: Task
id: "ch08:t13"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement SQL Server (MSSQL) native SQL queue stores (#490)"
description: "Add SyncMSSQLQueueStore and AsyncMSSQLQueueStore using UPDLOCK/READPAST/ROWLOCK claims, MERGE leases, metadata, and cancel_requested."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t06"
read_set:
  - "src/py/vertebra/db/driver/sql_queue.py:163-260"
  - "src/py/vertebra/db/adapters/mssql/__init__.py:1-54"
  - "src/py/vertebra/db/adapters/mssql/driver.py:115-165"
  - "src/py/vertebra/db/adapters/oracle/queue.py:300-415"
files:
  - src/py/vertebra/db/adapters/mssql/queue.py
  - src/py/vertebra/db/adapters/mssql/__init__.py
tests:
  - src/py/tests/unit/db/adapters/mssql/test_queue.py
estimated_loc: 230
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: sql-queue
    resource: "repo:src/py/vertebra/db/driver/sql_queue.py::SqlQueueDialect"
    title: "Shared SQL queue dialect and base store"
  - id: mssql-driver
    resource: "repo:src/py/vertebra/db/adapters/mssql/driver.py::SyncMSSQLDriver"
    title: "Native MSSQL sync/async drivers"
tags:
  - queues
  - mssql
  - issue-490
completed_at: 2026-12-16T21:37:38Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore` in `src/py/vertebra/db/adapters/mssql/queue.py` and export them from `src/py/vertebra/db/adapters/mssql/__init__.py` for GitHub issue `#490`[^sql-queue][^mssql-driver].

Scope boundaries:
- `MSSQLQueueBackend` and `mssql://` registration live in `ch08:t14`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/sql_queue.py:163-260` — `SqlQueueDialect` (`placeholder_style="at"`) and `_BaseSqlQueueStore`[^sql-queue]
- `src/py/vertebra/db/adapters/mssql/__init__.py:1-54` — lazy export map
- `src/py/vertebra/db/adapters/mssql/driver.py:115-165` — `SyncMSSQLDriver` API[^mssql-driver]
- `src/py/vertebra/db/adapters/oracle/queue.py:300-415` — reference transactional SQL store pattern

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mssql/queue.py`**:
   - Define `_BaseMSSQLQueueStore(_BaseSqlQueueStore)` with `_sql_dialect = SqlQueueDialect("mssql", "at", named_params=True, supports_returning=False)`.
   - Build T-SQL idempotent DDL (`IF OBJECT_ID(...) IS NULL CREATE TABLE ...` for jobs, leases, and unique keys with `NVARCHAR(MAX)` `metadata`, `BIT NOT NULL DEFAULT 0` `cancel_requested`, and `VARBINARY(MAX)` `payload`/`result`).
   - Implement atomic claim via CTE `UPDATE TOP (@limit) ... FROM {table} WITH (UPDLOCK, READPAST, ROWLOCK) ... OUTPUT INSERTED.*` (or `SELECT TOP (@limit) ... WITH (UPDLOCK, READPAST, ROWLOCK)` + `UPDATE` inside `driver.transaction()`).
   - Implement `MERGE` for `acquire_lease` and `reserve_identity` / `reserve_unique_key`, plus `request_cancel` and `renew_claims -> QueueHeartbeatResult` using `OUTPUT INSERTED.job_id, INSERTED.cancel_requested` on `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore`.
2. **`src/py/vertebra/db/adapters/mssql/__init__.py`**:
   - Export `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore` via `TYPE_CHECKING`, `__all__`, `__lazy_modules__`, and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- **T-SQL `@p` parameter naming and `TOP` vs `OFFSET/FETCH`**: Override `_list_entries_sql` / `_promote_scheduled_sql` / `_expire_overdue_sql` / `_cleanup_terminal_sql` to use `TOP (@limit_val)` instead of `LIMIT`.
- **SQL Server `MERGE` termination**: End T-SQL `MERGE` statements with `;` as required by SQL Server.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mssql/test_queue.py`**:
  - Add `@pytest.mark.parametrize("mode", ["sync", "async"])` tests using recording drivers verifying T-SQL `UPDLOCK, READPAST, ROWLOCK` claim SQL, `MERGE` leases/reservations, `metadata` serialization, `request_cancel`, `renew_claims`, `ack`, `nack`, and `release`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/mssql/queue.py src/py/vertebra/db/adapters/mssql/__init__.py src/py/tests/unit/db/adapters/mssql/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/mssql/queue.py src/py/vertebra/db/adapters/mssql/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/mssql/test_queue.py -q --tb=short`

## Acceptance Criteria

- `SyncMSSQLQueueStore` and `AsyncMSSQLQueueStore` satisfy `SyncQueueStore`/`AsyncQueueStore` and `SyncQueueCancelRequestCapable`/`AsyncQueueCancelRequestCapable`.
- Unit tests verify T-SQL generation (`UPDLOCK, READPAST, ROWLOCK`) and full lifecycle.

## Notes & Discoveries

- Live SQL Server conformance requires Docker (`make db-conformance ENGINE=mssql`); record in `ch12` notes if unchanged.
