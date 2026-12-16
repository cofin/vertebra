---
type: Task
id: "ch08:t11"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement MySQL and MariaDB native SQL queue stores (#475)"
description: "Add SyncMySQLQueueStore and AsyncMySQLQueueStore using FOR UPDATE SKIP LOCKED claims, leases, unique keys, metadata, and cancel_requested."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t06"
read_set:
  - "src/py/vertebra/db/driver/sql_queue.py:163-260"
  - "src/py/vertebra/db/adapters/postgres/queue.py:32-190"
  - "src/py/vertebra/db/adapters/mysql/__init__.py:1-64"
  - "src/py/vertebra/db/adapters/mysql/driver.py:160-210"
files:
  - src/py/vertebra/db/adapters/mysql/queue.py
  - src/py/vertebra/db/adapters/mysql/__init__.py
tests:
  - src/py/tests/unit/db/adapters/mysql/test_queue.py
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
  - id: mysql-init
    resource: "repo:src/py/vertebra/db/adapters/mysql/__init__.py"
    title: "MySQL adapter exports"
  - id: pg-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::_BasePostgresQueueStore"
    title: "Reference SKIP LOCKED SQL queue store"
tags:
  - queues
  - mysql
  - mariadb
  - issue-475
completed_at: 2026-12-16T21:38:44Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `SyncMySQLQueueStore` and `AsyncMySQLQueueStore` in `src/py/vertebra/db/adapters/mysql/queue.py` and export them from `src/py/vertebra/db/adapters/mysql/__init__.py` for GitHub issue `#475`[^sql-queue][^mysql-init][^pg-queue].

Scope boundaries:
- `MySQLQueueBackend` and `mysql://`/`mariadb://` URL registration live in `ch08:t12`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/sql_queue.py:163-260` — `SqlQueueDialect` and `_BaseSqlQueueStore`[^sql-queue]
- `src/py/vertebra/db/adapters/postgres/queue.py:32-190` — reference SQL queue store overrides[^pg-queue]
- `src/py/vertebra/db/adapters/mysql/__init__.py:1-64` — lazy export map[^mysql-init]
- `src/py/vertebra/db/adapters/mysql/driver.py:160-210` — `SyncMySQLDriver` interface

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/mysql/queue.py`**:
   - Define `_BaseMySQLQueueStore(_BaseSqlQueueStore)` with `_sql_dialect = SqlQueueDialect("mysql", "qmark", supports_returning=False)`.
   - Implement MySQL/MariaDB-compatible DDL (`CREATE TABLE IF NOT EXISTS` for jobs, leases, and unique keys with `JSON` or `LONGTEXT` `metadata` column, `TINYINT(1) NOT NULL DEFAULT 0` `cancel_requested`, `LONGBLOB` `payload`/`result`, `VARCHAR` indexed columns).
   - Implement transactional `claim` / `claim_job` using `SELECT ... FOR UPDATE SKIP LOCKED` followed by `UPDATE` inside `driver.transaction()` (compatible with MySQL 8+ and MariaDB 10.6+).
   - Implement `ensure_schema`, `enqueue`, `claim`, `claim_job`, `pop_dead_letter`, `reserve_identity`, `reserve_unique_key`, `acquire_lease`, `request_cancel`, and `renew_claims -> QueueHeartbeatResult` on `SyncMySQLQueueStore` and `AsyncMySQLQueueStore`.
2. **`src/py/vertebra/db/adapters/mysql/__init__.py`**:
   - Add `SyncMySQLQueueStore` and `AsyncMySQLQueueStore` to `TYPE_CHECKING`, `__all__`, `__lazy_modules__`, and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- **No `RETURNING` reliance**: Because MySQL 8 lacks `UPDATE ... RETURNING`, perform `SELECT ... FOR UPDATE SKIP LOCKED` + `UPDATE` inside a transaction and decode the updated rows cleanly.
- **`ON DUPLICATE KEY UPDATE` for leases & unique keys**: Use conditional `ON DUPLICATE KEY UPDATE` expressions gated on `expires_at_ms <= ?` or matching `owner_id` so expired leases/reservations are cleanly reclaimed without races.

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/mysql/test_queue.py`** (new canonical test file matching `postgres/test_queue.py` and `oracle/test_queue.py`):
  - Add `@pytest.mark.parametrize("mode", ["sync", "async"])` tests using recording/transactional fake drivers (and `sqlite3`-backed statement check where syntax overlaps or SQL string assertions for `FOR UPDATE SKIP LOCKED` and `ON DUPLICATE KEY UPDATE`) covering DDL generation, `enqueue`, `claim`, `ack`, `nack`, `retry`, `release`, `request_cancel`, `renew_claims`, `metadata`, `acquire_lease`, and `reserve_identity`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/mysql/queue.py src/py/vertebra/db/adapters/mysql/__init__.py src/py/tests/unit/db/adapters/mysql/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/mysql/queue.py src/py/vertebra/db/adapters/mysql/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/test_queue.py -q --tb=short`

## Acceptance Criteria

- `SyncMySQLQueueStore` and `AsyncMySQLQueueStore` satisfy `SyncQueueStore`/`AsyncQueueStore` and `SyncQueueCancelRequestCapable`/`AsyncQueueCancelRequestCapable`.
- Unit tests verify SQL generation (`FOR UPDATE SKIP LOCKED`), `metadata`, cancel requests, and full queue lifecycle.

## Notes & Discoveries

- Live MySQL/MariaDB server conformance execution requires Docker (`make db-conformance ENGINE=mysql`); flag this for `ch12` limitations/test notes if unchanged.
- `SyncMySQLQueueStore` and `AsyncMySQLQueueStore` override `_maintenance_sql` (direct `ORDER BY ... LIMIT ?` instead of self-referential `IN (SELECT ... LIMIT ?)`) and `_reap_stale_sql` (evaluating `status`/`last_error`/`error`/`completed_at_ms` before mutating `attempt`) for MySQL 8+/MariaDB 10.6+ SQL semantics.
- Unit tests in `src/py/tests/unit/db/adapters/mysql/test_queue.py` (10 passed) and full `src/py/tests/unit/db/adapters/mysql/` (345 passed) verified via fake recording/transactional drivers; live MySQL/MariaDB server SQL execution remains unverified in this run.
- Repo-wide `make lint-py` reported two `TRY300` errors in concurrent worker file `src/py/vertebra/db/adapters/mongodb/queue.py`; all scoped `ruff`, `mypy`, `pyright`, `check_extras.py`, and `check_package_metadata.py` checks passed on MySQL queue files.
