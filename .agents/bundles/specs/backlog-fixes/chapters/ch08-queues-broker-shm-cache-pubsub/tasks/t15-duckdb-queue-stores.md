---
type: Task
id: "ch08:t15"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Implement DuckDB native SQL queue stores (#491)"
description: "Add SyncDuckDBQueueStore and AsyncDuckDBQueueStore supporting in-memory and file-backed DuckDB queue lifecycle, metadata, and cooperative cancellation."
worksheet_format: full
status: draft
state: completed
priority: medium
verification_strategy: regression_tdd
depends_on:
  - "ch08:t06"
read_set:
  - "src/py/vertebra/db/driver/sql_queue.py:163-260"
  - "src/py/vertebra/db/adapters/duckdb/__init__.py:1-60"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:265-330"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:855-985"
files:
  - src/py/vertebra/db/adapters/duckdb/queue.py
  - src/py/vertebra/db/adapters/duckdb/__init__.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_queue.py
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
  - id: duckdb-driver
    resource: "repo:src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver"
    title: "Native DuckDB sync/async drivers"
tags:
  - queues
  - duckdb
  - issue-491
completed_at: 2026-12-16T21:38:56Z
blocked_reason: null
---

## Objective & Scope Boundary

Implement `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore` in `src/py/vertebra/db/adapters/duckdb/queue.py` and export them from `src/py/vertebra/db/adapters/duckdb/__init__.py` for GitHub issue `#491`[^sql-queue][^duckdb-driver].

Scope boundaries:
- `DuckDBQueueBackend` and `duckdb://` registration live in `ch08:t16`.
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/sql_queue.py:163-260` — `SqlQueueDialect` and `_BaseSqlQueueStore`[^sql-queue]
- `src/py/vertebra/db/adapters/duckdb/__init__.py:1-60` — lazy export map
- `src/py/vertebra/db/adapters/duckdb/driver.py:265-330` — `SyncDuckDBDriver` transaction & query API[^duckdb-driver]
- `src/py/vertebra/db/adapters/sqlite/queue.py:855-985` — embedded SQL store lifecycle pattern

## Symbol & Signature Contracts

1. **`src/py/vertebra/db/adapters/duckdb/queue.py`**:
   - Define `_BaseDuckDBQueueStore(_BaseSqlQueueStore)` with `_sql_dialect = SqlQueueDialect("duckdb", "qmark", supports_returning=True)`.
   - Define DuckDB DDL (`CREATE TABLE IF NOT EXISTS` for jobs, leases, unique keys with `BLOB` `payload`/`result`, `VARCHAR` `metadata`, `BOOLEAN NOT NULL DEFAULT FALSE` `cancel_requested`).
   - Implement transactional `claim` / `claim_job` (avoiding DuckDB index-update caveats by selecting candidate IDs then updating `WHERE job_id = ? AND status IN ('ready', 'claimed') RETURNING ...`), `pop_dead_letter`, `reserve_identity`, `reserve_unique_key`, `acquire_lease`, `request_cancel`, and `renew_claims -> QueueHeartbeatResult` on `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore`.
2. **`src/py/vertebra/db/adapters/duckdb/__init__.py`**:
   - Export `SyncDuckDBQueueStore` and `AsyncDuckDBQueueStore` via `TYPE_CHECKING`, `__all__`, `__lazy_modules__`, and `_EXPORT_MAP`.

## Edge Cases & Error Semantics

- **DuckDB in-memory (`:memory:`) vs file-backed**: Ensure `ensure_schema` runs idempotently on both `:memory:` and `tmp_path` file databases without DuckDB primary-key update constraint issues on `UPDATE` statements (only update non-PK columns).

## Public-Seam Test Blueprint

- **`src/py/tests/unit/db/adapters/duckdb/test_queue.py`**:
  - Add `@pytest.mark.parametrize("mode", ["sync", "async"])` and `@pytest.mark.parametrize("target", ["memory", "file"])` end-to-end tests against real `SyncDuckDBDriver`/`AsyncDuckDBDriver` instances verifying `ensure_schema`, `enqueue`, `claim`, `ack`, `nack`, `release`, `promote_scheduled`, `metadata`, `request_cancel`, `renew_claims`, `acquire_lease`, and `reserve_identity`.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/queue.py src/py/vertebra/db/adapters/duckdb/__init__.py src/py/tests/unit/db/adapters/duckdb/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/queue.py src/py/vertebra/db/adapters/duckdb/__init__.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_queue.py -q --tb=short`

## Acceptance Criteria

- Real in-memory and file-backed DuckDB queue store tests pass end to end across sync and async modes.
- Ruff, Mypy, and targeted pytest pass.

## Notes & Discoveries

- In-memory DuckDB instances share state per driver connection; `DuckDBQueueBackend` (`ch08:t16`) shares one driver when `duckdb:///:memory:` is used.
