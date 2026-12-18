---
type: Task
id: "ch08:t04"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Persist and decode job metadata in Oracle and Spanner queue stores (#488)"
description: "Add metadata columns, migrations, enqueue bindings, and row decoding in Oracle and Spanner queue stores while preserving QueueExtraColumn support."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t02"
read_set:
  - "src/py/vertebra/db/adapters/oracle/queue.py:121-237"
  - "src/py/vertebra/db/adapters/spanner/_queue_schema.py:10-155"
  - "src/py/vertebra/db/adapters/spanner/_queue_sql.py:128-160"
  - "src/py/tests/unit/db/adapters/oracle/test_queue.py:1-60"
  - "src/py/tests/unit/db/adapters/spanner/test_queue.py:1-60"
files:
  - src/py/vertebra/db/adapters/oracle/queue.py
  - src/py/vertebra/db/adapters/spanner/_queue_schema.py
  - src/py/vertebra/db/adapters/spanner/_queue_sql.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: oracle-queue
    resource: "repo:src/py/vertebra/db/adapters/oracle/queue.py::_BaseOracleQueueStore"
    title: "Oracle queue store schema and extra-column handling"
  - id: spanner-schema
    resource: "repo:src/py/vertebra/db/adapters/spanner/_queue_schema.py"
    title: "Spanner GoogleSQL and Spangres queue DDL"
  - id: spanner-sql
    resource: "repo:src/py/vertebra/db/adapters/spanner/_queue_sql.py::_row_to_entry"
    title: "Spanner queue SQL builders and row decoding"
tags:
  - queues
  - oracle
  - spanner
  - metadata
  - issue-488
completed_at: 2026-12-16T21:26:24Z
blocked_reason: null
---

## Objective & Scope Boundary

Persist and decode arbitrary JSON-serializable `QueueEntry.metadata` across Oracle (`SyncOracleQueueStore`, `AsyncOracleQueueStore`) and Spanner (`_queue_schema.py`, `_queue_sql.py` covering GoogleSQL and Spangres) for issue `#488`[^oracle-queue][^spanner-schema][^spanner-sql].

Scope boundaries:
- Do not add `cancel_requested` defaults yet (owned by `ch08:t06` for Oracle and `ch08:t07` for Spanner).
- Preserve `QueueExtraColumn` precedence in Oracle (`row_to_queue_entry`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/oracle/queue.py:121-237` — `_schema_statements` and `_enqueue_sql`[^oracle-queue]
- `src/py/vertebra/db/adapters/spanner/_queue_schema.py:10-155` — GoogleSQL and Spangres DDL + covering index[^spanner-schema]
- `src/py/vertebra/db/adapters/spanner/_queue_sql.py:128-160` — `_row_to_entry` and insert SQL[^spanner-sql]
- `src/py/tests/unit/db/adapters/oracle/test_queue.py:1-60` — Oracle queue tests
- `src/py/tests/unit/db/adapters/spanner/test_queue.py:1-60` — Spanner queue tests

## Contracts & Edge Cases

1. **Oracle (`src/py/vertebra/db/adapters/oracle/queue.py`)**:
   - Add `metadata CLOB` to `CREATE TABLE` and `ALTER TABLE {table_name} ADD (metadata CLOB)` in `_schema_statements` (plus `_INSERT_COLUMNS` and `_ENTRY_COLUMNS` / `_JOINED_ENTRY_COLUMNS`).
   - Bind `serialize_metadata(entry.metadata)` in `_enqueue_sql` while continuing to bind any configured `QueueExtraColumn` values.
   - `row_to_queue_entry` parses `metadata` CLOB and overlays `extra_columns` cleanly.
2. **Spanner (`src/py/vertebra/db/adapters/spanner/_queue_schema.py`, `_queue_sql.py`)**:
   - Add `metadata STRING(MAX)` (GoogleSQL) and `metadata TEXT` (Spangres) to `vertebra_queue_jobs` and its `STORING` / `INCLUDE` index columns.
   - Bind `serialize_metadata(entry.metadata)` in `_build_insert_job` and decode `metadata=parse_metadata(row.get("metadata"))` in `_row_to_entry` and `_build_get_job` / `_build_list_jobs` / `_build_get_entry_by_key` column lists.

## Test Matrix

- `src/py/tests/unit/db/adapters/oracle/test_queue.py`: Add `@pytest.mark.parametrize("mode", ["sync", "async"])` test verifying `metadata CLOB` round-trips alongside `QueueExtraColumn` overrides and defaults to `{}` when NULL.
- `src/py/tests/unit/db/adapters/spanner/test_queue.py`: Add `@pytest.mark.parametrize("dialect", ["googlesql", "spangres"])` test verifying `metadata` DDL, insert binding, and `_row_to_entry` decoding.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/queue.py src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/queue.py src/py/vertebra/db/adapters/spanner/_queue_schema.py src/py/vertebra/db/adapters/spanner/_queue_sql.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py -q --tb=short`

## Acceptance Criteria

- Oracle and Spanner (GoogleSQL + Spangres) queue stores persist and restore `QueueEntry.metadata` consistently across sync and async paths.
- Ruff, Mypy, and targeted pytest suites pass.

## Notes & Discoveries

- `src/py/vertebra/db/adapters/spanner/queue.py` (`_prepare_insert_entry`) is outside `ch08:t04` file ownership (owned by `ch08:t07`), so `_build_insert_job` defaults `metadata: str | None = None`; end-to-end `SyncSpannerQueueStore.enqueue` / `AsyncSpannerQueueStore.enqueue` persistence of `QueueEntry.metadata` requires passing `metadata=serialize_metadata(entry.metadata)` from `_prepare_insert_entry` in `ch08:t07` or a follow-up.
- Added `metadata` before `last_error` in Oracle `_ENTRY_SELECT_COLUMNS` and before `priority`/`updated_at_ms` in `_INSERT_COLUMNS` so existing `QueueExtraColumn` and `cancel_request_column` SQL shape assertions remain intact while `row_to_queue_entry` preserves `QueueExtraColumn` precedence over JSON `metadata`.
