---
type: Task
id: "ch08:t03"
chapter_id: ch08-queues-broker-shm-cache-pubsub
title: "Persist and decode job metadata in SQLite and PostgreSQL queue stores (#488)"
description: "Add metadata columns, migrations, enqueue bindings, and select projections in Sync/Async SQLite and PostgreSQL queue stores."
worksheet_format: compact
status: draft
state: completed
priority: high
verification_strategy: regression_tdd
depends_on:
  - "ch08:t02"
read_set:
  - "src/py/vertebra/db/adapters/sqlite/queue.py:59-68"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:1665-1695"
  - "src/py/vertebra/db/adapters/postgres/queue.py:380-496"
  - "src/py/tests/unit/db/adapters/sqlite/test_queue.py:1-60"
  - "src/py/tests/unit/db/adapters/postgres/test_queue.py:1-60"
files:
  - src/py/vertebra/db/adapters/sqlite/queue.py
  - src/py/vertebra/db/adapters/postgres/queue.py
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
estimated_loc: 130
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 6b7e9f984
sources:
  - id: sqlite-queue
    resource: "repo:src/py/vertebra/db/adapters/sqlite/queue.py::_BaseSQLiteQueueStore"
    title: "SQLite queue store schema, insert, and row decoding"
  - id: pg-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::_BasePostgresQueueStore"
    title: "PostgreSQL queue store schema, insert, and RETURNING projections"
tags:
  - queues
  - sqlite
  - postgres
  - metadata
  - issue-488
completed_at: 2026-12-16T21:25:20Z
blocked_reason: null
---

## Objective & Scope Boundary

Persist and return arbitrary JSON-serializable `QueueEntry.metadata` in both SQLite (`SyncSQLiteQueueStore`, `AsyncSQLiteQueueStore`) and PostgreSQL (`SyncPostgresQueueStore`, `AsyncPostgresQueueStore`) for issue `#488`[^sqlite-queue][^pg-queue].

Scope boundaries:
- Do not modify `oracle/queue.py` or `spanner/` (owned by `ch08:t04`).
- Follow project Python style: no `from __future__ import annotations`, no inline `#` comments, PEP 585/604 types, Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/sqlite/queue.py:59-68` — `_select_entry_columns` and `_decode_entry`[^sqlite-queue]
- `src/py/vertebra/db/adapters/sqlite/queue.py:1665-1695` — `_build_schema_ddl` table definition[^sqlite-queue]
- `src/py/vertebra/db/adapters/postgres/queue.py:380-496` — `_QUALIFIED_ENTRY_SELECT_COLUMNS`, `_JOINED_ENTRY_SELECT_COLUMNS`, `_build_schema_ddl`, and `_build_enqueue_sql_and_params`[^pg-queue]
- `src/py/tests/unit/db/adapters/sqlite/test_queue.py:1-60` — SQLite queue test setup
- `src/py/tests/unit/db/adapters/postgres/test_queue.py:1-60` — PostgreSQL queue test setup

## Contracts & Edge Cases

1. **SQLite (`src/py/vertebra/db/adapters/sqlite/queue.py`)**:
   - Add `metadata TEXT` to `CREATE TABLE IF NOT EXISTS {table_name}` and run an idempotent `ALTER TABLE {table_name} ADD COLUMN metadata TEXT` migration in `ensure_schema` when missing from `PRAGMA table_info`.
   - Include `metadata` in `_ENTRY_SELECT_COLUMNS`, `_normalize_task_row`, and `enqueue` / `enqueue_many` bindings via `serialize_metadata(entry.metadata)`.
   - `row_to_queue_entry` decodes `metadata` into `QueueEntry.metadata` (defaulting to `{}`).
2. **PostgreSQL (`src/py/vertebra/db/adapters/postgres/queue.py`)**:
   - Add `metadata JSONB` to `CREATE TABLE IF NOT EXISTS {table_name}` and `ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS metadata JSONB;` in `_build_schema_ddl`.
   - Include `metadata` in `_ENTRY_SELECT_COLUMNS`, `_QUALIFIED_ENTRY_SELECT_COLUMNS`, `_JOINED_ENTRY_SELECT_COLUMNS`, and `_build_enqueue_sql_and_params` (binding `serialize_metadata(entry.metadata)` cast as `$21::jsonb` or `JSONB` text).
3. **Null/empty compatibility**: Entries with `metadata={}` store `NULL` and decode back to `{}` identically.

## Test Matrix

- `src/py/tests/unit/db/adapters/sqlite/test_queue.py`: Add `@pytest.mark.parametrize("mode", ["sync", "async"])` test verifying nested JSON `metadata` persists across `enqueue`, `claim`, `get_entry`, `list_entries`, and `get_task`, and defaults to `{}` when omitted.
- `src/py/tests/unit/db/adapters/postgres/test_queue.py`: Add `@pytest.mark.parametrize("mode", ["sync", "async"])` test verifying DDL includes `metadata JSONB`, enqueue binds serialized metadata, and `claim`/`get_entry` return `QueueEntry.metadata` from both JSON text and decoded dict rows.

## Verification

- `uv run --no-sync ruff check src/py/vertebra/db/adapters/sqlite/queue.py src/py/vertebra/db/adapters/postgres/queue.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/postgres/test_queue.py`
- `uv run --no-sync mypy src/py/vertebra/db/adapters/sqlite/queue.py src/py/vertebra/db/adapters/postgres/queue.py`
- `uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/postgres/test_queue.py -q --tb=short`

## Acceptance Criteria

- SQLite and PostgreSQL queue stores persist, migrate, and return `QueueEntry.metadata` consistently across sync and async APIs.
- Ruff, Mypy, and targeted pytest suites pass.
