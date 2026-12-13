---
type: Task
id: "ch05:t12"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate db/adapters/sqlite/queue.py onto db/driver/_sql_queue.py"
description: "Refactor SyncSQLiteQueueStore and AsyncSQLiteQueueStore onto BaseSyncSqlQueueStore and BaseAsyncSqlQueueStore from db/driver/_sql_queue.py while preserving BEGIN IMMEDIATE pipelines, WAL DDL, DLQ/events companion tables, and SQLite introspection/cancel APIs."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t09"
read_set:
  - "src/py/vertebra/db/driver/_sql_queue.py:1-120"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:42-210"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:365-505"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:740-755"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:816-1035"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:1170-1240"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:1760-1925"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:2050-2202"
  - "src/py/tests/unit/db/adapters/sqlite/test_queue.py:1-120"
files:
  - src/py/vertebra/db/adapters/sqlite/queue.py
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
estimated_loc: 250
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f05a5da2
sources:
  - id: sqlite-queue
    resource: "repo:src/py/vertebra/db/adapters/sqlite/queue.py::SyncSQLiteQueueStore"
    title: "SQLite SQL queue store"
  - id: sql-queue-base
    resource: "repo:src/py/vertebra/db/driver/_queue_rows.py::parse_table_identifier"
    title: "Shared SQL queue dialect base"
tags:
  - sql-queues
  - sqlite
  - deduplication
---

# ch05:t12 — Migrate `db/adapters/sqlite/queue.py` onto `db/driver/_sql_queue.py`

## Objective & Scope Boundary

Refactor `src/py/vertebra/db/adapters/sqlite/queue.py` (currently 2,202 LOC) onto `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` with `_sql_dialect = SqlQueueDialect(name="sqlite", placeholder_style="qmark", id_column="task_id", lease_key_column="lease_name", lease_owner_column="holder_id", supports_returning=True, has_dlq_table=True)`[^sqlite-queue][^sql-queue-base]. Remove duplicated table/limit/id helpers and standard CRUD execution boilerplate while keeping SQLite WAL/busy_timeout DDL, atomic `execute_pipeline` (`BEGIN IMMEDIATE`) operations, and companion DLQ and events tables intact. Preserve SQLite column/decoder hooks (`_select_entry_columns`, `_decode_entry`), SQLite statement overrides (`_release_sql`, `cancel`, `_promote_scheduled_sql`, `_list_entries_sql`, `_get_entry_by_key_sql`, `_get_reservation_sql`, `_interrupt_task_sql`, `_expire_overdue_sql`, `_next_due_delay_sql`), introspection, DLQ replay, and cancel/renew APIs.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sql_queue.py:1-120` — `SqlQueueDialect`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore`.
- `src/py/vertebra/db/adapters/sqlite/queue.py:42-210`, `365-505`, `740-755`, `816-1035`, `1170-1240`, `1760-1925`, and `2050-2202` — `_BaseSQLiteQueueStore`, `_ENTRY_SELECT_COLUMNS`/`_JOINED_ENTRY_SELECT_COLUMNS`, `_row_to_entry` (`max_retries`, `lane`), lease DDL (`lease_name`, `holder_id`), `_release_sql`/`_promote_scheduled_sql`/`_cancel_task_sql`/`_get_reservation_sql`, `next_due_delay`, `_build_{list_entries,get_entry_by_key,interrupt_task,expire_overdue}_sql_and_params`, `SyncSQLiteQueueStore`, and `AsyncSQLiteQueueStore`.
- `src/py/tests/unit/db/adapters/sqlite/test_queue.py:1-120` — Canonical SQLite queue tests.

## Contracts & Edge Cases

- Preserve `__all__ = ("AsyncSQLiteQueueStore", "SyncSQLiteQueueStore")`, protocol inheritances (`SyncQueueStore`, `SyncQueueReleaseCapable`, `SyncQueueCancelRequestCapable`, `AsyncQueueStore`, `AsyncQueueReleaseCapable`, `AsyncQueueCancelRequestCapable`), `aclose` alongside `close`, and all properties (`table_name`, `dlq_table_name`, `lease_table_name`, `unique_keys_table_name`, `events_table_name`).
- Reuse `resolve_companion_table`, `validate_positive_limit`, and `normalize_job_ids` from `db/driver/_queue_rows.py`, deleting local duplicates.
- Set `_sql_dialect = SqlQueueDialect(name="sqlite", placeholder_style="qmark", id_column="task_id", lease_key_column="lease_name", lease_owner_column="holder_id", supports_returning=True, has_dlq_table=True)` so inherited `release_lease` emits `DELETE FROM {self._lease_table_name} WHERE lease_name = ? AND holder_id = ?` matching SQLite's lease table schema (`src/py/vertebra/db/adapters/sqlite/queue.py:1226-1234`, `2052-2056`).
- Override SQLite column, row-decoder, and statement hooks on `_BaseSQLiteQueueStore`:
  - Override `_select_entry_columns(self) -> str` to return `_ENTRY_SELECT_COLUMNS` (`task_id, lane, queue, task_name, payload, attempt, max_retries, ...`, `src/py/vertebra/db/adapters/sqlite/queue.py:1763-1767`).
  - Override `_decode_entry(self, row: Mapping[str, Any]) -> QueueEntry` to delegate to `row_to_queue_entry(row, id_column="task_id", max_attempts_column="max_retries")` and set `headers["lane"] = str(lane)` whenever `lane is not None and str(lane) != queue and "lane" not in headers` (preserving `src/py/vertebra/db/adapters/sqlite/queue.py:1891-1919`).
  - Override `_release_sql` to set `status = 'scheduled'` when `delay_seconds > 0` (else `'ready'`) and clear `cancel_requested = 0`.
  - Override `_cancel_sql` (or keep `cancel(job_id)` delegating to `cancel_task(job_id, include_running=True)`) so `cancel` cancels `'ready'`, `'scheduled'`, and `'claimed'` jobs and sets `cancel_requested = 1`.
  - Override `_promote_scheduled_sql(self, *, limit: int, now_ms: int | None = None)` to preserve SQLite's `status IN ('scheduled', 'ready') AND scheduled_at_ms IS NOT NULL AND scheduled_at_ms <= ? ORDER BY scheduled_at_ms ASC, created_at_ms ASC LIMIT ?` subquery while inheriting `promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int` from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
  - Override `_list_entries_sql` to preserve `_ENTRY_SELECT_COLUMNS`, `(queue = ? OR lane = ?)` filtering, and `ORDER BY created_at_ms ASC, rowid ASC LIMIT ?` (`src/py/vertebra/db/adapters/sqlite/queue.py:2079-2104`).
  - Override `_get_entry_by_key_sql` to preserve `_JOINED_ENTRY_SELECT_COLUMNS`, `LEFT JOIN {self._unique_keys_table_name} u ON u.task_id = j.task_id`, `WHERE (u.unique_key = ? OR j.idempotency_key = ?)`, optional `AND (j.queue = ? OR j.lane = ?)`, and `ORDER BY j.created_at_ms DESC, j.rowid DESC LIMIT 1` (`src/py/vertebra/db/adapters/sqlite/queue.py:2107-2129`).
  - Override `_get_reservation_sql` to preserve `SELECT unique_key, task_id AS job_id, task_name, created_at_ms FROM {self._unique_keys_table_name} WHERE unique_key = ? AND (expires_at_ms IS NULL OR expires_at_ms > ?)` (`src/py/vertebra/db/adapters/sqlite/queue.py:745-751`).
  - Override `_interrupt_task_sql` to set `cancel_requested = 1`, `status = 'cancelled'`, optional `error = ?`, and filter `WHERE task_id = ? AND status IN ('ready', 'scheduled', 'claimed')` (`src/py/vertebra/db/adapters/sqlite/queue.py:2132-2162`).
  - Override `_expire_overdue_sql` to filter `status IN ('ready', 'scheduled', 'claimed') AND expires_at_ms IS NOT NULL AND expires_at_ms <= ?` with SQLite's `WHERE task_id IN (SELECT task_id ... ORDER BY expires_at_ms ASC LIMIT ?)` subquery when `limit` is set (`src/py/vertebra/db/adapters/sqlite/queue.py:2165-2202`).
  - Override `_next_due_delay_sql(self, queues: Sequence[str], *, now_ms: int)` to emit `SELECT MIN(scheduled_at_ms) AS min_sched FROM {self._table_name} WHERE (queue IN (...) OR lane IN (...)) AND status IN ('ready', 'scheduled') AND scheduled_at_ms > ?` binding `(*queue_list, *queue_list, now_ms)` (`src/py/vertebra/db/adapters/sqlite/queue.py:1199-1203`).
- Inherit standard single-statement CRUD execution methods from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore` (`enqueue_many`, `release`, `heartbeat`, `promote_scheduled`, `get_entry`, `get_entry_status`, `list_entries`, `get_entry_by_key`, `get_reservation`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`, `close`) backed by the SQLite dialect and statement hooks above.
- Keep SQLite-only overrides: `ensure_schema` (`execute_script` with WAL/busy_timeout pragmas), `enqueue` / `claim` / `nack` / `reap_stale` / `cleanup_terminal` / `reserve_identity` (`execute_pipeline`), `ack` (with optional `result: bytes | None`), `cancel` / `cancel_task`, `request_cancel`, `renew_claims`, `renew_lease`, `list_dlq`, `replay_dlq`, `pop_dead_letter`, `get_statistics`, `purge_terminal`, `aclose`, and event-log methods.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Full SQLite sync & async queue suite | `src/py/tests/unit/db/adapters/sqlite/test_queue.py` | All WAL DDL, idempotency pipeline, claim ordering, DLQ, cancel/renew, statistics, and event log tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/sqlite/queue.py
uv run --no-sync mypy src/py/vertebra/db/adapters/sqlite/queue.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [x] `SyncSQLiteQueueStore` and `AsyncSQLiteQueueStore` inherit from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
- [x] All SQLite companion tables, `BEGIN IMMEDIATE` pipelines, and cancel/renew/DLQ/event behaviors pass unchanged.
- [x] `ruff`, `mypy`, and `test_queue.py` pass cleanly.
