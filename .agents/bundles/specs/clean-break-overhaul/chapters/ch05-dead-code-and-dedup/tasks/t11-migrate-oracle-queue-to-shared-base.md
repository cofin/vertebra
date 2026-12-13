---
type: Task
id: "ch05:t11"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate db/adapters/oracle/queue.py onto db/driver/_sql_queue.py"
description: "Refactor SyncOracleQueueStore and AsyncOracleQueueStore onto BaseSyncSqlQueueStore and BaseAsyncSqlQueueStore from db/driver/_sql_queue.py while preserving Oracle DDL error ignoring, extra_columns, cancel_request_column, transactional FOR UPDATE SKIP LOCKED claims, MERGE leases, and TxEventQ wakeups."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t09"
read_set:
  - "src/py/vertebra/db/driver/_sql_queue.py:1-120"
  - "src/py/vertebra/db/adapters/oracle/queue.py:44-220"
  - "src/py/vertebra/db/adapters/oracle/queue.py:309-585"
  - "src/py/vertebra/db/adapters/oracle/queue.py:624-820"
  - "src/py/vertebra/db/adapters/oracle/queue.py:1325-1465"
  - "src/py/tests/unit/db/adapters/oracle/test_queue.py:1-120"
files:
  - src/py/vertebra/db/adapters/oracle/queue.py
tests:
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
estimated_loc: 240
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f05a5da2
sources:
  - id: oracle-queue
    resource: "repo:src/py/vertebra/db/adapters/oracle/queue.py::SyncOracleQueueStore"
    title: "Oracle SQL queue store"
  - id: sql-queue-base
    resource: "repo:src/py/vertebra/db/driver/_queue_rows.py::parse_table_identifier"
    title: "Shared SQL queue dialect base"
tags:
  - sql-queues
  - oracle
  - deduplication
---

# ch05:t11 — Migrate `db/adapters/oracle/queue.py` onto `db/driver/_sql_queue.py`

## Objective & Scope Boundary

Refactor `src/py/vertebra/db/adapters/oracle/queue.py` (currently 1,549 LOC) onto `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` with `_sql_dialect = SqlQueueDialect(name="oracle", placeholder_style="colon", named_params=True, limit_style="fetch_next", supports_returning=False)`[^oracle-queue][^sql-queue-base]. Delete duplicated CRUD methods and row/table helpers while preserving Oracle named `dict[str, Any]` parameter binds, `self._entry_columns`/`self._joined_entry_columns`, `JSON_VALUE` key lookup, `TO_CLOB` stale reaping, Oracle-specific DDL (`_is_ignored_ddl_error` for ORA-00955/ORA-01430), `extra_columns`, `cancel_request_column`, `request_cancel`, `renew_claims`, transactional `FOR UPDATE SKIP LOCKED` claims, `MERGE` leases/identities, and TxEventQ wakeups.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sql_queue.py:1-120` — `SqlQueueDialect`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore`.
- `src/py/vertebra/db/adapters/oracle/queue.py:44-220`, `309-585`, `624-820`, and `1325-1465` — `_BaseOracleQueueStore`, named-bind SQL builders (`_entry_by_key_sql`, `_reap_stale_sql`, `_ack_sql`, `_nack_sql`), `SyncOracleQueueStore`, `AsyncOracleQueueStore`, and Oracle helper builders.
- `src/py/tests/unit/db/adapters/oracle/test_queue.py:1-120` — Canonical Oracle queue tests.

## Contracts & Edge Cases

- Preserve `__all__ = ("AsyncOracleQueueStore", "SyncOracleQueueStore")` and exact constructor signatures (`driver`, `*, notification_source=None`, `table_name="vertebra_queue_jobs"`, `lease_table_name=None`, `unique_keys_table_name=None`, `extra_columns=()`, `cancel_request_column=None`).
- Set `_sql_dialect = SqlQueueDialect(name="oracle", placeholder_style="colon", named_params=True, limit_style="fetch_next", supports_returning=False)` so every inherited SQL builder emits `:name` placeholders and `dict[str, Any]` bind dictionaries via `SqlQueueDialect.bind()`.
- Override `_select_entry_columns(self) -> str` to return `self._entry_columns` (appending configured `extra_columns` onto `_ENTRY_SELECT_COLUMNS`) and override `_decode_entry` to invoke `row_to_queue_entry(row, extra_columns=self._extra_columns)` so uppercase Oracle column keys and `extra_columns` metadata round-trip identically.
- Override `_get_entry_by_key_sql` to preserve Oracle's `SELECT {self._joined_entry_columns} ... LEFT JOIN {self._unique_keys_table_name} u ... JSON_VALUE(j.headers, '$.key') = :key OR JSON_VALUE(j.headers, '$.idempotency_key') = :key ... FETCH FIRST 1 ROWS ONLY` query with named `dict` params, and override `_reap_stale_sql` to preserve `TO_CLOB('Visibility lease expired')`.
- Inherit standard single-statement sync/async CRUD methods (`enqueue_many`, `ack`, `nack`, `release`, `heartbeat`, `reap_stale`, `promote_scheduled`, `cancel`, `get_entry`, `get_entry_status`, `list_entries`, `cleanup_terminal`, `get_entry_by_key`, `get_reservation`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`, `close`) from the shared base.
- Keep Oracle-specific overrides for `ensure_schema` (ignoring ORA-00955/ORA-01430), `enqueue` (writing `extra_columns` + optional TxEventQ publish), `claim` and `claim_job` (explicit transaction + `FOR UPDATE SKIP LOCKED`), `pop_dead_letter`, `reserve_identity`, `reserve_unique_key`, `acquire_lease` (`MERGE`), `request_cancel`, and `renew_claims`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Full Oracle sync & async queue suite | `src/py/tests/unit/db/adapters/oracle/test_queue.py` | All DDL, `extra_columns`, `cancel_request_column`, `FOR UPDATE SKIP LOCKED`, `MERGE` lease, and cooperative cancel tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/oracle/queue.py
uv run --no-sync mypy src/py/vertebra/db/adapters/oracle/queue.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [x] `SyncOracleQueueStore` and `AsyncOracleQueueStore` inherit from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
- [x] All Oracle-specific capabilities (`extra_columns`, `cancel_request_column`, `MERGE`, ORA-00955/ORA-01430 tolerance) pass unchanged.
- [x] `ruff`, `mypy`, and `test_queue.py` pass cleanly.
