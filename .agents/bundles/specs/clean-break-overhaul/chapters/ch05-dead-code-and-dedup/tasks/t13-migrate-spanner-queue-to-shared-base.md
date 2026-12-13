---
type: Task
id: "ch05:t13"
chapter_id: ch05-dead-code-and-dedup
title: "Migrate db/adapters/spanner/queue.py onto db/driver/_sql_queue.py"
description: "Refactor SyncSpannerQueueStore and AsyncSpannerQueueStore onto BaseSyncSqlQueueStore and BaseAsyncSqlQueueStore from db/driver/_sql_queue.py while preserving FarmHash sharding, GoogleSQL/Spangres dual dialect, and interactive ReadWrite transactions."
worksheet_format: compact
status: stable
state: completed
priority: P0
verification_strategy: characterization
depends_on:
  - "ch05:t09"
read_set:
  - "src/py/vertebra/db/driver/_sql_queue.py:1-120"
  - "src/py/vertebra/db/adapters/spanner/queue.py:75-220"
  - "src/py/vertebra/db/adapters/spanner/queue.py:392-620"
  - "src/py/vertebra/db/adapters/spanner/queue.py:860-1010"
  - "src/py/tests/unit/db/adapters/spanner/test_queue.py:1-120"
files:
  - src/py/vertebra/db/adapters/spanner/queue.py
tests:
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
estimated_loc: 250
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: null
claimed_at: null
commit: f05a5da2
sources:
  - id: spanner-queue
    resource: "repo:src/py/vertebra/db/adapters/spanner/queue.py::SyncSpannerQueueStore"
    title: "Cloud Spanner SQL queue store"
  - id: sql-queue-base
    resource: "repo:src/py/vertebra/db/driver/_queue_rows.py::parse_table_identifier"
    title: "Shared SQL queue dialect base"
tags:
  - sql-queues
  - spanner
  - deduplication
---

# ch05:t13 — Migrate `db/adapters/spanner/queue.py` onto `db/driver/_sql_queue.py`

## Objective & Scope Boundary

Refactor `src/py/vertebra/db/adapters/spanner/queue.py` (currently 1,679 LOC) to inherit `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` from `db/driver/_sql_queue.py`[^spanner-queue][^sql-queue-base]. Delegate single-statement DML, lookup, listing, identity-reset, lease/unique-key release, and lifecycle methods to the shared base. Keep FarmHash sharding (`compute_spanner_shard_id`, `format_spanner_receipt_handle`, `parse_spanner_receipt_handle`), `_queue_sql.py` builders, interactive `run_in_transaction` workflows (including `expire_overdue`), batch heartbeat DML, and float-second `next_due_delay` intact.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_sql_queue.py:1-120` — `SqlQueueDialect`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore`.
- `src/py/vertebra/db/adapters/spanner/queue.py:75-220`, `392-620`, and `860-1010` — Public sharding helpers, `_BaseSpannerQueueStore`, `SyncSpannerQueueStore` (`expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`), and `AsyncSpannerQueueStore`.
- `src/py/tests/unit/db/adapters/spanner/test_queue.py:1-120` — Canonical Spanner queue tests across GoogleSQL and Spangres.

## Contracts & Edge Cases

- Preserve every export in `__all__` (`SPANNER_QUEUE_STORE_DDL_GOOGLESQL`, `SPANNER_QUEUE_STORE_DDL_SPANGRES`, `AsyncSpannerQueueStore`, `SyncSpannerQueueStore`, `compute_spanner_shard_id`, `farm_fingerprint64`, `format_spanner_receipt_handle`, `parse_spanner_receipt_handle`) plus the `_queue_sql` re-exports (`_build_ack_dml`, `_build_mark_dead_letter`, `_build_release_dml`, `_build_reschedule_job`).
- Keep `_BaseSpannerQueueStore`'s existing public `@property def dialect(self) -> Literal["googlesql", "spangres"]` completely intact (`_BaseSqlQueueStore` uses `_sql_dialect: ClassVar[SqlQueueDialect]`, eliminating any attribute or mypy collision), setting `_sql_dialect = SqlQueueDialect(name="spanner", placeholder_style="at", named_params=True)` while delegating dual GoogleSQL/Spangres statement rendering to `_queue_sql.py` and `self._render(...)` via `self._is_pg`.
- Override `_decode_entry(self, row: Mapping[str, Any]) -> QueueEntry` to delegate to `_queue_sql._row_to_entry` (preserving Spanner `lane` -> `queue`, float-second `locked_until`/`scheduled_at` -> ms, `max_retries`, and pending attempt offset decoding).
- Bind Spanner's `_queue_sql.py` builders and `self._render(...)` into `_BaseSqlQueueStore` statement hooks (`_ack_sql`, `_release_sql`, `_cancel_sql`, `_get_entry_sql`, `_get_entry_status_sql`, `_list_entries_sql`, `_get_entry_by_key_sql`, `_get_reservation_sql`, `_reset_identity_sql`, `_assign_worker_sql`, `_interrupt_task_sql`, `_release_unique_key_sql`, and `_release_lease_sql`) so both `SyncSpannerQueueStore` and `AsyncSpannerQueueStore` inherit every non-transactional single-statement method from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore` instead of duplicating sync and async implementations:
  - `_release_unique_key_sql(self, key: str)` binds through `self._render(f"DELETE FROM {self._unique_keys_table_name} WHERE unique_key = @key", {"key": key})` (`src/py/vertebra/db/adapters/spanner/queue.py:934-937`).
  - `_release_lease_sql(self, lease_key: str, *, owner_id: str)` binds through `self._render(f"DELETE FROM {self._lease_table_name} WHERE lease_key = @lease_key AND owner_id = @owner_id", {"lease_key": lease_key, "owner_id": owner_id})` (`src/py/vertebra/db/adapters/spanner/queue.py:990-996`), ensuring Spangres emits `$1`/`$2` placeholders with tuple binds while GoogleSQL keeps `@param` dict binds.
- Keep Spanner overrides for:
  - `expire_overdue(self, *, now_ms: int, limit: int | None = None) -> int`: runs inside `run_in_transaction`, returns `0` when `limit is not None and limit <= 0`, and performs two-step `tx.select(_build_overdue_select(...))` + `tx.execute_batch_dml([_build_expire_by_pk_dml(...)])` when `limit` is set (else `_build_expire_overdue_dml`, `src/py/vertebra/db/adapters/spanner/queue.py:868-896`).
  - `next_due_delay(self, queues: Sequence[str]) -> float | None`: queries `_build_next_due_query(..., now_ts=now, is_pg=self._is_pg)` and computes float seconds via `max(0.0, float(row["min_sched"]) - now)` rather than integer milliseconds (`src/py/vertebra/db/adapters/spanner/queue.py:898-908`).
  - Interactive `run_in_transaction` and batch/Spanner-specific methods: `enqueue`, `enqueue_many`, `claim`, `claim_job`, `nack`, `nack_with_dlq`, `reap_stale`, `promote_scheduled`, `cleanup_terminal`, `reserve_identity`, `reserve_unique_key`, `acquire_lease`, `acquire_lease_record`, `heartbeat`, `touch_heartbeats`, `null_heartbeats`, `list_dlq_rows`, `pop_dlq_row`, and `aclose`.

## Test Matrix

| Case | File | Assertion |
| --- | --- | --- |
| Full Spanner sync & async queue suite | `src/py/tests/unit/db/adapters/spanner/test_queue.py` | All GoogleSQL and Spangres DDL, FarmHash sharding, receipt handles, interactive `ReadWrite` transactions, DLQ, and `StoreQueueBackend` integration tests pass unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/spanner/queue.py
uv run --no-sync mypy src/py/vertebra/db/adapters/spanner/queue.py
uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [ ] `SyncSpannerQueueStore` and `AsyncSpannerQueueStore` inherit from `BaseSyncSqlQueueStore` / `BaseAsyncSqlQueueStore`.
- [ ] All FarmHash sharding, receipt handle, GoogleSQL, and Spangres contracts remain intact.
- [ ] `ruff`, `mypy`, and `test_queue.py` pass cleanly.
