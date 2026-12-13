---
type: Task
id: "ch05:t09"
chapter_id: ch05-dead-code-and-dedup
title: "Build shared SQL queue dialect base in db/driver/_sql_queue.py"
description: "Create SqlQueueDialect, _BaseSqlQueueStore, BaseSyncSqlQueueStore, and BaseAsyncSqlQueueStore in src/py/vertebra/db/driver/_sql_queue.py to eliminate 6,674 LOC of duplicated SQL queue code across Postgres, Oracle, SQLite, and Spanner."
worksheet_format: full
status: stable
state: in_progress
priority: P0
verification_strategy: behavior_tdd
depends_on: []
read_set:
  - "src/py/vertebra/db/driver/_queue_rows.py:1-79"
  - "src/py/vertebra/db/driver/capabilities.py:1-160"
  - "src/py/vertebra/db/adapters/postgres/queue.py:35-210"
  - "src/py/vertebra/db/adapters/postgres/queue.py:316-593"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:42-160"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:365-505"
  - "src/py/vertebra/db/adapters/oracle/queue.py:44-160"
  - "src/py/vertebra/db/adapters/oracle/queue.py:309-470"
  - "src/py/vertebra/db/adapters/spanner/queue.py:123-210"
files:
  - src/py/vertebra/db/driver/_sql_queue.py
  - src/py/vertebra/db/driver/_queue_rows.py
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
estimated_loc: 250
plan_revision: 3
plan_commit: ac9f8e6
state_revision: 1
claimed_by: codex:clean-break-ch05
claimed_at: 2026-12-13T05:21:00Z
commit: null
sources:
  - id: queue-rows
    resource: "repo:src/py/vertebra/db/driver/_queue_rows.py::parse_table_identifier"
    title: "Shared SQL queue row and identifier helpers"
  - id: postgres-queue
    resource: "repo:src/py/vertebra/db/adapters/postgres/queue.py::_BasePostgresQueueStore"
    title: "PostgreSQL SQL queue reference methods"
  - id: sqlite-queue
    resource: "repo:src/py/vertebra/db/adapters/sqlite/queue.py::_BaseSQLiteQueueStore"
    title: "SQLite SQL queue companion tables and normalization"
tags:
  - sql-queues
  - deduplication
  - database
---

# ch05:t09 — Build Shared SQL Queue Dialect Base in `db/driver/_sql_queue.py`

## Objective & Scope Boundary

Create `src/py/vertebra/db/driver/_sql_queue.py` providing `SqlQueueDialect`, `_BaseSqlQueueStore`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore`, and add shared row-decoding and companion-table helpers to `src/py/vertebra/db/driver/_queue_rows.py` so `ch05:t10` through `ch05:t13` collapse 6,674 LOC of duplicated adapter queue stores onto one tested dialect foundation[^queue-rows][^postgres-queue][^sqlite-queue].

Do not modify the four adapter `queue.py` files in this task (`t10`–`t13` migrate them in parallel in Step 2). Follow Vertebra Python rules: zero inline `#` comments, PEP 585/604/695 types, `__slots__`, `__all__`, top-level imports, and Google-style docstrings.

## Bounded Read Manifest

- `src/py/vertebra/db/driver/_queue_rows.py:1-79` — Existing shared `serialize_headers`, `parse_headers`, `to_optional_bytes`, `to_optional_int`, `row_to_reservation`, and `parse_table_identifier`.
- `src/py/vertebra/db/driver/capabilities.py:1-160` — `SyncQueueStore`, `AsyncQueueStore`, `QueueEntry`, `QueueReservation`, `QueueHeartbeatResult`.
- `src/py/vertebra/db/adapters/postgres/queue.py:35-210` and `316-593` — Canonical 33-method sync/async store interface and SQL shapes.
- `src/py/vertebra/db/adapters/sqlite/queue.py:42-160` and `365-505` — Companion table resolution (`dlq_table_name`, `lease_table_name`, `unique_keys_table_name`, `events_table_name`) and SQLite `release`/`cancel`/`promote_scheduled` quirks.
- `src/py/vertebra/db/adapters/oracle/queue.py:44-160` and `309-470` — `extra_columns`, `cancel_request_column`, named `dict[str, Any]` binds, `_entry_columns`/`_joined_entry_columns`, and `JSON_VALUE` hooks.
- `src/py/vertebra/db/adapters/spanner/queue.py:123-210` — Existing public `@property def dialect` (`googlesql` / `spangres`) and transaction hook points.

## Symbol & Signature Contracts

- **`src/py/vertebra/db/driver/_queue_rows.py`**:
  - Add `resolve_companion_table(override: str | None, field_name: str, schema: str | None, default_table: str) -> str`.
  - Add `validate_positive_limit(limit: int) -> None` (raises `ValueError("limit must be > 0")` when `limit <= 0`).
  - Add `normalize_job_ids(job_ids: Sequence[str]) -> list[str]` (deduplicates preserving order while dropping empty strings).
  - Add `row_to_queue_entry(row: Mapping[str, Any], *, id_column: str = "job_id", max_attempts_column: str = "max_attempts", extra_columns: Sequence[Any] = ()) -> QueueEntry` (case-insensitive key lookup supporting Oracle uppercase columns, configurable `id_column` and `max_attempts_column` so SQLite can bind `"task_id"` and `"max_retries"`, optional `metadata` extraction from `extra_columns`, `parse_headers`, `to_optional_bytes`, `to_optional_int`).
- **`src/py/vertebra/db/driver/_sql_queue.py`**:
  - `class SqlQueueDialect(msgspec.Struct, frozen=True)`:
    - `name: str`
    - `placeholder_style: Literal["qmark", "dollar", "colon", "at"]`
    - `named_params: bool = False` (true for named `dict[str, Any]` binds such as Oracle `:name` and Spanner `@name`; false for positional `tuple[Any, ...]` binds)
    - `id_column: str = "job_id"`
    - `lease_key_column: str = "lease_key"` (overridden to `"lease_name"` by SQLite)
    - `lease_owner_column: str = "owner_id"` (overridden to `"holder_id"` by SQLite)
    - `list_predicate: Literal["in", "any"] = "in"` (`"any"` emits `= ANY($n)` on Postgres; `"in"` emits `IN (?, ...)` or `IN (:p0, ...)` elsewhere)
    - `limit_style: Literal["limit", "fetch_next"] = "limit"` (`"limit"` emits `LIMIT <p>`; `"fetch_next"` emits `FETCH FIRST <p> ROWS ONLY` matching Oracle)
    - `supports_returning: bool = False`
    - `has_dlq_table: bool = False`
    - `param(self, index: int, name: str) -> str` (returns `"?"`, `f"${index}"`, `f":{name}"`, or `f"@{name}"`)
    - `bind(self, pairs: Sequence[tuple[str, Any]]) -> tuple[Any, ...] | dict[str, Any]` (returns `{name: value for name, value in pairs}` when `self.named_params` is `True`, else `tuple(value for _, value in pairs)`)
    - `in_clause(self, column: str, values: Sequence[Any], *, start_index: int, name_prefix: str) -> tuple[str, list[tuple[str, Any]]]`
    - `limit_clause(self, limit: int, *, next_index: int, name: str = "limit_val") -> tuple[str, list[tuple[str, Any]]]`
  - `class _BaseSqlQueueStore`:
    - `__slots__ = ("_driver", "_lease_table_name", "_notification_source", "_table_name", "_unique_keys_table_name")`
    - `_sql_dialect: ClassVar[SqlQueueDialect]` (never named `dialect`, so Spanner's public `@property def dialect(self) -> Literal["googlesql", "spangres"]` does not collide)
    - Properties: `table_name`, `lease_table_name`, `unique_keys_table_name`.
    - `_init_sql_store(self, driver: Any, table_name: str, *, notification_source: Any = None, lease_table_name: str | None = None, unique_keys_table_name: str | None = None) -> None`.
    - `@staticmethod def _now_ms() -> int`.
    - `_select_entry_columns(self) -> str` (overridable hook defaulting to standard queue columns using `self._sql_dialect.id_column`; overridden by Oracle to return `self._entry_columns` including `extra_columns`, and by SQLite to return `_ENTRY_SELECT_COLUMNS` with `task_id`, `lane`, and `max_retries`).
    - `_decode_entry(self, row: Mapping[str, Any]) -> QueueEntry` (defaults to `row_to_queue_entry(row, id_column=self._sql_dialect.id_column)`; overridden by Oracle for `extra_columns`, by SQLite for `max_retries` and `headers["lane"]`, and by Spanner via `_queue_sql._row_to_entry`).
    - Default overridable dialect-parameterized SQL & param builders (each assembling `(name, value)` pairs and returning `(sql, self._sql_dialect.bind(pairs))` so both positional and named drivers execute directly): `_ack_sql`, `_release_sql`, `_nack_sql`, `_heartbeat_sql`, `_reap_stale_sql`, `_promote_scheduled_sql(self, *, limit: int, now_ms: int | None = None)`, `_cancel_sql`, `_get_entry_sql`, `_get_entry_status_sql`, `_list_entries_sql`, `_cleanup_terminal_sql`, `_cleanup_expired_unique_keys_sql`, `_get_entry_by_key_sql`, `_get_reservation_sql`, `_reset_identity_sql`, `_assign_worker_sql`, `_touch_heartbeats_sql`, `_null_heartbeats_sql`, `_interrupt_task_sql`, `_expire_overdue_sql`, `_next_due_delay_sql(self, queues: Sequence[str], *, now_ms: int)` (receiving `now_ms` from `next_due_delay` so the predicate and `(int(row["min_sched"]) - now_ms) / 1000.0` calculation share the same timestamp), `_release_unique_key_sql`, `_release_lease_sql` (emitting `DELETE FROM {self._lease_table_name} WHERE {d.lease_key_column} = <p1> AND {d.lease_owner_column} = <p2>`).
  - `class BaseSyncSqlQueueStore(_BaseSqlQueueStore, SyncQueueStore)` and `class BaseAsyncSqlQueueStore(_BaseSqlQueueStore, AsyncQueueStore)`:
    - Implement all shared single-statement and standard CRUD methods once (`enqueue_many`, `ack`, `nack`, `release`, `heartbeat`, `reap_stale`, `promote_scheduled(self, *, limit: int = 100, now_ms: int | None = None) -> int`, `cancel`, `get_entry`, `get_entry_status`, `list_entries`, `cleanup_terminal`, `get_entry_by_key`, `get_reservation`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`, `close`) delegating SQL construction to the dialect builders above.
    - Keep `ensure_schema`, `enqueue`, `claim`, `claim_job`, `pop_dead_letter`, `reserve_identity`, `reserve_unique_key`, and `acquire_lease` as explicit abstract/overridable methods for engine-specific DDL, `SKIP LOCKED`/transactions, and upserts.

## Edge Cases & Error Semantics

- Passing `limit <= 0` to `claim`, `promote_scheduled`, or `list_entries` raises `ValueError`.
- Empty `queues` in `claim`/`next_due_delay` returns `[]` / `None` without executing SQL; empty `job_ids` in `heartbeat`/`touch_heartbeats`/`null_heartbeats` returns `0` without executing SQL.
- `nack` verifies `entry is not None`, `entry.attempt == attempt`, and `worker_id is None or entry.worker_id is None or entry.worker_id == worker_id` before executing the retry or `dead_letter` transition.
- `cleanup_terminal` deletes expired unique keys (`expires_at_ms IS NOT NULL AND expires_at_ms <= before_ms`) while preserving forever reservations (`expires_at_ms IS NULL`).
- Schema-qualified `table_name="app.jobs"` resolves default companion tables into the same schema (`app.vertebra_queue_leases`, `app.vertebra_queue_unique_keys`).

## Public-Seam Test Blueprint

- Create `src/py/tests/unit/db/driver/test_sql_queue_base.py` using lightweight recording sync/async drivers (recording executed `(sql, params)`) covering:
  - `SqlQueueDialect` placeholder generation and `bind()` across positional (`qmark`, `dollar`) and named (`colon`, `at` with `named_params=True`) styles, `list_predicate="in"` vs `"any"`, `limit_style="limit"` vs `"fetch_next"`, custom `lease_key_column="lease_name"` / `lease_owner_column="holder_id"` in `_release_lease_sql`, `supports_returning`, and `has_dlq_table`.
  - `_select_entry_columns` and `_decode_entry` hook overrides, `row_to_queue_entry(..., id_column="task_id", max_attempts_column="max_retries")`, `promote_scheduled(limit=..., now_ms=...)` forwarding, and verifying `_sql_dialect` does not shadow a subclass `@property def dialect`.
  - Companion table resolution with bare and schema-qualified `table_name` and explicit overrides.
  - Full sync and async CRUD lifecycle through `BaseSyncSqlQueueStore` and `BaseAsyncSqlQueueStore` (`ack`, `nack` retry + dead-letter fencing, `release`, `heartbeat`, `cancel`, `get_entry`, `get_entry_status`, `list_entries`, `cleanup_terminal`, `reset_identity`, `assign_worker`, `touch_heartbeats`, `null_heartbeats`, `interrupt_task`, `expire_overdue`, `next_due_delay`, `release_unique_key`, `release_lease`, `close`).
  - Case-insensitive `row_to_queue_entry` decoding for uppercase Oracle-style keys and empty-sequence short-circuits.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/driver/_sql_queue.py src/py/vertebra/db/driver/_queue_rows.py src/py/tests/unit/db/driver/test_sql_queue_base.py
uv run --no-sync mypy src/py/vertebra/db/driver/_sql_queue.py src/py/vertebra/db/driver/_queue_rows.py src/py/tests/unit/db/driver/test_sql_queue_base.py
uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/driver/test_capabilities.py -q --tb=short
```

## Acceptance Criteria

- [ ] `db/driver/_sql_queue.py` provides `SqlQueueDialect`, `_BaseSqlQueueStore`, `BaseSyncSqlQueueStore`, and `BaseAsyncSqlQueueStore` with full strict typing and zero inline `#` comments.
- [ ] `db/driver/_queue_rows.py` provides `resolve_companion_table`, `validate_positive_limit`, `normalize_job_ids`, and `row_to_queue_entry`.
- [ ] `test_sql_queue_base.py`, `test_capabilities.py`, `ruff`, and `mypy` pass cleanly.

## Notes & Discoveries

Keep optional capabilities on the engines that implement them. PostgreSQL owns its CTE and JSONB statements. Oracle owns its named binds and Spanner uses its unqualified companion tables.
