---
type: Task
id: "hot-path-debloat:ch01:t04"
chapter_id: ch01-tasks-and-queues
title: "Add queue store replace_payload, get_statistics, and correctness fixes"
description: "Add SyncQueuePayloadCapable/AsyncQueuePayloadCapable (replace_payload) and get_statistics across all queue stores, restrict expire_overdue to non-claimed rows, and fix Spanner retry limits, Oracle reaping, and SQLite reserve_identity."
status: stable
worksheet_format: compact
state: completed
priority: P1
verification_strategy: behavior_tdd
depends_on:
  - "hot-path-debloat:ch01:t01"
read_set:
  - "src/py/vertebra/db/driver/capabilities.py:245-610"
  - "src/py/vertebra/db/driver/sql_queue.py:485-680"
  - "src/py/vertebra/db/driver/sql_queue.py:850-1065"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:130-165"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:1095-1155"
  - "src/py/vertebra/db/adapters/sqlite/queue.py:1430-1505"
  - "src/py/vertebra/db/adapters/oracle/queue.py:360-390"
  - "src/py/vertebra/db/adapters/spanner/_queue_sql.py:240-280"
  - "src/py/vertebra/db/adapters/spanner/_queue_sql.py:535-560"
  - "src/py/vertebra/db/adapters/spanner/_queue_sql.py:860-890"
  - "src/py/vertebra/db/adapters/mongodb/queue.py:720-740"
  - "src/py/vertebra/db/adapters/mongodb/queue.py:1170-1195"
  - "src/py/vertebra/db/adapters/mongodb/queue.py:1665-1690"
  - "src/py/vertebra/db/driver/resp_queue.py:1255-1280"
  - "src/py/vertebra/db/driver/resp_queue.py:1650-1675"
files:
  - src/py/vertebra/db/driver/capabilities.py
  - src/py/vertebra/db/driver/sql_queue.py
  - src/py/vertebra/db/adapters/postgres/queue.py
  - src/py/vertebra/db/adapters/mysql/queue.py
  - src/py/vertebra/db/adapters/mssql/queue.py
  - src/py/vertebra/db/adapters/duckdb/queue.py
  - src/py/vertebra/db/adapters/sqlite/queue.py
  - src/py/vertebra/db/adapters/oracle/queue.py
  - src/py/vertebra/db/adapters/spanner/_queue_sql.py
  - src/py/vertebra/db/adapters/spanner/queue.py
  - src/py/vertebra/db/adapters/mongodb/queue.py
  - src/py/vertebra/db/driver/resp_queue.py
  - docs/reference/database-capabilities.md
  - docs/usage/queues-and-realtime.md
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/mongodb/test_queue.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - src/py/tests/integration/db/test_driver_conformance.py
estimated_loc: 520
plan_revision: 1
plan_commit: 6c2bf6a
state_revision: 1
claimed_by: null
claimed_at: null
commit: 167052ec0
sources:
  - id: sql-queue
    resource: repo:src/py/vertebra/db/driver/sql_queue.py::BaseAsyncSqlQueueStore
    title: "Shared SQL queue store base"
tags:
  - db
  - queues
---

# Add queue store replace_payload, get_statistics, and correctness fixes

## Objective & Scope Boundary
Add `SyncQueuePayloadCapable` / `AsyncQueuePayloadCapable` (`replace_payload`) and `get_statistics` across all queue stores without schema changes, restrict `expire_overdue` to non-claimed rows, and fix Spanner, Oracle, and SQLite queue bugs.[^sql-queue]

## Bounded Read Manifest
- `src/py/vertebra/db/driver/capabilities.py:245-610`
- `src/py/vertebra/db/driver/sql_queue.py`
- `src/py/vertebra/db/adapters/{postgres,mysql,mssql,duckdb,sqlite,oracle,spanner,mongodb}/queue.py`
- `src/py/vertebra/db/driver/resp_queue.py`

## Contracts & Edge Cases
- `replace_payload(job_id, *, attempt, expected: bytes, payload: bytes) -> bool` atomically updates `payload` and `updated_at_ms` only when `job_id`, `attempt`, `payload == expected`, and unfinished status (`ready`/`claimed`, plus `scheduled` on SQLite) match.
- Oracle uses `DBMS_LOB.COMPARE(payload, :expected) = 0`; Spanner keys by `task_id` and shard with raw attempt mapping; MongoDB uses `update_one` filter; Redis/Valkey uses an atomic Lua script.
- `expire_overdue` excludes `claimed` rows on every store.
- `get_statistics(queue: str | None = None) -> dict[str, int]` returns normalized per-status counts matching SQLite's keys (`ready`, `scheduled`, `claimed`, `completed`, `dead_letter`, `cancelled`, `expired`, `dlq`, `total`).
- Spanner `_build_claim_select` and `_build_reap_stale_dml` enforce `max_retries` and dead-letter exhausted jobs; Oracle reap populates `error` and `completed_at_ms`; SQLite `reserve_identity` raises `RuntimeError` after 5 lost retries.

## Test Matrix
| Case | Input | Expected |
| --- | --- | --- |
| `replace_payload` CAS | Matching bytes vs mismatched bytes vs wrong attempt vs terminal job | `True` only when all match; `False` otherwise |
| `expire_overdue` | Overdue `ready` and `claimed` jobs | Only `ready`/`scheduled` expired; `claimed` untouched |
| `get_statistics` | Mixed statuses across queues | Exact counts without 1,000-row cap |
| Spanner / Oracle / SQLite fixes | Exhausted attempt reap, Oracle stale reap, SQLite 5-retry contention | Dead-lettered / error populated / `RuntimeError` raised |

## Verification
- `uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py src/py/tests/unit/db/adapters/mongodb/test_queue.py src/py/tests/unit/db/adapters/redis_valkey/test_queue.py -q`

## Acceptance Criteria
- [ ] Every queue store implements `replace_payload`, `get_statistics`, and ready-only `expire_overdue` and passes unit and conformance tests.
