---
type: Task
id: "ch07:t02"
chapter_id: ch07-subdomains-storage-cache-embeddings
title: "Consolidate SQL/NoSQL queue backends and fix lazy pools"
description: "Deduplicate seven SQL/NoSQL queue backends onto _SqlQueueBackendBase (-1,080 LOC), defer sync pool creation until first sync op, avoid closing caller-owned stores, and lock _schema_ready initialization."
status: stable
state: pending
priority: P1
verification_strategy: behavior_tdd
worksheet_format: compact
depends_on:
  - "ch05:t13"
read_set:
  - src/py/vertebra/framework/queues/backends/sql.py
  - src/py/vertebra/framework/queues/backends/sqlite.py
  - src/py/vertebra/framework/queues/backends/duckdb.py
  - src/py/vertebra/framework/queues/backends/postgres.py
  - src/py/vertebra/framework/queues/backends/mysql.py
  - src/py/vertebra/framework/queues/backends/mssql.py
  - src/py/vertebra/framework/queues/backends/oracle.py
  - src/py/vertebra/framework/queues/backends/spanner.py
  - src/py/vertebra/framework/queues/backends/mongodb.py
files:
  - src/py/vertebra/framework/queues/backends/sql.py
  - src/py/vertebra/framework/queues/backends/sqlite.py
  - src/py/vertebra/framework/queues/backends/duckdb.py
  - src/py/vertebra/framework/queues/backends/postgres.py
  - src/py/vertebra/framework/queues/backends/mysql.py
  - src/py/vertebra/framework/queues/backends/mssql.py
  - src/py/vertebra/framework/queues/backends/oracle.py
  - src/py/vertebra/framework/queues/backends/spanner.py
  - src/py/vertebra/framework/queues/backends/mongodb.py
tests:
  - src/py/tests/unit/db/driver/test_sql_queue_base.py
  - src/py/tests/unit/db/adapters/sqlite/test_queue.py
  - src/py/tests/unit/db/adapters/duckdb/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/mysql/test_queue.py
  - src/py/tests/unit/db/adapters/mssql/test_queue.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/mongodb/test_queue.py
estimated_loc: -950
plan_revision: 3
plan_commit: f9db7db3
commit: null
generated:
  by: flow/0.30.1
  at: "2026-12-19T21:00:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:55:00Z"
    commit: f9db7db3
sources:
  - id: queues-sql
    resource: repo:src/py/vertebra/framework/queues/backends/sql.py::_SqlQueueBackendBase
    title: "Shared SQL queue base closing caller-owned stores"
  - id: queues-pg
    resource: repo:src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend
    title: "Eager dual async and sync driver pool creation in __init__"
  - id: queues-sqlite
    resource: repo:src/py/vertebra/framework/queues/backends/sqlite.py::SQLiteQueueBackend
    title: "Unlocked _schema_ready lazy schema initialization"
  - id: queues-duckdb
    resource: repo:src/py/vertebra/framework/queues/backends/duckdb.py::DuckDBQueueBackend
    title: "Duplicated store binding and schema readiness logic"
tags:
  - queues
  - sql
  - debloat
  - concurrency
---

# ch07:t02 — Consolidate SQL/NoSQL queue backends and fix lazy pools

## Objective & Scope Boundary

Consolidate duplicated lifecycle, initialization, and CRUD wrappers across the SQL and NoSQL queue backends into `_SqlQueueBackendBase` (`~-1,080` LOC target), eliminate eager dual connection-pool creation, preserve caller-owned store lifetimes, and lock lazy schema setup.

- **Shared lifecycle & CRUD consolidation (`sql.py`)**[^queues-sql]:
  - Hoist repeated `from_settings`, `enqueue`/`enqueue_sync` ID reconciliation, `nack`, `promote_scheduled`, `get_task`/`list_tasks`/`get_statistics`/`cancel_task`/`retry_task`/`purge_terminal`, and store/driver binding helpers into `_SqlQueueBackendBase` with small dialect hooks.
  - Track `_owns_store: bool` and `_owns_sync_store: bool` (plus owned driver references) so `close()` closes only backend-created stores/drivers and never closes caller-injected stores or drivers.
- **Lazy dual pool creation (`postgres.py`, `mysql.py`, `mssql.py`, `oracle.py`, `spanner.py`, `mongodb.py`, `sqlite.py`, `duckdb.py`)**[^queues-pg]:
  - Stop instantiating both `Async*Driver` and `Sync*Driver` eagerly in `__init__` when constructed from a DSN/config.
  - Create the async driver/store on initialization (or lazily on first async use) and instantiate the sync driver/store lazily on first `enqueue_sync()` or `.sync_store` access (guarded by `threading.Lock`), avoiding duplicate idle connection pools for async-only workers.
- **Locked `_schema_ready` initialization (`sqlite.py`, `duckdb.py`, `sql.py`)**[^queues-sqlite][^queues-duckdb]:
  - Guard `_ensure_ready()` with a loop-safe `asyncio.Lock` (`WeakKeyDictionary[AbstractEventLoop, asyncio.Lock]`) and `_ensure_ready_sync()` with a `threading.Lock`, double-checking `self._schema_ready` so concurrent first calls never race DDL execution.

Out of scope: `core.py`, `resp.py`, `memory.py`, `redis.py`, `valkey.py` (`t01`), and database adapter queue store internals under `src/py/vertebra/db/` (owned by `ch05:t13`). This task declares `"ch05:t13"` in `depends_on` to serialize edits and runs on the shared test files `src/py/tests/unit/db/driver/test_sql_queue_base.py`, `src/py/tests/unit/db/adapters/spanner/test_queue.py`, and `src/py/tests/unit/db/adapters/mongodb/test_queue.py`.

## Bounded Read Manifest

- `src/py/vertebra/framework/queues/backends/sql.py`
- `src/py/vertebra/framework/queues/backends/sqlite.py`
- `src/py/vertebra/framework/queues/backends/duckdb.py`
- `src/py/vertebra/framework/queues/backends/postgres.py`
- `src/py/vertebra/framework/queues/backends/mysql.py`
- `src/py/vertebra/framework/queues/backends/mssql.py`
- `src/py/vertebra/framework/queues/backends/oracle.py`
- `src/py/vertebra/framework/queues/backends/spanner.py`
- `src/py/vertebra/framework/queues/backends/mongodb.py`

## Contracts & Edge Cases

- **Backward-compatible public surfaces**: Every backend class name, `__all__`, DDL constant (`POSTGRES_QUEUE_DDL`, `CLAIM_POSTGRES_JOBS_SQL`, `DUCKDB_QUEUE_DDL`, etc.), constructor keyword parameter, and property (`store`, `sync_store`, `direct_dsn`, `dsn`, `auto_create_schema`, etc.) remains unchanged.
- **Caller-owned store/driver lifetime**: Passing `store=...`, `sync_store=...`, `driver=...`, or `sync_driver=...` sets `_owns_store = False` / `_owns_sync_store = False` so `await backend.close()` leaves caller resources open.
- **Lazy sync store property compatibility**: Accessing `backend.sync_store` when constructed from a DSN/config returns the lazily initialized sync store (preserving existing tests that assert `backend.sync_store is not None` after DSN construction), while async-only callers that never touch `sync_store` or `enqueue_sync` never allocate a second connection pool.
- **Shared SQLite/DuckDB in-memory engine**: For `sqlite:///:memory:` and `duckdb:///:memory:`, preserve single underlying native client sharing between async and sync handles (`async_drv._sync` / `.to_sync()`) so both see the same in-memory tables.
- **Failed `ensure_schema()` recovery**: If `ensure_schema()` raises, `_schema_ready` stays `False` and subsequent callers retry cleanly under the lock.

## Test Matrix

| Case | Input / Setup | Expected Outcome |
|---|---|---|
| Caller-owned store preservation | Construct backend with injected mock `store` and `sync_store`; call `await backend.close()` | Neither `store.aclose()` nor `sync_store.close()` is invoked |
| Owned store cleanup | Construct backend from DSN/config; call `await backend.close()` | Owned async store (and lazily created sync store, if initialized) are closed |
| Lazy sync pool avoidance | Construct PostgreSQL/MySQL/MSSQL/Oracle/Spanner/MongoDB backend with patched `Sync*Driver`; run async ops only | `Sync*Driver` is not instantiated until `enqueue_sync()` or `.sync_store` is accessed |
| Concurrent `_schema_ready` | 16 concurrent `asyncio.gather` calls to `enqueue()` on fresh `SQLiteQueueBackend` / `DuckDBQueueBackend` | `store.ensure_schema()` executes exactly once |
| Full adapter parity | All 9 SQL/NoSQL backend unit test suites | All existing assertions pass unchanged |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/sqlite.py src/py/vertebra/framework/queues/backends/duckdb.py src/py/vertebra/framework/queues/backends/postgres.py src/py/vertebra/framework/queues/backends/mysql.py src/py/vertebra/framework/queues/backends/mssql.py src/py/vertebra/framework/queues/backends/oracle.py src/py/vertebra/framework/queues/backends/spanner.py src/py/vertebra/framework/queues/backends/mongodb.py
uv run --no-sync mypy src/py/vertebra/framework/queues/backends/sql.py src/py/vertebra/framework/queues/backends/sqlite.py src/py/vertebra/framework/queues/backends/duckdb.py src/py/vertebra/framework/queues/backends/postgres.py src/py/vertebra/framework/queues/backends/mysql.py src/py/vertebra/framework/queues/backends/mssql.py src/py/vertebra/framework/queues/backends/oracle.py src/py/vertebra/framework/queues/backends/spanner.py src/py/vertebra/framework/queues/backends/mongodb.py
uv run --no-sync pytest src/py/tests/unit/db/driver/test_sql_queue_base.py src/py/tests/unit/db/adapters/sqlite/test_queue.py src/py/tests/unit/db/adapters/duckdb/test_queue.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/mysql/test_queue.py src/py/tests/unit/db/adapters/mssql/test_queue.py src/py/tests/unit/db/adapters/oracle/test_queue.py src/py/tests/unit/db/adapters/spanner/test_queue.py src/py/tests/unit/db/adapters/mongodb/test_queue.py -q --tb=short
```

## Acceptance Criteria

- [ ] Net LOC across the 9 SQL/NoSQL queue backend modules drops by roughly 900–1,080 lines via `_SqlQueueBackendBase` consolidation without altering public signatures or DDL exports.
- [ ] Remote SQL/NoSQL backends no longer eagerly construct a second `Sync*Driver` pool during `__init__`.
- [ ] `close()` closes only owned stores/drivers and preserves caller-owned stores/drivers.
- [ ] `_schema_ready` initialization is race-free under concurrent async and sync callers.
- [ ] Ruff, Mypy, and all 9 backend test suites pass.

[^queues-sql]: `repo:src/py/vertebra/framework/queues/backends/sql.py::_SqlQueueBackendBase`
[^queues-pg]: `repo:src/py/vertebra/framework/queues/backends/postgres.py::PostgreSQLQueueBackend`
[^queues-sqlite]: `repo:src/py/vertebra/framework/queues/backends/sqlite.py::SQLiteQueueBackend`
[^queues-duckdb]: `repo:src/py/vertebra/framework/queues/backends/duckdb.py::DuckDBQueueBackend`
