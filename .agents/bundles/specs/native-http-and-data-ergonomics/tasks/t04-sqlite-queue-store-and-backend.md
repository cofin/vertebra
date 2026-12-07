---
okf_version: "0.2"
kind: task
flow_id: native-http-and-data-ergonomics
task_id: t04
title: Native SQLite Queue Store and SQLiteQueueBackend
state: completed
sources:
  - id: sqlite_init
    path: ../../../../../src/py/vertebra/db/adapters/sqlite/__init__.py
  - id: sql_queue
    path: ../../../../../src/py/vertebra/framework/queues/_sql.py
commit: 1801c05d
---

# t04: Native SQLite Queue Store and SQLiteQueueBackend

## Scope

Implement native SQLite-backed task queues for `#275`[^sqlite_init][^sql_queue]:
- Add `AsyncSQLiteQueueStore` and `SyncSQLiteQueueStore` in `src/py/vertebra/db/adapters/sqlite/queue.py` over `AsyncSQLiteDriver`/`SyncSQLiteDriver` with WAL mode, `busy_timeout`, atomic `BEGIN IMMEDIATE` claim ordered by priority and creation time, delayed scheduling, leases, heartbeats, DLQ, idempotency/unique key reservations, result persistence, task introspection/control/purge, and event log persistence.
- Add `SQLiteQueueBackend(_SqlQueueBackendBase)` in `src/py/vertebra/framework/queues/sqlite.py` accepting `sqlite://` DSNs, `SQLiteConfig`, drivers, or pre-built stores with lazy schema initialization.

## Verification

- `uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/test_queue.py -v`

[^sqlite_init]: `src/py/vertebra/db/adapters/sqlite/__init__.py`
[^sql_queue]: `src/py/vertebra/framework/queues/_sql.py`
