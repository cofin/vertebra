---
type: Task
id: "ch05:t05"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Expose SQLite Arrow schema hints on client, stub, and drivers (#466)"
description: "Accept explicit Arrow schema hints on SyncSQLiteClient, AsyncSQLiteClient, _sqlite.pyi, SyncSQLiteDriver, and AsyncSQLiteDriver select_to_arrow."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t04"
read_set:
  - "src/rs/vertebra-sqlite/src/client.rs:471-486"
  - "src/rs/vertebra-sqlite/src/client.rs:911-928"
  - "src/py/vertebra/_sqlite.pyi:89-97"
  - "src/py/vertebra/_sqlite.pyi:320-340"
  - "src/py/vertebra/db/adapters/sqlite/driver.py:358-383"
  - "src/py/vertebra/db/adapters/sqlite/driver.py:707-733"
files:
  - src/rs/vertebra-sqlite/src/client.rs
  - src/py/vertebra/_sqlite.pyi
  - src/py/vertebra/db/adapters/sqlite/driver.py
tests:
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
estimated_loc: 150
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: sqlite-client
    resource: repo:src/rs/vertebra-sqlite/src/client.rs::SyncSQLiteClient.select_to_arrow
    title: "SQLite PyO3 select_to_arrow client bindings"
  - id: sqlite-driver
    resource: repo:src/py/vertebra/db/adapters/sqlite/driver.py::SyncSQLiteDriver.select_to_arrow
    title: "SQLite Python driver select_to_arrow wrappers"
tags:
  - sqlite
  - arrow
  - stub
completed_at: 2026-12-16T02:04:36Z
blocked_reason: null
---

# Task ch05:t05 — Expose SQLite Arrow schema hints on client, stub, and drivers (#466)

## Objective & Scope Boundary

Expose optional `schema` / `schema_hints` on `SyncSQLiteClient.select_to_arrow` and `AsyncSQLiteClient.select_to_arrow` (`client.rs`), update `src/py/vertebra/_sqlite.pyi`, and forward schema hints through `SyncSQLiteDriver.select_to_arrow` / `AsyncSQLiteDriver.select_to_arrow` (`driver.py`)[^sqlite-client][^sqlite-driver]. Completes GitHub issue `#466`.

## Bounded Read Manifest

- `src/rs/vertebra-sqlite/src/client.rs:471-486` (`SyncSQLiteClient.select_to_arrow`) and `src/rs/vertebra-sqlite/src/client.rs:911-928` (`AsyncSQLiteClient.select_to_arrow`)
- `src/py/vertebra/_sqlite.pyi:89-97` and `320-340` (`select_to_arrow` stubs)
- `src/py/vertebra/db/adapters/sqlite/driver.py:358-383` and `707-733` (`SyncSQLiteDriver` / `AsyncSQLiteDriver.select_to_arrow`)

## Contracts & Edge Cases

- Accept `schema=None` (mapping `{col_name: type_str}` or `pyarrow.Schema` / sequence of `(name, type_str)`) on `SyncSQLiteClient.select_to_arrow` and `AsyncSQLiteClient.select_to_arrow`, normalizing common Arrow/SQL type names (`int64`, `float64`, `bool`, `utf8`/`string`, `binary`, `timestamp`, `date32`) into `Vec<(String, DataType)>` and raising `ValueError`/`InterfaceError` on unsupported type hints.
- Update `SyncSQLiteDriver.select_to_arrow` and `AsyncSQLiteDriver.select_to_arrow` to accept `schema: Any = None` (and forward from `kwargs` if provided) into the native client, while keeping backward compatibility with `_client` test doubles that omit `schema`.
- Update `src/py/vertebra/_sqlite.pyi` so `make stubtest` passes cleanly.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/sqlite/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests:
  - Shared in-memory URI (`file:...?mode=memory&cache=shared`) shares tables across multiple pooled/concurrent SQLite drivers.
  - `select_to_arrow(..., schema=...)` honors explicit Arrow schema hints on empty results, all-NULL columns, and mixed-type expressions.
  - Mid-iteration cancelled fetch leaves driver and cursor clean for subsequent queries.

## Verification

```bash
make sqlite-test
```

## Acceptance Criteria

- Issue `#466` acceptance criteria pass across both sync and async SQLite drivers and native clients.
- `make sqlite-test` (Rust tests, `_sqlite` stubtest, Python unit tests) passes with zero errors.
