---
type: Task
id: "ch05:t03"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Wire bound point-select fast path into DuckDB Python drivers (#465)"
description: "Route eligible select_one, select_one_or_none, and select_value calls in SyncDuckDBDriver and AsyncDuckDBDriver through the native DuckDB point-select fast path."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t02"
read_set:
  - "src/py/vertebra/db/adapters/duckdb/driver.py:536-584"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:700-722"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:1038-1087"
  - "src/py/vertebra/db/adapters/duckdb/driver.py:1199-1215"
files:
  - src/py/vertebra/db/adapters/duckdb/driver.py
tests:
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
estimated_loc: 90
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 09acc1c10
sources:
  - id: duck-driver
    resource: repo:src/py/vertebra/db/adapters/duckdb/driver.py::SyncDuckDBDriver.select_one
    title: "DuckDB sync/async driver single-row selection methods"
tags:
  - duckdb
  - performance
  - point-select
completed_at: 2026-12-16T14:58:33Z
blocked_reason: null
---

# Task ch05:t03 — Wire bound point-select fast path into DuckDB Python drivers (#465)

## Objective & Scope Boundary

Wire the native bound point-select methods from `ch05:t02` into `SyncDuckDBDriver` and `AsyncDuckDBDriver` (`select_one`, `select_one_or_none`, and `hydrate_rows` single-row `select_one`/`select_one_or_none` paths)[^duck-driver] while preserving dynamic-secret wrapper bindings and custom `_client=` test-double compatibility. Completes GitHub issue `#465`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/duckdb/driver.py:536-584` (`SyncDuckDBDriver.select_one`, `select_one_or_none`, `select_value`)
- `src/py/vertebra/db/adapters/duckdb/driver.py:700-722` (`SyncDuckDBDriver._bind_client`, `_wrap_secret_call`)
- `src/py/vertebra/db/adapters/duckdb/driver.py:1038-1087` (`AsyncDuckDBDriver.select_one`, `select_one_or_none`, `select_value`)
- `src/py/vertebra/db/adapters/duckdb/driver.py:1199-1215` (`AsyncDuckDBDriver._bind_client`, `_wrap_secret_call`)

## Contracts & Edge Cases

- Bind `fetch_point_dict` and `fetch_point_row` attributes in `_bind_calls` when present on `_client` (falling back gracefully to `_fetch_dicts`/`_fetch_rows` if an injected `_client` test double omits the new methods).
- Update `select_one` and `select_one_or_none` (sync and async) to use `_fetch_point_dict` when `schema_type is None or schema_type is dict`, and `_fetch_point_row` when hydrating a single row into `schema_type`, raising `NotFoundError("Query returned no rows")` on `None` in `select_one`.
- Preserve `NotFoundError` vs `None` semantics and dynamic-secret 401/403 retry behavior across point-select calls.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/duckdb/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests:
  - `select_one`, `select_one_or_none`, and `select_value` with bound parameters return identical results on hit and `NotFoundError`/`None` on miss, both with `dict` and typed `schema_type`.
  - `_FaultInjectingSyncClient` / `_FaultInjectingAsyncClient` doubles verify fallback compatibility and 401/403 secret retry on point-select calls.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/db/adapters/duckdb/driver.py src/py/tests/unit/db/adapters/duckdb/test_driver.py && uv run --no-sync mypy src/py/vertebra/db/adapters/duckdb/driver.py src/py/tests/unit/db/adapters/duckdb/test_driver.py && uv run --no-sync pytest src/py/tests/unit/db/adapters/duckdb/test_driver.py -q --tb=short
```

## Acceptance Criteria

- `SyncDuckDBDriver` and `AsyncDuckDBDriver` route single-row bound queries through the native point-select fast path while staying compatible with custom `_client` doubles.
- `ruff`, `mypy`, and `test_driver.py` pass with zero errors.
