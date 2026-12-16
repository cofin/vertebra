---
type: Task
id: "ch05:t18"
chapter_id: ch05-duckdb-sqlite-bigquery-spanner-databricks
title: "Implement Databricks pipeline() and load_from_arrow (#480)"
description: "Add SyncDatabricksPipeline and AsyncDatabricksPipeline in databricks/pipeline.py and implement load_from_arrow and pipeline() on SyncDatabricksDriver and AsyncDatabricksDriver."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch05:t06"
read_set:
  - "src/py/vertebra/db/adapters/databricks/driver.py:350-515"
  - "src/py/vertebra/db/adapters/databricks/driver.py:780-945"
  - "src/py/vertebra/db/adapters/databricks/__init__.py:1-38"
  - "src/py/vertebra/db/adapters/db2/driver.py:488-510"
files:
  - src/py/vertebra/db/adapters/databricks/pipeline.py
  - src/py/vertebra/db/adapters/databricks/driver.py
  - src/py/vertebra/db/adapters/databricks/__init__.py
tests:
  - src/py/tests/unit/db/adapters/databricks/test_driver.py
estimated_loc: 215
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 15243f604
sources:
  - id: dbx-driver
    resource: repo:src/py/vertebra/db/adapters/databricks/driver.py::SyncDatabricksDriver
    title: "Databricks sync and async Python drivers"
  - id: db2-arrow-load
    resource: repo:src/py/vertebra/db/adapters/db2/driver.py::SyncDB2Driver.load_from_arrow
    title: "Reference Arrow bulk ingestion via table extraction and batched writes"
tags:
  - databricks
  - pipeline
  - arrow
completed_at: 2026-12-16T02:05:36Z
blocked_reason: null
---

# Task ch05:t18 — Implement Databricks pipeline() and load_from_arrow (#480)

## Objective & Scope Boundary

Implement `SyncDatabricksPipeline` and `AsyncDatabricksPipeline` in `src/py/vertebra/db/adapters/databricks/pipeline.py`, expose `pipeline()` and `load_from_arrow()` on `SyncDatabricksDriver` and `AsyncDatabricksDriver` (`databricks/driver.py`), and export both pipeline classes via `databricks/__init__.py`[^dbx-driver][^db2-arrow-load]. Covers GitHub issue `#480`.

## Bounded Read Manifest

- `src/py/vertebra/db/adapters/databricks/driver.py:350-515` (`SyncDatabricksDriver`) and `780-945` (`AsyncDatabricksDriver`)
- `src/py/vertebra/db/adapters/databricks/__init__.py:1-38` (lazy exports)
- `src/py/vertebra/db/adapters/db2/driver.py:488-510` (Arrow input coercion + identifier validation pattern)

## Contracts & Edge Cases

- Implement `_DatabricksPipelineBase`, `SyncDatabricksPipeline`, and `AsyncDatabricksPipeline` supporting `execute(sql, parameters=None)`, `select(sql, parameters=None, *, schema_type=None)`, `results()`, `__enter__`/`__exit__`, and `__aenter__`/`__aexit__` (`transaction: bool = False` by default; when `transaction=True` is passed, delegate to `driver.begin()`/`commit()`/`rollback()`, propagating `NotSupportedError` cleanly in stateless REST mode).
- Implement `SyncDatabricksDriver.load_from_arrow(table_name, data, *, columns=None, catalog=None, schema=None, staging_uri=None, batch_size=1000, **kwargs)` and `AsyncDatabricksDriver.load_from_arrow(...)`:
  - Validate `table_name` and column identifiers via `validate_identifier` before emitting SQL.
  - Accept `ArrowCursor`, PyArrow `Table`/`RecordBatch`/`RecordBatchReader`, Polars `DataFrame`, Arrow IPC bytes, or sequences of dict/tuple rows (returning `0` cleanly for empty sources).
  - When `staging_uri` / staging storage is provided, stage Parquet/Arrow to the target URI and issue `COPY INTO <table> FROM '<uri>' FILEFORMAT = PARQUET` (or `FORMAT_OPTIONS`); otherwise execute chunked parameterized `INSERT INTO <table> (<cols>) VALUES (...)` batches via `execute_many` / `execute`, returning total ingested row count.

## Test Matrix

- Extend `src/py/tests/unit/db/adapters/databricks/test_driver.py` with `@pytest.mark.parametrize("mode", ["sync", "async"])` tests verifying:
  - `pipeline()` queues and returns ordered `execute` + `select` results, handles empty pipelines, and clears operations on failure.
  - `load_from_arrow` ingests `ArrowCursor`, PyArrow tables, and row sequences (including empty inputs returning `0`, identifier validation errors, and `COPY INTO` staging path).

## Verification

```bash
make databricks-test
```

## Acceptance Criteria

- Issue `#480` criteria pass: `SyncDatabricksDriver` and `AsyncDatabricksDriver` support `pipeline()` and `load_from_arrow`.
- `make databricks-test` (Rust tests, `_databricks` stubtest, and Python unit tests) passes with zero errors.
