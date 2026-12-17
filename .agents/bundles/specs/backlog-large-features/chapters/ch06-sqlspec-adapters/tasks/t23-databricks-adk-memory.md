---
type: Task
id: "ch06:t23"
chapter_id: ch06-sqlspec-adapters
title: "Issue #413 (part 7): Implement Databricks ADK memory stores"
description: "Create adapters/databricks/adk/memory.py implementing DatabricksSyncADKMemoryStore and DatabricksAsyncADKMemoryStore over _ADKMemoryStoreCore and wire exports in adk/__init__.py."
worksheet_format: full
status: complete
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t22"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py:1-60"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py
estimated_loc: 205
plan_revision: 2
plan_commit: "64b3c27"
state_revision: 1
claimed_by: null
claimed_at: null
commit: 9262f376a
sources:
  - id: adk-memory-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adk/memory.py::_ADKMemoryStoreCore"
    title: "Shared ADK memory store core"
  - id: mssql-adk-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py::_MSSQLADKMemorySQLMixin"
    title: "Reference ADK memory store implementation"
tags:
  - sqlspec
  - databricks
  - adk
  - memory
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/memory.py` implementing `DatabricksSyncADKMemoryStore` and `DatabricksAsyncADKMemoryStore`, export them in `adapters/databricks/adk/__init__.py`, and test them in `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` for `#413`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90` — `_ADKMemoryStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80` — `_MSSQLADKMemorySQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/_common.py:1-60` — `DATABRICKS_ADK_DIALECT` and DDL helpers.

## Symbol & Signature Contracts

- **`_DatabricksADKMemorySQLMixin(_ADKMemoryStoreCore)`**:
  - `adapter_name = "vertebra_databricks"`, `_adk_dialect = DATABRICKS_ADK_DIALECT`, `_max_table_name_parts = 3`.
  - `_build_memory_table_ddl()` generating Delta Lake `CREATE TABLE IF NOT EXISTS` (`STRING` content/metadata/embeddings JSON, `TIMESTAMP`, zero `CREATE INDEX` statements).
  - `_build_insert_sql_and_params` and `_build_search_sql_and_params` using `LOWER(content) LIKE ? ESCAPE '\'` (`escape_like_pattern`), `LIMIT ?`, and in-Python cosine similarity reranking via `item_embedding` when embeddings are provided.
- **`DatabricksSyncADKMemoryStore(_DatabricksADKMemorySQLMixin, AdapterSyncADKMemoryStore)`** and **`DatabricksAsyncADKMemoryStore(_DatabricksADKMemorySQLMixin, AdapterAsyncADKMemoryStore)`** (unsubscripted bases; type `config: "DatabricksSyncConfig"` / `config: "DatabricksAsyncConfig"` in `__init__`).

## Edge Cases & Error Semantics

- Return empty results cleanly when the Delta table is missing (`is_databricks_table_missing`).
- Reject calls when `enabled=False` via `_ensure_enabled()`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py` verifying sync and async `DatabricksSyncADKMemoryStore`/`DatabricksAsyncADKMemoryStore` DDL, `insert_memory_entries`, `search_entries`, retention deletion, and missing-table handling.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/databricks/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_databricks_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DatabricksSyncADKMemoryStore` and `DatabricksAsyncADKMemoryStore` support insert, search, and retention pruning across sync and async drivers.
- [x] `ruff`, `mypy`, and `test_databricks_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
