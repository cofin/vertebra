---
type: Task
id: "ch06:t31"
chapter_id: ch06-sqlspec-adapters
title: "Issue #414 (part 7): Implement DataFusion ADK memory stores"
description: "Create adapters/datafusion/adk/memory.py implementing DataFusionSyncADKMemoryStore and DataFusionAsyncADKMemoryStore over _ADKMemoryStoreCore and wire exports in adk/__init__.py."
worksheet_format: full
status: complete
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t30"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py:1-60"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py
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
  - datafusion
  - adk
  - memory
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/memory.py` implementing `DataFusionSyncADKMemoryStore` and `DataFusionAsyncADKMemoryStore`, export them in `adapters/datafusion/adk/__init__.py`, and test them in `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` for `#414`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90` — `_ADKMemoryStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80` — `_MSSQLADKMemorySQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/_common.py:1-60` — `DATAFUSION_ADK_DIALECT` and DDL helpers.

## Symbol & Signature Contracts

- **`_DataFusionADKMemorySQLMixin(_ADKMemoryStoreCore)`**:
  - `adapter_name = "vertebra_datafusion"`, `_adk_dialect = DATAFUSION_ADK_DIALECT`, `_max_table_name_parts = 2`, `_commit_after_write: ClassVar[bool] = False` (DataFusion drivers do not support `commit()`).
  - `_build_memory_table_ddl()` generating DataFusion `CREATE TABLE IF NOT EXISTS` (`VARCHAR`, `TIMESTAMP`, zero `CREATE INDEX` statements).
  - `_build_insert_sql_and_params` and `_build_search_sql_and_params` using `$1..$n` binds, `LOWER(content) LIKE $n`, `LIMIT $n`, and in-Python cosine similarity reranking via `item_embedding` when embeddings are provided.
- **`DataFusionSyncADKMemoryStore(_DataFusionADKMemorySQLMixin, AdapterSyncADKMemoryStore)`** and **`DataFusionAsyncADKMemoryStore(_DataFusionADKMemorySQLMixin, AdapterAsyncADKMemoryStore)`** (unsubscripted bases; type `config: "DataFusionSyncConfig"` / `config: "DataFusionAsyncConfig"` in `__init__`).

## Edge Cases & Error Semantics

- Return empty results cleanly when the memory table does not exist (`is_datafusion_table_missing`).
- Reject calls when `enabled=False` via `_ensure_enabled()`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py` verifying sync and async `DataFusionSyncADKMemoryStore`/`DataFusionAsyncADKMemoryStore` DDL, `insert_memory_entries`, `search_entries`, retention deletion, and missing-table handling.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/datafusion/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_datafusion_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DataFusionSyncADKMemoryStore` and `DataFusionAsyncADKMemoryStore` support insert, search, and retention pruning across sync and async drivers.
- [x] `ruff`, `mypy`, and `test_datafusion_adk_events.py` pass with zero errors.

## Notes & Discoveries

- Embeddings are stored as serialized JSON float lists in `VARCHAR` and reranked in Python via cosine similarity using `item_embedding`.
