---
type: Task
id: "ch06:t15"
chapter_id: ch06-sqlspec-adapters
title: "Issue #411 (part 7): Implement Sybase ADK memory stores"
description: "Create adapters/sybase/adk/memory.py implementing SybaseSyncADKMemoryStore and SybaseAsyncADKMemoryStore over _ADKMemoryStoreCore and wire exports in adk/__init__.py."
worksheet_format: full
status: complete
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t14"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py:1-80"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py
estimated_loc: 210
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
  - sybase
  - adk
  - memory
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/memory.py` implementing `SybaseSyncADKMemoryStore` and `SybaseAsyncADKMemoryStore`, re-export them from `adapters/sybase/adk/__init__.py`, and test them in `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` for `#411`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90` — `_ADKMemoryStoreCore` SQL hooks.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80` — `_MSSQLADKMemorySQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/_common.py:1-80` — `SYBASE_ADK_DIALECT` and DDL helpers.

## Symbol & Signature Contracts

- **`_SybaseADKMemorySQLMixin(_ADKMemoryStoreCore)`**:
  - `adapter_name = "vertebra_sybase"`, `_adk_dialect = SYBASE_ADK_DIALECT`, `_max_table_name_parts = 2`.
  - `_build_memory_table_ddl()` generating Sybase ASE `CREATE TABLE` with `TEXT` content/metadata, `BIGDATETIME` timestamps, `IF OBJECT_ID(...) IS NULL EXECUTE(...)`, and index specs on `(app_name, user_id)` and `(inserted_at)`.
  - `_build_insert_sql_and_params` and `_build_search_sql_and_params` using `SELECT TOP <n>` and `LIKE ... ESCAPE '\'` plus in-Python cosine similarity scoring when `embedding` is provided.
- **`SybaseSyncADKMemoryStore(_SybaseADKMemorySQLMixin, AdapterSyncADKMemoryStore)`** and **`SybaseAsyncADKMemoryStore(_SybaseADKMemorySQLMixin, AdapterAsyncADKMemoryStore)`** (unsubscripted bases; type `config: "SybaseSyncConfig"` / `config: "SybaseAsyncConfig"` in `__init__`).

## Edge Cases & Error Semantics

- Return empty results cleanly when the memory table does not exist (`is_sybase_table_missing`).
- Reject calls when `enabled=False` via `_ensure_enabled()`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py` verifying sync and async `SybaseSyncADKMemoryStore`/`SybaseAsyncADKMemoryStore` DDL, `insert_memory_entries`, `search_entries`, retention cleanup, and missing-table handling.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/sybase/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_sybase_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `SybaseSyncADKMemoryStore` and `SybaseAsyncADKMemoryStore` support insert, keyword/vector search, and retention pruning across sync and async drivers.
- [x] `ruff`, `mypy`, and `test_sybase_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
