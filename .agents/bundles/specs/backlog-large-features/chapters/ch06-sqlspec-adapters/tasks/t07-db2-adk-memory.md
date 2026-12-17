---
type: Task
id: "ch06:t07"
chapter_id: ch06-sqlspec-adapters
title: "Issue #409 (part 7): Implement Db2 ADK memory stores"
description: "Create adapters/db2/adk/memory.py implementing DB2SyncADKMemoryStore and DB2AsyncADKMemoryStore over _ADKMemoryStoreCore and wire exports in adk/__init__.py."
worksheet_format: full
status: complete
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t06"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80"
  - "src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py:1-80"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/memory.py
  - src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py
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
  - db2
  - adk
  - memory
---

## Objective & Scope Boundary

Create `src/py/vertebra/extensions/sqlspec/adapters/db2/adk/memory.py` implementing `DB2SyncADKMemoryStore` and `DB2AsyncADKMemoryStore`, re-export them from `adapters/db2/adk/__init__.py`, and test them in `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` for `#409`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adk/memory.py:36-90` — `_ADKMemoryStoreCore` abstract SQL hooks and retention helpers.
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:1-80` — `_MSSQLADKMemorySQLMixin` pattern.
- `src/py/vertebra/extensions/sqlspec/adapters/db2/adk/_common.py:1-80` — `DB2_ADK_DIALECT` and codec helpers.

## Symbol & Signature Contracts

- **`_DB2ADKMemorySQLMixin(_ADKMemoryStoreCore)`**:
  - `adapter_name = "vertebra_db2"`, `_adk_dialect = DB2_ADK_DIALECT`, `_max_table_name_parts = 2`.
  - `_build_memory_table_ddl()` producing Db2 `CREATE TABLE` with `VARCHAR(128)`, `CLOB(1M)` content/metadata, `TIMESTAMP` timestamps, and index specs on `(app_name, user_id)` and `(inserted_at)`.
  - `_build_insert_sql_and_params(entry, owner_id)` and `_build_search_sql_and_params(query, app_name, user_id, limit, scope_filter, embedding)` using `LIKE ... ESCAPE '\'` (`escape_like_pattern`), `OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY`, and optional in-Python cosine similarity reranking via `item_embedding` when embeddings are provided.
- **`DB2SyncADKMemoryStore(_DB2ADKMemorySQLMixin, AdapterSyncADKMemoryStore)`** and **`DB2AsyncADKMemoryStore(_DB2ADKMemorySQLMixin, AdapterAsyncADKMemoryStore)`** (unsubscripted bases; type `config: "DB2SyncConfig"` / `config: "DB2AsyncConfig"` in `__init__`).

## Edge Cases & Error Semantics

- Return empty results cleanly when the memory table does not exist (`returns_when_table_missing` / `is_db2_table_missing`).
- Raise `RuntimeError("Memory store is disabled")` via `_ensure_enabled()` when `enabled=False`.

## Public-Seam Test Blueprint

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py` verifying sync and async `DB2SyncADKMemoryStore` / `DB2AsyncADKMemoryStore` table creation, `insert_memory_entries`, `search_entries` (`scope_filter="all"|"user"|"app"`), retention deletion, and missing-table resilience.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/db2/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync ruff format --check src/py/vertebra/extensions/sqlspec/adapters/db2/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/db2/adk/memory.py src/py/vertebra/extensions/sqlspec/adapters/db2/adk/__init__.py src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_db2_adk_events.py -q --tb=short
```

## Acceptance Criteria

- [x] `DB2SyncADKMemoryStore` and `DB2AsyncADKMemoryStore` insert, search, and prune memory records cleanly across sync and async drivers.
- [x] `ruff`, `mypy`, and `test_db2_adk_events.py` pass with zero errors.

## Notes & Discoveries

None yet.
