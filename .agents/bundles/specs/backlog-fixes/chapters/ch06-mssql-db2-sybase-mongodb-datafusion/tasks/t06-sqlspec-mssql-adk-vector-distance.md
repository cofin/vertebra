---
type: Task
id: "ch06:t06"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "SQLSpec MSSQL 2025 VECTOR(N) and VECTOR_DISTANCE ADK memory (#474)"
description: "Support SQL Server 2025 VECTOR(N) embedding storage and VECTOR_DISTANCE('cosine', ...) ranking in MSSQLSyncADKMemoryStore and MSSQLAsyncADKMemoryStore."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t05"
read_set:
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:35-65"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:57-247"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:249-382"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
estimated_loc: 180
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: sqlspec-mssql-memory
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py::_MSSQLADKMemorySQLMixin"
    title: "SQLSpec MSSQL ADK memory store"
tags:
  - mssql
  - sqlspec
  - vectors
  - adk
completed_at: 2026-12-16T19:49:52Z
blocked_reason: null
---

# Task ch06:t06 — SQLSpec MSSQL 2025 VECTOR(N) and VECTOR_DISTANCE ADK memory (#474)

## Objective & Scope Boundary

Enable SQL Server 2025 `VECTOR(N)` embedding column DDL, insert encoding, and `VECTOR_DISTANCE('cosine', ...)` similarity search in `MSSQLSyncADKMemoryStore` and `MSSQLAsyncADKMemoryStore`[^sqlspec-mssql-memory]. Completes GitHub issue `#474`.

## Bounded Read Manifest

- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py:35-65` (`MSSQL_ADK_EXTENSION_OPTIONS`, `resolve_json_init`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:57-247` (`_MSSQLADKMemorySQLMixin`)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py:249-382` (`MSSQLSyncADKMemoryStore`, `MSSQLAsyncADKMemoryStore`)

## Contracts & Edge Cases

- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py`:
  - Add `"vector_dimensions"` and `"vector_distance_type"` (accepting `"cosine"`, `"euclidean"`, `"dot"`) to `MSSQL_ADK_EXTENSION_OPTIONS`, plus `resolve_vector_config(config: Any) -> tuple[int | None, str]` validating positive integer `vector_dimensions` (rejecting booleans or `<= 0` or `> 1998` with `ImproperConfigurationError`).
- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py`:
  - Add `"_vector_dimensions"` and `"_vector_distance_type"` to `__slots__` on both `MSSQLSyncADKMemoryStore` and `MSSQLAsyncADKMemoryStore` (`__slots__ = ("_json_column_type", "_native_json", "_vector_dimensions", "_vector_distance_type")`), and store `_vector_dimensions: int | None` and `_vector_distance_type: str` in `_init_common`.
  - When `_vector_dimensions` is configured, include `embedding VECTOR({n}) NULL` in `_build_memory_table_ddl()` and serialize `entry.get("embedding")` via `mssql_vector_literal` (`CAST(? AS VECTOR({n}))` or `NULL`) in `_build_memory_insert_statement`.
  - When `search_entries(..., embedding=...)` is called:
    - If `_vector_dimensions is None`, preserve `ImproperConfigurationError("Vector embeddings are not configured ...")`.
    - Validate `len(embedding) == self._vector_dimensions`, serialize via `mssql_vector_literal`, and build `SELECT TOP (?) ... ORDER BY VECTOR_DISTANCE('{metric}', embedding, CAST(? AS VECTOR({n}))) ASC, timestamp DESC` using `mssql_vector_distance_sql`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py` with `@pytest.mark.parametrize("is_async_mode", [False, True])` tests verifying:
  - `MSSQLSyncADKMemoryStore` and `MSSQLAsyncADKMemoryStore` emit `VECTOR(N)` DDL and `CAST(? AS VECTOR(N))` insert binds when `vector_dimensions` is configured.
  - `search_entries(..., embedding=[...])` emits `VECTOR_DISTANCE('cosine', ...)` SQL with exact bind count, rejects mismatched vector dimensions, and rejects `embedding` when `vector_dimensions` is unset.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/_common.py src/py/vertebra/extensions/sqlspec/adapters/mssql/adk/memory.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -q --tb=short
```

## Acceptance Criteria

- SQL Server 2025 `VECTOR(N)` and `VECTOR_DISTANCE` work across both sync and async ADK memory stores.
- Dimension mismatches and unconfigured vector searches fail with `ImproperConfigurationError`.
- `ruff`, `mypy`, and `test_mssql.py` pass cleanly.

## Notes & Discoveries

- `sqlspec.extensions.adk.memory.store._ADKMemoryStoreCommon` pre-declares `_vector_dimensions: int` in its `__slots__` (defaulting to `768`). To preserve the `("_json_column_type", "_native_json", "_vector_dimensions", "_vector_distance_type")` `__slots__` contract on `MSSQLSyncADKMemoryStore` and `MSSQLAsyncADKMemoryStore` without triggering mypy base-class attribute invariance errors on `_MSSQLADKMemorySQLMixin`, `_init_common` writes `int | None` via `cast("Any", self)._vector_dimensions` and `_configured_vector_dimensions()` reads it via `getattr(self, "_vector_dimensions", None)`.
- Verified against `_MSSQLADKScriptedConn` and `_MSSQLADKAsyncScriptedConn` doubles; live SQL Server 2025 `VECTOR(N)` execution was not run in this unit suite, and `search_entries` continues projecting the 12 core columns (returning `"embedding": None` on decoded `StoredMemory` rows).
