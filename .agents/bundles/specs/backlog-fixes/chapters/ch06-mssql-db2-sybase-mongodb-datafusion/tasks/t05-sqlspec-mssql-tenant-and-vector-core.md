---
type: Task
id: "ch06:t05"
chapter_id: ch06-mssql-db2-sybase-mongodb-datafusion
title: "SQLSpec MSSQL SESSION_CONTEXT tenant enforcement and vector helpers (#474)"
description: "Implement sp_set_session_context tenant enforcement (apply_tenant_predicate) on MSSQLSyncDriver/MSSQLAsyncDriver and SQL Server 2025 VECTOR_DISTANCE helpers in mssql/core.py."
worksheet_format: compact
status: draft
state: completed
priority: medium
verification_strategy: behavior_tdd
depends_on:
  - "ch06:t04"
read_set:
  - "src/py/vertebra/db/rls.py:21-66"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py:165-170"
  - "src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py:281-285"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:300-325"
  - "src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:24-157"
files:
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
estimated_loc: 160
plan_revision: 1
plan_commit: "468b320"
state_revision: 1
claimed_by: null
claimed_at: null
commit: b663cba5b
sources:
  - id: sqlspec-mssql-driver
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py::MSSQLSyncDriver"
    title: "SQLSpec MSSQL sync and async drivers"
  - id: sqlspec-mssql-core
    resource: "repo:src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py::build_connection_config"
    title: "SQLSpec MSSQL core helpers"
tags:
  - mssql
  - sqlspec
  - tenancy
  - vectors
completed_at: 2026-12-16T19:41:29Z
blocked_reason: null
---

# Task ch06:t05 — SQLSpec MSSQL SESSION_CONTEXT tenant enforcement and vector helpers (#474)

## Objective & Scope Boundary

Add `sp_set_session_context` / `SESSION_CONTEXT` tenant predicate enforcement to `MSSQLSyncDriver` and `MSSQLAsyncDriver`[^sqlspec-mssql-driver] and add SQL Server 2025 `VECTOR` literal/distance helpers to `vertebra.extensions.sqlspec.adapters.mssql.core`[^sqlspec-mssql-core]. Covers the driver and core helpers portion of GitHub issue `#474`.

## Bounded Read Manifest

- `src/py/vertebra/db/rls.py:21-66` (`TenantScopeConfig`, `TenantPredicate`)
- `src/py/vertebra/extensions/sqlspec/adapters/postgres/driver.py:165-170`, `281-285` (`apply_tenant_predicate` pattern)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py:300-325` (`cosine_similarity`, exports)
- `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py:24-157` (`MSSQLSyncDriver`, `MSSQLAsyncDriver`)

## Contracts & Edge Cases

- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py`:
  - Add `build_session_context_sql(tenant_value: str, config: TenantScopeConfig, *, read_only: bool = True) -> tuple[str, tuple[str, str, int]]` returning `("EXEC sys.sp_set_session_context @key = ?, @value = ?, @read_only = ?", (config.setting_name, tenant_value, 1 if read_only else 0))` after validating `config.setting_name` (non-empty, `<= 128` chars, no NUL bytes).
  - Add `build_tenant_predicate_sql(predicate: TenantPredicate, *, placeholder: str = "?") -> str` returning `predicate.to_sql_fragment(placeholder=placeholder)` (or `SESSION_CONTEXT` equality when configured).
  - Add `mssql_vector_literal(embedding: Sequence[float]) -> str` validating finite numeric floats (rejecting empty/NaN/Inf with `ImproperConfigurationError`) and formatting a JSON array literal string `"[v1,v2,...]"` suitable for `CAST(? AS VECTOR(N))`, plus `mssql_vector_distance_sql(column: str, placeholder: str = "?", *, metric: Literal["cosine", "euclidean", "dot"] = "cosine", dimensions: int | None = None) -> str` emitting `VECTOR_DISTANCE('cosine', <col>, CAST(<placeholder> AS VECTOR(N)))` (or `VECTOR_DISTANCE('cosine', <col>, CAST(<placeholder> AS VECTOR))` when `dimensions is None`).
- In `src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py`:
  - Implement `apply_tenant_predicate(self, predicate: TenantPredicate) -> str` on `MSSQLSyncDriver` and `async def apply_tenant_predicate(self, predicate: TenantPredicate) -> str` on `MSSQLAsyncDriver`, executing `build_session_context_sql(str(predicate.tenant_value), predicate.config)` on `self.connection` and returning `build_tenant_predicate_sql(predicate)`.

## Test Matrix

- Extend `src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py` with `@pytest.mark.parametrize("is_async_mode", [False, True])` tests verifying:
  - `MSSQLSyncDriver.apply_tenant_predicate` and `MSSQLAsyncDriver.apply_tenant_predicate` execute `sp_set_session_context` with `@key`, `@value`, and `@read_only` binds and return the validated T-SQL predicate string.
  - `mssql_vector_literal` and `mssql_vector_distance_sql` encode finite float vectors, reject empty/NaN/Inf vectors and invalid distance metrics, and emit `VECTOR_DISTANCE(...)` SQL cleanly.

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync mypy src/py/vertebra/extensions/sqlspec/adapters/mssql/core.py src/py/vertebra/extensions/sqlspec/adapters/mssql/driver.py src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py && uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py -k "tenant or vector" -q --tb=short
```

## Acceptance Criteria

- Sync and async SQLSpec MSSQL drivers enforce tenant session context via `sp_set_session_context`.
- `mssql_vector_literal` and `mssql_vector_distance_sql` generate valid SQL Server 2025 `VECTOR_DISTANCE` SQL.
- `ruff`, `mypy`, and targeted `test_mssql.py` tests pass.
