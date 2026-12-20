---
type: Task
id: "ch02:t03"
chapter_id: ch02-xdist-isolation-and-runners
title: "Replace hardcoded tables, procs, and AQ queues in integration DB suites"
description: "Migrate all 6 flagged integration/db test files to unique_table_name so live database tests run safely under pytest -n auto."
status: stable
state: completed
priority: high
verification_strategy: integration_acceptance
worksheet_format: compact
depends_on:
  - "ch02:t01"
read_set:
  - src/py/tests/integration/conftest.py
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/integration/db/test_oracle_native.py
  - src/py/tests/integration/db/test_mssql_native.py
  - src/py/tests/integration/db/test_mysql_native.py
  - src/py/tests/integration/db/test_db2_native.py
  - src/py/tests/integration/db/test_sybase_native.py
files:
  - src/py/tests/integration/db/test_driver_conformance.py
  - src/py/tests/integration/db/test_oracle_native.py
  - src/py/tests/integration/db/test_mssql_native.py
  - src/py/tests/integration/db/test_mysql_native.py
  - src/py/tests/integration/db/test_db2_native.py
  - src/py/tests/integration/db/test_sybase_native.py
tests:
  - src/py/tests/unit/db/test_integration_db_isolation_contract.py
estimated_loc: 380
plan_revision: 3
plan_commit: f9db7db3
commit: 4522ddd2
last_verified_at: "2026-12-20T01:10:00Z"
last_verified_commit: 4522ddd2
verification_evidence: "ruff check/format, pytest contract 20 passed, sqlite/duckdb conformance -n 2 72 passed, collect-only 705 passed"
claimed_by: null
claimed_at: null
generated:
  by: "flow/0.30.1"
  at: "2026-12-19T20:50:00Z"
verified:
  - by: agent:spec-reviewer
    at: "2026-12-19T21:35:00Z"
    commit: f9db7db3
sources:
  - id: int-conftest
    resource: repo:src/py/tests/integration/conftest.py
    title: "Integration unique_table_name fixture definition"
  - id: db-conformance
    resource: repo:src/py/tests/integration/db/test_driver_conformance.py
    title: "Cross-engine conformance suite with shared vtb_conformance_* tables"
  - id: oracle-native
    resource: repo:src/py/tests/integration/db/test_oracle_native.py
    title: "Oracle native suite with hardcoded tables and AQ queues"
  - id: mssql-native
    resource: repo:src/py/tests/integration/db/test_mssql_native.py
    title: "MSSQL native integration suite with vtb_live_* objects"
  - id: mysql-native
    resource: repo:src/py/tests/integration/db/test_mysql_native.py
    title: "MySQL native integration suite with vtb_live_* objects"
  - id: db2-native
    resource: repo:src/py/tests/integration/db/test_db2_native.py
    title: "Db2 native integration suite with vtb_live_* objects"
  - id: sybase-native
    resource: repo:src/py/tests/integration/db/test_sybase_native.py
    title: "Sybase native integration suite with vtb_live_* objects"
tags:
  - pytest
  - xdist
  - database
  - integration
  - isolation
---

# ch02:t03 — Replace hardcoded tables, procs, and AQ queues in integration DB suites

## Objective & Scope Boundary

Eliminate cross-worker DDL/DML collisions across all 6 flagged `src/py/tests/integration/db/` suites by deriving every table, view, index, stored procedure, and Oracle AQ queue name from `unique_table_name` (`ch02:t01`)[^int-conftest]. Ensure every provisioned object drops cleanly in `finally`.

Out of scope: `integration/extensions/` files (owned by `ch02:t04`) and `integration/conftest.py` (owned by `ch02:t01`).

## Bounded Read Manifest

- `src/py/tests/integration/conftest.py` — inspect `unique_table_name` signature and `max_len`/`uppercase` options[^int-conftest].
- `src/py/tests/integration/db/test_driver_conformance.py` — inspect `EngineConformanceSpec`, `_*_ITEMS_DDL` / `_*_TYPES_DDL` constants, `sync_sql_driver`, `async_sql_driver`, and every SQL query referencing `vtb_conformance_items` or `vtb_conformance_types`[^db-conformance].
- `src/py/tests/integration/db/test_oracle_native.py` — inspect hardcoded `vtb_ora_*` tables and `VTB_AQ_*` queue/queue-table identifiers[^oracle-native].
- `src/py/tests/integration/db/test_{mssql,mysql,db2,sybase}_native.py` — inspect all hardcoded `vtb_live_*` tables and stored procedures[^mssql-native][^mysql-native][^db2-native][^sybase-native].

## Contracts & Edge Cases

- **`test_driver_conformance.py`[^db-conformance]**:
  - Replace hardcoded table names in `_*_ITEMS_DDL` and `_*_TYPES_DDL` with `{table}` templates; add `items_table: str = "vtb_conformance_items"`, `types_table: str = "vtb_conformance_types"`, `render_items_ddl()`, and `render_types_ddl()` on `EngineConformanceSpec`.
  - In `sync_sql_driver` and `async_sql_driver`, inject `unique_table_name`, create per-test spec clones via `msgspec.structs.replace(spec, items_table=unique_table_name("ci", max_len=30), types_table=unique_table_name("ct", max_len=30))`, create tables, yield `(run_spec, driver)`, and drop both tables in `finally` (using engine-specific `DROP TABLE ... PURGE` for Oracle, `IF OBJECT_ID(...) IS NOT NULL DROP TABLE` for Sybase, `update_ddl` for Spanner).
  - Rewrite all conformance test queries to reference `spec.items_table` and `spec.types_table`.
- **`test_oracle_native.py`[^oracle-native]**:
  - Replace `vtb_ora_native_{vec,ret,pipe,pipe_async,tstz}`, `vtb_ora_sync_sc_uniq`, `vtb_ora_pool_reset_{dml,abandon,lock}`, `vtb_ora_async_pool_sc_dml`, and `vtb_ora_q_{jobs,leases,keys}` via `unique_table_name(..., max_len=30)`.
  - Replace `VTB_AQ_{NATIVE,LIVENESS}_{QT,Q}` via `unique_table_name(..., max_len=24, uppercase=True)` so Oracle AQ 24–30-char uppercase constraints stay satisfied, stopping/dropping queues and queue tables in `finally`.
- **`test_{mssql,mysql,db2,sybase}_native.py`[^mssql-native][^mysql-native][^db2-native][^sybase-native]**:
  - Replace every hardcoded `vtb_live_*` table, index, and stored procedure with `unique_table_name(..., max_len=30)` and drop created objects in `finally`.
- **Edge cases**:
  - `test_driver_conformance.py` teardown drops must suppress missing-table errors if creation failed midway so original test failures are never masked.
  - Keep `EngineConformanceSpec` frozen (`frozen=True, gc=False`) and preserve all existing assertions verbatim.

## Test Matrix

Add `src/py/tests/unit/db/test_integration_db_isolation_contract.py` covering:

| Scenario | Input / Setup | Expected Outcome |
|---|---|---|
| Hardcoded-name contract scan | Inspect all 6 `integration/db/` files | Zero hardcoded `vtb_conformance_items`, `vtb_conformance_types`, `vtb_ora_*`, `VTB_AQ_*`, or `vtb_live_*` DDL/DML literals |
| DDL template rendering | Render `render_items_ddl()` / `render_types_ddl()` for every `EngineConformanceSpec` | Every dialect DDL contains the injected unique table name and no legacy static name |
| Parallel embedded conformance | Run embedded `sqlite` and `duckdb` conformance cases under `-n 2` | Both workers pass concurrently using distinct `vtb_gw*` table names and drop them on teardown |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/integration/db src/py/tests/unit/db/test_integration_db_isolation_contract.py && uv run --no-sync pytest src/py/tests/unit/db/test_integration_db_isolation_contract.py -q --tb=short && uv run --no-sync pytest src/py/tests/integration/db/test_driver_conformance.py -k "sqlite or duckdb" -n 2 -q --tb=short
```

## Acceptance Criteria

- [ ] All 6 `integration/db/` files derive every table, stored procedure, and Oracle AQ queue name from `unique_table_name`.
- [ ] `sync_sql_driver` and `async_sql_driver` drop their per-test tables in `finally` across all dialects.
- [ ] `test_integration_db_isolation_contract.py` and parallel embedded SQLite/DuckDB conformance pass under `-n 2`.

[^int-conftest]: `src/py/tests/integration/conftest.py`
[^db-conformance]: `src/py/tests/integration/db/test_driver_conformance.py`
[^oracle-native]: `src/py/tests/integration/db/test_oracle_native.py`
[^mssql-native]: `src/py/tests/integration/db/test_mssql_native.py`
[^mysql-native]: `src/py/tests/integration/db/test_mysql_native.py`
[^db2-native]: `src/py/tests/integration/db/test_db2_native.py`
[^sybase-native]: `src/py/tests/integration/db/test_sybase_native.py`
