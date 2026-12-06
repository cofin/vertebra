---
type: Task
id: "ch05-sqlspec:t22"
chapter_id: ch05-sqlspec
title: "Audit engine modules: SQLite, DuckDB, BigQuery, Spanner"
description: "Line-by-line R1-R4 audit of driver.py, core.py, events.py, and data_dictionary.py for SQLite, DuckDB, BigQuery, Spanner."
worksheet_format: compact
status: stable
state: pending
priority: P3
verification_strategy: characterization
depends_on:
  - "ch05-sqlspec:t12"
  - "ch05-sqlspec:t19"
read_set:
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py
files:
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/sqlite/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/duckdb/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/bigquery/data_dictionary.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/driver.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/events.py
  - src/py/vertebra/extensions/sqlspec/adapters/spanner/data_dictionary.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/db/test_oracle_adapter.py
estimated_loc: 300
plan_revision: 1
plan_commit: 83450587
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: null
last_verified_commit: null
last_reviewed_commit: null
verification_evidence: null
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-06T02:10:00Z"
commit: null
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root spec: requirements, classification, and Owner Approval Register"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md
    title: "Scout audit: SQLSpec Extension"
  - id: spanner-core
    resource: src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py
    title: "SQLSpec Spanner core helpers and FarmHash copy"
tags:
  - sqlspec
  - cleanup
  - audit
  - over-check
---

# Audit engine modules: SQLite, DuckDB, BigQuery, Spanner

## Objective & Scope Boundary

Cover the scout's evidence limit on per-engine modules for SQLite, DuckDB, BigQuery, Spanner [^scout]. Class: `equivalent` for each cut. Requirements: R1-R5.

## Bounded Read Manifest

- The 16 files in `files`, in full.

## Contracts & Edge Cases

- Look for: `isinstance`/`hasattr`/`getattr` with default/`callable`/`inspect.isawaitable` on values our code or stubs type (R1); `except Exception` or `suppress(Exception)` around our own code (R2); copies of helpers that already exist in `_adk.py`, `_driver.py`, `_leases.py`, or `vertebra/db` (R3); symbols with no caller after a repo-wide `git grep -n -F` plus `__all__`, docs, and config checks (R4).
- Limit: the chapter keep list. Optional third-party imports, user callbacks, and `except BaseException` rollback blocks stay.
- A symbol that appears in docs or a knowledge chapter is public. Do not cut it; list it under Root Spec Issues for a new register row.
- Record each cut and each keep decision in `planner-notes.md` under the task id.
- Driver row paths are per query. Changes there are removals only; run `make bench-micro` before and after.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Engine behavior | Listed test files | Same pass count as before |
| Exception mapping | `map_*_exception` on each native error type | Same SQLSpec exception type |

## Verification

```bash
uv run --no-sync ruff check src/py/vertebra/extensions/sqlspec && uv run --no-sync pyright src/py/vertebra/extensions/sqlspec
uv run --no-sync pytest \
  src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py \
  src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py \
  src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery.py \
  src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner.py \
  src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py \
  src/py/tests/unit/db/test_oracle_adapter.py \
  -q --tb=short
```

Run `make bench-micro` before the first edit and after the last; compare with `make bench-check`. This is outside the 60-second check.

## Acceptance Criteria

- No function in the 16 files exceeds 80 lines, or `planner-notes.md` records the keep reason.
- The Verification commands pass. Pass counts match the pre-task run, minus tests deleted on purpose.

Provenance: [^root-spec], [^spanner-core].

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root spec: requirements, classification, and Owner Approval Register.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-sqlspec.md` — Scout audit: SQLSpec Extension.
[^spanner-core]: `src/py/vertebra/extensions/sqlspec/adapters/spanner/core.py` — SQLSpec Spanner core helpers and FarmHash copy.
