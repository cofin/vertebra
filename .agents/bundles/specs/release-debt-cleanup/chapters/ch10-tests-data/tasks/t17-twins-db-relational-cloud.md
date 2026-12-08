---
type: Task
id: "ch10-tests-data:t17"
chapter_id: ch10-tests-data
title: "Parametrize relational and cloud db twin tests"
description: "Merge sync and async twin tests in MySQL, MSSQL, OLAP, SQLite, DuckDB, DB-API, BigQuery, Spanner, and Oracle db test files."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t11"
  - "ch10-tests-data:t13"
  - "ch10-tests-data:t14"
  - "ch10-tests-data:t16"
read_set:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
estimated_loc: 1400
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 249b86d1
last_reviewed_commit: bc69d87d
verification_evidence: "Relational and cloud db sync/async twins parametrized (-1598 lines, 42 pairs); 1901 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 249b86d1
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
tags:
  - tests
  - database
  - parametrize
---

# Parametrize relational and cloud db twin tests

## Objective & Scope Boundary

Merge sync and async twin tests across the relational and cloud db test files (MySQL, MSSQL, enterprise OLAP, SQLite, DuckDB, DB-API, BigQuery, Spanner, and Oracle)[^scout]. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- All 11 db test files listed in `files:`
- Chapter spec section 2.2 twin rules[^chapter-spec]

## Contracts & Edge Cases

- Merge each `test_sync_<x>`/`test_async_<x>` pair into one `@pytest.mark.anyio` test `test_<x>` parametrized over `mode` when the bodies differ only in `await`, `async with`/`with`, and the sync or async class.
- Pick the class from a two-entry mapping keyed by `mode` and pass each call result through `tests.unit.db._doubles.settle(mode, ...)`.
- When a pair differs in `with` against `async with`, wrap the sync manager in a local `asynccontextmanager` adapter; skip the merge if the adapter is longer than the duplicated body.
- Keep pairs separate when their assertions differ.
- Find candidates with `grep -nE '^(async )?def test_(a)?sync_' <file>`.
- Merge per-engine copies inside `test_enterprise_olap_drivers.py` with an engine parameter when only the driver class and placeholder differ.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Same cases | Merged tests | Case count equals the old pair count times their parametrizations. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_sqlite_driver.py src/py/tests/unit/db/test_duckdb_driver.py src/py/tests/unit/db/test_dbapi_standalone.py src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_oracle_context_notify_and_queues.py -q --tb=short -n auto
```

## Acceptance Criteria

- No mergeable sync/async twin pair remains in the 11 listed files.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
