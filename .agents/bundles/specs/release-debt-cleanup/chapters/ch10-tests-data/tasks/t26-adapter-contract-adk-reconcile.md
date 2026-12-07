---
type: Task
id: "ch10-tests-data:t26"
chapter_id: ch10-tests-data
title: "Share SQLSpec ADK store and reconcile contracts"
description: "Replace per-engine ADK store resolution and reconcile hook copies with engine-parametrized tests."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t02"
  - "ch10-tests-data:t25"
read_set:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
tests:
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 67ee7939
last_reviewed_commit: bc69d87d
verification_evidence: "Shared 8-engine SQLSpec ADK store and reconcile hook contracts; 573 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 67ee7939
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
  - sqlspec
  - parametrize
---

# Share SQLSpec ADK store and reconcile contracts

## Objective & Scope Boundary

Move ADK store resolution and reconcile hook tests into `test_adapter_contract.py` as engine-parametrized tests. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py`
- `src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Concerns: ADK store resolution through the config, and reconcile hooks on the events Litestar store.
- Use the case table from `t25`. Add the ADK store class and reconcile hook names per engine.
- The MSSQL and DuckDB reconcile tests that sit after the DuckDB ADK block join the shared test.
- Subprocess lazy-import tests stay; they guard the import-time budget.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Every engine | ADK and reconcile contract x 8 engines | Pass or skip with a dependency reason. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py src/py/tests/unit/extensions/test_sqlspec_bigquery.py src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py src/py/tests/unit/extensions/test_sqlspec_spanner.py src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py -q --tb=short -n auto
```

## Acceptance Criteria

- ADK store resolution and reconcile hooks each have one engine-parametrized test.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
