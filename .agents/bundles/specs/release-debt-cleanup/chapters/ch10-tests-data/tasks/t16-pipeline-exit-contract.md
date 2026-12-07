---
type: Task
id: "ch10-tests-data:t16"
chapter_id: ch10-tests-data
title: "Share one pipeline exit contract across engines"
description: "Replace twelve per-engine pipeline exit tests with one scenario module and six thin engine tests."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t09"
  - "ch10-tests-data:t13"
read_set:
  - src/py/tests/unit/db/_pipeline_contract.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/_pipeline_contract.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_sqlite_driver.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_sqlite_driver.py
estimated_loc: 600
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: fbc0d59b
last_reviewed_commit: bc69d87d
verification_evidence: "Shared db/_pipeline_contract.py across 6 engines; 60 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: fbc0d59b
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

# Share one pipeline exit contract across engines

## Objective & Scope Boundary

Write the five pipeline exit scenarios once and run them against each engine in both modes. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/_pipeline_contract.py`
- `src/py/tests/unit/db/test_mysql_driver.py`
- `src/py/tests/unit/db/test_mssql_driver.py`
- `src/py/tests/unit/db/test_enterprise_olap_drivers.py`
- `src/py/tests/unit/db/test_oracle_adapter.py`
- `src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py`
- `src/py/tests/unit/db/test_sqlite_driver.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Create `_pipeline_contract.py` with `PIPELINE_EXIT_SCENARIOS = ("auto_flush", "tail_flush", "caller_tx_rollback", "exception_discard", "caller_tx_exception")`, a frozen `PipelineSql` struct (`create`, `insert`, `select`), `run_sync_pipeline_exit(driver, scenario, sql)`, and `async run_async_pipeline_exit(driver, scenario, sql)`.
- Each engine keeps one `@pytest.mark.anyio` test `test_<engine>_pipeline_exit_contract(mode, scenario)` parametrized over `("sync", "async")` and the scenarios. It builds the engine driver and its `PipelineSql`, then calls the matching runner.
- Replaced tests: `test_{sync,async}_mysql_pipeline_exit_contract`, `test_{sync,async}_mssql_pipeline_exit_contract`, `test_{sync,async}_duckdb_pipeline_exit_contract`, `test_{sync,async}_oracle_pipeline_exit_contract`, `test_{sync,async}_postgres_pipeline_exit_contract`, and `test_{sync,async}_sqlite_pipeline_exit_contract`.
- Table names drop the `pipe_r114` label and become `pipeline_exit`. Docstrings drop `R1.14`.
- An engine whose scenario body differs keeps that scenario local and names the difference in the test id.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Every engine and mode | 6 engines x 2 modes x 5 scenarios | 60 cases pass. |
| Copies removed | `git grep -n 'def test_sync_.*pipeline_exit_contract' src/py/tests/unit/db` | No hits. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py src/py/tests/unit/db/test_oracle_adapter.py src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py src/py/tests/unit/db/test_sqlite_driver.py -k pipeline_exit -q --tb=short -n auto
```

## Acceptance Criteria

- The scenario logic exists once.
- Every engine runs every scenario in both modes.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
