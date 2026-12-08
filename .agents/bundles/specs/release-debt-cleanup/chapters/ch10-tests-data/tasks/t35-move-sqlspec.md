---
type: Task
id: "ch10-tests-data:t35"
chapter_id: ch10-tests-data
title: "Split SQLSpec adapter and core test files"
description: "Split relational, cloud, Postgres, Oracle, dispatch, stacks, proxy, provider, ADK, reconcile, and config-generics SQLSpec suites into extensions/sqlspec/."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t34"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/sqlspec/adapters/__init__.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_sqlite.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mysql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_mssql.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_duckdb.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_adapter_contract.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - src/py/tests/unit/extensions/sqlspec/test_driver.py
  - src/py/tests/unit/extensions/sqlspec/test_cache_hit.py
  - src/py/tests/unit/extensions/sqlspec/test_data_dictionary.py
  - src/py/tests/unit/extensions/sqlspec/test_events.py
  - src/py/tests/unit/extensions/sqlspec/test_arrow.py
  - src/py/tests/unit/extensions/sqlspec/test_stacks.py
  - src/py/tests/unit/extensions/sqlspec/test_proxy.py
  - src/py/tests/unit/extensions/sqlspec/test_provider.py
  - src/py/tests/unit/extensions/sqlspec/test_adk.py
  - src/py/tests/unit/extensions/sqlspec/test_reconcile.py
  - src/py/tests/unit/extensions/sqlspec/test_config_generics.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
tests:
  - src/py/tests/unit/extensions/sqlspec/
estimated_loc: 3200
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 4b7a0882
last_reviewed_commit: bc69d87d
verification_evidence: "SQLSpec adapter and core suites split into extensions/sqlspec/; 9187 collected, 1487 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 4b7a0882
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - sqlspec
  - layout
---

# Split SQLSpec adapter and core test files

## Objective & Scope Boundary

Split all SQLSpec adapter and core extension test files into `extensions/sqlspec/` and `extensions/sqlspec/adapters/`, ensuring `extensions/sqlspec/adapters/__init__.py` exists and updating every reference in the same commit. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- All source SQLSpec test files listed in `files:`
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]
- `.agents/bundles/knowledge/domains/data/postgres-limitations.md`
- `.agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md`

## Contracts & Edge Cases

- Create empty `src/py/tests/unit/extensions/sqlspec/adapters/__init__.py` (`extensions/sqlspec/__init__.py` exists from `t15`).
- Relational adapters (`test_sqlspec_sqlite_mysql_mssql_duckdb.py`): route `test_sqlite_*`, `test_mysql_*`, `test_mssql_*`, and `test_duckdb_*` to `adapters/test_<engine>.py`, ordered by subject; `test_relational_*` and remaining shared tests go to `adapters/test_adapter_contract.py`.
- Cloud, Postgres, and Oracle adapters:
  - Merge `test_sqlspec_bigquery.py` + `test_sqlspec_bigquery_adapter.py` into `adapters/test_bigquery.py`, and the Spanner pair into `adapters/test_spanner.py` (split into `test_<engine>.py` and `test_<engine>_adk_events.py` if over 3,000 lines).
  - Move `test_postgres_*` and `test_oracle_*` from `test_sqlspec_vtb_stacks.py` and `test_extensions_cache_adk_and_events.py` to `adapters/test_postgres.py` and `adapters/test_oracle.py`.
  - Move `test_postgres_compiler_transport.py` to `adapters/test_postgres_compiler.py`.
- Core SQLSpec:
  - `test_sqlspec_driver_dispatch.py` -> `test_driver.py`, `test_cache_hit.py`, `test_data_dictionary.py`, `test_events.py` (changefeed), `test_arrow.py` (`select_to_arrow`).
  - `test_sqlspec_*` in `test_sqlspec_vtb_stacks.py` -> `test_stacks.py`.
  - `test_sqlspec_shm_proxy.py` and the SQLSpec half of `test_sqlalchemy_and_sqlspec_broker_proxy.py` -> `test_proxy.py` and `test_provider.py` by class under test.
  - `test_sqlspec_*` in `test_drop_in_names_and_generics.py` -> `test_config_generics.py`.
  - ADK and reconcile remainder of `test_extensions_cache_adk_and_events.py` -> `test_adk.py` and `test_reconcile.py` (alchemy cache tests stay in that file for `t36`).
- Move test functions verbatim; move shared fixtures to `conftest.py`. Update every reference (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `polyglot-test-matrix.md`[^test-matrix], `postgres-limitations.md`, and `sqlspec-alchemy-and-dialects.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/extensions --collect-only -q \| tail -1` before vs after | Equal. |
| SQLSpec suite passes | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec -q --tb=short -n auto
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- All SQLSpec adapter and core suites live under `src/py/tests/unit/extensions/sqlspec/` with `adapters/__init__.py` present.
- Collected test count matches pre-move count and zero broken bundle references remain.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
