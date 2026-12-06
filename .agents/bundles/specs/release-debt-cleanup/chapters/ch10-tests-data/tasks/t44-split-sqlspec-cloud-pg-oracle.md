---
type: Task
id: "ch10-tests-data:t44"
chapter_id: ch10-tests-data
title: "Fold BigQuery, Spanner, Postgres, Oracle SQLSpec tests"
description: "Merge the BigQuery and Spanner SQLSpec pairs and move the Postgres and Oracle halves of the stacks and ADK files."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t43"
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
  - .agents/bundles/knowledge/domains/extensions/sqlspec-alchemy-and-dialects.md
tests:
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py
  - src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py
estimated_loc: 8000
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
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: scout
    resource: .agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md
    title: "Scout audit of database and extension tests"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix cited source paths"
tags:
  - tests
  - sqlspec
  - layout
---

# Fold BigQuery, Spanner, Postgres, Oracle SQLSpec tests

## Objective & Scope Boundary

Give BigQuery, Spanner, Postgres, and Oracle SQLSpec adapters one file each under `extensions/sqlspec/adapters/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_sqlspec_bigquery.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py`
- `src/py/tests/unit/extensions/test_postgres_compiler_transport.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_bigquery.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_spanner.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_postgres_compiler.py`
- `src/py/tests/unit/extensions/sqlspec/adapters/test_oracle.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_sqlspec_bigquery.py` and `test_sqlspec_bigquery_adapter.py` merge into `test_bigquery.py`; the Spanner pair merges into `test_spanner.py`. A merged file over 3,000 lines splits into `test_<engine>.py` and `test_<engine>_adk_events.py`.
- `test_postgres_*` and `test_oracle_*` tests in `test_sqlspec_vtb_stacks.py` and `test_extensions_cache_adk_and_events.py` go to `test_postgres.py` and `test_oracle.py`.
- `test_postgres_compiler_transport.py` becomes `test_postgres_compiler.py`; it tests the SQLSpec Postgres core and SQLAlchemy types, not the broker.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/extensions/sqlspec/adapters/` | Pass with the moved count. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/extensions/sqlspec/adapters/ -q --tb=short -n auto
```

## Acceptance Criteria

- No SQLSpec engine test file remains at the `extensions/` root.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
