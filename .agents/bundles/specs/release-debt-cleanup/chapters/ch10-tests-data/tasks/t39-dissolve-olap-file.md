---
type: Task
id: "ch10-tests-data:t39"
chapter_id: ch10-tests-data
title: "Dissolve the enterprise OLAP grab-bag test file"
description: "Route every test in test_enterprise_olap_drivers.py to its engine directory, test_arrow.py, or test_rls.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t38"
read_set:
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
estimated_loc: 2000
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
  - database
  - layout
---

# Dissolve the enterprise OLAP grab-bag test file

## Objective & Scope Boundary

Delete `test_enterprise_olap_drivers.py` by moving each test to the file that mirrors its subject. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_enterprise_olap_drivers.py`
- `src/py/tests/unit/db/test_arrow.py`
- `src/py/tests/unit/db/test_rls.py`
- `src/py/tests/unit/db/adapters/mssql/test_driver.py`
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py`
- `src/py/tests/unit/db/adapters/oracle/test_driver.py`
- `src/py/tests/unit/db/adapters/postgres/test_driver.py`
- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Engine tests go to `db/adapters/<engine>/test_driver.py`, chosen by the driver class the test builds.
- Arrow SHM and cursor-view tests go to the new `db/test_arrow.py`. Tenant predicate tests go to the new `db/test_rls.py`.
- `test_sqlspec_*` tests join `extensions/test_sqlspec_driver_dispatch.py`; `test_sqlalchemy_*` tests join `extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py`. Later tasks place them.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| File gone | `ls src/py/tests/unit/db/test_enterprise_olap_drivers.py` | Missing. |
| Counts | Chapter collect-only | Total unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/adapters/mssql/ src/py/tests/unit/db/adapters/duckdb/ -q --tb=short -n auto
```

## Acceptance Criteria

- `test_enterprise_olap_drivers.py` no longer exists.
- Total collected tests are unchanged.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
