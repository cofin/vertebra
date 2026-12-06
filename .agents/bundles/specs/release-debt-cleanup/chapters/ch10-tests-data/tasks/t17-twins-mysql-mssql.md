---
type: Task
id: "ch10-tests-data:t17"
chapter_id: ch10-tests-data
title: "Parametrize MySQL, MSSQL, and OLAP twin tests"
description: "Merge sync and async twin tests in the MySQL, MSSQL, and enterprise OLAP files."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t16"
read_set:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
estimated_loc: 500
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
tags:
  - tests
  - database
  - parametrize
---

# Parametrize MySQL, MSSQL, and OLAP twin tests

## Objective & Scope Boundary

Merge sync and async twin tests in three engine files. The scout counts 11 name pairs and about 1,000 lines here[^scout]. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_mysql_driver.py`
- `src/py/tests/unit/db/test_mssql_driver.py`
- `src/py/tests/unit/db/test_enterprise_olap_drivers.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Merge a `test_sync_<x>`/`test_async_<x>` pair into one `@pytest.mark.anyio` test `test_<x>` parametrized over `mode` when the bodies differ only in `await`, `async with`/`with`, and the sync or async class.
- Inside the merged test, pick the class from a two-entry mapping keyed by `mode` and pass each call result through `tests.unit.db._doubles.settle(mode, ...)`.
- When the pair differs in `with` against `async with`, wrap the sync manager in a local `asynccontextmanager` adapter. Skip the merge if the adapter is longer than the duplicated body.
- Pairs whose assertions differ stay separate.
- Find candidates with `grep -nE '^(async )?def test_(a)?sync_' <file>`.
- Merge the per-engine copies inside `test_enterprise_olap_drivers.py` with an engine parameter when only the driver class and placeholder differ.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Same cases | Merged tests | Case count equals the old pair count times their parametrizations. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_mysql_driver.py src/py/tests/unit/db/test_mssql_driver.py src/py/tests/unit/db/test_enterprise_olap_drivers.py -q --tb=short -n auto
```

## Acceptance Criteria

- No mergeable twin pair remains in the three files.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
