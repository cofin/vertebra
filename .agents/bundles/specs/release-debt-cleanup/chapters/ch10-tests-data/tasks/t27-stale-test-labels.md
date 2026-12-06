---
type: Task
id: "ch10-tests-data:t27"
chapter_id: ch10-tests-data
title: "Rename ticket and version labels in tests"
description: "Replace r209, 1130b3, sqlspec_0722, and R1.14 labels with subject names."
worksheet_format: compact
status: stable
state: pending
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t06"
  - "ch10-tests-data:t17"
  - "ch10-tests-data:t26"
read_set:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_mysql_driver.py
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/db/test_mysql_driver.py
estimated_loc: 120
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
  - naming
---

# Rename ticket and version labels in tests

## Objective & Scope Boundary

Name tests by subject instead of ticket or version labels. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_drop_in_names_and_generics.py`
- `src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py`
- `src/py/tests/unit/db/test_mysql_driver.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Rename the six `test_r209_*` tests and the two tests carrying `1130b3` in `test_drop_in_names_and_generics.py` after what they assert.
- Rename `test_sqlspec_0722_nested_msgspec_schema_and_builder_pushdown` to `test_nested_msgspec_schema_and_builder_pushdown`.
- Remove the remaining `R1.14` and `r114` labels in `test_mysql_driver.py` docstrings and table names.
- Check `git grep -n -E 'r209|1130b3|0722|R1\.14|r114' src/py/tests/unit/db src/py/tests/unit/extensions` after the edit.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Labels gone | The grep above | No hits. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py src/py/tests/unit/db/test_mysql_driver.py -q --tb=short -n auto
```

## Acceptance Criteria

- No test name or docstring in scope carries a ticket or version label.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
