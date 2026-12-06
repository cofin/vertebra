---
type: Task
id: "ch10-tests-data:t36"
chapter_id: ch10-tests-data
title: "Split MySQL and MSSQL tests into engine directories"
description: "Split test_mysql_driver.py and test_mssql_driver.py into config, driver, cursor, and pipeline files."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t35"
read_set:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/adapters/mysql/conftest.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
  - src/py/tests/unit/db/adapters/mysql/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/conftest.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/adapters/mysql/__init__.py
  - src/py/tests/unit/db/adapters/mysql/conftest.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
  - src/py/tests/unit/db/adapters/mysql/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/__init__.py
  - src/py/tests/unit/db/adapters/mssql/conftest.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_config.py
  - src/py/tests/unit/db/adapters/mysql/test_driver.py
  - src/py/tests/unit/db/adapters/mysql/test_cursor.py
  - src/py/tests/unit/db/adapters/mysql/test_pipeline.py
  - src/py/tests/unit/db/adapters/mssql/test_config.py
  - src/py/tests/unit/db/adapters/mssql/test_driver.py
  - src/py/tests/unit/db/adapters/mssql/test_cursor.py
  - src/py/tests/unit/db/adapters/mssql/test_pipeline.py
estimated_loc: 5500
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
  - id: makefile
    resource: Makefile
    title: "Engine test targets that name test files"
tags:
  - tests
  - mysql
  - mssql
  - layout
---

# Split MySQL and MSSQL tests into engine directories

## Objective & Scope Boundary

Mirror `vertebra/db/adapters/{mysql,mssql}/` in `db/adapters/{mysql,mssql}/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_mysql_driver.py`
- `src/py/tests/unit/db/test_mssql_driver.py`
- `src/py/tests/unit/db/adapters/mysql/conftest.py`
- `src/py/tests/unit/db/adapters/mysql/test_config.py`
- `src/py/tests/unit/db/adapters/mysql/test_driver.py`
- `src/py/tests/unit/db/adapters/mysql/test_cursor.py`
- `src/py/tests/unit/db/adapters/mysql/test_pipeline.py`
- `src/py/tests/unit/db/adapters/mssql/conftest.py`
- `src/py/tests/unit/db/adapters/mssql/test_config.py`
- `src/py/tests/unit/db/adapters/mssql/test_driver.py`
- `src/py/tests/unit/db/adapters/mssql/test_cursor.py`
- `src/py/tests/unit/db/adapters/mssql/test_pipeline.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Route by subject: config, URL, TLS, and cloud-auth tests to `test_config.py`; driver and pool tests to `test_driver.py`; native cursor tests to `test_cursor.py`; pipeline tests to `test_pipeline.py`.
- The `mysql_server` fixture and any other shared fixture move to the engine `conftest.py`. A `scope="module"` fixture keeps its scope.
- Makefile `mysql-test` and `mssql-test` run the engine directory in place of the old file[^makefile].
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/db/adapters/mysql/ src/py/tests/unit/db/adapters/mssql/` | Same test count as the two old files. |
| Makefile | `make -n mysql-test mssql-test` | Names the new directories. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/mysql/ src/py/tests/unit/db/adapters/mssql/ -q --tb=short -n auto
make -n mysql-test mssql-test
```

## Acceptance Criteria

- MySQL and MSSQL unit tests live under their engine directories.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
