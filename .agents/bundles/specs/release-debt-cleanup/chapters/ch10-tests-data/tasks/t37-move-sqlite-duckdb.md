---
type: Task
id: "ch10-tests-data:t37"
chapter_id: ch10-tests-data
title: "Split SQLite and DuckDB tests into engine directories"
description: "Split test_sqlite_driver.py and test_duckdb_driver.py into config, driver, cursor, and pipeline files."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t36"
read_set:
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/adapters/sqlite/conftest.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
  - src/py/tests/unit/db/adapters/duckdb/conftest.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/adapters/sqlite/__init__.py
  - src/py/tests/unit/db/adapters/sqlite/conftest.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
  - src/py/tests/unit/db/adapters/duckdb/__init__.py
  - src/py/tests/unit/db/adapters/duckdb/conftest.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_config.py
  - src/py/tests/unit/db/adapters/sqlite/test_driver.py
  - src/py/tests/unit/db/adapters/sqlite/test_cursor.py
  - src/py/tests/unit/db/adapters/sqlite/test_pipeline.py
  - src/py/tests/unit/db/adapters/duckdb/test_config.py
  - src/py/tests/unit/db/adapters/duckdb/test_driver.py
  - src/py/tests/unit/db/adapters/duckdb/test_cursor.py
  - src/py/tests/unit/db/adapters/duckdb/test_pipeline.py
estimated_loc: 5000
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
  - sqlite
  - duckdb
  - layout
---

# Split SQLite and DuckDB tests into engine directories

## Objective & Scope Boundary

Mirror `vertebra/db/adapters/{sqlite,duckdb}/` in `db/adapters/{sqlite,duckdb}/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_sqlite_driver.py`
- `src/py/tests/unit/db/test_duckdb_driver.py`
- `src/py/tests/unit/db/adapters/sqlite/conftest.py`
- `src/py/tests/unit/db/adapters/sqlite/test_config.py`
- `src/py/tests/unit/db/adapters/sqlite/test_driver.py`
- `src/py/tests/unit/db/adapters/sqlite/test_cursor.py`
- `src/py/tests/unit/db/adapters/sqlite/test_pipeline.py`
- `src/py/tests/unit/db/adapters/duckdb/conftest.py`
- `src/py/tests/unit/db/adapters/duckdb/test_config.py`
- `src/py/tests/unit/db/adapters/duckdb/test_driver.py`
- `src/py/tests/unit/db/adapters/duckdb/test_cursor.py`
- `src/py/tests/unit/db/adapters/duckdb/test_pipeline.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Route by subject as in `t36`. `conftest.py` exists only if a fixture is shared.
- Makefile `sqlite-test` and `duckdb-test` run the engine directory in place of the old file. The `-k sqlite` and `-k duckdb` filters stay[^makefile].
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/db/adapters/sqlite/ src/py/tests/unit/db/adapters/duckdb/` | Same test count as the two old files. |
| Makefile | `make -n sqlite-test duckdb-test` | Names the new directories. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/sqlite/ src/py/tests/unit/db/adapters/duckdb/ -q --tb=short -n auto
make -n sqlite-test duckdb-test
```

## Acceptance Criteria

- SQLite and DuckDB unit tests live under their engine directories.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
