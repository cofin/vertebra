---
type: Task
id: "ch10-tests-data:t34"
chapter_id: ch10-tests-data
title: "Split Oracle tests into the engine directory"
description: "Split the Oracle adapter and context files into db/adapters/oracle/ by module and move the Oracle doubles."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t33"
read_set:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/oracle_test_doubles.py
  - src/py/tests/unit/db/adapters/oracle/_doubles.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/test_bench_infrastructure.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/oracle_test_doubles.py
  - src/py/tests/unit/db/adapters/oracle/__init__.py
  - src/py/tests/unit/db/adapters/oracle/_doubles.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - Makefile
  - src/py/tests/unit/test_bench_infrastructure.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_oracle_context_notify_and_queues.py
  - src/py/tests/unit/db/adapters/oracle/test_config.py
  - src/py/tests/unit/db/adapters/oracle/test_core.py
  - src/py/tests/unit/db/adapters/oracle/test_cursor.py
  - src/py/tests/unit/db/adapters/oracle/test_driver.py
  - src/py/tests/unit/db/adapters/oracle/test_pipeline.py
  - src/py/tests/unit/db/adapters/oracle/test_notify.py
  - src/py/tests/unit/db/adapters/oracle/test_queue.py
  - src/py/tests/unit/test_bench_infrastructure.py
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
  - oracle
  - layout
---

# Split Oracle tests into the engine directory

## Objective & Scope Boundary

Mirror `vertebra/db/adapters/oracle/` in `db/adapters/oracle/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_oracle_adapter.py`
- `src/py/tests/unit/db/test_oracle_context_notify_and_queues.py`
- `src/py/tests/unit/db/oracle_test_doubles.py`
- `src/py/tests/unit/db/adapters/oracle/_doubles.py`
- `src/py/tests/unit/db/adapters/oracle/test_config.py`
- `src/py/tests/unit/db/adapters/oracle/test_core.py`
- `src/py/tests/unit/db/adapters/oracle/test_cursor.py`
- `src/py/tests/unit/db/adapters/oracle/test_driver.py`
- `src/py/tests/unit/db/adapters/oracle/test_pipeline.py`
- `src/py/tests/unit/db/adapters/oracle/test_notify.py`
- `src/py/tests/unit/db/adapters/oracle/test_queue.py`
- `src/py/tests/unit/test_bench_infrastructure.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `oracle_test_doubles.py` becomes `db/adapters/oracle/_doubles.py`; update its importers in db and extensions.
- `test_oracle_adapter.py`: `test_oracle_config_*` and URL tests to `test_config.py`; bind, codec, vector, and UUID tests to `test_core.py`; `test_*cursor*` to `test_cursor.py`; driver, pool, relay, and lease tests to `test_driver.py`; pipeline tests to `test_pipeline.py`.
- `test_oracle_context_notify_and_queues.py`: notification tests to `test_notify.py`, queue tests to `test_queue.py`, session-context tests to `test_driver.py`.
- Makefile `oracle-test` runs `src/py/tests/unit/db/adapters/oracle` in place of the two old files[^makefile].
- If `test_bench_infrastructure.py` still asserts the old Oracle paths in `make -n oracle-test` output, change it to look for `src/py/tests/unit/db/adapters/oracle`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/db/adapters/oracle/` | Same test count as the two old files. |
| Makefile | `make -n oracle-test` | Names the new directory. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/oracle/ -q --tb=short -n auto
make -n oracle-test
```

## Acceptance Criteria

- Oracle unit tests live under `db/adapters/oracle/`.
- `make oracle-test` collects them.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
