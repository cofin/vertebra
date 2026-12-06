---
type: Task
id: "ch10-tests-data:t35"
chapter_id: ch10-tests-data
title: "Split Spanner tests into the engine directory"
description: "Split test_spanner.py and test_spanner_queue_and_cdc.py into db/adapters/spanner/ by module."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t34"
read_set:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
  - src/py/tests/unit/db/adapters/spanner/test_mutations.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
  - src/py/tests/unit/db/adapters/spanner/test_mutations.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/adapters/spanner/test_config.py
  - src/py/tests/unit/db/adapters/spanner/test_driver.py
  - src/py/tests/unit/db/adapters/spanner/test_cursor.py
  - src/py/tests/unit/db/adapters/spanner/test_transactions.py
  - src/py/tests/unit/db/adapters/spanner/test_mutations.py
  - src/py/tests/unit/db/adapters/spanner/test_queue.py
  - src/py/tests/unit/db/adapters/spanner/test_change_stream.py
estimated_loc: 6300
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
  - spanner
  - layout
---

# Split Spanner tests into the engine directory

## Objective & Scope Boundary

Mirror `vertebra/db/adapters/spanner/` in `db/adapters/spanner/`. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_spanner.py`
- `src/py/tests/unit/db/test_spanner_queue_and_cdc.py`
- `src/py/tests/unit/db/adapters/spanner/test_config.py`
- `src/py/tests/unit/db/adapters/spanner/test_driver.py`
- `src/py/tests/unit/db/adapters/spanner/test_cursor.py`
- `src/py/tests/unit/db/adapters/spanner/test_transactions.py`
- `src/py/tests/unit/db/adapters/spanner/test_mutations.py`
- `src/py/tests/unit/db/adapters/spanner/test_queue.py`
- `src/py/tests/unit/db/adapters/spanner/test_change_stream.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_spanner.py`: config tests to `test_config.py`, driver tests to `test_driver.py`, cursor tests to `test_cursor.py`, transaction tests to `test_transactions.py`, mutation tests to `test_mutations.py`. Module-level helpers used by one file move with it; helpers used by several go to `_doubles.py`.
- `test_spanner_queue_and_cdc.py`: queue tests to `test_queue.py`, change-stream tests to `test_change_stream.py`.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/db/adapters/spanner/` | Same test count as the two old files. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/spanner/ -q --tb=short -n auto
```

## Acceptance Criteria

- Spanner unit tests live under `db/adapters/spanner/`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
