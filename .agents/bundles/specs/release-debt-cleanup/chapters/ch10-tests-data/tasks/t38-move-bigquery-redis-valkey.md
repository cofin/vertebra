---
type: Task
id: "ch10-tests-data:t38"
chapter_id: ch10-tests-data
title: "Move BigQuery and Redis/Valkey tests into directories"
description: "Split test_bigquery.py by module and move the Redis/Valkey files into db/adapters/redis_valkey/."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t37"
read_set:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/redis_valkey/__init__.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_redis_valkey_resp3.py
  - src/py/tests/unit/db/adapters/bigquery/test_config.py
  - src/py/tests/unit/db/adapters/bigquery/test_driver.py
  - src/py/tests/unit/db/adapters/bigquery/test_cursor.py
  - src/py/tests/unit/db/adapters/bigquery/test_object_tables.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_driver.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py
  - src/py/tests/unit/db/adapters/redis_valkey/test_queue.py
estimated_loc: 6500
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
  - bigquery
  - redis
  - layout
---

# Move BigQuery and Redis/Valkey tests into directories

## Objective & Scope Boundary

Mirror `vertebra/db/adapters/bigquery/` and give the shared Redis and Valkey suite one directory. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_bigquery.py`
- `src/py/tests/unit/db/test_redis_valkey_driver.py`
- `src/py/tests/unit/db/test_redis_valkey_resp3.py`
- `src/py/tests/unit/db/adapters/bigquery/test_config.py`
- `src/py/tests/unit/db/adapters/bigquery/test_driver.py`
- `src/py/tests/unit/db/adapters/bigquery/test_cursor.py`
- `src/py/tests/unit/db/adapters/bigquery/test_object_tables.py`
- `src/py/tests/unit/db/adapters/redis_valkey/test_driver.py`
- `src/py/tests/unit/db/adapters/redis_valkey/test_resp3.py`
- `src/py/tests/unit/db/adapters/redis_valkey/test_queue.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_bigquery.py`: config, driver, cursor, and object-table tests to the matching files; embeddings and tools tests to `test_embeddings.py` and `test_tools.py` when present.
- `test_redis_valkey_driver.py` becomes `redis_valkey/test_driver.py` with queue tests in `redis_valkey/test_queue.py`; `test_redis_valkey_resp3.py` becomes `redis_valkey/test_resp3.py`.
- `redis_valkey/` is the one directory that does not mirror a single source package, because one parametrized suite covers `vertebra/db/adapters/redis` and `vertebra/db/adapters/valkey`.
- Makefile `redis-test` and `valkey-test` name the new directory; the `framework/test_queue_backends_and_channels.py` argument stays[^makefile].
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suites | `pytest src/py/tests/unit/db/adapters/bigquery/ src/py/tests/unit/db/adapters/redis_valkey/` | Same test count as the old files. |
| Makefile | `make -n redis-test valkey-test` | Names the new directory. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/bigquery/ src/py/tests/unit/db/adapters/redis_valkey/ -q --tb=short -n auto
make -n redis-test valkey-test
```

## Acceptance Criteria

- BigQuery and Redis/Valkey unit tests live under their directories.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
[^makefile]: `Makefile` — Engine test targets that name test files.
