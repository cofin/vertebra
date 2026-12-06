---
type: Task
id: "ch10-tests-data:t33"
chapter_id: ch10-tests-data
title: "Split Postgres query and driver test files"
description: "Split test_postgres_native_queries.py into cursor, single-call, and queue files and move cloud-auth tests out of test_postgres_driver.py."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t32"
read_set:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
tests:
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
estimated_loc: 4600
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
  - postgres
  - layout
---

# Split Postgres query and driver test files

## Objective & Scope Boundary

Split the two largest Postgres test files along their subjects. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_postgres_native_queries.py`
- `src/py/tests/unit/db/test_postgres_driver.py`
- `src/py/tests/unit/db/adapters/postgres/test_cursor.py`
- `src/py/tests/unit/db/adapters/postgres/test_single_call.py`
- `src/py/tests/unit/db/adapters/postgres/test_queue.py`
- `src/py/tests/unit/db/adapters/postgres/test_driver.py`
- `src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_postgres_native_queries.py`: `test_*_cursor_*` tests go to `test_cursor.py`, `test_*_single_call_*` to `test_single_call.py`, `test_*queue_store*` to `test_queue.py`, and the facade and timezone tests to `test_driver.py`.
- `test_postgres_driver.py`: `test_postgres_config_*`, `test_postgres_cloud_auth_*`, `test_postgres_cockroach_*`, `test_postgres_alloydb_*`, `test_postgres_drivers_token_provider_*`, and `test_native_postgres_client_*_tls_profile` go to `test_config_cloud_auth.py`; the rest go to `test_driver.py`.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Split preserved | `pytest src/py/tests/unit/db/adapters/postgres/` | Same test count as before the split. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/test_cursor.py src/py/tests/unit/db/adapters/postgres/test_single_call.py src/py/tests/unit/db/adapters/postgres/test_queue.py src/py/tests/unit/db/adapters/postgres/test_driver.py src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py -q --tb=short -n auto
```

## Acceptance Criteria

- No Postgres test file remains at the `db/` root except the keep-list zero-skip gate.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
