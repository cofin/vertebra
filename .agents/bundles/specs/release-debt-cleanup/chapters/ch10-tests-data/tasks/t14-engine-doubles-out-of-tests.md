---
type: Task
id: "ch10-tests-data:t14"
chapter_id: ch10-tests-data
title: "Move engine doubles out of test modules"
description: "Give Spanner and BigQuery doubles their own modules and fold Postgres counting pools into postgres_ports."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t01"
  - "ch10-tests-data:t02"
  - "ch10-tests-data:t03"
  - "ch10-tests-data:t08"
  - "ch10-tests-data:t11"
  - "ch10-tests-data:t12"
  - "ch10-tests-data:t13"
read_set:
  - src/py/tests/unit/db/adapters/spanner/_doubles.py
  - src/py/tests/unit/db/adapters/bigquery/_doubles.py
  - src/py/tests/unit/db/postgres_ports.py
  - src/py/tests/unit/db/postgres_notification_harness.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/adapters/__init__.py
  - src/py/tests/unit/db/adapters/spanner/__init__.py
  - src/py/tests/unit/db/adapters/spanner/_doubles.py
  - src/py/tests/unit/db/adapters/bigquery/__init__.py
  - src/py/tests/unit/db/adapters/bigquery/_doubles.py
  - src/py/tests/unit/db/postgres_ports.py
  - src/py/tests/unit/db/postgres_notification_harness.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
tests:
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
estimated_loc: 350
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 72151e7a
last_reviewed_commit: bc69d87d
verification_evidence: "Spanner, BigQuery, and Postgres doubles moved out of test modules; 854 passed; 0 test-to-test imports"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 72151e7a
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
  - doubles
---

# Move engine doubles out of test modules

## Objective & Scope Boundary

Stop importing doubles from `test_*.py` modules so later moves cannot break importers. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/adapters/spanner/_doubles.py`
- `src/py/tests/unit/db/adapters/bigquery/_doubles.py`
- `src/py/tests/unit/db/postgres_ports.py`
- `src/py/tests/unit/db/postgres_notification_harness.py`
- `src/py/tests/unit/db/test_spanner.py`
- `src/py/tests/unit/db/test_spanner_queue_and_cdc.py`
- `src/py/tests/unit/db/test_bigquery.py`
- `src/py/tests/unit/db/test_postgres_native_adapters.py`
- `src/py/tests/unit/db/test_postgres_native_replication.py`
- `src/py/tests/unit/extensions/test_postgres_compiler_transport.py`
- `src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py`
- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Move `FakeSyncSpannerCursor`, `FakeAsyncSpannerCursor`, `FakeSyncReadWriteTransaction`, `FakeAsyncReadWriteTransaction`, `FakeSpannerClient`, and `FakeAsyncSpannerClient` from `test_spanner.py` to `db/adapters/spanner/_doubles.py`. Add `_ClosableFakeSpannerClient` from `test_gcp_adapters_and_sqlalchemy.py` and `test_sqlspec_spanner.py` as `ClosableFakeSpannerClient`.
- Move `_MockBigQueryRestServer` from `test_bigquery.py` to `db/adapters/bigquery/_doubles.py` as `MockBigQueryRestServer`.
- Move one copy of `_CountingSyncPool` and `_CountingAsyncPool` into `postgres_ports.py` as `CountingSyncPool` and `CountingAsyncPool`; delete the copies in `test_postgres_native_adapters.py`, `test_postgres_compiler_transport.py`, and `test_sqlspec_vtb_stacks.py`.
- Delete `_DrainerController` from `test_postgres_native_replication.py` and import it from `postgres_notification_harness.py`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No test-module imports | `git grep -n 'from tests.unit.db.test_' src/py/tests` | No hits. |
| Importers pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/test_spanner.py src/py/tests/unit/db/test_spanner_queue_and_cdc.py src/py/tests/unit/db/test_bigquery.py src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_postgres_native_replication.py -q --tb=short -n auto
uv run --no-sync pytest src/py/tests/unit/extensions/test_postgres_compiler_transport.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_sqlspec_spanner.py src/py/tests/unit/extensions/test_sqlspec_bigquery.py -q --tb=short -n auto
```

## Acceptance Criteria

- No test imports a double from another `test_*.py` module.
- Spanner and BigQuery doubles live under `db/adapters/<engine>/_doubles.py`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
