---
type: Task
id: "ch10-tests-data:t41"
chapter_id: ch10-tests-data
title: "Dissolve channels and Postgres data-plane grab-bags"
description: "Route the rest of test_db_drivers_channels_and_dialers.py and test_pg_dataplane_and_datafusion.py to mirrored files."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t40"
read_set:
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/test_cdc.py
  - src/py/tests/unit/db/driver/test_errors.py
  - src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_embeddings.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/test_cdc.py
  - src/py/tests/unit/db/driver/test_errors.py
  - src/py/tests/unit/db/adapters/datafusion/__init__.py
  - src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_embeddings.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/broker-and-shm-leases.md
tests:
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/framework/test_channels.py
  - src/py/tests/unit/db/test_arrow.py
  - src/py/tests/unit/db/test_rls.py
  - src/py/tests/unit/db/test_cdc.py
  - src/py/tests/unit/db/driver/test_errors.py
  - src/py/tests/unit/db/adapters/datafusion/test_datafusion.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_embeddings.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
estimated_loc: 2500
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

# Dissolve channels and Postgres data-plane grab-bags

## Objective & Scope Boundary

Delete the two remaining db grab-bag files by moving each test to its mirrored file. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py`
- `src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py`
- `src/py/tests/unit/framework/test_channels.py`
- `src/py/tests/unit/db/test_arrow.py`
- `src/py/tests/unit/db/test_rls.py`
- `src/py/tests/unit/db/test_cdc.py`
- `src/py/tests/unit/db/driver/test_errors.py`
- `src/py/tests/unit/db/adapters/datafusion/test_datafusion.py`
- `src/py/tests/unit/db/adapters/postgres/test_notify.py`
- `src/py/tests/unit/db/adapters/postgres/test_embeddings.py`
- `src/py/tests/unit/db/adapters/postgres/test_driver.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `test_channel_bus_*` tests exercise `vertebra.framework.channels.ChannelBus`; they go to the new `src/py/tests/unit/framework/test_channels.py` with their `db/_doubles.py` conformer imports.
- Arrow cursor and memfd SHM tests go to `db/test_arrow.py`; error-class tests to `db/driver/test_errors.py`; engine-specific driver tests to `db/adapters/<engine>/test_driver.py`.
- `test_pg_dataplane_and_datafusion.py`: tenant and RLS tests to `db/test_rls.py`; `test_arrow_*` to `db/test_arrow.py`; `test_datafusion_*` to `db/adapters/datafusion/test_datafusion.py`; Postgres notify tests to `postgres/test_notify.py`; embeddings tests to `postgres/test_embeddings.py`; CDC tests to `db/test_cdc.py`.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Files gone | Both grab-bag files | Missing. |
| Counts | Chapter collect-only plus framework | Total unchanged. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/framework/test_channels.py src/py/tests/unit/db/test_arrow.py src/py/tests/unit/db/test_rls.py src/py/tests/unit/db/test_cdc.py src/py/tests/unit/db/adapters/datafusion -q --tb=short -n auto
```

## Acceptance Criteria

- Neither grab-bag file exists.
- Channel bus tests live with the framework tests.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
