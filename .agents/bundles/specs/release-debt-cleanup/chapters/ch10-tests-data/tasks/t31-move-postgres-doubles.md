---
type: Task
id: "ch10-tests-data:t31"
chapter_id: ch10-tests-data
title: "Move Postgres doubles into the engine directory"
description: "Move postgres_ports, postgres_data_peers, and postgres_notification_harness under db/adapters/postgres/_doubles/."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t14"
  - "ch10-tests-data:t17"
  - "ch10-tests-data:t21"
  - "ch10-tests-data:t22"
  - "ch10-tests-data:t24"
  - "ch10-tests-data:t26"
  - "ch10-tests-data:t27"
  - "ch10-tests-data:t28"
  - "ch10-tests-data:t29"
read_set:
  - src/py/tests/unit/db/postgres_ports.py
  - src/py/tests/unit/db/postgres_data_peers.py
  - src/py/tests/unit/db/postgres_notification_harness.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/data_peers.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/notification_harness.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/postgres_ports.py
  - src/py/tests/unit/db/postgres_data_peers.py
  - src/py/tests/unit/db/postgres_notification_harness.py
  - src/py/tests/unit/db/adapters/postgres/__init__.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/__init__.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/ports.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/data_peers.py
  - src/py/tests/unit/db/adapters/postgres/_doubles/notification_harness.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_copy_cancel_and_buffers.py
  - src/py/tests/unit/db/test_postgres_native_listener.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
tests:
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
estimated_loc: 200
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

# Move Postgres doubles into the engine directory

## Objective & Scope Boundary

Move the three Postgres double modules to `db/adapters/postgres/_doubles/` and update every importer. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/postgres_ports.py`
- `src/py/tests/unit/db/postgres_data_peers.py`
- `src/py/tests/unit/db/postgres_notification_harness.py`
- `src/py/tests/unit/db/adapters/postgres/_doubles/ports.py`
- `src/py/tests/unit/db/adapters/postgres/_doubles/data_peers.py`
- `src/py/tests/unit/db/adapters/postgres/_doubles/notification_harness.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- `git mv` each module: `postgres_ports.py` to `_doubles/ports.py`, `postgres_data_peers.py` to `_doubles/data_peers.py`, `postgres_notification_harness.py` to `_doubles/notification_harness.py`.
- Rewrite every `from tests.unit.db.postgres_ports`, `postgres_data_peers`, and `postgres_notification_harness` import in `src/py/tests`. The 18 importers in `files:` come from `git grep -l -E 'postgres_ports|postgres_data_peers|postgres_notification_harness' -- src/py/tests` on the planning tree (15 db files, 3 extension files). Rerun that grep at execution; earlier tasks in this chapter may have merged or split some importers, and the rewrite follows the current hit list.
- `src/py/tests/unit/db/adapters/__init__.py` exists from `t14`. Create an empty `db/adapters/postgres/__init__.py` and `db/adapters/postgres/_doubles/__init__.py` first.
- Every new test directory gets an empty `__init__.py`; without it pytest inserts the directory on `sys.path` and a folder such as `django/` shadows the real package.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| No old imports | `git grep -n 'tests.unit.db.postgres_' src/py/tests` | No hits. |
| Collection | Chapter collect-only | No import errors. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/test_postgres_native_adapters.py src/py/tests/unit/db/test_postgres_native_queries.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py -q --tb=short -n auto
```

## Acceptance Criteria

- The three double modules live under `db/adapters/postgres/_doubles/`.
- Collection passes.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
