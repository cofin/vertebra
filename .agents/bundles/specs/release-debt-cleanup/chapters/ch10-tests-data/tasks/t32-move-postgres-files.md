---
type: Task
id: "ch10-tests-data:t32"
chapter_id: ch10-tests-data
title: "Move and merge Postgres test files"
description: "Move the Postgres test files into db/adapters/postgres/ with the native prefix dropped, merging the small ones."
worksheet_format: compact
status: stable
state: pending
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t31"
read_set:
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_copy_cancel_and_buffers.py
  - src/py/tests/unit/db/test_postgres_native_listener.py
  - src/py/tests/unit/db/test_postgres_native_pipeline.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_copy_cancel_and_buffers.py
  - src/py/tests/unit/db/test_postgres_native_listener.py
  - src/py/tests/unit/db/test_postgres_native_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_portals.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_postgres_types.py
  - src/py/tests/unit/db/adapters/postgres/test_gateway.py
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py
  - src/py/tests/unit/db/adapters/postgres/test_pipeline.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
  - src/py/tests/unit/db/adapters/postgres/test_cancel.py
  - src/py/tests/unit/db/adapters/postgres/test_copy.py
  - src/py/tests/unit/db/adapters/postgres/test_pools.py
  - src/py/tests/unit/db/adapters/postgres/test_portals.py
  - src/py/tests/unit/db/adapters/postgres/test_replication.py
  - src/py/tests/unit/db/adapters/postgres/test_options_and_binds.py
  - src/py/tests/unit/db/adapters/postgres/test_types.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
tests:
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_event_hooks.py
  - src/py/tests/unit/db/test_postgres_native_adapter_arrow.py
  - src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_adapters.py
  - src/py/tests/unit/db/test_postgres_native_arrow_streams.py
  - src/py/tests/unit/db/test_postgres_native_cancel.py
  - src/py/tests/unit/db/test_postgres_native_copy.py
  - src/py/tests/unit/db/test_postgres_native_copy_cancel_and_buffers.py
  - src/py/tests/unit/db/test_postgres_native_listener.py
  - src/py/tests/unit/db/test_postgres_native_pipeline.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_portals.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_postgres_types.py
  - src/py/tests/unit/db/adapters/postgres/test_gateway.py
  - src/py/tests/unit/db/adapters/postgres/test_change_stream.py
  - src/py/tests/unit/db/adapters/postgres/test_notify.py
  - src/py/tests/unit/db/adapters/postgres/test_arrow_streams.py
  - src/py/tests/unit/db/adapters/postgres/test_pipeline.py
  - src/py/tests/unit/db/adapters/postgres/test_adapters.py
  - src/py/tests/unit/db/adapters/postgres/test_cancel.py
  - src/py/tests/unit/db/adapters/postgres/test_copy.py
  - src/py/tests/unit/db/adapters/postgres/test_pools.py
  - src/py/tests/unit/db/adapters/postgres/test_portals.py
  - src/py/tests/unit/db/adapters/postgres/test_replication.py
  - src/py/tests/unit/db/adapters/postgres/test_options_and_binds.py
  - src/py/tests/unit/db/adapters/postgres/test_types.py
estimated_loc: 900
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

# Move and merge Postgres test files

## Objective & Scope Boundary

Move Postgres test files into `db/adapters/postgres/` and merge the files that split one subject. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/db/test_pg_gateway.py`
- `src/py/tests/unit/db/test_postgres_change_stream.py`
- `src/py/tests/unit/db/test_postgres_event_hooks.py`
- `src/py/tests/unit/db/test_postgres_native_adapter_arrow.py`
- `src/py/tests/unit/db/test_postgres_native_adapter_pipeline.py`
- `src/py/tests/unit/db/test_postgres_native_adapters.py`
- `src/py/tests/unit/db/test_postgres_native_arrow_streams.py`
- `src/py/tests/unit/db/test_postgres_native_cancel.py`
- `src/py/tests/unit/db/test_postgres_native_copy.py`
- `src/py/tests/unit/db/test_postgres_native_copy_cancel_and_buffers.py`
- `src/py/tests/unit/db/test_postgres_native_listener.py`
- `src/py/tests/unit/db/test_postgres_native_pipeline.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Renames: `test_pg_gateway.py` to `test_gateway.py`; `test_postgres_change_stream.py`, `test_postgres_native_cancel.py`, `test_postgres_native_pools.py`, `test_postgres_native_portals.py`, `test_postgres_native_replication.py`, `test_postgres_options_and_binds.py`, and `test_postgres_types.py` drop the `postgres_` or `postgres_native_` prefix; `test_postgres_native_adapters.py` becomes `test_adapters.py`.
- Merges: `test_postgres_native_adapter_arrow.py` into `test_arrow_streams.py`; `test_postgres_native_adapter_pipeline.py` into `test_pipeline.py`; `test_postgres_native_copy_cancel_and_buffers.py` into `test_copy.py`; `test_postgres_event_hooks.py`, `test_postgres_native_listener.py`, and `test_postgres_notification_source.py` into `test_notify.py`.
- If `test_notify.py` passes 2,500 lines, split it into `test_notify_listener.py` and `test_notify_source.py` by the class under test.
- `test_postgres_zero_skip_gate.py` stays at `db/` on the keep list.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.
- Update every reference to each moved file in this commit. Run `git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'` per moved file and rewrite each hit to the new path, including `polyglot-test-matrix.md` `sources:` and footnotes[^test-matrix].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Directory suite | `pytest src/py/tests/unit/db/adapters/postgres/` | Same test count as the moved files. |
| Old names gone | `ls src/py/tests/unit/db/test_postgres_native_*` | Only files `t33` handles remain. |

## Verification

```bash
uv run --no-sync ruff check src/py/tests/unit/db src/py/tests/unit/extensions
uv run --no-sync pytest src/py/tests/unit/db src/py/tests/unit/extensions --collect-only -q
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres/ -q --tb=short -n auto
```

## Acceptance Criteria

- The listed Postgres files live under `db/adapters/postgres/`.
- References point at the new paths.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix cited source paths.
