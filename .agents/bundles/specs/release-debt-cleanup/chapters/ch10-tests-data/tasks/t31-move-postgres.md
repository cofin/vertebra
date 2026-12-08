---
type: Task
id: "ch10-tests-data:t31"
chapter_id: ch10-tests-data
title: "Move and split Postgres doubles and test files"
description: "Move Postgres doubles into db/adapters/postgres/_doubles/, move and merge Postgres test files, and split query and driver tests into mirrored modules."
worksheet_format: compact
status: stable
state: completed
priority: P2
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t14"
  - "ch10-tests-data:t17"
  - "ch10-tests-data:t18"
  - "ch10-tests-data:t19"
  - "ch10-tests-data:t26"
  - "ch10-tests-data:t27"
  - "ch10-tests-data:t28"
  - "ch10-tests-data:t29"
read_set:
  - src/py/tests/unit/db/postgres_ports.py
  - src/py/tests/unit/db/postgres_data_peers.py
  - src/py/tests/unit/db/postgres_notification_harness.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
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
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_change_stream.py
  - src/py/tests/unit/db/test_postgres_driver.py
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
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_native_replication.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - src/py/tests/unit/db/test_postgres_types.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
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
  - src/py/tests/unit/db/adapters/postgres/test_cursor.py
  - src/py/tests/unit/db/adapters/postgres/test_single_call.py
  - src/py/tests/unit/db/adapters/postgres/test_queue.py
  - src/py/tests/unit/db/adapters/postgres/test_driver.py
  - src/py/tests/unit/db/adapters/postgres/test_config_cloud_auth.py
  - Makefile
  - .agents/bundles/knowledge/testing/polyglot-test-matrix.md
  - .agents/bundles/knowledge/domains/data/postgres-limitations.md
tests:
  - src/py/tests/unit/db/adapters/postgres/
estimated_loc: 2400
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 376da801
last_reviewed_commit: bc69d87d
verification_evidence: "Postgres doubles and tests moved/split into db/adapters/postgres/; 9187 collected, 3343 + 598 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 376da801
sources:
  - id: root-spec
    resource: .agents/bundles/specs/release-debt-cleanup/spec.md
    title: "Root cleanup spec, R1-R9 and Owner Approval Register"
  - id: chapter-spec
    resource: .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
    title: "Chapter rules, keep list, and target layout"
  - id: test-matrix
    resource: .agents/bundles/knowledge/testing/polyglot-test-matrix.md
    title: "Test matrix with cited test source paths"
tags:
  - tests
  - postgres
  - layout
---

# Move and split Postgres doubles and test files

## Objective & Scope Boundary

Move the three Postgres double modules into `db/adapters/postgres/_doubles/`, move and merge Postgres unit test files into `db/adapters/postgres/`, and split `test_postgres_native_queries.py` and `test_postgres_driver.py` by subject. This task follows the chapter rules[^chapter-spec] and the root spec[^root-spec].

## Bounded Read Manifest

- Postgres double modules and Postgres test files listed in `files:`
- `.agents/bundles/knowledge/testing/polyglot-test-matrix.md`[^test-matrix]
- `.agents/bundles/knowledge/domains/data/postgres-limitations.md`

## Contracts & Edge Cases

- Create empty `db/adapters/postgres/__init__.py` and `db/adapters/postgres/_doubles/__init__.py` first (`db/adapters/__init__.py` exists from `t14`).
- `git mv` `postgres_ports.py` to `_doubles/ports.py`, `postgres_data_peers.py` to `_doubles/data_peers.py`, and `postgres_notification_harness.py` to `_doubles/notification_harness.py`. Rewrite every importer across `src/py/tests` (`git grep -l -E 'postgres_ports|postgres_data_peers|postgres_notification_harness' -- src/py/tests`).
- Renames into `db/adapters/postgres/`: `test_pg_gateway.py` -> `test_gateway.py`; `test_postgres_change_stream.py`, `test_postgres_native_cancel.py`, `test_postgres_native_pools.py`, `test_postgres_native_portals.py`, `test_postgres_native_replication.py`, `test_postgres_options_and_binds.py`, and `test_postgres_types.py` drop the `postgres_` or `postgres_native_` prefix; `test_postgres_native_adapters.py` -> `test_adapters.py`.
- Merges into `db/adapters/postgres/`: `test_postgres_native_adapter_arrow.py` into `test_arrow_streams.py`; `test_postgres_native_adapter_pipeline.py` into `test_pipeline.py`; `test_postgres_native_copy_cancel_and_buffers.py` into `test_copy.py`; `test_postgres_event_hooks.py`, `test_postgres_native_listener.py`, and `test_postgres_notification_source.py` into `test_notify.py` (split into `test_notify_listener.py` and `test_notify_source.py` if over 2,500 lines).
- Splits into `db/adapters/postgres/`:
  - `test_postgres_native_queries.py`: `test_*_cursor_*` -> `test_cursor.py`, `test_*_single_call_*` -> `test_single_call.py`, `test_*queue_store*` -> `test_queue.py`, facade and timezone tests -> `test_driver.py`.
  - `test_postgres_driver.py`: `test_postgres_config_*`, `test_postgres_cloud_auth_*`, `test_postgres_cockroach_*`, `test_postgres_alloydb_*`, `test_postgres_drivers_token_provider_*`, and `test_native_postgres_client_*_tls_profile` -> `test_config_cloud_auth.py`; the rest -> `test_driver.py`.
- `test_postgres_zero_skip_gate.py` stays at `db/` on the keep list.
- Move test functions verbatim; move shared fixtures to `db/adapters/postgres/conftest.py`.
- Update every reference to each moved file in this commit (`git grep -n -F '<old basename>' -- . ':!.agents/bundles/log.md' ':!.agents/bundles/specs/release-debt-cleanup'`), including `Makefile`, `polyglot-test-matrix.md`[^test-matrix], and `postgres-limitations.md`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Count preserved | `pytest src/py/tests/unit/db --collect-only -q \| tail -1` before vs after | Equal. |
| Postgres suite passes | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db/adapters/postgres -q --tb=short -n auto
uv run --no-sync python -m tools.scripts.review_setup validate
```

## Acceptance Criteria

- All Postgres doubles and tests live under `src/py/tests/unit/db/adapters/postgres/` with zero broken references.
- Collected test count matches pre-move count.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^test-matrix]: `.agents/bundles/knowledge/testing/polyglot-test-matrix.md` — Test matrix with cited test source paths.
