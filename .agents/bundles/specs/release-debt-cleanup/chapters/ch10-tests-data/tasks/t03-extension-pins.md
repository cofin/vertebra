---
type: Task
id: "ch10-tests-data:t03"
chapter_id: ch10-tests-data
title: "Delete data-plane and host-framework extension tombstones and pins"
description: "Remove removed-symbol tables and runtime structure pins from alchemy, SQLAlchemy, broker, storage, GCP, host-framework, and misplaced extension tests."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
tests:
  - src/py/tests/unit/extensions/test_drop_in_names_and_generics.py
  - src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py
  - src/py/tests/unit/extensions/test_data_storage_integrations.py
  - src/py/tests/unit/extensions/test_alchemy_cache_backend.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_postgres_compiler_transport.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_shm_lease_broker.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_django_plugin.py
  - src/py/tests/unit/extensions/test_fastapi_plugin.py
  - src/py/tests/unit/extensions/test_flask_plugin.py
  - src/py/tests/unit/extensions/test_starlette_plugin.py
  - src/py/tests/unit/extensions/test_litestar_plugin.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_oracle_apex.py
  - src/py/tests/unit/extensions/test_codegen_suite.py
  - src/py/tests/unit/extensions/test_worker_lanes.py
estimated_loc: 700
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 25e950d2
last_reviewed_commit: bc69d87d
verification_evidence: "Extension tombstones and structure pins removed (-308 lines); 1468 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 25e950d2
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
  - extensions
  - tombstones
---

# Delete data-plane and host-framework extension tombstones and pins

## Objective & Scope Boundary

Strip tombstone and runtime structure-pin assertions from data-plane, host-framework, and misplaced extension test files. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- All 18 extension test files listed in `files:`
- Chapter spec section 2 rules and keep list[^chapter-spec]

## Contracts & Edge Cases

- `test_drop_in_names_and_generics.py` holds 63 `assert not hasattr(` lines; delete those that pin removed aliases and keep the public drop-in name checks.
- Audit `assert not hasattr(`, `raises(ImportError)` on deleted imports, runtime `__slots__`, TypedDict key-set equality, `assert issubclass(` covered by behavior tests, and PEP 562 `getattr(pkg, name) is not None` loops across every listed file per chapter spec section 2.1.
- Host stand-in class tests that ch06 removed under PA-15 stay deleted; do not restore them.
- Leave source-reading tests for `t29`: `test_gcp_adapters_and_sqlalchemy.py::test_agent_tool_exports_and_removed_database_module`, `test_broker_transport.py::test_deterministic_bind_keys_partitions_and_clean_break`, `test_litestar_ecosystem_queues.py::test_store_queue_backend_no_vendor_imports`, and `::test_queues_config_has_no_function_scoped_imports`.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test. Keep everything on the chapter keep list[^chapter-spec].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Alias tombstones removed | `git grep -c 'assert not hasattr(' src/py/tests/unit/extensions/test_drop_in_names_and_generics.py` | Only public-surface checks remain. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_drop_in_names_and_generics.py src/py/tests/unit/extensions/test_sqlalchemy_vtb_dialects_and_dbapi.py src/py/tests/unit/extensions/test_data_storage_integrations.py src/py/tests/unit/extensions/test_alchemy_cache_backend.py src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py src/py/tests/unit/extensions/test_postgres_compiler_transport.py src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py src/py/tests/unit/extensions/test_shm_lease_broker.py src/py/tests/unit/extensions/test_broker_transport.py -q --tb=short -n auto
uv run --no-sync pytest src/py/tests/unit/extensions/test_django_plugin.py src/py/tests/unit/extensions/test_fastapi_plugin.py src/py/tests/unit/extensions/test_flask_plugin.py src/py/tests/unit/extensions/test_starlette_plugin.py src/py/tests/unit/extensions/test_litestar_plugin.py src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py src/py/tests/unit/extensions/test_oracle_apex.py src/py/tests/unit/extensions/test_codegen_suite.py src/py/tests/unit/extensions/test_worker_lanes.py -q --tb=short -n auto
```

## Acceptance Criteria

- No listed extension test file asserts that a removed name or alias stays absent.
- Runtime structure pins are gone from the listed files, and source scanners are untouched.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
