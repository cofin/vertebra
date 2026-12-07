---
type: Task
id: "ch10-tests-data:t29"
chapter_id: ch10-tests-data
title: "Collect extension source scanners into one file"
description: "Move every extension test that reads source, AST, or repository files into tests/unit/extensions/test_import_boundaries.py."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on:
  - "ch10-tests-data:t12"
  - "ch10-tests-data:t19"
  - "ch10-tests-data:t25"
  - "ch10-tests-data:t26"
read_set:
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
tests:
  - src/py/tests/unit/extensions/test_import_boundaries.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py
  - src/py/tests/unit/extensions/test_broker_transport.py
  - src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
estimated_loc: 500
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 62d428c0
last_reviewed_commit: bc69d87d
verification_evidence: "Extension source scanners collected into extensions/test_import_boundaries.py; 1434 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 62d428c0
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
  - import-boundaries
---

# Collect extension source scanners into one file

## Objective & Scope Boundary

Gather all extension source scanners in one file so PA-26 touches one file. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- `src/py/tests/unit/extensions/test_import_boundaries.py`
- `src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py`
- `src/py/tests/unit/extensions/test_sqlalchemy_and_sqlspec_broker_proxy.py`
- `src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py`
- `src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py`
- `src/py/tests/unit/extensions/test_litestar_ecosystem_queues.py`
- `src/py/tests/unit/extensions/test_broker_transport.py`
- `src/py/tests/unit/extensions/test_gcp_adapters_and_sqlalchemy.py`
- `src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py`
- `src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py`
- Chapter spec section 2 rules and keep list.

## Contracts & Edge Cases

- Kept gates move here: `test_isolated_adapter_core_has_no_driver_or_sibling_imports`, `test_sqlspec_adapters_use_public_upstream_imports_only`, `test_sqlspec_package_uses_public_driver_and_result_seams` (`test_sqlspec_driver_dispatch.py:3648`, public-seam import-boundary gate), `test_spanner_package_has_no_forbidden_imports`, `test_store_queue_backend_no_vendor_imports`, the import half of `test_provider_has_no_sqlite3_imports_and_declares_slots`, the no-top-level-pyarrow half of `test_bigquery_module_invariants_slots_and_no_top_level_pyarrow`, and the `sqlspec.adapters` import-ban half of `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene` (`test_sqlspec_driver_dispatch.py:1366`) unless `test_sqlspec_adapters_use_public_upstream_imports_only` already covers the exact same import ban.
- PA-26 candidates move here too: `test_sqlspec_package_ast_headers_and_zero_comments`, the `__slots__`/`__future__` pin half of `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene` (split from its kept `sqlspec.adapters` import ban), `test_sqlspec_proxy_and_provider_have_no_inspect_signature`, `test_proxy_drivers_inherit_dispatch_hooks_declare_slots_and_drop_driver_transition`, `test_postgres_and_oracle_event_litestar_stores_declare_slots`, `test_agent_tool_exports_and_removed_database_module`, and the clean-break half of `test_deterministic_bind_keys_partitions_and_clean_break`.
- `test_queues_config_has_no_function_scoped_imports` moves to the kept section, not the candidate section. `PLC0415` replaces it, and `ch12-tooling-enforcement:t23` deletes it in the commit that enables that rule. `ch11-tests-core:t01` moves it into `src/py/tests/unit/test_import_boundaries.py` beside the other function-scoped-import scanner.
- Split a mixed test so its kept half and candidate half are separate tests. Behavior assertions in a mixed test stay in the original file.
- A test that reads a file it wrote itself is not a scanner and stays.
- Group the file into kept gates first and PA-26 candidates second.
- Move test functions verbatim. Only imports, fixtures, and module docstrings change. Fixtures used by more than one new file move to the directory `conftest.py`.

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Scanners collected | `git grep -l 'ast.parse\|inspect.getsource' src/py/tests/unit/extensions` | Only `test_import_boundaries.py`. |
| Gates pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_import_boundaries.py src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py src/py/tests/unit/extensions/test_broker_transport.py -q --tb=short -n auto
```

## Acceptance Criteria

- Every extension source scanner lives in `test_import_boundaries.py`.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
