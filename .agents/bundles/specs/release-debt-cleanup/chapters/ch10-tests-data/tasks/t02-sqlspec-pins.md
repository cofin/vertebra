---
type: Task
id: "ch10-tests-data:t02"
chapter_id: ch10-tests-data
title: "Delete SQLSpec tombstone and structure-pin tests"
description: "Remove normalizer tombstones, slots pins, upstream-base pins, and typed-surface pins from all SQLSpec adapter and core extension test files."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
tests:
  - src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py
  - src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py
  - src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py
  - src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner.py
  - src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery.py
  - src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py
  - src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py
estimated_loc: 1100
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 58e36e11
last_reviewed_commit: bc69d87d
verification_evidence: "SQLSpec tombstones and structure pins removed (-731 lines); 1567 passed"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 58e36e11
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
  - sqlspec
  - tombstones
---

# Delete SQLSpec tombstone and structure-pin tests

## Objective & Scope Boundary

Strip tombstone and runtime structure-pin tests from the relational, cloud, Postgres, Oracle, proxy, and dispatch SQLSpec test files. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- All 9 SQLSpec test files listed in `files:`
- Chapter spec section 2 rules and keep list[^chapter-spec]

## Contracts & Edge Cases

- Relational SQLSpec (`test_sqlspec_sqlite_mysql_mssql_duckdb.py`):
  - Delete `test_{sqlite,mysql,mssql,duckdb}_adapter_holds_no_parameter_normalizers` and `test_{sqlite,mysql,mssql,duckdb}_adapter_classes_declare_slots_and_typed_surface`.
  - In `test_{sqlite,mysql,mssql}_adk_upstream_bases_config_slots_and_missing_dependency`, delete the `issubclass` and slots lines, keep config and `MissingDependencyError` asserts, and rename each to `test_<engine>_adk_config_and_missing_dependency`.
  - In `test_{sqlite,mysql,mssql,duckdb}_events_litestar_slots_and_reconcile_hooks`, delete slots lines and rename to `test_<engine>_events_litestar_reconcile_hooks`.
  - Rewrite `test_relational_adapters_lazy_pep562_exports` to one identity check per name against its defining module.
- Other SQLSpec files:
  - Delete `test_sqlspec_vtb_stacks.py::test_postgres_adapter_types_declare_slots_and_typed_surface`, `::test_oracle_adapter_types_declare_slots_and_typed_surface`, and `test_sqlspec_spanner_adapter.py::test_spanner_adapter_classes_use_slots`.
  - In `test_sqlspec_spanner.py::test_spanner_adk_upstream_bases_slots_config_and_missing_dependency`, `::test_spanner_events_litestar_slots_and_reconcile_hooks`, and `test_sqlspec_bigquery.py::test_bigquery_events_litestar_slots_and_reconcile_hooks`, delete slots and `issubclass` lines and drop `slots`/`upstream_bases` from the names.
  - In `test_sqlspec_bigquery.py::test_bigquery_adk_stores_subclass_upstream_no_python_ranking_and_require_google_adk` and `test_extensions_cache_adk_and_events.py::test_{postgres,oracle}_adk_stores_subclass_upstream_and_require_google_adk`, delete the `issubclass` lines.
  - Delete runtime slots asserts in `test_sqlspec_driver_dispatch.py` and `test_sqlspec_shm_proxy.py` outside AST-reading tests.
- Leave AST- and source-reading tests (`test_postgres_and_oracle_event_litestar_stores_declare_slots`, `test_provider_has_no_sqlite3_imports_and_declares_slots`, `test_core_adapter_data_dictionaries_slots_bases_and_import_hygiene`, and `test_sqlspec_package_uses_public_driver_and_result_seams`) for `t29`.
- When a test mixes a pin with behavior assertions, delete only the pin lines and keep the test. Keep everything on the chapter keep list[^chapter-spec].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Pins removed | `git grep -n -E 'holds_no_parameter_normalizers\|declare_slots_and_typed_surface\|classes_use_slots' src/py/tests/unit/extensions` | No hits. |
| Suites pass | Targeted pytest | Pass. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/extensions/test_sqlspec_sqlite_mysql_mssql_duckdb.py src/py/tests/unit/extensions/test_sqlspec_vtb_stacks.py src/py/tests/unit/extensions/test_sqlspec_driver_dispatch.py src/py/tests/unit/extensions/test_sqlspec_shm_proxy.py src/py/tests/unit/extensions/test_sqlspec_spanner.py src/py/tests/unit/extensions/test_sqlspec_spanner_adapter.py src/py/tests/unit/extensions/test_sqlspec_bigquery.py src/py/tests/unit/extensions/test_sqlspec_bigquery_adapter.py src/py/tests/unit/extensions/test_extensions_cache_adk_and_events.py -q --tb=short -n auto
```

## Acceptance Criteria

- No runtime slots, normalizer, or upstream-base pin remains in the listed SQLSpec test files.
- ADK `MissingDependencyError` coverage stays for every engine, and AST-reading tests are untouched.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
