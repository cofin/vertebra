---
type: Task
id: "ch10-tests-data:t01"
chapter_id: ch10-tests-data
title: "Delete db tombstone and structure-pin tests"
description: "Remove removed-symbol and runtime structure-pin tests from core, per-engine, and Postgres/DataFusion db test files."
worksheet_format: compact
status: stable
state: completed
priority: P1
verification_strategy: characterization
depends_on: []
read_set:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
  - .agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md
files:
  - src/py/tests/unit/db/test_db_capabilities_and_purity_gates.py
  - src/py/tests/unit/db/test_db_drivers_channels_and_dialers.py
  - src/py/tests/unit/db/test_db_unified_driver_contracts.py
  - src/py/tests/unit/db/test_dbapi_standalone.py
  - src/py/tests/unit/db/test_cloud_dialers.py
  - src/py/tests/unit/db/test_duckdb_driver.py
  - src/py/tests/unit/db/test_enterprise_olap_drivers.py
  - src/py/tests/unit/db/test_mssql_driver.py
  - src/py/tests/unit/db/test_mysql_driver.py
  - src/py/tests/unit/db/test_oracle_adapter.py
  - src/py/tests/unit/db/test_sqlite_driver.py
  - src/py/tests/unit/db/test_spanner.py
  - src/py/tests/unit/db/test_spanner_queue_and_cdc.py
  - src/py/tests/unit/db/test_redis_valkey_driver.py
  - src/py/tests/unit/db/test_bigquery.py
  - src/py/tests/unit/db/test_async_broker_lease.py
  - src/py/tests/unit/db/test_vector_wire_codecs.py
  - src/py/tests/unit/db/test_pg_dataplane_and_datafusion.py
  - src/py/tests/unit/db/test_pg_gateway.py
  - src/py/tests/unit/db/test_postgres_driver.py
  - src/py/tests/unit/db/test_postgres_native_pools.py
  - src/py/tests/unit/db/test_postgres_native_queries.py
  - src/py/tests/unit/db/test_postgres_notification_source.py
  - src/py/tests/unit/db/test_postgres_options_and_binds.py
tests:
  - src/py/tests/unit/db/
estimated_loc: 900
plan_revision: 2
plan_commit: a75234db
state_revision: 1
claimed_by: null
claimed_at: null
blocked_reason: null
unblock_condition: null
next_step: null
last_verified_at: "2026-12-07T06:55:00Z"
last_verified_commit: 215d1369
last_reviewed_commit: bc69d87d
verification_evidence: "DB tombstones and structure pins removed (-546 lines); 6205 passed; baseline 9607 recorded"
created_at: "2026-12-06T02:10:00Z"
updated_at: "2026-12-07T07:17:00Z"
commit: 215d1369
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
  - tombstones
---

# Delete db tombstone and structure-pin tests

## Objective & Scope Boundary

Delete tombstone tests and runtime structure pins from all core, per-engine, and Postgres/DataFusion database unit test files. Behavior tests and source scanners stay. This task follows the chapter rules[^chapter-spec], the root spec[^root-spec], and the scout evidence[^scout].

## Bounded Read Manifest

- All 24 db unit test files listed in `files:`
- Chapter spec section 2 rules and keep list[^chapter-spec]

## Contracts & Edge Cases

- Core db cuts:
  - Delete `test_db_capabilities_and_purity_gates.py::test_notification_source_legacy_symbol_cleanly_removed`, `::test_queue_store_and_claimed_job_legacy_symbols_cleanly_removed`, and `::test_native_cursor_superseded_symbols_removed` with its `_NATIVE_CURSOR_REMOVED_SYMBOLS` table.
  - Delete `test_dbapi_standalone.py::test_removed_async_cursor_class_raises_import_error` and `::test_removed_sync_dbapi_symbols_raise_import_error`.
  - Strip `not hasattr` lines from `test_cloud_dialers.py::test_cloud_dialers_remove_legacy_driver_helpers_and_validate_configs`, keep its config validation asserts, and rename it `test_cloud_dialers_validate_configs`.
  - In `test_db_drivers_channels_and_dialers.py::test_channel_bus_clean_break_imports`, keep `ServerChannelBus is ChannelBus` and drop removed-name asserts.
  - Rename `test_dbapi_exception_names_are_native_classes_after_cleanup` to `test_dbapi_exception_names_are_native_classes`; its PEP 249 identity check stays.
- Engine db cuts:
  - Delete `test_enterprise_olap_drivers.py::test_core_probe_helpers_removed` and `::test_mssql_and_sqlite_probe_helpers_removed`.
  - Delete `test_sqlite_driver.py::test_sqlite_driver_probe_helpers_removed` and `::test_sqlite_driver_slots_drop_lastrowid`.
  - `test_optional_driver_wheels.py` is on the keep list and stays untouched.
- Postgres and DataFusion cuts:
  - Delete `test_pg_dataplane_and_datafusion.py::test_datafusion_removed_pgwire_and_vendor_wrappers_absent` and `::test_datafusion_removed_vendor_wrapper_absent`.
  - Leave `test_pg_dataplane_and_datafusion.py::test_vertebra_drivers_directory_removed`; it reads the repository tree and belongs to `t28`.
- Across all listed files, apply chapter spec section 2.1 cut rules to remaining `assert not hasattr(`, `pytest.raises(ImportError)` on deleted imports, runtime `"__slots__" in cls.__dict__`, `assert not hasattr(obj, "__dict__")`, TypedDict key-set equality, `assert issubclass(ours, upstream_base)` covered by behavior tests, and PEP 562 `getattr(pkg, name) is not None` loops. When a test mixes a pin with behavior assertions, delete only the pin lines.
- Leave every test that reads source text, an AST, `inspect.getsource`, or a repository file for `t28`. Keep everything on the chapter keep list[^chapter-spec].

## Test Matrix

| Case | Input | Expected Outcome |
| --- | --- | --- |
| Tombstones removed | `git grep -n -E 'cleanly_removed\|superseded_symbols_removed\|probe_helpers_removed\|removed_vendor_wrapper' src/py/tests/unit/db` | No hits. |
| Behavior kept | Targeted pytest | Passes; test count drops only by deleted tests. |

## Verification

```bash
uv run --no-sync pytest src/py/tests/unit/db -q --tb=short -n auto
```

## Acceptance Criteria

- No listed db test file asserts that a removed name stays absent.
- No runtime `__slots__` or structure pin remains in the listed db files.
- Source-scanner tests are untouched.

[^root-spec]: `.agents/bundles/specs/release-debt-cleanup/spec.md` — Root cleanup spec, R1-R9 and Owner Approval Register.
[^chapter-spec]: `.agents/bundles/specs/release-debt-cleanup/chapters/ch10-tests-data/spec.md` — Chapter rules, keep list, and target layout.
[^scout]: `.agents/bundles/specs/release-debt-cleanup/research/scout-tests-db-extensions.md` — Scout audit of database and extension tests.
